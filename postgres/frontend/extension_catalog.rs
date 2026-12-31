//! The extensions that a database has installed, and the statements that install them.
//!
//! An installed extension is one row of the stored `pg_extension` table. Each function that it
//! made is a row of the stored `pg_proc` table with the language `c`, and a `pg_depend` row of
//! type `e` names the extension. The list of extensions of this build says what an extension
//! makes; a stored row is what it made, and stays when a later build has another registry.

use std::collections::BTreeMap;
use std::sync::Arc;

use turso_core::namespace::NamespaceId;
use turso_core::schema::Schema;
use turso_core::security::roles::RoleId;
use turso_core::{
    CatalogApply, CmdContext, Connection, LimboError, Numeric, ProgramBuilder, Value,
};
use turso_pg_catalog::{
    column_position, CatalogTable as _, PgExtension, PgProc, StoredRow, PG_EXTENSION,
};
use turso_pg_parser::errcodes::{
    ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST, ERRCODE_DUPLICATE_OBJECT, ERRCODE_FEATURE_NOT_SUPPORTED,
    ERRCODE_INSUFFICIENT_PRIVILEGE, ERRCODE_INVALID_PARAMETER_VALUE, ERRCODE_SYNTAX_ERROR,
    ERRCODE_UNDEFINED_OBJECT,
};
use turso_pg_parser::extension_stmt::{
    parse_extension_statement, CreateExtensionOption, PgExtensionStmt,
};

use crate::catalog::{role_id_from_oid, role_oid};
use crate::catalog_columns::{stored_values, PrintedRow};
use crate::catalog_table::catalog;
use crate::catalog_writer::{emit_int_new_reg, emit_stored_value, CatalogWriter};
use crate::depends::{self, Address, Dependency, DependencyKind, ObjectAddress, Oid as DependOid};
use crate::descriptions::{emit_delete_comments, emit_extension_comment, Dropped};
use crate::error::{dialect_error, not_supported, sqlstate_error, sqlstate_error_with_hint};
use crate::extensions::extension;
use crate::function_catalog::{
    check_signature_is_free, emit_delete_functions, function_dependencies, Function, NativeFunction,
};
use crate::functions::Extension;
use crate::namespace::{namespace_of_oid, namespace_oid};
use crate::oids::FIRST_NORMAL_OBJECT_ID;
use crate::schema_state::{
    change_schema_state, emit_catalog_apply, emit_function_catalog_apply, schema_state,
};
use crate::sql_functions::{check_owner, creation_namespace, function_signature};

const EXTNAME_COLUMN: usize = column_position(PgExtension::COLUMNS, "extname");
const EXTOWNER_COLUMN: usize = column_position(PgExtension::COLUMNS, "extowner");
const EXTNAMESPACE_COLUMN: usize = column_position(PgExtension::COLUMNS, "extnamespace");
const EXTRELOCATABLE_COLUMN: usize = column_position(PgExtension::COLUMNS, "extrelocatable");
const EXTVERSION_COLUMN: usize = column_position(PgExtension::COLUMNS, "extversion");

/// An extension that a statement installed.
#[derive(Debug)]
pub(crate) struct InstalledExtension {
    oid: i64,
    pub(crate) name: String,
    owner: RoleId,
    namespace: NamespaceId,
}

/// The extensions that statements installed in a database.
#[derive(Debug, Clone, Default)]
pub(crate) struct ExtensionCatalog {
    by_oid: BTreeMap<i64, Arc<InstalledExtension>>,
}

/// The query that reads the extensions for the frontend's schema state, or None when the
/// database has no stored `pg_extension` table.
pub(crate) fn schema_state_query(schema: &Schema) -> Option<String> {
    schema
        .get_btree_table(NamespaceId::ROOT, PgExtension::NAME)
        .is_some()
        .then(|| {
            "SELECT oid, extname, extowner, extnamespace, extrelocatable, extversion, extconfig, \
             extcondition FROM pg_extension"
                .to_string()
        })
}

impl ExtensionCatalog {
    /// The catalog of the rows read with [`schema_state_query`].
    pub(crate) fn new(rows: &[Vec<Value>]) -> turso_core::Result<Self> {
        let mut catalog = Self::default();
        for row in rows {
            catalog.add(extension_from_row(row)?)?;
        }
        Ok(catalog)
    }

    fn get(&self, name: &str) -> Option<&Arc<InstalledExtension>> {
        self.by_oid
            .values()
            .find(|extension| extension.name == name)
    }

    fn by_oid(&self, oid: i64) -> Option<&Arc<InstalledExtension>> {
        self.by_oid.get(&oid)
    }

    fn in_namespace(
        &self,
        namespace: NamespaceId,
    ) -> impl Iterator<Item = &Arc<InstalledExtension>> {
        self.by_oid
            .values()
            .filter(move |extension| extension.namespace == namespace)
    }

    fn add(&mut self, extension: InstalledExtension) -> turso_core::Result<()> {
        if self.by_oid.contains_key(&extension.oid) || self.get(&extension.name).is_some() {
            return Err(LimboError::Corrupt(format!(
                "{} has a duplicate extension: {extension:?}",
                PgExtension::NAME
            )));
        }
        self.by_oid.insert(extension.oid, Arc::new(extension));
        Ok(())
    }
}

fn extension_from_row(row: &[Value]) -> turso_core::Result<InstalledExtension> {
    let corrupt =
        || LimboError::Corrupt(format!("{} has an invalid row: {row:?}", PgExtension::NAME));
    let values = stored_values(row).ok_or_else(corrupt)?;
    let stored = PgExtension::<String>::from_values(&values).ok_or_else(corrupt)?;
    if i64::from(stored.oid) < FIRST_NORMAL_OBJECT_ID || stored.extversion.is_empty() {
        return Err(corrupt());
    }
    Ok(InstalledExtension {
        oid: i64::from(stored.oid),
        name: stored.extname,
        owner: role_id_from_oid(i64::from(stored.extowner)).ok_or_else(corrupt)?,
        namespace: namespace_of_oid(stored.extnamespace),
    })
}

/// The extensions in schema `namespace`.
pub(crate) fn extensions_in_schema(
    conn: &Connection,
    namespace: NamespaceId,
) -> Vec<Arc<InstalledExtension>> {
    let schema = conn.current_schema();
    let Some(state) = schema_state(&schema) else {
        return Vec::new();
    };
    let found = state.extensions.in_namespace(namespace).cloned().collect();
    found
}

/// The error of a DROP FUNCTION that names a function of an extension. As in PostgreSQL, the
/// owner of the function comes before the dependency.
pub(crate) fn drop_of_member_error(
    conn: &Connection,
    schema: &Schema,
    member: &NativeFunction,
) -> LimboError {
    check_owner(conn, schema, member.owner, "function", &member.name)
        .and_then(|()| member_is_required(conn, schema, member))
        .unwrap_or_else(|error| error)
}

fn member_is_required(
    conn: &Connection,
    schema: &Schema,
    member: &NativeFunction,
) -> turso_core::Result<LimboError> {
    let state = schema_state(schema).expect("a schema with functions has a schema state");
    let extension = state
        .depends
        .extension_of_function(member.oid)
        .and_then(|oid| state.extensions.by_oid(oid))
        .ok_or_else(|| {
            LimboError::InternalError(format!("the function {} has no extension", member.name))
        })?;
    let signature = function_signature(
        conn,
        schema,
        member.oid,
        member.namespace,
        &member.name,
        &member.row.proargtypes,
    )?;
    Ok(dialect_error(
        ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST,
        format!(
            "cannot drop function {signature} because extension {} requires it",
            extension.name
        ),
        None,
        Some(format!(
            "You can drop extension {} instead.",
            extension.name
        )),
    ))
}

/// The extension statement that the text `sql` is, or None for any other statement.
pub(crate) fn parse(sql: &str) -> turso_core::Result<Option<PgExtensionStmt>> {
    parse_extension_statement(sql).map_err(|error| {
        LimboError::InternalError(format!(
            "the text of a statement about an extension does not parse again: {error}"
        ))
    })
}

/// Emits the bytecode of CREATE EXTENSION and DROP EXTENSION.
pub(crate) fn emit_extension_statement(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    stmt: &PgExtensionStmt,
) -> turso_core::Result<()> {
    match stmt {
        PgExtensionStmt::Create {
            name,
            if_not_exists,
            options,
        } => emit_create_extension(program, ctx, name, *if_not_exists, options),
        PgExtensionStmt::Drop {
            names,
            if_exists,
            cascade,
        } => emit_drop_extension(program, ctx, names, *if_exists, *cascade),
    }
}

/// Emits the bytecode of DROP EXTENSION: the functions that each extension made, its row, and
/// the rows of `pg_depend` that name them.
fn emit_drop_extension(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    names: &[String],
    if_exists: bool,
    cascade: bool,
) -> turso_core::Result<()> {
    let state = schema_state(ctx.schema)
        .ok_or_else(|| LimboError::InternalError("the schema state is not loaded".to_string()))?;
    let mut dropped: Vec<Arc<InstalledExtension>> = Vec::new();
    for name in names {
        let Some(installed) = state.extensions.get(name) else {
            if PG_EXTENSION.iter().any(|row| row.extname == name.as_str()) {
                return Err(not_supported(format!("DROP EXTENSION {name}")));
            }
            if if_exists {
                // FIXME(pg-notice): PostgreSQL sends the NOTICE `extension "x" does not exist,
                // skipping`. The frontend sends no notices.
                continue;
            }
            return Err(undefined_extension(name));
        };
        if dropped.iter().any(|other| other.oid == installed.oid) {
            continue;
        }
        check_owner(
            ctx.connection,
            ctx.schema,
            installed.owner,
            "extension",
            name,
        )?;
        dropped.push(Arc::clone(installed));
    }
    let members: Vec<i64> = state
        .functions
        .iter()
        .filter(|function| {
            state
                .depends
                .extension_of_function(function.oid())
                .is_some_and(|oid| dropped.iter().any(|extension| extension.oid == oid))
        })
        .map(Function::oid)
        .collect();
    let targets: Vec<Address> = members
        .iter()
        .map(|oid| Address::whole(i64::from(PgProc::OID), *oid))
        .collect();
    let dependents = state.depends.dependents(&targets);
    if let Some((object, referenced)) = dependents.normal.first() {
        let connection = ctx.connection;
        if cascade {
            return Err(not_supported(format!(
                "DROP EXTENSION ... CASCADE when an object depends on the extension ({} depends on {})",
                depends::object_description(connection, state, *object)?,
                depends::object_description(connection, state, *referenced)?
            )));
        }
        let lines = depends::dependent_lines(connection, state, &dependents)?;
        return Err(match dropped.as_slice() {
            [extension] => {
                LimboError::dependent_objects(format!("extension {}", extension.name), lines)
            }
            _ => crate::error::several_dropped_objects_have_dependents(
                LimboError::dependent_objects(String::new(), lines),
            ),
        });
    }
    if dropped.is_empty() {
        return Ok(());
    }
    emit_delete_functions(program, ctx.schema, &members)?;
    let oids: Vec<i64> = dropped.iter().map(|extension| extension.oid).collect();
    for &oid in &oids {
        emit_delete_comments(program, ctx.schema, oid, Dropped::Extension)?;
    }
    depends::emit_delete_dependencies_of(program, ctx.schema, i64::from(PgExtension::OID), &oids)?;
    let writer = CatalogWriter::open_existing(program, ctx.schema, catalog::<PgExtension>())?;
    for &oid in &oids {
        let oid_reg = emit_int_new_reg(program, oid);
        let row = writer.seek_row(
            program,
            oid_reg,
            format!("{} has no extension with oid {oid}", PgExtension::NAME),
        );
        writer.delete(program, &row);
    }
    emit_catalog_apply(program, ExtensionsDropped { oids }, vec![]);
    Ok(())
}

/// The oid of the extension that a COMMENT ON statement names.
pub(crate) fn extension_to_comment(
    conn: &Connection,
    schema: &Schema,
    name: &str,
) -> turso_core::Result<i64> {
    let installed = schema_state(schema).and_then(|state| state.extensions.get(name).cloned());
    if let Some(installed) = installed {
        check_owner(conn, schema, installed.owner, "extension", name)?;
        return Ok(installed.oid);
    }
    PG_EXTENSION
        .iter()
        .find(|row| row.extname == name)
        .map(|row| i64::from(row.oid))
        .ok_or_else(|| undefined_extension(name))
}

fn undefined_extension(name: &str) -> LimboError {
    sqlstate_error(
        ERRCODE_UNDEFINED_OBJECT,
        format!("extension \"{name}\" does not exist"),
        None,
    )
}

fn emit_create_extension(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    name: &str,
    if_not_exists: bool,
    options: &[CreateExtensionOption],
) -> turso_core::Result<()> {
    check_valid_name("extension", "Extension", name)?;
    let installed = schema_state(ctx.schema)
        .is_some_and(|state| state.extensions.get(name).is_some())
        || PG_EXTENSION.iter().any(|row| row.extname == name);
    if installed {
        // FIXME(pg-notice): PostgreSQL sends the NOTICE `extension "x" already exists,
        // skipping`. The frontend sends no notices.
        if if_not_exists {
            return Ok(());
        }
        return Err(sqlstate_error(
            ERRCODE_DUPLICATE_OBJECT,
            format!("extension \"{name}\" already exists"),
            None,
        ));
    }
    let (schema_name, version) = create_options(options)?;
    let Some(extension) = extension(name) else {
        return Err(dialect_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!("extension \"{name}\" is not available"),
            None,
            Some(
                "The extension must first be installed on the system where PostgreSQL is running."
                    .to_string(),
            ),
        ));
    };
    if let Some(version) = version {
        check_version(extension, version)?;
    }
    let (_, namespace) = creation_namespace(ctx.connection, schema_name, "an extension")?;
    // FIXME(pg-database-acl): PostgreSQL lets a role with CREATE on the database install a
    // trusted extension. The frontend has no privileges on a database, so only a superuser
    // installs one. A lookup of CREATE in the ACL of the database would replace this refusal.
    if !ctx.connection.current_role_is_superuser() {
        return Err(sqlstate_error_with_hint(
            ERRCODE_INSUFFICIENT_PRIVILEGE,
            format!("permission denied to create extension \"{name}\""),
            "Must have CREATE privilege on current database to create this extension.",
        ));
    }
    refuse_taken_members(ctx, extension, namespace)?;
    let owner = ctx.connection.current_role();
    let extension_row = emit_extension_row(program, ctx, extension, namespace, owner)?;
    emit_extension_comment(program, ctx.schema, extension_row, extension.comment)?;
    let mut dependencies = vec![Dependency {
        dependent: ObjectAddress::extension(DependOid::Register(extension_row)),
        referenced: ObjectAddress::namespace(namespace_oid(namespace)),
        kind: DependencyKind::Normal,
    }];
    let mut registers = vec![extension_row];
    let writer = CatalogWriter::open_existing(program, ctx.schema, catalog::<PgProc>())?;
    for member in extension.members {
        let row = writer.alloc_row_with_oid(program, ctx)?;
        let mut values = Vec::new();
        member_row(member, namespace, owner)?.write_values(&mut PrintedRow(&mut values));
        for (column, value) in values.into_iter().enumerate().skip(1) {
            emit_stored_value(program, value, row.column(column));
        }
        writer.insert(program, &row);
        dependencies.push(Dependency {
            dependent: ObjectAddress::function(DependOid::Register(row.rowid)),
            referenced: ObjectAddress::extension(DependOid::Register(extension_row)),
            kind: DependencyKind::Extension,
        });
        dependencies.extend(function_dependencies(
            DependOid::Register(row.rowid),
            namespace,
            member.proargtypes,
            member.prorettype,
        ));
        registers.push(row.rowid);
    }
    depends::emit_dependencies(program, ctx.schema, dependencies)?;
    emit_function_catalog_apply(
        program,
        ExtensionInstalled {
            name: name.to_string(),
            owner,
            namespace,
            members: extension.members,
        },
        registers,
    );
    Ok(())
}

/// The schema and the version that the options of CREATE EXTENSION give. An option that the
/// statement repeats fails.
fn create_options(
    options: &[CreateExtensionOption],
) -> turso_core::Result<(Option<&str>, Option<&str>)> {
    let mut schema = None;
    let mut version = None;
    let mut cascade_given = false;
    for option in options {
        let repeated = match option {
            CreateExtensionOption::Schema(name) => schema.replace(name.as_str()).is_some(),
            CreateExtensionOption::Version(name) => version.replace(name.as_str()).is_some(),
            CreateExtensionOption::Cascade(_) => std::mem::replace(&mut cascade_given, true),
        };
        if repeated {
            return Err(sqlstate_error(
                ERRCODE_SYNTAX_ERROR,
                "conflicting or redundant options",
                None,
            ));
        }
    }
    Ok((schema, version))
}

/// Fails when a function of `namespace` has the name and the number of parameters of a member of
/// `extension`, as PostgreSQL does when the same parameter types make the signatures equal.
fn refuse_taken_members(
    ctx: &CmdContext<'_>,
    extension: &Extension,
    namespace: NamespaceId,
) -> turso_core::Result<()> {
    let Some(state) = schema_state(ctx.schema) else {
        return Ok(());
    };
    for member in extension.members {
        let Some(taken) = state
            .functions
            .get(namespace, member.proname, member.proargtypes.len())
        else {
            continue;
        };
        check_signature_is_free(taken, member.proname, member.proargtypes, false)?;
    }
    Ok(())
}

/// Refuses a version of `extension` that this build does not install.
fn check_version(extension: &Extension, version: &str) -> turso_core::Result<()> {
    check_valid_name("extension version", "Version", version)?;
    if version == extension.default_version {
        return Ok(());
    }
    if extension.other_versions.contains(&version) {
        return Err(not_supported(format!(
            "version \"{version}\" of extension \"{}\"",
            extension.name
        )));
    }
    Err(dialect_error(
        ERRCODE_INVALID_PARAMETER_VALUE,
        format!(
            "extension \"{}\" has no installation script nor update path for version \"{version}\"",
            extension.name
        ),
        None,
        None,
    ))
}

/// PostgreSQL's `check_valid_extension_name` and `check_valid_version_name`: `what` names the
/// thing in the message and `subject` starts the detail.
fn check_valid_name(what: &str, subject: &str, name: &str) -> turso_core::Result<()> {
    let detail = if name.is_empty() {
        format!("{subject} names must not be empty.")
    } else if name.contains("--") {
        format!("{subject} names must not contain \"--\".")
    } else if name.starts_with('-') || name.ends_with('-') {
        format!("{subject} names must not begin or end with \"-\".")
    } else if name.contains('/') {
        format!("{subject} names must not contain directory separator characters.")
    } else {
        return Ok(());
    };
    Err(dialect_error(
        ERRCODE_INVALID_PARAMETER_VALUE,
        format!("invalid {what} name: \"{name}\""),
        Some(detail),
        None,
    ))
}

/// Emits the row of `pg_extension` for `extension`, and returns the register of its oid.
fn emit_extension_row(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    extension: &Extension,
    namespace: NamespaceId,
    owner: RoleId,
) -> turso_core::Result<usize> {
    let writer = CatalogWriter::open_existing(program, ctx.schema, catalog::<PgExtension>())?;
    let row = writer.alloc_row_with_oid(program, ctx)?;
    for (column, value) in [
        (EXTNAME_COLUMN, Value::build_text(extension.name)),
        (EXTOWNER_COLUMN, Value::from_i64(role_oid(owner))),
        (
            EXTNAMESPACE_COLUMN,
            Value::from_i64(namespace_oid(namespace)),
        ),
        (
            EXTRELOCATABLE_COLUMN,
            Value::from_i64(i64::from(extension.relocatable)),
        ),
        (
            EXTVERSION_COLUMN,
            Value::build_text(extension.default_version),
        ),
    ] {
        emit_stored_value(program, value, row.column(column));
    }
    writer.insert(program, &row);
    Ok(row.rowid)
}

/// The row of `pg_proc` that installing `member` in `namespace` writes. The oid is the rowid.
fn member_row(
    member: &'static PgProc,
    namespace: NamespaceId,
    owner: RoleId,
) -> turso_core::Result<PgProc<String>> {
    let oid_of = |oid: i64| {
        u32::try_from(oid).map_err(|_| LimboError::InternalError(format!("{oid} is not an oid")))
    };
    Ok(PgProc {
        oid: 0,
        proname: member.proname.to_string(),
        pronamespace: oid_of(namespace_oid(namespace))?,
        proowner: oid_of(role_oid(owner))?,
        prolang: member.prolang,
        procost: member.procost,
        prorows: member.prorows,
        provariadic: member.provariadic,
        prosupport: member.prosupport,
        prokind: member.prokind,
        prosecdef: member.prosecdef,
        proleakproof: member.proleakproof,
        proisstrict: member.proisstrict,
        proretset: member.proretset,
        provolatile: member.provolatile,
        proparallel: member.proparallel,
        pronargs: member.pronargs,
        pronargdefaults: member.pronargdefaults,
        prorettype: member.prorettype,
        proargtypes: member.proargtypes,
        proallargtypes: member.proallargtypes,
        proargmodes: member.proargmodes,
        proargnames: member.proargnames,
        proargdefaults: member.proargdefaults.map(str::to_string),
        protrftypes: member.protrftypes,
        prosrc: member.prosrc.to_string(),
        probin: member.probin.map(str::to_string),
        prosqlbody: member.prosqlbody.map(str::to_string),
        proconfig: member.proconfig,
        proacl: member.proacl,
    })
}

/// The extensions that DROP EXTENSION dropped.
#[derive(Debug)]
struct ExtensionsDropped {
    oids: Vec<i64>,
}

impl CatalogApply for ExtensionsDropped {
    fn apply(&self, schema: &mut Schema, _values: &[Value]) -> turso_core::Result<()> {
        change_schema_state(schema, |state| {
            let extensions = Arc::make_mut(&mut state.extensions);
            for oid in &self.oids {
                extensions.by_oid.remove(oid);
            }
            Ok(())
        })
    }
}

/// An extension that CREATE EXTENSION installed. The values of the instruction are the oid of
/// the extension and then the oid of each of its members.
#[derive(Debug)]
struct ExtensionInstalled {
    name: String,
    owner: RoleId,
    namespace: NamespaceId,
    members: &'static [PgProc],
}

impl CatalogApply for ExtensionInstalled {
    fn apply(&self, schema: &mut Schema, values: &[Value]) -> turso_core::Result<()> {
        let oids = values
            .iter()
            .map(|value| match value {
                Value::Numeric(Numeric::Integer(oid)) => Ok(*oid),
                other => Err(LimboError::InternalError(format!(
                    "CREATE EXTENSION read back {other:?} where an oid was written"
                ))),
            })
            .collect::<turso_core::Result<Vec<i64>>>()?;
        let Some((extension_oid, member_oids)) = oids.split_first() else {
            return Err(LimboError::InternalError(
                "CREATE EXTENSION wrote no oid".to_string(),
            ));
        };
        assert_eq!(
            member_oids.len(),
            self.members.len(),
            "CREATE EXTENSION wrote an oid for each member"
        );
        change_schema_state(schema, |state| {
            Arc::make_mut(&mut state.extensions).add(InstalledExtension {
                oid: *extension_oid,
                name: self.name.clone(),
                owner: self.owner,
                namespace: self.namespace,
            })?;
            let functions = Arc::make_mut(&mut state.functions);
            for (member, oid) in self.members.iter().zip(member_oids) {
                functions.add(Function::Native(Arc::new(NativeFunction::of_member(
                    member,
                    *oid,
                    self.namespace,
                    self.owner,
                )?)))?;
            }
            Ok(())
        })
    }
}
