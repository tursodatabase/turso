//! How the functions that users define with `CREATE FUNCTION ... LANGUAGE
//! sql` are stored.
//!
//! A function is one row of the `__turso_internal_functions` table of the
//! main database: its oid, name, schema, number of parameters, owner and the
//! text of the CREATE FUNCTION statement, as `sqlite_schema` stores the text
//! of CREATE TABLE. The frontend's catalog writes the rows in the
//! statement's transaction and then tells the in-memory [`FunctionCatalog`]
//! of the schema state ([`crate::schema_state`]) what it wrote, as it does
//! for relations and roles. So a rollback undoes a CREATE FUNCTION, and
//! other connections see a function once its transaction commits.
//!
//! A function takes its oid from the counter of [`crate::oids`], as every
//! object does, so no function and relation share one.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use turso_core::namespace::NamespaceId;
use turso_core::schema::Schema;
use turso_core::security::roles::RoleId;
use turso_core::{
    CatalogApply, CmdContext, CreateFunction, DropFunction, Insn, LimboError, Numeric,
    ProgramBuilder, Value,
};
use turso_pg_catalog::errcodes::{
    ERRCODE_DUPLICATE_FUNCTION, ERRCODE_READ_ONLY_SQL_TRANSACTION, ERRCODE_UNDEFINED_FUNCTION,
};
use turso_pg_catalog::{CatalogTable as _, PgProc};

use crate::catalog_writer::{CatalogWriter, Duplicates, RowRegs};
use crate::depends::{self, Dependency, DependencyKind, ObjectAddress, Oid as DependOid};
use crate::descriptions::{emit_delete_comments, Dropped};
use crate::error::sqlstate_error;
use crate::oids::FIRST_NORMAL_OBJECT_ID;
use crate::roles::stored_role_id;
use crate::schema_init::TableInit;
use crate::schema_state::{
    change_schema_state, emit_catalog_apply, emit_function_catalog_apply, schema_state,
};
use crate::sql_functions::{created_definition, function_namespace, Definition, SqlFunction};

const FUNCTIONS_TABLE_NAME: &str = "__turso_internal_functions";

/// `sql` is the text of the CREATE FUNCTION statement. `pronargs` is the
/// number of parameters: a schema has one function of a name for each
/// number of parameters.
/// `proargtypes` (space-separated oids) and `prorettype` are as pg_proc keeps them.
const CREATE_FUNCTIONS_TABLE_SQL: &str = "CREATE TABLE __turso_internal_functions (\
    oid INTEGER PRIMARY KEY, \
    proname TEXT NOT NULL, \
    pronamespace INTEGER NOT NULL, \
    pronargs INTEGER NOT NULL, \
    proowner INTEGER NOT NULL, \
    sql TEXT NOT NULL, \
    proargtypes TEXT NOT NULL, \
    prorettype INTEGER NOT NULL)";

/// The positions of the columns of the functions table. `oid` is at 0.
const PRONAME_COLUMN: usize = 1;
const PRONAMESPACE_COLUMN: usize = 2;
const PRONARGS_COLUMN: usize = 3;
const PROOWNER_COLUMN: usize = 4;
const SQL_COLUMN: usize = 5;
const PROARGTYPES_COLUMN: usize = 6;
const PRORETTYPE_COLUMN: usize = 7;

pub(crate) const TABLE_INIT: TableInit = TableInit {
    table: FUNCTIONS_TABLE_NAME,
    statements: &[CREATE_FUNCTIONS_TABLE_SQL],
};

/// The query that reads the functions for the frontend's schema state, or
/// None when the database has no functions table, as in a read-only open
/// of a database that has none.
pub(crate) fn schema_state_query(schema: &Schema) -> Option<String> {
    schema
        .get_btree_table(NamespaceId::ROOT, FUNCTIONS_TABLE_NAME)
        .is_some()
        .then(|| {
            format!(
                "SELECT oid, proname, pronamespace, pronargs, proowner, sql, proargtypes, \
                 prorettype FROM {FUNCTIONS_TABLE_NAME}"
            )
        })
}

/// The functions of a database.
#[derive(Debug, Clone, Default)]
pub(crate) struct FunctionCatalog {
    by_oid: BTreeMap<i64, Arc<SqlFunction>>,
    oids_by_name: HashMap<(NamespaceId, String, usize), i64>,
}

impl FunctionCatalog {
    /// The catalog of the rows read with [`schema_state_query`].
    pub(crate) fn new(rows: &[Vec<Value>]) -> turso_core::Result<Self> {
        let mut catalog = Self::default();
        for row in rows {
            catalog.add(function_from_row(row)?)?;
        }
        Ok(catalog)
    }

    /// The function `name` of schema `namespace` with `argument_count`
    /// parameters.
    pub(crate) fn get(
        &self,
        namespace: NamespaceId,
        name: &str,
        argument_count: usize,
    ) -> Option<&Arc<SqlFunction>> {
        self.oids_by_name
            .get(&(namespace, name.to_string(), argument_count))
            .and_then(|oid| self.by_oid.get(oid))
    }

    pub(crate) fn by_oid(&self, oid: crate::typing::Oid) -> Option<&Arc<SqlFunction>> {
        self.by_oid.get(&i64::from(oid))
    }

    /// The functions in the order of their oids.
    pub(crate) fn iter(&self) -> impl Iterator<Item = &Arc<SqlFunction>> {
        self.by_oid.values()
    }

    /// The functions of schema `namespace`.
    pub(crate) fn in_namespace(
        &self,
        namespace: NamespaceId,
    ) -> impl Iterator<Item = &Arc<SqlFunction>> {
        self.iter()
            .filter(move |function| function.namespace == namespace)
    }

    fn add(&mut self, function: SqlFunction) -> turso_core::Result<()> {
        let key = (
            function.namespace,
            function.name.clone(),
            function.argument_count,
        );
        if self.by_oid.contains_key(&function.oid) || self.oids_by_name.contains_key(&key) {
            return Err(LimboError::Corrupt(format!(
                "{FUNCTIONS_TABLE_NAME} has a duplicate function: {function:?}"
            )));
        }
        self.oids_by_name.insert(key, function.oid);
        self.by_oid.insert(function.oid, Arc::new(function));
        Ok(())
    }

    fn remove(&mut self, oid: i64) -> Option<Arc<SqlFunction>> {
        let function = self.by_oid.remove(&oid)?;
        self.oids_by_name.remove(&(
            function.namespace,
            function.name.clone(),
            function.argument_count,
        ));
        Some(function)
    }
}

/// The function of a row read with [`schema_state_query`].
fn function_from_row(row: &[Value]) -> turso_core::Result<SqlFunction> {
    let corrupt = || {
        LimboError::Corrupt(format!(
            "{FUNCTIONS_TABLE_NAME} has an invalid row: {row:?}"
        ))
    };
    let [Value::Numeric(Numeric::Integer(oid)), Value::Text(name), Value::Numeric(Numeric::Integer(namespace)), Value::Numeric(Numeric::Integer(argument_count)), Value::Numeric(Numeric::Integer(owner)), Value::Text(sql), Value::Text(argument_types), Value::Numeric(Numeric::Integer(return_type))] =
        row
    else {
        return Err(corrupt());
    };
    let argument_types = argument_types
        .as_str()
        .split_whitespace()
        .map(|oid| oid.parse::<crate::typing::Oid>().map_err(|_| corrupt()))
        .collect::<turso_core::Result<Vec<_>>>()?;
    if *oid < FIRST_NORMAL_OBJECT_ID {
        return Err(corrupt());
    }
    SqlFunction::from_stored(
        *oid,
        name.as_str().to_string(),
        NamespaceId::new(u32::try_from(*namespace).map_err(|_| corrupt())?),
        stored_role_id(*owner).ok_or_else(corrupt)?,
        usize::try_from(*argument_count).map_err(|_| corrupt())?,
        argument_types,
        crate::typing::Oid::try_from(*return_type).map_err(|_| corrupt())?,
        sql.as_str(),
    )
}

/// Emits the bytecode that stores the function of `CREATE [OR REPLACE]
/// FUNCTION`. Fails when the schema of the function does not exist, and
/// when a function has the name and the statement is without OR REPLACE.
/// The frontend makes the other checks of the statement before it gives the
/// statement to the engine.
pub(crate) fn emit_create_function(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    create: &CreateFunction<'_>,
) -> turso_core::Result<()> {
    let namespace = function_namespace(ctx.connection, create.name)?;
    let name = create.name.name.as_str();
    let existing = schema_state(ctx.schema)
        .and_then(|state| state.functions.get(namespace, name, create.argument_count))
        .cloned();
    let writer = open_functions_writer(program, ctx.schema)?;
    let definition = created_definition(ctx.connection, create.sql)?;
    assert_eq!(
        definition.parameters.len(),
        create.argument_count,
        "the statement of function {name} defines another number of parameters"
    );
    match existing {
        Some(_) if !create.or_replace => Err(sqlstate_error(
            ERRCODE_DUPLICATE_FUNCTION,
            format!("function \"{name}\" already exists with same argument types"),
            None,
        )),
        // The function keeps its oid, name, schema and owner.
        Some(function) => {
            let row = emit_seek_function(program, &writer, function.oid);
            writer.update(
                program,
                &row,
                &[SQL_COLUMN, PROARGTYPES_COLUMN, PRORETTYPE_COLUMN],
                Duplicates::Refuse,
                |program| emit_definition_columns(program, &row, create.sql, &definition),
            );
            // As ProcedureCreate does, the new definition replaces the dependencies.
            emit_delete_function_dependencies(program, ctx.schema, &[function.oid])?;
            emit_function_dependencies(
                program,
                ctx.schema,
                DependOid::Value(function.oid),
                namespace,
                &definition,
            )?;
            // FIXME(pg-search-path): a stored DEFAULT or CHECK that calls this function
            // fails with 0A000 if the body has an unqualified call. PostgreSQL uses the
            // session's search_path.
            emit_function_catalog_apply(
                program,
                FunctionReplaced {
                    oid: function.oid,
                    definition,
                },
                vec![],
            );
            Ok(())
        }
        None => {
            let owner = ctx.connection.current_role();
            let row = writer.alloc_row_with_oid(program, ctx)?;
            program.emit_insn(Insn::String8 {
                value: name.to_string(),
                dest: row.column(PRONAME_COLUMN),
            });
            program.emit_int(
                i64::from(namespace.as_u32()),
                row.column(PRONAMESPACE_COLUMN),
            );
            program.emit_int(
                i64::try_from(create.argument_count).expect("a function has few parameters"),
                row.column(PRONARGS_COLUMN),
            );
            program.emit_int(owner.get(), row.column(PROOWNER_COLUMN));
            emit_definition_columns(program, &row, create.sql, &definition);
            writer.insert(program, &row);
            emit_function_dependencies(
                program,
                ctx.schema,
                DependOid::Register(row.rowid),
                namespace,
                &definition,
            )?;
            // FIXME(pg-catalog): stored table text names a function, not its oid, so a new
            // function can change which one a stored call finds. PostgreSQL stores the oid.
            emit_function_catalog_apply(
                program,
                FunctionCreated {
                    name: name.to_string(),
                    namespace,
                    owner,
                    definition,
                },
                vec![row.rowid],
            );
            Ok(())
        }
    }
}

/// Emits the rows of pg_depend of the function `oid` of schema `namespace`,
/// as ProcedureCreate records them: the function depends on its schema and
/// on the types of its parameters and of its result.
fn emit_function_dependencies(
    program: &mut ProgramBuilder,
    schema: &Schema,
    oid: DependOid,
    namespace: NamespaceId,
    definition: &Definition,
) -> turso_core::Result<()> {
    let address = ObjectAddress::function(oid);
    let of_namespace = Dependency {
        dependent: address,
        referenced: ObjectAddress::namespace(crate::namespace::namespace_oid(namespace)),
        kind: DependencyKind::Normal,
    };
    let mut types: Vec<i64> = Vec::new();
    for ty in definition
        .argument_types
        .iter()
        .chain([&definition.return_type])
    {
        if !types.contains(&i64::from(*ty)) {
            types.push(i64::from(*ty));
        }
    }
    let of_types = types.into_iter().map(|ty| Dependency {
        dependent: address,
        referenced: ObjectAddress::of_type(DependOid::Value(ty)),
        kind: DependencyKind::Normal,
    });
    depends::emit_dependencies(
        program,
        schema,
        std::iter::once(of_namespace).chain(of_types),
    )
}

/// Emits the deletion of the rows of pg_depend of the functions `oids`.
fn emit_delete_function_dependencies(
    program: &mut ProgramBuilder,
    schema: &Schema,
    oids: &[i64],
) -> turso_core::Result<()> {
    depends::emit_delete_dependencies_of(program, schema, i64::from(PgProc::OID), oids)
}

/// Emits the statement text and the type oids of `definition`.
fn emit_definition_columns(
    program: &mut ProgramBuilder,
    row: &RowRegs,
    sql: &str,
    definition: &Definition,
) {
    program.emit_insn(Insn::String8 {
        value: sql.to_string(),
        dest: row.column(SQL_COLUMN),
    });
    let argument_types: Vec<String> = definition
        .argument_types
        .iter()
        .map(|oid| oid.to_string())
        .collect();
    program.emit_insn(Insn::String8 {
        value: argument_types.join(" "),
        dest: row.column(PROARGTYPES_COLUMN),
    });
    program.emit_int(
        i64::from(definition.return_type),
        row.column(PRORETTYPE_COLUMN),
    );
}

/// Emits the bytecode that deletes the functions of `DROP FUNCTION`. Fails
/// for a function that does not exist, unless `IF EXISTS` skips it. The
/// frontend looks each function up and writes the types of its parameters
/// into the statement, so each function of the statement has them.
#[turso_macros::spec(
    requires: drop.functions.iter().all(|signature| signature.argument_types.is_some())
)]
pub(crate) fn emit_drop_function(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    drop: &DropFunction<'_>,
) -> turso_core::Result<()> {
    let mut oids = Vec::new();
    for signature in drop.functions {
        let namespace = function_namespace(ctx.connection, &signature.name)?;
        let name = signature.name.name.as_str();
        let argument_count = signature
            .argument_types
            .as_ref()
            .expect("the frontend writes the parameter types of each function that it drops")
            .len();
        let function = schema_state(ctx.schema)
            .and_then(|state| state.functions.get(namespace, name, argument_count));
        match function {
            Some(function) => oids.push(function.oid),
            None if drop.if_exists => {}
            None => {
                return Err(sqlstate_error(
                    ERRCODE_UNDEFINED_FUNCTION,
                    format!("function {name} does not exist"),
                    None,
                ))
            }
        }
    }
    emit_delete_functions(program, ctx.schema, &oids)
}

/// Emits the bytecode that deletes the functions of schema `namespace`,
/// which `DROP SCHEMA ... CASCADE` drops.
pub(crate) fn emit_drop_schema_functions(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    namespace: NamespaceId,
) -> turso_core::Result<()> {
    let oids: Vec<i64> = schema_state(ctx.schema)
        .map(|state| {
            state
                .functions
                .in_namespace(namespace)
                .map(|function| function.oid)
                .collect()
        })
        .unwrap_or_default();
    emit_delete_functions(program, ctx.schema, &oids)
}

/// Deletes the rows of the functions with `oids`.
fn emit_delete_functions(
    program: &mut ProgramBuilder,
    schema: &Schema,
    oids: &[i64],
) -> turso_core::Result<()> {
    if oids.is_empty() {
        return Ok(());
    }
    let writer = open_functions_writer(program, schema)?;
    emit_delete_function_dependencies(program, schema, oids)?;
    for (position, &oid) in oids.iter().enumerate() {
        emit_delete_comments(program, schema, oid, Dropped::Function)?;
        let row = emit_seek_function(program, &writer, oid);
        writer.delete(program, &row);
        if position + 1 < oids.len() {
            emit_catalog_apply(program, FunctionDropped { oid }, vec![]);
            continue;
        }
        // The last change binds the stored expressions again, without the dropped function.
        // FIXME(pg-depend): a DEFAULT or CHECK that calls a function whose body calls the
        // dropped one fails with 0A000. PostgreSQL drops it, and the DEFAULT later fails
        // with 42883.
        emit_function_catalog_apply(program, FunctionDropped { oid }, vec![]);
    }
    Ok(())
}

/// Opens the functions table of the main database for writing. It has no
/// index.
fn open_functions_writer(
    program: &mut ProgramBuilder,
    schema: &Schema,
) -> turso_core::Result<CatalogWriter> {
    CatalogWriter::open_table(program, schema, FUNCTIONS_TABLE_NAME, 0)?.ok_or_else(|| {
        sqlstate_error(
            ERRCODE_READ_ONLY_SQL_TRANSACTION,
            "the database has no functions table",
            None,
        )
    })
}

/// Moves the cursor of `writer` to the row of the function with `oid` and
/// reads the row. The in-memory catalog was loaded from the table, so the
/// row must be there.
fn emit_seek_function(program: &mut ProgramBuilder, writer: &CatalogWriter, oid: i64) -> RowRegs {
    let oid_reg = program.alloc_register();
    program.emit_int(oid, oid_reg);
    writer.seek_row(
        program,
        oid_reg,
        format!("{FUNCTIONS_TABLE_NAME} has no function with oid {oid}"),
    )
}

/// A function that CREATE FUNCTION inserted. The instruction's value is the
/// oid that the function got.
#[derive(Debug)]
struct FunctionCreated {
    name: String,
    namespace: NamespaceId,
    owner: RoleId,
    definition: Definition,
}

impl CatalogApply for FunctionCreated {
    fn apply(&self, schema: &mut Schema, values: &[Value]) -> turso_core::Result<()> {
        let [Value::Numeric(Numeric::Integer(oid))] = values else {
            return Err(LimboError::InternalError(format!(
                "CREATE FUNCTION read back {values:?} where the function's oid was written"
            )));
        };
        let function = SqlFunction::new(
            *oid,
            self.name.clone(),
            self.namespace,
            self.owner,
            self.definition.clone(),
        );
        change_schema_state(schema, |state| {
            Arc::make_mut(&mut state.functions).add(function)
        })
    }
}

/// A function whose statement CREATE OR REPLACE FUNCTION replaced. It keeps
/// its oid and owner.
#[derive(Debug)]
struct FunctionReplaced {
    oid: i64,
    definition: Definition,
}

impl CatalogApply for FunctionReplaced {
    fn apply(&self, schema: &mut Schema, _values: &[Value]) -> turso_core::Result<()> {
        change_schema_state(schema, |state| {
            let functions = Arc::make_mut(&mut state.functions);
            let old = functions.remove(self.oid).ok_or_else(|| {
                LimboError::InternalError(format!("no function with oid {}", self.oid))
            })?;
            functions.add(SqlFunction::new(
                old.oid,
                old.name.clone(),
                old.namespace,
                old.owner,
                self.definition.clone(),
            ))
        })
    }
}

/// A function that DROP FUNCTION or DROP SCHEMA deleted.
#[derive(Debug)]
struct FunctionDropped {
    oid: i64,
}

impl CatalogApply for FunctionDropped {
    fn apply(&self, schema: &mut Schema, _values: &[Value]) -> turso_core::Result<()> {
        change_schema_state(schema, |state| {
            Arc::make_mut(&mut state.functions).remove(self.oid);
            Ok(())
        })
    }
}
