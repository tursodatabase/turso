//! How the functions that users define with `CREATE FUNCTION ... LANGUAGE sql` are stored: one row
//! of the stored `pg_proc` table each, which the in-memory [`FunctionCatalog`] mirrors.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use turso_core::namespace::NamespaceId;
use turso_core::schema::Schema;
use turso_core::security::roles::RoleId;
use turso_core::{
    CatalogApply, CmdContext, CreateFunction, DropFunction, Insn, LimboError, Numeric,
    ProgramBuilder, Value,
};
use turso_pg_catalog::{column_position, CatalogTable as _, PgProc};
use turso_pg_parser::errcodes::{
    ERRCODE_DUPLICATE_FUNCTION, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_UNDEFINED_FUNCTION,
};
use turso_pg_parser::translator::{FunctionPlannerHints, FunctionVolatility};

use crate::catalog::{role_id_from_oid, role_oid};
use crate::catalog_array::parse_text_array_of_texts;
use crate::catalog_writer::{emit_stored_value, CatalogWriter, RowRegs};
use crate::depends::{self, Dependency, DependencyKind, ObjectAddress, Oid as DependOid};
use crate::descriptions::{emit_delete_comments, Dropped};
use crate::error::{not_supported, sqlstate_error};
use crate::extension_catalog::drop_of_member_error;
use crate::functions::C_LANGUAGE;
use crate::namespace::{namespace_of_oid, namespace_oid};
use crate::oids::FIRST_NORMAL_OBJECT_ID;
use crate::schema_state::{
    change_schema_state, emit_catalog_apply, emit_function_catalog_apply, schema_state,
};
use crate::sql_functions::{created_definition, function_namespace, Definition, SqlFunction};
use crate::type_catalog::{plpgsql_language_oid, SQL_LANGUAGE_OID};
use crate::typing::ProcRow;

/// The positions of the columns of `pg_proc` that a function writes.
const PRONAME_COLUMN: usize = column_position(PgProc::COLUMNS, "proname");
const PRONAMESPACE_COLUMN: usize = column_position(PgProc::COLUMNS, "pronamespace");
const PROOWNER_COLUMN: usize = column_position(PgProc::COLUMNS, "proowner");
const PROLANG_COLUMN: usize = column_position(PgProc::COLUMNS, "prolang");
const PROCOST_COLUMN: usize = column_position(PgProc::COLUMNS, "procost");
const PROROWS_COLUMN: usize = column_position(PgProc::COLUMNS, "prorows");
const PROVARIADIC_COLUMN: usize = column_position(PgProc::COLUMNS, "provariadic");
const PROSUPPORT_COLUMN: usize = column_position(PgProc::COLUMNS, "prosupport");
const PROKIND_COLUMN: usize = column_position(PgProc::COLUMNS, "prokind");
const PROSECDEF_COLUMN: usize = column_position(PgProc::COLUMNS, "prosecdef");
const PROLEAKPROOF_COLUMN: usize = column_position(PgProc::COLUMNS, "proleakproof");
const PROISSTRICT_COLUMN: usize = column_position(PgProc::COLUMNS, "proisstrict");
const PRORETSET_COLUMN: usize = column_position(PgProc::COLUMNS, "proretset");
const PROVOLATILE_COLUMN: usize = column_position(PgProc::COLUMNS, "provolatile");
const PROPARALLEL_COLUMN: usize = column_position(PgProc::COLUMNS, "proparallel");
const PRONARGS_COLUMN: usize = column_position(PgProc::COLUMNS, "pronargs");
const PRONARGDEFAULTS_COLUMN: usize = column_position(PgProc::COLUMNS, "pronargdefaults");
const PRORETTYPE_COLUMN: usize = column_position(PgProc::COLUMNS, "prorettype");
const PROARGTYPES_COLUMN: usize = column_position(PgProc::COLUMNS, "proargtypes");
const PROARGNAMES_COLUMN: usize = column_position(PgProc::COLUMNS, "proargnames");
const PROSRC_COLUMN: usize = column_position(PgProc::COLUMNS, "prosrc");

/// The query that reads the functions for the frontend's schema state, or
/// None when the database has no stored `pg_proc` table, as in a read-only
/// open of a database that has none.
pub(crate) fn schema_state_query(schema: &Schema) -> Option<String> {
    schema
        .get_btree_table(NamespaceId::ROOT, PgProc::NAME)
        .is_some()
        .then(|| {
            "SELECT oid, proname, pronamespace, proowner, prolang, procost, proleakproof, \
             proisstrict, provolatile, proparallel, pronargs, prorettype, proargtypes, \
             proargnames, prosrc, provariadic, prokind, proretset, pronargdefaults, \
             proallargtypes, proargmodes, proargdefaults, probin FROM pg_proc"
                .to_string()
        })
}

/// A function of a database: one that a user defined in SQL, or one that an
/// extension made.
#[derive(Debug, Clone)]
pub(crate) enum Function {
    Sql(Arc<SqlFunction>),
    Native(Arc<NativeFunction>),
}

impl Function {
    pub(crate) fn oid(&self) -> i64 {
        match self {
            Self::Sql(function) => function.oid,
            Self::Native(function) => function.oid,
        }
    }

    pub(crate) fn name(&self) -> &str {
        match self {
            Self::Sql(function) => &function.name,
            Self::Native(function) => &function.name,
        }
    }

    pub(crate) fn namespace(&self) -> NamespaceId {
        match self {
            Self::Sql(function) => function.namespace,
            Self::Native(function) => function.namespace,
        }
    }

    pub(crate) fn owner(&self) -> RoleId {
        match self {
            Self::Sql(function) => function.owner,
            Self::Native(function) => function.owner,
        }
    }

    fn argument_count(&self) -> usize {
        match self {
            Self::Sql(function) => function.argument_count,
            Self::Native(function) => function.row.proargtypes.len(),
        }
    }

    /// The types of the parameters, as `pg_proc.proargtypes` lists them.
    pub(crate) fn argument_types(&self) -> &[crate::typing::Oid] {
        match self {
            Self::Sql(function) => &function.definition.argument_types,
            Self::Native(function) => &function.row.proargtypes,
        }
    }

    pub(crate) fn as_sql(&self) -> Option<&Arc<SqlFunction>> {
        match self {
            Self::Sql(function) => Some(function),
            Self::Native(_) => None,
        }
    }
}

/// A function that an extension made. `row` is its row of `pg_proc`, and `code` is the row of
/// the extension that this build runs, which is None when the build does not have it.
#[derive(Debug)]
pub(crate) struct NativeFunction {
    pub(crate) oid: i64,
    pub(crate) name: String,
    pub(crate) namespace: NamespaceId,
    pub(crate) owner: RoleId,
    pub(crate) row: ProcRow,
    pub(crate) code: Option<&'static PgProc>,
}

impl NativeFunction {
    /// The function that the install of an extension made from `member`, with the oid `oid`.
    pub(crate) fn of_member(
        member: &'static PgProc,
        oid: i64,
        namespace: NamespaceId,
        owner: RoleId,
    ) -> turso_core::Result<Self> {
        let oid_of = |oid: i64| {
            crate::typing::Oid::try_from(oid)
                .map_err(|_| LimboError::InternalError(format!("{oid} is not an oid")))
        };
        let mut row = crate::typing::proc_row(member);
        row.oid = oid_of(oid)?;
        row.pronamespace = crate::type_catalog::pg_namespace_oid(namespace);
        Ok(Self {
            oid,
            name: member.proname.to_string(),
            namespace,
            owner,
            row,
            code: Some(member),
        })
    }
}

/// The functions of a database.
#[derive(Debug, Clone, Default)]
pub(crate) struct FunctionCatalog {
    by_oid: BTreeMap<i64, Function>,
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
    ) -> Option<&Function> {
        self.oids_by_name
            .get(&(namespace, name.to_string(), argument_count))
            .and_then(|oid| self.by_oid.get(oid))
    }

    pub(crate) fn by_oid(&self, oid: crate::typing::Oid) -> Option<&Function> {
        self.by_oid.get(&i64::from(oid))
    }

    /// The functions in the order of their oids.
    pub(crate) fn iter(&self) -> impl Iterator<Item = &Function> {
        self.by_oid.values()
    }

    /// The functions that users defined in SQL, in the order of their oids.
    pub(crate) fn sql_functions(&self) -> impl Iterator<Item = &Arc<SqlFunction>> {
        self.iter().filter_map(Function::as_sql)
    }

    /// The functions of schema `namespace`.
    pub(crate) fn in_namespace(&self, namespace: NamespaceId) -> impl Iterator<Item = &Function> {
        self.iter()
            .filter(move |function| function.namespace() == namespace)
    }

    pub(crate) fn add(&mut self, function: Function) -> turso_core::Result<()> {
        let key = (
            function.namespace(),
            function.name().to_string(),
            function.argument_count(),
        );
        if self.by_oid.contains_key(&function.oid()) || self.oids_by_name.contains_key(&key) {
            return Err(LimboError::Corrupt(format!(
                "{} has a duplicate function: {function:?}",
                PgProc::NAME
            )));
        }
        self.oids_by_name.insert(key, function.oid());
        self.by_oid.insert(function.oid(), function);
        Ok(())
    }

    fn remove(&mut self, oid: i64) -> Option<Function> {
        let function = self.by_oid.remove(&oid)?;
        self.oids_by_name.remove(&(
            function.namespace(),
            function.name().to_string(),
            function.argument_count(),
        ));
        Some(function)
    }
}

/// The function of a row read with [`schema_state_query`].
fn function_from_row(row: &[Value]) -> turso_core::Result<Function> {
    let corrupt = || LimboError::Corrupt(format!("{} has an invalid row: {row:?}", PgProc::NAME));
    let [oid, name, namespace, owner, language, cost, leakproof, strict, volatility, parallel, argument_count, return_type, argument_types, argument_names, source, variadic, kind, returns_set, default_count, all_argument_types, argument_modes, argument_defaults, library] =
        row
    else {
        return Err(corrupt());
    };
    let integer = |value: &Value| match value {
        Value::Numeric(Numeric::Integer(integer)) => Some(*integer),
        _ => None,
    };
    fn text(value: &Value) -> Option<&str> {
        match value {
            Value::Text(text) => Some(text.as_str()),
            _ => None,
        }
    }
    let oid = integer(oid)
        .filter(|oid| *oid >= FIRST_NORMAL_OBJECT_ID)
        .ok_or_else(corrupt)?;
    let name = text(name).ok_or_else(corrupt)?.to_string();
    let namespace = namespace_of_oid(
        u32::try_from(integer(namespace).ok_or_else(corrupt)?).map_err(|_| corrupt())?,
    );
    let owner = role_id_from_oid(integer(owner).ok_or_else(corrupt)?).ok_or_else(corrupt)?;
    let argument_types = text(argument_types)
        .ok_or_else(corrupt)?
        .split_whitespace()
        .map(|oid| oid.parse::<crate::typing::Oid>().map_err(|_| corrupt()))
        .collect::<turso_core::Result<Vec<_>>>()?;
    let argument_count =
        usize::try_from(integer(argument_count).ok_or_else(corrupt)?).map_err(|_| corrupt())?;
    if argument_types.len() != argument_count {
        return Err(corrupt());
    }
    let return_type = crate::typing::Oid::try_from(integer(return_type).ok_or_else(corrupt)?)
        .map_err(|_| corrupt())?;
    let names = match argument_names {
        Value::Null => None,
        value => Some(
            parse_text_array_of_texts(text(value).ok_or_else(corrupt)?)
                .filter(|names| names.len() == argument_count)
                .ok_or_else(corrupt)?
                .into_iter()
                .map(|name| match name {
                    Value::Text(name) => Some(name.as_str().to_string()),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()
                .ok_or_else(corrupt)?,
        ),
    };
    let volatility_letter =
        single_letter(text(volatility).ok_or_else(corrupt)?).ok_or_else(corrupt)?;
    let leakproof = flag(integer(leakproof).ok_or_else(corrupt)?).ok_or_else(corrupt)?;
    let strict = flag(integer(strict).ok_or_else(corrupt)?).ok_or_else(corrupt)?;
    match integer(language) {
        Some(language)
            if language == i64::from(SQL_LANGUAGE_OID)
                || language == i64::from(plpgsql_language_oid()) =>
        {
            let Value::Numeric(Numeric::Float(cost)) = cost else {
                return Err(corrupt());
            };
            let volatility = match volatility_letter {
                'i' => FunctionVolatility::Immutable,
                's' => FunctionVolatility::Stable,
                'v' => FunctionVolatility::Volatile,
                _ => return Err(corrupt()),
            };
            let hints = FunctionPlannerHints {
                strict,
                leakproof,
                parallel: single_letter(text(parallel).ok_or_else(corrupt)?).ok_or_else(corrupt)?,
                cost: f64::from(*cost),
            };
            let parameter_names = match names {
                Some(names) => names
                    .into_iter()
                    .map(|name| (!name.is_empty()).then_some(name))
                    .collect(),
                None => vec![None; argument_count],
            };
            let definition = Definition::from_stored(
                crate::typing::Oid::try_from(language).map_err(|_| corrupt())?,
                parameter_names,
                argument_types,
                return_type,
                volatility,
                text(source).ok_or_else(corrupt)?.to_string(),
                hints,
            )?;
            Ok(Function::Sql(Arc::new(SqlFunction::new(
                oid, name, namespace, owner, definition,
            ))))
        }
        Some(language) if language == i64::from(C_LANGUAGE) => {
            // The members of the extensions of this build have no OUT parameter and no default.
            if !matches!(
                (all_argument_types, argument_modes, argument_defaults),
                (Value::Null, Value::Null, Value::Null)
            ) {
                return Err(corrupt());
            }
            let symbol = text(source).ok_or_else(corrupt)?;
            let library = text(library).ok_or_else(corrupt)?;
            let code = crate::extensions::member(library, symbol, &argument_types);
            let row = ProcRow {
                oid: crate::typing::Oid::try_from(oid).map_err(|_| corrupt())?,
                proname: Cow::Owned(name.clone()),
                pronamespace: crate::type_catalog::pg_namespace_oid(namespace),
                provariadic: crate::typing::Oid::try_from(integer(variadic).ok_or_else(corrupt)?)
                    .map_err(|_| corrupt())?,
                prokind: single_letter(text(kind).ok_or_else(corrupt)?).ok_or_else(corrupt)?,
                proleakproof: leakproof,
                proisstrict: strict,
                proretset: flag(integer(returns_set).ok_or_else(corrupt)?).ok_or_else(corrupt)?,
                provolatile: volatility_letter,
                pronargdefaults: usize::try_from(integer(default_count).ok_or_else(corrupt)?)
                    .map_err(|_| corrupt())?,
                prorettype: return_type,
                proargtypes: Cow::Owned(argument_types),
                proallargtypes: None,
                proargmodes: None,
                proargnames: names.map(|names| names.into_iter().map(Cow::Owned).collect()),
                proargdefaults: None,
            };
            Ok(Function::Native(Arc::new(NativeFunction {
                oid,
                name,
                namespace,
                owner,
                row,
                code,
            })))
        }
        _ => Err(corrupt()),
    }
}

fn flag(value: i64) -> Option<bool> {
    match value {
        0 => Some(false),
        1 => Some(true),
        _ => None,
    }
}

fn single_letter(text: &str) -> Option<char> {
    let mut chars = text.chars();
    chars.next().filter(|_| chars.next().is_none())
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
        definition.parameter_names.len(),
        create.argument_count,
        "the statement of function {name} defines another number of parameters"
    );
    match function_to_replace(existing, create.or_replace, name)? {
        // The function keeps its oid, name, schema and owner.
        Some(function) => {
            let row = emit_seek_function(program, &writer, function.oid);
            writer.update(program, &row, &DEFINITION_COLUMNS, |program| {
                emit_definition_columns(program, &row, &definition)
            });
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
            program.emit_int(namespace_oid(namespace), row.column(PRONAMESPACE_COLUMN));
            program.emit_int(role_oid(owner), row.column(PROOWNER_COLUMN));
            emit_constant_columns(program, &row, &definition);
            emit_definition_columns(program, &row, &definition);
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
    depends::emit_dependencies(
        program,
        schema,
        function_dependencies(
            oid,
            namespace,
            &definition.argument_types,
            definition.return_type,
        ),
    )
}

/// The rows of pg_depend of a function, as ProcedureCreate records them.
pub(crate) fn function_dependencies(
    oid: DependOid,
    namespace: NamespaceId,
    argument_types: &[crate::typing::Oid],
    return_type: crate::typing::Oid,
) -> Vec<Dependency> {
    let address = ObjectAddress::function(oid);
    let of_namespace = Dependency {
        dependent: address,
        referenced: ObjectAddress::namespace(namespace_oid(namespace)),
        kind: DependencyKind::Normal,
    };
    let mut types: Vec<i64> = Vec::new();
    for ty in argument_types.iter().chain([&return_type]) {
        if !types.contains(&i64::from(*ty)) {
            types.push(i64::from(*ty));
        }
    }
    let of_types = types.into_iter().map(|ty| Dependency {
        dependent: address,
        referenced: ObjectAddress::of_type(DependOid::Value(ty)),
        kind: DependencyKind::Normal,
    });
    std::iter::once(of_namespace).chain(of_types).collect()
}

/// Emits the deletion of the rows of pg_depend of the functions `oids`.
fn emit_delete_function_dependencies(
    program: &mut ProgramBuilder,
    schema: &Schema,
    oids: &[i64],
) -> turso_core::Result<()> {
    depends::emit_delete_dependencies_of(program, schema, i64::from(PgProc::OID), oids)
}

/// The columns of `pg_proc` that [`emit_definition_columns`] writes.
const DEFINITION_COLUMNS: [usize; 9] = [
    PROCOST_COLUMN,
    PROLEAKPROOF_COLUMN,
    PROISSTRICT_COLUMN,
    PROVOLATILE_COLUMN,
    PROPARALLEL_COLUMN,
    PRORETTYPE_COLUMN,
    PROARGTYPES_COLUMN,
    PROARGNAMES_COLUMN,
    PROSRC_COLUMN,
];

/// Emits the columns of `pg_proc` that every function of a user has, other than its definition.
fn emit_constant_columns(program: &mut ProgramBuilder, row: &RowRegs, definition: &Definition) {
    let argument_count =
        i64::try_from(definition.parameter_names.len()).expect("a function has few parameters");
    for (column, value) in [
        (
            PROLANG_COLUMN,
            Value::from_i64(i64::from(definition.language())),
        ),
        (PROROWS_COLUMN, Value::from_f64(0.0)),
        (PROVARIADIC_COLUMN, Value::from_i64(0)),
        (PROSUPPORT_COLUMN, Value::from_i64(0)),
        (PROKIND_COLUMN, Value::build_text("f")),
        (PROSECDEF_COLUMN, Value::from_i64(0)),
        (PRORETSET_COLUMN, Value::from_i64(0)),
        (PRONARGS_COLUMN, Value::from_i64(argument_count)),
        (PRONARGDEFAULTS_COLUMN, Value::from_i64(0)),
    ] {
        emit_stored_value(program, value, row.column(column));
    }
}

/// Emits the columns of `pg_proc` that `definition` gives.
fn emit_definition_columns(program: &mut ProgramBuilder, row: &RowRegs, definition: &Definition) {
    let letter = |letter: char| Value::build_text(letter.to_string());
    let flag = |flag: bool| Value::from_i64(i64::from(flag));
    let argument_types: Vec<String> = definition
        .argument_types
        .iter()
        .map(|oid| oid.to_string())
        .collect();
    let argument_names = definition
        .parameter_names
        .iter()
        .any(Option::is_some)
        .then(|| {
            let names: Vec<&str> = definition
                .parameter_names
                .iter()
                .map(|name| name.as_deref().unwrap_or_default())
                .collect();
            let mut text = String::new();
            turso_pg_catalog::push_array(&names, &mut text);
            text
        });
    let volatility = match definition.volatility {
        FunctionVolatility::Immutable => 'i',
        FunctionVolatility::Stable => 's',
        FunctionVolatility::Volatile => 'v',
    };
    for (column, value) in [
        (PROCOST_COLUMN, Value::from_f64(definition.hints.cost)),
        (PROLEAKPROOF_COLUMN, flag(definition.hints.leakproof)),
        (PROISSTRICT_COLUMN, flag(definition.hints.strict)),
        (PROVOLATILE_COLUMN, letter(volatility)),
        (PROPARALLEL_COLUMN, letter(definition.hints.parallel)),
        (
            PRORETTYPE_COLUMN,
            Value::from_i64(i64::from(definition.return_type)),
        ),
        (
            PROARGTYPES_COLUMN,
            Value::build_text(argument_types.join(" ")),
        ),
        (
            PROARGNAMES_COLUMN,
            argument_names.map_or(Value::Null, Value::build_text),
        ),
        (PROSRC_COLUMN, Value::build_text(definition.source.clone())),
    ] {
        emit_stored_value(program, value, row.column(column));
    }
}

/// The function that the statement replaces, or None when it makes a new one.
fn function_to_replace(
    existing: Option<Function>,
    or_replace: bool,
    name: &str,
) -> turso_core::Result<Option<Arc<SqlFunction>>> {
    match existing {
        Some(_) if !or_replace => Err(duplicate_function(name)),
        Some(Function::Native(_)) => Err(not_supported(
            "CREATE OR REPLACE FUNCTION on a function of an extension",
        )),
        Some(Function::Sql(function)) => Ok(Some(function)),
        None => Ok(None),
    }
}

/// Fails when `existing`, the function of a schema with the name and the number of parameters of
/// a new function, has other parameter types, or the same ones when `or_replace` is false.
pub(crate) fn check_signature_is_free(
    existing: &Function,
    name: &str,
    argument_types: &[crate::typing::Oid],
    or_replace: bool,
) -> turso_core::Result<()> {
    // FIXME(pg-catalog): the engine's CREATE FUNCTION and DROP FUNCTION statements name a
    // function by schema, name and number of parameters, and `FunctionCatalog` finds it by
    // them. PostgreSQL finds it by oid. Statements that carry the oid would replace this.
    if existing.argument_types() != argument_types {
        return Err(sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!(
                "function {name} already exists with other argument types; \
                 two functions of a schema with the same name and number of arguments \
                 are not supported"
            ),
            None,
        ));
    }
    if !or_replace {
        return Err(duplicate_function(name));
    }
    Ok(())
}

fn duplicate_function(name: &str) -> LimboError {
    sqlstate_error(
        ERRCODE_DUPLICATE_FUNCTION,
        format!("function \"{name}\" already exists with same argument types"),
        None,
    )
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
            Some(Function::Sql(function)) => oids.push(function.oid),
            Some(Function::Native(member)) => {
                return Err(drop_of_member_error(ctx.connection, ctx.schema, member))
            }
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
    let mut oids = Vec::new();
    for function in schema_state(ctx.schema)
        .iter()
        .flat_map(|state| state.functions.in_namespace(namespace))
    {
        if let Function::Native(_) = function {
            return Err(not_supported(
                "DROP SCHEMA of a schema that has a function of an extension",
            ));
        }
        oids.push(function.oid());
    }
    emit_delete_functions(program, ctx.schema, &oids)
}

/// Deletes the rows of the functions with `oids`.
pub(crate) fn emit_delete_functions(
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

/// Opens the stored `pg_proc` table of the main database for writing.
fn open_functions_writer(
    program: &mut ProgramBuilder,
    schema: &Schema,
) -> turso_core::Result<CatalogWriter> {
    CatalogWriter::open_existing(program, schema, crate::catalog_table::catalog::<PgProc>())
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
        format!("{} has no function with oid {oid}", PgProc::NAME),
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
        let function = Function::Sql(Arc::new(SqlFunction::new(
            *oid,
            self.name.clone(),
            self.namespace,
            self.owner,
            self.definition.clone(),
        )));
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
            let Some(Function::Sql(old)) = functions.remove(self.oid) else {
                return Err(LimboError::InternalError(format!(
                    "no SQL function with oid {}",
                    self.oid
                )));
            };
            functions.add(Function::Sql(Arc::new(SqlFunction::new(
                old.oid,
                old.name.clone(),
                old.namespace,
                old.owner,
                self.definition.clone(),
            ))))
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::sqlstate;

    fn a_function_of_an_extension() -> Function {
        let member = &crate::extensions::extension("pgcrypto")
            .expect("this build has pgcrypto")
            .members[0];
        let owner = role_id_from_oid(10).expect("the bootstrap superuser is a role");
        let function = NativeFunction::of_member(member, 16401, namespace_of_oid(2200), owner)
            .expect("a member makes a function");
        Function::Native(Arc::new(function))
    }

    #[test]
    fn a_function_of_an_extension_is_not_replaced() {
        let error = function_to_replace(Some(a_function_of_an_extension()), true, "f")
            .expect_err("a member is not replaced");
        assert_eq!(sqlstate(&error), "0A000");
    }

    #[test]
    fn a_function_of_an_extension_is_not_repeated() {
        let error = function_to_replace(Some(a_function_of_an_extension()), false, "f")
            .expect_err("a member is not repeated");
        assert_eq!(sqlstate(&error), "42723");
    }

    #[test]
    fn a_function_of_an_extension_keeps_the_names_of_its_parameters() {
        let member = &crate::extensions::extension("pgcrypto")
            .expect("this build has pgcrypto")
            .members[0];
        let named: &'static PgProc = Box::leak(Box::new(PgProc {
            proargnames: Some(&["len"]),
            ..*member
        }));
        let owner = role_id_from_oid(10).expect("the bootstrap superuser is a role");
        let function = NativeFunction::of_member(named, 16401, namespace_of_oid(2200), owner)
            .expect("a member makes a function");
        let names = function.row.proargnames.expect("the row has the names");
        assert_eq!(
            names.iter().map(AsRef::as_ref).collect::<Vec<&str>>(),
            ["len"]
        );
    }

    #[test]
    fn a_new_function_replaces_nothing() {
        assert!(function_to_replace(None, false, "f").unwrap().is_none());
    }
}
