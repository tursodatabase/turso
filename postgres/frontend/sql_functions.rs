//! Functions that users define with `CREATE FUNCTION ... LANGUAGE sql`.
//!
//! [`crate::function_catalog`] stores them. CREATE FUNCTION and DROP
//! FUNCTION are checked here, with what PostgreSQL checks, and then run as
//! the engine's statements of the same name, which the frontend's catalog
//! stores.
//!
//! The engine never calls such a function. The body is one SELECT of one
//! expression. The engine asks the dialect, through
//! [`turso_core::Dialect::resolve_sql_function`], for the function that a
//! call names, and compiles the body's expression in place of the call,
//! with the arguments in place of the parameters. PostgreSQL does the same
//! with simple SQL functions. It means that `user_id = auth.uid()` can use
//! an index on `user_id`.

use std::num::NonZeroU32;
use std::sync::Arc;

use crate::typing::{Oid, Typer};
use turso_core::ast;
use turso_core::namespace::{NamespaceId, NamespaceRef, Qualifier};
use turso_core::schema::Schema;
use turso_core::security::roles::RoleId;
use turso_core::{walk_expr_mut, Connection, FunctionScope, LimboError, WalkControl, MAIN_DB_ID};
use turso_pg_catalog::errcodes::{
    ERRCODE_AMBIGUOUS_FUNCTION, ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST, ERRCODE_DUPLICATE_FUNCTION,
    ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INSUFFICIENT_PRIVILEGE,
    ERRCODE_INVALID_FUNCTION_DEFINITION, ERRCODE_INVALID_SCHEMA_NAME, ERRCODE_UNDEFINED_COLUMN,
    ERRCODE_UNDEFINED_FUNCTION, ERRCODE_UNDEFINED_PARAMETER,
};
use turso_pg_catalog::PG_CATALOG_NAMESPACE;
use turso_pg_parser::translator::{
    parse_sql_function_definition, qualified_function_name, split_function_name,
    FunctionPlannerHints, FunctionVolatility, PgCreateFunctionStmt, PgDropFunctionStmt,
    PgFunctionTarget, SqlFunctionDefinition, SqlFunctionParameter,
};

use crate::environment::engine_error;
use crate::error::{not_supported, sqlstate_error};
use crate::namespace::acl::{
    lookup_explicit_namespace, role_has_namespace_privilege, schema_permission_denied,
};
use crate::schema_state;
use crate::typer::PgTyper;

/// A function that a user defined in SQL.
#[derive(Debug)]
pub(crate) struct SqlFunction {
    pub(crate) oid: i64,
    pub(crate) name: String,
    pub(crate) namespace: NamespaceId,
    pub(crate) owner: RoleId,
    /// The number of parameters.
    pub(crate) argument_count: usize,
    /// What the CREATE FUNCTION statement of the function defines. It is
    /// read when the function is made, and not at the first call: a call
    /// can be deep in the compilation of an expression, and the parser
    /// needs a large part of the stack for a deep body.
    pub(crate) definition: Definition,
}

/// What the stored statement of a function defines, read once from its
/// text.
#[derive(Debug, Clone)]
pub(crate) struct Definition {
    pub(crate) parameters: Vec<SqlFunctionParameter>,
    /// The type of each parameter: `pg_proc.proargtypes`.
    pub(crate) argument_types: Vec<Oid>,
    /// The return type as the statement writes it.
    written_return_type: ast::Type,
    /// `pg_proc.prorettype`.
    pub(crate) return_type: Oid,
    pub(crate) volatility: FunctionVolatility,
    /// The body as written.
    pub(crate) source: String,
    /// The expression of the body, with the variable `$n` wherever the
    /// body reads parameter n by number or by name. It has no conversion
    /// to the type of a parameter or to the return type: the typer adds
    /// them when it has the pg_proc row of the function.
    body: ast::Expr,
    pub(crate) hints: FunctionPlannerHints,
}

/// [`turso_core::Dialect::resolve_sql_function`] for the PostgreSQL
/// frontend: the function of a user that a schema of the call has with the
/// name and the number of arguments of the call.
// FIXME(pg-typer-contract): PostgreSQL chooses the function of a call from
// the pg_proc rows of the name by the types of the arguments
// (func_get_detail), and [crate::type_catalog::PgCatalog] gives the typer
// the row of each function of a user. The engine asks for an SQL function
// by its name and the number of its arguments before the typer sees the
// call, and it cannot compile the body of the function that the typer
// chose. A hook that gives the engine the body of a chosen function id
// replaces this lookup.
pub(crate) fn resolve_sql_function(
    scope: &FunctionScope<'_>,
    name: &str,
    argument_count: usize,
) -> turso_core::Result<Option<turso_core::SqlFunction>> {
    let (schema_name, function_name) = split_function_name(name);
    let namespaces = match schema_name {
        // The functions of pg_catalog are built in.
        Some("pg_catalog") => return Ok(None),
        Some(schema_name) => {
            let namespace = schema_namespace(schema_name, scope.qualifiers.get(schema_name))?;
            check_function_schema_usage(scope, namespace, schema_name)?;
            vec![namespace]
        }
        None => search_namespaces(scope.search_order.iter().copied()),
    };
    let Some(state) = schema_state::schema_state(scope.schema) else {
        return Ok(None);
    };
    let Some(function) = namespaces.into_iter().find_map(|namespace| {
        state
            .functions
            .get(namespace, function_name, argument_count)
    }) else {
        return Ok(None);
    };
    let definition = &function.definition;
    let qualified_name = match schema_name {
        Some(_) => name.to_string(),
        None => qualified_function_name(function.schema_name(scope.schema)?, function_name),
    };
    Ok(Some(turso_core::SqlFunction {
        qualified_name,
        return_type: definition.written_return_type.clone(),
        body: definition.body.clone(),
    }))
}

/// Fails with `permission denied for schema` when the call that `scope`
/// looks up needs USAGE on `namespace`, the schema named `name` that
/// qualifies the name of the function, and its role lacks it.
fn check_function_schema_usage(
    scope: &FunctionScope<'_>,
    namespace: NamespaceId,
    name: &str,
) -> turso_core::Result<()> {
    let Some(role) = scope.usage_role else {
        return Ok(());
    };
    if role_has_namespace_privilege(scope.schema, namespace, role, ast::Privilege::Usage) {
        return Ok(());
    }
    Err(schema_permission_denied(name, ast::Privilege::Usage))
}

/// The namespace of schema `name`, given `qualifier`, which is what looking
/// the name up found. The name of a database, like main, is not the name of
/// a schema.
fn schema_namespace(name: &str, qualifier: Option<Qualifier>) -> turso_core::Result<NamespaceId> {
    match qualifier {
        Some(qualifier) if !qualifier.is_database() && qualifier.database_id() == MAIN_DB_ID => {
            Ok(qualifier.target.id)
        }
        _ => Err(crate::session::undefined_schema(name)),
    }
}

/// The schemas that a function name without a schema is looked up in, first
/// to last, given the namespaces of the search path.
fn search_namespaces(search_order: impl IntoIterator<Item = NamespaceRef>) -> Vec<NamespaceId> {
    search_order
        .into_iter()
        .filter(|namespace| namespace.database_id == MAIN_DB_ID && !namespace.id.is_root())
        .map(|namespace| namespace.id)
        .collect()
}

/// Checks a CREATE FUNCTION statement as PostgreSQL does, and returns the
/// engine's statement that stores the function in the schema that it goes
/// in.
pub(crate) fn create_statement(
    conn: &Arc<Connection>,
    stmt: &PgCreateFunctionStmt,
) -> turso_core::Result<ast::Stmt> {
    let (schema_name, namespace) = creation_namespace(conn, stmt.schema.as_deref(), "a function")?;
    // A type name with a schema needs the USAGE of the role on the schema,
    // as for a column type.
    let typer = schema_typer(&conn.current_schema())
        .role_typer(conn.current_role(), crate::typer::session_search_path(conn));
    let definition = Definition::new(stmt.definition.clone(), &typer)?;
    typer
        .check_procedure_signature(definition.return_type, &definition.argument_types)
        .map_err(engine_error)?;
    check_name_is_not_built_in(&stmt.name, definition.parameters.len())?;

    let argument_count = definition.parameters.len();
    let schema = conn.current_schema();
    let existing = schema_state::schema_state(&schema)
        .and_then(|state| state.functions.get(namespace, &stmt.name, argument_count));
    if let Some(existing) = existing {
        let existing_definition = &existing.definition;
        if existing_definition.argument_types != definition.argument_types {
            return Err(sqlstate_error(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                format!(
                    "function {} already exists with other argument types; \
                     two functions of a schema with the same name and number of arguments \
                     are not supported",
                    stmt.name
                ),
                None,
            ));
        }
        if !stmt.or_replace {
            return Err(sqlstate_error(
                ERRCODE_DUPLICATE_FUNCTION,
                format!(
                    "function \"{}\" already exists with same argument types",
                    stmt.name
                ),
                None,
            ));
        }
        // As in PostgreSQL's ProcedureCreate, only an owner may replace the
        // function, and that comes before the checks of the new definition.
        check_owner(conn, &schema, existing)?;
        if existing_definition.return_type != definition.return_type {
            return Err(crate::error::sqlstate_error_with_hint(
                ERRCODE_INVALID_FUNCTION_DEFINITION,
                "cannot change return type of existing function",
                format!(
                    "Use DROP FUNCTION {} first.",
                    existing.signature(conn, &schema)?
                ),
            ));
        }
        // PostgreSQL's ProcedureCreate refuses to rename a parameter that
        // has a name, because a call can name the parameter.
        for (position, old) in existing_definition.parameters.iter().enumerate() {
            let Some(old_name) = &old.name else {
                continue;
            };
            let new_name = definition
                .parameters
                .get(position)
                .and_then(|parameter| parameter.name.as_ref());
            if new_name != Some(old_name) {
                return Err(crate::error::sqlstate_error_with_hint(
                    ERRCODE_INVALID_FUNCTION_DEFINITION,
                    format!("cannot change name of input parameter \"{old_name}\""),
                    format!(
                        "Use DROP FUNCTION {} first.",
                        existing.signature(conn, &schema)?
                    ),
                ));
            }
        }
    }
    // PostgreSQL's validator of SQL functions checks the types after the
    // checks of an existing function, and then the body, which the engine
    // binds and types with these types.
    let has_polymorphic_argument = typer
        .check_sql_function_types(definition.return_type, &definition.argument_types)
        .map_err(engine_error)?;
    check_body_does_not_call_itself(&definition.body, &schema_name, &stmt.name, argument_count)?;
    let types = (!has_polymorphic_argument).then(|| ast::FunctionTypes {
        parameters: definition
            .argument_types
            .iter()
            .map(|&oid| ast::DialectType::plain(ast::TypeId(oid)))
            .collect(),
        result: ast::DialectType::plain(ast::TypeId(definition.return_type)),
    });
    let body = Box::new(definition.body.clone());
    crate::session::session_state(conn)?.keep_created_function(&stmt.sql, definition);
    Ok(ast::Stmt::CreateFunction {
        or_replace: stmt.or_replace,
        name: qualified_name(&schema_name, &stmt.name),
        argument_count,
        body,
        types,
        sql: stmt.sql.clone(),
    })
}

/// Fails when `body`, the body of the function `name` of schema `schema`
/// with `argument_count` parameters, calls the function itself.
// FIXME(pg-fmgr-sql): PostgreSQL's validator analyzes the body after it
// stored the function, so a call of the function itself finds it, and the
// executor of SQL functions runs such a call. PostgreSQL 18.7 accepts
// `CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT f()'`, and the
// call `SELECT f()` gives 54001 (stack depth limit exceeded). The engine checks the body
// before the catalog stores the function, and it inlines each call, which
// cannot end for a function that calls itself. This finds the call by its
// name. A typer that sees the new function, and an executor of SQL
// functions, replace this refusal.
fn check_body_does_not_call_itself(
    body: &ast::Expr,
    schema: &str,
    name: &str,
    argument_count: usize,
) -> turso_core::Result<()> {
    let qualified = format!("{schema}.{name}");
    let mut calls_itself = false;
    turso_core::walk_expr(body, &mut |expr| {
        if let ast::Expr::FunctionCall {
            name: called, args, ..
        } = expr
        {
            let called = called.as_str();
            if (called == name || called == qualified) && args.len() == argument_count {
                calls_itself = true;
            }
        }
        Ok(WalkControl::Continue)
    })?;
    if calls_itself {
        return Err(not_supported(format!(
            "a call of the SQL function {name} that calls itself"
        )));
    }
    Ok(())
}

/// What the CREATE FUNCTION statement with the text `sql` defines.
/// [`create_statement`] kept it when it translated the statement. A
/// statement that did not come from there is parsed.
pub(crate) fn created_definition(conn: &Connection, sql: &str) -> turso_core::Result<Definition> {
    if let Some(definition) = crate::session::session_state(conn)?.take_created_function(sql) {
        return Ok(definition);
    }
    let (_, parsed) = parse_sql_function_definition(sql).map_err(|error| {
        // The translator parsed this CREATE FUNCTION before it reached
        // the engine, so a failure here is an internal error.
        LimboError::InternalError(format!(
            "the text of CREATE FUNCTION does not parse again: {error}"
        ))
    })?;
    Definition::new(parsed, &searching_typer(conn, &conn.current_schema()))
}

/// The name of function `name` of schema `schema`, as the engine's
/// statements name it.
fn qualified_name(schema: &str, name: &str) -> ast::QualifiedName {
    ast::QualifiedName::fullname(
        ast::Name::exact(schema.to_string()),
        ast::Name::exact(name.to_string()),
    )
}

/// The namespace of the schema of function `name`, as the engine's
/// statements name it: the schema that the name has, or else the first
/// schema of the search path.
pub(crate) fn function_namespace(
    conn: &Connection,
    name: &ast::QualifiedName,
) -> turso_core::Result<NamespaceId> {
    let schema = name.namespace.as_ref().map(|schema| schema.as_str());
    creation_namespace(conn, schema, "a function").map(|(_, namespace)| namespace)
}

/// The name of the schema that CREATE FUNCTION makes a function in: the
/// one the statement names, or else the first schema of the search path.
pub(crate) fn creation_schema_name(
    conn: &Connection,
    schema: Option<&str>,
) -> turso_core::Result<String> {
    creation_namespace(conn, schema, "a function").map(|(name, _)| name)
}

/// The name and the namespace of the schema that a statement makes `what`
/// (such as "a function") in: the one the statement names, or else the
/// first schema of the search path.
pub(crate) fn creation_namespace(
    conn: &Connection,
    schema: Option<&str>,
    what: &str,
) -> turso_core::Result<(String, NamespaceId)> {
    let qualifier = match schema {
        // PostgreSQL lets a superuser make a function in these schemas.
        // tursopg keeps no objects of users in them.
        Some(schema)
            if crate::catalog::builtin_schemas().any(|(_, built_in)| built_in == schema) =>
        {
            return Err(not_supported(format!("{what} in the schema {schema}")));
        }
        Some(schema) => {
            let namespace = schema_namespace(schema, conn.qualifier(schema))?;
            return Ok((schema.to_string(), namespace));
        }
        None => conn.search_order().into_iter().next().ok_or_else(|| {
            sqlstate_error(
                ERRCODE_INVALID_SCHEMA_NAME,
                "no schema has been selected to create in",
                None,
            )
        })?,
    };
    let name = qualifier.name.clone();
    let namespace = schema_namespace(&name, Some(qualifier))?;
    Ok((name, namespace))
}

/// Fails when pg_catalog has a function with the name `name` that takes
/// `argument_count` arguments.
// FIXME(pg-typer-contract): PostgreSQL creates the function, and a call
// chooses between the two rows of pg_proc by the types of the arguments:
// `left(integer, integer)` of a user is called for two integers. The engine
// looks an SQL function up by its name and the number of its arguments
// before the typer chooses ([resolve_sql_function]), so the function of the
// user would take every call of the built-in function. A function that the
// typer chooses replaces the refusal.
fn check_name_is_not_built_in(name: &str, argument_count: usize) -> turso_core::Result<()> {
    let is_built_in = turso_pg_catalog::PG_PROC.iter().any(|function| {
        let count =
            |count: i16| usize::try_from(count).expect("a count in pg_proc is not negative");
        let most = count(function.pronargs);
        let fewest = most - count(function.pronargdefaults);
        // The last parameter of a VARIADIC function takes one argument
        // or more.
        let takes_the_arguments = (fewest..=most).contains(&argument_count)
            || (function.provariadic != 0 && argument_count > most);
        function.pronamespace == PG_CATALOG_NAMESPACE
            && function.proname == name
            && takes_the_arguments
    });
    if is_built_in {
        return Err(sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!(
                "a function with the name and number of parameters of the built-in \
                 function {name} is not supported"
            ),
            None,
        ));
    }
    Ok(())
}

/// Looks up the functions of a DROP FUNCTION statement as PostgreSQL does,
/// and returns the engine's statement that deletes them, or None when IF
/// EXISTS skips every one.
pub(crate) fn drop_statement(
    conn: &Arc<Connection>,
    stmt: &PgDropFunctionStmt,
) -> turso_core::Result<Option<ast::Stmt>> {
    let schema = conn.current_schema();
    let mut dropped: Vec<Arc<SqlFunction>> = Vec::new();
    for target in &stmt.functions {
        if let Some(built_in) = find_built_in_function(conn, &schema, target)? {
            return Err(sqlstate_error(
                ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST,
                format!(
                    "cannot drop function {built_in} because it is required by the database system"
                ),
                None,
            ));
        }
        match find_named_function(conn, &schema, target, stmt.if_exists)? {
            // PostgreSQL drops a function once when the statement names it
            // more than once.
            Some(function) if dropped.iter().any(|dropped| dropped.oid == function.oid) => {}
            Some(function) => {
                // PostgreSQL checks the owner of each function when it has
                // found the function, before it looks for dependent objects.
                check_owner(conn, &schema, &function)?;
                dropped.push(function);
            }
            None if stmt.if_exists => {}
            None => return Err(undefined_function(conn, &schema, target)),
        }
    }
    let mut functions = Vec::with_capacity(dropped.len());
    let mut dependents = Vec::new();
    for function in &dropped {
        let schema_name = function.schema_name(&schema)?;
        let signature = function.signature(conn, &schema)?;
        for dependent in dependents_of(&schema, function, schema_name, None)? {
            // PostgreSQL drops the dependent object too, or the default of
            // a column, which tursopg cannot do.
            if stmt.cascade {
                return Err(not_supported(format!(
                    "DROP FUNCTION ... CASCADE when an object depends on the function \
                     ({dependent} depends on function {signature})"
                )));
            }
            dependents.push(format!("{dependent} depends on function {signature}"));
        }
        let argument_types = function
            .definition
            .argument_types
            .iter()
            .map(|&oid| type_name(conn, &schema, oid))
            .collect::<turso_core::Result<_>>()?;
        functions.push(ast::FunctionSignature {
            name: qualified_name(schema_name, &function.name),
            argument_types: Some(argument_types),
        });
    }
    if let [function] = dropped.as_slice() {
        if !dependents.is_empty() {
            return Err(LimboError::dependent_objects(
                format!("function {}", function.signature(conn, &schema)?),
                dependents,
            ));
        }
    } else if !dependents.is_empty() {
        return Err(crate::error::several_dropped_objects_have_dependents(
            LimboError::dependent_objects(String::new(), dependents),
        ));
    }
    Ok((!functions.is_empty()).then_some(ast::Stmt::DropFunction {
        if_exists: stmt.if_exists,
        functions,
    }))
}

/// Fails when the current role is not an owner of `function`, as DROP
/// FUNCTION and COMMENT ON FUNCTION need.
pub(crate) fn check_owner(
    conn: &Connection,
    schema: &Schema,
    function: &SqlFunction,
) -> turso_core::Result<()> {
    if conn.current_role_is_superuser()
        || crate::roles::schema_roles(schema).has_privileges_of(conn.current_role(), function.owner)
    {
        return Ok(());
    }
    Err(sqlstate_error(
        ERRCODE_INSUFFICIENT_PRIVILEGE,
        format!("must be owner of function {}", function.name),
        None,
    ))
}

/// Fails when `target` names a built-in function of PostgreSQL, which
/// tursopg keeps no comment for.
pub(crate) fn check_is_not_built_in(
    conn: &Connection,
    schema: &Schema,
    target: &PgFunctionTarget,
) -> turso_core::Result<()> {
    match find_built_in_function(conn, schema, target)? {
        Some(built_in) => Err(not_supported(format!(
            "COMMENT ON the built-in function {built_in}"
        ))),
        None => Ok(()),
    }
}

/// The built-in function of PostgreSQL that `target` names, as DROP
/// FUNCTION and COMMENT ON FUNCTION find it, written as an error message
/// names a function, such as `lower(text)`. None when `target` names no
/// built-in function. The built-in functions are in the schema pg_catalog,
/// which a name without a schema looks in before the search path.
// FIXME(pg-catalog): A name without a list of types finds a built-in
// function only when no function of a user has the name. PostgreSQL's
// LookupFuncWithArgs looks the name up in pg_proc over pg_catalog and the
// search path together. That lookup would replace this function and
// find_named_function.
fn find_built_in_function(
    conn: &Connection,
    schema: &Schema,
    target: &PgFunctionTarget,
) -> turso_core::Result<Option<String>> {
    if target
        .schema
        .as_deref()
        .is_some_and(|schema| schema != "pg_catalog")
    {
        return Ok(None);
    }
    let argument_types = match &target.argument_types {
        Some(types) => Some(type_oids(&searching_typer(conn, schema), types)?),
        None => None,
    };
    let mut built_in = turso_pg_catalog::PG_PROC.iter().filter(|function| {
        // An aggregate or a procedure is not dropped as a function.
        function.pronamespace == PG_CATALOG_NAMESPACE
            && matches!(function.prokind, 'f' | 'w')
            && function.proname == target.name
            && argument_types
                .as_ref()
                .is_none_or(|types| types.as_slice() == function.proargtypes)
    });
    let Some(function) = built_in.next() else {
        return Ok(None);
    };
    // A name without a list of types has to name one function.
    let of_user = target.schema.is_none()
        && target.argument_types.is_none()
        && !matches!(find_named_function(conn, schema, target, true), Ok(None));
    if built_in.next().is_some() || of_user {
        return Err(sqlstate_error(
            ERRCODE_AMBIGUOUS_FUNCTION,
            format!("function name \"{}\" is not unique", target.name),
            None,
        ));
    }
    let types = function
        .proargtypes
        .iter()
        .map(|&oid| type_name(conn, schema, oid))
        .collect::<turso_core::Result<Vec<String>>>()?;
    Ok(Some(format!("{}({})", function.proname, types.join(","))))
}

/// The oid of each type of `types`, which a statement lists for the
/// parameters of a function (PostgreSQL's LookupTypeNameOid), found by
/// `typer`. Fails with the error of PostgreSQL for a type that does not
/// exist.
fn type_oids(typer: &Typer, types: &[ast::Type]) -> turso_core::Result<Vec<Oid>> {
    types
        .iter()
        .map(|ty| {
            typer
                .column_type(ty, None)
                .map(|value_type| value_type.ty.id.0)
                .map_err(engine_error)
        })
        .collect()
}

/// A description of each object with an expression stored in `schema` that
/// calls `function`, a function of the schema named `schema_name`: a
/// default, a CHECK constraint, a policy or a view. An object of namespace
/// `outside` does not count. Without the function, such an object could not
/// be used. PostgreSQL records such a use in pg_depend and refuses the
/// DROP. The body of another function is not such a use: PostgreSQL drops a
/// function that the body of another one calls.
// FIXME(pg-depend): This finds the uses of a function by the name that a
// stored expression has for the call, which [`resolve_sql_function`] gives
// with the schema of the function. A pg_depend table, with a row for each function
// that a stored expression calls, would replace the search.
fn dependents_of(
    schema: &Schema,
    function: &SqlFunction,
    schema_name: &str,
    outside: Option<NamespaceId>,
) -> turso_core::Result<Vec<String>> {
    let mut dependents: Vec<String> = Vec::new();
    turso_core::walk_schema_expressions(
        schema,
        &crate::catalog::PostgresDialect,
        &mut |owner_namespace, owner, expr| {
            if let ast::Expr::FunctionCall { name, args, .. } = expr {
                let is_call = args.len() == function.argument_count
                    && split_function_name(name.as_str())
                        == (Some(schema_name), function.name.as_str());
                if is_call && outside != Some(owner_namespace) {
                    let owner = owner.to_string();
                    if !dependents.contains(&owner) {
                        dependents.push(owner);
                    }
                }
            }
            Ok(WalkControl::Continue)
        },
    )?;
    Ok(dependents)
}

/// The error for `target`, a function that does not exist. PostgreSQL's
/// LookupFuncWithArgs looks up each type that the statement lists before it
/// looks for the function, so a type that does not exist is the error.
pub(crate) fn undefined_function(
    conn: &Connection,
    schema: &Schema,
    target: &PgFunctionTarget,
) -> LimboError {
    let name = match &target.schema {
        Some(schema) => format!("{schema}.{}", target.name),
        None => target.name.clone(),
    };
    let Some(types) = &target.argument_types else {
        return sqlstate_error(
            ERRCODE_UNDEFINED_FUNCTION,
            format!("could not find a function named \"{name}\""),
            None,
        );
    };
    let types = match type_oids(&searching_typer(conn, schema), types) {
        Ok(types) => types,
        Err(error) => return error,
    };
    let types = match types
        .into_iter()
        .map(|oid| type_name(conn, schema, oid))
        .collect::<turso_core::Result<Vec<String>>>()
    {
        Ok(types) => types,
        Err(error) => return error,
    };
    sqlstate_error(
        ERRCODE_UNDEFINED_FUNCTION,
        format!("function {name}({}) does not exist", types.join(", ")),
        None,
    )
}

/// The function that `target` names, which DROP FUNCTION or COMMENT ON
/// FUNCTION finds as PostgreSQL does, or None when there is none.
/// `if_exists` makes a schema that does not exist find no function.
pub(crate) fn find_named_function(
    conn: &Connection,
    schema: &Schema,
    target: &PgFunctionTarget,
    if_exists: bool,
) -> turso_core::Result<Option<Arc<SqlFunction>>> {
    let Some(state) = schema_state::schema_state(schema) else {
        return Ok(None);
    };
    let argument_types = match &target.argument_types {
        Some(types) => Some(type_oids(&searching_typer(conn, schema), types)?),
        None => None,
    };
    let namespaces = match &target.schema {
        // PostgreSQL does not report a missing schema for DROP FUNCTION IF
        // EXISTS.
        Some(name) => match lookup_explicit_namespace(conn, name, if_exists)? {
            Some(namespace) => vec![namespace],
            None => return Ok(None),
        },
        None => search_namespaces(
            conn.search_order()
                .into_iter()
                .map(|qualifier| qualifier.target),
        ),
    };
    for namespace in namespaces {
        let mut functions = state
            .functions
            .iter()
            .filter(|function| function.namespace == namespace && function.name == target.name)
            .filter(|function| {
                argument_types
                    .as_ref()
                    .is_none_or(|types| function.has_argument_types(types))
            });
        let Some(function) = functions.next() else {
            continue;
        };
        if functions.next().is_some() {
            return Err(sqlstate_error(
                ERRCODE_AMBIGUOUS_FUNCTION,
                format!("function name \"{}\" is not unique", target.name),
                None,
            ));
        }
        return Ok(Some(Arc::clone(function)));
    }
    Ok(None)
}

/// A description of the first object outside `namespace` that calls a
/// function of `namespace`, such as `the default of column v in table t
/// depends on function f()`. DROP SCHEMA ... CASCADE drops the functions of
/// the schema, and PostgreSQL drops such an object, or the default of a
/// column, with them.
pub(crate) fn dependent_on_schema_functions(
    conn: &Connection,
    namespace: NamespaceId,
) -> turso_core::Result<Option<String>> {
    let schema = conn.current_schema();
    let Some(state) = schema_state::schema_state(&schema) else {
        return Ok(None);
    };
    for function in state.functions.in_namespace(namespace) {
        let schema_name = function.schema_name(&schema)?;
        if let Some(dependent) = dependents_of(&schema, function, schema_name, Some(namespace))?
            .into_iter()
            .next()
        {
            return Ok(Some(format!(
                "{dependent} depends on function {}",
                function.signature(conn, &schema)?
            )));
        }
    }
    Ok(None)
}

/// Whether a function of a user in any schema has the name `name`.
pub(crate) fn user_function_is_named(conn: &Connection, name: &str) -> bool {
    let schema = conn.current_schema();
    schema_state::schema_state(&schema)
        .is_some_and(|state| state.functions.iter().any(|function| function.name == name))
}

pub(crate) fn schema_has_functions(conn: &Connection, namespace: NamespaceId) -> bool {
    let schema = conn.current_schema();
    schema_state::schema_state(&schema)
        .is_some_and(|state| state.functions.in_namespace(namespace).next().is_some())
}

impl SqlFunction {
    /// The function with `oid` that a row of the functions table stores,
    /// whose CREATE FUNCTION statement is `sql`. `name` and
    /// `argument_count` are the name and the number of parameters that the
    /// row has, and `argument_types` and `return_type` the oids of its
    /// types. Fails when `sql` cannot be read, or defines another name or
    /// number of parameters: the row is damaged.
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn from_stored(
        oid: i64,
        name: String,
        namespace: NamespaceId,
        owner: RoleId,
        argument_count: usize,
        argument_types: Vec<Oid>,
        return_type: Oid,
        sql: &str,
    ) -> turso_core::Result<Self> {
        let definition = parse_sql_function_definition(sql)
            .map_err(|error| {
                LimboError::Corrupt(format!(
                    "the stored definition of function {name} cannot be read: {error}"
                ))
            })
            .and_then(|(defined_name, parsed)| {
                // A call finds the function by the name and the number of
                // parameters of the row, and the engine puts the body of the
                // statement in place of the call. With fewer parameters in
                // the row than in the statement, the body would read an
                // argument that the call does not have.
                let defined_count = parsed.parameters.len();
                if defined_name != name
                    || defined_count != argument_count
                    || argument_types.len() != argument_count
                {
                    return Err(LimboError::Corrupt(format!(
                        "the row of function {name} with {argument_count} parameters has the \
                         definition of function {defined_name} with {defined_count} parameters"
                    )));
                }
                Definition::of_stored_types(parsed, argument_types, return_type)
            })?;
        Ok(Self {
            oid,
            name,
            namespace,
            owner,
            argument_count,
            definition,
        })
    }

    /// The function with `oid` that a CREATE FUNCTION statement defines as
    /// `definition`.
    pub(crate) fn new(
        oid: i64,
        name: String,
        namespace: NamespaceId,
        owner: RoleId,
        definition: Definition,
    ) -> Self {
        Self {
            oid,
            name,
            namespace,
            owner,
            argument_count: definition.parameters.len(),
            definition,
        }
    }

    /// The name of the schema of the function, which is in `schema`.
    fn schema_name<'a>(&self, schema: &'a Schema) -> turso_core::Result<&'a str> {
        schema.namespace_name(self.namespace).ok_or_else(|| {
            LimboError::InternalError(format!(
                "function {} is in a schema without a name",
                self.name
            ))
        })
    }

    /// The function, which is in `schema`, as an error message for `conn`
    /// names it, as PostgreSQL's format_procedure does: its name and the
    /// types of its parameters with a comma and no space between them. The
    /// name has the schema when a name without one does not find the
    /// function on the search path of `conn`, so that a statement with the
    /// name from the message finds the function.
    fn signature(&self, conn: &Connection, schema: &Schema) -> turso_core::Result<String> {
        let definition = &self.definition;
        let types = definition
            .argument_types
            .iter()
            .map(|&oid| type_name(conn, schema, oid))
            .collect::<turso_core::Result<Vec<String>>>()?;
        let without_schema = PgFunctionTarget {
            schema: None,
            name: self.name.clone(),
            argument_types: Some(
                definition
                    .parameters
                    .iter()
                    .map(|parameter| parameter.ty.clone())
                    .collect(),
            ),
        };
        let is_visible = find_named_function(conn, schema, &without_schema, true)?
            .is_some_and(|found| found.oid == self.oid);
        let name = if is_visible {
            self.name.clone()
        } else {
            format!("{}.{}", self.schema_name(schema)?, self.name)
        };
        Ok(format!("{name}({})", types.join(",")))
    }

    /// Whether the parameters of the function have the types `types`
    /// (`pg_proc.proargtypes`).
    fn has_argument_types(&self, types: &[Oid]) -> bool {
        self.definition.argument_types == types
    }
}

impl Definition {
    /// The expression of the body, with the variable `$n` wherever the body
    /// reads parameter n.
    pub(crate) fn body(&self) -> &ast::Expr {
        &self.body
    }

    /// Checks the definition that a CREATE FUNCTION statement gives, looks
    /// the types up in pg_type with `typer` (LookupTypeNameOid, with the
    /// search path of the statement) and numbers the parameters that the
    /// body reads by name. The engine binds and types the body when it runs
    /// the statement.
    fn new(parsed: SqlFunctionDefinition, typer: &Typer) -> turso_core::Result<Self> {
        let argument_types = parsed
            .parameters
            .iter()
            .map(|parameter| {
                typer
                    .sql_function_parameter_type(&parameter.ty)
                    .map_err(engine_error)
            })
            .collect::<turso_core::Result<Vec<Oid>>>()?;
        let return_type = type_oids(typer, std::slice::from_ref(&parsed.return_type))?[0];
        Self::with_types(parsed, argument_types, return_type)
    }

    /// The definition of a stored function: the row has the oids of the
    /// types (`proargtypes` and `prorettype`), as pg_proc has them, so the
    /// search path of a later session does not change them.
    fn of_stored_types(
        parsed: SqlFunctionDefinition,
        argument_types: Vec<Oid>,
        return_type: Oid,
    ) -> turso_core::Result<Self> {
        Self::with_types(parsed, argument_types, return_type)
    }

    fn with_types(
        parsed: SqlFunctionDefinition,
        argument_types: Vec<Oid>,
        return_type: Oid,
    ) -> turso_core::Result<Self> {
        let SqlFunctionDefinition {
            parameters,
            return_type: written_return_type,
            volatility,
            source,
            mut body,
            hints,
        } = parsed;
        assert_eq!(
            argument_types.len(),
            parameters.len(),
            "a function has one type for each parameter"
        );
        walk_expr_mut(&mut body, &mut |expr| {
            match expr {
                ast::Expr::Id(name) => {
                    let Some(position) = parameters
                        .iter()
                        .position(|parameter| parameter.name.as_deref() == Some(name.as_str()))
                    else {
                        return Err(sqlstate_error(
                            ERRCODE_UNDEFINED_COLUMN,
                            format!("column \"{}\" does not exist", name.as_str()),
                            None,
                        ));
                    };
                    let index = u32::try_from(position + 1).expect("a function has few parameters");
                    *expr = ast::Expr::Parameter(ast::Parameter {
                        index: NonZeroU32::new(index).expect("a parameter number is not zero"),
                        kind: ast::ParameterKind::Numbered,
                    });
                    return Ok(WalkControl::SkipChildren);
                }
                ast::Expr::Parameter(variable) => {
                    let number = variable.index.get() as usize;
                    if number > parameters.len() {
                        return Err(sqlstate_error(
                            ERRCODE_UNDEFINED_PARAMETER,
                            format!("there is no parameter ${number}"),
                            None,
                        ));
                    }
                    return Ok(WalkControl::SkipChildren);
                }
                ast::Expr::Qualified(..) | ast::Expr::DoublyQualified(..) => {
                    return Err(not_supported("a name with a qualifier in a function body"));
                }
                // PostgreSQL does not put a body with a subquery in place of
                // the call. It runs the body as a query of its own for each
                // call, so the subquery sees or does not see the changes of
                // the calling statement as the volatility of the function
                // says. An inlined body cannot do that.
                ast::Expr::Subquery(_) | ast::Expr::Exists(_) | ast::Expr::InSelect { .. } => {
                    return Err(not_supported("a subquery in a function body"));
                }
                _ => {}
            }
            Ok(WalkControl::Continue)
        })?;
        Ok(Self {
            parameters,
            argument_types,
            written_return_type,
            return_type,
            volatility,
            source,
            body,
            hints,
        })
    }
}

/// The name of the type `oid` as PostgreSQL's format_type_be gives it in a
/// message: with its schema when the search path of `conn` does not find
/// the type by its name alone.
pub(crate) fn type_name(
    conn: &Connection,
    schema: &Schema,
    oid: Oid,
) -> turso_core::Result<String> {
    searching_typer(conn, schema)
        .format_type_be(oid)
        .map_err(engine_error)
}

/// The typer of the schema state of `schema` with the search path of the
/// session of `conn`, which finds a type of a user by its name alone as
/// PostgreSQL's LookupTypeNameOid does, and names a type as format_type_be
/// does.
pub(crate) fn searching_typer(conn: &Connection, schema: &Schema) -> Typer {
    schema_typer(schema)
        .typer()
        .searching(crate::typer::session_search_path(conn))
}

/// The typer of the schema state of `schema`. A schema without a state
/// is a database that the frontend never opened writable, which has only
/// the built-in types.
pub(crate) fn schema_typer(schema: &Schema) -> &PgTyper {
    match schema_state::schema_state(schema) {
        Some(state) => state.typer(),
        None => PgTyper::of_no_database(),
    }
}
