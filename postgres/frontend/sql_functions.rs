//! Functions that users define with `CREATE FUNCTION ... LANGUAGE sql`, and
//! trigger functions that users define in PL/pgSQL.
//!
//! [`crate::function_catalog`] stores them. CREATE FUNCTION and DROP
//! FUNCTION are checked here, with what PostgreSQL checks, and then run as
//! the engine's statements of the same name, which the frontend's catalog
//! stores.
//!
//! The engine never calls such a function. The body of a function in SQL is
//! one SELECT of one expression. When the typer chooses such a function for a
//! call, the engine gets the body through
//! [`turso_core::DialectTyper::sql_function_body`] and compiles the body's
//! expression in place of the call, with the arguments in place of the
//! parameters. PostgreSQL does the same with simple SQL functions. It means
//! that `user_id = auth.uid()` can use an index on `user_id`.
//!
//! PostgreSQL runs a trigger function only as a trigger, and tursopg refuses
//! each call of one in SQL.

use std::num::NonZeroU32;
use std::sync::Arc;

use crate::typing::{Oid, TyperState};
use turso_core::ast;
use turso_core::namespace::{NamespaceId, NamespaceRef, Qualifier};
use turso_core::schema::{RelationKind, Schema};
use turso_core::security::roles::RoleId;
use turso_core::{walk_expr_mut, Connection, LimboError, WalkControl, MAIN_DB_ID};
use turso_pg_catalog::{CatalogTable as _, PgProc, PG_CATALOG_NAMESPACE};
use turso_pg_parser::errcodes::{
    ERRCODE_AMBIGUOUS_FUNCTION, ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST, ERRCODE_DUPLICATE_FUNCTION,
    ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INSUFFICIENT_PRIVILEGE,
    ERRCODE_INVALID_FUNCTION_DEFINITION, ERRCODE_INVALID_SCHEMA_NAME, ERRCODE_UNDEFINED_COLUMN,
    ERRCODE_UNDEFINED_FUNCTION, ERRCODE_UNDEFINED_PARAMETER,
};
use turso_pg_parser::translator::{
    parse_function_definition, FunctionBody, FunctionDefinition, FunctionPlannerHints,
    FunctionVolatility, PgCreateFunctionStmt, PgDropFunctionStmt, PgFunctionTarget,
};

use crate::depends::{self, Address};
use crate::error::{not_supported, sqlstate_error};
use crate::functions::lsyscache::TRIGGEROID;
use crate::namespace::acl::lookup_explicit_namespace;
use crate::schema_state;
use crate::typer::PgTyper;

/// A function that a user defined in SQL, or a trigger function that a user
/// defined in PL/pgSQL.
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
    /// `pg_proc.proargnames`: the name of each parameter that has one.
    pub(crate) parameter_names: Vec<Option<String>>,
    /// `pg_proc.proargtypes`.
    pub(crate) argument_types: Vec<Oid>,
    /// `pg_proc.prorettype`.
    pub(crate) return_type: Oid,
    pub(crate) volatility: FunctionVolatility,
    /// The body as written.
    pub(crate) source: String,
    /// For a function in SQL, the body, with `$n` wherever it reads parameter n by number or
    /// name. The typer adds the casts to the parameter and return types.
    body: FunctionBody,
    pub(crate) hints: FunctionPlannerHints,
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
    // A schema-qualified type name needs USAGE on the schema, as for a column type.
    let typer = schema_typer(&conn.current_schema())
        .role_typer(conn.current_role(), crate::typer::session_search_path(conn));
    let definition = Definition::new(stmt.definition.clone(), &typer)?;
    typer.check_procedure_signature(definition.return_type, &definition.argument_types)?;

    let argument_count = definition.parameter_names.len();
    let schema = conn.current_schema();
    let existing = schema_state::schema_state(&schema)
        .and_then(|state| state.functions.get(namespace, &stmt.name, argument_count));
    if let Some(existing) = existing {
        let existing_definition = &existing.definition;
        // FIXME(pg-catalog): the engine's CREATE FUNCTION and DROP FUNCTION statements name a
        // function by schema, name and number of parameters, and `FunctionCatalog` finds it by
        // them. PostgreSQL finds it by oid. Statements that carry the oid would replace this.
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
        check_owner(conn, &schema, existing.owner, &existing.name)?;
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
        for (position, old_name) in existing_definition.parameter_names.iter().enumerate() {
            let Some(old_name) = old_name else {
                continue;
            };
            let new_name = definition
                .parameter_names
                .get(position)
                .and_then(Option::as_ref);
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
    // PostgreSQL checks the types after the existing-function checks, then the body. The
    // parser checked the body of a trigger function with the PL/pgSQL compiler of PostgreSQL.
    let has_polymorphic_argument = match definition.sql_body() {
        Some(body) => {
            let has_polymorphic_argument = typer
                .check_sql_function_types(definition.return_type, &definition.argument_types)?;
            check_body_does_not_call_itself(body, &schema_name, &stmt.name, argument_count)?;
            has_polymorphic_argument
        }
        None => false,
    };
    if let Some(existing) = existing {
        refuse_replace_of_function_that_an_index_uses(conn, &schema, existing)?;
    }
    let types = (!has_polymorphic_argument).then(|| ast::FunctionTypes {
        parameters: definition
            .argument_types
            .iter()
            .map(|&oid| ast::DialectType::plain(ast::TypeId(oid)))
            .collect(),
        result: ast::DialectType::plain(ast::TypeId(definition.return_type)),
    });
    // The frontend refuses each call of a trigger function, so the engine never puts one in
    // place of a call.
    let inlined_expression = definition.sql_body().map(|body| Box::new(body.clone()));
    crate::session::session_state(conn)?.keep_created_function(&stmt.sql, definition);
    Ok(ast::Stmt::CreateFunction {
        or_replace: stmt.or_replace,
        name: qualified_name(&schema_name, &stmt.name),
        argument_count,
        types,
        inlined_expression,
        sql: stmt.sql.clone(),
    })
}

/// Fails when the body of `name` calls `name` itself.
// FIXME(pg-fmgr-sql): PostgreSQL accepts a recursive SQL function (a call fails with 54001).
// We inline each call, which never ends. An SQL function executor replaces this refusal.
fn check_body_does_not_call_itself(
    body: &ast::Expr,
    schema: &str,
    name: &str,
    argument_count: usize,
) -> turso_core::Result<()> {
    if body_calls(body, schema, name, argument_count)? {
        return Err(not_supported(format!(
            "a call of the SQL function {name} that calls itself"
        )));
    }
    Ok(())
}

/// Fails when an index uses `replaced`, in a key expression or in the WHERE
/// of a partial index, directly or through the body of another SQL function.
// FIXME(pg-index-keys): PostgreSQL keeps the keys that an index stores, and does not compute a
// key again to delete an index entry, so a new body of the function changes only the keys of
// new rows. We compute the key again with the new body when we delete or update a row, so we
// do not find the old entry: a DELETE leaves it in the index, or fails because the database is
// corrupt. An index that keeps the definition of the function that it was built with, or a
// rebuild of each such index when the function changes, replaces this refusal.
fn refuse_replace_of_function_that_an_index_uses(
    conn: &Connection,
    schema: &Schema,
    replaced: &SqlFunction,
) -> turso_core::Result<()> {
    let state = schema_state::schema_state(schema)
        .expect("a schema with user functions has a schema state");
    // The functions whose result the new body can change: `replaced`, and each SQL function
    // whose body calls one of them. A body calls a function by name, and pg_depend has no
    // row for such a call.
    let mut changed: Vec<&SqlFunction> = vec![replaced];
    let mut found_more = true;
    while found_more {
        found_more = false;
        for function in state.functions.iter() {
            if changed.iter().any(|known| known.oid == function.oid) {
                continue;
            }
            // An index cannot call a trigger function, so only the bodies of functions in SQL
            // count.
            let Some(body) = function.definition.sql_body() else {
                continue;
            };
            let mut calls_changed = false;
            for known in &changed {
                calls_changed |= body_calls(
                    body,
                    known.schema_name(schema)?,
                    &known.name,
                    known.argument_count,
                )?;
            }
            if calls_changed {
                changed.push(function);
                found_more = true;
            }
        }
    }
    let targets: Vec<Address> = changed
        .iter()
        .map(|function| Address::whole(i64::from(PgProc::OID), function.oid))
        .collect();
    // An index has a row in pg_depend for each function that its expressions call.
    let dependents = state.depends.dependents(&targets);
    for (object, referenced) in &dependents.normal {
        let is_index = object.catalog_oid == depends::PG_CLASS_OID
            && state
                .classes
                .get_by_oid(object.oid)
                .is_some_and(|class| class.relkind == RelationKind::Index);
        if is_index && targets.contains(referenced) {
            return Err(not_supported(format!(
                "CREATE OR REPLACE FUNCTION of a function that an index uses ({} depends on {})",
                depends::object_description(conn, state, *object)?,
                depends::object_description(conn, state, *referenced)?
            )));
        }
    }
    Ok(())
}

/// Whether `body` calls the function `name` of schema `schema` that has
/// `argument_count` parameters. A call without a schema name counts too.
fn body_calls(
    body: &ast::Expr,
    schema: &str,
    name: &str,
    argument_count: usize,
) -> turso_core::Result<bool> {
    let qualified = format!("{schema}.{name}");
    let mut calls = false;
    turso_core::walk_expr(body, &mut |expr| {
        if let ast::Expr::FunctionCall {
            name: called, args, ..
        } = expr
        {
            let called = called.as_str();
            if (called == name || called == qualified) && args.len() == argument_count {
                calls = true;
            }
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(calls)
}

/// What the CREATE FUNCTION statement with the text `sql` defines.
/// [`create_statement`] kept it when it translated the statement. A
/// statement that did not come from there is parsed.
pub(crate) fn created_definition(conn: &Connection, sql: &str) -> turso_core::Result<Definition> {
    if let Some(definition) = crate::session::session_state(conn)?.take_created_function(sql) {
        return Ok(definition);
    }
    let (_, parsed) = parse_function_definition(sql).map_err(|error| {
        // The translator already parsed this statement, so a failure is an internal error.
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

/// Returns the schema to create an object in: the schema that the statement names, or the
/// first schema of the search path. `what` names the object in errors, such as "a function".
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
                check_owner(conn, &schema, function.owner, &function.name)?;
                dropped.push(function);
            }
            None if stmt.if_exists => {}
            None => return Err(undefined_function(conn, &schema, target)),
        }
    }
    let state = schema_state::schema_state(&schema)
        .expect("a schema with user functions has a schema state");
    let targets: Vec<Address> = dropped
        .iter()
        .map(|function| Address::whole(i64::from(PgProc::OID), function.oid))
        .collect();
    let dependents = state.depends.dependents(&targets);
    if let Some((object, referenced)) = dependents.normal.first() {
        // PostgreSQL drops the dependent object too, or the default of a
        // column, which tursopg cannot do.
        if stmt.cascade {
            return Err(not_supported(format!(
                "DROP FUNCTION ... CASCADE when an object depends on the function \
                 ({} depends on {})",
                depends::object_description(conn, state, *object)?,
                depends::object_description(conn, state, *referenced)?
            )));
        }
        let lines = depends::dependent_lines(conn, state, &dependents)?;
        return Err(match targets.as_slice() {
            [function] => LimboError::dependent_objects(
                depends::object_description(conn, state, *function)?,
                lines,
            ),
            _ => crate::error::several_dropped_objects_have_dependents(
                LimboError::dependent_objects(String::new(), lines),
            ),
        });
    }
    let mut functions = Vec::with_capacity(dropped.len());
    for function in &dropped {
        let schema_name = function.schema_name(&schema)?;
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
    Ok((!functions.is_empty()).then_some(ast::Stmt::DropFunction {
        if_exists: stmt.if_exists,
        functions,
    }))
}

/// Fails when the current role is not an owner of the function `name`, as DROP FUNCTION and
/// COMMENT ON FUNCTION need.
pub(crate) fn check_owner(
    conn: &Connection,
    schema: &Schema,
    owner: RoleId,
    name: &str,
) -> turso_core::Result<()> {
    if conn.current_role_is_superuser()
        || crate::roles::schema_roles(schema).has_privileges_of(conn.current_role(), owner)
    {
        return Ok(());
    }
    Err(sqlstate_error(
        ERRCODE_INSUFFICIENT_PRIVILEGE,
        format!("must be owner of function {name}"),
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
// FIXME(pg-catalog): an unqualified name finds a built-in only when no user function has
// it. A pg_proc lookup over pg_catalog and the search path together replaces this.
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
    // A function of a user with the same arguments in a schema that the search_path names
    // before pg_catalog hides the built-in function.
    let earlier_functions: Vec<Arc<SqlFunction>> =
        match (&target.schema, schema_state::schema_state(schema)) {
            (None, Some(state)) => {
                let earlier = search_namespaces(
                    conn.search_order_with_catalog()
                        .into_iter()
                        .take_while(|namespace| *namespace != NamespaceRef::root_of(MAIN_DB_ID)),
                );
                state
                    .functions
                    .iter()
                    .filter(|function| {
                        earlier.contains(&function.namespace) && function.name == target.name
                    })
                    .cloned()
                    .collect()
            }
            _ => Vec::new(),
        };
    let mut built_in = turso_pg_catalog::PG_PROC.iter().filter(|function| {
        // An aggregate or a procedure is not dropped as a function.
        function.pronamespace == PG_CATALOG_NAMESPACE
            && matches!(function.prokind, 'f' | 'w')
            && function.proname == target.name
            && argument_types
                .as_ref()
                .is_none_or(|types| types.as_slice() == function.proargtypes)
            && !earlier_functions
                .iter()
                .any(|earlier| earlier.has_argument_types(function.proargtypes))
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

/// The oid of each parameter type in `types`. Fails with PostgreSQL's error for a missing type.
fn type_oids(typer: &TyperState, types: &[ast::Type]) -> turso_core::Result<Vec<Oid>> {
    types
        .iter()
        .map(|ty| {
            typer
                .type_of_declaration(ty, None)
                .map(|value_type| value_type.ty.id.0)
        })
        .collect()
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
    let argument_types = match &target.argument_types {
        Some(types) => Some(type_oids(&searching_typer(conn, schema), types)?),
        None => None,
    };
    find_function(
        conn,
        schema,
        target.schema.as_deref(),
        &target.name,
        argument_types,
        if_exists,
    )
}

/// The function `name` that a statement finds in `schema_name`, or on the
/// search path without one, whose parameter types are `argument_types` when
/// they are given.
fn find_function(
    conn: &Connection,
    schema: &Schema,
    schema_name: Option<&str>,
    name: &str,
    argument_types: Option<Vec<Oid>>,
    if_exists: bool,
) -> turso_core::Result<Option<Arc<SqlFunction>>> {
    let Some(state) = schema_state::schema_state(schema) else {
        return Ok(None);
    };
    let namespaces = match schema_name {
        // PostgreSQL does not report a missing schema for DROP FUNCTION IF EXISTS.
        Some(schema_name) => match lookup_explicit_namespace(conn, schema_name, if_exists)? {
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
            .filter(|function| function.namespace == namespace && function.name == name)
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
                format!("function name \"{name}\" is not unique"),
                None,
            ));
        }
        return Ok(Some(Arc::clone(function)));
    }
    Ok(None)
}

/// PostgreSQL's DETAIL line for the first object outside `namespace` that
/// uses a function of `namespace`, such as `default value for column v of
/// table t depends on function s.f()`. DROP SCHEMA ... CASCADE drops the functions of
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
    let functions: Vec<Address> = state
        .functions
        .in_namespace(namespace)
        .map(|function| Address::whole(i64::from(PgProc::OID), function.oid))
        .collect();
    let namespace_oid = crate::namespace::namespace_oid(namespace);
    for (object, referenced) in state.depends.dependents(&functions).normal {
        if depends::object_namespace_oid(state, object)? != namespace_oid {
            return Ok(Some(format!(
                "{} depends on {}",
                depends::object_description(conn, state, object)?,
                depends::object_description(conn, state, referenced)?
            )));
        }
    }
    Ok(None)
}

/// Whether a user function in any schema is named `name`.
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
    /// Rebuilds the stored function `oid` from its row in the functions table. `sql` is its
    /// CREATE FUNCTION statement. Fails when `sql` does not parse or does not match the row's
    /// `name` and `argument_count`.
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
        let definition = parse_function_definition(sql)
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
            argument_count: definition.parameter_names.len(),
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

    /// The function as an error message names it: see [function_signature].
    fn signature(&self, conn: &Connection, schema: &Schema) -> turso_core::Result<String> {
        function_signature(
            conn,
            schema,
            self.oid,
            self.namespace,
            &self.name,
            &self.definition.argument_types,
        )
    }

    /// Whether the parameter types are `types`.
    fn has_argument_types(&self, types: &[Oid]) -> bool {
        self.definition.argument_types == types
    }
}

impl Definition {
    /// The body of a function in SQL, with `$n` wherever it reads parameter n. None for a
    /// trigger function in PL/pgSQL, which has no expression to put in place of a call.
    pub(crate) fn sql_body(&self) -> Option<&ast::Expr> {
        match &self.body {
            FunctionBody::Sql(body) => Some(body),
            FunctionBody::Plpgsql => None,
        }
    }

    /// `pg_proc.prolang`.
    pub(crate) fn language(&self) -> Oid {
        match self.body {
            FunctionBody::Sql(_) => crate::type_catalog::SQL_LANGUAGE_OID,
            FunctionBody::Plpgsql => crate::type_catalog::plpgsql_language_oid(),
        }
    }

    /// Checks a CREATE FUNCTION definition, looks up its types with `typer`, and numbers the
    /// parameters that the body reads by name.
    fn new(parsed: FunctionDefinition, typer: &TyperState) -> turso_core::Result<Self> {
        let argument_types = parsed
            .parameters
            .iter()
            .map(|parameter| typer.sql_function_parameter_type(&parameter.ty))
            .collect::<turso_core::Result<Vec<Oid>>>()?;
        let return_type = type_oids(typer, std::slice::from_ref(&parsed.return_type))?[0];
        // PostgreSQL defines any function in PL/pgSQL, and tursopg only a trigger function.
        if matches!(parsed.body, FunctionBody::Plpgsql) && return_type != TRIGGEROID {
            return Err(not_supported(
                "a PL/pgSQL function that does not return trigger",
            ));
        }
        Self::with_types(parsed, argument_types, return_type)
    }

    /// A stored function's definition. Types are stored as oids, so a later search path cannot
    /// change them.
    fn of_stored_types(
        parsed: FunctionDefinition,
        argument_types: Vec<Oid>,
        return_type: Oid,
    ) -> turso_core::Result<Self> {
        Self::with_types(parsed, argument_types, return_type)
    }

    fn with_types(
        parsed: FunctionDefinition,
        argument_types: Vec<Oid>,
        return_type: Oid,
    ) -> turso_core::Result<Self> {
        let FunctionDefinition {
            parameters,
            return_type: _,
            volatility,
            source,
            body,
            hints,
        } = parsed;
        let parameter_names: Vec<Option<String>> = parameters
            .into_iter()
            .map(|parameter| parameter.name)
            .collect();
        assert_eq!(
            argument_types.len(),
            parameter_names.len(),
            "a function has one type for each parameter"
        );
        let body = match body {
            FunctionBody::Sql(body) => {
                FunctionBody::Sql(numbered_parameters(body, &parameter_names)?)
            }
            FunctionBody::Plpgsql if return_type == TRIGGEROID && parameter_names.is_empty() => {
                FunctionBody::Plpgsql
            }
            // CREATE FUNCTION defines only trigger functions in PL/pgSQL, so only a damaged row
            // of the functions table has another one.
            FunctionBody::Plpgsql => {
                return Err(LimboError::Corrupt(
                    "the stored definition of a function is in PL/pgSQL, and the function is \
                     not a trigger function"
                        .to_string(),
                ));
            }
        };
        Ok(Self {
            parameter_names,
            argument_types,
            return_type,
            volatility,
            source,
            body,
            hints,
        })
    }
}

/// `body`, the body of a function in SQL with the parameter names `parameter_names`, with `$n`
/// wherever it reads parameter n by number or name.
fn numbered_parameters(
    mut body: ast::Expr,
    parameter_names: &[Option<String>],
) -> turso_core::Result<ast::Expr> {
    walk_expr_mut(&mut body, &mut |expr| {
        match expr {
            ast::Expr::Id(name) => {
                let Some(position) = parameter_names
                    .iter()
                    .position(|parameter| parameter.as_deref() == Some(name.as_str()))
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
                if number > parameter_names.len() {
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
    Ok(body)
}

/// The function `oid`, which is in schema `namespace` of `schema`, as an error message for
/// `conn` names it, as PostgreSQL's format_procedure does: its name and the types of its
/// parameters with a comma and no space between them. The name has the schema when a name
/// without one does not find the function on the search path of `conn`, so that a statement with
/// the name from the message finds the function.
fn function_signature(
    conn: &Connection,
    schema: &Schema,
    oid: i64,
    namespace: NamespaceId,
    name: &str,
    argument_types: &[Oid],
) -> turso_core::Result<String> {
    let types = argument_types
        .iter()
        .map(|&oid| type_name(conn, schema, oid))
        .collect::<turso_core::Result<Vec<String>>>()?;
    let is_visible = find_function(
        conn,
        schema,
        None,
        name,
        Some(argument_types.to_vec()),
        true,
    )?
    .is_some_and(|found| found.oid == oid);
    let name = if is_visible {
        name.to_string()
    } else {
        let schema_name = schema.namespace_name(namespace).ok_or_else(|| {
            LimboError::InternalError(format!("function {name} is in a schema without a name"))
        })?;
        format!("{schema_name}.{name}")
    };
    Ok(format!("{name}({})", types.join(",")))
}

/// The name of type `oid` for a message: schema-qualified when the search path does not find
/// it by name alone.
pub(crate) fn type_name(
    conn: &Connection,
    schema: &Schema,
    oid: Oid,
) -> turso_core::Result<String> {
    crate::functions::lsyscache::format_type_be(&searching_typer(conn, schema), oid)
}

/// The typer of `schema` with the session's search path, for finding and naming user types.
pub(crate) fn searching_typer(conn: &Connection, schema: &Schema) -> TyperState {
    schema_typer(schema)
        .typer()
        .searching(crate::typer::session_search_path(conn))
}

/// The typer of `schema`. A schema with no frontend state has only the built-in types.
pub(crate) fn schema_typer(schema: &Schema) -> &PgTyper {
    match schema_state::schema_state(schema) {
        Some(state) => state.typer(),
        None => PgTyper::of_no_database(),
    }
}
