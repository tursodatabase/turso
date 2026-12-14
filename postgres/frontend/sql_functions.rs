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

use std::sync::Arc;

use turso_core::ast;
use turso_core::dialect::OperandType;
use turso_core::namespace::{NamespaceId, NamespaceRef, Qualifier};
use turso_core::schema::Schema;
use turso_core::security::roles::RoleId;
use turso_core::{
    walk_expr_mut, Connection, Dialect, FunctionScope, LimboError, SqlFunctionLookup, WalkControl,
    MAIN_DB_ID,
};
use turso_pg_parser::quote_identifier;
use turso_pg_parser::sqlstate::{
    SQLSTATE_AMBIGUOUS_FUNCTION, SQLSTATE_DEPENDENT_OBJECTS_STILL_EXIST,
    SQLSTATE_DUPLICATE_FUNCTION, SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INSUFFICIENT_PRIVILEGE,
    SQLSTATE_INVALID_FUNCTION_DEFINITION, SQLSTATE_INVALID_SCHEMA_NAME, SQLSTATE_UNDEFINED_COLUMN,
    SQLSTATE_UNDEFINED_FUNCTION, SQLSTATE_UNDEFINED_OBJECT, SQLSTATE_UNDEFINED_PARAMETER,
};
use turso_pg_parser::translator::{
    parse_sql_function_definition, qualified_function_name, split_function_name,
    FunctionPlannerHints, FunctionVolatility, PgCreateFunctionStmt, PgDropFunctionStmt,
    PgFunctionTarget, SqlFunctionDefinition, SqlFunctionParameter,
};

use crate::error::{not_supported, sqlstate_error};
use crate::namespace::acl::{
    check_schema_usage, role_has_namespace_privilege, schema_permission_denied,
};
use crate::resolve::{resolve_function, Catalog, FunctionName, PgCatalog, ProcRow, Resolution};
use crate::schema_state;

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
    definition: turso_core::Result<Definition>,
}

/// What the stored statement of a function defines, read once from its
/// text.
#[derive(Debug, Clone)]
pub(crate) struct Definition {
    pub(crate) parameters: Vec<SqlFunctionParameter>,
    pub(crate) return_type: String,
    pub(crate) volatility: FunctionVolatility,
    /// The body as written.
    pub(crate) source: String,
    /// The expression of the body, cast to the return type, with the
    /// variable `$n`, cast to the type of parameter n, wherever the body
    /// reads that parameter by number or by name.
    body: ast::Expr,
    pub(crate) hints: FunctionPlannerHints,
}

/// [`turso_core::Dialect::resolve_sql_function`] for the PostgreSQL
/// frontend.
///
/// PostgreSQL stores the oid of the function that a default, a CHECK
/// constraint or a view calls, so the call keeps its function when the
/// search path changes. tursopg stores a name, so the name that the engine
/// gets with the function has the schema that the function is found in now.
pub(crate) fn resolve_sql_function(
    scope: &FunctionScope<'_>,
    name: &str,
    argument_count: usize,
    argument_types: Option<&dyn Fn() -> Vec<OperandType>>,
) -> turso_core::Result<SqlFunctionLookup> {
    let (schema_name, function_name) = split_function_name(name);
    let function = match find_functions(scope, name, argument_count)? {
        Candidates::None => {
            // The engine matches the names of its functions without regard to
            // case, and PostgreSQL matches them exactly. No function of tursopg
            // itself has an uppercase letter in its name, so a name with one
            // that no user defined names no function.
            if schema_name.is_some() && function_name.bytes().any(|b| b.is_ascii_uppercase()) {
                return Err(sqlstate_error(
                    SQLSTATE_UNDEFINED_FUNCTION,
                    format!("no such function: {name}"),
                    None,
                ));
            }
            return Ok(SqlFunctionLookup::None);
        }
        Candidates::One(function) => match argument_types {
            // The only function is the function of the call when a type is
            // not known, as before the arguments are bound.
            Some(argument_types) => choose_by_argument_types(
                scope,
                (schema_name, function_name),
                &[function],
                &argument_types(),
            )?
            .unwrap_or(function),
            None => function,
        },
        Candidates::WithOtherTypes { functions, refusal } => {
            let Some(argument_types) = argument_types else {
                return Ok(SqlFunctionLookup::NeedsArgumentTypes(refusal));
            };
            match choose_by_argument_types(
                scope,
                (schema_name, function_name),
                &functions,
                &argument_types(),
            )? {
                Some(function) => function,
                None => return Ok(SqlFunctionLookup::NeedsArgumentTypes(refusal)),
            }
        }
    };
    let definition = function.definition()?;
    let qualified_name = match schema_name {
        Some(_) => name.to_string(),
        None => qualified_function_name(function.schema_name(scope.schema)?, function_name),
    };
    // translate_function_body casts the body to the return type.
    let ast::Expr::Cast {
        type_name: Some(return_type),
        ..
    } = &definition.body
    else {
        unreachable!("the body of function {name} is not a cast to its return type");
    };
    Ok(SqlFunctionLookup::Found(turso_core::SqlFunction {
        qualified_name,
        return_type: return_type.clone(),
        body: definition.body.clone(),
    }))
}

/// The function of `functions` that PostgreSQL chooses for a call of the
/// function `name` of `schema`, or of the search path of `scope`, with
/// arguments of the types `arguments`. `functions` are the functions that
/// those schemas have with that name and number of arguments, first to last.
/// PostgreSQL's FuncnameGetCandidates collects the rows of `pg_proc` of the
/// name from the schema, or from pg_catalog and the search path, and
/// func_get_detail chooses one by the types. None when a type is not known.
///
/// FIXME(pg-expression-types): An argument that has no type, such as a column
/// of a table that is not STRICT or of a table function, and a parameter
/// whose type `pg_type` has no row for here, cannot choose a function.
/// Typing every value removes this.
fn choose_by_argument_types<'a>(
    scope: &FunctionScope<'_>,
    (schema, name): (Option<&str>, &str),
    functions: &[&'a Arc<SqlFunction>],
    arguments: &[OperandType],
) -> turso_core::Result<Option<&'a Arc<SqlFunction>>> {
    let mut argument_types = Vec::with_capacity(arguments.len());
    for (index, argument) in arguments.iter().enumerate() {
        // The type of the engine stands for more than one type of PostgreSQL:
        // its text is the type of a `name` value too. A parameter can have a
        // type that the client declared or that another place of the
        // statement gives it, and the engine does not know that type. A
        // function is not chosen from a type that is a guess.
        if matches!(
            argument,
            OperandType::Unnamed | OperandType::Untyped | OperandType::Engine { .. }
        ) {
            return Ok(None);
        }
        match crate::function_resolution::argument_type(name, index, argument)? {
            Some(argument_type) => argument_types.push(argument_type),
            None => return Ok(None),
        }
    }
    let mut rows = Vec::with_capacity(functions.len());
    for function in functions {
        let definition = function.definition()?;
        let parameter_types: Option<Vec<i64>> = definition
            .parameters
            .iter()
            .map(|parameter| crate::catalog::pg_type_oid(&parameter.type_name))
            .collect();
        let (Some(arg_types), Some(result)) = (
            parameter_types,
            crate::catalog::pg_type_oid(&definition.return_type),
        ) else {
            return Ok(None);
        };
        rows.push(FunctionRow {
            oid: function.oid,
            namespace: crate::namespace::namespace_oid(function.namespace),
            arg_types,
            result,
        });
    }
    let catalog = WithFunctionsOfUsers { name, rows: &rows };
    // PostgreSQL looks a name without a schema up in pg_catalog first, and
    // then in the schemas of the search path.
    let namespaces: Vec<i64> = match schema {
        Some(_) => rows.iter().map(|row| row.namespace).collect(),
        // FIXME(pg-search-path): PostgreSQL keeps pg_catalog at the place
        // that the search path names it, and puts it first only when the
        // search path does not name it. Here it is always first. CREATE
        // FUNCTION refuses a function with the name and the number of
        // parameters of a built-in function, so no call shows the difference
        // yet.
        None => std::iter::once(i64::from(crate::procs::PG_CATALOG))
            .chain(
                search_namespaces(scope.search_order.iter().copied())
                    .into_iter()
                    .map(crate::namespace::namespace_oid),
            )
            .collect(),
    };
    let name = FunctionName {
        name,
        namespaces: &namespaces,
    };
    match resolve_function(&catalog, name, &argument_types) {
        Resolution::Resolved(call) => Ok(functions
            .iter()
            .copied()
            .find(|function| function.oid == call.oid)),
        Resolution::Unsupported(_) => Ok(None),
        Resolution::Error(error) => Err(crate::function_resolution::resolve_error(&error)),
    }
}

/// The row of `pg_proc` of a function that a user defined, as the resolver
/// reads it.
struct FunctionRow {
    oid: i64,
    namespace: i64,
    arg_types: Vec<i64>,
    result: i64,
}

/// The catalog of PostgreSQL with the rows `rows` of the functions that
/// users defined with the name `name`.
struct WithFunctionsOfUsers<'a> {
    name: &'a str,
    rows: &'a [FunctionRow],
}

impl Catalog for WithFunctionsOfUsers<'_> {
    fn pg_type(&self, oid: i64) -> Option<crate::resolve::TypeRow> {
        PgCatalog.pg_type(oid)
    }

    fn pg_type_oid(&self, name: &str) -> Option<i64> {
        PgCatalog.pg_type_oid(name)
    }

    fn pg_cast(&self, source: i64, target: i64) -> Option<crate::resolve::CastRow> {
        PgCatalog.pg_cast(source, target)
    }

    fn pg_proc(&self, name: &str) -> Vec<ProcRow<'_>> {
        let mut rows = PgCatalog.pg_proc(name);
        if name == self.name {
            rows.extend(self.rows.iter().map(|row| ProcRow {
                oid: row.oid,
                namespace: row.namespace,
                kind: 'f',
                arg_types: &row.arg_types,
                result: row.result,
                variadic: 0,
                default_count: 0,
            }));
        }
        rows
    }

    fn format_type_name(&self, oid: i64) -> String {
        PgCatalog.format_type_name(oid)
    }
}

/// A call of a function that a user defined, as PostgreSQL prints it in a
/// stored expression.
pub(crate) struct PrintedCall {
    /// The name of the function, with its schema when a call without the
    /// schema would not find the function.
    pub(crate) name: String,
    /// The types of the parameters, as CREATE FUNCTION wrote them.
    pub(crate) parameter_types: Vec<String>,
    pub(crate) return_type: String,
}

/// How PostgreSQL prints a call with `argument_count` arguments of `name`,
/// the name that a stored expression has for a function that a user
/// defined, which [`resolve_sql_function`] gave with the schema. None when
/// `name` is not such a name. PostgreSQL's generate_function_name leaves the
/// schema out when the search path finds the function without it.
pub(crate) fn printed_call(
    conn: &Connection,
    name: &str,
    argument_count: usize,
) -> Option<PrintedCall> {
    let (schema_name, function_name) = split_function_name(name);
    let schema_name = schema_name?;
    let namespace = schema_namespace(schema_name, conn.qualifier(schema_name)).ok()?;
    let schema = conn.current_schema();
    let functions = &schema_state::schema_state(&schema)?.functions;
    let function = functions.get(namespace, function_name, argument_count)?;
    let definition = function.definition().ok()?;
    let visible = search_namespaces(
        conn.search_order()
            .into_iter()
            .map(|qualifier| qualifier.target),
    )
    .into_iter()
    .find_map(|namespace| functions.get(namespace, function_name, argument_count))
    .is_some_and(|found| found.oid == function.oid);
    let name = if visible {
        quote_identifier(function_name)
    } else {
        format!(
            "{}.{}",
            quote_identifier(schema_name),
            quote_identifier(function_name)
        )
    };
    Some(PrintedCall {
        name,
        parameter_types: definition
            .parameters
            .iter()
            .map(|parameter| parameter.type_name.clone())
            .collect(),
        return_type: definition.return_type.clone(),
    })
}

/// The functions that users defined that a call of `name`, as the translated
/// statement names it, with `argument_count` arguments can call.
enum Candidates<'a> {
    None,
    /// The first schema that has the name and the number of arguments, when
    /// the functions of the later schemas have the same parameter types.
    One(&'a Arc<SqlFunction>),
    /// The functions of the schemas of the search path, first to last, when
    /// their parameter types differ: the types of the arguments choose one.
    /// `refusal` refuses a call whose argument types are not known.
    WithOtherTypes {
        functions: Vec<&'a Arc<SqlFunction>>,
        refusal: LimboError,
    },
}

fn find_functions<'a>(
    scope: &'a FunctionScope<'_>,
    name: &str,
    argument_count: usize,
) -> turso_core::Result<Candidates<'a>> {
    let (schema_name, function_name) = split_function_name(name);
    let namespaces = match schema_name {
        Some(schema_name) => {
            let namespace = schema_namespace(schema_name, scope.qualifiers.get(schema_name))?;
            check_function_schema_usage(scope, namespace, schema_name)?;
            vec![namespace]
        }
        None => search_namespaces(scope.search_order.iter().copied()),
    };
    let Some(state) = schema_state::schema_state(scope.schema) else {
        return Ok(Candidates::None);
    };
    let functions: Vec<&Arc<SqlFunction>> = namespaces
        .into_iter()
        .filter_map(|namespace| {
            state
                .functions
                .get(namespace, function_name, argument_count)
        })
        .collect();
    let Some(function) = functions.first().copied() else {
        return Ok(Candidates::None);
    };
    let types: Vec<String> = function
        .definition()?
        .parameters
        .iter()
        .map(|parameter| parameter.type_name.clone())
        .collect();
    let Some(other) = functions
        .iter()
        .find(|other| !other.has_argument_types(&types))
    else {
        return Ok(Candidates::One(function));
    };
    let refusal = not_supported(format!(
        "a call without a schema of function {function_name}, which the schemas {} and {} \
         of the search path define with different parameter types,",
        function.schema_name(scope.schema)?,
        other.schema_name(scope.schema)?
    ));
    Ok(Candidates::WithOtherTypes { functions, refusal })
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
    let (schema_name, namespace) = creation_namespace(conn, stmt.schema.as_deref())?;
    check_catalog_qualified_calls(conn, &stmt.definition.catalog_qualified_calls)?;
    let definition = Definition::new(stmt.definition.clone())?;
    check_name_is_not_built_in(conn, &stmt.name, definition.parameters.len())?;

    let argument_count = definition.parameters.len();
    let schema = conn.current_schema();
    let existing = schema_state::schema_state(&schema)
        .and_then(|state| state.functions.get(namespace, &stmt.name, argument_count));
    if let Some(existing) = existing {
        let existing_definition = existing.definition()?;
        let same_argument_types = existing_definition
            .parameters
            .iter()
            .map(|parameter| &parameter.type_name)
            .eq(definition.parameters.iter().map(|p| &p.type_name));
        if !same_argument_types {
            return Err(sqlstate_error(
                SQLSTATE_FEATURE_NOT_SUPPORTED,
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
                SQLSTATE_DUPLICATE_FUNCTION,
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
                SQLSTATE_INVALID_FUNCTION_DEFINITION,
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
                    SQLSTATE_INVALID_FUNCTION_DEFINITION,
                    format!("cannot change name of input parameter \"{old_name}\""),
                    format!(
                        "Use DROP FUNCTION {} first.",
                        existing.signature(conn, &schema)?
                    ),
                ));
            }
        }
    }
    // PostgreSQL's ProcedureCreate checks the function that the statement
    // replaces before the validator of the language checks the body. The
    // type check comes before the compile of the body, which fails for a
    // type that has no cast to the return type, such as integer for date.
    check_return_type(&stmt.definition)?;
    definition.check_body_compiles(conn)?;
    let body = Box::new(definition.body.clone());
    crate::session::session_state(conn)?.keep_created_function(&stmt.sql, definition);
    Ok(ast::Stmt::CreateFunction {
        or_replace: stmt.or_replace,
        name: qualified_name(&schema_name, &stmt.name),
        argument_count,
        body,
        sql: stmt.sql.clone(),
    })
}

/// Fails as PostgreSQL's check_sql_stmt_retval does when the value that
/// the body of `definition` selects has a type that PostgreSQL does not
/// convert to the return type on assignment, such as boolean for a
/// function that returns integer. `definition` is what the translator gives,
/// where the body is that value cast to the return type.
// FIXME(pg-catalog): tursopg knows the type of the value only for a string literal or NULL that the body selects directly, a number, a cast, a parameter, and an arithmetic, bitwise or comparison operator on such values that has a pg_operator row for exactly their types. Another value, such as a function call, is cast to the return type also when PostgreSQL refuses its type: `RETURNS int AS 'SELECT lower(''a'')'` is created, and a call fails. An expression tree that carries PostgreSQL types gives the type of each value.
fn check_return_type(definition: &SqlFunctionDefinition) -> turso_core::Result<()> {
    let ast::Expr::Cast {
        expr: value,
        type_name: Some(return_type),
    } = &definition.body
    else {
        unreachable!("translate_function_body casts the body to the return type");
    };
    let (Some(return_type), Some(value_type)) = (
        crate::typing_hook::declared_type(&return_type.name),
        selected_type(value, &definition.parameters),
    ) else {
        return Ok(());
    };
    // An error is a type that the port of PostgreSQL's coercion rules does
    // not handle, such as a domain. Such a value is cast to the return type.
    if crate::resolve::can_coerce_type(
        &crate::resolve::PgCatalog,
        &[i64::from(value_type.id.0)],
        &[i64::from(return_type.id.0)],
        turso_core::dialect::CastContext::Assignment,
    ) != Ok(false)
    {
        return Ok(());
    }
    let type_name = |ty: ast::DialectType| crate::functions::format_type(i64::from(ty.id.0), None);
    Err(sqlstate_error(
        SQLSTATE_INVALID_FUNCTION_DEFINITION,
        format!(
            "return type mismatch in function declared to return {}",
            type_name(return_type)
        ),
        Some(format!("Actual return type is {}.", type_name(value_type))),
    ))
}

/// The type that PostgreSQL gives `value`, which a function body with
/// `parameters` selects, or None when tursopg does not know it. The body
/// reads a parameter as the translator writes it: `$1` as a variable, a name
/// as a column.
fn selected_type(
    value: &ast::Expr,
    parameters: &[SqlFunctionParameter],
) -> Option<ast::DialectType> {
    let mut value = value;
    while let ast::Expr::Parenthesized(items) = value {
        let [item] = items.as_slice() else {
            return None;
        };
        value = item;
    }
    // A string literal or NULL has no type until PostgreSQL gives it one
    // where it is used. A query gives the type text to such a value that it
    // selects (resolveTargetListUnknowns).
    if matches!(
        value,
        ast::Expr::Literal(ast::Literal::String(_) | ast::Literal::Null)
    ) {
        return crate::typing_hook::declared_type("text");
    }
    let type_of_parameter = |parameter: Option<&SqlFunctionParameter>| {
        parameter.and_then(|parameter| crate::typing_hook::declared_type(&parameter.type_name))
    };
    // The typer types neither a parameter nor the operand of each cast, but
    // their types are known: each one becomes a constant of its type.
    let mut typed = value.clone();
    walk_expr_mut(&mut typed, &mut |expr| {
        let ty = match expr {
            // A cast gives a value of the type that it names, whatever its
            // operand is.
            ast::Expr::Cast {
                type_name: Some(type_name),
                ..
            } if type_name.array_dimensions == 0 => {
                crate::typing_hook::declared_type(&type_name.name)
            }
            ast::Expr::Id(name) => type_of_parameter(
                parameters
                    .iter()
                    .find(|parameter| parameter.name.as_deref() == Some(name.as_str())),
            ),
            ast::Expr::Parameter(variable) => {
                type_of_parameter(parameters.get(variable.index.get() as usize - 1))
            }
            _ => return Ok(WalkControl::Continue),
        };
        if let Some(ty) = ty {
            *expr = ast::Expr::TypedConst {
                value: ast::Literal::Null,
                ty,
            };
        }
        Ok(WalkControl::SkipChildren)
    })
    .ok()?;
    crate::typing_hook::type_without_columns(&typed)
}

/// What the CREATE FUNCTION statement with the text `sql` defines.
/// [`create_statement`] kept it when it translated the statement. A
/// statement that did not come from there is parsed.
pub(crate) fn created_definition(conn: &Connection, sql: &str) -> turso_core::Result<Definition> {
    if let Some(definition) = crate::session::session_state(conn)
        .ok()
        .and_then(|state| state.take_created_function(sql))
    {
        return Ok(definition);
    }
    let (_, parsed) = parse_sql_function_definition(sql)
        .map_err(|error| LimboError::ParseError(error.to_string()))?;
    Definition::new(parsed)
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
    creation_namespace(conn, schema).map(|(_, namespace)| namespace)
}

/// The name of the schema that CREATE FUNCTION makes a function in: the
/// one the statement names, or else the first schema of the search path.
pub(crate) fn creation_schema_name(
    conn: &Connection,
    schema: Option<&str>,
) -> turso_core::Result<String> {
    creation_namespace(conn, schema).map(|(name, _)| name)
}

fn creation_namespace(
    conn: &Connection,
    schema: Option<&str>,
) -> turso_core::Result<(String, NamespaceId)> {
    let qualifier = match schema {
        // PostgreSQL lets a superuser make a function in these schemas.
        // tursopg keeps no objects of users in them.
        Some(schema)
            if crate::catalog::builtin_schemas().any(|(_, built_in)| built_in == schema) =>
        {
            return Err(not_supported(format!("a function in the schema {schema}")));
        }
        Some(schema) => {
            let namespace = schema_namespace(schema, conn.qualifier(schema))?;
            return Ok((schema.to_string(), namespace));
        }
        None => conn.search_order().into_iter().next().ok_or_else(|| {
            sqlstate_error(
                SQLSTATE_INVALID_SCHEMA_NAME,
                "no schema has been selected to create in",
                None,
            )
        })?,
    };
    let name = qualifier.name.clone();
    let namespace = schema_namespace(&name, Some(qualifier))?;
    Ok((name, namespace))
}

/// Fails when a call of function `name` with `argument_count` arguments
/// without a schema would not call the function that CREATE FUNCTION
/// defines.
///
/// Such a call finds a function that tursopg has first. PostgreSQL would
/// call the function a user defined where it has no such function itself,
/// as for `hex()`, and the `::jsonb` cast of tursopg calls a function of
/// its own.
///
/// PostgreSQL also has built-in functions that tursopg does not have, such
/// as `left(text, integer)`. In PostgreSQL the call finds those in
/// pg_catalog before a function of a user with the same argument types,
/// where tursopg would call the function of the user.
// FIXME(pg-catalog): The function is refused when pg_catalog has a function of the name that takes the number of arguments, of any types. PostgreSQL creates the function, and a call chooses between the two by the types of the arguments (pg_proc.proargtypes): `left(integer, integer)` of a user is called for two integers. A lookup of the call in pg_proc by argument types replaces the refusal.
fn check_name_is_not_built_in(
    conn: &Connection,
    name: &str,
    argument_count: usize,
) -> turso_core::Result<()> {
    let is_built_in = !matches!(
        crate::catalog::PostgresDialect::default().resolve_function(name, argument_count),
        Ok(None)
    ) || conn
        .syms
        .read()
        .resolve_function(name, argument_count)
        .is_some();
    let is_built_in_of_postgres = || {
        turso_pg_catalog::PG_PROC.iter().any(|function| {
            let most = usize::try_from(function.pronargs).unwrap_or(0);
            let fewest =
                most.saturating_sub(usize::try_from(function.pronargdefaults).unwrap_or(0));
            // The last parameter of a VARIADIC function takes one argument
            // or more.
            let takes_the_arguments = (fewest..=most).contains(&argument_count)
                || (function.provariadic != 0 && argument_count > most);
            function.pronamespace == crate::procs::PG_CATALOG
                && function.proname.eq_ignore_ascii_case(name)
                && takes_the_arguments
        })
    };
    if is_built_in || is_built_in_of_postgres() {
        return Err(sqlstate_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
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
                SQLSTATE_DEPENDENT_OBJECTS_STILL_EXIST,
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
            None => return Err(undefined_function(conn, target)),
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
            .definition()?
            .parameters
            .iter()
            .map(|parameter| parameter.type_name.clone())
            .collect();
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
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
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
// FIXME(pg-catalog): The types of `target` are compared by the oid that
// their names have in pg_type, and a name without a list of types finds a
// built-in function only when no function of a user has the name.
// PostgreSQL's LookupFuncWithArgs looks the name up in pg_proc over
// pg_catalog and the search path together. That lookup would replace this
// function and find_named_function.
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
    let argument_types: Option<Vec<Option<i64>>> = target.argument_types.as_ref().map(|types| {
        types
            .iter()
            .map(|name| crate::catalog::pg_type_oid(name))
            .collect()
    });
    let mut built_in = turso_pg_catalog::PG_PROC.iter().filter(|function| {
        // An aggregate or a procedure is not dropped as a function.
        function.pronamespace == crate::procs::PG_CATALOG
            && matches!(function.prokind, 'f' | 'w')
            && function.proname == target.name
            && argument_types.as_ref().is_none_or(|types| {
                types
                    .iter()
                    .copied()
                    .eq(function.proargtypes.iter().map(|&oid| Some(i64::from(oid))))
            })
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
            SQLSTATE_AMBIGUOUS_FUNCTION,
            format!("function name \"{}\" is not unique", target.name),
            None,
        ));
    }
    let types: Vec<String> = function
        .proargtypes
        .iter()
        .map(|&oid| crate::functions::format_type(i64::from(oid), None))
        .collect();
    Ok(Some(format!("{}({})", function.proname, types.join(","))))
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
        &crate::catalog::PostgresDialect::default(),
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
pub(crate) fn undefined_function(conn: &Connection, target: &PgFunctionTarget) -> LimboError {
    let name = match &target.schema {
        Some(schema) => format!("{schema}.{}", target.name),
        None => target.name.clone(),
    };
    let Some(types) = &target.argument_types else {
        return sqlstate_error(
            SQLSTATE_UNDEFINED_FUNCTION,
            format!("could not find a function named \"{name}\""),
            None,
        );
    };
    let unknown = types.iter().find(|written| {
        let element = written.trim_end_matches("[]");
        crate::catalog::pg_type_oid(element).is_none()
            && !crate::pg_type::type_exists(conn, None, element)
    });
    if let Some(unknown) = unknown {
        return sqlstate_error(
            SQLSTATE_UNDEFINED_OBJECT,
            format!("type \"{unknown}\" does not exist"),
            None,
        );
    }
    let types: Vec<String> = types.iter().map(|name| shown_type_name(name)).collect();
    sqlstate_error(
        SQLSTATE_UNDEFINED_FUNCTION,
        format!("function {name}({}) does not exist", types.join(", ")),
        None,
    )
}

/// The type that a statement writes as `written`, as PostgreSQL's
/// format_type prints it in a message, such as `integer` for `int4` and
/// `integer[]` for an array of it with any number of dimensions. A type
/// that format_type does not know here, such as a domain, keeps the name it
/// was written with.
fn shown_type_name(written: &str) -> String {
    let element = written.trim_end_matches("[]");
    let shown = crate::catalog::pg_type_oid(element)
        .map(|oid| crate::functions::format_type(oid, None))
        .filter(|formatted| formatted != "unknown")
        .unwrap_or_else(|| element.to_owned());
    if element.len() < written.len() {
        format!("{shown}[]")
    } else {
        shown
    }
}

/// Whether a call of `name`, as the translated statement names it, without
/// arguments calls a function that a user defined. Such a function is not
/// an aggregate.
pub(crate) fn is_function_without_arguments(conn: &Connection, name: &str) -> bool {
    let (schema, function_name) = split_function_name(name);
    let target = PgFunctionTarget {
        schema: schema.map(str::to_string),
        name: function_name.to_string(),
        argument_types: Some(Vec::new()),
    };
    matches!(
        find_named_function(conn, &conn.current_schema(), &target, true),
        Ok(Some(_))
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
    let namespaces = match &target.schema {
        Some(name) => match schema_namespace(name, conn.qualifier(name)) {
            Ok(namespace) => {
                check_schema_usage(conn, name)?;
                vec![namespace]
            }
            // PostgreSQL does not report a missing schema for DROP FUNCTION
            // IF EXISTS.
            Err(_) if if_exists => return Ok(None),
            Err(error) => return Err(error),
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
                target
                    .argument_types
                    .as_ref()
                    .is_none_or(|types| function.has_argument_types(types))
            });
        let Some(function) = functions.next() else {
            continue;
        };
        if functions.next().is_some() {
            return Err(sqlstate_error(
                SQLSTATE_AMBIGUOUS_FUNCTION,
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

/// Fails when one of `calls`, the calls that a statement or a function body
/// writes with the schema pg_catalog, is of a function that a user defined,
/// such as `pg_catalog.f(1)`. PostgreSQL looks such a call up only in
/// pg_catalog. CREATE FUNCTION refuses the name and number of parameters of
/// a built-in function, so such a call is of no built-in function.
pub(crate) fn check_catalog_qualified_calls(
    conn: &Connection,
    calls: &[(String, usize)],
) -> turso_core::Result<()> {
    if calls.is_empty() {
        return Ok(());
    }
    let schema = conn.current_schema();
    let Some(state) = schema_state::schema_state(&schema) else {
        return Ok(());
    };
    for (name, argument_count) in calls {
        let is_user_function = state
            .functions
            .iter()
            .any(|function| function.name == *name && function.argument_count == *argument_count);
        if is_user_function {
            return Err(sqlstate_error(
                SQLSTATE_UNDEFINED_FUNCTION,
                format!("function pg_catalog.{name} does not exist"),
                None,
            ));
        }
    }
    Ok(())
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
    /// row has. When `sql` defines another name or number of parameters,
    /// the row is damaged, and the function has no definition.
    pub(crate) fn from_stored(
        oid: i64,
        name: String,
        namespace: NamespaceId,
        owner: RoleId,
        argument_count: usize,
        sql: &str,
    ) -> Self {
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
                if defined_name != name || defined_count != argument_count {
                    return Err(LimboError::Corrupt(format!(
                        "the row of function {name} with {argument_count} parameters has the \
                         definition of function {defined_name} with {defined_count} parameters"
                    )));
                }
                Definition::new(parsed)
            });
        Self {
            oid,
            name,
            namespace,
            owner,
            argument_count,
            definition,
        }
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
            definition: Ok(definition),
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
        let written: Vec<String> = self
            .definition()?
            .parameters
            .iter()
            .map(|parameter| parameter.type_name.clone())
            .collect();
        let types: Vec<String> = written.iter().map(|name| shown_type_name(name)).collect();
        let without_schema = PgFunctionTarget {
            schema: None,
            name: self.name.clone(),
            argument_types: Some(written),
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

    /// Whether the parameters of the function have the types `types`, as
    /// DROP FUNCTION and COMMENT ON FUNCTION list them. The translator
    /// names a type in both places without its schema and type modifier,
    /// with the name that PostgreSQL's grammar gives it, such as `int4`
    /// for `integer`. A function whose stored statement cannot be read has
    /// no types.
    // FIXME(pg-catalog): PostgreSQL compares the oids of the types
    // (pg_proc.proargtypes), so a type written with another schema, or a
    // domain of the same name in another schema, is another type. A lookup
    // of the types in pg_type would replace the comparison of names.
    fn has_argument_types(&self, types: &[String]) -> bool {
        self.definition().is_ok_and(|definition| {
            definition
                .parameters
                .iter()
                .map(|parameter| parameter.type_name.as_str())
                .eq(types.iter().map(String::as_str))
        })
    }

    /// What the function's stored statement defines.
    pub(crate) fn definition(&self) -> turso_core::Result<&Definition> {
        self.definition.as_ref().map_err(Clone::clone)
    }
}

impl Definition {
    /// Checks the definition that a CREATE FUNCTION statement gives and
    /// numbers the parameters that the body reads by name.
    fn new(parsed: SqlFunctionDefinition) -> turso_core::Result<Self> {
        let SqlFunctionDefinition {
            parameters,
            return_type,
            return_type_modifiers: _,
            volatility,
            source,
            body,
            hints,
            catalog_qualified_calls: _,
        } = parsed;
        let mut body = without_second_cast(body);
        // The body reads a parameter as its argument cast to the type of
        // the parameter.
        // FIXME(pg-catalog): The cast is where the body reads the parameter, so an argument for a parameter that the body does not read is not checked against the type of the parameter: `f('abc')` for an int parameter that the body does not read gives no error. An expression tree that carries PostgreSQL types would check each argument against pg_proc.proargtypes, as PostgreSQL does when it analyzes the call.
        walk_expr_mut(&mut body, &mut |expr| {
            match expr {
                ast::Expr::Id(name) => {
                    let Some(position) = parameters
                        .iter()
                        .position(|parameter| parameter.name.as_deref() == Some(name.as_str()))
                    else {
                        return Err(sqlstate_error(
                            SQLSTATE_UNDEFINED_COLUMN,
                            format!("column \"{}\" does not exist", name.as_str()),
                            None,
                        ));
                    };
                    *expr = parameters[position].value.clone();
                    return Ok(WalkControl::SkipChildren);
                }
                ast::Expr::Parameter(variable) => {
                    let number = variable.index.get() as usize;
                    if number > parameters.len() {
                        return Err(sqlstate_error(
                            SQLSTATE_UNDEFINED_PARAMETER,
                            format!("there is no parameter ${number}"),
                            None,
                        ));
                    }
                    *expr = parameters[number - 1].value.clone();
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
            return_type,
            volatility,
            source,
            body,
            hints,
        })
    }

    /// Compiles the body with NULL for every argument, so that CREATE
    /// FUNCTION reports a body that names a function or table that does not
    /// exist, as PostgreSQL does.
    fn check_body_compiles(&self, conn: &Arc<Connection>) -> turso_core::Result<()> {
        let mut body = self.body.clone();
        walk_expr_mut(&mut body, &mut |expr| {
            if matches!(expr, ast::Expr::Parameter(_)) {
                *expr = ast::Expr::Literal(ast::Literal::Null);
            }
            Ok(WalkControl::Continue)
        })?;
        let select = ast::Stmt::Select(ast::Select {
            with: None,
            body: ast::SelectBody {
                select: ast::OneSelect::Select {
                    distinctness: None,
                    columns: vec![ast::ResultColumn::Expr(Box::new(body), None)],
                    from: None,
                    where_clause: None,
                    group_by: None,
                    window_clause: vec![],
                },
                compounds: vec![],
            },
            order_by: vec![],
            limit: None,
        });
        let input = select.to_string();
        conn.prepare_translated_stmt(select, &input)?;
        Ok(())
    }
}

/// `body`, the expression that a function body selects cast to the return
/// type, with one cast where the expression is already a cast to the return
/// type, as `SELECT x::int` is for a function that returns `int`.
fn without_second_cast(body: ast::Expr) -> ast::Expr {
    let ast::Expr::Cast {
        expr: value,
        type_name: Some(return_type),
    } = body
    else {
        unreachable!("translate_function_body casts the body to the return type");
    };
    match *value {
        ast::Expr::Cast {
            type_name: Some(ref type_name),
            ..
        } if *type_name == return_type => *value,
        value => ast::Expr::Cast {
            expr: Box::new(value),
            type_name: Some(return_type),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The body of the function that `sql` defines, as the engine compiles
    /// it in place of a call.
    fn inlined_body(sql: &str) -> String {
        let (_, parsed) = parse_sql_function_definition(sql).unwrap();
        Definition::new(parsed).unwrap().body.to_string()
    }

    #[test]
    fn a_body_that_is_a_cast_to_the_return_type_is_cast_once() {
        assert_eq!(
            inlined_body("CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 1::int'"),
            "CAST (1 AS int4)"
        );
        // The cast names the return type with another name.
        assert_eq!(
            inlined_body("CREATE FUNCTION f() RETURNS integer LANGUAGE sql AS 'SELECT 1::int4'"),
            "CAST (1 AS int4)"
        );
        assert_eq!(
            inlined_body(
                "CREATE FUNCTION f(x int) RETURNS bigint LANGUAGE sql AS 'SELECT x::int8'"
            ),
            "CAST (CAST (?1 AS int4) AS bigint)"
        );
    }

    #[test]
    fn a_body_of_another_type_is_cast_to_the_return_type() {
        assert_eq!(
            inlined_body("CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 1'"),
            "CAST (1 AS int4)"
        );
        assert_eq!(
            inlined_body("CREATE FUNCTION f() RETURNS bigint LANGUAGE sql AS 'SELECT 1::int'"),
            "CAST (CAST (1 AS int4) AS bigint)"
        );
        // A cast with a type modifier is to another type than the return
        // type, whose modifier PostgreSQL ignores.
        assert_eq!(
            inlined_body(
                "CREATE FUNCTION f() RETURNS varchar LANGUAGE sql AS 'SELECT ''abc''::varchar(2)'"
            ),
            "CAST (CAST ('abc' AS varchar (2)) AS varchar)"
        );
    }
}
