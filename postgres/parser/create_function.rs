//! The checks of CREATE FUNCTION and CREATE PROCEDURE.
//!
//! tursopg supports functions in the SQL language whose body is one query,
//! which it inlines where they are called, and trigger functions in
//! PL/pgSQL (see [`crate::plpgsql`]). A statement that PostgreSQL rejects
//! gets PostgreSQL's error. Otherwise a statement that tursopg cannot run
//! gets an error that names the first feature that tursopg does not
//! support, so that each feature can be enabled on its own.

use crate::cmdtag::CommandTag;
use crate::errcodes::{
    ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INVALID_FUNCTION_DEFINITION,
    ERRCODE_INVALID_PARAMETER_VALUE, ERRCODE_TOO_MANY_ARGUMENTS, ERRCODE_UNDEFINED_OBJECT,
};
use crate::names::extract_key_columns;
use crate::pg_query;
use crate::translator::FunctionBody;
use crate::ParseError;
use pg_query::protobuf::{
    node::Node, CreateFunctionStmt, DefElem, FunctionParameter, FunctionParameterMode,
    VariableSetKind,
};
use pg_query::NodeEnum;
use std::collections::HashMap;

/// The largest number of parameters of a function, which PostgreSQL has as
/// the build constant FUNC_MAX_ARGS.
const FUNC_MAX_ARGS: usize = 100;

/// Raises the errors of PostgreSQL in the order PostgreSQL raises them, then
/// the error for the first feature that tursopg does not support. Ok when
/// tursopg can define the function of `stmt`, whose text is `sql`, with the
/// body that the PL/pgSQL compiler gives for a function in PL/pgSQL.
pub(crate) fn check_create_function(
    stmt: &CreateFunctionStmt,
    sql: &str,
) -> Result<Option<FunctionBody>, ParseError> {
    if stmt.is_procedure {
        return Err(ParseError::not_supported("CREATE PROCEDURE"));
    }
    if extract_key_columns(&stmt.funcname)?.len() > 2 {
        return Err(ParseError::not_supported("a cross-database reference"));
    }
    let options = function_options(&stmt.options)?;
    let language = function_language(&options, stmt)?;
    let is_sql = language == "sql";
    let parameters = function_parameters(stmt)?;
    for (position, parameter) in parameters.iter().enumerate() {
        check_parameter_name(parameter, &parameters[..position])?;
    }
    check_result_type(stmt, &parameters)?;
    let returns_set = stmt.return_type.as_ref().is_some_and(|t| t.setof);
    if options.contains_key("rows") && !returns_set {
        return Err(ParseError::sqlstate(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "ROWS is not applicable when function does not return a set".to_string(),
        ));
    }
    // PostgreSQL's ProcedureCreate counts the parameters before the body is
    // checked.
    if parameters.len() > FUNC_MAX_ARGS {
        return Err(ParseError::sqlstate(
            ERRCODE_TOO_MANY_ARGUMENTS,
            format!("functions cannot have more than {FUNC_MAX_ARGS} arguments"),
        ));
    }
    let body = function_body(&options, stmt, &language)?;
    if language == "plpgsql" {
        return check_plpgsql_function(stmt, sql, body, &options).map(Some);
    }
    let body_statements = match body {
        Some(body) if is_sql => Some(parse_body(body)?),
        _ => None,
    };

    // PostgreSQL accepts the statement from here on.
    if !is_sql {
        return Err(ParseError::not_supported(format!("LANGUAGE {language}")));
    }
    match stmt.sql_body.as_ref().and_then(|body| body.node.as_ref()) {
        Some(Node::ReturnStmt(_)) => {
            return Err(ParseError::not_supported("a RETURN function body"));
        }
        Some(_) => return Err(ParseError::not_supported("a BEGIN ATOMIC function body")),
        None => {}
    }
    check_transform_and_window(&options)?;
    if let Some(statements) = &body_statements {
        check_body_statements(statements)?;
    }
    for parameter in &parameters {
        check_parameter_features(parameter)?;
    }
    if stmt.return_type.as_ref().is_some_and(|t| t.setof) {
        return Err(ParseError::not_supported("RETURNS SETOF"));
    }
    check_option_features(&stmt.options, !parameters.is_empty())?;
    Ok(None)
}

/// Refuses a function in PL/pgSQL that tursopg cannot define: tursopg
/// defines a trigger function whose body returns NEW, OLD or NULL. `sql` is
/// the text of the statement, which the PL/pgSQL compiler reads, and `body`
/// is the body in it. This function checks the parts of the statement around
/// the body, and gives the tree or the error of the compiler. The
/// frontend checks the statements of the body when it defines the function,
/// and checks with the typer that the function returns trigger.
fn check_plpgsql_function(
    stmt: &CreateFunctionStmt,
    sql: &str,
    body: Option<&str>,
    options: &HashMap<&str, &DefElem>,
) -> Result<FunctionBody, ParseError> {
    // The checks before the compiler refuse each function that tursopg cannot
    // define whatever its body is. So the error of the compiler is always about
    // the body: PostgreSQL makes other checks on the parameters, the result
    // type and the options before it compiles the body.
    //
    // The frontend checks the type itself with the typer. This check of the
    // written name comes first, so that the error names what tursopg does not
    // support before the checks of the body.
    if !returns_trigger(stmt)? {
        return Err(ParseError::not_supported(
            "a PL/pgSQL function that does not return trigger",
        ));
    }
    if stmt.return_type.as_ref().is_some_and(|t| t.setof) {
        return Err(ParseError::not_supported("RETURNS SETOF"));
    }
    if !stmt.parameters.is_empty() {
        return Err(ParseError::not_supported(
            "a PL/pgSQL function with parameters",
        ));
    }
    let Some(body) = body else {
        return Err(ParseError::not_supported(
            "a PL/pgSQL function with an inline SQL body",
        ));
    };
    check_transform_and_window(options)?;
    check_option_features(&stmt.options, false)?;
    match crate::plpgsql::compile(sql) {
        Ok(function) => {
            crate::plpgsql::refuse_empty_format_before_using(body)?;
            Ok(FunctionBody::Plpgsql(Box::new(function)))
        }
        // FIXME(pg-catalog): the compiler of libpg_query has no catalog. It takes the type of
        // a variable that it does not find, such as a domain or an enum, for record, and a
        // %TYPE or %ROWTYPE type for a scalar without a type. Then it can refuse a body that
        // PostgreSQL compiles, such as `SELECT 1, 2 INTO x, y` when x has a domain type.
        // tursopg cannot run a body with a DECLARE section. The word can also be in a comment
        // or a string, and then the error is only less exact. A compiler that finds the types
        // in the catalog of tursopg would give the errors of PostgreSQL.
        Err(error) if body.to_ascii_lowercase().contains("declare") => {
            Err(ParseError::not_supported(format!(
                "a PL/pgSQL function with DECLARE that does not compile ({error})"
            )))
        }
        Err(ParseError::Sqlstate {
            sqlstate,
            message,
            hint,
        }) => Ok(FunctionBody::PlpgsqlDoesNotCompile {
            sqlstate,
            message,
            hint,
        }),
        Err(error) => Err(error),
    }
}

/// Whether `stmt` writes the type trigger as its result type, as `trigger` or
/// `pg_catalog.trigger`, without array bounds.
fn returns_trigger(stmt: &CreateFunctionStmt) -> Result<bool, ParseError> {
    let Some(return_type) = &stmt.return_type else {
        return Ok(false);
    };
    let is_trigger = match extract_key_columns(&return_type.names)?.as_slice() {
        [name] => name == "trigger",
        [schema, name] => schema == "pg_catalog" && name == "trigger",
        _ => false,
    };
    Ok(is_trigger && return_type.array_bounds.is_empty())
}

/// Refuses the options TRANSFORM and WINDOW, which tursopg does not support
/// in a function of any language. [`check_option_features`] expects that
/// these options are refused before it.
fn check_transform_and_window(options: &HashMap<&str, &DefElem>) -> Result<(), ParseError> {
    if options.contains_key("transform") {
        return Err(ParseError::not_supported("TRANSFORM in CREATE FUNCTION"));
    }
    if options.contains_key("window") {
        return Err(ParseError::not_supported("WINDOW in CREATE FUNCTION"));
    }
    Ok(())
}

/// The options of CREATE FUNCTION by name, such as `language` or
/// `volatility`. SET options are left out: there can be several.
fn function_options(
    options: &[pg_query::protobuf::Node],
) -> Result<HashMap<&str, &DefElem>, ParseError> {
    let mut by_name = HashMap::new();
    for def in def_elems(options)? {
        if def.defname == "set" {
            continue;
        }
        if by_name.insert(def.defname.as_str(), def).is_some() {
            return Err(ParseError::conflicting_options());
        }
    }
    for (name, clause) in [("cost", "COST"), ("rows", "ROWS")] {
        if let Some(def) = by_name.get(name) {
            if numeric_value(def)? <= 0.0 {
                return Err(ParseError::sqlstate(
                    ERRCODE_INVALID_PARAMETER_VALUE,
                    format!("{clause} must be positive"),
                ));
            }
        }
    }
    // PostgreSQL's interpret_func_parallel compares the word as the grammar
    // gives it, which is in lowercase unless it is in quotes.
    if let Some(def) = by_name.get("parallel") {
        if !matches!(string_value(def)?, "safe" | "restricted" | "unsafe") {
            return Err(ParseError::syntax_error(
                "parameter \"parallel\" must be SAFE, RESTRICTED, or UNSAFE",
            ));
        }
    }
    Ok(by_name)
}

fn def_elems(options: &[pg_query::protobuf::Node]) -> Result<Vec<&DefElem>, ParseError> {
    options
        .iter()
        .map(|option| match &option.node {
            Some(Node::DefElem(def)) => Ok(def.as_ref()),
            _ => Err(ParseError::internal_error(
                "expected a function option".to_string(),
            )),
        })
        .collect()
}

pub(super) fn numeric_value(def: &DefElem) -> Result<f64, ParseError> {
    match def.arg.as_ref().and_then(|arg| arg.node.as_ref()) {
        Some(Node::Integer(integer)) => Ok(integer.ival as f64),
        Some(Node::Float(float)) => {
            // PostgreSQL's defGetNumeric uses atof. It reads the longest numeric
            // prefix, including hex digits, but stops at '_' or the 'o' or 'b' in 0o or 0b.
            let text = float.fval.as_str();
            let number = text.split_once('_').map_or(text, |(prefix, _)| prefix);
            let unsigned = number.strip_prefix('-').unwrap_or(number);
            let value = match unsigned.get(..2) {
                Some("0o" | "0O" | "0b" | "0B") => return Ok(0.0),
                Some("0x" | "0X") => crate::translator::decimal_literal(number).parse(),
                _ => number.parse(),
            };
            value.map_err(|_| {
                ParseError::sqlstate(
                    ERRCODE_FEATURE_NOT_SUPPORTED,
                    format!("invalid number: {text}"),
                )
            })
        }
        _ => Err(ParseError::internal_error(format!(
            "{} requires a numeric value",
            def.defname.to_uppercase()
        ))),
    }
}

/// The function's language. Without a LANGUAGE clause, a function whose body
/// is written in SQL (RETURN or BEGIN ATOMIC) is in language `sql`.
fn function_language(
    options: &HashMap<&str, &DefElem>,
    stmt: &CreateFunctionStmt,
) -> Result<String, ParseError> {
    let Some(def) = options.get("language") else {
        if stmt.sql_body.is_some() {
            return Ok("sql".to_string());
        }
        return Err(ParseError::sqlstate(
            ERRCODE_INVALID_FUNCTION_DEFINITION,
            "no language specified".to_string(),
        ));
    };
    let language = string_value(def)?;
    if !matches!(language, "sql" | "plpgsql" | "c" | "internal") {
        return Err(ParseError::sqlstate(
            ERRCODE_UNDEFINED_OBJECT,
            format!("language \"{language}\" does not exist"),
        ));
    }
    Ok(language.to_string())
}

fn string_value(def: &DefElem) -> Result<&str, ParseError> {
    match def.arg.as_ref().and_then(|arg| arg.node.as_ref()) {
        Some(Node::String(string)) => Ok(&string.sval),
        _ => Err(ParseError::internal_error(format!(
            "{} requires a name",
            def.defname.to_uppercase()
        ))),
    }
}

fn function_parameters(stmt: &CreateFunctionStmt) -> Result<Vec<&FunctionParameter>, ParseError> {
    stmt.parameters
        .iter()
        .map(|node| match &node.node {
            Some(Node::FunctionParameter(parameter)) => Ok(parameter.as_ref()),
            _ => Err(ParseError::internal_error(
                "expected a function parameter".to_string(),
            )),
        })
        .collect()
}

/// Rejects a function with no RETURNS clause and no OUT parameter, as PostgreSQL does.
/// Example: `CREATE FUNCTION f() LANGUAGE sql AS 'SELECT 1'` fails with 42P13.
fn check_result_type(
    stmt: &CreateFunctionStmt,
    parameters: &[&FunctionParameter],
) -> Result<(), ParseError> {
    let has_output_parameter = parameters
        .iter()
        .any(|parameter| is_output(parameter.mode()));
    if stmt.return_type.is_none() && !has_output_parameter {
        return Err(ParseError::sqlstate(
            ERRCODE_INVALID_FUNCTION_DEFINITION,
            "function result type must be specified".to_string(),
        ));
    }
    Ok(())
}

fn is_output(mode: FunctionParameterMode) -> bool {
    matches!(
        mode,
        FunctionParameterMode::FuncParamOut
            | FunctionParameterMode::FuncParamInout
            | FunctionParameterMode::FuncParamTable
    )
}

/// The text of the function body, or PostgreSQL's error for a function
/// without a body or with two.
fn function_body<'a>(
    options: &HashMap<&str, &'a DefElem>,
    stmt: &CreateFunctionStmt,
    language: &str,
) -> Result<Option<&'a str>, ParseError> {
    let invalid = |message: &str| {
        ParseError::sqlstate(ERRCODE_INVALID_FUNCTION_DEFINITION, message.to_string())
    };
    let Some(as_item) = options.get("as") else {
        if stmt.sql_body.is_none() {
            return Err(invalid("no function body specified"));
        }
        return Ok(None);
    };
    if stmt.sql_body.is_some() {
        return Err(invalid("duplicate function body specified"));
    }
    let Some(Node::List(items)) = as_item.arg.as_ref().and_then(|arg| arg.node.as_ref()) else {
        return Err(ParseError::internal_error(
            "AS requires a function body".to_string(),
        ));
    };
    // A function in C has the file and the symbol of its code. The other
    // languages have only the body (interpret_AS_clause of functioncmds.c).
    let body = match items.items.as_slice() {
        [item] => item,
        [item, _] if language == "c" => item,
        _ => {
            return Err(invalid(&format!(
                "only one AS item needed for language \"{language}\""
            )))
        }
    };
    match &body.node {
        Some(Node::String(body)) => Ok(Some(&body.sval)),
        _ => Err(ParseError::internal_error(
            "AS requires a function body".to_string(),
        )),
    }
}

fn parse_body(body: &str) -> Result<pg_query::ParseResult, ParseError> {
    pg_query::parse(body, pg_query::ParserOptions::DEFAULT).map_err(crate::parse_error)
}

/// Rejects a body that is not a single query.
fn check_body_statements(statements: &pg_query::ParseResult) -> Result<(), ParseError> {
    let [statement] = statements.protobuf.stmts.as_slice() else {
        if statements.protobuf.stmts.is_empty() {
            return Ok(());
        }
        return Err(ParseError::not_supported(
            "a function body with several statements",
        ));
    };
    match statement.stmt.as_ref().and_then(|stmt| stmt.node.as_ref()) {
        Some(NodeEnum::SelectStmt(select)) if select.into_clause.is_none() => Ok(()),
        Some(NodeEnum::SelectStmt(_)) => {
            Err(ParseError::not_supported("SELECT INTO in a function body"))
        }
        Some(
            NodeEnum::InsertStmt(_)
            | NodeEnum::UpdateStmt(_)
            | NodeEnum::DeleteStmt(_)
            | NodeEnum::MergeStmt(_),
        ) => Err(ParseError::not_supported(
            "a data-modifying statement in a function body",
        )),
        _ => Err(ParseError::not_supported(format!(
            "{} in a function body",
            match CommandTag::of(statements) {
                CommandTag::Unknown => "a utility statement",
                tag => tag.name(),
            }
        ))),
    }
}

/// Rejects a parameter with the name of one of the parameters `earlier` in
/// the list, as interpret_function_parameter_list of PostgreSQL does. An
/// input parameter and an output parameter can have the same name.
fn check_parameter_name(
    parameter: &FunctionParameter,
    earlier: &[&FunctionParameter],
) -> Result<(), ParseError> {
    if parameter.name.is_empty() {
        return Ok(());
    }
    let is_input_only = |parameter: &FunctionParameter| {
        matches!(
            parameter.mode(),
            FunctionParameterMode::FuncParamIn
                | FunctionParameterMode::FuncParamDefault
                | FunctionParameterMode::FuncParamVariadic
        )
    };
    let is_output_only = |parameter: &FunctionParameter| {
        matches!(
            parameter.mode(),
            FunctionParameterMode::FuncParamOut | FunctionParameterMode::FuncParamTable
        )
    };
    let used = earlier.iter().any(|earlier| {
        earlier.name == parameter.name
            && !(is_input_only(parameter) && is_output_only(earlier))
            && !(is_input_only(earlier) && is_output_only(parameter))
    });
    if used {
        return Err(ParseError::sqlstate(
            ERRCODE_INVALID_FUNCTION_DEFINITION,
            format!("parameter name \"{}\" used more than once", parameter.name),
        ));
    }
    Ok(())
}

fn check_parameter_features(parameter: &FunctionParameter) -> Result<(), ParseError> {
    match parameter.mode() {
        FunctionParameterMode::FuncParamOut => {
            return Err(ParseError::not_supported("an OUT parameter"));
        }
        FunctionParameterMode::FuncParamInout => {
            return Err(ParseError::not_supported("an INOUT parameter"));
        }
        FunctionParameterMode::FuncParamVariadic => {
            return Err(ParseError::not_supported("a VARIADIC parameter"));
        }
        FunctionParameterMode::FuncParamTable => {
            return Err(ParseError::not_supported("RETURNS TABLE"));
        }
        FunctionParameterMode::FuncParamIn
        | FunctionParameterMode::FuncParamDefault
        | FunctionParameterMode::Undefined => {}
    }
    if parameter.defexpr.is_some() {
        return Err(ParseError::not_supported(
            "a function parameter with a DEFAULT",
        ));
    }
    Ok(())
}

/// Rejects the first option that tursopg does not support, in the order of
/// the statement. The options that say how the planner may treat the
/// function, such as its volatility or cost, are supported. A STRICT
/// function returns NULL for a NULL argument without computing its body,
/// which an inlined function cannot do, so STRICT is supported only
/// without parameters.
fn check_option_features(
    options: &[pg_query::protobuf::Node],
    has_parameters: bool,
) -> Result<(), ParseError> {
    for def in def_elems(options)? {
        let clause = match def.defname.as_str() {
            "language" | "as" | "volatility" | "leakproof" | "parallel" | "cost" => continue,
            "strict" if bool_value(def) && has_parameters => "STRICT".to_string(),
            "strict" => continue,
            "security" if bool_value(def) => "SECURITY DEFINER".to_string(),
            "security" => continue,
            "rows" => unreachable!("ROWS needs SETOF, which is rejected first"),
            "support" => "SUPPORT".to_string(),
            "set" => match def.arg.as_ref().and_then(|arg| arg.node.as_ref()) {
                Some(Node::VariableSetStmt(set))
                    if set.kind() == VariableSetKind::VarSetCurrent =>
                {
                    "SET FROM CURRENT".to_string()
                }
                _ => "SET".to_string(),
            },
            other => unreachable!("option {other} is rejected before the other options"),
        };
        return Err(ParseError::not_supported(format!(
            "{clause} in CREATE FUNCTION"
        )));
    }
    Ok(())
}

fn bool_value(def: &DefElem) -> bool {
    matches!(
        def.arg.as_ref().and_then(|arg| arg.node.as_ref()),
        Some(Node::Boolean(boolean)) if boolean.boolval
    )
}
