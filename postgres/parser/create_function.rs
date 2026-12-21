//! The checks of CREATE FUNCTION and CREATE PROCEDURE.
//!
//! tursopg supports functions in the SQL language whose body is one query,
//! which it inlines where they are called. A statement that PostgreSQL
//! rejects gets PostgreSQL's error. Otherwise a statement that tursopg cannot
//! run gets an error that names the first feature that tursopg does not
//! support, so that each feature can be enabled on its own.

use crate::cmdtag::CommandTag;
use crate::names::extract_key_columns;
use crate::{FunctionTypeUse, ParseError};
use pg_query::protobuf::{
    node::Node, CreateFunctionStmt, DefElem, FunctionParameter, FunctionParameterMode, TypeName,
    VariableSetKind,
};
use pg_query::NodeEnum;
use std::collections::HashMap;
use turso_pg_catalog::errcodes::{
    ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INVALID_FUNCTION_DEFINITION,
    ERRCODE_INVALID_PARAMETER_VALUE, ERRCODE_SYNTAX_ERROR, ERRCODE_TOO_MANY_ARGUMENTS,
    ERRCODE_UNDEFINED_OBJECT,
};

/// Raises the errors of PostgreSQL in the order PostgreSQL raises them, then
/// the error for the first feature that tursopg does not support. Ok when
/// tursopg can define the function of `stmt`.
/// The largest number of parameters of a function, which PostgreSQL has as
/// the build constant FUNC_MAX_ARGS.
const FUNC_MAX_ARGS: usize = 100;

pub(crate) fn check_create_function(stmt: &CreateFunctionStmt) -> Result<(), ParseError> {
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
    let result_type = check_result_type(stmt, &parameters, &parameter_types, is_sql)?;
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
    let body = function_body(&options, stmt, is_sql)?;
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
            return Err(ParseError::not_supported("a RETURN function body"))
        }
        Some(_) => return Err(ParseError::not_supported("a BEGIN ATOMIC function body")),
        None => {}
    }
    if options.contains_key("transform") {
        return Err(ParseError::not_supported("TRANSFORM in CREATE FUNCTION"));
    }
    if options.contains_key("window") {
        return Err(ParseError::not_supported("WINDOW in CREATE FUNCTION"));
    }
    if let Some(statements) = &body_statements {
        check_body_statements(statements)?;
    }
    for (parameter, class) in parameters.iter().zip(&parameter_types) {
        check_parameter_features(parameter, class)?;
    }
    if let Some(class) = &result_type {
        check_result_features(stmt, class)?;
    }
    check_option_features(&stmt.options, !parameters.is_empty())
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

fn numeric_value(def: &DefElem) -> Result<f64, ParseError> {
    match def.arg.as_ref().and_then(|arg| arg.node.as_ref()) {
        Some(Node::Integer(integer)) => Ok(integer.ival as f64),
        Some(Node::Float(float)) => float.fval.parse().map_err(|_| {
            ParseError::sqlstate(
                ERRCODE_FEATURE_NOT_SUPPORTED,
                format!("invalid number: {}", float.fval),
            )
        }),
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

/// The class of a parameter's type, or PostgreSQL's error for a type that a
/// parameter cannot have.
fn check_parameter_type(
    parameter: &FunctionParameter,
    is_sql: bool,
) -> Result<TypeClass, ParseError> {
    let type_name = parameter
        .arg_type
        .as_ref()
        .ok_or_else(|| ParseError::internal_error("function parameter without a type"))?;
    match classify_type(type_name)? {
        TypeClass::Pseudo(name) if is_sql => Err(ParseError::sqlstate(
            ERRCODE_INVALID_FUNCTION_DEFINITION,
            format!("SQL functions cannot have arguments of type {name}"),
        )),
        TypeClass::NotBuiltIn { schema, name } => Err(ParseError::UnresolvedFunctionType {
            schema,
            name,
            full_name: type_name_text(type_name)?,
            is_array: !type_name.array_bounds.is_empty(),
            used_as: FunctionTypeUse::Parameter,
        }),
        class => Ok(class),
    }
}

/// The class of the result type, or PostgreSQL's error for a function
/// without a result type or with a type that a result cannot have. A
/// function with OUT parameters can leave out its result type.
fn check_result_type(
    stmt: &CreateFunctionStmt,
    parameters: &[&FunctionParameter],
    parameter_types: &[TypeClass],
    is_sql: bool,
) -> Result<Option<TypeClass>, ParseError> {
    let invalid =
        |message: String| ParseError::sqlstate(ERRCODE_INVALID_FUNCTION_DEFINITION, message);
    let Some(type_name) = &stmt.return_type else {
        if parameters
            .iter()
            .any(|parameter| is_output(parameter.mode()))
        {
            return Ok(None);
        }
        return Err(invalid(
            "function result type must be specified".to_string(),
        ));
    }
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
    is_sql: bool,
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
    let body = match items.items.as_slice() {
        [item] => item,
        [item, _] if !is_sql => item,
        _ => return Err(invalid("only one AS item needed for language \"sql\"")),
    };
    match &body.node {
        Some(Node::String(body)) => Ok(Some(&body.sval)),
        _ => Err(ParseError::internal_error(
            "AS requires a function body".to_string(),
        )),
    }
}

fn parse_body(body: &str) -> Result<pg_query::ParseResult, ParseError> {
    pg_query::parse(body, pg_query::ParserOptions::DEFAULT).map_err(|error| {
        ParseError::sqlstate(
            ERRCODE_SYNTAX_ERROR,
            match error {
                pg_query::Error::Parse(message) => message,
                error => error.to_string(),
            },
        )
    })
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

fn check_parameter_features(
    parameter: &FunctionParameter,
    class: &TypeClass,
) -> Result<(), ParseError> {
    match parameter.mode() {
        FunctionParameterMode::FuncParamOut => {
            return Err(ParseError::not_supported("an OUT parameter"))
        }
        FunctionParameterMode::FuncParamInout => {
            return Err(ParseError::not_supported("an INOUT parameter"))
        }
        FunctionParameterMode::FuncParamVariadic => {
            return Err(ParseError::not_supported("a VARIADIC parameter"))
        }
        FunctionParameterMode::FuncParamTable => {
            return Err(ParseError::not_supported("RETURNS TABLE"))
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
    match class {
        TypeClass::Base => Ok(()),
        TypeClass::Polymorphic(name) => Err(ParseError::not_supported(format!(
            "a function parameter of polymorphic type {name}"
        ))),
        TypeClass::Array(name) => Err(ParseError::not_supported(format!(
            "a function parameter of array type {name}"
        ))),
        TypeClass::ColumnType => Err(ParseError::not_supported(
            "%TYPE in a function parameter type",
        )),
        TypeClass::Pseudo(_) | TypeClass::NotBuiltIn { .. } => {
            unreachable!("{class:?} is rejected with the error of PostgreSQL")
        }
    }
}

fn check_result_features(stmt: &CreateFunctionStmt, class: &TypeClass) -> Result<(), ParseError> {
    if stmt.return_type.as_ref().is_some_and(|t| t.setof) {
        return Err(ParseError::not_supported("RETURNS SETOF"));
    }
    match class {
        TypeClass::Base => Ok(()),
        TypeClass::Pseudo(name) => Err(ParseError::not_supported(format!("RETURNS {name}"))),
        TypeClass::Array(name) => Err(ParseError::not_supported(format!(
            "a function result of array type {name}"
        ))),
        TypeClass::ColumnType => Err(ParseError::not_supported("%TYPE in a function result type")),
        // A polymorphic result needs a polymorphic parameter, which is
        // rejected first.
        TypeClass::Polymorphic(_) | TypeClass::NotBuiltIn { .. } => {
            unreachable!("{class:?} is rejected before the function's result")
        }
    }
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
