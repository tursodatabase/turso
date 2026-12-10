//! The checks of CREATE FUNCTION and CREATE PROCEDURE.
//!
//! tursopg supports functions in the SQL language whose body is one query,
//! which it inlines where they are called, and trigger functions in
//! PL/pgSQL (see [`crate::plpgsql`]). A statement that PostgreSQL rejects
//! gets PostgreSQL's error. Otherwise a statement that tursopg cannot run
//! gets an error that names the first feature that tursopg does not
//! support, so that each feature can be enabled on its own.

use crate::cmdtag::CommandTag;
use crate::names::extract_key_columns;
use crate::plpgsql::CompileError;
use crate::sqlstate::{
    SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_FEATURE_NOT_SUPPORTED,
    SQLSTATE_INVALID_FUNCTION_DEFINITION, SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_SYNTAX_ERROR,
    SQLSTATE_TOO_MANY_ARGUMENTS, SQLSTATE_UNDEFINED_OBJECT,
};
use crate::{FunctionTypeUse, ParseError};
use pg_query::protobuf::{
    a_const, node::Node, CreateFunctionStmt, DefElem, FunctionParameter, FunctionParameterMode,
    PLpgSqlFunction, TypeName, VariableSetKind,
};
use pg_query::NodeEnum;
use std::collections::HashMap;
use turso_pg_typing::{resolve, Builtins, Catalog};

/// The largest number of parameters of a function, which PostgreSQL has as
/// the build constant FUNC_MAX_ARGS.
const FUNC_MAX_ARGS: usize = 100;

/// Raises the errors of PostgreSQL that come before PostgreSQL looks for an
/// existing function with the same name and argument types, in the order
/// PostgreSQL raises them. Gives the error that comes after the look: the
/// error of the validator of the function's language, or else the error for
/// the first feature that tursopg does not support. The frontend looks for
/// the function first. Ok(None) when tursopg can define the function of
/// `stmt`, whose text is `sql`, with the setting check_function_bodies of
/// the session.
pub(crate) fn check_create_function(
    stmt: &CreateFunctionStmt,
    sql: &str,
    check_function_bodies: bool,
) -> Result<Option<ParseError>, ParseError> {
    if stmt.is_procedure {
        return Err(ParseError::not_supported("CREATE PROCEDURE"));
    }
    if extract_key_columns(&stmt.funcname)?.len() > 2 {
        return Err(ParseError::not_supported("a cross-database reference"));
    }
    let options = function_options(&stmt.options)?;
    let language = function_language(&options, stmt)?;
    let parameters = function_parameters(stmt)?;
    let mut parameter_types = Vec::with_capacity(parameters.len());
    let mut after_column_type = false;
    for (position, parameter) in parameters.iter().enumerate() {
        let class = check_parameter_type(parameter)?;
        // PostgreSQL looks up the type of each parameter before its other
        // checks, and fails when the table or the column of a %TYPE does
        // not exist. tursopg cannot look up a %TYPE, and refuses it after
        // the loop. So it checks the SETOF, VARIADIC and DEFAULT rules only
        // for the parameters before the first %TYPE.
        // FIXME(pg-catalog): The check of the names also runs after a %TYPE,
        // so it gives 42P13 where PostgreSQL fails at the lookup of a column
        // that does not exist. A lookup of the column in pg_attribute would
        // give the error of PostgreSQL, or the type, and then all checks
        // could run after a %TYPE.
        after_column_type |= class == TypeClass::ColumnType;
        if !after_column_type {
            check_setof_parameter(parameter)?;
            check_variadic_parameter(parameter, &class, &parameters[..position])?;
        }
        check_parameter_name(parameter, &parameters[..position])?;
        if !after_column_type {
            check_parameter_default(parameter, &parameters[..position])?;
        }
        parameter_types.push(class);
    }
    let result_type = check_result_type(stmt, &parameters, &parameter_types)?;
    let returns_set = stmt.return_type.as_ref().is_some_and(|t| t.setof);
    if options.contains_key("rows") && !returns_set {
        return Err(ParseError::sqlstate(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            "ROWS is not applicable when function does not return a set".to_string(),
        ));
    }
    // PostgreSQL's ProcedureCreate counts the parameters before the body is
    // checked.
    if parameters.len() > FUNC_MAX_ARGS {
        return Err(ParseError::sqlstate(
            SQLSTATE_TOO_MANY_ARGUMENTS,
            format!("functions cannot have more than {FUNC_MAX_ARGS} arguments"),
        ));
    }
    let body = function_body(&options, stmt, &language)?;
    // tursopg refuses the options that PostgreSQL looks up, and a RETURN or
    // BEGIN ATOMIC body, before the look for an existing function, because
    // it cannot do what PostgreSQL does with them before the look. When the
    // validator of SQL functions refuses a pseudo-type of the function after
    // the look, PostgreSQL gives that error unless these steps fail first,
    // and tursopg gives it in place of its refusal.
    // FIXME(pg-catalog): tursopg guesses that the lookups and the analysis
    // of the body succeed. A lookup of the options and an analysis of the
    // body with the types of pg_type and pg_proc would give the error of
    // PostgreSQL in all cases.
    let refuse_before_look = |refusal: ParseError| {
        if language != "sql" {
            return refusal;
        }
        check_sql_types(result_type.as_ref(), &parameter_types)
            .err()
            .unwrap_or(refusal)
    };
    check_lookup_options(&stmt.options).map_err(refuse_before_look)?;
    if language == "plpgsql" {
        // The copy of PostgreSQL's CREATE FUNCTION in libpg_query gives the
        // errors that the checks above do not give, such as a result type
        // that the output parameters do not give. PostgreSQL gives them before
        // it looks for an existing function, and the errors of the compiler
        // after it.
        let compiled = crate::plpgsql::compile(sql)?;
        // PostgreSQL reads the signature before it looks for an existing
        // function, so tursopg refuses what it cannot read before it looks.
        check_signature_features(&parameters, &parameter_types, result_type.as_ref())?;
        // PostgreSQL's ProcedureCreate looks for an existing function before
        // the validator of the language checks the function.
        // A PL/pgSQL function has its body in AS: function_body refuses the
        // other forms for a language other than SQL.
        let Some(body) = body else {
            unreachable!("a PL/pgSQL function has no body")
        };
        return Ok(check_plpgsql_function(
            stmt,
            compiled,
            body,
            &options,
            &parameters,
            &parameter_types,
            result_type.as_ref(),
            check_function_bodies,
        )
        .err());
    }
    // PostgreSQL parses and analyzes a RETURN or BEGIN ATOMIC body before it
    // looks for an existing function (interpret_AS_clause). tursopg cannot
    // analyze such a body, so it refuses it before it looks.
    match stmt.sql_body.as_ref().and_then(|body| body.node.as_ref()) {
        Some(Node::ReturnStmt(_)) => {
            return Err(refuse_before_look(ParseError::not_supported(
                "a RETURN function body",
            )))
        }
        Some(_) => {
            return Err(refuse_before_look(ParseError::not_supported(
                "a BEGIN ATOMIC function body",
            )))
        }
        None => {}
    }
    let signature = check_signature_features(&parameters, &parameter_types, result_type.as_ref());
    // tursopg cannot read a signature with the parts that
    // check_signature_features refuses, so it cannot look for an existing
    // function with that signature.
    let can_look = signature.is_ok();
    let refusal = check_sql_function(
        stmt,
        &options,
        &language,
        body,
        &parameters,
        &parameter_types,
        result_type.as_ref(),
        signature,
    )
    .err();
    match refusal {
        Some(error) if !can_look => Err(error),
        // PostgreSQL's validator of SQL functions parses the body after
        // ProcedureCreate looks for an existing function.
        refusal => Ok(refusal),
    }
}

/// Raises the errors of PostgreSQL's validator of SQL functions for the
/// function of `stmt`, written in `language` with the AS clause `body`, then
/// the error for the first feature that tursopg does not support.
/// `signature` is the result of [`check_signature_features`] for the
/// function.
#[expect(clippy::too_many_arguments)]
fn check_sql_function(
    stmt: &CreateFunctionStmt,
    options: &HashMap<&str, &DefElem>,
    language: &str,
    body: Option<&str>,
    parameters: &[&FunctionParameter],
    parameter_types: &[TypeClass],
    result_type: Option<&TypeClass>,
    signature: Result<(), ParseError>,
) -> Result<(), ParseError> {
    let is_sql = language == "sql";
    if is_sql {
        check_sql_types(result_type, parameter_types)?;
    }
    let body_statements = match body {
        Some(body) if is_sql => Some(parse_body(body)?),
        _ => None,
    };

    // PostgreSQL accepts the statement from here on.
    if !is_sql {
        return Err(ParseError::not_supported(format!("LANGUAGE {language}")));
    }
    if options.contains_key("window") {
        return Err(ParseError::not_supported("WINDOW in CREATE FUNCTION"));
    }
    if let Some(statements) = &body_statements {
        check_body_statements(statements)?;
    }
    signature?;
    for (parameter, class) in parameters.iter().zip(parameter_types) {
        check_parameter_features(parameter, class)?;
    }
    if let Some(class) = result_type {
        check_result_features(stmt, class)?;
    }
    check_option_features(&stmt.options, !parameters.is_empty())
}

/// Raises the errors of PostgreSQL's PL/pgSQL validator and compiler for a
/// function in PL/pgSQL, which the compiler gave as `compiled`, then the
/// error for the first feature that tursopg does not support. Ok for a
/// trigger function that tursopg can define.
#[expect(clippy::too_many_arguments)]
fn check_plpgsql_function(
    stmt: &CreateFunctionStmt,
    compiled: Result<PLpgSqlFunction, CompileError>,
    body: &str,
    options: &HashMap<&str, &DefElem>,
    parameters: &[&FunctionParameter],
    parameter_types: &[TypeClass],
    result_type: Option<&TypeClass>,
    check_function_bodies: bool,
) -> Result<(), ParseError> {
    // PostgreSQL's plpgsql_validator refuses the pseudo-types that PL/pgSQL
    // cannot pass, before it compiles the function.
    // FIXME(pg-catalog): the pseudo-types that a PL/pgSQL function can return
    // or take are found by name. PostgreSQL compares the oids of the types
    // with TRIGGEROID, EVENT_TRIGGEROID, RECORDOID and VOIDOID. A lookup in
    // pg_type replaces the names.
    if let Some(TypeClass::Pseudo(name)) = result_type {
        if !matches!(
            name.as_str(),
            "trigger" | "event_trigger" | "record" | "void"
        ) {
            return Err(ParseError::sqlstate(
                SQLSTATE_FEATURE_NOT_SUPPORTED,
                format!("PL/pgSQL functions cannot return type {name}"),
            ));
        }
    }
    for class in parameter_types {
        if let TypeClass::Pseudo(name) = class {
            if name != "record" {
                return Err(ParseError::sqlstate(
                    SQLSTATE_FEATURE_NOT_SUPPORTED,
                    format!("PL/pgSQL functions cannot accept type {name}"),
                ));
            }
        }
    }
    let pseudo_result = match result_type {
        Some(TypeClass::Pseudo(name)) => Some(name.as_str()),
        _ => None,
    };
    // FIXME(pg-catalog): libpg_query cannot look up the element type of an
    // array type, so it refuses each VARIADIC parameter. Here tursopg gives
    // the error of PostgreSQL's compiler for a trigger function or an event
    // trigger function with arguments (pl_comp.c), and refuses the other
    // functions with a VARIADIC parameter. A libpg_query that looks up the
    // element type would compile these functions and give the errors.
    if parameters
        .iter()
        .any(|parameter| parameter.mode() == FunctionParameterMode::FuncParamVariadic)
    {
        let arguments_error = match pseudo_result {
            Some("trigger") => Some("trigger functions cannot have declared arguments"),
            Some("event_trigger") => Some("event trigger functions cannot have declared arguments"),
            _ => None,
        };
        if let (Some(message), true) = (arguments_error, check_function_bodies) {
            return Err(crate::plpgsql::compiler_error(message.to_string(), body));
        }
        return Err(ParseError::not_supported("a VARIADIC parameter"));
    }
    let function = compiled.map_err(|error| error.into_parse_error(body, check_function_bodies))?;

    // PostgreSQL accepts the statement from here on.
    if pseudo_result != Some("trigger") {
        return Err(ParseError::not_supported(
            "a PL/pgSQL function that does not return trigger",
        ));
    }
    if stmt.return_type.as_ref().is_some_and(|t| t.setof) {
        return Err(ParseError::not_supported("RETURNS SETOF"));
    }
    if options.contains_key("window") {
        return Err(ParseError::not_supported("WINDOW in CREATE FUNCTION"));
    }
    crate::plpgsql::check_trigger_function_features(&function)?;
    // The compiler refuses a trigger function with parameters.
    check_option_features(&stmt.options, false)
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
                    SQLSTATE_INVALID_PARAMETER_VALUE,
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
                SQLSTATE_FEATURE_NOT_SUPPORTED,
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
            SQLSTATE_INVALID_FUNCTION_DEFINITION,
            "no language specified".to_string(),
        ));
    };
    let language = string_value(def)?;
    if !matches!(language, "sql" | "plpgsql" | "c" | "internal") {
        return Err(ParseError::sqlstate(
            SQLSTATE_UNDEFINED_OBJECT,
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

/// The class of a parameter's type, or the error for a type that is not
/// built in, which only a caller with a connection can tell.
fn check_parameter_type(parameter: &FunctionParameter) -> Result<TypeClass, ParseError> {
    let type_name = parameter
        .arg_type
        .as_ref()
        .ok_or_else(|| ParseError::internal_error("function parameter without a type"))?;
    match classify_type(type_name)? {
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

/// Raises PostgreSQL's error for a SETOF parameter.
fn check_setof_parameter(parameter: &FunctionParameter) -> Result<(), ParseError> {
    if parameter.arg_type.as_ref().is_some_and(|t| t.setof) {
        return Err(ParseError::sqlstate(
            SQLSTATE_INVALID_FUNCTION_DEFINITION,
            "functions cannot accept set arguments".to_string(),
        ));
    }
    Ok(())
}

/// Raises the errors of PostgreSQL's interpret_function_parameter_list for
/// a VARIADIC parameter, for `parameter`, whose type is `class`, after the
/// parameters `earlier`: an input parameter after a VARIADIC parameter, and
/// a VARIADIC parameter whose type is not an array.
fn check_variadic_parameter(
    parameter: &FunctionParameter,
    class: &TypeClass,
    earlier: &[&FunctionParameter],
) -> Result<(), ParseError> {
    let invalid = |message: &str| {
        ParseError::sqlstate(SQLSTATE_INVALID_FUNCTION_DEFINITION, message.to_string())
    };
    let mode = parameter.mode();
    let follows_variadic = earlier
        .iter()
        .any(|earlier| earlier.mode() == FunctionParameterMode::FuncParamVariadic);
    if follows_variadic && is_input(mode) {
        return Err(invalid(
            "VARIADIC parameter must be the last input parameter",
        ));
    }
    if mode != FunctionParameterMode::FuncParamVariadic {
        return Ok(());
    }
    // PostgreSQL accepts anyarray, anycompatiblearray, "any" and each type
    // that has an element type (get_element_type).
    let is_array = match class {
        TypeClass::Array(_) => true,
        TypeClass::Polymorphic(name) => matches!(name.as_str(), "anyarray" | "anycompatiblearray"),
        TypeClass::Pseudo(name) => name == "\"any\"" || name.ends_with("[]"),
        TypeClass::Base => {
            let type_name = parameter
                .arg_type
                .as_ref()
                .expect("check_parameter_type refuses a parameter without a type");
            let names = extract_key_columns(&type_name.names)?;
            names
                .last()
                .is_some_and(|name| has_element_type(name.as_str()))
        }
        TypeClass::ColumnType => {
            unreachable!("check_create_function checks no VARIADIC rule from a %TYPE on")
        }
        TypeClass::NotBuiltIn { .. } => {
            unreachable!("check_parameter_type refuses a type that is not built in")
        }
    };
    if !is_array {
        return Err(invalid("VARIADIC parameter must be an array"));
    }
    Ok(())
}

/// Whether the built-in type `name` has an element type, as PostgreSQL's
/// get_element_type finds it. int2vector and oidvector are such types, and
/// name and point are not.
fn has_element_type(name: &str) -> bool {
    Builtins.type_oid(name).is_some_and(|oid| {
        resolve::get_element_type(&Builtins, i64::from(oid)) != resolve::INVALID_OID
    })
}

/// Raises the errors of PostgreSQL's interpret_function_parameter_list for
/// the DEFAULT of `parameter`, after the parameters `earlier`: a DEFAULT of
/// an output parameter, and an input parameter without a DEFAULT after one
/// with a DEFAULT. PostgreSQL computes the default between these checks.
fn check_parameter_default(
    parameter: &FunctionParameter,
    earlier: &[&FunctionParameter],
) -> Result<(), ParseError> {
    let invalid = |message: &str| {
        ParseError::sqlstate(SQLSTATE_INVALID_FUNCTION_DEFINITION, message.to_string())
    };
    match (&parameter.defexpr, is_input(parameter.mode())) {
        (Some(_), false) => Err(invalid("only input parameters can have default values")),
        // FIXME(pg-catalog): PostgreSQL computes the default here, and fails
        // for a default that it cannot compute or convert to the type of the
        // parameter, such as 'x' for an integer parameter. tursopg knows only
        // that NULL, and an integer constant for a number type, compute. It
        // refuses any other default here, before the checks of the later
        // parameters. An expression tree that carries PostgreSQL types, with
        // the casts of pg_cast, would compute the default.
        (Some(default), true) if !default_computes(default, parameter)? => Err(
            ParseError::not_supported("a function parameter with a DEFAULT"),
        ),
        (None, true) if earlier.iter().any(|earlier| earlier.defexpr.is_some()) => Err(invalid(
            "input parameters after one with a default value must also have defaults",
        )),
        _ => Ok(()),
    }
}

/// Whether PostgreSQL surely computes `default` as a value of the type of
/// `parameter`: NULL, or an integer constant for a number type without a
/// type modifier. Gives the error of PostgreSQL for a NULL that it cannot
/// convert to the type of the parameter.
fn default_computes(
    default: &pg_query::protobuf::Node,
    parameter: &FunctionParameter,
) -> Result<bool, ParseError> {
    let Some(Node::AConst(constant)) = &default.node else {
        return Ok(false);
    };
    let type_name = parameter
        .arg_type
        .as_ref()
        .expect("check_parameter_type refuses a parameter without a type");
    let names = extract_key_columns(&type_name.names)?;
    let name = names.last().map(String::as_str);
    if constant.isnull {
        if let (Some(name), true) = (name, type_name.array_bounds.is_empty()) {
            check_null_default(name)?;
        }
        return Ok(true);
    }
    let is_number = matches!(
        name,
        Some("int4" | "int8" | "numeric" | "float4" | "float8")
    );
    Ok(is_number
        && type_name.typmods.is_empty()
        && type_name.array_bounds.is_empty()
        && matches!(constant.val, Some(a_const::Val::Ival(_))))
}

/// Raises the error of PostgreSQL for a NULL default of a parameter of the
/// built-in type `name`. PostgreSQL converts NULL with the input function of
/// the type when that function is not strict, as pg_proc says, and the input
/// function of a pseudo-type such as trigger refuses every value.
/// PostgreSQL does not convert NULL, which has the type unknown, to internal
/// at all. Nor does it convert NULL to anyenum: its check of the polymorphic
/// types needs an enum type for anyenum, and unknown is not one
/// (check_generic_type_consistency).
fn check_null_default(name: &str) -> Result<(), ParseError> {
    if matches!(name, "internal" | "anyenum") {
        return Err(ParseError::sqlstate(
            SQLSTATE_DATATYPE_MISMATCH,
            format!("argument of DEFAULT must be type {name}, not type unknown"),
        ));
    }
    let input = Builtins
        .type_oid(name)
        .and_then(turso_pg_catalog::PgType::by_oid)
        .map(|row| row.typinput);
    let is_strict = input
        .and_then(turso_pg_catalog::PgProc::by_oid)
        .is_none_or(|row| row.proisstrict);
    if !is_strict {
        return Err(ParseError::sqlstate(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            format!("cannot accept a value of type {name}"),
        ));
    }
    Ok(())
}

/// Refuses a result and then a parameter of a pseudo-type in a function in
/// SQL, as PostgreSQL's validator of SQL functions does after the look for
/// an existing function.
fn check_sql_types(
    result_type: Option<&TypeClass>,
    parameter_types: &[TypeClass],
) -> Result<(), ParseError> {
    if let Some(TypeClass::Pseudo(name)) = result_type {
        if !matches!(name.as_str(), "record" | "void") {
            return Err(ParseError::sqlstate(
                SQLSTATE_INVALID_FUNCTION_DEFINITION,
                format!("SQL functions cannot return type {name}"),
            ));
        }
    }
    for class in parameter_types {
        if let TypeClass::Pseudo(name) = class {
            return Err(ParseError::sqlstate(
                SQLSTATE_INVALID_FUNCTION_DEFINITION,
                format!("SQL functions cannot have arguments of type {name}"),
            ));
        }
    }
    Ok(())
}

/// The class of the result type, or PostgreSQL's error for a function
/// without a result type or with a type that a result cannot have. A
/// function with OUT parameters can leave out its result type.
fn check_result_type(
    stmt: &CreateFunctionStmt,
    parameters: &[&FunctionParameter],
    parameter_types: &[TypeClass],
) -> Result<Option<TypeClass>, ParseError> {
    let invalid =
        |message: String| ParseError::sqlstate(SQLSTATE_INVALID_FUNCTION_DEFINITION, message);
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
    };
    match classify_type(type_name)? {
        // PostgreSQL finds the result type from the types of the arguments.
        // Which polymorphic parameter types determine which result types is
        // left to the rejection of polymorphic parameters.
        TypeClass::Polymorphic(_)
            if !parameter_types
                .iter()
                .any(|class| matches!(class, TypeClass::Polymorphic(_))) =>
        {
            Err(invalid("cannot determine result data type".to_string()))
        }
        // SQL functions cannot have internal parameters.
        TypeClass::Pseudo(name) if name == "internal" => Err(invalid(
            "unsafe use of pseudo-type \"internal\"".to_string(),
        )),
        TypeClass::NotBuiltIn { schema, name } => Err(ParseError::UnresolvedFunctionType {
            schema,
            name,
            full_name: type_name_text(type_name)?,
            is_array: !type_name.array_bounds.is_empty(),
            used_as: if type_name.setof {
                FunctionTypeUse::SetofResult
            } else {
                FunctionTypeUse::Result
            },
        }),
        class => Ok(Some(class)),
    }
}

fn is_input(mode: FunctionParameterMode) -> bool {
    !matches!(
        mode,
        FunctionParameterMode::FuncParamOut | FunctionParameterMode::FuncParamTable
    )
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
/// without a body or with two, as PostgreSQL's interpret_AS_clause gives it.
fn function_body<'a>(
    options: &HashMap<&str, &'a DefElem>,
    stmt: &CreateFunctionStmt,
    language: &str,
) -> Result<Option<&'a str>, ParseError> {
    let invalid = |message: &str| {
        ParseError::sqlstate(SQLSTATE_INVALID_FUNCTION_DEFINITION, message.to_string())
    };
    let Some(as_item) = options.get("as") else {
        if stmt.sql_body.is_none() {
            return Err(invalid("no function body specified"));
        }
        if language != "sql" {
            return Err(invalid(
                "inline SQL function body only valid for language SQL",
            ));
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
    // A function in C can name the file and the symbol of its code.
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
    pg_query::parse(body, pg_query::ParserOptions::DEFAULT).map_err(|error| {
        ParseError::sqlstate(
            SQLSTATE_SYNTAX_ERROR,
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
    let is_input_only =
        |parameter: &FunctionParameter| is_input(parameter.mode()) && !is_output(parameter.mode());
    let is_output_only = |parameter: &FunctionParameter| !is_input(parameter.mode());
    let used = earlier.iter().any(|earlier| {
        earlier.name == parameter.name
            && !(is_input_only(parameter) && is_output_only(earlier))
            && !(is_input_only(earlier) && is_output_only(parameter))
    });
    if used {
        return Err(ParseError::sqlstate(
            SQLSTATE_INVALID_FUNCTION_DEFINITION,
            format!("parameter name \"{}\" used more than once", parameter.name),
        ));
    }
    Ok(())
}

/// Refuses the parts of the signature of a function that tursopg cannot read
/// as PostgreSQL does before it looks for an existing function: a parameter
/// that is not an input parameter, a DEFAULT, which PostgreSQL computes, and
/// a type written with %TYPE.
fn check_signature_features(
    parameters: &[&FunctionParameter],
    parameter_types: &[TypeClass],
    result_type: Option<&TypeClass>,
) -> Result<(), ParseError> {
    for (parameter, class) in parameters.iter().zip(parameter_types) {
        match parameter.mode() {
            FunctionParameterMode::FuncParamOut => {
                return Err(ParseError::not_supported("an OUT parameter"))
            }
            FunctionParameterMode::FuncParamInout => {
                return Err(ParseError::not_supported("an INOUT parameter"))
            }
            FunctionParameterMode::FuncParamTable => {
                return Err(ParseError::not_supported("RETURNS TABLE"))
            }
            FunctionParameterMode::FuncParamIn
            | FunctionParameterMode::FuncParamDefault
            | FunctionParameterMode::FuncParamVariadic
            | FunctionParameterMode::Undefined => {}
        }
        if parameter.defexpr.is_some() {
            return Err(ParseError::not_supported(
                "a function parameter with a DEFAULT",
            ));
        }
        if *class == TypeClass::ColumnType {
            return Err(ParseError::not_supported(
                "%TYPE in a function parameter type",
            ));
        }
    }
    if result_type == Some(&TypeClass::ColumnType) {
        return Err(ParseError::not_supported("%TYPE in a function result type"));
    }
    Ok(())
}

fn check_parameter_features(
    parameter: &FunctionParameter,
    class: &TypeClass,
) -> Result<(), ParseError> {
    if parameter.mode() == FunctionParameterMode::FuncParamVariadic {
        return Err(ParseError::not_supported("a VARIADIC parameter"));
    }
    match class {
        TypeClass::Base => Ok(()),
        TypeClass::Polymorphic(name) => Err(ParseError::not_supported(format!(
            "a function parameter of polymorphic type {name}"
        ))),
        TypeClass::Array(name) => Err(ParseError::not_supported(format!(
            "a function parameter of array type {name}"
        ))),
        TypeClass::ColumnType => unreachable!("check_signature_features rejects %TYPE"),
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
        TypeClass::ColumnType => unreachable!("check_signature_features rejects %TYPE"),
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
            other => unreachable!("option {other} is rejected before the other options"),
        };
        return Err(ParseError::not_supported(format!(
            "{clause} in CREATE FUNCTION"
        )));
    }
    Ok(())
}

/// Refuses the options that PostgreSQL looks up when it reads the statement,
/// before it looks for an existing function, because tursopg cannot look
/// them up: SUPPORT names a function, SET a setting and TRANSFORM a
/// transform.
fn check_lookup_options(options: &[pg_query::protobuf::Node]) -> Result<(), ParseError> {
    for def in def_elems(options)? {
        let clause = match def.defname.as_str() {
            "support" => "SUPPORT",
            "transform" => "TRANSFORM",
            "set" => match def.arg.as_ref().and_then(|arg| arg.node.as_ref()) {
                Some(Node::VariableSetStmt(set))
                    if set.kind() == VariableSetKind::VarSetCurrent =>
                {
                    "SET FROM CURRENT"
                }
                _ => "SET",
            },
            _ => continue,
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

/// What a type name of a parameter or result names.
#[derive(Debug, Clone, PartialEq, Eq)]
enum TypeClass {
    /// A built-in type that holds data, such as `int4` or `text`.
    Base,
    /// A built-in type that stands for the types of the arguments, such as
    /// `anyelement`.
    Polymorphic(String),
    /// A built-in type that is not polymorphic and holds no data of its own,
    /// such as `record`, `void` or `trigger`, as PostgreSQL writes it in
    /// errors.
    Pseudo(String),
    /// An array of a built-in type, such as `int4[]`.
    Array(String),
    /// `table.column%TYPE`.
    ColumnType,
    /// A relation, a custom type such as a domain or an enum, or no type at
    /// all. Only a caller with a connection can tell which.
    NotBuiltIn {
        schema: Option<String>,
        name: String,
    },
}

fn classify_type(type_name: &TypeName) -> Result<TypeClass, ParseError> {
    if type_name.pct_type {
        return Ok(TypeClass::ColumnType);
    }
    let names = extract_key_columns(&type_name.names)?;
    let (schema, name) = match names.as_slice() {
        [name] => (None, name),
        [schema, name] => (Some(schema), name),
        _ => return Err(ParseError::not_supported("a cross-database reference")),
    };
    let is_built_in_schema = schema.is_none_or(|schema| schema == "pg_catalog");
    let class = if !is_built_in_schema {
        None
    } else if POLYMORPHIC_TYPES.contains(&name.as_str()) {
        Some(TypeClass::Polymorphic(name.clone()))
    } else if name == "any" {
        // "any" is a keyword, so PostgreSQL quotes it.
        Some(TypeClass::Pseudo("\"any\"".to_string()))
    } else if PSEUDO_TYPES.contains(&name.as_str()) {
        Some(TypeClass::Pseudo(name.clone()))
    } else if BASE_TYPES.contains(&name.as_str()) {
        Some(TypeClass::Base)
    } else {
        None
    };
    let not_built_in = TypeClass::NotBuiltIn {
        schema: schema.cloned(),
        name: name.clone(),
    };
    if type_name.array_bounds.is_empty() {
        return Ok(class.unwrap_or(not_built_in));
    }
    // PostgreSQL has arrays of base types and of two pseudo-types, but not of
    // polymorphic types. An array type has no number of dimensions, so
    // record[][] is record[].
    // FIXME(pg-catalog): the arrays of pseudo-types are found by name.
    // PostgreSQL has _cstring, which is a base type, and _record, which is a
    // pseudo-type (pg_type.typarray and typtype). A lookup in pg_type
    // replaces the names.
    Ok(match class {
        Some(TypeClass::Base) => TypeClass::Array(type_name_text(type_name)?),
        Some(TypeClass::Pseudo(name)) if name == "cstring" => {
            TypeClass::Array(type_name_text(type_name)?)
        }
        Some(TypeClass::Pseudo(name)) if name == "record" => {
            TypeClass::Pseudo("record[]".to_string())
        }
        _ => not_built_in,
    })
}

/// The type name as PostgreSQL writes it in an error about a type that does
/// not exist, such as `public.nosuch[]`.
fn type_name_text(type_name: &TypeName) -> Result<String, ParseError> {
    let mut text = extract_key_columns(&type_name.names)?.join(".");
    for _ in &type_name.array_bounds {
        text.push_str("[]");
    }
    Ok(text)
}

// FIXME(pg-catalog): the three lists that follow were copied by hand from
// pg_type, and they must follow the PostgreSQL version of pg_query. They are
// also one of three places that say what a type name is. The FIXME in
// postgres/frontend/pg_type.rs gives the plan for one type lookup.

/// The types that stand for the types of a function's arguments.
const POLYMORPHIC_TYPES: &[&str] = &[
    "anyelement",
    "anyarray",
    "anynonarray",
    "anyenum",
    "anyrange",
    "anymultirange",
    "anycompatible",
    "anycompatiblearray",
    "anycompatiblenonarray",
    "anycompatiblerange",
    "anycompatiblemultirange",
];

/// The pseudo-types that are not polymorphic.
const PSEUDO_TYPES: &[&str] = &[
    "any",
    "cstring",
    "internal",
    "language_handler",
    "fdw_handler",
    "table_am_handler",
    "index_am_handler",
    "tsm_handler",
    "record",
    "trigger",
    "event_trigger",
    "pg_ddl_command",
    "void",
    "unknown",
];

/// The built-in base, range and multirange types, by the names pg_query
/// gives them: `int` is `int4` and `double precision` is `float8`, for
/// example. It lists regdatabase, which the pg_type of PostgreSQL 18 does not
/// have.
const BASE_TYPES: &[&str] = &[
    "bool",
    "int2",
    "int4",
    "int8",
    "float4",
    "float8",
    "numeric",
    "money",
    "text",
    "varchar",
    "bpchar",
    "char",
    "name",
    "bytea",
    "uuid",
    "date",
    "time",
    "timetz",
    "timestamp",
    "timestamptz",
    "interval",
    "json",
    "jsonb",
    "xml",
    "inet",
    "cidr",
    "macaddr",
    "macaddr8",
    "bit",
    "varbit",
    "oid",
    "regclass",
    "regtype",
    "regproc",
    "regprocedure",
    "regnamespace",
    "regrole",
    "point",
    "line",
    "lseg",
    "box",
    "path",
    "polygon",
    "circle",
    "tsvector",
    "tsquery",
    "gtsvector",
    "jsonpath",
    "refcursor",
    "aclitem",
    "int2vector",
    "oidvector",
    "tid",
    "xid",
    "xid8",
    "cid",
    "pg_lsn",
    "pg_snapshot",
    "txid_snapshot",
    "regoper",
    "regoperator",
    "regconfig",
    "regdictionary",
    "regcollation",
    "regdatabase",
    "pg_node_tree",
    "pg_ndistinct",
    "pg_dependencies",
    "pg_mcv_list",
    "pg_brin_bloom_summary",
    "pg_brin_minmax_multi_summary",
    "int4range",
    "int8range",
    "numrange",
    "daterange",
    "tsrange",
    "tstzrange",
    "int4multirange",
    "int8multirange",
    "nummultirange",
    "datemultirange",
    "tsmultirange",
    "tstzmultirange",
];
