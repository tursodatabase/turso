//! `PREPARE`, `EXECUTE` and `DEALLOCATE` of SQL.
//!
//! A prepared statement is its query plus the parameter types that `PREPARE` declares.
//! Clients such as pg_dump send `PREPARE` and `EXECUTE` as statements. The caller decides
//! the types and converts each `EXECUTE` argument.

use pg_query::{NodeEnum, NodeRef};
use turso_ast as ast;

use crate::translator::PostgreSQLTranslator;
use crate::{ParseError, ParseResult};
use turso_pg_catalog::errcodes::{
    ERRCODE_DUPLICATE_PSTATEMENT, ERRCODE_FEATURE_NOT_SUPPORTED,
    ERRCODE_INVALID_SQL_STATEMENT_NAME, ERRCODE_UNDEFINED_PARAMETER, ERRCODE_WINDOWING_ERROR,
};

/// A prepared statement: its query, as pg_query prints it, and its parameter types.
#[derive(Debug, Clone)]
pub struct PgPrepareStmt {
    pub name: String,
    /// The types of `$1`, `$2`, ... as written. A higher parameter number has no type here.
    pub parameter_types: Vec<ast::Type>,
    pub query: String,
}

#[derive(Debug, Clone)]
pub struct PgExecuteStmt {
    pub name: String,
    pub args: Vec<pg_query::protobuf::Node>,
}

#[derive(Debug, Clone)]
pub struct PgDeallocateStmt {
    /// The name of the statement, or `None` for `DEALLOCATE ALL`.
    pub name: Option<String>,
}

pub fn already_prepared(name: &str) -> ParseError {
    ParseError::sqlstate(
        ERRCODE_DUPLICATE_PSTATEMENT,
        format!("prepared statement \"{name}\" already exists"),
    )
}

pub fn not_prepared(name: &str) -> ParseError {
    ParseError::sqlstate(
        ERRCODE_INVALID_SQL_STATEMENT_NAME,
        format!("prepared statement \"{name}\" does not exist"),
    )
}

/// PostgreSQL's message and DETAIL when EXECUTE gives the wrong number of arguments.
pub fn wrong_argument_count(name: &str, expected: usize, given: usize) -> (String, String) {
    (
        format!("wrong number of parameters for prepared statement \"{name}\""),
        format!("Expected {expected} parameters but got {given}."),
    )
}

/// `PREPARE name [(type, ...)] AS query`.
pub fn try_extract_prepare(
    parse_result: &ParseResult,
) -> Result<Option<PgPrepareStmt>, ParseError> {
    let Some((NodeRef::PrepareStmt(stmt), ..)) = parse_result.protobuf.nodes().into_iter().next()
    else {
        return Ok(None);
    };
    let translator = PostgreSQLTranslator::new();
    let parameter_types = stmt
        .argtypes
        .iter()
        .map(|node| match node.node.as_ref() {
            Some(NodeEnum::TypeName(type_name)) => translator.translate_type_name(type_name),
            _ => Err(ParseError::internal_error(
                "a PREPARE parameter is not a type",
            )),
        })
        .collect::<Result<Vec<_>, _>>()?;
    let query = stmt
        .query
        .as_ref()
        .and_then(|node| node.node.as_ref())
        .ok_or_else(|| ParseError::internal_error("PREPARE has no query"))?;
    let query = query
        .deparse(pg_query::DeparseOptions::default())
        .map_err(|error| {
            ParseError::not_supported(format!("this statement in PREPARE: {error}"))
        })?;
    Ok(Some(PgPrepareStmt {
        name: stmt.name.clone(),
        parameter_types,
        query,
    }))
}

/// `EXECUTE name [(expression, ...)]`.
pub fn try_extract_execute(
    parse_result: &ParseResult,
) -> Result<Option<PgExecuteStmt>, ParseError> {
    let Some((NodeRef::ExecuteStmt(stmt), ..)) = parse_result.protobuf.nodes().into_iter().next()
    else {
        return Ok(None);
    };
    Ok(Some(PgExecuteStmt {
        name: stmt.name.clone(),
        args: stmt.params.clone(),
    }))
}

/// Refuses an EXECUTE argument with a subquery, a parameter or a window function, with
/// PostgreSQL's errors. Returns the called function names, for the caller to check.
pub fn check_execute_arguments(
    args: &[pg_query::protobuf::Node],
) -> Result<Vec<String>, ParseError> {
    let mut functions = Vec::new();
    for arg in args {
        let Some(node) = arg.node.as_ref() else {
            continue;
        };
        for (node, ..) in node.nodes() {
            match node {
                NodeRef::SubLink(_) => {
                    return Err(ParseError::sqlstate(
                        ERRCODE_FEATURE_NOT_SUPPORTED,
                        "cannot use subquery in EXECUTE parameter",
                    ));
                }
                NodeRef::ParamRef(param) => {
                    return Err(ParseError::sqlstate(
                        ERRCODE_UNDEFINED_PARAMETER,
                        format!("there is no parameter ${}", param.number),
                    ));
                }
                NodeRef::FuncCall(call) if call.over.is_some() => {
                    return Err(ParseError::sqlstate(
                        ERRCODE_WINDOWING_ERROR,
                        "window functions are not allowed in EXECUTE parameters",
                    ));
                }
                NodeRef::FuncCall(call) => {
                    if let Some(NodeEnum::String(name)) =
                        call.funcname.last().and_then(|name| name.node.as_ref())
                    {
                        functions.push(name.sval.clone());
                    }
                }
                _ => {}
            }
        }
    }
    Ok(functions)
}

/// Whether an EXECUTE argument has type unknown: a string constant or NULL.
pub fn argument_is_unknown(arg: &pg_query::protobuf::Node) -> bool {
    matches!(
        arg.node.as_ref(),
        Some(NodeEnum::AConst(constant)) if constant_type(constant) == Some(ConstantType::Unknown)
    )
}

/// The type that PostgreSQL assigns to a constant.
/// Example: `1` is integer, `3000000000` is bigint and `1.5` is numeric.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConstantType {
    /// A string or NULL.
    Unknown,
    Integer,
    Bigint,
    Numeric,
    Boolean,
}

/// An argument of EXECUTE that is a constant, or a cast of a constant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConstantArgument {
    pub constant: ConstantType,
    /// Whether the argument casts the constant (`'1'::int`). The cast gives the type.
    pub cast: bool,
}

/// An EXECUTE argument that is a constant or a cast of one. None for anything else.
pub fn constant_argument(arg: &pg_query::protobuf::Node) -> Option<ConstantArgument> {
    match arg.node.as_ref()? {
        NodeEnum::AConst(constant) => Some(ConstantArgument {
            constant: constant_type(constant)?,
            cast: false,
        }),
        NodeEnum::TypeCast(cast) => match cast.arg.as_ref()?.node.as_ref()? {
            NodeEnum::AConst(constant) => Some(ConstantArgument {
                constant: constant_type(constant)?,
                cast: true,
            }),
            _ => None,
        },
        _ => None,
    }
}

/// The type of `constant`. None for a bit string.
fn constant_type(constant: &pg_query::protobuf::AConst) -> Option<ConstantType> {
    use pg_query::protobuf::a_const::Val;
    if constant.isnull {
        return Some(ConstantType::Unknown);
    }
    match constant.val.as_ref()? {
        Val::Sval(_) => Some(ConstantType::Unknown),
        Val::Ival(_) => Some(ConstantType::Integer),
        Val::Fval(float) if float.fval.parse::<i64>().is_ok() => Some(ConstantType::Bigint),
        Val::Fval(_) => Some(ConstantType::Numeric),
        Val::Boolval(_) => Some(ConstantType::Boolean),
        Val::Bsval(_) => None,
    }
}

/// Returns `SELECT (arg1), (arg2), ...`, one row with the value of each argument. With
/// `types`, each value is cast to the type at the same position.
pub fn arguments_query(
    args: &[pg_query::protobuf::Node],
    types: Option<&[String]>,
) -> Result<String, ParseError> {
    let columns = args
        .iter()
        .enumerate()
        .map(|(index, arg)| {
            let expr = crate::policy_condition::deparse_expr(arg)?;
            Ok(match types {
                Some(types) => format!("CAST(({expr}) AS {})", types[index]),
                None => format!("({expr})"),
            })
        })
        .collect::<Result<Vec<_>, ParseError>>()?;
    Ok(format!("SELECT {}", columns.join(", ")))
}

/// `DEALLOCATE [PREPARE] name` and `DEALLOCATE [PREPARE] ALL`.
pub(crate) fn try_extract_deallocate(parse_result: &ParseResult) -> Option<PgDeallocateStmt> {
    let (NodeRef::DeallocateStmt(stmt), ..) = parse_result.protobuf.nodes().into_iter().next()?
    else {
        return None;
    };
    Some(PgDeallocateStmt {
        name: (!stmt.isall).then(|| stmt.name.clone()),
    })
}
