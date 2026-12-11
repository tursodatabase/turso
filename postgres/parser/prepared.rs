//! `PREPARE`, `EXECUTE` and `DEALLOCATE` of SQL.
//!
//! A prepared statement is its query with the types of its parameters.
//! `EXECUTE` binds each constant argument, cast to the type that `PREPARE`
//! gave, to the parameter of the query. A client that sends `PREPARE` as a
//! statement of its own, such as pg_dump, is the reason for this: a driver
//! uses the extended query protocol instead.

use pg_query::protobuf::a_const::Val;
use pg_query::protobuf::{AConst, Node};
use pg_query::{NodeEnum, NodeRef};

use crate::sqlstate::{
    SQLSTATE_DUPLICATE_PREPARED_STATEMENT, SQLSTATE_INVALID_SQL_STATEMENT_NAME,
    SQLSTATE_SYNTAX_ERROR,
};
use crate::type_name::{written_type_name, WrittenTypeName};
use crate::{ParseError, ParseResult};

/// A prepared statement: its query and the type of each parameter.
#[derive(Debug, Clone)]
pub struct PgPrepareStmt {
    pub name: String,
    pub parameter_types: Vec<WrittenTypeName>,
    pub query: String,
}

#[derive(Debug, Clone)]
pub struct PgExecuteStmt {
    pub name: String,
    pub args: Vec<ExecuteArgument>,
}

/// A constant argument of `EXECUTE`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecuteArgument {
    Null,
    String(String),
    Number(String),
    Boolean(bool),
}

#[derive(Debug, Clone)]
pub struct PgDeallocateStmt {
    /// The name of the statement, or `None` for `DEALLOCATE ALL`.
    pub name: Option<String>,
}

pub fn already_prepared(name: &str) -> ParseError {
    ParseError::sqlstate(
        SQLSTATE_DUPLICATE_PREPARED_STATEMENT,
        format!("prepared statement \"{name}\" already exists"),
    )
}

pub fn not_prepared(name: &str) -> ParseError {
    ParseError::sqlstate(
        SQLSTATE_INVALID_SQL_STATEMENT_NAME,
        format!("prepared statement \"{name}\" does not exist"),
    )
}

pub fn wrong_argument_count(name: &str) -> ParseError {
    ParseError::sqlstate(
        SQLSTATE_SYNTAX_ERROR,
        format!("wrong number of parameters for prepared statement \"{name}\""),
    )
}

/// `PREPARE name [(type, ...)] AS query`. The types of the parameters must
/// be written: PostgreSQL infers a type that is left out, and this does not.
pub fn try_extract_prepare(
    parse_result: &ParseResult,
) -> Result<Option<PgPrepareStmt>, ParseError> {
    let Some((NodeRef::PrepareStmt(stmt), ..)) = parse_result.protobuf.nodes().into_iter().next()
    else {
        return Ok(None);
    };
    let mut parameter_types = Vec::with_capacity(stmt.argtypes.len());
    for node in &stmt.argtypes {
        let Some(NodeEnum::TypeName(type_name)) = node.node.as_ref() else {
            return Err(ParseError::internal_error(
                "a PREPARE parameter is not a type",
            ));
        };
        let written = written_type_name(type_name)
            .ok_or_else(|| ParseError::not_supported("PREPARE with a parameter of this type"))?;
        parameter_types.push(written);
    }
    let parameter_count = parameter_types.len();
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
    let numbers = parameter_numbers(&query)?;
    assert!(
        numbers.iter().all(|number| *number >= 1),
        "the scanner reads a parameter number from 1"
    );
    if numbers
        .iter()
        .any(|number| *number as usize > parameter_count)
    {
        return Err(ParseError::not_supported(
            "PREPARE with a parameter whose type is not written",
        ));
    }
    Ok(Some(PgPrepareStmt {
        name: stmt.name.clone(),
        parameter_types,
        query,
    }))
}

/// `EXECUTE name [(constant, ...)]`.
pub fn try_extract_execute(
    parse_result: &ParseResult,
) -> Result<Option<PgExecuteStmt>, ParseError> {
    let Some((NodeRef::ExecuteStmt(stmt), ..)) = parse_result.protobuf.nodes().into_iter().next()
    else {
        return Ok(None);
    };
    let args = stmt
        .params
        .iter()
        .map(constant_argument)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Some(PgExecuteStmt {
        name: stmt.name.clone(),
        args,
    }))
}

/// `DEALLOCATE [PREPARE] name` and `DEALLOCATE [PREPARE] ALL`.
pub fn try_extract_deallocate(parse_result: &ParseResult) -> Option<PgDeallocateStmt> {
    let (NodeRef::DeallocateStmt(stmt), ..) = parse_result.protobuf.nodes().into_iter().next()?
    else {
        return None;
    };
    Some(PgDeallocateStmt {
        name: (!stmt.isall).then(|| stmt.name.clone()),
    })
}

/// The number of each parameter in `query`. The scanner finds every one, also
/// in a part of the statement that the nodes of the parse tree do not list,
/// such as the rows of a VALUES list.
fn parameter_numbers(query: &str) -> Result<Vec<i32>, ParseError> {
    use pg_query::protobuf::Token;

    let scan = pg_query::scan(query).map_err(|error| ParseError::PgQuery(error.into()))?;
    scan.tokens
        .iter()
        .filter(|token| token.token == Token::Param as i32)
        .map(|token| {
            let (start, end) = (token.start as usize, token.end as usize);
            query
                .get(start + 1..end)
                .and_then(|digits| digits.parse::<i32>().ok())
                .ok_or_else(|| ParseError::internal_error("a parameter is not $ and a number"))
        })
        .collect()
}

/// A string or a number that is a constant of `EXECUTE`. A number may be
/// signed.
fn constant_argument(node: &Node) -> Result<ExecuteArgument, ParseError> {
    let not_constant =
        || ParseError::not_supported("EXECUTE with a parameter that is not a constant");
    match node.node.as_ref() {
        Some(NodeEnum::AConst(constant)) => argument_of(constant),
        Some(NodeEnum::AExpr(expr)) if expr.lexpr.is_none() => {
            let sign = match expr.name.first().and_then(|name| name.node.as_ref()) {
                Some(NodeEnum::String(sign)) if matches!(sign.sval.as_str(), "-" | "+") => {
                    sign.sval.as_str()
                }
                _ => return Err(not_constant()),
            };
            match expr
                .rexpr
                .as_deref()
                .and_then(|operand| operand.node.as_ref())
            {
                Some(NodeEnum::AConst(constant)) => match argument_of(constant)? {
                    ExecuteArgument::Number(text) => Ok(ExecuteArgument::Number(match sign {
                        "+" => text,
                        _ => match text.strip_prefix('-') {
                            Some(unsigned) => unsigned.to_string(),
                            None => format!("-{text}"),
                        },
                    })),
                    _ => Err(not_constant()),
                },
                _ => Err(not_constant()),
            }
        }
        _ => Err(not_constant()),
    }
}

fn argument_of(constant: &AConst) -> Result<ExecuteArgument, ParseError> {
    match (constant.isnull, constant.val.as_ref()) {
        (true, _) | (_, None) => Ok(ExecuteArgument::Null),
        (_, Some(Val::Sval(text))) => Ok(ExecuteArgument::String(text.sval.clone())),
        (_, Some(Val::Ival(number))) => Ok(ExecuteArgument::Number(number.ival.to_string())),
        (_, Some(Val::Fval(number))) => Ok(ExecuteArgument::Number(number.fval.clone())),
        (_, Some(Val::Boolval(value))) => Ok(ExecuteArgument::Boolean(value.boolval)),
        (_, Some(Val::Bsval(_))) => Err(ParseError::not_supported(
            "EXECUTE with a bit string argument",
        )),
    }
}
