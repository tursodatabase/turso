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
use crate::type_name::written_type_name;
use crate::{ParseError, ParseResult};

/// A prepared statement: its query, as pg_query prints it, and how many
/// parameters it has. Each parameter is an oid.
#[derive(Debug, Clone)]
pub struct PgPrepareStmt {
    pub name: String,
    pub parameter_count: usize,
    pub query: String,
}

#[derive(Debug, Clone)]
pub struct PgExecuteStmt {
    pub name: String,
    /// The text of each argument, which is a constant: `None` for NULL.
    pub args: Vec<Option<String>>,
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
///
/// FIXME(pg-catalog): Only `oid` is accepted, because the query is compiled
/// without the types of its parameters, and each parameter is written as a
/// cast to `oid` in the kept query. Typed parameters in the compiled query,
/// with the input function of the type to read an argument, replace this
/// limit.
pub fn try_extract_prepare(
    parse_result: &ParseResult,
) -> Result<Option<PgPrepareStmt>, ParseError> {
    let Some((NodeRef::PrepareStmt(stmt), ..)) = parse_result.protobuf.nodes().into_iter().next()
    else {
        return Ok(None);
    };
    for node in &stmt.argtypes {
        let Some(NodeEnum::TypeName(type_name)) = node.node.as_ref() else {
            return Err(ParseError::internal_error(
                "a PREPARE parameter is not a type",
            ));
        };
        let written = written_type_name(type_name).ok_or_else(|| {
            ParseError::not_supported("PREPARE with a parameter of this type, only oid")
        })?;
        let is_oid = written.name == "oid"
            && written
                .schema
                .as_deref()
                .is_none_or(|schema| schema == "pg_catalog")
            && written.modifiers.is_empty()
            && written.array_dimensions == 0;
        if !is_oid {
            return Err(ParseError::not_supported(format!(
                "PREPARE with a parameter of type {}, only oid",
                written.qualified_name()
            )));
        }
    }
    let parameter_count = stmt.argtypes.len();
    let query = stmt
        .query
        .as_deref()
        .ok_or_else(|| ParseError::internal_error("PREPARE has no query"))?;
    let query = crate::copy_parse_tree(query)?
        .node
        .ok_or_else(|| ParseError::internal_error("PREPARE has no query"))?;
    let query = crate::deparse_statement(query).map_err(|error| {
        ParseError::not_supported(format!("this statement in PREPARE: {error}"))
    })?;
    let mut parameters = parameters_of(&query)?;
    if parameters
        .iter()
        .any(|(_, _, number)| *number as usize > parameter_count)
    {
        return Err(ParseError::not_supported(
            "PREPARE with a parameter whose type is not written",
        ));
    }
    parameters.sort_by_key(|(start, ..)| std::cmp::Reverse(*start));
    let mut query = query;
    for (_, end, _) in parameters {
        query.insert_str(end, "::pg_catalog.oid");
    }
    Ok(Some(PgPrepareStmt {
        name: stmt.name.clone(),
        parameter_count,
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
        .map(constant_text)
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

/// The byte span and the number of each parameter in `query`. The scanner
/// finds every one, also in a part of the statement that the nodes of the
/// parse tree do not list, such as the rows of a VALUES list.
fn parameters_of(query: &str) -> Result<Vec<(usize, usize, i32)>, ParseError> {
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
                .map(|number| (start, end, number))
                .ok_or_else(|| ParseError::internal_error("a parameter is not $ and a number"))
        })
        .collect()
}

/// The text of a string or a number that is a constant of `EXECUTE`, which
/// may be signed, and `None` for NULL.
fn constant_text(node: &Node) -> Result<Option<String>, ParseError> {
    let not_constant =
        || ParseError::not_supported("EXECUTE with a parameter that is not a constant");
    match node.node.as_ref() {
        Some(NodeEnum::AConst(constant)) => text_of(constant),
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
                Some(NodeEnum::AConst(constant)) => {
                    Ok(text_of(constant)?.map(|text| format!("{sign}{text}")))
                }
                _ => Err(not_constant()),
            }
        }
        _ => Err(not_constant()),
    }
}

fn text_of(constant: &AConst) -> Result<Option<String>, ParseError> {
    match (constant.isnull, constant.val.as_ref()) {
        (true, _) | (_, None) => Ok(None),
        (_, Some(Val::Sval(text))) => Ok(Some(text.sval.clone())),
        (_, Some(Val::Ival(number))) => Ok(Some(number.ival.to_string())),
        (_, Some(Val::Fval(number))) => Ok(Some(number.fval.clone())),
        (_, Some(Val::Boolval(_) | Val::Bsval(_))) => Err(ParseError::not_supported(
            "EXECUTE with a boolean or a bit string argument",
        )),
    }
}
