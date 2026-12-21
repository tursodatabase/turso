//! `PREPARE`, `EXECUTE` and `DEALLOCATE` of SQL.
//!
//! A prepared statement is its query with the types of its parameters.
//! `EXECUTE` binds each constant argument, cast to the type that `PREPARE`
//! gave, to the parameter of the query. A client that sends `PREPARE` as a
//! statement of its own, such as pg_dump, is the reason for this: a driver
//! uses the extended query protocol instead.

use pg_query::{NodeEnum, NodeRef};

use crate::type_name::written_type_name;
use crate::{ParseError, ParseResult};
use turso_pg_catalog::errcodes::{
    ERRCODE_DUPLICATE_PSTATEMENT, ERRCODE_INVALID_SQL_STATEMENT_NAME, ERRCODE_SYNTAX_ERROR,
};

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

pub fn wrong_argument_count(name: &str) -> ParseError {
    ParseError::sqlstate(
        ERRCODE_SYNTAX_ERROR,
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
pub(crate) fn try_extract_prepare(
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
    Ok(Some(PgExecuteStmt {
        name: stmt.name.clone(),
        args,
    }))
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
