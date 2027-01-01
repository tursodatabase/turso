//! The CREATE TRIGGER and DROP TRIGGER statements that the frontend runs.
//!
//! tursopg supports a BEFORE trigger FOR EACH ROW on one of the events
//! INSERT, UPDATE, UPDATE OF a list of columns and DELETE, with or without a
//! WHEN condition, which executes a trigger function. A statement with
//! another form gets an error with SQLSTATE 0A000 that names the form, before
//! the frontend makes the checks of PostgreSQL.

use crate::names::extract_key_columns;
use crate::pg_query;
use crate::translator::PostgreSQLTranslator;
use crate::ParseError;
use pg_query::protobuf::{node::Node, CreateTrigStmt, ObjectType};
use pg_query::ParseResult;
use turso_ast as ast;

// The bits of `tgtype` in PostgreSQL (catalog/pg_trigger.h). The parse tree
// writes the timing and the events of CREATE TRIGGER with the same bits.
pub const TRIGGER_TYPE_ROW: i32 = 1;
pub const TRIGGER_TYPE_BEFORE: i32 = 1 << 1;
pub const TRIGGER_TYPE_INSERT: i32 = 1 << 2;
pub const TRIGGER_TYPE_DELETE: i32 = 1 << 3;
pub const TRIGGER_TYPE_UPDATE: i32 = 1 << 4;
pub const TRIGGER_TYPE_TRUNCATE: i32 = 1 << 5;
pub const TRIGGER_TYPE_INSTEAD: i32 = 1 << 6;

/// A name as a statement writes it: the schema, if the statement names one,
/// and the name.
pub type WrittenName = (Option<String>, String);

/// `CREATE TRIGGER name BEFORE event ON table FOR EACH ROW EXECUTE FUNCTION
/// function(arguments)`. `EXECUTE PROCEDURE` is the same statement.
#[derive(Debug, Clone)]
pub struct PgCreateTriggerStmt {
    pub name: String,
    /// The event. For `UPDATE OF`, the columns are the names that the
    /// statement writes, in its order.
    pub event: ast::TriggerEvent,
    pub table: WrittenName,
    /// The WHEN condition as the statement writes it.
    pub when: Option<ast::Expr>,
    pub function: WrittenName,
    /// The arguments that the trigger gives the function, as text.
    pub arguments: Vec<String>,
    /// The statement's own text.
    pub sql: String,
}

/// `DROP TRIGGER [IF EXISTS] name ON table [CASCADE | RESTRICT]`. No object
/// depends on a trigger, so CASCADE and RESTRICT do the same.
#[derive(Debug, Clone)]
pub struct PgDropTriggerStmt {
    pub name: String,
    pub table: WrittenName,
    pub if_exists: bool,
    /// The statement's own text.
    pub sql: String,
}

/// The CREATE TRIGGER statement of `parse_result`, or None for another
/// statement. Fails with 0A000 for a form of the statement that tursopg does
/// not support.
pub(crate) fn try_extract_create_trigger(
    sql: &str,
    parse_result: &ParseResult,
) -> Result<Option<PgCreateTriggerStmt>, ParseError> {
    let Some(Node::CreateTrigStmt(stmt)) = crate::first_statement(parse_result) else {
        return Ok(None);
    };
    let function = written_name(&extract_key_columns(&stmt.funcname)?)?;
    let event = supported_event(stmt)?;
    let relation = stmt
        .relation
        .as_ref()
        .ok_or_else(|| ParseError::internal_error("CREATE TRIGGER without a table"))?;
    if !relation.catalogname.is_empty() {
        return Err(ParseError::not_supported("a cross-database reference"));
    }
    let schema = (!relation.schemaname.is_empty()).then(|| relation.schemaname.clone());
    let when = stmt
        .when_clause
        .as_deref()
        .map(|when| PostgreSQLTranslator::new().translate_expr(when))
        .transpose()?;
    Ok(Some(PgCreateTriggerStmt {
        name: stmt.trigname.clone(),
        event,
        table: (schema, relation.relname.clone()),
        when,
        function,
        arguments: extract_key_columns(&stmt.args)?,
        sql: sql.trim().trim_end_matches(';').trim_end().to_string(),
    }))
}

/// The event of `stmt`, or the error 0A000 for a form that tursopg does not
/// support.
fn supported_event(stmt: &CreateTrigStmt) -> Result<ast::TriggerEvent, ParseError> {
    let unsupported = if stmt.isconstraint {
        Some("CREATE CONSTRAINT TRIGGER")
    } else if stmt.replace {
        Some("CREATE OR REPLACE TRIGGER")
    } else if stmt.timing == TRIGGER_TYPE_INSTEAD {
        Some("an INSTEAD OF trigger")
    } else if stmt.timing != TRIGGER_TYPE_BEFORE {
        Some("an AFTER trigger")
    } else if !stmt.row {
        // Without FOR EACH, a trigger is FOR EACH STATEMENT.
        Some("a FOR EACH STATEMENT trigger")
    } else if stmt.events & TRIGGER_TYPE_TRUNCATE != 0 {
        Some("a TRUNCATE trigger")
    } else if stmt.events.count_ones() != 1 {
        Some("a trigger for more than one event")
    } else if !stmt.transition_rels.is_empty() {
        Some("REFERENCING in a trigger")
    } else {
        None
    };
    if let Some(form) = unsupported {
        return Err(ParseError::not_supported(form));
    }
    // The grammar gives a list of columns only to UPDATE: `UPDATE OF a, b`.
    let columns = extract_key_columns(&stmt.columns)?;
    Ok(match (stmt.events, columns.is_empty()) {
        (TRIGGER_TYPE_INSERT, true) => ast::TriggerEvent::Insert,
        (TRIGGER_TYPE_DELETE, true) => ast::TriggerEvent::Delete,
        (TRIGGER_TYPE_UPDATE, true) => ast::TriggerEvent::Update,
        (TRIGGER_TYPE_UPDATE, false) => {
            ast::TriggerEvent::UpdateOf(columns.into_iter().map(ast::Name::exact).collect())
        }
        (events, _) => {
            return Err(ParseError::internal_error(format!(
                "CREATE TRIGGER with the events {events} and the columns {columns:?}"
            )))
        }
    })
}

/// The DROP TRIGGER statement of `parse_result`, or None for another
/// statement.
pub(crate) fn try_extract_drop_trigger(
    sql: &str,
    parse_result: &ParseResult,
) -> Result<Option<PgDropTriggerStmt>, ParseError> {
    let Some(Node::DropStmt(drop)) = crate::first_statement(parse_result) else {
        return Ok(None);
    };
    if ObjectType::try_from(drop.remove_type) != Ok(ObjectType::ObjectTrigger) {
        return Ok(None);
    }
    // The one object of the statement has the names of the table and then
    // of the trigger.
    let names = match drop.objects.as_slice() {
        [object] => match &object.node {
            Some(Node::List(list)) => extract_key_columns(&list.items)?,
            _ => return Err(ParseError::internal_error("DROP TRIGGER: invalid name")),
        },
        _ => return Err(ParseError::internal_error("DROP TRIGGER: invalid name")),
    };
    let Some((name, table)) = names.split_last() else {
        return Err(ParseError::internal_error("DROP TRIGGER without a name"));
    };
    Ok(Some(PgDropTriggerStmt {
        name: name.clone(),
        table: written_name(table)?,
        if_exists: drop.missing_ok,
        sql: sql.trim().trim_end_matches(';').trim_end().to_string(),
    }))
}

/// The name that the parts `names` write.
fn written_name(names: &[String]) -> Result<WrittenName, ParseError> {
    match names {
        [name] => Ok((None, name.clone())),
        [schema, name] => Ok((Some(schema.clone()), name.clone())),
        _ => Err(ParseError::not_supported("a cross-database reference")),
    }
}
