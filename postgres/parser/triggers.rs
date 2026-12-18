//! The CREATE TRIGGER and DROP TRIGGER statements that the frontend runs.
//!
//! tursopg supports a BEFORE trigger FOR EACH ROW on one of the events
//! INSERT, UPDATE and DELETE, which executes a trigger function. A statement
//! with another form gets an error with SQLSTATE 0A000 that names the form,
//! before the frontend makes the checks of PostgreSQL. In a test build, a
//! trigger that executes `test_assign` is not one of these statements: the
//! translator makes it a trigger of the engine.

use crate::names::extract_key_columns;
use crate::pg_query;
use crate::ParseError;
use pg_query::protobuf::{node::Node, CreateTrigStmt, DropStmt, ObjectType, RangeVar};
use pg_query::{NodeRef, ParseResult};
use turso_ast as ast;

// The bits of `tgtype` in PostgreSQL (catalog/pg_trigger.h). The parse tree
// writes the timing and the events of CREATE TRIGGER with the same bits.
pub const TRIGGER_TYPE_ROW: i32 = 1;
pub const TRIGGER_TYPE_BEFORE: i32 = 1 << 1;
pub const TRIGGER_TYPE_INSERT: i32 = 1 << 2;
pub const TRIGGER_TYPE_DELETE: i32 = 1 << 3;
pub const TRIGGER_TYPE_UPDATE: i32 = 1 << 4;
const TRIGGER_TYPE_TRUNCATE: i32 = 1 << 5;
const TRIGGER_TYPE_INSTEAD: i32 = 1 << 6;

/// A name as a statement writes it: the schema, if the statement names one,
/// and the name.
pub type WrittenName = (Option<String>, String);

/// `CREATE TRIGGER name BEFORE event ON table FOR EACH ROW EXECUTE FUNCTION
/// function(arguments)`. `EXECUTE PROCEDURE` is the same statement.
#[derive(Debug, Clone)]
pub struct PgCreateTriggerStmt {
    pub name: String,
    pub event: ast::TriggerEvent,
    pub table: WrittenName,
    pub function: WrittenName,
    /// The arguments that the trigger gives the function, as text.
    pub arguments: Vec<String>,
}

/// `DROP TRIGGER [IF EXISTS] name ON table [CASCADE | RESTRICT]`. No object
/// depends on a trigger, so CASCADE and RESTRICT do the same.
#[derive(Debug, Clone)]
pub struct PgDropTriggerStmt {
    pub name: String,
    pub table: WrittenName,
    pub if_exists: bool,
}

/// The CREATE TRIGGER statement of `parse_result`, or None for another
/// statement. Fails with 0A000 for a form of the statement that tursopg does
/// not support.
pub(crate) fn try_extract_create_trigger(
    parse_result: &ParseResult,
) -> Result<Option<PgCreateTriggerStmt>, ParseError> {
    let nodes = parse_result.protobuf.nodes();
    let Some((NodeRef::CreateTrigStmt(stmt), ..)) = nodes.first() else {
        return Ok(None);
    };
    let function = written_name(&extract_key_columns(&stmt.funcname)?)?;
    #[cfg(feature = "test_assign")]
    if function == (None, crate::translator::TEST_ASSIGN_FUNCTION.to_string()) {
        return Ok(None);
    }
    let event = supported_event(stmt)?;
    let relation = stmt
        .relation
        .as_ref()
        .ok_or_else(|| ParseError::internal_error("CREATE TRIGGER without a table"))?;
    Ok(Some(PgCreateTriggerStmt {
        name: stmt.trigname.clone(),
        event,
        table: range_var_name(relation)?,
        function,
        arguments: extract_key_columns(&stmt.args)?,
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
    } else if !stmt.columns.is_empty() {
        Some("UPDATE OF in a trigger")
    } else if stmt.when_clause.is_some() {
        Some("a WHEN condition of a trigger")
    } else if !stmt.transition_rels.is_empty() {
        Some("REFERENCING in a trigger")
    } else {
        None
    };
    if let Some(form) = unsupported {
        return Err(ParseError::not_supported(form));
    }
    Ok(match stmt.events {
        TRIGGER_TYPE_INSERT => ast::TriggerEvent::Insert,
        TRIGGER_TYPE_DELETE => ast::TriggerEvent::Delete,
        TRIGGER_TYPE_UPDATE => ast::TriggerEvent::Update,
        events => {
            return Err(ParseError::internal_error(format!(
                "CREATE TRIGGER with the events {events}"
            )))
        }
    })
}

/// The DROP TRIGGER statement of `parse_result`, or None for another
/// statement.
pub(crate) fn try_extract_drop_trigger(
    parse_result: &ParseResult,
) -> Result<Option<PgDropTriggerStmt>, ParseError> {
    let nodes = parse_result.protobuf.nodes();
    let Some((NodeRef::DropStmt(drop), ..)) = nodes.first() else {
        return Ok(None);
    };
    if ObjectType::try_from(drop.remove_type) != Ok(ObjectType::ObjectTrigger) {
        return Ok(None);
    }
    let names = drop_names(drop)?;
    let Some((name, table)) = names.split_last() else {
        return Err(ParseError::internal_error("DROP TRIGGER without a name"));
    };
    Ok(Some(PgDropTriggerStmt {
        name: name.clone(),
        table: written_name(table)?,
        if_exists: drop.missing_ok,
    }))
}

/// The names of the one object of `drop`: the table and then the trigger.
fn drop_names(drop: &DropStmt) -> Result<Vec<String>, ParseError> {
    match drop.objects.as_slice() {
        [object] => match &object.node {
            Some(Node::List(list)) => extract_key_columns(&list.items),
            _ => Err(ParseError::internal_error("DROP TRIGGER: invalid name")),
        },
        _ => Err(ParseError::internal_error("DROP TRIGGER: invalid name")),
    }
}

/// The name that the parts `names` write.
fn written_name(names: &[String]) -> Result<WrittenName, ParseError> {
    match names {
        [name] => Ok((None, name.clone())),
        [schema, name] => Ok((Some(schema.clone()), name.clone())),
        _ => Err(ParseError::not_supported("a cross-database reference")),
    }
}

fn range_var_name(relation: &RangeVar) -> Result<WrittenName, ParseError> {
    if !relation.catalogname.is_empty() {
        return Err(ParseError::not_supported("a cross-database reference"));
    }
    let schema = (!relation.schemaname.is_empty()).then(|| relation.schemaname.clone());
    Ok((schema, relation.relname.clone()))
}
