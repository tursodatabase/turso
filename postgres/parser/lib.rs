#![deny(unsafe_code)]

pub mod cmdtag;
pub mod copy;
mod create_function;
// The generated file has one constant per line, which rustfmt would split.
#[rustfmt::skip]
pub mod errcodes;
pub mod datetime_unit;
mod identifier_list;
mod names;
// A copy of the crate pg_query: see pg_query/VENDORED.md. The copy keeps the
// upstream code. Thus rustfmt does not format it, and clippy allows the lints
// that the upstream code breaks. The copy calls the C functions of
// libpg_query, so it needs unsafe code.
#[allow(unsafe_code)]
#[allow(
    clippy::clone_on_copy,
    clippy::len_zero,
    clippy::mem_replace_option_with_some,
    clippy::redundant_field_names
)]
#[rustfmt::skip]
pub mod pg_query;
mod policy_condition;
pub mod prepared;
mod recursion;
pub use names::schema_qualifier;
use pg_query::NodeEnum;
pub use pg_query::ParseResult;
use thiserror::Error;

mod stored_index;
mod stored_table;
pub mod translator;
mod type_name;
pub mod type_stmt;

pub use pg_query_error::PgQueryError;

mod pg_query_error {
    use crate::pg_query;

    /// An error of pg_query, such as SQL that PostgreSQL's grammar refuses.
    /// It is built only from a `pg_query::Error`, so an error of the
    /// translator cannot take this form and lose its SQLSTATE.
    #[derive(Debug)]
    pub struct PgQueryError(String);

    impl From<pg_query::Error> for PgQueryError {
        fn from(error: pg_query::Error) -> Self {
            Self(error.to_string())
        }
    }

    impl std::fmt::Display for PgQueryError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(&self.0)
        }
    }
}

#[derive(Debug, Error)]
pub enum ParseError {
    /// An error of pg_query, without a SQLSTATE.
    #[error("{0}")]
    PgQuery(PgQueryError),
    /// An error that PostgreSQL reports with this SQLSTATE.
    #[error("{message}")]
    Sqlstate {
        sqlstate: &'static str,
        message: String,
        /// PostgreSQL's HINT field: how to get the same result in a way
        /// that is supported. The message does not repeat it.
        hint: Option<String>,
    },
}

impl ParseError {
    /// An error that PostgreSQL reports with SQLSTATE `sqlstate`.
    pub fn sqlstate(sqlstate: &'static str, message: impl Into<String>) -> Self {
        Self::Sqlstate {
            sqlstate,
            message: message.into(),
            hint: None,
        }
    }

    /// PostgreSQL's error for an option given twice or with options that
    /// exclude each other.
    pub(crate) fn conflicting_options() -> Self {
        Self::syntax_error("conflicting or redundant options")
    }

    /// PostgreSQL's `feature_not_supported` error, reading "`what` is not supported".
    pub(crate) fn not_supported(what: impl std::fmt::Display) -> Self {
        Self::sqlstate(
            crate::errcodes::ERRCODE_FEATURE_NOT_SUPPORTED,
            format!("{what} is not supported"),
        )
    }

    /// PostgreSQL's `syntax_error`, for SQL that pg_query accepts but
    /// PostgreSQL refuses in a later step.
    pub(crate) fn syntax_error(message: impl Into<String>) -> Self {
        Self::sqlstate(crate::errcodes::ERRCODE_SYNTAX_ERROR, message)
    }

    /// PostgreSQL's `internal_error`, which PostgreSQL reports for an error
    /// raised without a SQLSTATE.
    pub(crate) fn internal_error(message: impl Into<String>) -> Self {
        Self::sqlstate(crate::errcodes::ERRCODE_INTERNAL_ERROR, message)
    }

    /// The error with the HINT `hint`.
    pub(crate) fn with_hint(self, hint: impl Into<String>) -> Self {
        match self {
            Self::Sqlstate {
                sqlstate, message, ..
            } => Self::Sqlstate {
                sqlstate,
                message,
                hint: Some(hint.into()),
            },
            other => unreachable!("a hint on an error without a SQLSTATE: {other:?}"),
        }
    }
}

pub use identifier_list::split_identifier_string;
pub use stored_index::{
    name_stored_index, parse_stored_index, rename_column_in_stored_index,
    rename_table_in_stored_index, stored_index_column_names,
};
pub use stored_table::{
    alter_stored_table, rename_column_in_stored_table, rename_table_in_stored_table,
    unqualified_calls_of_table_statement, UnqualifiedCall,
};
pub use type_name::{parse_type_name, TypeNameError, WrittenTypeName};

/// Parse a PostgreSQL SQL statement using pg_query
pub fn parse(sql: &str) -> Result<ParseResult, ParseError> {
    pg_query::parse(sql, pg_query::ParserOptions::DEFAULT).map_err(parse_error)
}

/// Parses a CREATE TABLE or ALTER TABLE statement, but does not truncate the
/// engine names of its relations. The statement is the stored text of a table,
/// or a statement with foreign keys that name their tables by engine name.
pub fn parse_stored_table(sql: &str) -> Result<ParseResult, ParseError> {
    let mut parsed = parse(sql)?;
    for raw in &mut parsed.protobuf.stmts {
        let Some(node) = raw.stmt.as_mut() else {
            continue;
        };
        if let Some(NodeEnum::CreateStmt(create)) = &mut node.node {
            if let Some(relation) = create.relation.as_mut() {
                restore_engine_name(sql, relation)?;
            }
        }
        // A session writes an engine name at each table that
        // `foreign_key_tables` finds. The same walk finds the names here.
        visit_foreign_key_tables(node, &mut |table| restore_engine_name(sql, table))?;
    }
    Ok(parsed)
}

/// Puts back the engine name of `relation` from `sql` if pg_query truncated
/// it.
fn restore_engine_name(
    sql: &str,
    relation: &mut pg_query::protobuf::RangeVar,
) -> Result<(), ParseError> {
    // Namespace prefixes are added after PostgreSQL has checked the user
    // name. Applying its identifier limit again can sever table/index and
    // foreign-key references when loading a schema.
    if relation.schemaname.is_empty()
        && names::is_mangled_name(&relation.relname)
        && relation.location >= 0
    {
        let start = relation.location as usize;
        let end = qualified_name_end(sql, start)?;
        relation.relname = turso_ast::Name::from_string(&sql[start..end])
            .as_str()
            .to_string();
    }
    Ok(())
}

/// The error for SQL that pg_query refuses. pg_query gives only the message
/// of PostgreSQL's error, so the SQLSTATE is 42601 unless [GRAMMAR_ERRORS] lists the message.
fn parse_error(error: pg_query::Error) -> ParseError {
    match error {
        pg_query::Error::Parse(message) | pg_query::Error::Scan(message) => {
            let sqlstate = GRAMMAR_ERRORS
                .iter()
                .find(|(format, _)| matches_format(format, &message))
                .map_or(crate::errcodes::ERRCODE_SYNTAX_ERROR, |(_, sqlstate)| {
                    sqlstate
                });
            ParseError::sqlstate(sqlstate, message)
        }
        // FIXME(pg-parse-tree): prost refuses a protobuf message nested more than 100 levels.
        // A parse tree that skips protobuf would let tursopg parse such a statement.
        pg_query::Error::Decode(_) => ParseError::sqlstate(
            crate::errcodes::ERRCODE_FEATURE_NOT_SUPPORTED,
            "statement nests more deeply than the parser of tursopg accepts".to_string(),
        ),
        error => ParseError::PgQuery(error.into()),
    }
}

/// PostgreSQL 18 raw parser errors that are not syntax errors, with their SQLSTATE.
/// `%s` and `%d` match any text.
const GRAMMAR_ERRORS: &[(&str, &str)] = {
    use crate::errcodes::*;
    &[
        ("UNENCRYPTED PASSWORD is no longer supported", ERRCODE_FEATURE_NOT_SUPPORTED),
        ("CREATE SCHEMA IF NOT EXISTS cannot include schema elements", ERRCODE_FEATURE_NOT_SUPPORTED),
        ("current database cannot be changed", ERRCODE_FEATURE_NOT_SUPPORTED),
        ("column number must be in range from 1 to %d", ERRCODE_INVALID_PARAMETER_VALUE),
        ("constraints cannot be altered to be NOT VALID", ERRCODE_FEATURE_NOT_SUPPORTED),
        ("modulus for hash partition provided more than once", ERRCODE_DUPLICATE_OBJECT),
        ("remainder for hash partition provided more than once", ERRCODE_DUPLICATE_OBJECT),
        ("MATCH PARTIAL not yet implemented", ERRCODE_FEATURE_NOT_SUPPORTED),
        ("a column list with %s is only supported for ON DELETE actions", ERRCODE_FEATURE_NOT_SUPPORTED),
        ("CREATE EXTENSION ... FROM is no longer supported", ERRCODE_FEATURE_NOT_SUPPORTED),
        ("CREATE OR REPLACE CONSTRAINT TRIGGER is not supported", ERRCODE_FEATURE_NOT_SUPPORTED),
        ("CREATE ASSERTION is not yet implemented", ERRCODE_FEATURE_NOT_SUPPORTED),
        ("dropping an enum value is not implemented", ERRCODE_FEATURE_NOT_SUPPORTED),
        ("aggregates cannot have output arguments", ERRCODE_FEATURE_NOT_SUPPORTED),
        ("WITH CHECK OPTION not supported on recursive views", ERRCODE_FEATURE_NOT_SUPPORTED),
        ("only string constants are supported in JSON_TABLE path specification", ERRCODE_FEATURE_NOT_SUPPORTED),
        ("precision for type float must be at least 1 bit", ERRCODE_INVALID_PARAMETER_VALUE),
        ("precision for type float must be less than 54 bits", ERRCODE_INVALID_PARAMETER_VALUE),
        ("UNIQUE predicate is not yet implemented", ERRCODE_FEATURE_NOT_SUPPORTED),
        ("frame start cannot be UNBOUNDED FOLLOWING", ERRCODE_WINDOWING_ERROR),
        ("frame starting from following row cannot end with current row", ERRCODE_WINDOWING_ERROR),
        ("frame end cannot be UNBOUNDED PRECEDING", ERRCODE_WINDOWING_ERROR),
        ("frame starting from current row cannot have preceding rows", ERRCODE_WINDOWING_ERROR),
        ("frame starting from following row cannot have preceding rows", ERRCODE_WINDOWING_ERROR),
        ("unrecognized JSON encoding: %s", ERRCODE_INVALID_PARAMETER_VALUE),
        ("role name \"%s\" is reserved", ERRCODE_RESERVED_NAME),
        ("%s cannot be used as a role name here", ERRCODE_RESERVED_NAME),
        ("an ordered-set aggregate with a VARIADIC direct argument must have one VARIADIC aggregated argument of the same data type", ERRCODE_FEATURE_NOT_SUPPORTED),
        ("%s constraints cannot be marked DEFERRABLE", ERRCODE_FEATURE_NOT_SUPPORTED),
        ("%s constraints cannot be marked NOT VALID", ERRCODE_FEATURE_NOT_SUPPORTED),
        ("%s constraints cannot be marked NO INHERIT", ERRCODE_FEATURE_NOT_SUPPORTED),
        ("%s constraints cannot be marked NOT ENFORCED", ERRCODE_FEATURE_NOT_SUPPORTED),
        ("%s constraints cannot be marked ENFORCED", ERRCODE_FEATURE_NOT_SUPPORTED),
        ("unrecognized partitioning strategy \"%s\"", ERRCODE_INVALID_PARAMETER_VALUE),
        ("unsafe use of string constant with Unicode escapes", ERRCODE_FEATURE_NOT_SUPPORTED),
        ("invalid Unicode escape", ERRCODE_INVALID_ESCAPE_SEQUENCE),
        ("unsafe use of \\' in a string literal", ERRCODE_NONSTANDARD_USE_OF_ESCAPE_CHARACTER),
    ]
};

/// Whether `message` matches the printf `format`, where `%s` and `%d` match any text.
fn matches_format(format: &str, message: &str) -> bool {
    let mut parts = format.split("%s").flat_map(|part| part.split("%d"));
    let Some(first) = parts.next() else {
        return message.is_empty();
    };
    let Some(mut rest) = message.strip_prefix(first) else {
        return false;
    };
    let parts: Vec<&str> = parts.collect();
    let Some((last, middle)) = parts.split_last() else {
        return rest.is_empty();
    };
    for part in middle {
        match rest.find(part) {
            Some(at) => rest = &rest[at + part.len()..],
            None => return false,
        }
    }
    rest.ends_with(last)
}

/// Whether the first statement in `parsed` sends rows to the client.
pub fn returns_rows(parsed: &ParseResult) -> bool {
    match first_statement(parsed) {
        Some(NodeEnum::SelectStmt(select)) => select.into_clause.is_none(),
        Some(NodeEnum::InsertStmt(insert)) => insert
            .returning_clause
            .as_ref()
            .is_some_and(|clause| !clause.exprs.is_empty()),
        Some(NodeEnum::UpdateStmt(update)) => update
            .returning_clause
            .as_ref()
            .is_some_and(|clause| !clause.exprs.is_empty()),
        Some(NodeEnum::DeleteStmt(delete)) => delete
            .returning_clause
            .as_ref()
            .is_some_and(|clause| !clause.exprs.is_empty()),
        Some(NodeEnum::MergeStmt(merge)) => merge
            .returning_clause
            .as_ref()
            .is_some_and(|clause| !clause.exprs.is_empty()),
        Some(NodeEnum::ExplainStmt(_) | NodeEnum::VariableShowStmt(_)) => true,
        _ => false,
    }
}

fn first_statement(parsed: &ParseResult) -> Option<&NodeEnum> {
    parsed.protobuf.stmts.first()?.stmt.as_ref()?.node.as_ref()
}

/// Split a multi-statement SQL string into individual statements.
/// Returns the individual statement strings (without trailing semicolons).
///
/// The parser knows that the semicolons in the BEGIN ATOMIC body of CREATE
/// FUNCTION do not end the statement. Text with a syntax error is an error,
/// because PostgreSQL runs none of the statements in it.
pub fn split_statements(sql: &str) -> Result<Vec<String>, ParseError> {
    let parts = pg_query::split_with_parser(sql).map_err(|e| ParseError::PgQuery(e.into()))?;
    Ok(parts
        .into_iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect())
}

/// Get tables referenced in a query
pub fn get_tables(sql: &str) -> Result<Vec<String>, ParseError> {
    let result = parse(sql)?;
    Ok(result.tables())
}

/// Normalize a query (replace constants with $1, $2, etc.)
pub fn normalize(sql: &str) -> Result<String, ParseError> {
    pg_query::normalize(sql).map_err(|e| ParseError::PgQuery(e.into()))
}

/// Get a fingerprint for a query (for caching/deduplication)
pub fn fingerprint(sql: &str) -> Result<String, ParseError> {
    pg_query::fingerprint(
        sql,
        pg_query::ParserOptions::DEFAULT,
        pg_query::FingerprintOptions::DEFAULT,
    )
    .map(|fp| fp.hex)
    .map_err(|e| ParseError::PgQuery(e.into()))
}

/// Quote an identifier following PostgreSQL's server-side quote_identifier()
/// rules: return it bare only when it is all lower-case ASCII letters,
/// digits, and underscores, does not start with a digit, and is not a
/// keyword outside the unreserved category; otherwise wrap it in double
/// quotes with embedded quotes doubled.
pub fn quote_identifier(ident: &str) -> String {
    let safe_chars = !ident.is_empty()
        && !ident.starts_with(|c: char| c.is_ascii_digit())
        && ident
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if safe_chars && !keyword_requires_quoting(ident) {
        return ident.to_string();
    }
    format!("\"{}\"", ident.replace('"', "\"\""))
}

/// The name of a sequence, as its `parts` (`[name]` or `[schema, name]`),
/// written so that `regclass` reads it back: each part is quoted where it
/// needs quotes. A dot inside a part stays inside it.
fn sequence_name_text(parts: &[&str]) -> String {
    parts
        .iter()
        .map(|part| quote_identifier(part))
        .collect::<Vec<_>>()
        .join(".")
}

/// The unqualified type names (byte offset and name) of a CREATE TABLE, ALTER TABLE, CREATE
/// POLICY, CREATE INDEX or CREATE DOMAIN statement. These statements store their text. Empty for
/// other statements.
pub fn unqualified_type_names_of_table_statement(
    parse_result: &ParseResult,
) -> Vec<(usize, String)> {
    use pg_query::protobuf::node::Node;

    let [raw] = parse_result.protobuf.stmts.as_slice() else {
        return Vec::new();
    };
    let tree = match raw.stmt.as_ref().and_then(|stmt| stmt.node.as_ref()) {
        Some(Node::CreateStmt(create)) => serde_json::to_value(create),
        Some(Node::AlterTableStmt(alter)) => serde_json::to_value(alter),
        Some(Node::CreatePolicyStmt(policy)) => serde_json::to_value(policy),
        Some(Node::IndexStmt(index)) => serde_json::to_value(index),
        Some(Node::CreateDomainStmt(domain)) => serde_json::to_value(domain),
        _ => return Vec::new(),
    }
    .expect("a parse tree serializes");
    // pg_query cannot walk every node, so walk the serde tree and find each TypeName by its
    // fields.
    let mut names = Vec::new();
    collect_unqualified_type_names(&tree, &mut names);
    names
}

/// The fields of a serialized `TypeName` node.
const TYPE_NAME_FIELDS: [&str; 8] = [
    "array_bounds",
    "location",
    "names",
    "pct_type",
    "setof",
    "type_oid",
    "typemod",
    "typmods",
];

fn collect_unqualified_type_names(value: &serde_json::Value, names: &mut Vec<(usize, String)>) {
    match value {
        serde_json::Value::Object(object) => {
            if object.len() == TYPE_NAME_FIELDS.len()
                && TYPE_NAME_FIELDS
                    .iter()
                    .all(|field| object.contains_key(*field))
            {
                if let Some(name) = unqualified_type_name(object) {
                    names.push(name);
                }
            }
            object
                .values()
                .for_each(|value| collect_unqualified_type_names(value, names));
        }
        serde_json::Value::Array(values) => values
            .iter()
            .for_each(|value| collect_unqualified_type_names(value, names)),
        _ => {}
    }
}

/// The location and name of a serialized `TypeName` with one name.
fn unqualified_type_name(
    type_name: &serde_json::Map<String, serde_json::Value>,
) -> Option<(usize, String)> {
    let [name] = type_name["names"].as_array()?.as_slice() else {
        return None;
    };
    let name = name["node"]["String"]["sval"]
        .as_str()
        .expect("a name of a type is a String node");
    let location = type_name["location"]
        .as_u64()
        .expect("a type name of a statement has a location");
    Some((
        usize::try_from(location).expect("a location is a byte offset"),
        name.to_string(),
    ))
}

/// `sql` with `schema` in front of the name that starts at byte
/// offset `location`.
pub fn qualify_name_at(sql: &str, location: usize, schema: &str) -> String {
    let mut sql = sql.to_string();
    sql.insert_str(location, &format!("{}.", quote_identifier(schema)));
    sql
}

/// `sql` with the index name `name` before the `ON` keyword of a CREATE
/// INDEX statement, which starts at byte offset `location`.
pub fn name_create_index(sql: &str, location: usize, name: &str) -> String {
    let mut sql = sql.to_string();
    sql.insert_str(location, &format!("{} ", quote_identifier(name)));
    sql
}

/// Returns `sql` with `CONSTRAINT name` before a constraint that the CREATE
/// TABLE or ALTER TABLE ADD CONSTRAINT statement `sql` adds without a name. The
/// constraint starts at the byte offset `location`.
pub fn name_added_constraint(sql: &str, location: usize, name: &str) -> String {
    let mut sql = sql.to_string();
    sql.insert_str(location, &format!("CONSTRAINT {} ", quote_identifier(name)));
    sql
}

/// `sql`, a CREATE TABLE statement, with its serial or identity column
/// `column` written out with its sequence `sequence`, the parts of the name the stored
/// text gives it. A serial column becomes what `serial` stands for: the
/// integer type, NOT NULL and a DEFAULT of `nextval` of `sequence`. An
/// identity column keeps its kind and gets a `SEQUENCE NAME` option. A table
/// is loaded from its stored text, so the text has to name the sequence when
/// the sequence is not named `<table>_<column>_seq`.
pub fn write_out_serial_column(
    sql: &str,
    column: &str,
    sequence: &[&str],
) -> Result<String, ParseError> {
    use pg_query::protobuf::node::Node;
    use pg_query::NodeRef;

    let parse_result = parse(sql)?;
    let nodes = parse_result.protobuf.nodes();
    let Some((NodeRef::CreateStmt(create), ..)) = nodes.first() else {
        return Err(ParseError::internal_error("not a CREATE TABLE statement"));
    };
    let col_def = create
        .table_elts
        .iter()
        .find_map(|element| match &element.node {
            Some(Node::ColumnDef(col_def)) if col_def.colname == column => Some(col_def),
            _ => None,
        })
        .ok_or_else(|| ParseError::internal_error(format!("no column \"{column}\"")))?;
    let identity = col_def
        .constraints
        .iter()
        .find_map(|constraint| match &constraint.node {
            Some(Node::Constraint(constraint))
                if constraint.contype == pg_query::protobuf::ConstrType::ConstrIdentity as i32 =>
            {
                Some(constraint)
            }
            _ => None,
        });
    if let Some(identity) = identity {
        let kind = if identity.generated_when == "a" {
            "ALWAYS"
        } else {
            "BY DEFAULT"
        };
        let start = identity.location as usize;
        let end = identity_constraint_end(sql, start)?;
        let name = sequence_name_text(sequence);
        return Ok(format!(
            "{}GENERATED {kind} AS IDENTITY (SEQUENCE NAME {name}){}",
            &sql[..start],
            &sql[end..]
        ));
    }
    let type_name = col_def
        .type_name
        .as_ref()
        .ok_or_else(|| ParseError::internal_error(format!("column \"{column}\" has no type")))?;
    let type_word = type_name.names.last().and_then(|name| match &name.node {
        Some(Node::String(word)) => Some(word.sval.to_lowercase()),
        _ => None,
    });
    let integer_type = match type_word.as_deref() {
        Some("serial" | "serial4") => "integer",
        Some("bigserial" | "serial8") => "bigint",
        Some("smallserial" | "serial2") => "smallint",
        _ => {
            return Err(ParseError::internal_error(format!(
                "column \"{column}\" is not a serial or identity column"
            )))
        }
    };
    let location = type_name.location as usize;
    let end = qualified_name_end(sql, location)?;
    let sequence = sequence_name_text(sequence).replace('\'', "''");
    Ok(format!(
        "{}{integer_type} NOT NULL DEFAULT nextval('{sequence}'){}",
        &sql[..location],
        &sql[end..]
    ))
}

/// `sql`, a CREATE TABLE statement, with its table named `name` and no
/// schema, as the text that the schema stores. A UNIQUE constraint that repeats the
/// PRIMARY KEY is dropped.
pub fn name_create_table(sql: &str, name: &str) -> Result<String, ParseError> {
    let mut parse_result = parse(sql)?;
    let create = parse_result
        .protobuf
        .stmts
        .first_mut()
        .and_then(|raw| raw.stmt.as_mut())
        .and_then(|stmt| stmt.node.as_mut());
    let Some(NodeEnum::CreateStmt(create)) = create else {
        return Err(ParseError::internal_error(
            "the text of a table is not a CREATE TABLE statement",
        ));
    };
    let merged = stored_table::merge_unique_with_primary_key(create);
    let relation = create
        .relation
        .as_mut()
        .ok_or_else(|| ParseError::internal_error("CREATE TABLE without the name of a table"))?;
    if !merged {
        return name_at(sql, relation.location as usize, name);
    }
    relation.catalogname.clear();
    relation.schemaname.clear();
    relation.relname = name.to_string();
    stored_table::print_create_table(std::mem::take(create))
}

/// The schema, if the statement names one, and the name of the table that
/// a CREATE TABLE statement creates.
pub fn create_table_name(parse_result: &ParseResult) -> Option<(Option<String>, String)> {
    use pg_query::NodeRef;

    let nodes = parse_result.protobuf.nodes();
    let Some((NodeRef::CreateStmt(create), ..)) = nodes.first() else {
        return None;
    };
    let relation = create.relation.as_ref()?;
    Some((
        (!relation.schemaname.is_empty()).then(|| relation.schemaname.clone()),
        relation.relname.clone(),
    ))
}

/// What a statement creates or alters. PostgreSQL checks that the current
/// role may do that before it resolves the other names of the statement.
#[derive(Debug, PartialEq, Eq)]
pub enum StatementTarget {
    /// The schema, if the statement names one, that CREATE TABLE creates in.
    CreatedIn(Option<String>),
    /// The schema, if the statement names one, that CREATE FUNCTION creates
    /// in.
    FunctionCreatedIn(Option<String>),
    /// The schema, if the statement names one, and the name of the table of
    /// ALTER TABLE, CREATE INDEX or CREATE POLICY.
    Table(Option<String>, String),
}

/// What the statement creates or alters, when PostgreSQL checks the current
/// role for it before it resolves the types, tables and functions that the
/// statement names. None for other statements. None for CREATE TABLE IF NOT
/// EXISTS, which core checks for
/// [`translator::create_table_if_not_exists_name`], and for CREATE TEMPORARY
/// TABLE, which the translation refuses.
pub fn statement_target(parse_result: &ParseResult) -> Option<StatementTarget> {
    use pg_query::protobuf::node::Node;
    use pg_query::protobuf::{ObjectType, RangeVar};
    use pg_query::NodeRef;

    let schema_of = |relation: &RangeVar| {
        (!relation.schemaname.is_empty()).then(|| relation.schemaname.clone())
    };
    let table = |relation: &Option<RangeVar>| {
        let relation = relation.as_ref()?;
        Some(StatementTarget::Table(
            schema_of(relation),
            relation.relname.clone(),
        ))
    };
    // The schema of a name that is written as `schema.name`.
    let schema_of_name = |name: &[pg_query::protobuf::Node]| match name {
        [schema, _] => match &schema.node {
            Some(Node::String(schema)) => Some(schema.sval.clone()),
            _ => None,
        },
        _ => None,
    };
    let nodes = parse_result.protobuf.nodes();
    match &nodes.first()?.0 {
        NodeRef::CreateStmt(create) => {
            let relation = create.relation.as_ref()?;
            if create.if_not_exists || relation.relpersistence == "t" {
                return None;
            }
            Some(StatementTarget::CreatedIn(schema_of(relation)))
        }
        NodeRef::CreateFunctionStmt(function) => Some(StatementTarget::FunctionCreatedIn(
            schema_of_name(&function.funcname),
        )),
        // The translation refuses ALTER TABLE IF EXISTS.
        NodeRef::AlterTableStmt(alter)
            if alter.objtype == ObjectType::ObjectTable as i32 && !alter.missing_ok =>
        {
            table(&alter.relation)
        }
        NodeRef::IndexStmt(index) => table(&index.relation),
        NodeRef::CreatePolicyStmt(policy) => table(&policy.table),
        _ => None,
    }
}

/// The schema, if the statement names one, the table, the column and the new type of
/// `ALTER TABLE t ALTER COLUMN c TYPE type`. None for other statements, and when the
/// translator cannot write the type.
pub fn altered_column_type(
    parse_result: &ParseResult,
) -> Option<(Option<String>, String, String, turso_ast::Type)> {
    use pg_query::protobuf::node::Node;
    use pg_query::protobuf::AlterTableType;
    let nodes = parse_result.protobuf.nodes();
    let (pg_query::NodeRef::AlterTableStmt(alter), ..) = nodes.first()? else {
        return None;
    };
    let relation = alter.relation.as_ref()?;
    let Some(Node::AlterTableCmd(cmd)) = &alter.cmds.first()?.node else {
        return None;
    };
    if AlterTableType::try_from(cmd.subtype).ok()? != AlterTableType::AtAlterColumnType {
        return None;
    }
    let Some(Node::ColumnDef(column)) = &cmd.def.as_ref()?.node else {
        return None;
    };
    let type_name = translator::PostgreSQLTranslator::new()
        .translate_type_name(column.type_name.as_ref()?)
        .ok()?;
    Some((
        (!relation.schemaname.is_empty()).then(|| relation.schemaname.clone()),
        relation.relname.clone(),
        cmd.name.clone(),
        type_name,
    ))
}

/// The schema, if the statement names one, and name of the table being
/// altered, when the statement is `ALTER TABLE t ADD COLUMN` or `ALTER TABLE
/// t ADD CONSTRAINT`. Returns None for all other statements.
pub fn alter_table_add_table(parse_result: &ParseResult) -> Option<(Option<String>, String)> {
    use pg_query::protobuf::node::Node;
    use pg_query::protobuf::AlterTableType;
    use pg_query::NodeRef;

    let nodes = parse_result.protobuf.nodes();
    let (NodeRef::AlterTableStmt(alter), ..) = nodes.first()? else {
        return None;
    };
    let relation = alter.relation.as_ref()?;
    let cmd = alter.cmds.first()?;
    let Some(Node::AlterTableCmd(cmd)) = &cmd.node else {
        return None;
    };
    if !matches!(
        AlterTableType::try_from(cmd.subtype).ok()?,
        AlterTableType::AtAddColumn | AlterTableType::AtAddConstraint
    ) {
        return None;
    }
    Some((
        (!relation.schemaname.is_empty()).then(|| relation.schemaname.clone()),
        relation.relname.clone(),
    ))
}

/// Returns the (schema, table) of a positional VALUES INSERT (no explicit column list).
/// Returns None for any other statement, for INSERT with a column list, or for DEFAULT VALUES.
pub fn positional_insert_table(parse_result: &ParseResult) -> Option<(Option<String>, String)> {
    use pg_query::NodeRef;

    let nodes = parse_result.protobuf.nodes();
    let (NodeRef::InsertStmt(insert), ..) = nodes.first()? else {
        return None;
    };
    if !insert.cols.is_empty() || insert.select_stmt.is_none() {
        return None;
    }
    let relation = insert.relation.as_ref()?;
    Some((
        (!relation.schemaname.is_empty()).then(|| relation.schemaname.clone()),
        relation.relname.clone(),
    ))
}

/// A relation that PostgreSQL can join with the target of an UPDATE or a DELETE.
#[derive(Debug, PartialEq, Eq)]
pub struct WriteFromRelation {
    pub schema: Option<String>,
    pub name: String,
    /// Whether the relation is in a subquery or a CTE. PostgreSQL then joins it with the target
    /// only when it can merge the subquery into the statement.
    pub in_subquery: bool,
}

/// The relations that PostgreSQL can join with the target of an UPDATE or a DELETE: those of the
/// FROM or USING list, and those of the IN and EXISTS subqueries of WHERE. It leaves out a
/// subquery that PostgreSQL always runs as a query of its own, such as
/// `SET a = (SELECT last_value FROM s)`.
pub fn write_from_relations(parse_result: &ParseResult) -> Vec<WriteFromRelation> {
    use pg_query::NodeRef;

    let nodes = parse_result.protobuf.nodes();
    let statement = nodes
        .iter()
        .map(|(node, ..)| node)
        .find(|node| !matches!(node, NodeRef::ExplainStmt(_)));
    let (list, condition, with) = match statement {
        Some(NodeRef::UpdateStmt(update)) => (
            &update.from_clause,
            &update.where_clause,
            &update.with_clause,
        ),
        Some(NodeRef::DeleteStmt(delete)) => (
            &delete.using_clause,
            &delete.where_clause,
            &delete.with_clause,
        ),
        _ => return Vec::new(),
    };
    let mut joined = JoinedRelations::default();
    joined.add_ctes(with.as_ref());
    joined.add_from(list);
    joined.add_condition(condition.as_deref());
    joined.relations
}

/// Collects the relations for [write_from_relations].
#[derive(Default)]
struct JoinedRelations<'a> {
    relations: Vec<WriteFromRelation>,
    /// The CTEs that the names in the current subquery can mean, the innermost last.
    ctes: Vec<VisibleCte<'a>>,
    /// The recursive CTEs whose bodies are being read. A name of one of them adds nothing more.
    open_recursive_ctes: Vec<&'a pg_query::protobuf::CommonTableExpr>,
    subquery_depth: usize,
}

#[derive(Clone, Copy)]
struct VisibleCte<'a> {
    cte: &'a pg_query::protobuf::CommonTableExpr,
    /// How many of [JoinedRelations::ctes] the body sees: those before it, and with
    /// WITH RECURSIVE all of its WITH clause.
    seen_by_body: usize,
}

impl<'a> JoinedRelations<'a> {
    fn add_ctes(&mut self, with: Option<&'a pg_query::protobuf::WithClause>) {
        let Some(with) = with else {
            return;
        };
        let end = self.ctes.len() + with.ctes.len();
        for cte in &with.ctes {
            let Some(NodeEnum::CommonTableExpr(cte)) = cte.node.as_ref() else {
                unreachable!("a WITH clause has only CTEs");
            };
            let seen_by_body = if with.recursive { end } else { self.ctes.len() };
            self.ctes.push(VisibleCte { cte, seen_by_body });
        }
    }

    fn add_from(&mut self, list: &'a [pg_query::protobuf::Node]) {
        for node in list {
            self.add_from_item(node);
        }
    }

    fn add_from_item(&mut self, node: &'a pg_query::protobuf::Node) {
        match node.node.as_ref() {
            Some(NodeEnum::RangeVar(relation)) => {
                let is_cte = |visible: &VisibleCte| {
                    relation.schemaname.is_empty() && visible.cte.ctename == relation.relname
                };
                if let Some(index) = self.ctes.iter().rposition(is_cte) {
                    let VisibleCte { cte, seen_by_body } = self.ctes[index];
                    if self
                        .open_recursive_ctes
                        .iter()
                        .any(|open| std::ptr::eq(*open, cte))
                    {
                        return;
                    }
                    let hidden = self.ctes.split_off(seen_by_body);
                    self.open_recursive_ctes.push(cte);
                    self.add_subquery(cte.ctequery.as_deref());
                    self.open_recursive_ctes.pop();
                    self.ctes.extend(hidden);
                    return;
                }
                self.relations.push(WriteFromRelation {
                    schema: (!relation.schemaname.is_empty()).then(|| relation.schemaname.clone()),
                    name: relation.relname.clone(),
                    in_subquery: self.subquery_depth > 0,
                });
            }
            Some(NodeEnum::JoinExpr(join)) => {
                for side in [&join.larg, &join.rarg].into_iter().flatten() {
                    self.add_from_item(side);
                }
                self.add_condition(join.quals.as_deref());
            }
            Some(NodeEnum::RangeSubselect(subselect)) => {
                self.add_subquery(subselect.subquery.as_deref());
            }
            _ => {}
        }
    }

    /// PostgreSQL joins an IN or EXISTS subquery only when it is a term of the ANDs of the
    /// condition, and a NOT EXISTS subquery too (prepjointree.c, pull_up_sublinks).
    fn add_condition(&mut self, condition: Option<&'a pg_query::protobuf::Node>) {
        use pg_query::protobuf::{BoolExprType, SubLinkType};

        match condition.and_then(|condition| condition.node.as_ref()) {
            Some(NodeEnum::BoolExpr(expr)) => {
                let is_not_exists = expr.boolop() == BoolExprType::NotExpr
                    && matches!(
                        expr.args.first().and_then(|arg| arg.node.as_ref()),
                        Some(NodeEnum::SubLink(link))
                            if link.sub_link_type() == SubLinkType::ExistsSublink
                    );
                if expr.boolop() == BoolExprType::AndExpr || is_not_exists {
                    for arg in &expr.args {
                        self.add_condition(Some(arg));
                    }
                }
            }
            Some(NodeEnum::SubLink(link))
                if matches!(
                    link.sub_link_type(),
                    SubLinkType::AnySublink | SubLinkType::ExistsSublink
                ) =>
            {
                self.add_subquery(link.subselect.as_deref());
            }
            _ => {}
        }
    }

    fn add_subquery(&mut self, query: Option<&'a pg_query::protobuf::Node>) {
        if let Some(NodeEnum::SelectStmt(select)) = query.and_then(|query| query.node.as_ref()) {
            self.add_select(select);
        }
    }

    fn add_select(&mut self, select: &'a pg_query::protobuf::SelectStmt) {
        let outer_ctes = self.ctes.len();
        self.subquery_depth += 1;
        self.add_ctes(select.with_clause.as_ref());
        self.add_from(&select.from_clause);
        self.add_condition(select.where_clause.as_deref());
        for arm in [&select.larg, &select.rarg].into_iter().flatten() {
            self.add_select(arm);
        }
        self.subquery_depth -= 1;
        self.ctes.truncate(outer_ctes);
    }
}

/// A table that a foreign key of a CREATE TABLE or ALTER TABLE statement
/// refers to: the byte offset of its name in the statement, the schema the
/// name has, if any, and the name itself, as PostgreSQL reads them.
#[derive(Debug, PartialEq, Eq)]
pub struct ForeignKeyTable {
    pub location: usize,
    pub schema: Option<String>,
    pub name: String,
}

/// The tables that the foreign keys of a CREATE TABLE or ALTER TABLE
/// statement refer to, in the order they are written. This function does not
/// change `parse_result`. It takes it as mutable only because it shares its
/// walk with `parse_stored_table`, which changes names.
pub fn foreign_key_tables(parse_result: &mut ParseResult) -> Vec<ForeignKeyTable> {
    let mut tables = Vec::new();
    for stmt in &mut parse_result.protobuf.stmts {
        if let Some(node) = stmt.stmt.as_mut() {
            let Ok(()) = visit_foreign_key_tables(node, &mut |table| {
                tables.push(ForeignKeyTable {
                    location: table.location as usize,
                    schema: (!table.schemaname.is_empty()).then(|| table.schemaname.clone()),
                    name: table.relname.clone(),
                });
                Ok::<(), std::convert::Infallible>(())
            });
        }
    }
    tables.sort_by_key(|table| table.location);
    tables
}

/// Calls `visit` for the table of each foreign key in `node`. This function is
/// the only list of the nodes that can hold a foreign key. `foreign_key_tables`
/// and `parse_stored_table` must find the same tables, else a long parent name
/// stays truncated and a foreign key can refer to the wrong table.
fn visit_foreign_key_tables<E>(
    node: &mut pg_query::protobuf::Node,
    visit: &mut impl FnMut(&mut pg_query::protobuf::RangeVar) -> Result<(), E>,
) -> Result<(), E> {
    let children: &mut [pg_query::protobuf::Node] = match &mut node.node {
        Some(NodeEnum::CreateStmt(create)) => &mut create.table_elts,
        Some(NodeEnum::AlterTableStmt(alter)) => &mut alter.cmds,
        Some(NodeEnum::AlterTableCmd(cmd)) => cmd
            .def
            .as_deref_mut()
            .map_or(&mut [][..], std::slice::from_mut),
        Some(NodeEnum::ColumnDef(column)) => &mut column.constraints,
        Some(NodeEnum::Constraint(constraint)) => {
            if let Some(table) = constraint.pktable.as_mut() {
                visit(table)?;
            }
            &mut []
        }
        _ => &mut [],
    };
    for child in children {
        visit_foreign_key_tables(child, visit)?;
    }
    Ok(())
}

/// The reg type that a string constant is cast to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegKind {
    Class,
    Type,
}

impl RegKind {
    /// The name of the type in lowercase.
    pub fn type_name(self) -> &'static str {
        match self {
            RegKind::Class => "regclass",
            RegKind::Type => "regtype",
        }
    }
}

/// A string constant that is cast to regclass or regtype: `'t'::regclass`.
#[derive(Debug, PartialEq, Eq)]
pub struct RegConstant {
    pub kind: RegKind,
    /// The byte offset of the string constant.
    pub location: usize,
    pub text: String,
}

/// The string constants that a statement stores with the type regclass or
/// regtype,
/// in the order they are written. PostgreSQL reads such a constant as an oid
/// when it analyzes the statement, so a view, a default, a check or an index
/// keeps the oid and not the name. Other statements are not stored, and give
/// no constants.
pub fn reg_constants_to_resolve(parse_result: &ParseResult) -> Vec<RegConstant> {
    let mut stored = StoredExpressions::default();
    for stmt in &parse_result.protobuf.stmts {
        if let Some(node) = stmt.stmt.as_ref().and_then(|stmt| stmt.node.as_ref()) {
            collect_stored_expressions(node, &mut stored);
        }
    }
    let nodes = stored
        .expressions
        .iter()
        .flat_map(|expression| expression.nodes())
        .map(|(node, ..)| node);
    let mut constants: Vec<RegConstant> = nodes
        .filter_map(reg_constant)
        .chain(stored.defaults)
        .collect();
    constants.sort_by_key(|constant| constant.location);
    constants
}

/// An uncast string constant argument of a function call: the `'s'` of `nextval('s')`.
#[derive(Debug, PartialEq, Eq)]
pub struct StringArgument {
    /// The function name parts, as written.
    pub function: Vec<String>,
    /// The number of arguments of the call.
    pub arguments: usize,
    /// The argument position of the constant, from 0.
    pub position: usize,
    /// Byte offset of the string constant.
    pub location: usize,
    pub text: String,
}

/// The string constant arguments of the function calls in the stored expressions of a
/// CREATE TABLE, ALTER TABLE, CREATE POLICY, CREATE INDEX or CREATE DOMAIN statement. None for
/// others.
pub fn string_arguments_of_table_statement(parse_result: &ParseResult) -> Vec<StringArgument> {
    let mut stored = StoredExpressions::default();
    for stmt in &parse_result.protobuf.stmts {
        if let Some(
            node @ (NodeEnum::CreateStmt(_)
            | NodeEnum::AlterTableStmt(_)
            | NodeEnum::CreatePolicyStmt(_)
            | NodeEnum::IndexStmt(_)
            | NodeEnum::CreateDomainStmt(_)),
        ) = stmt.stmt.as_ref().and_then(|stmt| stmt.node.as_ref())
        {
            collect_stored_expressions(node, &mut stored);
        }
    }
    let mut arguments = Vec::new();
    for (node, ..) in stored
        .expressions
        .iter()
        .flat_map(|expression| expression.nodes())
    {
        let pg_query::NodeRef::FuncCall(call) = node else {
            continue;
        };
        let function: Vec<String> = call
            .funcname
            .iter()
            .filter_map(translator::string_value)
            .map(str::to_string)
            .collect();
        for (position, argument) in call.args.iter().enumerate() {
            let Some(NodeEnum::AConst(constant)) = &argument.node else {
                continue;
            };
            let Some(pg_query::protobuf::a_const::Val::Sval(text)) = &constant.val else {
                continue;
            };
            arguments.push(StringArgument {
                function: function.clone(),
                arguments: call.args.len(),
                position,
                location: usize::try_from(constant.location)
                    .expect("a constant of a statement has its place"),
                text: text.sval.clone(),
            });
        }
    }
    arguments
}

/// What a statement stores: its expressions, and the string defaults of regclass columns
/// and of other columns.
#[derive(Default)]
struct StoredExpressions<'a> {
    expressions: Vec<&'a NodeEnum>,
    defaults: Vec<RegConstant>,
    other_defaults: Vec<NamedTypeConstant>,
}

/// A stored string constant of a type other than regclass or regtype: `'t'::d`, or `'t'`
/// as the default of a column of type `d`.
#[derive(Debug, PartialEq, Eq)]
pub struct NamedTypeConstant {
    /// The type name as a cast writes it: each part double-quoted, `[]` for an array.
    pub type_name: String,
    /// Byte offset of the string constant.
    location: usize,
}

/// The stored string constants of a type other than regclass or regtype, in written order.
pub fn named_type_constants(parse_result: &ParseResult) -> Vec<NamedTypeConstant> {
    let mut stored = StoredExpressions::default();
    for stmt in &parse_result.protobuf.stmts {
        if let Some(node) = stmt.stmt.as_ref().and_then(|stmt| stmt.node.as_ref()) {
            collect_stored_expressions(node, &mut stored);
        }
    }
    let casts = stored
        .expressions
        .iter()
        .flat_map(|expression| expression.nodes())
        .filter_map(|(node, ..)| {
            let pg_query::NodeRef::TypeCast(cast) = node else {
                return None;
            };
            let type_name = cast.type_name.as_ref()?;
            if reg_kind(type_name).is_some() {
                return None;
            }
            named_type_constant(type_name, cast.arg.as_ref()?.node.as_ref()?)
        });
    let mut constants: Vec<NamedTypeConstant> = casts.chain(stored.other_defaults).collect();
    constants.sort_by_key(|constant| constant.location);
    constants
}

/// `node` when it is a string constant, read as `type_name`. None for a name with `%TYPE`.
fn named_type_constant(
    type_name: &pg_query::protobuf::TypeName,
    node: &NodeEnum,
) -> Option<NamedTypeConstant> {
    use pg_query::protobuf::a_const::Val;

    if type_name.pct_type {
        return None;
    }
    let NodeEnum::AConst(constant) = node else {
        return None;
    };
    let Some(Val::Sval(_)) = constant.val.as_ref() else {
        return None;
    };
    let mut text = type_name
        .names
        .iter()
        .map(|name| match &name.node {
            Some(NodeEnum::String(name)) => Some(format!("\"{}\"", name.sval.replace('"', "\"\""))),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()?
        .join(".");
    text.push_str(&"[]".repeat(type_name.array_bounds.len()));
    Some(NamedTypeConstant {
        type_name: text,
        location: usize::try_from(constant.location).ok()?,
    })
}

/// The expressions that `node`, a statement or a part of one, stores.
fn collect_stored_expressions<'a>(node: &'a NodeEnum, stored: &mut StoredExpressions<'a>) {
    let nodes = |nodes: &'a [pg_query::protobuf::Node], stored: &mut StoredExpressions<'a>| {
        for node in nodes {
            if let Some(node) = &node.node {
                collect_stored_expressions(node, stored);
            }
        }
    };
    match node {
        NodeEnum::ViewStmt(_) | NodeEnum::IndexStmt(_) => stored.expressions.push(node),
        // The walk of pg_query does not go into the conditions of a policy.
        NodeEnum::CreatePolicyStmt(policy) => {
            stored
                .expressions
                .extend(policy_conditions(&policy.qual, &policy.with_check));
        }
        NodeEnum::AlterPolicyStmt(policy) => {
            stored
                .expressions
                .extend(policy_conditions(&policy.qual, &policy.with_check));
        }
        NodeEnum::CreateTableAsStmt(create) => {
            if create.objtype == pg_query::protobuf::ObjectType::ObjectMatview as i32 {
                stored.expressions.push(node);
            }
        }
        NodeEnum::CreateStmt(create) => nodes(&create.table_elts, stored),
        NodeEnum::AlterTableStmt(alter) => nodes(&alter.cmds, stored),
        NodeEnum::AlterTableCmd(cmd) => {
            if let Some(def) = cmd.def.as_deref().and_then(|def| def.node.as_ref()) {
                collect_stored_expressions(def, stored);
            }
        }
        NodeEnum::ColumnDef(column) => {
            collect_default_constants(column.type_name.as_ref(), &column.constraints, stored);
            nodes(&column.constraints, stored);
        }
        NodeEnum::CreateDomainStmt(domain) => {
            collect_default_constants(domain.type_name.as_ref(), &domain.constraints, stored);
            nodes(&domain.constraints, stored);
        }
        NodeEnum::Constraint(constraint) => {
            if let Some(expr) = constraint.raw_expr.as_deref().and_then(|e| e.node.as_ref()) {
                stored.expressions.push(expr);
            }
        }
        _ => {}
    }
}

/// The USING and WITH CHECK conditions of a policy, where it has them.
fn policy_conditions<'a>(
    qual: &'a Option<Box<pg_query::protobuf::Node>>,
    with_check: &'a Option<Box<pg_query::protobuf::Node>>,
) -> impl Iterator<Item = &'a NodeEnum> {
    [qual, with_check]
        .into_iter()
        .filter_map(|condition| condition.as_deref()?.node.as_ref())
}

/// The string constants that `constraints` give as defaults of a column of `type_name`.
fn collect_default_constants(
    type_name: Option<&pg_query::protobuf::TypeName>,
    constraints: &[pg_query::protobuf::Node],
    stored: &mut StoredExpressions,
) {
    let Some(type_name) = type_name else {
        return;
    };
    for constraint in constraints {
        let Some(NodeEnum::Constraint(constraint)) = &constraint.node else {
            continue;
        };
        if constraint.contype == pg_query::protobuf::ConstrType::ConstrDefault as i32 {
            let Some(default) = constraint.raw_expr.as_deref().and_then(|e| e.node.as_ref()) else {
                continue;
            };
            match reg_kind(type_name) {
                Some(kind) => stored.defaults.extend(string_constant(default, kind)),
                None => stored
                    .other_defaults
                    .extend(named_type_constant(type_name, default)),
            }
        }
    }
}

fn reg_kind(type_name: &pg_query::protobuf::TypeName) -> Option<RegKind> {
    let names: Vec<&str> = type_name
        .names
        .iter()
        .filter_map(|name| match &name.node {
            Some(NodeEnum::String(name)) => Some(name.sval.as_str()),
            _ => None,
        })
        .collect();
    match names.as_slice() {
        ["regclass"] | ["pg_catalog", "regclass"] => Some(RegKind::Class),
        ["regtype"] | ["pg_catalog", "regtype"] => Some(RegKind::Type),
        _ => None,
    }
}

fn string_constant(node: &NodeEnum, kind: RegKind) -> Option<RegConstant> {
    use pg_query::protobuf::a_const::Val;

    let NodeEnum::AConst(constant) = node else {
        return None;
    };
    let Some(Val::Sval(text)) = constant.val.as_ref() else {
        return None;
    };
    Some(RegConstant {
        kind,
        location: usize::try_from(constant.location).ok()?,
        text: text.sval.clone(),
    })
}

/// The constant of `node` when it is a string constant cast to regclass or
/// regtype.
fn reg_constant(node: pg_query::NodeRef) -> Option<RegConstant> {
    let pg_query::NodeRef::TypeCast(cast) = node else {
        return None;
    };
    let kind = reg_kind(cast.type_name.as_ref()?)?;
    string_constant(cast.arg.as_ref()?.node.as_ref()?, kind)
}

/// `sql` with the string constant that starts at byte offset `location`
/// replaced by the constant `text`.
pub fn replace_string_constant(
    sql: &str,
    location: usize,
    text: &str,
) -> Result<String, ParseError> {
    use pg_query::protobuf::Token;

    let scan = pg_query::scan(sql).map_err(|e| ParseError::PgQuery(e.into()))?;
    let mut tokens = scan
        .tokens
        .iter()
        .skip_while(|token| (token.start as usize) < location)
        .peekable();
    let first = tokens
        .next()
        .filter(|token| {
            token.start as usize == location
                && (token.token == Token::Sconst as i32 || token.token == Token::Usconst as i32)
        })
        .ok_or_else(|| ParseError::internal_error("no string constant at the location"))?;
    let mut end = first.end as usize;
    // U&'...' UESCAPE '!' is one constant: the escape character is part of it.
    if first.token == Token::Usconst as i32
        && tokens
            .next_if(|token| token.token == Token::Uescape as i32)
            .is_some()
    {
        let escape = tokens
            .next_if(|token| token.token == Token::Sconst as i32)
            .ok_or_else(|| ParseError::internal_error("UESCAPE has no character"))?;
        end = escape.end as usize;
    }
    Ok(format!(
        "{}'{}'{}",
        &sql[..location],
        text.replace('\'', "''"),
        &sql[end..]
    ))
}

/// `sql` with the name that starts at byte offset `location`, which may
/// have a schema in front of it, replaced by `name` alone.
pub fn name_at(sql: &str, location: usize, name: &str) -> Result<String, ParseError> {
    let end = qualified_name_end(sql, location)?;
    Ok(format!(
        "{}{}{}",
        &sql[..location],
        quote_identifier(name),
        &sql[end..]
    ))
}

/// The byte offset just past the identity constraint that starts at byte
/// offset `location` of `sql`, with the options in parentheses after it.
fn identity_constraint_end(sql: &str, location: usize) -> Result<usize, ParseError> {
    use pg_query::protobuf::Token;

    let scan = pg_query::scan(sql).map_err(|e| ParseError::PgQuery(e.into()))?;
    let mut tokens = scan
        .tokens
        .iter()
        .skip_while(|token| (token.start as usize) < location)
        .skip_while(|token| token.token != Token::IdentityP as i32);
    let identity = tokens
        .next()
        .ok_or_else(|| ParseError::internal_error("no IDENTITY at the location"))?;
    let mut end = identity.end as usize;
    let mut rest = tokens.peekable();
    if rest
        .peek()
        .is_some_and(|token| token.token == Token::Ascii40 as i32)
    {
        let mut depth = 0;
        for token in rest {
            if token.token == Token::Ascii40 as i32 {
                depth += 1;
            } else if token.token == Token::Ascii41 as i32 {
                depth -= 1;
            }
            end = token.end as usize;
            if depth == 0 {
                break;
            }
        }
    }
    Ok(end)
}

/// The byte offset just past the name that starts at byte offset
/// `location` of `sql`, with the schema that may be in front of it.
pub fn qualified_name_end(sql: &str, location: usize) -> Result<usize, ParseError> {
    use pg_query::protobuf::Token;

    let scan = pg_query::scan(sql).map_err(|e| ParseError::PgQuery(e.into()))?;
    let mut tokens = scan
        .tokens
        .iter()
        .skip_while(|token| (token.start as usize) < location);
    let first = tokens
        .next()
        .ok_or_else(|| ParseError::internal_error("no name at the location"))?;
    let mut end = first.end as usize;
    let mut rest = tokens.peekable();
    if rest
        .peek()
        .is_some_and(|token| token.token == Token::Ascii46 as i32)
    {
        rest.next();
        if let Some(ident) = rest.next() {
            end = ident.end as usize;
        }
    }
    Ok(end)
}

/// pg_query's scanner is the same lexer the PostgreSQL server uses, so its
/// keyword classification matches server-side quote_identifier().
fn keyword_requires_quoting(ident: &str) -> bool {
    use pg_query::protobuf::KeywordKind;
    let scan =
        pg_query::scan(ident).expect("scanning a bare lower-case ASCII identifier cannot fail");
    match scan.tokens.as_slice() {
        [token] => !matches!(
            token.keyword_kind(),
            KeywordKind::NoKeyword | KeywordKind::UnreservedKeyword
        ),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `collect_unqualified_type_names` finds a `TypeName` by its field names. A field
    /// that a new pg_query adds or renames fails here.
    #[test]
    fn type_name_fields_are_the_fields_of_type_name() {
        use pg_query::protobuf::{node, Node, String as StringNode, TypeName};

        let type_name = serde_json::to_value(TypeName::default()).unwrap();
        let mut fields: Vec<&str> = type_name
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        fields.sort_unstable();
        assert_eq!(fields, TYPE_NAME_FIELDS);
        let name = serde_json::to_value(Node {
            node: Some(node::Node::String(StringNode {
                sval: "int4".to_string(),
            })),
        })
        .unwrap();
        assert_eq!(name["node"]["String"]["sval"], "int4");
    }

    #[test]
    fn returns_rows_is_true_only_for_statements_that_send_rows() {
        let returns = |sql: &str| returns_rows(&parse(sql).unwrap());
        for sql in [
            "/* a comment */ SELECT 1",
            "VALUES (1)",
            "SHOW search_path",
            "EXPLAIN SELECT 1",
            "INSERT INTO t VALUES (1) RETURNING x",
            "DELETE FROM t RETURNING *",
            "SELECT 'LOCK TABLE t'",
        ] {
            assert!(returns(sql), "{sql}");
        }
        for sql in [
            "-- a comment\nSET search_path TO s",
            "SELECT 1 INTO t",
            "INSERT INTO t VALUES (1)",
            "LOCK TABLE t IN ACCESS SHARE MODE",
        ] {
            assert!(!returns(sql), "{sql}");
        }
    }

    #[test]
    fn name_create_table_writes_the_mangled_name_over_the_written_one() {
        assert_eq!(
            name_create_table("CREATE TABLE t (x int)", "app.t").unwrap(),
            "CREATE TABLE \"app.t\" (x int)"
        );
        assert_eq!(
            name_create_table("CREATE TABLE \"app\".t(x int)", "app.t").unwrap(),
            "CREATE TABLE \"app.t\"(x int)"
        );
        assert_eq!(
            name_create_table("create table if not exists app . \"T\" (x int)", "app.T").unwrap(),
            "create table if not exists \"app.T\" (x int)"
        );
        assert_eq!(
            name_create_table("CREATE TABLE t (x int)", "t").unwrap(),
            "CREATE TABLE t (x int)"
        );
        for not_a_table in [
            "SELECT 1",
            "CREATE TABLE t (x int",
            "CREATE VIEW v AS SELECT 1",
        ] {
            assert!(
                name_create_table(not_a_table, "t").is_err(),
                "{not_a_table}"
            );
        }
    }

    #[test]
    fn name_create_table_drops_the_database_of_a_name_that_is_already_the_mangled_name() {
        assert_eq!(
            name_create_table(
                "CREATE TABLE main.\"__turso_ns1_t\" (x int)",
                "__turso_ns1_t"
            )
            .unwrap(),
            "CREATE TABLE __turso_ns1_t (x int)"
        );
        assert_eq!(
            name_create_table("CREATE TABLE public.t2(a INT)", "t2").unwrap(),
            "CREATE TABLE t2(a INT)"
        );
    }

    #[test]
    fn statement_target_is_what_the_statement_creates_or_alters() {
        let target = |sql: &str| statement_target(&parse(sql).unwrap());
        let table = |schema: Option<&str>, name: &str| {
            Some(StatementTarget::Table(
                schema.map(str::to_string),
                name.to_string(),
            ))
        };
        let app = || Some("app".to_string());
        assert_eq!(
            target("CREATE TABLE t (x int)"),
            Some(StatementTarget::CreatedIn(None))
        );
        assert_eq!(
            target("CREATE TABLE app.t (x int)"),
            Some(StatementTarget::CreatedIn(app()))
        );
        // The translation refuses CREATE DOMAIN.
        assert_eq!(target("CREATE DOMAIN app.d AS int"), None);
        assert_eq!(
            target("CREATE FUNCTION app.f() RETURNS int LANGUAGE sql AS 'SELECT 1'"),
            Some(StatementTarget::FunctionCreatedIn(app()))
        );
        assert_eq!(
            target("CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 1'"),
            Some(StatementTarget::FunctionCreatedIn(None))
        );
        assert_eq!(
            target("ALTER TABLE app.t ADD COLUMN y int"),
            table(Some("app"), "t")
        );
        assert_eq!(target("CREATE INDEX i ON t (x)"), table(None, "t"));
        assert_eq!(
            target("CREATE POLICY p ON app.t USING (true)"),
            table(Some("app"), "t")
        );
        // Core checks CREATE TABLE IF NOT EXISTS, and the translation refuses
        // the other two.
        assert_eq!(target("CREATE TABLE IF NOT EXISTS t (x int)"), None);
        assert_eq!(target("CREATE TEMPORARY TABLE t (x int)"), None);
        assert_eq!(target("ALTER TABLE IF EXISTS t ADD COLUMN y int"), None);
        // PostgreSQL resolves the names of these before it checks the role.
        assert_eq!(target("CREATE TABLE t AS SELECT 1 AS x"), None);
        assert_eq!(target("CREATE SEQUENCE s"), None);
        assert_eq!(target("ALTER SEQUENCE s OWNED BY t.x"), None);
        assert_eq!(target("SELECT 1"), None);
    }

    #[test]
    fn reg_constants_to_resolve_are_found_in_the_statements_that_store_them() {
        let constants = |sql: &str| {
            reg_constants_to_resolve(&parse(sql).unwrap())
                .into_iter()
                .map(|constant| (constant.location, constant.text))
                .collect::<Vec<_>>()
        };
        let view = "CREATE VIEW w AS SELECT 't'::regclass, CAST('app.u' AS regclass), 'x'::text";
        assert_eq!(
            constants(view),
            [
                (view.find("'t'").unwrap(), "t".to_string()),
                (view.find("'app.u'").unwrap(), "app.u".to_string()),
            ]
        );
        let check = "CREATE TABLE r (c regclass, CHECK (c <> 't'::regclass))";
        assert_eq!(
            constants(check),
            [(check.find("'t'").unwrap(), "t".to_string())]
        );
        let policy = "CREATE POLICY p ON r USING ('t'::regclass IS NOT NULL) WITH CHECK ('u'::regtype IS NOT NULL)";
        assert_eq!(
            constants(policy),
            [
                (policy.find("'t'").unwrap(), "t".to_string()),
                (policy.find("'u'").unwrap(), "u".to_string()),
            ]
        );
        let alter = "ALTER POLICY p ON r USING ('t'::regclass IS NOT NULL)";
        assert_eq!(
            constants(alter),
            [(alter.find("'t'").unwrap(), "t".to_string())]
        );
        let domain = "CREATE DOMAIN d AS regclass DEFAULT 't' CHECK (VALUE <> 'u'::regclass)";
        assert_eq!(
            constants(domain),
            [
                (domain.find("'t'").unwrap(), "t".to_string()),
                (domain.find("'u'").unwrap(), "u".to_string()),
            ]
        );
        let default = "CREATE TABLE r (c regclass DEFAULT 't', d text DEFAULT 'u')";
        assert_eq!(
            constants(default),
            [(default.find("'t'").unwrap(), "t".to_string())]
        );
        let types = "CREATE VIEW w AS SELECT 'int4'::regtype, 't'::regclass";
        assert_eq!(
            reg_constants_to_resolve(&parse(types).unwrap())
                .into_iter()
                .map(|constant| constant.kind)
                .collect::<Vec<_>>(),
            [RegKind::Type, RegKind::Class]
        );
        let sequence = "CREATE TABLE r (c bigint DEFAULT nextval('s'::regclass), d regclass DEFAULT 't', e bigint DEFAULT setval('s'::regclass, 1) + abs('u'::regclass::oid))";
        // A sequence name is a regclass constant like any other.
        assert_eq!(
            constants(sequence),
            [
                (sequence.find("'s'").unwrap(), "s".to_string()),
                (sequence.find("'t'").unwrap(), "t".to_string()),
                (sequence.rfind("'s'").unwrap(), "s".to_string()),
                (sequence.find("'u'").unwrap(), "u".to_string()),
            ]
        );
        assert!(constants("SELECT 't'::regclass").is_empty());
        assert!(constants("CREATE TABLE s AS SELECT 't'::regclass").is_empty());
    }

    #[test]
    fn string_arguments_of_calls_are_found_in_the_expressions_of_a_table_statement() {
        let arguments = |sql: &str| {
            string_arguments_of_table_statement(&parse(sql).unwrap())
                .into_iter()
                .map(|argument| {
                    (
                        argument.function.join("."),
                        argument.arguments,
                        argument.position,
                        argument.location,
                        argument.text,
                    )
                })
                .collect::<Vec<_>>()
        };
        let create = "CREATE TABLE r (a bigint DEFAULT nextval('s'), b bigint CHECK (b < pg_catalog.setval('\"S 2\"', 5) + f(1, 'x')), c text DEFAULT 'y', d bigint DEFAULT nextval('s'::regclass), e bigint DEFAULT nextval('s'::text))";
        assert_eq!(
            arguments(create),
            [
                (
                    "nextval".to_string(),
                    1,
                    0,
                    create.find("'s'").unwrap(),
                    "s".to_string()
                ),
                (
                    "pg_catalog.setval".to_string(),
                    2,
                    0,
                    create.find("'\"S 2\"'").unwrap(),
                    "\"S 2\"".to_string()
                ),
                (
                    "f".to_string(),
                    2,
                    1,
                    create.find("'x'").unwrap(),
                    "x".to_string()
                ),
            ]
        );
        let alter = "ALTER TABLE r ADD COLUMN g bigint DEFAULT currval('s'), ADD CONSTRAINT k CHECK (a < nextval('q'))";
        assert_eq!(
            arguments(alter),
            [
                (
                    "currval".to_string(),
                    1,
                    0,
                    alter.find("'s'").unwrap(),
                    "s".to_string()
                ),
                (
                    "nextval".to_string(),
                    1,
                    0,
                    alter.find("'q'").unwrap(),
                    "q".to_string()
                ),
            ]
        );
        let index = "CREATE INDEX i ON r (f(a, 'x')) WHERE g('y') > 0";
        assert_eq!(
            arguments(index),
            [
                (
                    "f".to_string(),
                    2,
                    1,
                    index.find("'x'").unwrap(),
                    "x".to_string()
                ),
                (
                    "g".to_string(),
                    1,
                    0,
                    index.find("'y'").unwrap(),
                    "y".to_string()
                ),
            ]
        );
        // Only these statements store the text of their expressions.
        assert!(arguments("CREATE VIEW w AS SELECT nextval('s')").is_empty());
        assert!(arguments("SELECT nextval('s')").is_empty());
    }

    #[test]
    fn a_unicode_escape_string_constant_is_replaced_with_its_escape() {
        for sql in [
            "SELECT U&'pg_class'::regclass, 1",
            "SELECT U&'pg_class' UESCAPE '!'::regclass, 1",
        ] {
            let constants =
                reg_constants_to_resolve(&parse(&format!("CREATE VIEW v AS {sql}")).unwrap());
            let sql = format!("CREATE VIEW v AS {sql}");
            let replaced = replace_string_constant(&sql, constants[0].location, "16384").unwrap();
            assert_eq!(
                replaced,
                sql.replace(
                    &sql[constants[0].location..sql.find("::").unwrap()],
                    "'16384'"
                )
            );
            parse(&replaced).unwrap();
        }
    }

    #[test]
    fn a_string_constant_is_replaced_in_place() {
        let sql = "SELECT 'a''b'::regclass, 1";
        let location = sql.find("'a").unwrap();
        assert_eq!(
            replace_string_constant(sql, location, "16384").unwrap(),
            "SELECT '16384'::regclass, 1"
        );
    }

    #[test]
    fn foreign_key_tables_are_found_with_their_schema_and_location() {
        let sql = "CREATE TABLE t (a int REFERENCES app.p (id), b int, FOREIGN KEY (b) REFERENCES \"Q\"(id), c int REFERENCES other . r)";
        let mut parse_result = parse(sql).unwrap();
        let tables = foreign_key_tables(&mut parse_result);
        assert_eq!(
            tables,
            [
                ForeignKeyTable {
                    location: sql.find("app.p").unwrap(),
                    schema: Some("app".to_string()),
                    name: "p".to_string(),
                },
                ForeignKeyTable {
                    location: sql.find("\"Q\"").unwrap(),
                    schema: None,
                    name: "Q".to_string(),
                },
                ForeignKeyTable {
                    location: sql.find("other . r").unwrap(),
                    schema: Some("other".to_string()),
                    name: "r".to_string(),
                },
            ]
        );
        let mut sql = sql.to_string();
        for table in tables.iter().rev() {
            sql = name_at(&sql, table.location, &format!("__turso_ns1_{}", table.name)).unwrap();
        }
        assert_eq!(
            sql,
            "CREATE TABLE t (a int REFERENCES __turso_ns1_p (id), b int, FOREIGN KEY (b) REFERENCES \"__turso_ns1_Q\"(id), c int REFERENCES __turso_ns1_r)"
        );
        assert!(
            foreign_key_tables(
                &mut parse("ALTER TABLE t ADD CONSTRAINT fk FOREIGN KEY (a) REFERENCES app.p (id)")
                    .unwrap()
            )
            .len()
                == 1
        );
        assert!(foreign_key_tables(&mut parse("CREATE TABLE t (a int)").unwrap()).is_empty());
    }

    #[test]
    fn parse_stored_table_keeps_long_foreign_key_tables_of_alter_table() {
        // The engine name of a table has its namespace in front of the name. So
        // the engine name can have more than the 63 bytes that PostgreSQL
        // allows in a name.
        let name = format!("__turso_ns1_{}", "p".repeat(60));
        for sql in [
            format!("ALTER TABLE t ADD FOREIGN KEY (a) REFERENCES {name} (id)"),
            format!("ALTER TABLE t ADD CONSTRAINT fk FOREIGN KEY (a) REFERENCES \"{name}\""),
            format!("ALTER TABLE t ADD COLUMN a int REFERENCES {name}"),
        ] {
            let tables = foreign_key_tables(&mut parse_stored_table(&sql).unwrap());
            let names: Vec<&str> = tables.iter().map(|table| table.name.as_str()).collect();
            assert_eq!(names, [name.as_str()], "{sql}");
        }
    }

    #[test]
    fn test_parse_simple_select() {
        let sql = "SELECT * FROM users WHERE id = 1";
        let result = parse(sql);
        assert!(result.is_ok());

        let tables = get_tables(sql).unwrap();
        assert_eq!(tables, vec!["users"]);
    }

    #[test]
    fn test_parse_complex_query() {
        let sql = "WITH regional_sales AS (
            SELECT region, SUM(amount) AS total_sales
            FROM orders
            GROUP BY region
        )
        SELECT * FROM regional_sales ORDER BY total_sales DESC";

        assert!(parse(sql).is_ok());
    }

    #[test]
    fn test_normalize() {
        let sql = "SELECT * FROM users WHERE age > 25 AND name = 'John'";
        let normalized = normalize(sql).unwrap();
        assert!(normalized.contains("$1"));
        assert!(normalized.contains("$2"));
    }

    #[test]
    fn test_parse_postgresql_specific() {
        // Test PostgreSQL-specific syntax that we struggled with before
        let queries = vec![
            "SELECT * FROM users ORDER BY name USING >",
            "SELECT * FROM person* p",
            "VALUES (1,2), (3,4)",
            "SELECT foo FROM (SELECT 1) AS foo",
            "INSERT INTO users (name, data) VALUES ('John', '{\"key\": \"value\"}'::jsonb)",
            "SELECT * FROM users WHERE data @> '{\"active\": true}'",
            "UPDATE users SET (name, age) = ('John', 30) WHERE id = 1",
            "CREATE TABLE posts PARTITION OF main_posts FOR VALUES IN (1, 2, 3)",
            "SELECT COUNT(*) FILTER (WHERE active) FROM users",
            "SELECT DISTINCT ON (region) * FROM sales ORDER BY region, amount DESC",
        ];

        for sql in queries {
            let result = parse(sql);
            assert!(result.is_ok(), "Failed to parse: {sql}");
        }
    }
}
