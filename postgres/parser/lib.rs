#![forbid(unsafe_code)]

pub mod cmdtag;
pub mod copy;
mod create_function;
pub mod datetime_unit;
pub mod functions;
mod identifier_list;
mod names;
mod policy_condition;
pub mod prepared;
pub mod role_keyword;
pub use names::schema_qualifier;
use pg_query::NodeEnum;
pub use pg_query::ParseResult;
use thiserror::Error;

pub mod sqlstate;
pub mod translator;
mod type_name;

pub use pg_query_error::PgQueryError;

mod pg_query_error {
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
    /// A schema-qualified name of an object that the translator accepts only
    /// without a schema. If the schema does not exist, PostgreSQL reports the
    /// missing schema. Only a caller with a connection can find that out.
    #[error("a schema-qualified {kind} name is not supported")]
    SchemaQualifiedName {
        kind: String,
        schema: String,
        name: String,
    },
    /// A type of a function's parameter or result that is not built in. It
    /// is a relation or a custom type, which tursopg does not support in a
    /// function, or it does not exist. Only a caller with a connection can
    /// find that out.
    #[error("{} is not supported", .used_as.unsupported_feature(.full_name))]
    UnresolvedFunctionType {
        schema: Option<String>,
        name: String,
        /// The type as PostgreSQL writes it in errors, such as `public.t[]`.
        full_name: String,
        /// Whether the name was written with `[]`, so that the question is
        /// whether the array type exists.
        is_array: bool,
        used_as: FunctionTypeUse,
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
            sqlstate::SQLSTATE_FEATURE_NOT_SUPPORTED,
            format!("{what} is not supported"),
        )
    }

    /// PostgreSQL's `syntax_error`, for SQL that pg_query accepts but
    /// PostgreSQL refuses in a later step.
    pub(crate) fn syntax_error(message: impl Into<String>) -> Self {
        Self::sqlstate(sqlstate::SQLSTATE_SYNTAX_ERROR, message)
    }

    /// PostgreSQL's `internal_error`, which PostgreSQL reports for an error
    /// raised without a SQLSTATE.
    pub(crate) fn internal_error(message: impl Into<String>) -> Self {
        Self::sqlstate(sqlstate::SQLSTATE_INTERNAL_ERROR, message)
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

/// Where a type appears in the signature of a function.
#[derive(Debug, Clone, Copy)]
pub enum FunctionTypeUse {
    Parameter,
    Result,
    SetofResult,
}

impl FunctionTypeUse {
    /// PostgreSQL's error when the type does not exist. PostgreSQL quotes
    /// the name only in the error for a result.
    pub fn missing_message(self, full_name: &str) -> String {
        match self {
            Self::Parameter => format!("type {full_name} does not exist"),
            Self::Result | Self::SetofResult => format!("type \"{full_name}\" does not exist"),
        }
    }

    fn unsupported_feature(self, full_name: &str) -> String {
        match self {
            Self::Parameter => format!("a function parameter of type {full_name}"),
            Self::Result => format!("a function result of type {full_name}"),
            Self::SetofResult => format!("a function result of type SETOF {full_name}"),
        }
    }
}

pub use identifier_list::split_identifier_string;
pub use type_name::{parse_type_name, WrittenTypeName};

/// Parse a PostgreSQL SQL statement using pg_query
pub fn parse(sql: &str) -> Result<ParseResult, ParseError> {
    pg_query::parse(sql, pg_query::ParserOptions::DEFAULT).map_err(parse_error)
}

/// Parses the stored text of a table, a view or an index, or an ALTER TABLE
/// statement, but does not truncate the engine names of its relations. The
/// statement is stored text, or a statement with foreign keys that name their
/// tables by engine name.
pub fn parse_stored_definition(sql: &str) -> Result<ParseResult, ParseError> {
    let mut parsed = parse(sql)?;
    for raw in &mut parsed.protobuf.stmts {
        let Some(node) = raw.stmt.as_mut() else {
            continue;
        };
        match &mut node.node {
            Some(NodeEnum::CreateStmt(create)) => {
                if let Some(relation) = create.relation.as_mut() {
                    restore_engine_name(sql, relation)?;
                }
            }
            Some(NodeEnum::ViewStmt(view)) => {
                if let Some(relation) = view.view.as_mut() {
                    restore_engine_name(sql, relation)?;
                }
            }
            Some(NodeEnum::CreateTableAsStmt(create)) => {
                if let Some(relation) = create.into.as_mut().and_then(|into| into.rel.as_mut()) {
                    restore_engine_name(sql, relation)?;
                }
            }
            Some(NodeEnum::IndexStmt(index)) => {
                if names::is_mangled_name(&index.idxname) {
                    let range = index_name_range(sql, index)?;
                    index.idxname = turso_ast::Name::from_string(&sql[range])
                        .as_str()
                        .to_string();
                }
                if let Some(relation) = index.relation.as_mut() {
                    restore_engine_name(sql, relation)?;
                }
            }
            _ => {}
        }
        // A session writes an engine name at each table that
        // `foreign_key_tables` finds. The same walk finds the names here.
        visit_foreign_key_tables(node, &mut |table| restore_engine_name(sql, table))?;
    }
    Ok(parsed)
}

/// The byte range of the name of the index that the CREATE INDEX statement
/// `index`, parsed from `sql`, creates. The name is the token before the ON
/// that comes before the table.
fn index_name_range(
    sql: &str,
    index: &pg_query::protobuf::IndexStmt,
) -> Result<std::ops::Range<usize>, ParseError> {
    use pg_query::protobuf::Token;

    let relation = index
        .relation
        .as_ref()
        .ok_or_else(|| ParseError::internal_error("CREATE INDEX has no table"))?;
    let scan = pg_query::scan(sql).map_err(|e| ParseError::PgQuery(e.into()))?;
    let tokens: Vec<_> = scan
        .tokens
        .iter()
        .take_while(|token| token.start < relation.location)
        .collect();
    let on = tokens
        .iter()
        .rposition(|token| token.token == Token::On as i32)
        .ok_or_else(|| ParseError::internal_error("CREATE INDEX has no ON before its table"))?;
    let name = on
        .checked_sub(1)
        .map(|position| tokens[position])
        .filter(|token| token.token == Token::Ident as i32)
        .ok_or_else(|| ParseError::internal_error("CREATE INDEX has no name before ON"))?;
    Ok(name.start as usize..name.end as usize)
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
/// of PostgreSQL's error, not its SQLSTATE, so the errors that PostgreSQL
/// does not report as syntax errors are recognized by their message.
fn parse_error(error: pg_query::Error) -> ParseError {
    match &error {
        pg_query::Error::Parse(message) if is_reserved_role_name_error(message) => {
            ParseError::sqlstate(sqlstate::SQLSTATE_RESERVED_NAME, message.clone())
        }
        _ => ParseError::PgQuery(error.into()),
    }
}

/// Whether the message is PostgreSQL's error for a role name that the
/// grammar refuses, such as `role name "none" is reserved` or
/// `CURRENT_USER cannot be used as a role name here`.
fn is_reserved_role_name_error(message: &str) -> bool {
    (message.starts_with("role name \"") && message.ends_with("\" is reserved"))
        || message.ends_with(" cannot be used as a role name here")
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
pub fn sequence_name_text(parts: &[&str]) -> String {
    parts
        .iter()
        .map(|part| quote_identifier(part))
        .collect::<Vec<_>>()
        .join(".")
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

/// Returns `sql` with `CONSTRAINT name` before the constraint that the ALTER
/// TABLE ADD CONSTRAINT statement `sql` adds without a name. The constraint
/// starts at the byte offset `location`.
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
/// schema. `sql` is returned as it is when the table is already called
/// `name` or when `sql` is not a CREATE TABLE statement.
pub fn name_create_table(sql: &str, name: &str) -> Result<String, ParseError> {
    use pg_query::NodeRef;

    let parse_result = parse(sql)?;
    let nodes = parse_result.protobuf.nodes();
    let Some((NodeRef::CreateStmt(create), ..)) = nodes.first() else {
        return Ok(sql.to_string());
    };
    let Some(relation) = create.relation.as_ref() else {
        return Ok(sql.to_string());
    };
    name_at(sql, relation.location as usize, name)
}

/// `sql`, a CREATE VIEW or CREATE MATERIALIZED VIEW statement, with its view
/// named `name` and no schema.
pub fn name_create_view(sql: &str, name: &str) -> Result<String, ParseError> {
    use pg_query::NodeRef;

    let parse_result = parse(sql)?;
    let nodes = parse_result.protobuf.nodes();
    let relation = match nodes.first() {
        Some((NodeRef::ViewStmt(view), ..)) => view.view.as_ref(),
        Some((NodeRef::CreateTableAsStmt(create), ..)) => {
            create.into.as_ref().and_then(|into| into.rel.as_ref())
        }
        _ => None,
    }
    .ok_or_else(|| ParseError::internal_error("not a CREATE VIEW statement"))?;
    name_at(sql, relation.location as usize, name)
}

/// `sql`, a CREATE VIEW or CREATE MATERIALIZED VIEW statement, with a
/// schema in front of each table of the query that has none.
/// `schema_of(table)` gives the schema; a table that it gives none for, and a
/// name of a CTE of the statement, are left as written.
pub fn qualify_view_tables(
    sql: &str,
    schema_of: impl Fn(&str) -> Option<String>,
) -> Result<String, ParseError> {
    use pg_query::NodeRef;

    let parse_result = parse(sql)?;
    let nodes = parse_result.protobuf.nodes();
    let view_location = match nodes.first() {
        Some((NodeRef::ViewStmt(view), ..)) => view.view.as_ref(),
        Some((NodeRef::CreateTableAsStmt(create), ..)) => {
            create.into.as_ref().and_then(|into| into.rel.as_ref())
        }
        _ => None,
    }
    .ok_or_else(|| ParseError::internal_error("not a CREATE VIEW statement"))?
    .location;
    let ctes: Vec<&str> = nodes
        .iter()
        .filter_map(|(node, ..)| match node {
            NodeRef::CommonTableExpr(cte) => Some(cte.ctename.as_str()),
            _ => None,
        })
        .collect();
    let mut qualified: Vec<(usize, String)> = nodes
        .iter()
        .filter_map(|(node, ..)| match node {
            NodeRef::RangeVar(table)
                if table.location != view_location
                    && table.schemaname.is_empty()
                    && table.catalogname.is_empty()
                    && !ctes.contains(&table.relname.as_str()) =>
            {
                Some((table.location as usize, schema_of(&table.relname)?))
            }
            _ => None,
        })
        .collect();
    // The names are qualified from the end, so that the offsets of the
    // names before them stay valid.
    qualified.sort_by_key(|(location, _)| std::cmp::Reverse(*location));
    Ok(qualified
        .into_iter()
        .fold(sql.to_string(), |sql, (location, schema)| {
            qualify_name_at(&sql, location, &schema)
        }))
}

/// `sql`, a CREATE INDEX statement, with its index named `index` and its
/// table named `table`, both with no schema.
pub fn name_create_index_and_table(
    sql: &str,
    index: &str,
    table: &str,
) -> Result<String, ParseError> {
    use pg_query::NodeRef;

    let parse_result = parse(sql)?;
    let nodes = parse_result.protobuf.nodes();
    let Some((NodeRef::IndexStmt(statement), ..)) = nodes.first() else {
        return Err(ParseError::internal_error("not a CREATE INDEX statement"));
    };
    let relation = statement
        .relation
        .as_ref()
        .ok_or_else(|| ParseError::internal_error("CREATE INDEX has no table"))?;
    let name = index_name_range(sql, statement)?;
    // The table comes after the index name, so its offset changes first.
    let sql = name_at(sql, relation.location as usize, table)?;
    Ok(format!(
        "{}{}{}",
        &sql[..name.start],
        quote_identifier(index),
        &sql[name.end..]
    ))
}

/// `stored`, the stored CREATE TABLE text of a table, changed as `alter`,
/// an ALTER TABLE statement on the table, changes the table. `alter` adds a
/// column or a constraint, or drops a column. A dropped column takes with it
/// the FOREIGN KEY constraints of the table on the column, as in PostgreSQL.
///
/// The result is `stored` with the text of the new column or constraint
/// added to its list of columns and constraints, or with the dropped
/// elements removed. The result is made from the text because pg_query cuts
/// the names in a parse tree to 63 bytes, and an engine name can be longer.
pub fn alter_stored_table(stored: &str, alter: &str) -> Result<String, ParseError> {
    use pg_query::protobuf::{node::Node, AlterTableType, ConstrType};

    let table = parse_stored_definition(stored)?;
    let Some(Node::CreateStmt(create)) = table
        .protobuf
        .stmts
        .first()
        .and_then(|raw| raw.stmt.as_ref())
        .and_then(|stmt| stmt.node.as_ref())
    else {
        return Err(ParseError::internal_error("not a CREATE TABLE statement"));
    };
    let relation = create
        .relation
        .as_ref()
        .ok_or_else(|| ParseError::internal_error("CREATE TABLE has no table"))?;
    let (list, elements) = table_element_ranges(stored, relation.location as usize)?;
    if elements.len() != create.table_elts.len() {
        return Err(ParseError::internal_error(
            "the elements of CREATE TABLE do not match its parse tree",
        ));
    }
    let mut texts: Vec<&str> = elements
        .iter()
        .map(|range| &stored[range.clone()])
        .collect();

    let alter_parse = parse_stored_definition(alter)?;
    let raw = alter_parse
        .protobuf
        .stmts
        .first()
        .ok_or_else(|| ParseError::internal_error("not an ALTER TABLE statement"))?;
    let Some(Node::AlterTableStmt(statement)) =
        raw.stmt.as_ref().and_then(|stmt| stmt.node.as_ref())
    else {
        return Err(ParseError::internal_error("not an ALTER TABLE statement"));
    };
    // A statement length of 0 means that the statement runs to the end.
    let statement_end = match raw.stmt_len {
        0 => alter.len(),
        len => (raw.stmt_location + len) as usize,
    };
    let [command] = statement.cmds.as_slice() else {
        return Err(ParseError::internal_error(
            "ALTER TABLE does not have one subcommand",
        ));
    };
    let Some(Node::AlterTableCmd(command)) = &command.node else {
        return Err(ParseError::internal_error("not an ALTER TABLE subcommand"));
    };
    match AlterTableType::try_from(command.subtype) {
        Ok(AlterTableType::AtAddColumn | AlterTableType::AtAddConstraint) => {
            let start = match command.def.as_deref().and_then(|def| def.node.as_ref()) {
                Some(Node::ColumnDef(column)) => column.location,
                Some(Node::Constraint(constraint)) => constraint.location,
                _ => {
                    return Err(ParseError::internal_error(
                        "ALTER TABLE ADD has no column or constraint",
                    ))
                }
            };
            // The subcommand is the last one of the statement, so the new
            // element ends where the statement ends.
            let end = last_token_end(&alter[..statement_end])?;
            let start = usize::try_from(start)
                .ok()
                .filter(|start| *start < end)
                .ok_or_else(|| ParseError::internal_error("ALTER TABLE ADD has no location"))?;
            texts.push(&alter[start..end]);
        }
        Ok(AlterTableType::AtDropColumn) => {
            let names_column = |node: &pg_query::protobuf::Node| matches!(&node.node, Some(Node::String(name)) if name.sval == command.name);
            let kept = create.table_elts.iter().map(|element| match &element.node {
                Some(Node::ColumnDef(column)) => column.colname != command.name,
                Some(Node::Constraint(constraint)) => {
                    constraint.contype != ConstrType::ConstrForeign as i32
                        || !constraint.fk_attrs.iter().any(names_column)
                }
                _ => true,
            });
            texts = texts
                .into_iter()
                .zip(kept.collect::<Vec<_>>())
                .filter_map(|(text, kept)| kept.then_some(text))
                .collect();
        }
        _ => {
            return Err(ParseError::internal_error(
                "the ALTER TABLE subcommand does not change the stored table",
            ))
        }
    }
    Ok(format!(
        "{}{}{}",
        &stored[..list.start],
        texts.join(", "),
        &stored[list.end..]
    ))
}

/// The byte range of the text between the parentheses of the list of
/// columns and constraints of a CREATE TABLE statement, and the byte range
/// of each element of the list, without the commas between them and without
/// comments. `table` is the offset of the name of the table.
fn table_element_ranges(
    sql: &str,
    table: usize,
) -> Result<(std::ops::Range<usize>, Vec<std::ops::Range<usize>>), ParseError> {
    use pg_query::protobuf::Token;

    let scan = pg_query::scan(sql).map_err(|e| ParseError::PgQuery(e.into()))?;
    let mut tokens = scan.tokens.iter().filter(|token| {
        token.start as usize > table
            && token.token != Token::SqlComment as i32
            && token.token != Token::CComment as i32
    });
    let open = tokens
        .find(|token| token.token == Token::Ascii40 as i32)
        .ok_or_else(|| ParseError::internal_error("CREATE TABLE has no list of columns"))?;
    let mut depth = 0usize;
    let mut elements = Vec::new();
    let mut element: Option<std::ops::Range<usize>> = None;
    for token in tokens {
        let range = token.start as usize..token.end as usize;
        if token.token == Token::Ascii41 as i32 && depth == 0 {
            elements.extend(element);
            return Ok((open.end as usize..range.start, elements));
        }
        if token.token == Token::Ascii44 as i32 && depth == 0 {
            elements.extend(element.take());
            continue;
        }
        if token.token == Token::Ascii40 as i32 {
            depth += 1;
        } else if token.token == Token::Ascii41 as i32 {
            depth -= 1;
        }
        element = Some(match element {
            Some(element) => element.start..range.end,
            None => range,
        });
    }
    Err(ParseError::internal_error(
        "the list of columns of CREATE TABLE has no end",
    ))
}

/// The offset of the end of the last token of `sql` that is not a comment
/// or a semicolon.
fn last_token_end(sql: &str) -> Result<usize, ParseError> {
    use pg_query::protobuf::Token;

    let scan = pg_query::scan(sql).map_err(|e| ParseError::PgQuery(e.into()))?;
    scan.tokens
        .iter()
        .rev()
        .find(|token| {
            token.token != Token::SqlComment as i32
                && token.token != Token::CComment as i32
                && token.token != Token::Ascii59 as i32
        })
        .map(|token| token.end as usize)
        .ok_or_else(|| ParseError::internal_error("the statement has no tokens"))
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
/// walk with `parse_stored_definition`, which changes names.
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
/// and `parse_stored_definition` must find the same tables, else a long parent name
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
    let mut constants: Vec<RegConstant> = stored
        .expressions
        .iter()
        .flat_map(|expression| expression.nodes())
        .filter_map(|(node, ..)| reg_constant(node))
        .chain(stored.defaults)
        .collect();
    constants.sort_by_key(|constant| constant.location);
    constants
}

/// What a statement stores: the expressions it keeps, and the string
/// constants that a column of type regclass takes as its default.
#[derive(Default)]
struct StoredExpressions<'a> {
    expressions: Vec<&'a NodeEnum>,
    defaults: Vec<RegConstant>,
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
        NodeEnum::ViewStmt(_)
        | NodeEnum::IndexStmt(_)
        | NodeEnum::CreatePolicyStmt(_)
        | NodeEnum::AlterPolicyStmt(_) => stored.expressions.push(node),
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

/// The string constants that `constraints` give as the default of a column or
/// a domain of type `type_name`. A string constant is read as that type.
fn collect_default_constants(
    type_name: Option<&pg_query::protobuf::TypeName>,
    constraints: &[pg_query::protobuf::Node],
    stored: &mut StoredExpressions,
) {
    let Some(kind) = type_name.and_then(reg_kind) else {
        return;
    };
    for constraint in constraints {
        let Some(NodeEnum::Constraint(constraint)) = &constraint.node else {
            continue;
        };
        if constraint.contype == pg_query::protobuf::ConstrType::ConstrDefault as i32 {
            let default = constraint.raw_expr.as_deref().and_then(|e| e.node.as_ref());
            stored
                .defaults
                .extend(default.and_then(|node| string_constant(node, kind)));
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

/// The offset of the name that `CREATE TYPE`, `CREATE DOMAIN` or `ALTER TYPE`
/// makes or changes: the token after the two first words of `sql`.
pub(crate) fn type_statement_target_location(sql: &str) -> Option<usize> {
    use pg_query::protobuf::Token;

    let scan = pg_query::scan(sql).ok()?;
    let mut tokens = scan.tokens.iter().filter(|token| {
        token.token != Token::CComment as i32 && token.token != Token::SqlComment as i32
    });
    let first = tokens.next()?.token;
    let second = tokens.next()?.token;
    let makes_or_changes = first == Token::Create as i32 || first == Token::Alter as i32;
    let is_type = second == Token::TypeP as i32 || second == Token::DomainP as i32;
    (makes_or_changes && is_type)
        .then(|| tokens.next().map(|token| token.start as usize))
        .flatten()
}

/// The identifier at byte offset `location` of `sql`, read whole: the name
/// that pg_query cut at its identifier limit.
pub(crate) fn name_at_location(sql: &str, location: usize) -> Option<String> {
    let end = qualified_name_end(sql, location).ok()?;
    sql.get(location..end)
        .map(|text| turso_ast::Name::from_string(text).as_str().to_string())
}

/// The byte offset just past the name that starts at byte offset
/// `location` of `sql`, with the schema that may be in front of it.
fn qualified_name_end(sql: &str, location: usize) -> Result<usize, ParseError> {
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
        assert_eq!(name_create_table("SELECT 1", "t").unwrap(), "SELECT 1");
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
        let domain = "CREATE DOMAIN d AS regclass DEFAULT 't' CHECK (value <> 'u'::regclass)";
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
        assert!(constants("SELECT 't'::regclass").is_empty());
        assert!(constants("CREATE TABLE s AS SELECT 't'::regclass").is_empty());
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
    fn parse_stored_definition_keeps_long_foreign_key_tables_of_alter_table() {
        // The engine name of a table has its namespace in front of the name. So
        // the engine name can have more than the 63 bytes that PostgreSQL
        // allows in a name.
        let name = format!("__turso_ns1_{}", "p".repeat(60));
        for sql in [
            format!("ALTER TABLE t ADD FOREIGN KEY (a) REFERENCES {name} (id)"),
            format!("ALTER TABLE t ADD CONSTRAINT fk FOREIGN KEY (a) REFERENCES \"{name}\""),
            format!("ALTER TABLE t ADD COLUMN a int REFERENCES {name}"),
        ] {
            let tables = foreign_key_tables(&mut parse_stored_definition(&sql).unwrap());
            let names: Vec<&str> = tables.iter().map(|table| table.name.as_str()).collect();
            assert_eq!(names, [name.as_str()], "{sql}");
        }
    }

    #[test]
    fn parse_stored_definition_keeps_long_names_of_views_and_indexes() {
        let view = format!("__turso_ns1_{}", "v".repeat(60));
        let index = format!("__turso_ns1_{}", "i".repeat(60));
        let table = format!("__turso_ns1_{}", "t".repeat(60));

        let sql = format!("CREATE VIEW {view} AS SELECT 1");
        let parsed = parse_stored_definition(&sql).unwrap();
        let Some((pg_query::NodeRef::ViewStmt(statement), ..)) =
            parsed.protobuf.nodes().first().cloned()
        else {
            panic!("{sql}");
        };
        assert_eq!(statement.view.as_ref().unwrap().relname, view);

        let sql = format!("CREATE INDEX {index} ON {table} ((a IS UNKNOWN))");
        let parsed = parse_stored_definition(&sql).unwrap();
        let Some((pg_query::NodeRef::IndexStmt(statement), ..)) =
            parsed.protobuf.nodes().first().cloned()
        else {
            panic!("{sql}");
        };
        assert_eq!(statement.idxname, index);
        assert_eq!(statement.relation.as_ref().unwrap().relname, table);
    }

    #[test]
    fn name_create_view_names_the_view_only() {
        assert_eq!(
            name_create_view("CREATE VIEW s.v AS SELECT * FROM s.v2", "__turso_ns2_v").unwrap(),
            "CREATE VIEW __turso_ns2_v AS SELECT * FROM s.v2"
        );
        assert_eq!(
            name_create_view("CREATE MATERIALIZED VIEW m AS SELECT 1", "__turso_ns1_m").unwrap(),
            "CREATE MATERIALIZED VIEW __turso_ns1_m AS SELECT 1"
        );
    }

    #[test]
    fn qualify_view_tables_leaves_ctes_and_qualified_tables() {
        let schema_of = |table: &str| (table != "u").then(|| format!("s_{table}"));
        assert_eq!(
            qualify_view_tables(
                "CREATE VIEW t AS WITH c AS (SELECT * FROM t) \
                 SELECT * FROM c, x.t, u, \"T\" WHERE EXISTS (SELECT 1 FROM t)",
                schema_of,
            )
            .unwrap(),
            "CREATE VIEW t AS WITH c AS (SELECT * FROM s_t.t) \
             SELECT * FROM c, x.t, u, \"s_T\".\"T\" WHERE EXISTS (SELECT 1 FROM s_t.t)"
        );
    }

    #[test]
    fn name_create_index_and_table_names_both() {
        for (sql, expected) in [
            (
                "CREATE INDEX i ON s.t (a) WHERE a IS UNKNOWN",
                "CREATE INDEX __turso_ns2_i ON __turso_ns2_t (a) WHERE a IS UNKNOWN",
            ),
            (
                "CREATE UNIQUE INDEX \"On\" ON ONLY t USING btree ((a + 1))",
                "CREATE UNIQUE INDEX __turso_ns2_i ON ONLY __turso_ns2_t USING btree ((a + 1))",
            ),
            (
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS i ON t (a)",
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS __turso_ns2_i ON __turso_ns2_t (a)",
            ),
        ] {
            assert_eq!(
                name_create_index_and_table(sql, "__turso_ns2_i", "__turso_ns2_t").unwrap(),
                expected,
                "{sql}"
            );
        }
    }

    #[test]
    fn alter_stored_table_changes_the_stored_text() {
        let stored = "CREATE TABLE __turso_ns1_t (a int, b boolean, \
                      c int REFERENCES __turso_ns1_p, FOREIGN KEY (a, c) REFERENCES __turso_ns1_p)";
        for (alter, expected) in [
            (
                "ALTER TABLE t ADD COLUMN d int DEFAULT 7",
                "CREATE TABLE __turso_ns1_t (a int, b boolean, c int REFERENCES __turso_ns1_p, \
                 FOREIGN KEY (a, c) REFERENCES __turso_ns1_p, d int DEFAULT 7)",
            ),
            (
                "ALTER TABLE t ADD CONSTRAINT b_c CHECK (b IS NOT UNKNOWN)",
                "CREATE TABLE __turso_ns1_t (a int, b boolean, c int REFERENCES __turso_ns1_p, \
                 FOREIGN KEY (a, c) REFERENCES __turso_ns1_p, CONSTRAINT b_c CHECK (b IS NOT UNKNOWN))",
            ),
            (
                "ALTER TABLE t DROP COLUMN c",
                "CREATE TABLE __turso_ns1_t (a int, b boolean)",
            ),
        ] {
            assert_eq!(alter_stored_table(stored, alter).unwrap(), expected, "{alter}");
        }
        assert!(alter_stored_table(stored, "ALTER TABLE t RENAME COLUMN a TO z").is_err());
    }

    #[test]
    fn alter_stored_table_keeps_the_text_as_written() {
        // The engine name of a type can be longer than the 63 bytes of a
        // PostgreSQL name, and must stay whole.
        let long_type = format!("__turso_ns2_{}", "y".repeat(60));
        let stored = "CREATE TABLE __turso_ns1_t (a int CHECK ((a + 1) * 2 > 0), /* c */ b text)";
        for (alter, added) in [
            (
                format!("ALTER TABLE t ADD COLUMN c {long_type}"),
                format!("c {long_type}"),
            ),
            (
                "/* x */ ALTER TABLE t ADD COLUMN IF NOT EXISTS c int DEFAULT 1 -- y\n;".to_string(),
                "c int DEFAULT 1".to_string(),
            ),
            (
                "ALTER TABLE t ADD CONSTRAINT k CHECK (a IN (1, 2)); ALTER TABLE t ADD COLUMN z int"
                    .to_string(),
                "CONSTRAINT k CHECK (a IN (1, 2))".to_string(),
            ),
        ] {
            assert_eq!(
                alter_stored_table(stored, &alter).unwrap(),
                format!("CREATE TABLE __turso_ns1_t (a int CHECK ((a + 1) * 2 > 0), b text, {added})"),
                "{alter}"
            );
        }
        assert_eq!(
            alter_stored_table(stored, "ALTER TABLE t DROP COLUMN a").unwrap(),
            "CREATE TABLE __turso_ns1_t (b text)"
        );
        assert_eq!(
            alter_stored_table(
                "CREATE TABLE __turso_ns1_t ()",
                "ALTER TABLE t ADD COLUMN a int"
            )
            .unwrap(),
            "CREATE TABLE __turso_ns1_t (a int)"
        );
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
