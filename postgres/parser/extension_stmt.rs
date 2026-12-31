//! Statements that install an extension. Core does not run them: the frontend
//! reparses the source text when it writes the catalog rows.
//! Example: `CREATE EXTENSION IF NOT EXISTS pgcrypto WITH SCHEMA extensions`.

use crate::pg_query;
use pg_query::protobuf::node::Node;
use pg_query::NodeRef;

use crate::{ParseError, ParseResult};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgExtensionStmt {
    /// `CREATE EXTENSION [IF NOT EXISTS] name [WITH] [SCHEMA schema] [VERSION version]
    /// [CASCADE]`.
    Create {
        name: String,
        if_not_exists: bool,
        options: Vec<CreateExtensionOption>,
    },
}

/// An option of CREATE EXTENSION. The statement can repeat one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CreateExtensionOption {
    Schema(String),
    Version(String),
    Cascade(bool),
}

/// The source text of the statement if it is about an extension.
pub(crate) fn try_extract_extension_statement(
    sql: &str,
    parse_result: &ParseResult,
) -> Result<Option<String>, ParseError> {
    let nodes = parse_result.protobuf.nodes();
    let Some((node, ..)) = nodes.first() else {
        return Ok(None);
    };
    if extension_statement(node)?.is_none() {
        return Ok(None);
    }
    Ok(Some(
        sql.trim().trim_end_matches(';').trim_end().to_string(),
    ))
}

/// Reads an extension statement from the text that [`try_extract_extension_statement`]
/// accepted. None when the text is a statement of another kind.
pub fn parse_extension_statement(sql: &str) -> Result<Option<PgExtensionStmt>, ParseError> {
    let parse_result = crate::parse(sql)?;
    let nodes = parse_result.protobuf.nodes();
    match nodes.first() {
        Some((node, ..)) => extension_statement(node),
        None => Ok(None),
    }
}

fn extension_statement(node: &NodeRef<'_>) -> Result<Option<PgExtensionStmt>, ParseError> {
    Ok(Some(match node {
        NodeRef::CreateExtensionStmt(create) => {
            let mut options = Vec::new();
            for option in &create.options {
                let Some(Node::DefElem(option)) = &option.node else {
                    return Err(ParseError::internal_error(
                        "an option of CREATE EXTENSION is not an option",
                    ));
                };
                let argument = option.arg.as_ref().and_then(|arg| arg.node.as_ref());
                options.push(match (option.defname.as_str(), argument) {
                    ("schema", Some(Node::String(value))) => {
                        CreateExtensionOption::Schema(value.sval.clone())
                    }
                    ("new_version", Some(Node::String(value))) => {
                        CreateExtensionOption::Version(value.sval.clone())
                    }
                    ("cascade", Some(Node::Boolean(value))) => {
                        CreateExtensionOption::Cascade(value.boolval)
                    }
                    (other, _) => {
                        return Err(ParseError::syntax_error(format!(
                            "unrecognized option \"{other}\""
                        )))
                    }
                });
            }
            PgExtensionStmt::Create {
                name: create.extname.clone(),
                if_not_exists: create.if_not_exists,
                options,
            }
        }
        _ => return Ok(None),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(sql: &str) -> Option<PgExtensionStmt> {
        parse_extension_statement(sql).unwrap()
    }

    #[test]
    fn create_extension_has_its_options() {
        assert_eq!(
            parsed("CREATE EXTENSION IF NOT EXISTS pgcrypto WITH SCHEMA ext VERSION '1.4' CASCADE"),
            Some(PgExtensionStmt::Create {
                name: "pgcrypto".to_string(),
                if_not_exists: true,
                options: vec![
                    CreateExtensionOption::Schema("ext".to_string()),
                    CreateExtensionOption::Version("1.4".to_string()),
                    CreateExtensionOption::Cascade(true),
                ],
            })
        );
        assert_eq!(
            parsed("CREATE EXTENSION \"uuid-ossp\""),
            Some(PgExtensionStmt::Create {
                name: "uuid-ossp".to_string(),
                if_not_exists: false,
                options: vec![],
            })
        );
    }

    #[test]
    fn other_statements_are_not_extension_statements() {
        for sql in ["DROP TABLE t", "ALTER EXTENSION a UPDATE", "SELECT 1"] {
            assert_eq!(parsed(sql), None, "{sql}");
        }
    }

    #[test]
    fn an_option_given_twice_is_kept() {
        assert_eq!(
            parsed("CREATE EXTENSION a SCHEMA x SCHEMA y"),
            Some(PgExtensionStmt::Create {
                name: "a".to_string(),
                if_not_exists: false,
                options: vec![
                    CreateExtensionOption::Schema("x".to_string()),
                    CreateExtensionOption::Schema("y".to_string()),
                ],
            })
        );
    }
}
