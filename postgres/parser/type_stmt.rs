//! The statements that create, change or drop a type of a user. The engine
//! does not know these statements: the frontend gives it the source text of
//! the statement, and reads the statement again from that text when it
//! writes the catalog rows (see [`parse_type_statement`]).

use pg_query::protobuf::node::Node;
use pg_query::protobuf::{ConstrType, DropBehavior, ObjectType};
use pg_query::NodeRef;
use turso_ast as ast;

use crate::names::extract_key_columns;
use crate::{ParseError, ParseResult};
use turso_pg_catalog::errcodes::{
    ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INVALID_OBJECT_DEFINITION, ERRCODE_SYNTAX_ERROR,
    ERRCODE_UNDEFINED_COLUMN, ERRCODE_UNDEFINED_PARAMETER, ERRCODE_UNDEFINED_TABLE,
};

/// A statement about a type of a user, with its source text.
#[derive(Debug, Clone)]
pub struct PgTypeCatalogStmt {
    /// The source text of the one statement.
    pub sql: String,
    pub stmt: PgTypeStmt,
}

/// What a statement about a type of a user does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgTypeStmt {
    /// `CREATE TYPE name AS ENUM (labels)`.
    CreateEnum {
        name: PgTypeName,
        labels: Vec<String>,
    },
    /// `DROP TYPE names`, or `DROP DOMAIN names` with `domain`.
    DropType {
        names: Vec<PgTypeName>,
        if_exists: bool,
        cascade: bool,
        domain: bool,
    },
    /// `CREATE DOMAIN name [AS] base [COLLATE collation] [elements]`.
    CreateDomain {
        name: PgTypeName,
        base: ast::Type,
        /// The base type as PostgreSQL's TypeNameToString writes it.
        base_text: String,
        /// The statement has a COLLATE clause.
        collate: bool,
        elements: Vec<PgDomainElement>,
    },
    /// `ALTER TYPE name ADD VALUE [IF NOT EXISTS] label [BEFORE | AFTER
    /// neighbor]`.
    AddEnumValue {
        name: PgTypeName,
        label: String,
        /// The label next to which the new label goes, and whether it goes
        /// after it. None puts the new label after the last one.
        neighbor: Option<(String, bool)>,
        if_not_exists: bool,
    },
    /// `ALTER TYPE name RENAME VALUE old TO new`.
    RenameEnumValue {
        name: PgTypeName,
        old: String,
        new: String,
    },
}

/// One element of the list of constraints of CREATE DOMAIN, in the order of
/// the statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgDomainElement {
    /// `NULL`.
    Null,
    /// `[CONSTRAINT name] NOT NULL [NO INHERIT]`.
    NotNull {
        name: Option<String>,
        no_inherit: bool,
    },
    /// `[CONSTRAINT name] CHECK (condition) [NO INHERIT]`. `condition` is
    /// the text that pg_query prints for the condition. [`domain_check`]
    /// reads it.
    Check {
        name: Option<String>,
        condition: String,
        no_inherit: bool,
    },
    /// `DEFAULT expression`.
    Default,
    /// An element that PostgreSQL's DefineDomain refuses, with the SQLSTATE
    /// and the message of its error.
    Refused {
        sqlstate: &'static str,
        message: &'static str,
    },
}

/// The name of a type as a statement writes it, with or without its schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgTypeName {
    pub schema: Option<String>,
    pub name: String,
}

/// The statement of `parse_result` if it is a statement about a type of a
/// user. `sql` is the source text of the statement.
pub(crate) fn try_extract_type_statement(
    sql: &str,
    parse_result: &ParseResult,
) -> Result<Option<PgTypeCatalogStmt>, ParseError> {
    let nodes = parse_result.protobuf.nodes();
    let Some((node, ..)) = nodes.first() else {
        return Ok(None);
    };
    let Some(stmt) = type_statement(sql, node)? else {
        return Ok(None);
    };
    Ok(Some(PgTypeCatalogStmt {
        sql: sql.trim().trim_end_matches(';').trim_end().to_string(),
        stmt,
    }))
}

/// Reads the statement about a type of a user from its source text `sql`,
/// which [`try_extract_type_statement`] accepted.
pub fn parse_type_statement(sql: &str) -> Result<PgTypeStmt, ParseError> {
    let parse_result = crate::parse(sql)?;
    let nodes = parse_result.protobuf.nodes();
    let node = nodes
        .first()
        .map(|(node, ..)| node)
        .ok_or_else(|| ParseError::internal_error("no statement about a type"))?;
    type_statement(sql, node)?
        .ok_or_else(|| ParseError::internal_error("not a statement about a type"))
}

/// The statement about a type of a user that `node` is. `sql` is the source
/// text of the statement.
fn type_statement(sql: &str, node: &NodeRef<'_>) -> Result<Option<PgTypeStmt>, ParseError> {
    Ok(Some(match node {
        NodeRef::CreateEnumStmt(create) => PgTypeStmt::CreateEnum {
            name: type_name_of_names(&create.type_name)?,
            labels: create
                .vals
                .iter()
                .map(|value| match &value.node {
                    Some(Node::String(label)) => Ok(label.sval.clone()),
                    _ => Err(ParseError::internal_error("an enum label is not a string")),
                })
                .collect::<Result<_, _>>()?,
        },
        NodeRef::CreateDomainStmt(create) => {
            let base = create
                .type_name
                .as_ref()
                .ok_or_else(|| ParseError::internal_error("CREATE DOMAIN names no base type"))?;
            PgTypeStmt::CreateDomain {
                name: type_name_of_names(&create.domainname)?,
                base: crate::translator::PostgreSQLTranslator::new().translate_type_name(base)?,
                base_text: type_name_text(base)?,
                collate: create.coll_clause.is_some(),
                elements: create
                    .constraints
                    .iter()
                    .map(|element| match &element.node {
                        Some(Node::Constraint(constraint)) => domain_element(constraint),
                        _ => Err(ParseError::internal_error(
                            "an element of CREATE DOMAIN is not a constraint",
                        )),
                    })
                    .collect::<Result<_, _>>()?,
            }
        }
        NodeRef::DropStmt(drop)
            if matches!(
                ObjectType::try_from(drop.remove_type),
                Ok(ObjectType::ObjectType | ObjectType::ObjectDomain)
            ) =>
        {
            PgTypeStmt::DropType {
                names: drop
                    .objects
                    .iter()
                    .map(|object| match &object.node {
                        Some(Node::TypeName(name)) => type_name_of_type_name(name),
                        _ => Err(ParseError::internal_error("DROP TYPE names no type")),
                    })
                    .collect::<Result<_, _>>()?,
                if_exists: drop.missing_ok,
                cascade: DropBehavior::try_from(drop.behavior) == Ok(DropBehavior::DropCascade),
                domain: ObjectType::try_from(drop.remove_type) == Ok(ObjectType::ObjectDomain),
            }
        }
        NodeRef::AlterEnumStmt(alter) => {
            let name = type_name_of_names(&alter.type_name)?;
            let form = alter_enum_form(sql)?;
            if form.renames {
                PgTypeStmt::RenameEnumValue {
                    name,
                    old: alter.old_val.clone(),
                    new: alter.new_val.clone(),
                }
            } else {
                PgTypeStmt::AddEnumValue {
                    name,
                    label: alter.new_val.clone(),
                    neighbor: form
                        .has_neighbor
                        .then(|| (alter.new_val_neighbor.clone(), alter.new_val_is_after)),
                    if_not_exists: alter.skip_if_new_val_exists,
                }
            }
        }
        _ => return Ok(None),
    }))
}

/// The element of CREATE DOMAIN that `constraint` is. The messages of the
/// refused elements are the ones of PostgreSQL's DefineDomain.
fn domain_element(
    constraint: &pg_query::protobuf::Constraint,
) -> Result<PgDomainElement, ParseError> {
    let refused = |sqlstate, message| Ok(PgDomainElement::Refused { sqlstate, message });
    let name = (!constraint.conname.is_empty()).then(|| constraint.conname.clone());
    match ConstrType::try_from(constraint.contype) {
        Ok(ConstrType::ConstrNull) => Ok(PgDomainElement::Null),
        Ok(ConstrType::ConstrNotnull) => Ok(PgDomainElement::NotNull {
            name,
            no_inherit: constraint.is_no_inherit,
        }),
        Ok(ConstrType::ConstrCheck) => {
            let condition = constraint
                .raw_expr
                .as_deref()
                .ok_or_else(|| ParseError::internal_error("CHECK without a condition"))?;
            Ok(PgDomainElement::Check {
                name,
                condition: crate::policy_condition::deparse_expr(condition)?,
                no_inherit: constraint.is_no_inherit,
            })
        }
        Ok(ConstrType::ConstrDefault) => Ok(PgDomainElement::Default),
        Ok(ConstrType::ConstrUnique) => refused(
            ERRCODE_SYNTAX_ERROR,
            "unique constraints not possible for domains",
        ),
        Ok(ConstrType::ConstrPrimary) => refused(
            ERRCODE_SYNTAX_ERROR,
            "primary key constraints not possible for domains",
        ),
        Ok(ConstrType::ConstrExclusion) => refused(
            ERRCODE_SYNTAX_ERROR,
            "exclusion constraints not possible for domains",
        ),
        Ok(ConstrType::ConstrForeign) => refused(
            ERRCODE_SYNTAX_ERROR,
            "foreign key constraints not possible for domains",
        ),
        Ok(ConstrType::ConstrIdentity | ConstrType::ConstrGenerated) => refused(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "specifying GENERATED not supported for domains",
        ),
        Ok(
            ConstrType::ConstrAttrDeferrable
            | ConstrType::ConstrAttrNotDeferrable
            | ConstrType::ConstrAttrDeferred
            | ConstrType::ConstrAttrImmediate,
        ) => refused(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "specifying constraint deferrability not supported for domains",
        ),
        Ok(ConstrType::ConstrAttrEnforced | ConstrType::ConstrAttrNotEnforced) => refused(
            ERRCODE_INVALID_OBJECT_DEFINITION,
            "specifying constraint enforceability not supported for domains",
        ),
        Ok(ConstrType::Undefined) | Err(_) => Err(ParseError::internal_error(
            "an element of CREATE DOMAIN of no known kind",
        )),
    }
}

/// `TypeNameToString`: the names of `name` joined with dots, and `[]` for
/// an array.
fn type_name_text(name: &pg_query::protobuf::TypeName) -> Result<String, ParseError> {
    let mut text = extract_key_columns(&name.names)?.join(".");
    if name.pct_type {
        text.push_str("%TYPE");
    }
    if !name.array_bounds.is_empty() {
        text.push_str("[]");
    }
    Ok(text)
}

/// Reads `condition`, the text of a CHECK constraint of a domain that
/// [`PgDomainElement::Check`] gives or that the catalog stores. Fails with
/// the error of PostgreSQL for a node that a CHECK constraint of a domain
/// cannot have: a column other than `VALUE`, a subquery or a parameter. The
/// first such node of the condition gives the error. `VALUE` is an
/// [`ast::Expr::Id`] named `value` in the result.
pub fn domain_check(condition: &str) -> Result<ast::Expr, ParseError> {
    let sql = format!("SELECT {condition}");
    let parse_result = crate::parse(&sql)?;
    let mut select = match parse_result.protobuf.stmts.as_slice() {
        [statement] => match statement.stmt.as_ref().and_then(|stmt| stmt.node.as_ref()) {
            Some(Node::SelectStmt(select)) => select.clone(),
            _ => {
                return Err(ParseError::internal_error(
                    "a domain CHECK is not an expression",
                ))
            }
        },
        _ => {
            return Err(ParseError::internal_error(
                "a domain CHECK is not an expression",
            ))
        }
    };
    let mut refusal = None;
    for target in &mut select.target_list {
        crate::policy_condition::for_each_node(target, &mut |node| {
            if refusal.is_none() {
                refusal = refusal_in_domain_check(node);
            }
        })?;
    }
    if let Some(refusal) = refusal {
        return Err(refusal);
    }
    crate::translator::PostgreSQLTranslator::new().translate_function_body(&sql)
}

/// The error of PostgreSQL for `node` in a CHECK constraint of a domain,
/// which has no table: replace_domain_constraint_value makes the column
/// `value` the value of the domain, and transformColumnRef,
/// transformSubLink and transformParamRef refuse the other nodes.
fn refusal_in_domain_check(node: &pg_query::protobuf::node::Node) -> Option<ParseError> {
    match node {
        Node::ColumnRef(column) => {
            let names: Vec<&str> = column
                .fields
                .iter()
                .map(|field| match &field.node {
                    Some(Node::String(name)) => name.sval.as_str(),
                    _ => "*",
                })
                .collect();
            match names.as_slice() {
                ["value"] => None,
                [column] => Some(ParseError::sqlstate(
                    ERRCODE_UNDEFINED_COLUMN,
                    format!("column \"{column}\" does not exist"),
                )),
                [.., table, _] => Some(ParseError::sqlstate(
                    ERRCODE_UNDEFINED_TABLE,
                    format!("missing FROM-clause entry for table \"{table}\""),
                )),
                [] => Some(ParseError::internal_error(
                    "a column reference with no name",
                )),
            }
        }
        Node::SubLink(_) => Some(ParseError::sqlstate(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "cannot use subquery in check constraint",
        )),
        Node::ParamRef(param) => Some(ParseError::sqlstate(
            ERRCODE_UNDEFINED_PARAMETER,
            format!("there is no parameter ${}", param.number),
        )),
        _ => None,
    }
}

/// Which form of ALTER TYPE on an enum a statement is.
struct AlterEnumForm {
    /// RENAME VALUE, and not ADD VALUE.
    renames: bool,
    /// ADD VALUE names a label with BEFORE or AFTER.
    has_neighbor: bool,
}

/// The form of the ALTER TYPE statement on an enum `sql`, read from its
/// tokens. PostgreSQL's AlterEnumStmt tells the forms apart by NULL labels
/// (`oldVal` and `newValNeighbor`). The protobuf of pg_query gives a NULL
/// string and an empty string both as "", and an empty label is valid.
fn alter_enum_form(sql: &str) -> Result<AlterEnumForm, ParseError> {
    use pg_query::protobuf::Token;

    let scanned = pg_query::scan(sql).map_err(|error| ParseError::PgQuery(error.into()))?;
    let tokens: Vec<Token> = scanned
        .tokens
        .iter()
        .map(|token| token.token())
        .filter(|token| !matches!(token, Token::SqlComment | Token::CComment))
        .collect();
    // The grammar: `ALTER TYPE any_name RENAME VALUE Sconst TO Sconst` and
    // `ALTER TYPE any_name ADD VALUE [IF NOT EXISTS] Sconst [BEFORE |
    // AFTER Sconst]`. A name can be a keyword, such as `rename` or
    // `before`, but it is not followed by VALUE, and no keyword comes
    // after the first label.
    let value_at = tokens
        .windows(2)
        .position(|pair| matches!(pair, [Token::Rename | Token::AddP, Token::ValueP]))
        .ok_or_else(|| ParseError::internal_error("ALTER TYPE on an enum without VALUE"))?;
    Ok(AlterEnumForm {
        renames: tokens[value_at] == Token::Rename,
        has_neighbor: tokens[value_at..]
            .iter()
            .any(|token| matches!(token, Token::Before | Token::After)),
    })
}

/// The name of a type that DROP TYPE names. The grammar of DROP TYPE takes
/// a type name without array bounds and type modifiers, but with `%TYPE`
/// and `SETOF`, which PostgreSQL refuses later.
fn type_name_of_type_name(name: &pg_query::protobuf::TypeName) -> Result<PgTypeName, ParseError> {
    if name.pct_type || name.setof || !name.array_bounds.is_empty() || !name.typmods.is_empty() {
        return Err(ParseError::not_supported(
            "DROP TYPE of a type name with %TYPE, SETOF, array bounds or modifiers",
        ));
    }
    type_name_of_names(&name.names)
}

/// The name of a type that a list of names writes: the type, or the schema
/// and the type.
fn type_name_of_names(names: &[pg_query::protobuf::Node]) -> Result<PgTypeName, ParseError> {
    match extract_key_columns(names)?.as_slice() {
        [name] => Ok(PgTypeName {
            schema: None,
            name: name.clone(),
        }),
        [schema, name] => Ok(PgTypeName {
            schema: Some(schema.clone()),
            name: name.clone(),
        }),
        names => Err(ParseError::sqlstate(
            turso_pg_catalog::errcodes::ERRCODE_FEATURE_NOT_SUPPORTED,
            format!(
                "cross-database references are not implemented: {}",
                names.join(".")
            ),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create_enum_and_drop_type_are_read_from_their_text() {
        assert_eq!(
            parse_type_statement("CREATE TYPE s.mood AS ENUM ('sad', 'ok')").unwrap(),
            PgTypeStmt::CreateEnum {
                name: PgTypeName {
                    schema: Some("s".into()),
                    name: "mood".into()
                },
                labels: vec!["sad".into(), "ok".into()],
            }
        );
        assert_eq!(
            parse_type_statement("DROP TYPE IF EXISTS mood, s.other CASCADE").unwrap(),
            PgTypeStmt::DropType {
                names: vec![
                    PgTypeName {
                        schema: None,
                        name: "mood".into()
                    },
                    PgTypeName {
                        schema: Some("s".into()),
                        name: "other".into()
                    },
                ],
                if_exists: true,
                cascade: true,
                domain: false,
            }
        );
        let parsed = crate::parse("CREATE TYPE e AS ENUM ();").unwrap();
        let stmt = try_extract_type_statement("  CREATE TYPE e AS ENUM ();  ", &parsed)
            .unwrap()
            .unwrap();
        assert_eq!(stmt.sql, "CREATE TYPE e AS ENUM ()");
    }

    #[test]
    fn create_domain_keeps_its_elements_in_the_order_of_the_statement() {
        let PgTypeStmt::CreateDomain {
            name,
            base_text,
            collate,
            elements,
            ..
        } = parse_type_statement(
            "CREATE DOMAIN s.d AS varchar(5) NOT NULL CONSTRAINT c CHECK (VALUE <> 'x') \
             DEFAULT 'a' UNIQUE",
        )
        .unwrap()
        else {
            panic!("CREATE DOMAIN gives CreateDomain");
        };
        assert_eq!(name.schema.as_deref(), Some("s"));
        // TypeNameToString writes the name that the grammar gives the type.
        assert_eq!(base_text, "pg_catalog.varchar");
        assert!(!collate);
        assert_eq!(
            elements,
            vec![
                PgDomainElement::NotNull {
                    name: None,
                    no_inherit: false
                },
                PgDomainElement::Check {
                    name: Some("c".into()),
                    condition: "value <> 'x'".into(),
                    no_inherit: false
                },
                PgDomainElement::Default,
                PgDomainElement::Refused {
                    sqlstate: turso_pg_catalog::errcodes::ERRCODE_SYNTAX_ERROR,
                    message: "unique constraints not possible for domains",
                },
            ]
        );
        assert!(matches!(
            parse_type_statement("DROP DOMAIN d").unwrap(),
            PgTypeStmt::DropType { domain: true, .. }
        ));
    }

    #[test]
    fn a_domain_check_refuses_a_column_a_subquery_and_a_parameter() {
        let code = |condition: &str| match domain_check(condition) {
            Err(ParseError::Sqlstate { sqlstate, .. }) => sqlstate,
            other => panic!("{condition}: {other:?}"),
        };
        assert!(domain_check("VALUE > 0").is_ok());
        assert_eq!(code("x > 0"), "42703");
        assert_eq!(code("t.value > 0"), "42P01");
        assert_eq!(code("VALUE > (SELECT 1)"), "0A000");
        assert_eq!(code("VALUE > $1"), "42P02");
    }

    #[test]
    fn alter_type_on_an_enum_tells_an_empty_label_from_no_label() {
        let name = |name: &str| PgTypeName {
            schema: None,
            name: name.into(),
        };
        assert_eq!(
            parse_type_statement("ALTER TYPE e ADD VALUE IF NOT EXISTS 'x' BEFORE ''").unwrap(),
            PgTypeStmt::AddEnumValue {
                name: name("e"),
                label: "x".into(),
                neighbor: Some((String::new(), false)),
                if_not_exists: true,
            }
        );
        assert_eq!(
            parse_type_statement("ALTER TYPE before ADD VALUE ''").unwrap(),
            PgTypeStmt::AddEnumValue {
                name: name("before"),
                label: String::new(),
                neighbor: None,
                if_not_exists: false,
            }
        );
        assert_eq!(
            parse_type_statement("ALTER TYPE rename /* x */ ADD VALUE 'a' AFTER U&''").unwrap(),
            PgTypeStmt::AddEnumValue {
                name: name("rename"),
                label: "a".into(),
                neighbor: Some((String::new(), true)),
                if_not_exists: false,
            }
        );
        assert_eq!(
            parse_type_statement("ALTER TYPE e RENAME VALUE '' TO 'x'").unwrap(),
            PgTypeStmt::RenameEnumValue {
                name: name("e"),
                old: String::new(),
                new: "x".into(),
            }
        );
    }
}
