//! Statements that create, change or drop a user-defined type. Core does not run them:
//! the frontend's catalog writes the rows.
//! Example: `CREATE TYPE mood AS ENUM ('sad', 'ok')`.

use crate::pg_query;
use pg_query::protobuf::node::Node;
use pg_query::protobuf::{ConstrType, DropBehavior, ObjectType};
use pg_query::NodeRef;
use turso_ast as ast;

use crate::errcodes::{
    ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INVALID_OBJECT_DEFINITION, ERRCODE_SYNTAX_ERROR,
    ERRCODE_UNDEFINED_COLUMN, ERRCODE_UNDEFINED_PARAMETER, ERRCODE_UNDEFINED_TABLE,
    ERRCODE_WINDOWING_ERROR,
};
use crate::names::extract_key_columns;
use crate::{ParseError, ParseResult};

/// CREATE TYPE AS ENUM or AS a composite, CREATE DOMAIN, ALTER TYPE or DROP TYPE, with its source text.
#[derive(Debug, Clone)]
pub struct PgTypeCatalogStmt {
    pub sql: String,
    pub stmt: PgTypeStmt,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgTypeStmt {
    /// `CREATE TYPE name AS ENUM (labels)`.
    CreateEnum {
        name: PgTypeName,
        labels: Vec<String>,
    },
    /// `CREATE TYPE name AS (field type, ...)`.
    CreateComposite {
        name: PgTypeName,
        fields: Vec<PgCompositeField>,
    },
    /// `DROP TYPE names`, or `DROP DOMAIN names` with `domain`.
    DropType {
        names: Vec<ast::Type>,
        if_exists: bool,
        cascade: bool,
        domain: bool,
    },
    /// `CREATE DOMAIN name [AS] base [COLLATE collation] [elements]`.
    CreateDomain {
        name: PgTypeName,
        base: ast::Type,
        /// The base type, as PostgreSQL prints a type name.
        base_text: String,
        /// Whether the statement has a COLLATE clause.
        collate: bool,
        elements: Vec<PgDomainElement>,
    },
    /// `ALTER TYPE name ADD VALUE [IF NOT EXISTS] label [BEFORE | AFTER neighbor]`.
    AddEnumValue {
        name: PgTypeName,
        label: String,
        /// The neighbor label, and true for AFTER. None adds the label at the end.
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgCompositeField {
    pub name: String,
    pub ty: ast::Type,
}

/// One constraint element of CREATE DOMAIN, in statement order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgDomainElement {
    /// `NULL`.
    Null,
    /// `[CONSTRAINT name] NOT NULL [NO INHERIT]`.
    NotNull {
        name: Option<String>,
        no_inherit: bool,
    },
    /// `[CONSTRAINT name] CHECK (condition) [NO INHERIT]`. `condition` is pg_query's text,
    /// read by [`domain_check`].
    Check {
        name: Option<String>,
        condition: String,
        no_inherit: bool,
    },
    /// `DEFAULT expression`. `expression` is pg_query's text, read by [`domain_default`].
    Default { expression: String },
    /// An element that PostgreSQL refuses, with the SQLSTATE and message of its error.
    Refused {
        sqlstate: crate::SqlState,
        message: &'static str,
    },
}

/// A type name as written, with or without its schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgTypeName {
    pub schema: Option<String>,
    pub name: String,
}

impl PgTypeName {
    /// The name as a type name with no modifier and no array bounds.
    pub fn type_name(&self) -> ast::Type {
        ast::Type {
            namespace: self.schema.clone(),
            name: self.name.clone(),
            size: None,
            array_dimensions: 0,
        }
    }
}

/// The statement if it is about a user-defined type.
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

/// The type statement of `parse_result`, which `sql` was parsed into.
pub fn type_statement_of(sql: &str, parse_result: &ParseResult) -> Result<PgTypeStmt, ParseError> {
    let nodes = parse_result.protobuf.nodes();
    let node = nodes
        .first()
        .map(|(node, ..)| node)
        .ok_or_else(|| ParseError::internal_error("no statement about a type"))?;
    type_statement(sql, node)?
        .ok_or_else(|| ParseError::internal_error("not a statement about a type"))
}

/// The type statement that `node` is, if any.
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
        NodeRef::CompositeTypeStmt(create) => {
            let typevar = create
                .typevar
                .as_ref()
                .ok_or_else(|| ParseError::internal_error("CREATE TYPE AS names no type"))?;
            if !typevar.catalogname.is_empty() {
                return Err(ParseError::sqlstate(
                    crate::errcodes::ERRCODE_FEATURE_NOT_SUPPORTED,
                    format!(
                        "cross-database references are not implemented: {}.{}.{}",
                        typevar.catalogname, typevar.schemaname, typevar.relname
                    ),
                ));
            }
            PgTypeStmt::CreateComposite {
                name: PgTypeName {
                    schema: (!typevar.schemaname.is_empty()).then(|| typevar.schemaname.clone()),
                    name: typevar.relname.clone(),
                },
                fields: create
                    .coldeflist
                    .iter()
                    .map(|field| match &field.node {
                        Some(Node::ColumnDef(column)) => composite_field(column),
                        _ => Err(ParseError::internal_error(
                            "a field of CREATE TYPE AS is not a column definition",
                        )),
                    })
                    .collect::<Result<_, _>>()?,
            }
        }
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
                        // LookupTypeName does not read SETOF.
                        Some(Node::TypeName(name)) => {
                            let name = pg_query::protobuf::TypeName {
                                setof: false,
                                ..name.clone()
                            };
                            crate::translator::PostgreSQLTranslator::new()
                                .translate_type_name(&name)
                        }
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

/// The field of `CREATE TYPE ... AS (...)` that `column` is.
fn composite_field(column: &pg_query::protobuf::ColumnDef) -> Result<PgCompositeField, ParseError> {
    if column.coll_clause.is_some() {
        return Err(ParseError::not_supported(
            "COLLATE on a field of a composite type",
        ));
    }
    let ty = column
        .type_name
        .as_ref()
        .ok_or_else(|| ParseError::internal_error("a field of CREATE TYPE AS has no type"))?;
    Ok(PgCompositeField {
        name: column.colname.clone(),
        ty: crate::translator::PostgreSQLTranslator::new().translate_attribute_type_name(ty)?,
    })
}

/// The CREATE DOMAIN element of `constraint`. Refusals use PostgreSQL's messages.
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
        Ok(ConstrType::ConstrDefault) => {
            let expression = constraint
                .raw_expr
                .as_deref()
                .ok_or_else(|| ParseError::internal_error("DEFAULT without an expression"))?;
            Ok(PgDomainElement::Default {
                expression: crate::policy_condition::deparse_expr(expression)?,
            })
        }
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

/// Port of `TypeNameToString`: the name parts joined with dots, and `[]` for an array.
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

/// Reads the text of a domain's CHECK constraint. Fails with PostgreSQL's error for a
/// column other than `VALUE`, a subquery or a parameter. `VALUE` becomes `Id("value")`.
pub fn domain_check(condition: &str) -> Result<ast::Expr, ParseError> {
    domain_expression(condition, "check constraint", refusal_of_check_column)
}

/// Reads the text of a domain's DEFAULT. Fails with PostgreSQL's error for a column, a
/// subquery or a parameter.
pub fn domain_default(expression: &str) -> Result<ast::Expr, ParseError> {
    domain_expression(expression, "DEFAULT expression", |_| {
        Some(column_in_default())
    })
}

/// PostgreSQL's error for a column in a DEFAULT, of a domain or of a column.
pub(crate) fn column_in_default() -> ParseError {
    ParseError::sqlstate(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        "cannot use column reference in DEFAULT expression",
    )
}

/// Reads the text of an expression of a domain. `place` names the expression in PostgreSQL's
/// errors, and `refusal_of_column` gives the error for a column that it cannot have.
fn domain_expression(
    text: &str,
    place: &str,
    refusal_of_column: fn(&pg_query::protobuf::ColumnRef) -> Option<ParseError>,
) -> Result<ast::Expr, ParseError> {
    let sql = format!("SELECT {text}");
    let parse_result = crate::parse(&sql)?;
    let mut select = match parse_result.protobuf.stmts.as_slice() {
        [statement] => match statement.stmt.as_ref().and_then(|stmt| stmt.node.as_ref()) {
            Some(Node::SelectStmt(select)) => select.clone(),
            _ => {
                return Err(ParseError::internal_error(
                    "a domain CHECK or DEFAULT is not an expression",
                ))
            }
        },
        _ => {
            return Err(ParseError::internal_error(
                "a domain CHECK or DEFAULT is not an expression",
            ))
        }
    };
    for target in &mut select.target_list {
        refuse_outside_query(target, place, refusal_of_column)?;
    }
    crate::translator::PostgreSQLTranslator::new().translate_function_body(&sql)
}

/// Fails with the error of parse_expr.c or parse_agg.c for a subquery, a parameter or a window
/// function in `expression`, and with `refusal_of_column` for a column. `place` names the
/// expression in the errors.
pub(crate) fn refuse_outside_query(
    expression: &mut pg_query::protobuf::Node,
    place: &str,
    refusal_of_column: fn(&pg_query::protobuf::ColumnRef) -> Option<ParseError>,
) -> Result<(), ParseError> {
    let mut refusal = None;
    crate::policy_condition::for_each_node(expression, &mut |node| {
        if refusal.is_none() {
            refusal = match node {
                Node::ColumnRef(column) => refusal_of_column(column),
                Node::SubLink(_) => Some(ParseError::sqlstate(
                    ERRCODE_FEATURE_NOT_SUPPORTED,
                    format!("cannot use subquery in {place}"),
                )),
                Node::ParamRef(param) => Some(ParseError::sqlstate(
                    ERRCODE_UNDEFINED_PARAMETER,
                    format!("there is no parameter ${}", param.number),
                )),
                Node::FuncCall(call) if call.over.is_some() => Some(ParseError::sqlstate(
                    ERRCODE_WINDOWING_ERROR,
                    format!("window functions are not allowed in {place}s"),
                )),
                _ => None,
            };
        }
    })?;
    refusal.map_or(Ok(()), Err)
}

/// PostgreSQL's error for `column` in a domain's CHECK constraint, which has no table.
fn refusal_of_check_column(column: &pg_query::protobuf::ColumnRef) -> Option<ParseError> {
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

/// Which ALTER TYPE form on an enum a statement is.
struct AlterEnumForm {
    /// RENAME VALUE, not ADD VALUE.
    renames: bool,
    /// ADD VALUE with BEFORE or AFTER.
    has_neighbor: bool,
}

/// The ALTER TYPE form, read from the tokens. pg_query's protobuf gives NULL and empty
/// labels both as "", and an empty label is valid, so the parse tree cannot tell.
fn alter_enum_form(sql: &str) -> Result<AlterEnumForm, ParseError> {
    use pg_query::protobuf::Token;

    let scanned = pg_query::scan(sql).map_err(|error| ParseError::PgQuery(error.into()))?;
    let tokens: Vec<Token> = scanned
        .tokens
        .iter()
        .map(|token| token.token())
        .filter(|token| !matches!(token, Token::SqlComment | Token::CComment))
        .collect();
    // A type name can be a keyword such as `rename` or `before`, but VALUE never follows it,
    // and no keyword follows the first label.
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

/// A type name from a list of names: the type, or the schema and the type.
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
            crate::errcodes::ERRCODE_FEATURE_NOT_SUPPORTED,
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

    fn parse_type_statement(sql: &str) -> Result<PgTypeStmt, ParseError> {
        type_statement_of(sql, &crate::parse(sql)?)
    }

    #[test]
    fn create_composite_type_is_read_from_its_text() {
        let PgTypeStmt::CreateComposite { name, fields } =
            parse_type_statement("CREATE TYPE s.pair AS (a int, b text[], \"C\" numeric(5,2))")
                .unwrap()
        else {
            panic!("not a composite type");
        };
        assert_eq!(
            name,
            PgTypeName {
                schema: Some("s".into()),
                name: "pair".into()
            }
        );
        let fields: Vec<(&str, &str, u32)> = fields
            .iter()
            .map(|field| {
                (
                    field.name.as_str(),
                    field.ty.name.as_str(),
                    field.ty.array_dimensions,
                )
            })
            .collect();
        assert_eq!(
            fields,
            [("a", "int4", 0), ("b", "text", 1), ("C", "numeric", 0)]
        );
        let PgTypeStmt::CreateComposite { fields, .. } =
            parse_type_statement("CREATE TYPE nothing AS ()").unwrap()
        else {
            panic!("not a composite type");
        };
        assert!(fields.is_empty());
    }

    #[test]
    fn a_composite_type_field_keeps_the_number_of_array_bounds() {
        let PgTypeStmt::CreateComposite { fields, .. } =
            parse_type_statement("CREATE TYPE pair AS (a int[][], b int[3][4], c int)").unwrap()
        else {
            panic!("not a composite type");
        };
        let dimensions: Vec<u32> = fields
            .iter()
            .map(|field| field.ty.array_dimensions)
            .collect();
        assert_eq!(dimensions, [2, 2, 0]);
    }

    #[test]
    fn a_composite_type_in_another_database_is_refused() {
        let error = parse_type_statement("CREATE TYPE otherdb.s.pair AS (a int)").unwrap_err();
        assert!(matches!(
            error,
            ParseError::Sqlstate {
                sqlstate: ERRCODE_FEATURE_NOT_SUPPORTED,
                ..
            }
        ));
    }

    #[test]
    fn a_composite_type_field_with_a_collation_is_refused() {
        let error = parse_type_statement("CREATE TYPE pair AS (a text COLLATE \"C\")").unwrap_err();
        assert!(matches!(
            error,
            ParseError::Sqlstate {
                sqlstate: ERRCODE_FEATURE_NOT_SUPPORTED,
                ..
            }
        ));
    }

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
                    ast::Type {
                        namespace: None,
                        name: "mood".into(),
                        size: None,
                        array_dimensions: 0,
                    },
                    ast::Type {
                        namespace: Some("s".into()),
                        name: "other".into(),
                        size: None,
                        array_dimensions: 0,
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
        // PostgreSQL prints the grammar's name of the type.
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
                PgDomainElement::Default {
                    expression: "'a'".into()
                },
                PgDomainElement::Refused {
                    sqlstate: crate::errcodes::ERRCODE_SYNTAX_ERROR,
                    message: "unique constraints not possible for domains",
                },
            ]
        );
        assert!(matches!(
            parse_type_statement("DROP DOMAIN d").unwrap(),
            PgTypeStmt::DropType { domain: true, .. }
        ));
        let PgTypeStmt::DropType { names, .. } =
            parse_type_statement("DROP TYPE s.mood[3][], mood(5)").unwrap()
        else {
            panic!("DROP TYPE is a type statement");
        };
        assert_eq!(
            names
                .iter()
                .map(|name| (name.array_dimensions, name.size.is_some()))
                .collect::<Vec<_>>(),
            [(1, false), (0, true)]
        );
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
