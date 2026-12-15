//! PostgreSQL's text of a row-level security condition, a CHECK condition
//! or a column default, as `pg_get_expr` prints it for `pg_policy.polqual`,
//! `pg_policies.qual`, `pg_constraint.conbin` and `pg_attrdef.adbin`.
//!
//! The catalog stores what the engine compiled the condition into, so this
//! turns the engine's forms back into PostgreSQL's: `LIKE 'a%'` and `GLOB 'a*'` are printed
//! as `~~ 'a%'::text`, `CAST (1 AS boolean)` as `true`. PostgreSQL prints the
//! condition after resolving types, with every operator in parentheses and
//! the casts PostgreSQL adds where types meet, such as `'x'::text`,
//! `(v)::text` for a `varchar` column and `(1)::numeric` for a `numeric`
//! one, so the printer follows the types of the table's columns. A form it
//! does not know how to print as PostgreSQL does gives None.

use turso_core::ast;
use turso_core::schema::BTreeTable;
use turso_core::Connection;
use turso_core::{walk_expr_mut, WalkControl};
use turso_pg_parser::quote_identifier;
use turso_pg_parser::role_keyword::RoleKeyword;

use crate::catalog::{pg_type_oid, regclass_text};
use crate::functions::quote_literal;
use crate::pg_type::{parse_regclass, regtype_text, RegClassInput};
use turso_pg_parser::RegKind;

/// PostgreSQL's text of `condition`, a condition on the columns of `table`,
/// or None when it has a form this module does not print.
pub(crate) fn condition_text(
    conn: &Connection,
    condition: &ast::Expr,
    table: &BTreeTable,
) -> Option<String> {
    let condition = name_reg_constants(conn, condition);
    let printed = Printer { conn, table }.expr(&condition)?;
    Some(printed.typed_text(None))
}

/// PostgreSQL's text of `default`, the default or generation expression of
/// a column of `table` declared with the type `declared_type`, or None when
/// it has a form this module does not print. PostgreSQL does not print the
/// cast of the whole expression to the column's type, so `7` stays `7` in a
/// `bigint` column, but a quoted literal takes the column's type.
pub(crate) fn default_text(
    conn: &Connection,
    default: &ast::Expr,
    table: &BTreeTable,
    declared_type: &str,
) -> Option<String> {
    if let Some(kind) = reg_kind(declared_type) {
        if let ast::Expr::Literal(ast::Literal::String(quoted)) = default {
            let oid = unquote(quoted)?.parse().ok()?;
            return Some(format!(
                "{}::{}",
                quote_literal(&reg_constant_text(conn, kind, oid)),
                kind.type_name()
            ));
        }
    }
    let default = name_reg_constants(conn, default);
    let printed = Printer { conn, table }.expr(&default)?;
    if printed.ty != PgType::UnknownLiteral {
        return Some(printed.text);
    }
    let type_name = match PgType::of_column(declared_type) {
        PgType::Text => "text".to_string(),
        PgType::Varchar => "character varying".to_string(),
        _ => enum_type_name(conn, declared_type)?,
    };
    Some(format!("{}::{type_name}", printed.text))
}

/// The name that PostgreSQL prints for the enum type `declared_type`, or
/// None when `declared_type` is not an enum.
fn enum_type_name(conn: &Connection, declared_type: &str) -> Option<String> {
    let schema = conn.current_schema();
    let type_def = schema.get_type_def_unchecked(declared_type)?;
    type_def.enum_values()?;
    crate::catalog::custom_type_name(conn, crate::catalog::user_type_oid(type_def.stored_name()))
}

/// FIXME(pg-catalog): This recomputes the PostgreSQL type of each printed expression by hand: it hand-codes the implicit pg_cast entries among smallint, integer, bigint and numeric (`number_rank`), and finds a boolean constant by the shape `CAST(1 AS boolean)` that the translator lowers `true` to. The typed expression tree of the binder, with its implicit casts from pg_cast, replaces this.
/// The types that decide how PostgreSQL prints an expression.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PgType {
    Boolean,
    Smallint,
    Integer,
    Bigint,
    Numeric,
    Text,
    Varchar,
    /// The type of `current_user` and the other role keywords.
    Name,
    /// A quoted literal that has no type until it meets another operand.
    UnknownLiteral,
    Other,
}

impl PgType {
    fn of_column(declared: &str) -> Self {
        // tursopg shows a `char` column as `varchar`, but PostgreSQL
        // compares it as `bpchar`, which this module does not print.
        let base = declared.split('(').next().unwrap_or("").trim();
        if matches!(
            base.to_ascii_uppercase().as_str(),
            "CHAR" | "NCHAR" | "CHARACTER"
        ) {
            return Self::Other;
        }
        Self::of_oid(pg_type_oid(declared).and_then(|oid| u32::try_from(oid).ok()))
    }

    fn of_oid(oid: Option<u32>) -> Self {
        match oid {
            Some(16) => Self::Boolean,
            Some(21) => Self::Smallint,
            Some(23) => Self::Integer,
            Some(20) => Self::Bigint,
            Some(1700) => Self::Numeric,
            Some(25) => Self::Text,
            Some(1043) => Self::Varchar,
            _ => Self::Other,
        }
    }

    /// The place of a number type in PostgreSQL's implicit casts: a value
    /// is cast to a type further along, never back.
    fn number_rank(self) -> Option<u8> {
        match self {
            Self::Smallint => Some(0),
            Self::Integer => Some(1),
            Self::Bigint => Some(2),
            Self::Numeric => Some(3),
            _ => None,
        }
    }

    fn is_integer(self) -> bool {
        self.number_rank().is_some_and(|rank| rank <= 2)
    }

    fn is_string(self) -> bool {
        matches!(
            self,
            Self::Text | Self::Varchar | Self::Name | Self::UnknownLiteral
        )
    }

    /// The name PostgreSQL prints in a cast to the type.
    fn cast_name(self) -> &'static str {
        match self {
            Self::Smallint => "smallint",
            Self::Integer => "integer",
            Self::Bigint => "bigint",
            Self::Numeric => "numeric",
            _ => unreachable!("only number types are cast to"),
        }
    }

    /// The type of the two number types PostgreSQL casts both to.
    fn wider_number(self, other: Self) -> Option<Self> {
        let rank = self.number_rank()?.max(other.number_rank()?);
        Some(if self.number_rank() == Some(rank) {
            self
        } else {
            other
        })
    }
}

/// An expression as PostgreSQL prints it, and its type.
struct Printed {
    text: String,
    ty: PgType,
    /// Whether the expression is a constant, such as `1`, `-1` or `'x'`.
    constant: bool,
}

impl Printed {
    fn new(text: impl Into<String>, ty: PgType) -> Self {
        Self {
            text: text.into(),
            ty,
            constant: false,
        }
    }

    fn constant(text: impl Into<String>, ty: PgType) -> Self {
        Self {
            constant: true,
            ..Self::new(text, ty)
        }
    }

    /// The text of the number cast to the number type `ty`, as PostgreSQL
    /// prints an implicit cast: `(1)::numeric`, `(id)::bigint`.
    fn cast_text(&self, ty: PgType) -> String {
        if self.ty == ty {
            self.text.clone()
        } else {
            format!("({})::{}", self.text, ty.cast_name())
        }
    }

    /// The text where the expression meets an operand of type `other`: a
    /// quoted literal takes that type, `text` when there is none, and a
    /// `varchar` column is compared as `text`.
    fn typed_text(&self, other: Option<PgType>) -> String {
        match self.ty {
            PgType::UnknownLiteral => {
                let label = match other {
                    Some(PgType::Name) => "name",
                    _ => "text",
                };
                format!("{}::{label}", self.text)
            }
            PgType::Varchar if other.is_some() => format!("({})::text", self.text),
            _ => self.text.clone(),
        }
    }
}

/// The texts of two operands of a comparison or an arithmetic operator,
/// with the casts PostgreSQL adds, and the type both are compared or
/// computed as. Integer types meet without casts; otherwise the narrower
/// number type is cast to the wider one, such as `(id)::numeric`. None
/// when PostgreSQL would cast in a way this module does not print.
fn operands(lhs: &Printed, rhs: &Printed) -> Option<(String, String, PgType)> {
    if let Some(wider) = lhs.ty.wider_number(rhs.ty) {
        if lhs.ty.is_integer() && rhs.ty.is_integer() {
            return Some((lhs.text.clone(), rhs.text.clone(), wider));
        }
        return Some((lhs.cast_text(wider), rhs.cast_text(wider), wider));
    }
    let both_strings = lhs.ty.is_string() && rhs.ty.is_string();
    let both_literals = lhs.ty == PgType::UnknownLiteral && rhs.ty == PgType::UnknownLiteral;
    if both_strings && !both_literals {
        return Some((
            lhs.typed_text(Some(rhs.ty)),
            rhs.typed_text(Some(lhs.ty)),
            PgType::Text,
        ));
    }
    if lhs.ty == PgType::Boolean && rhs.ty == PgType::Boolean {
        return Some((lhs.text.clone(), rhs.text.clone(), PgType::Boolean));
    }
    None
}

const REGCLASS_OID: u32 = 2205;

/// The row of `pg_proc` of the built-in function `name` called with
/// `argument_count` arguments, when that is the only row and it has a regclass
/// parameter.
// FIXME(pg-catalog): PostgreSQL chooses the row of an overloaded function by
// the types of the arguments. Here a function with more than one row of that
// name and argument count is not found.
fn regclass_function(
    name: &str,
    argument_count: usize,
) -> Option<&'static turso_pg_catalog::PgProc> {
    let mut rows = turso_pg_catalog::PG_PROC.iter().filter(|row| {
        row.pronamespace == crate::procs::PG_CATALOG
            && row.proargtypes.len() == argument_count
            && row.proname.eq_ignore_ascii_case(name)
    });
    let row = rows.next()?;
    (rows.next().is_none() && row.proargtypes.contains(&REGCLASS_OID)).then_some(row)
}

/// The oids of the relations that `expr` names with a regclass constant or
/// passes to a regclass parameter, in the order of the references, as
/// PostgreSQL records the dependencies of a stored expression.
pub(crate) fn relations_referenced(conn: &Connection, expr: &ast::Expr) -> Vec<i64> {
    let mut oids = Vec::new();
    turso_core::walk_expr(expr, &mut |expr| {
        match expr {
            ast::Expr::FunctionCall { name, args, .. } => {
                let row = name
                    .unqualified()
                    .and_then(|name| regclass_function(name, args.len()));
                if let Some(row) = row {
                    for (arg, &parameter) in args.iter().zip(row.proargtypes) {
                        if parameter == REGCLASS_OID {
                            oids.extend(regclass_argument(conn, arg));
                        }
                    }
                }
            }
            ast::Expr::Cast { .. } => oids.extend(regclass_argument(conn, expr)),
            _ => {}
        }
        Ok(WalkControl::Continue)
    })
    .expect("collecting relations does not fail");
    let mut seen = std::collections::HashSet::new();
    oids.retain(|oid| seen.insert(*oid));
    oids
}

/// The oid of the relation that `arg` names, a string literal or one that is
/// cast to regclass.
// FIXME(pg-catalog): The typer does not type the arguments of a call, so this
// finds a regclass argument by its form. A typed argument that holds the
// oid would replace it.
fn regclass_argument(conn: &Connection, arg: &ast::Expr) -> Option<i64> {
    let name = match arg {
        ast::Expr::Cast {
            expr,
            type_name: Some(type_name),
        } if reg_kind(&type_name.name) == Some(RegKind::Class) => expr.as_ref(),
        ast::Expr::Cast { .. } => return None,
        name => name,
    };
    let ast::Expr::Literal(ast::Literal::String(quoted)) = name else {
        return None;
    };
    relation_oid(conn, &unquote(quoted)?)
}

/// The oid of the relation that the stored text `name` names: an oid, a
/// mangled name, or a name qualified with a schema.
fn relation_oid(conn: &Connection, name: &str) -> Option<i64> {
    let (schema, name) = match parse_regclass(name).ok()? {
        RegClassInput::Oid(oid) => return Some(oid),
        RegClassInput::Name { schema, name } => (schema, name),
    };
    let (namespace, bare) = match schema {
        Some(schema) => (conn.qualifier(&schema)?.target.id, name.as_str()),
        None if turso_core::namespace::has_mangled_prefix(&name) => {
            turso_core::namespace::demangle_name(true, &name)
        }
        None => return None,
    };
    crate::catalog::stored_relation_oid(&conn.current_schema(), namespace, bare)
}

/// The reg type that `type_name` names, when it is regclass or regtype.
fn reg_kind(type_name: &str) -> Option<RegKind> {
    [RegKind::Class, RegKind::Type]
        .into_iter()
        .find(|kind| type_name.eq_ignore_ascii_case(kind.type_name()))
}

/// The name that PostgreSQL prints for the oid `oid` of a reg type of `kind`.
fn reg_constant_text(conn: &Connection, kind: RegKind, oid: i64) -> String {
    match kind {
        RegKind::Class => regclass_text(conn, oid),
        RegKind::Type => regtype_text(conn, oid),
    }
}

/// `expr` with each regclass or regtype constant written as the name of its
/// relation or type. A statement stores such a constant as the oid, which
/// PostgreSQL prints as the name, in the form the search path of the session
/// finds it by.
pub(crate) fn name_reg_constants(conn: &Connection, expr: &ast::Expr) -> ast::Expr {
    let mut expr = expr.clone();
    walk_expr_mut(&mut expr, &mut |expr| {
        if let ast::Expr::Cast {
            expr: operand,
            type_name: Some(type_name),
        } = expr
        {
            if let Some(kind) = reg_kind(&type_name.name) {
                if let ast::Expr::Literal(ast::Literal::String(quoted)) = operand.as_mut() {
                    if let Some(oid) = unquote(quoted).and_then(|text| text.parse().ok()) {
                        let name = reg_constant_text(conn, kind, oid);
                        *quoted = format!("'{}'", name.replace('\'', "''"));
                    }
                }
            }
        }
        Ok(WalkControl::Continue)
    })
    .expect("naming reg constants does not fail");
    expr
}

struct Printer<'a> {
    conn: &'a Connection,
    table: &'a BTreeTable,
}

impl Printer<'_> {
    fn expr(&self, expr: &ast::Expr) -> Option<Printed> {
        match expr {
            ast::Expr::Parenthesized(inner) => match inner.as_slice() {
                [inner] => self.expr(inner),
                _ => None,
            },
            ast::Expr::Id(name) | ast::Expr::Qualified(_, name) => self.column(name),
            ast::Expr::Literal(literal) => literal_text(literal),
            ast::Expr::Cast {
                expr,
                type_name: Some(type_name),
            } if reg_kind(&type_name.name).is_some() => match expr.as_ref() {
                ast::Expr::Literal(literal @ ast::Literal::String(_)) => Some(Printed::new(
                    format!(
                        "{}::{}",
                        literal_text(literal)?.text,
                        reg_kind(&type_name.name)?.type_name()
                    ),
                    PgType::Other,
                )),
                _ => None,
            },
            ast::Expr::Cast {
                expr,
                type_name: Some(type_name),
            } if type_name.name.eq_ignore_ascii_case("numeric") => match expr.as_ref() {
                ast::Expr::Literal(ast::Literal::String(quoted)) => {
                    let text = unquote(quoted)?;
                    match text.strip_prefix('-') {
                        Some(positive) => signed_number_text(true, positive),
                        None => signed_number_text(false, &text),
                    }
                }
                _ => None,
            },
            ast::Expr::Cast {
                expr,
                type_name: Some(type_name),
            } if type_name.name.eq_ignore_ascii_case("boolean") => match expr.as_ref() {
                ast::Expr::Literal(ast::Literal::Numeric(value)) if value == "1" => {
                    Some(Printed::new("true", PgType::Boolean))
                }
                ast::Expr::Literal(ast::Literal::Numeric(value)) if value == "0" => {
                    Some(Printed::new("false", PgType::Boolean))
                }
                _ => None,
            },
            ast::Expr::Unary(ast::UnaryOperator::Not, operand) => {
                let operand = self.expr(operand)?;
                Some(Printed::new(
                    format!("(NOT {})", operand.typed_text(None)),
                    PgType::Boolean,
                ))
            }
            ast::Expr::Unary(ast::UnaryOperator::Negative, operand) => match operand.as_ref() {
                ast::Expr::Literal(ast::Literal::Numeric(value)) => signed_number_text(true, value),
                _ => {
                    let operand = self.expr(operand)?;
                    if !operand.ty.is_integer() && operand.ty != PgType::Numeric {
                        return None;
                    }
                    Some(Printed::new(format!("(- {})", operand.text), operand.ty))
                }
            },
            ast::Expr::Binary(_, ast::Operator::And | ast::Operator::Or, _) => self.bool_expr(expr),
            ast::Expr::Binary(lhs, operator, rhs) => self.operator(lhs, *operator, rhs),
            ast::Expr::IsNull(operand) => self.null_test(operand, "IS NULL"),
            ast::Expr::NotNull(operand) => self.null_test(operand, "IS NOT NULL"),
            ast::Expr::InList { lhs, not, rhs } => self.in_list(lhs, *not, rhs),
            ast::Expr::Between {
                lhs,
                not,
                start,
                end,
            } => self.between(lhs, *not, start, end),
            ast::Expr::Like {
                lhs,
                not,
                op: ast::LikeOperator::Like,
                rhs,
                escape: None,
            } => self.like(lhs, *not, rhs),
            ast::Expr::Like {
                lhs,
                not,
                op: ast::LikeOperator::Glob,
                rhs,
                escape: None,
            } => self.glob(lhs, *not, rhs),
            ast::Expr::FunctionCall {
                name,
                distinctness: None,
                args,
                order_by,
                within_group,
                filter_over,
                schema_expr: _,
            } if order_by.is_empty()
                && within_group.is_empty()
                && filter_over.filter_clause.is_none()
                && filter_over.over_clause.is_none() =>
            {
                self.function_call(name, args)
            }
            ast::Expr::Subquery(select) => self.scalar_subquery(select),
            ast::Expr::Collate(operand, collation) => self.collate(operand, collation),
            _ => None,
        }
    }

    /// The translator compiles PostgreSQL's binary collations to `BINARY`,
    /// which PostgreSQL calls `"C"`. PostgreSQL makes the operand `text`
    /// before applying the collation: a quoted literal is printed as
    /// `'a'::text`, and a `varchar` column as `(code)::text`.
    fn collate(&self, operand: &ast::Expr, collation: &ast::Name) -> Option<Printed> {
        if !collation.as_str().eq_ignore_ascii_case("binary") {
            return None;
        }
        let operand = self.expr(operand)?;
        let text = match operand.ty {
            PgType::UnknownLiteral | PgType::Varchar => operand.typed_text(Some(PgType::Text)),
            PgType::Text => operand.text,
            _ => return None,
        };
        Some(Printed::new(
            format!("({text} COLLATE \"C\")"),
            PgType::Text,
        ))
    }

    fn column(&self, name: &ast::Name) -> Option<Printed> {
        let (_, column) = self.table.get_column(name.as_str())?;
        Some(Printed::new(
            quote_identifier(name.as_str()),
            PgType::of_column(&column.ty_str),
        ))
    }

    /// AND and OR, with the conditions of a chain of the same operator in
    /// one list, as PostgreSQL's parser builds them: `a AND b AND c` is one
    /// AND of three conditions, while `a AND (b AND c)` keeps the inner one.
    fn bool_expr(&self, expr: &ast::Expr) -> Option<Printed> {
        let ast::Expr::Binary(_, operator, _) = expr else {
            unreachable!("the caller passes an AND or an OR");
        };
        let keyword = if *operator == ast::Operator::And {
            " AND "
        } else {
            " OR "
        };
        let mut operands = Vec::new();
        let mut left = expr;
        while let ast::Expr::Binary(lhs, op, rhs) = unparenthesized(left) {
            if op != operator {
                break;
            }
            operands.push(rhs.as_ref());
            left = lhs;
        }
        operands.push(left);
        operands.reverse();
        let texts = operands
            .into_iter()
            .map(|operand| Some(self.expr(operand)?.typed_text(None)))
            .collect::<Option<Vec<_>>>()?;
        Some(Printed::new(
            format!("({})", texts.join(keyword)),
            PgType::Boolean,
        ))
    }

    fn operator(
        &self,
        lhs: &ast::Expr,
        operator: ast::Operator,
        rhs: &ast::Expr,
    ) -> Option<Printed> {
        let (symbol, is_comparison) = match operator {
            ast::Operator::Equals => ("=", true),
            ast::Operator::NotEquals => ("<>", true),
            ast::Operator::Less => ("<", true),
            ast::Operator::LessEquals => ("<=", true),
            ast::Operator::Greater => (">", true),
            ast::Operator::GreaterEquals => (">=", true),
            ast::Operator::Add => ("+", false),
            ast::Operator::Subtract => ("-", false),
            ast::Operator::Multiply => ("*", false),
            ast::Operator::Divide => ("/", false),
            ast::Operator::Modulus => ("%", false),
            _ => return None,
        };
        let lhs = self.expr(lhs)?;
        let rhs = self.expr(rhs)?;
        let (lhs_text, rhs_text, operand_type) = operands(&lhs, &rhs)?;
        let ty = if is_comparison {
            PgType::Boolean
        } else if operand_type.number_rank().is_some() {
            operand_type
        } else {
            return None;
        };
        Some(Printed::new(
            format!("({lhs_text} {symbol} {rhs_text})"),
            ty,
        ))
    }

    fn null_test(&self, operand: &ast::Expr, test: &str) -> Option<Printed> {
        let operand = self.expr(operand)?;
        Some(Printed::new(
            format!("({} {test})", operand.typed_text(None)),
            PgType::Boolean,
        ))
    }

    /// `x IN (a)` is `x = a` in PostgreSQL, and `x IN (a, b)` of constants
    /// is `x = ANY (ARRAY[a, b])`, with the elements cast to the widest type
    /// of `x` and the elements; NOT IN is `<>`, and `<> ALL`.
    fn in_list(&self, lhs: &ast::Expr, not: bool, list: &[Box<ast::Expr>]) -> Option<Printed> {
        let symbol = if not { "<>" } else { "=" };
        let lhs = self.expr(lhs)?;
        let elements = list
            .iter()
            .map(|element| self.expr(element))
            .collect::<Option<Vec<_>>>()?;
        if let [element] = elements.as_slice() {
            let (lhs_text, element_text, _) = operands(&lhs, element)?;
            return Some(Printed::new(
                format!("({lhs_text} {symbol} {element_text})"),
                PgType::Boolean,
            ));
        }
        // PostgreSQL compares with each element that is not a constant on
        // its own, which this module does not print.
        if elements.is_empty() || elements.iter().any(|element| !element.constant) {
            return None;
        }
        let quantifier = if not { "ALL" } else { "ANY" };
        let (lhs_text, element_texts): (String, Vec<String>) = if lhs.ty == PgType::Text {
            if elements.iter().any(|element| !element.ty.is_string()) {
                return None;
            }
            let texts = elements
                .iter()
                .map(|element| element.typed_text(Some(PgType::Text)))
                .collect();
            (lhs.text, texts)
        } else {
            let mut wider = lhs.ty;
            for element in &elements {
                wider = wider.wider_number(element.ty)?;
            }
            let lhs_text = if lhs.ty.is_integer() && wider.is_integer() {
                lhs.text
            } else {
                lhs.cast_text(wider)
            };
            let texts = elements
                .iter()
                .map(|element| element.cast_text(wider))
                .collect();
            (lhs_text, texts)
        };
        Some(Printed::new(
            format!(
                "({lhs_text} {symbol} {quantifier} (ARRAY[{}]))",
                element_texts.join(", ")
            ),
            PgType::Boolean,
        ))
    }

    /// `x BETWEEN a AND b` is `x >= a AND x <= b` in PostgreSQL, and NOT
    /// BETWEEN is `x < a OR x > b`.
    fn between(
        &self,
        lhs: &ast::Expr,
        not: bool,
        start: &ast::Expr,
        end: &ast::Expr,
    ) -> Option<Printed> {
        let (low, high, keyword) = if not {
            (ast::Operator::Less, ast::Operator::Greater, "OR")
        } else {
            (
                ast::Operator::GreaterEquals,
                ast::Operator::LessEquals,
                "AND",
            )
        };
        let low = self.operator(lhs, low, start)?;
        let high = self.operator(lhs, high, end)?;
        Some(Printed::new(
            format!("({} {keyword} {})", low.text, high.text),
            PgType::Boolean,
        ))
    }

    /// A LIKE with a literal pattern, which PostgreSQL prints as `~~`.
    fn like(&self, lhs: &ast::Expr, not: bool, pattern: &ast::Expr) -> Option<Printed> {
        let ast::Expr::Literal(ast::Literal::String(pattern)) = pattern else {
            return None;
        };
        self.like_text(lhs, not, &unquote(pattern)?)
    }

    /// A GLOB, which an index holds in place of a LIKE with a literal pattern,
    /// and which a database from before LIKE stopped being lowered to GLOB
    /// holds in a policy, a CHECK or a default. The `%` and `_` of the LIKE
    /// are `*` and `?`.
    fn glob(&self, lhs: &ast::Expr, not: bool, pattern: &ast::Expr) -> Option<Printed> {
        let ast::Expr::Literal(ast::Literal::String(pattern)) = pattern else {
            return None;
        };
        let glob = unquote(pattern)?;
        if glob.contains(['%', '_', '[', ']', '\\']) {
            return None;
        }
        self.like_text(lhs, not, &glob.replace('*', "%").replace('?', "_"))
    }

    fn like_text(&self, lhs: &ast::Expr, not: bool, like_pattern: &str) -> Option<Printed> {
        let lhs = self.expr(lhs)?;
        if !matches!(lhs.ty, PgType::Text | PgType::Varchar) {
            return None;
        }
        let pattern = Printed::new(quote_literal(like_pattern), PgType::UnknownLiteral);
        let symbol = if not { "!~~" } else { "~~" };
        Some(Printed::new(
            format!(
                "({} {symbol} {})",
                lhs.typed_text(Some(PgType::Text)),
                pattern.typed_text(Some(PgType::Text))
            ),
            PgType::Boolean,
        ))
    }

    /// A function that a user defined, a function of a schema that tursopg
    /// has built in, or one of the functions whose argument types this module
    /// knows. PostgreSQL casts the arguments of other functions to their
    /// parameter types, which are not known here.
    fn function_call(&self, name: &ast::FunctionName, args: &[Box<ast::Expr>]) -> Option<Printed> {
        if let Some(function) = crate::sql_functions::printed_call(self.conn, name, args.len()) {
            return self.sql_function_call(&function, args);
        }
        let Some(name) = name.unqualified() else {
            // A function of a schema that tursopg has built in, such as
            // auth.uid(). A call without arguments has no argument to cast.
            return args.is_empty().then(|| {
                Printed::new(
                    format!(
                        "{}.{}()",
                        quote_identifier(name.namespace().expect("the name has a schema")),
                        quote_identifier(name.name.as_str())
                    ),
                    PgType::Other,
                )
            });
        };
        if let Some(function) = regclass_function(name, args.len()) {
            return self.regclass_call(function, args);
        }
        let args = args
            .iter()
            .map(|arg| self.expr(arg))
            .collect::<Option<Vec<_>>>()?;
        let name = name.to_ascii_lowercase();
        if name == "coalesce" {
            return coalesce(&args);
        }
        let [arg] = args.as_slice() else {
            return None;
        };
        let (arg_text, ty) = match (name.as_str(), arg.ty) {
            ("lower" | "upper", PgType::Text | PgType::Varchar) => {
                (arg.typed_text(Some(PgType::Text)), PgType::Text)
            }
            ("length", PgType::Text | PgType::Varchar) => {
                (arg.typed_text(Some(PgType::Text)), PgType::Integer)
            }
            ("abs", ty) if ty.number_rank().is_some() => (arg.text.clone(), ty),
            _ => return None,
        };
        Some(Printed::new(format!("{name}({arg_text})"), ty))
    }

    /// A call of a built-in function that has a regclass parameter, such as
    /// `nextval('schema.sequence'::regclass)`: PostgreSQL prints the argument
    /// of that parameter as the name of the relation, and an argument of
    /// another number type cast to the type of its parameter.
    fn regclass_call(
        &self,
        function: &turso_pg_catalog::PgProc,
        args: &[Box<ast::Expr>],
    ) -> Option<Printed> {
        let args = args
            .iter()
            .zip(function.proargtypes)
            .map(|(arg, &parameter)| {
                if parameter == REGCLASS_OID {
                    return match arg.as_ref() {
                        ast::Expr::Cast { .. } => Some(self.expr(arg)?.text),
                        _ => {
                            let oid = regclass_argument(self.conn, arg)?;
                            Some(format!(
                                "{}::regclass",
                                quote_literal(&regclass_text(self.conn, oid))
                            ))
                        }
                    };
                }
                let arg = self.expr(arg)?;
                let parameter = PgType::of_oid(Some(parameter));
                match (arg.ty.number_rank(), parameter.number_rank()) {
                    (Some(_), Some(_)) => Some(arg.cast_text(parameter)),
                    _ if arg.ty == parameter && arg.ty != PgType::Other => Some(arg.text),
                    _ => None,
                }
            })
            .collect::<Option<Vec<_>>>()?;
        Some(Printed::new(
            format!("{}({})", function.proname, args.join(", ")),
            PgType::of_oid(Some(function.prorettype)),
        ))
    }

    /// A call of `function` when each argument has the type of its
    /// parameter, or is a quoted literal for a `text` parameter.
    // FIXME(pg-catalog): PostgreSQL prints the cast of an argument to the
    // type of its parameter, such as `f((a)::bigint)`, from the cast that
    // pg_cast has for the two types. A lookup there, with the oids of the
    // types, would print the calls that this refuses.
    fn sql_function_call(
        &self,
        function: &crate::sql_functions::PrintedCall,
        args: &[Box<ast::Expr>],
    ) -> Option<Printed> {
        let args = args
            .iter()
            .zip(&function.parameter_types)
            .map(|(arg, parameter_type)| {
                let arg = self.expr(arg)?;
                match (arg.ty, PgType::of_column(parameter_type)) {
                    (PgType::UnknownLiteral, PgType::Text) => Some(arg.typed_text(None)),
                    (PgType::UnknownLiteral | PgType::Other, _) => None,
                    (ty, parameter) if ty == parameter => Some(arg.text),
                    _ => None,
                }
            })
            .collect::<Option<Vec<_>>>()?;
        Some(Printed::new(
            format!("{}({})", function.name, args.join(", ")),
            PgType::of_column(&function.return_type),
        ))
    }

    /// A subquery without FROM that computes one value, such as `(SELECT
    /// current_user)`, which PostgreSQL prints as `( SELECT CURRENT_USER AS
    /// "current_user")`.
    fn scalar_subquery(&self, select: &ast::Select) -> Option<Printed> {
        if select.with.is_some()
            || !select.order_by.is_empty()
            || select.limit.is_some()
            || !select.body.compounds.is_empty()
        {
            return None;
        }
        let ast::OneSelect::Select {
            distinctness: None,
            columns,
            from: None,
            where_clause: None,
            group_by: None,
            window_clause,
        } = &select.body.select
        else {
            return None;
        };
        let ([ast::ResultColumn::Expr(expr, alias)], true) =
            (columns.as_slice(), window_clause.is_empty())
        else {
            return None;
        };
        let value = self.expr(expr)?;
        let text = match alias {
            Some(ast::As::As(name) | ast::As::Elided(name)) => format!(
                "( SELECT {} AS {})",
                value.typed_text(None),
                quote_identifier(name.as_str())
            ),
            _ => format!("( SELECT {})", value.typed_text(None)),
        };
        Some(Printed::new(text, value.ty))
    }
}

fn unparenthesized(expr: &ast::Expr) -> &ast::Expr {
    match expr {
        ast::Expr::Parenthesized(inner) if inner.len() == 1 => unparenthesized(&inner[0]),
        _ => expr,
    }
}

/// COALESCE, with its arguments cast to the widest number type among them.
fn coalesce(args: &[Printed]) -> Option<Printed> {
    let first = args.first()?;
    let (texts, ty): (Vec<String>, PgType) = if first.ty.number_rank().is_some() {
        let mut wider = first.ty;
        for arg in args {
            wider = wider.wider_number(arg.ty)?;
        }
        (args.iter().map(|arg| arg.cast_text(wider)).collect(), wider)
    } else if args
        .iter()
        .all(|arg| arg.ty == first.ty && arg.ty != PgType::UnknownLiteral)
    {
        (args.iter().map(|arg| arg.text.clone()).collect(), first.ty)
    } else {
        return None;
    };
    Some(Printed::new(format!("COALESCE({})", texts.join(", ")), ty))
}

fn literal_text(literal: &ast::Literal) -> Option<Printed> {
    match literal {
        ast::Literal::Numeric(value) => match value.strip_prefix('-') {
            Some(positive) => signed_number_text(true, positive),
            None => signed_number_text(false, value),
        },
        ast::Literal::String(quoted) => Some(Printed::constant(
            quote_literal(&unquote(quoted)?),
            PgType::UnknownLiteral,
        )),
        ast::Literal::True => Some(Printed::constant("true", PgType::Boolean)),
        ast::Literal::False => Some(Printed::constant("false", PgType::Boolean)),
        ast::Literal::Keyword(word) => {
            RoleKeyword::from_word(word).map(|keyword| Printed::new(keyword.as_str(), PgType::Name))
        }
        _ => None,
    }
}

/// The constant `value`, negated when `negative`, as PostgreSQL types and
/// prints it: the narrowest of `integer` and `bigint` that holds a whole
/// number, otherwise `numeric`. An `integer` that is not negative is
/// printed as it is, and a `numeric` as it is when its text has a decimal
/// point; anything else is quoted with its type, such as `'-1'::integer`
/// and `'5'::numeric`.
fn signed_number_text(negative: bool, value: &str) -> Option<Printed> {
    let (whole, fraction) = match value.split_once('.') {
        Some((whole, fraction)) => (whole, Some(fraction)),
        None => (value, None),
    };
    if !whole
        .chars()
        .chain(fraction.unwrap_or("").chars())
        .all(|c| c.is_ascii_digit())
        || (whole.is_empty() && fraction.is_none_or(str::is_empty))
    {
        return None;
    }
    let is_zero = !whole
        .chars()
        .chain(fraction.unwrap_or("").chars())
        .any(|c| c != '0');
    let sign = if negative && !is_zero { "-" } else { "" };
    let whole = match whole.trim_start_matches('0') {
        "" => "0",
        digits => digits,
    };
    if fraction.is_none() {
        let number = format!("{sign}{whole}");
        if let Ok(integer) = number.parse::<i32>() {
            return Some(if integer < 0 {
                Printed::constant(format!("'{integer}'::integer"), PgType::Integer)
            } else {
                Printed::constant(number, PgType::Integer)
            });
        }
        if number.parse::<i64>().is_ok() {
            return Some(Printed::constant(
                format!("'{number}'::bigint"),
                PgType::Bigint,
            ));
        }
    }
    // numeric_out keeps the digits after the point, and drops the point when
    // there are none: `5.` is printed as `5`.
    let number = match fraction {
        Some(fraction) if !fraction.is_empty() => format!("{sign}{whole}.{fraction}"),
        _ => format!("{sign}{whole}"),
    };
    Some(if sign.is_empty() && number.contains('.') {
        Printed::constant(number, PgType::Numeric)
    } else {
        Printed::constant(format!("'{number}'::numeric"), PgType::Numeric)
    })
}

/// The text of an engine string literal, which keeps its quotes.
pub(crate) fn unquote(quoted: &str) -> Option<String> {
    let inner = quoted.strip_prefix('\'')?.strip_suffix('\'')?;
    Some(inner.replace("''", "'"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::policies::parse_condition;

    fn table() -> BTreeTable {
        BTreeTable::from_stored_sql(
            &crate::catalog::PostgresDialect::default(),
            "CREATE TABLE t (id int4, owner TEXT, published BOOLEAN, n BIGINT, \
             v VARCHAR(10), \"Weird Col\" int4, price NUMERIC)",
            2,
            false,
        )
        .unwrap()
    }

    fn connection() -> crate::PgConnection {
        let (io, db) = crate::open_database(
            ":memory:",
            None,
            turso_core::OpenFlags::default(),
            turso_core::DatabaseOpts::new(),
        )
        .unwrap();
        drop(io);
        crate::PgConnection::connect(&db).unwrap()
    }

    fn text(stored: &str) -> Option<String> {
        condition_text(
            connection().inner(),
            &parse_condition(stored).unwrap(),
            &table(),
        )
    }

    /// The pairs are what the engine stores for a condition and what
    /// PostgreSQL 18's pg_get_expr prints for it.
    #[test]
    fn conditions_print_as_postgres_prints_them() {
        for (stored, expected) in [
            ("\"owner\" = `CURRENT_USER`", "(owner = CURRENT_USER)"),
            (
                "\"owner\" = (SELECT `CURRENT_USER` \"current_user\")",
                "(owner = ( SELECT CURRENT_USER AS \"current_user\"))",
            ),
            ("CAST (1 AS boolean)", "true"),
            ("CAST (0 AS boolean)", "false"),
            (
                "(\"id\" > 0) AND (\"id\" < 10) AND \"published\"",
                "((id > 0) AND (id < 10) AND published)",
            ),
            (
                "(NOT \"published\") OR (\"id\" IN (1, 2))",
                "((NOT published) OR (id = ANY (ARRAY[1, 2])))",
            ),
            (
                "(\"owner\" = 'a''b') AND (\"v\" = 'x') AND (\"n\" > 5) AND (\"id\" = - 1)",
                "((owner = 'a''b'::text) AND ((v)::text = 'x'::text) AND (n > 5) AND (id = '-1'::integer))",
            ),
            (
                "(\"Weird Col\" ISNULL) OR (\"id\" NOTNULL)",
                "((\"Weird Col\" IS NULL) OR (id IS NOT NULL))",
            ),
            (
                "((\"id\" + (1 * 2)) > 3) AND (lower (\"owner\") != 'x') AND (\"owner\" LIKE 'a%')",
                "(((id + (1 * 2)) > 3) AND (lower(owner) <> 'x'::text) AND (owner ~~ 'a%'::text))",
            ),
            (
                "(\"owner\" GLOB 'a*') AND (\"owner\" NOT GLOB 'b?')",
                "((owner ~~ 'a%'::text) AND (owner !~~ 'b_'::text))",
            ),
            (
                "(`SESSION_USER` = \"owner\") AND (\"id\" BETWEEN 1 AND 3) AND (\"price\" > 1.5)",
                "((SESSION_USER = owner) AND ((id >= 1) AND (id <= 3)) AND (price > 1.5))",
            ),
            (
                "((\"id\" > 0) AND (\"id\" < 5)) OR ((\"id\" > 10) AND ((\"id\" < 20) OR (\"id\" = 30)))",
                "(((id > 0) AND (id < 5)) OR ((id > 10) AND ((id < 20) OR (id = 30))))",
            ),
            (
                "(COALESCE (\"id\", 0) = 0) AND (\"owner\" IN ('a', 'b')) AND (\"id\" NOT IN (1))",
                "((COALESCE(id, 0) = 0) AND (owner = ANY (ARRAY['a'::text, 'b'::text])) AND (id <> 1))",
            ),
            ("`CURRENT_USER` = 'x'", "(CURRENT_USER = 'x'::name)"),
            ("\"id\" = 2147483648", "(id = '2147483648'::bigint)"),
            ("\"id\" > - 0", "(id > 0)"),
            ("\"price\" > - 0.0", "(price > 0.0)"),
            ("\"price\" > - 0.00", "(price > 0.00)"),
            ("\"price\" > - 0.10", "(price > '-0.10'::numeric)"),
            ("\"id\" > - 2147483648", "(id > '-2147483648'::integer)"),
            ("\"n\" > - 2147483649", "(n > '-2147483649'::bigint)"),
            (
                "\"n\" > - 9223372036854775808",
                "(n > '-9223372036854775808'::bigint)",
            ),
            (
                "\"id\" > 0 AND (\"id\" > 1 AND \"id\" > 2)",
                "((id > 0) AND ((id > 1) AND (id > 2)))",
            ),
        ] {
            assert_eq!(text(stored).as_deref(), Some(expected), "{stored}");
        }
    }

    /// The triples are what the engine stores for a default, the type of
    /// its column, and what PostgreSQL 18's pg_get_expr prints for it.
    #[test]
    fn defaults_print_as_postgres_prints_them() {
        for (stored, declared_type, expected) in [
            ("'x'", "TEXT", "'x'::text"),
            ("'a''b'", "VARCHAR(10)", "'a''b'::character varying"),
            ("7", "BIGINT", "7"),
            ("7", "NUMERIC(10, 2)", "7"),
            ("-1", "int4", "'-1'::integer"),
            ("1.5", "NUMERIC(10, 2)", "1.5"),
            ("3000000000", "BIGINT", "'3000000000'::bigint"),
            ("CAST (1 AS boolean)", "BOOLEAN", "true"),
            ("1 + 2", "int4", "(1 + 2)"),
            ("`CURRENT_USER`", "TEXT", "CURRENT_USER"),
            ("\"id\" - (1 - \"n\")", "BIGINT", "(id - (1 - n))"),
            ("\"v\"", "TEXT", "v"),
        ] {
            let default = parse_condition(stored).unwrap();
            assert_eq!(
                default_text(connection().inner(), &default, &table(), declared_type).as_deref(),
                Some(expected),
                "{stored}"
            );
        }
    }

    /// The engine stores the default `-1` as one literal, not as the
    /// negation of `1`.
    #[test]
    fn negative_number_literals_print_quoted_with_their_type() {
        for (stored, expected) in [
            ("-1", "'-1'::integer"),
            ("-0", "0"),
            ("-2147483648", "'-2147483648'::integer"),
            ("-2147483649", "'-2147483649'::bigint"),
            ("-3000000000", "'-3000000000'::bigint"),
            ("-9223372036854775808", "'-9223372036854775808'::bigint"),
            ("-1.5", "'-1.5'::numeric"),
            ("-0.0", "0.0"),
            ("-0.00", "0.00"),
            ("-0.10", "'-0.10'::numeric"),
        ] {
            let default = ast::Expr::Literal(ast::Literal::Numeric(stored.to_string()));
            assert_eq!(
                default_text(connection().inner(), &default, &table(), "INT").as_deref(),
                Some(expected),
                "{stored}"
            );
        }
    }

    #[test]
    fn defaults_postgres_prints_differently_give_none() {
        for (stored, declared_type) in [
            ("'5'", "INT"),
            ("'2020-01-01'", "DATE"),
            ("'x'", "CHAR(3)"),
            ("lower ('X')", "TEXT"),
            ("'a' || 'b'", "TEXT"),
        ] {
            let default = parse_condition(stored).unwrap();
            assert_eq!(
                default_text(connection().inner(), &default, &table(), declared_type),
                None,
                "{stored}"
            );
        }
    }

    #[test]
    fn conditions_postgres_prints_differently_give_none() {
        for stored in [
            "\"id\" = '1'",
            "\"id\" LIKE 'a%'",
            "\"owner\" GLOB 'a[bc]'",
            "\"id\" GLOB 'a*'",
            "\"missing\" = 1",
            "CAST (\"owner\" AS INTEGER) = 1",
            "abs ('1') = 1",
            "\"v\" IN ('a', 'b')",
            "\"n\" IN (\"id\", 2)",
            "round (\"id\") = 1",
            "uid () = \"owner\"",
            "\"owner\" = 1",
        ] {
            assert_eq!(text(stored), None, "{stored}");
        }
    }
}
