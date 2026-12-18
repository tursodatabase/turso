// Translated from PostgreSQL 18.4, src/backend/utils/adt/ruleutils.c. See licenses/postgres-license.md.

//! PostgreSQL's text of a stored expression, as `pg_get_expr`,
//! `pg_get_constraintdef`, `pg_get_indexdef` and the `qual` of `pg_policies`
//! print it (`deparse_expression_pretty` with PRETTYFLAG_INDENT, and with
//! PRETTYFLAG_PAREN when the caller asks for the pretty mode).
//!
//! The printer reads the tree of parse analysis of the expression:
//! [turso_core::Connection::analyze_stored_expression] runs the first stage
//! of the bind of the stored expression, which binds and types it and keeps
//! each call of an SQL function. Each
//! name of a function, an operator, a type and a collation comes from the
//! catalog, and has its schema only when the search path of the session
//! does not find the same row by the bare name. Each constant is the text of
//! the output function of its type.
//!
//! A form that this module does not print is refused with SQLSTATE 0A000 at
//! the place that prints it.

use std::sync::Arc;

use crate::typing::{Oid, Typer};
use turso_core::ast::{self, Expr, Typed};
use turso_core::schema::Table;
use turso_core::{AnalyzedExpression, Connection, LimboError, NamespaceId, Result, WalkControl};
use turso_pg_parser::quote_identifier;

use crate::functions::error::{ereport, ERRCODE_INTERNAL_ERROR, ERRCODE_INVALID_PARAMETER_VALUE};

use crate::environment::engine_error;

/// `PRETTYINDENT_STD`: the indent of a clause of a query.
const PRETTYINDENT_STD: i32 = 8;
/// `PRETTYINDENT_VAR`: the indent of a WHEN of a CASE.
const PRETTYINDENT_VAR: i32 = 4;
/// `PRETTYINDENT_LIMIT`: above this indent, each level indents less.
const PRETTYINDENT_LIMIT: i32 = 40;

const BOOLOID: Oid = 16;
const INT4OID: Oid = 23;
const NUMERICOID: Oid = 1700;
const UNKNOWNOID: Oid = 705;
const RECORDOID: Oid = 2249;
const PG_CATALOG_NAMESPACE: Oid = 11;

/// The error of the printer for a form that it does not print as
/// PostgreSQL does: SQLSTATE 0A000.
// FIXME(pg-ruleutils): each caller of this is a node of get_rule_expr that
// the printer does not port. The comment at each caller says what is
// missing.
fn unprintable(what: &str) -> LimboError {
    crate::environment::unsupported(format!("printing {what} is not supported"))
}

/// The cell of a catalog row for an expression that the printer refuses: a
/// read of the cell fails with SQLSTATE 0A000, and a scan that does not read
/// the cell is not affected.
pub(crate) fn unprintable_cell() -> turso_core::Value {
    crate::catalog_columns::unsupported_cell("printing this expression as PostgreSQL prints it")
}

/// How [print_stored_expression] prints.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PrintMode {
    /// pg_get_expr with `pretty` true (PRETTYFLAG_PAREN and
    /// PRETTYFLAG_SCHEMA as well).
    pub(crate) pretty: bool,
    pub(crate) relation: NamedRelation,
}

/// The relation whose columns give their names to the columns that a
/// printed expression reads: the `relid` of pg_get_expr. A column has the
/// name of the column of this relation at the same position.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NamedRelation {
    /// The relation that the expression belongs to.
    Own,
    /// No relation (`relid` 0): an expression that reads a column is an
    /// error.
    None,
    /// The relation with this oid, which exists.
    Oid(Oid),
}

impl PrintMode {
    /// The mode of pg_get_constraintdef and of the catalog views.
    pub(crate) const PLAIN: PrintMode = PrintMode {
        pretty: false,
        relation: NamedRelation::Own,
    };
}

/// PostgreSQL's text of `expr`, an expression that the schema of `conn`
/// stores in the schema `namespace` (pg_get_expr). The session's search
/// path decides which names have their schema.
pub(crate) fn print_stored_expression(
    conn: &Connection,
    namespace: NamespaceId,
    what: AnalyzedExpression<'_>,
    expr: &Expr,
    mode: PrintMode,
) -> Result<String> {
    Ok(deparse_expressions(conn, namespace, what, &[expr], mode)?.text)
}

/// PostgreSQL's text of `keys`, the expression keys of an index on
/// `table`, as pg_get_expr prints `pg_index.indexprs`: the list of the
/// expressions with a comma between them.
pub(crate) fn print_index_expressions(
    conn: &Connection,
    namespace: NamespaceId,
    table: &Table,
    keys: &[&Expr],
    mode: PrintMode,
) -> Result<String> {
    let what = AnalyzedExpression::IndexKey(table);
    Ok(deparse_expressions(conn, namespace, what, keys, mode)?.text)
}

/// PostgreSQL's text of `expr`, an expression key of an index on `table`,
/// as pg_get_indexdef prints the key: a key that is not written as a call
/// of a function is in parentheses (pg_get_indexdef_worker).
pub(crate) fn print_index_key(
    conn: &Connection,
    namespace: NamespaceId,
    table: &Table,
    expr: &Expr,
    mode: PrintMode,
) -> Result<String> {
    let what = AnalyzedExpression::IndexKey(table);
    let key = deparse_expressions(conn, namespace, what, &[expr], mode)?;
    Ok(if looks_like_function(&key.analyzed[0]) {
        key.text
    } else {
        format!("({})", key.text)
    })
}

/// `looks_like_function`: whether the grammar reads the text of `node` as
/// a call of a function (func_expr_common_subexpr), so that the text needs
/// no parentheses as the key of an index.
fn looks_like_function(node: &Expr) -> bool {
    let Expr::Typed(typed) = node else {
        return false;
    };
    match &**typed {
        // Not a call that is printed as a cast.
        Typed::Func { format, .. } => matches!(
            format,
            ast::CoercionForm::ExplicitCall | ast::CoercionForm::SqlSyntax
        ),
        // XmlExpr and JsonExpr are in the list of PostgreSQL too. The typed
        // tree has no such node.
        Typed::NullIf { .. }
        | Typed::Coalesce { .. }
        | Typed::MinMax { .. }
        | Typed::SqlValueFunction { .. } => true,
        _ => false,
    }
}

/// The stored expressions that [deparse_expressions] printed.
struct Deparsed {
    /// The tree of parse analysis of each expression.
    analyzed: Vec<Expr>,
    text: String,
}

/// `deparse_expression_pretty` of the stored expressions `exprs`, after
/// their parse analysis. More than one expression is a List, which
/// get_rule_expr prints with a comma between its members.
fn deparse_expressions(
    conn: &Connection,
    namespace: NamespaceId,
    what: AnalyzedExpression<'_>,
    exprs: &[&Expr],
    mode: PrintMode,
) -> Result<Deparsed> {
    let table = match what {
        AnalyzedExpression::Check(table)
        | AnalyzedExpression::Generated(table, _)
        | AnalyzedExpression::Policy(table)
        | AnalyzedExpression::PolicySubqueryValue(table)
        | AnalyzedExpression::IndexKey(table)
        | AnalyzedExpression::IndexPredicate(table) => Some(table),
        AnalyzedExpression::Default(_) | AnalyzedExpression::DomainCheck => None,
    };
    let mut sublinks = vec![];
    let mut analyzed = Vec::with_capacity(exprs.len());
    for expr in exprs {
        let mut expr = (*expr).clone();
        if let AnalyzedExpression::Policy(table) = what {
            replace_sublinks(conn, namespace, table, &mut expr, &mut sublinks)?;
        }
        analyzed.push(analyze(conn, namespace, what, &expr)?);
    }
    // `pull_varnos`: a column that a subquery reads from the row of the
    // table is a column of the expression too.
    let mut reads_a_column = false;
    let values = sublinks.iter().map(|sublink| &sublink.value);
    for expr in analyzed.iter().chain(values) {
        turso_core::walk_expr(expr, &mut |node: &Expr| {
            reads_a_column |= matches!(node, Expr::Column { .. });
            Ok(WalkControl::Continue)
        })?;
    }
    let named;
    let names = match mode.relation {
        NamedRelation::Own => table,
        NamedRelation::None if reads_a_column => {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                "expression contains variables",
            ));
        }
        NamedRelation::Oid(relid) if reads_a_column => {
            named = named_relation(conn, relid)?;
            Some(&*named)
        }
        NamedRelation::None | NamedRelation::Oid(_) => None,
    };
    let schema = conn.current_schema();
    let Some(state) = crate::schema_state::schema_state(&schema) else {
        unreachable!("a schema that stores an expression of PostgreSQL has its state");
    };
    let typer = state
        .typer()
        .typer()
        .searching(crate::typer::session_search_path(conn));
    let mut printer = Printer {
        conn,
        typer,
        table,
        names,
        sublinks: &sublinks,
        buf: String::new(),
        indent_level: 0,
        varprefix: false,
        pretty: mode.pretty,
    };
    printer.get_rule_expr_list(&analyzed.iter().collect::<Vec<_>>(), false)?;
    let text = printer.buf;
    Ok(Deparsed { analyzed, text })
}

/// The tree of parse analysis of `expr`, a stored expression of the
/// schema of `conn` in the schema `namespace`. The engine's analysis keeps
/// a call of an SQL function with the body that the planner puts in its
/// place ([Typed::InlinableCall]). PostgreSQL's tree has only the call
/// (FuncExpr, OpExpr), so each such node becomes its call here.
fn analyze(
    conn: &Connection,
    namespace: NamespaceId,
    what: AnalyzedExpression<'_>,
    expr: &Expr,
) -> Result<Expr> {
    let mut analyzed =
        conn.analyze_stored_expression(&conn.current_schema(), namespace, what, expr)?;
    keep_calls(&mut analyzed)?;
    Ok(analyzed)
}

/// Puts the call in the place of each [Typed::InlinableCall] of `analyzed`,
/// a tree of the engine's analysis of a stored expression.
pub(crate) fn keep_calls(analyzed: &mut Expr) -> Result<()> {
    turso_core::walk_expr_mut(analyzed, &mut |node: &mut Expr| {
        while let Expr::Typed(typed) = node {
            let Typed::InlinableCall { call, body: _ } = &mut **typed else {
                break;
            };
            *node = std::mem::take(call);
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(())
}

/// The relation `relid`, whose columns pg_get_expr names
/// (`deparse_context_for`). The caller knows that a relation has the oid.
fn named_relation(conn: &Connection, relid: Oid) -> Result<Arc<Table>> {
    let schema = conn.current_schema();
    let table = crate::classes::class_catalog(&schema)
        .and_then(|classes| classes.get_by_oid(i64::from(relid)))
        .and_then(|class| schema.get_table(class.relnamespace, &class.relname));
    match table {
        Some(table) if matches!(*table, Table::BTree(_)) => Ok(table),
        // FIXME(pg-ruleutils): PostgreSQL names the columns of any relation
        // that pg_attribute has rows for: a view, an index, a sequence and
        // a catalog too. Here only a table of a user has its columns in a
        // form that the printer reads. A lookup of the names in the rows
        // of pg_attribute replaces this.
        _ => Err(crate::environment::unsupported(
            "pg_get_expr with a relation that is not a table of a user is not supported",
        )),
    }
}

/// A subquery of a stored condition of a policy, which the printer prints
/// in place of the [Typed::ExecParam] whose register is its position in the
/// side table.
// FIXME(pg-ruleutils): PostgreSQL's tree of parse analysis has a SubLink
// node with the analyzed query, and get_sublink_expr prints the query with
// get_query_def. The typed tree has no SubLink node, and the binding of a
// stored expression plans no query. So the printer binds the value of a
// FROM-less `(SELECT value)` alone, puts an ExecParam stand-in of its type
// in place of the subquery, and keeps the kind of the SubLink here. A typed
// SubLink node with its query replaces this side table, and then a
// subquery with a FROM clause prints too.
struct SubLink {
    /// EXPR_SUBLINK `(SELECT value)`, or ANY_SUBLINK `lhs IN (SELECT value)`.
    kind: SubLinkKind,
    /// The value of the one column, bound and typed.
    value: Expr,
    /// The name of the column (resname, from FigureColname), or None for a
    /// value that has no name.
    name: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SubLinkKind {
    Expr,
    Any,
}

/// Puts an ExecParam stand-in in place of each FROM-less subquery of
/// `expr`, a condition of a policy of `table`, and adds its [SubLink] to
/// `sublinks`. Refuses every other subquery.
fn replace_sublinks(
    conn: &Connection,
    namespace: NamespaceId,
    table: &Table,
    expr: &mut Expr,
    sublinks: &mut Vec<SubLink>,
) -> Result<()> {
    turso_core::walk_expr_mut(expr, &mut |node: &mut Expr| {
        let replaced = match node {
            Expr::Subquery(select) => {
                sublink(conn, namespace, table, select, SubLinkKind::Expr, sublinks)?
            }
            Expr::InSelect { lhs, not, rhs } => {
                replace_sublinks(conn, namespace, table, lhs, sublinks)?;
                let stand_in = sublink(conn, namespace, table, rhs, SubLinkKind::Any, sublinks)?;
                // `lhs IN (subquery)` is the SubLink ANY with the test
                // `lhs = value`, as transformSubLink makes it.
                let test = Expr::Unresolved(Box::new(ast::Unresolved::Operator {
                    name: ast::OperatorName::unqualified("="),
                    left: Some(std::mem::take(lhs)),
                    right: stand_in,
                }));
                if *not {
                    Expr::Unary(ast::UnaryOperator::Not, Box::new(test))
                } else {
                    test
                }
            }
            Expr::Exists(_) => return Err(unprintable("EXISTS (subquery)")),
            Expr::Unresolved(node) => match &**node {
                ast::Unresolved::Quantified {
                    right: Expr::Subquery(_),
                    ..
                } => {
                    return Err(unprintable("a comparison with ANY or ALL of a subquery"));
                }
                ast::Unresolved::ArraySubLink(_) => {
                    return Err(unprintable("ARRAY(subquery)"));
                }
                _ => return Ok(WalkControl::Continue),
            },
            _ => return Ok(WalkControl::Continue),
        };
        *node = replaced;
        Ok(WalkControl::SkipChildren)
    })?;
    Ok(())
}

/// The stand-in of the subquery `select` of the kind `kind`, after it adds
/// the subquery to `sublinks`.
fn sublink(
    conn: &Connection,
    namespace: NamespaceId,
    table: &Table,
    select: &ast::Select,
    kind: SubLinkKind,
    sublinks: &mut Vec<SubLink>,
) -> Result<Expr> {
    // FIXME(pg-ruleutils): get_query_def prints a query with FROM, WHERE and
    // the other clauses. The printer has no analyzed query (see SubLink).
    let Some((value, alias)) = from_less_value(select) else {
        return Err(unprintable(
            "a subquery with a FROM clause or another clause",
        ));
    };
    let mut nested = false;
    turso_core::walk_expr(value, &mut |node: &Expr| {
        nested |= matches!(
            node,
            Expr::Subquery(_) | Expr::InSelect { .. } | Expr::Exists(_)
        );
        Ok(WalkControl::Continue)
    })?;
    if nested {
        return Err(unprintable("a subquery inside a subquery"));
    }
    let value = analyze(
        conn,
        namespace,
        AnalyzedExpression::PolicySubqueryValue(table),
        value,
    )?;
    let Some(ty) = bound_value_type(&value, Some(table)) else {
        unreachable!("the value of a subquery of PostgreSQL has a type");
    };
    let name = match alias {
        Some(ast::As::As(name) | ast::As::Elided(name) | ast::As::ImplicitColumnName(name)) => {
            Some(name.as_str().to_string())
        }
        Some(ast::As::ReplacedColumnName(_)) | None => match &value {
            // FigureColname: a column reference has the name of its column.
            Expr::Column { column, .. } => Some(table.columns()[*column].name.clone()),
            _ => None,
        },
    };
    let register = sublinks.len();
    sublinks.push(SubLink { kind, value, name });
    Ok(Expr::Typed(Box::new(Typed::ExecParam {
        register,
        ty: ty.ty,
        collation: ty.collation,
    })))
}

/// The value and the alias of `SELECT value` with no FROM and no other
/// clause.
fn from_less_value(select: &ast::Select) -> Option<(&Expr, Option<&ast::As>)> {
    if select.with.is_some()
        || !select.body.compounds.is_empty()
        || !select.order_by.is_empty()
        || select.limit.is_some()
    {
        return None;
    }
    match &select.body.select {
        ast::OneSelect::Select {
            distinctness: None,
            columns,
            from: None,
            where_clause: None,
            group_by: None,
            window_clause,
        } if window_clause.is_empty() => match columns.as_slice() {
            [ast::ResultColumn::Expr(expr, alias)] => Some((expr, alias.as_ref())),
            _ => None,
        },
        _ => None,
    }
}

/// The type of the bound expression `expr` (exprType, exprTypmod and
/// exprCollation). A column is a column of `table`.
fn bound_value_type(expr: &Expr, table: Option<&Table>) -> Option<ast::ValueType> {
    match expr {
        Expr::Typed(typed) => Some(typed.value_type(ast::TypeId(BOOLOID))),
        Expr::Column { column, .. } => table?.columns()[*column].value_type(),
        Expr::Binary(_, ast::Operator::And | ast::Operator::Or, _)
        | Expr::Unary(ast::UnaryOperator::Not, _)
        | Expr::IsNull(_)
        | Expr::NotNull(_) => Some(ast::ValueType {
            ty: ast::DialectType::plain(ast::TypeId(BOOLOID)),
            collation: ast::CollationId::NONE,
        }),
        _ => None,
    }
}

/// `deparse_context` of ruleutils.c, with the text in `buf`.
struct Printer<'a> {
    conn: &'a Connection,
    /// The typer of the schema, with the search path of the session.
    typer: Typer,
    /// The table whose columns the expression reads.
    table: Option<&'a Table>,
    /// The relation whose columns give their names to the columns that the
    /// expression reads: `table`, or the relation that pg_get_expr names.
    names: Option<&'a Table>,
    sublinks: &'a [SubLink],
    buf: String,
    /// `indentLevel`.
    indent_level: i32,
    /// `varprefix`: a column has the name of its table before it.
    varprefix: bool,
    /// PRETTYFLAG_PAREN.
    pretty: bool,
}

impl<'a> Printer<'a> {
    /// `get_rule_expr`. `showimplicit` prints an implicit cast too.
    fn get_rule_expr(&mut self, node: &Expr, showimplicit: bool) -> Result<()> {
        match node {
            Expr::Typed(typed) => self.get_typed_expr(node, typed, showimplicit),
            Expr::Column { table, column, .. } => {
                assert_eq!(
                    *table,
                    ast::TableInternalId::SELF_TABLE,
                    "a stored expression reads the columns of its own table"
                );
                self.get_variable(*column)
            }
            Expr::Binary(left, op @ (ast::Operator::And | ast::Operator::Or), right) => {
                let keyword = if *op == ast::Operator::And {
                    " AND "
                } else {
                    " OR "
                };
                // The grammar adds the right operand of a chain to the
                // BoolExpr on its left (makeAndExpr), so a chain on the left
                // is one BoolExpr. A BoolExpr on the right keeps its own
                // parentheses.
                let mut args = vec![&**right];
                let mut first = &**left;
                while let Expr::Binary(l, inner, r) = first {
                    if inner != op {
                        break;
                    }
                    args.push(r);
                    first = l;
                }
                args.push(first);
                args.reverse();
                self.open_paren();
                for (i, arg) in args.into_iter().enumerate() {
                    if i > 0 {
                        self.buf.push_str(keyword);
                    }
                    self.get_rule_expr_paren(arg, false, node)?;
                }
                self.close_paren();
                Ok(())
            }
            Expr::Unary(ast::UnaryOperator::Not, arg) => {
                self.open_paren();
                self.buf.push_str("NOT ");
                self.get_rule_expr_paren(arg, false, node)?;
                self.close_paren();
                Ok(())
            }
            Expr::IsNull(arg) | Expr::NotNull(arg) => {
                // The typer makes a null test of a row a RowNullTest, so
                // this one tests a value that is not a row.
                self.open_paren();
                self.get_rule_expr_paren(arg, true, node)?;
                self.buf.push_str(if matches!(node, Expr::IsNull(_)) {
                    " IS NULL"
                } else {
                    " IS NOT NULL"
                });
                self.close_paren();
                Ok(())
            }
            // FIXME(pg-ruleutils): get_sublink_expr prints a SubLink. The
            // bound tree of a statement has the result of a planned
            // subquery here, and the analysis of a stored expression puts a
            // stand-in in place of each subquery that it prints.
            Expr::SubqueryResult { .. } => Err(unprintable("a subquery")),
            other => {
                let name: &'static str = other.into();
                Err(unprintable(&format!("the expression {name}")))
            }
        }
    }

    /// The cases of get_rule_expr for `typed`, the node of parse analysis
    /// that `node` is.
    fn get_typed_expr(&mut self, node: &Expr, typed: &Typed, showimplicit: bool) -> Result<()> {
        match typed {
            Typed::InlinableCall { call, body: _ } => self.get_rule_expr(call, showimplicit),
            Typed::Const {
                value,
                ty,
                collation,
            } => self.get_const_expr(value, *ty, *collation, 0),
            // FIXME(pg-ruleutils): get_parameter prints `$n`. A stored
            // expression has no parameter.
            Typed::Param { .. } => Err(unprintable("a parameter")),
            Typed::ExecParam { register, .. } => {
                let sublink = &self.sublinks[*register];
                assert_eq!(
                    sublink.kind,
                    SubLinkKind::Expr,
                    "the stand-in of IN (subquery) is the operand of its test"
                );
                self.get_sublink_expr(*register, None)
            }
            Typed::Func {
                function,
                args,
                result,
                format,
                ..
            } => self.get_func_expr(node, function.0, args, *result, *format, showimplicit),
            Typed::Op { operator, args, .. } => self.get_oper_expr(node, operator.0, args),
            Typed::DistinctFrom { left, right, .. } => {
                self.open_paren();
                self.get_rule_expr_paren(left, true, node)?;
                self.buf.push_str(" IS DISTINCT FROM ");
                self.get_rule_expr_paren(right, true, node)?;
                self.close_paren();
                Ok(())
            }
            Typed::NullIf { left, right, .. } => {
                self.buf.push_str("NULLIF(");
                self.get_rule_expr_list(&[left, right], true)?;
                self.buf.push(')');
                Ok(())
            }
            Typed::ScalarArrayOp {
                operator,
                any,
                scalar,
                array,
                ..
            } => {
                let element = self.typer.base_element_type(self.expr_type(array)?.0);
                let opname = self
                    .typer
                    .generate_operator_name(operator.0, self.expr_type(scalar)?.0, element)
                    .map_err(engine_error)?;
                self.open_paren();
                self.get_rule_expr_paren(scalar, true, node)?;
                self.buf
                    .push_str(&format!(" {opname} {} (", if *any { "ANY" } else { "ALL" }));
                self.get_rule_expr_paren(array, true, node)?;
                self.buf.push(')');
                self.close_paren();
                Ok(())
            }
            Typed::Relabel {
                arg, ty, format, ..
            } => self.get_cast(node, arg, ty.id.0, ty.modifier.0, *format, showimplicit),
            Typed::CoerceViaIo {
                arg, ty, format, ..
            } => self.get_cast(node, arg, ty.0, -1, *format, showimplicit),
            Typed::ArrayCoerce {
                arg, ty, format, ..
            } => self.get_cast(node, arg, ty.id.0, ty.modifier.0, *format, showimplicit),
            Typed::CoerceToDomain {
                arg, ty, format, ..
            } => {
                // The one cast whose hidden form has no parentheses in the
                // pretty mode (get_rule_expr, not get_rule_expr_paren).
                if *format == ast::CoercionForm::ImplicitCast && !showimplicit {
                    self.get_rule_expr(arg, false)
                } else {
                    self.get_coercion_expr(arg, ty.0, -1, node)
                }
            }
            Typed::Collate { arg, collation, .. } => {
                self.open_paren();
                self.get_rule_expr_paren(arg, showimplicit, node)?;
                let name = self
                    .typer
                    .generate_collation_name(collation.0)
                    .map_err(engine_error)?;
                self.buf.push_str(&format!(" COLLATE {name}"));
                self.close_paren();
                Ok(())
            }
            Typed::Case {
                arg,
                whens,
                default,
                ..
            } => self.get_case_expr(arg.as_ref(), whens, default.as_ref()),
            // A CaseTestExpr is printed by the node that supplies its value.
            Typed::CaseTest { .. } => Err(unprintable("a CASE value outside its CASE")),
            Typed::CoerceToDomainValue { .. } => {
                self.buf.push_str("VALUE");
                Ok(())
            }
            Typed::Array {
                ty,
                elements,
                multidims: _,
                ..
            } => {
                self.buf.push_str("ARRAY[");
                self.get_rule_expr_list(&elements.iter().collect::<Vec<_>>(), true)?;
                self.buf.push(']');
                // An empty array needs its type to be read again.
                if elements.is_empty() {
                    let name = self
                        .typer
                        .format_type_with_typemod(ty.0, -1)
                        .map_err(engine_error)?;
                    self.buf.push_str(&format!("::{name}"));
                }
                Ok(())
            }
            Typed::Row { args, ty, format } => {
                // FIXME(pg-composite): get_rule_expr skips the dropped
                // columns of a named composite type. The typed tree has no
                // row of a named composite type yet.
                if ty.0 != RECORDOID {
                    return Err(unprintable("a row of a composite type"));
                }
                self.buf.push_str("ROW(");
                self.get_rule_expr_list(&args.iter().collect::<Vec<_>>(), true)?;
                self.buf.push(')');
                if *format == ast::CoercionForm::ExplicitCast {
                    let name = self
                        .typer
                        .format_type_with_typemod(ty.0, -1)
                        .map_err(engine_error)?;
                    self.buf.push_str(&format!("::{name}"));
                }
                Ok(())
            }
            Typed::Coalesce { args, .. } => {
                self.buf.push_str("COALESCE(");
                self.get_rule_expr_list(&args.iter().collect::<Vec<_>>(), true)?;
                self.buf.push(')');
                Ok(())
            }
            Typed::MinMax { greatest, args, .. } => {
                self.buf
                    .push_str(if *greatest { "GREATEST(" } else { "LEAST(" });
                self.get_rule_expr_list(&args.iter().collect::<Vec<_>>(), true)?;
                self.buf.push(')');
                Ok(())
            }
            Typed::BooleanTest { arg, test } => {
                self.open_paren();
                self.get_rule_expr_paren(arg, false, node)?;
                self.buf.push_str(match test {
                    ast::BooleanTest::IsTrue => " IS TRUE",
                    ast::BooleanTest::IsNotTrue => " IS NOT TRUE",
                    ast::BooleanTest::IsFalse => " IS FALSE",
                    ast::BooleanTest::IsNotFalse => " IS NOT FALSE",
                    ast::BooleanTest::IsUnknown => " IS UNKNOWN",
                    ast::BooleanTest::IsNotUnknown => " IS NOT UNKNOWN",
                });
                self.close_paren();
                Ok(())
            }
            Typed::RowNullTest { arg, is_null } => {
                self.open_paren();
                self.get_rule_expr_paren(arg, true, node)?;
                self.buf
                    .push_str(if *is_null { " IS NULL" } else { " IS NOT NULL" });
                self.close_paren();
                Ok(())
            }
            Typed::SqlValueFunction { function, ty } => {
                let (keyword, takes_precision) = match function {
                    ast::SqlValueFunction::CurrentDate => ("CURRENT_DATE", false),
                    ast::SqlValueFunction::CurrentTime => ("CURRENT_TIME", true),
                    ast::SqlValueFunction::CurrentTimestamp => ("CURRENT_TIMESTAMP", true),
                    ast::SqlValueFunction::LocalTime => ("LOCALTIME", true),
                    ast::SqlValueFunction::LocalTimestamp => ("LOCALTIMESTAMP", true),
                    ast::SqlValueFunction::CurrentRole => ("CURRENT_ROLE", false),
                    ast::SqlValueFunction::CurrentUser => ("CURRENT_USER", false),
                    ast::SqlValueFunction::User => ("USER", false),
                    ast::SqlValueFunction::SessionUser => ("SESSION_USER", false),
                    ast::SqlValueFunction::CurrentCatalog => ("CURRENT_CATALOG", false),
                    ast::SqlValueFunction::CurrentSchema => ("CURRENT_SCHEMA", false),
                };
                self.buf.push_str(keyword);
                if takes_precision && ty.modifier.0 >= 0 {
                    self.buf.push_str(&format!("({})", ty.modifier.0));
                }
                Ok(())
            }
            // FIXME(pg-ruleutils): get_agg_expr prints an aggregate. A
            // stored expression of a table has none, and pg_get_viewdef is
            // not supported.
            Typed::Aggregate { .. } => Err(unprintable("an aggregate")),
            Typed::SubscriptingRef {
                container,
                upper,
                lower,
                ..
            } => {
                let need_parens = !matches!(container, Expr::Column { .. });
                if need_parens {
                    self.buf.push('(');
                }
                self.get_rule_expr(container, showimplicit)?;
                if need_parens {
                    self.buf.push(')');
                }
                // printSubscripts.
                for (i, upper) in upper.iter().enumerate() {
                    self.buf.push('[');
                    if let Some(lower) = lower.get(i) {
                        if let Some(lower) = lower {
                            self.get_rule_expr(lower, false)?;
                        }
                        self.buf.push(':');
                    }
                    if let Some(upper) = upper {
                        self.get_rule_expr(upper, false)?;
                    }
                    self.buf.push(']');
                }
                Ok(())
            }
            // FIXME(pg-ruleutils): get_sublink_expr prints ARRAY(query) with
            // get_query_def. The bound tree has the result of a planned
            // subquery here.
            Typed::ArraySubLink { .. } => Err(unprintable("ARRAY(subquery)")),
        }
    }

    /// The arguments `args` separated by commas (get_rule_expr of a List).
    fn get_rule_expr_list(&mut self, args: &[&Expr], showimplicit: bool) -> Result<()> {
        for (i, arg) in args.iter().enumerate() {
            if i > 0 {
                self.buf.push_str(", ");
            }
            self.get_rule_expr(arg, showimplicit)?;
        }
        Ok(())
    }

    /// The `(` that a node writes around itself when PRETTYFLAG_PAREN is
    /// off. With the flag, the node above decides the parentheses
    /// ([Self::get_rule_expr_paren]).
    fn open_paren(&mut self) {
        if !self.pretty {
            self.buf.push('(');
        }
    }

    /// The `)` of [Self::open_paren].
    fn close_paren(&mut self) {
        if !self.pretty {
            self.buf.push(')');
        }
    }

    /// `get_rule_expr_paren`: get_rule_expr of `node`, a part of `parent`
    /// that the syntax of `parent` does not separate. With PRETTYFLAG_PAREN
    /// the text is in parentheses unless `node` is simple below `parent`.
    fn get_rule_expr_paren(
        &mut self,
        node: &Expr,
        showimplicit: bool,
        parent: &Expr,
    ) -> Result<()> {
        let need_paren = self.pretty && !self.is_simple_node(node, parent)?;
        if need_paren {
            self.buf.push('(');
        }
        self.get_rule_expr(node, showimplicit)?;
        if need_paren {
            self.buf.push(')');
        }
        Ok(())
    }

    /// `isSimpleNode` with PRETTYFLAG_PAREN: whether `node` needs no
    /// parentheses as a part of `parent`.
    fn is_simple_node(&self, node: &Expr, parent: &Expr) -> Result<bool> {
        let typed = match node {
            // A Var is one word.
            Expr::Column { .. } => return Ok(true),
            // BoolExpr.
            Expr::Binary(_, ast::Operator::And | ast::Operator::Or, _)
            | Expr::Unary(ast::UnaryOperator::Not, _) => {
                return Ok(match parent {
                    // AND and NOT bind tighter than AND and OR. OR is simple
                    // only below OR.
                    Expr::Binary(_, ast::Operator::And, _) => {
                        !matches!(node, Expr::Binary(_, ast::Operator::Or, _))
                    }
                    Expr::Binary(_, ast::Operator::Or, _) => true,
                    parent => separates_its_parts(parent),
                });
            }
            // NullTest.
            Expr::IsNull(_) | Expr::NotNull(_) => return Ok(self.is_simple_test(parent)),
            Expr::Typed(typed) => &**typed,
            // "Those we don't know: in dubio complexo."
            _ => return Ok(false),
        };
        match typed {
            Typed::InlinableCall { call, body: _ } => self.is_simple_node(call, parent),
            // One word.
            Typed::Const { .. } | Typed::Param { .. } | Typed::CoerceToDomainValue { .. } => {
                Ok(true)
            }
            // Like a function: `name(..)` or `name[..]`. The keywords of a
            // CASE act as parentheses.
            Typed::SubscriptingRef { .. }
            | Typed::Array { .. }
            | Typed::Row { .. }
            | Typed::Coalesce { .. }
            | Typed::MinMax { .. }
            | Typed::SqlValueFunction { .. }
            | Typed::NullIf { .. }
            | Typed::Aggregate { .. }
            | Typed::Func { .. }
            | Typed::Case { .. } => Ok(true),
            // A cast is simple when its argument is.
            Typed::CoerceToDomain { arg, .. }
            | Typed::Relabel { arg, .. }
            | Typed::CoerceViaIo { arg, .. }
            | Typed::ArrayCoerce { arg, .. } => self.is_simple_node(arg, node),
            Typed::Op { .. } => {
                // The test of IN (subquery) is a SubLink, here and below.
                if self.any_sublink_test(node).is_none() && self.any_sublink_test(parent).is_none()
                {
                    if let Some(parent_args) = op_args(parent) {
                        return self.is_simple_operand(node, parent, parent_args);
                    }
                }
                Ok(self.is_simple_test(parent))
            }
            // The stand-in of a SubLink, and the tests.
            Typed::ExecParam { .. }
            | Typed::ArraySubLink { .. }
            | Typed::BooleanTest { .. }
            | Typed::RowNullTest { .. }
            | Typed::DistinctFrom { .. } => Ok(self.is_simple_test(parent)),
            // "Those we don't know: in dubio complexo."
            Typed::ScalarArrayOp { .. } | Typed::Collate { .. } | Typed::CaseTest { .. } => {
                Ok(false)
            }
        }
    }

    /// The OpExpr case of isSimpleNode below an OpExpr: `node`, an operand
    /// of the operator `parent` with the operands `parent_args`. Only the
    /// operators `+ -` and `* / %` are known.
    fn is_simple_operand(&self, node: &Expr, parent: &Expr, parent_args: &[Expr]) -> Result<bool> {
        let priority = |op: Option<String>| match op.as_deref() {
            Some("+" | "-") => Some(false),
            Some("*" | "/" | "%") => Some(true),
            _ => None,
        };
        let Some(is_hipriop) = priority(self.get_simple_binary_op_name(node)?) else {
            return Ok(false);
        };
        let Some(is_hipriparent) = priority(self.get_simple_binary_op_name(parent)?) else {
            return Ok(false);
        };
        Ok(match (is_hipriop, is_hipriparent) {
            // The operator binds tighter than its parent.
            (true, false) => true,
            (false, true) => false,
            // The same priority: `(a - b) - c` needs no parentheses,
            // `a - (b - c)` does.
            _ => std::ptr::eq(node, &parent_args[0]),
        })
    }

    /// `get_simple_binary_op_name`: the name of the binary operator `node`
    /// when it is one character.
    fn get_simple_binary_op_name(&self, node: &Expr) -> Result<Option<String>> {
        let Expr::Typed(typed) = node else {
            return Ok(None);
        };
        let Typed::Op { operator, args, .. } = &**typed else {
            return Ok(None);
        };
        let [left, right] = args.as_slice() else {
            return Ok(None);
        };
        let name = self
            .typer
            .generate_operator_name(
                operator.0,
                self.expr_type(left)?.0,
                self.expr_type(right)?.0,
            )
            .map_err(engine_error)?;
        Ok((name.len() == 1).then_some(name))
    }

    /// The cases of isSimpleNode for a SubLink, a NullTest, a BooleanTest, a
    /// DistinctExpr, and an OpExpr that is not below an OpExpr: simple when
    /// `parent` separates its parts, or is a BoolExpr, which has a lower
    /// precedence.
    fn is_simple_test(&self, parent: &Expr) -> bool {
        matches!(
            parent,
            Expr::Binary(_, ast::Operator::And | ast::Operator::Or, _)
                | Expr::Unary(ast::UnaryOperator::Not, _)
        ) || separates_its_parts(parent)
    }

    /// `get_variable`: the name of the column `column` of the table.
    fn get_variable(&mut self, column: usize) -> Result<()> {
        let (relation, attname) = self.column_name(column)?;
        if self.varprefix {
            self.buf.push_str(&quote_identifier(relation));
            self.buf.push('.');
        }
        self.buf.push_str(&quote_identifier(attname));
        Ok(())
    }

    /// The name of the relation that names the columns, and its name of
    /// the column at the position `column`.
    fn column_name(&self, column: usize) -> Result<(&'a str, &'a str)> {
        let Some(names) = self.names else {
            unreachable!("an expression that reads a column has a relation that names it");
        };
        match names.columns().get(column) {
            Some(named) => Ok((names.name(), &named.name)),
            // The relation that pg_get_expr names has fewer columns than
            // the relation of the expression.
            None => Err(ereport(
                ERRCODE_INTERNAL_ERROR,
                format!(
                    "invalid attnum {} for relation \"{}\"",
                    column + 1,
                    names.name()
                ),
            )),
        }
    }

    /// The type and the modifier of a bound node (exprType, exprTypmod).
    fn expr_type(&self, expr: &Expr) -> Result<(Oid, i32)> {
        match bound_value_type(expr, self.table) {
            Some(ty) => Ok((ty.ty.id.0, ty.ty.modifier.0)),
            None => Err(unprintable("an expression with no type of PostgreSQL")),
        }
    }

    /// `get_oper_expr` of `node`, the operator `operator` with the operands
    /// `args`.
    fn get_oper_expr(&mut self, node: &Expr, operator: Oid, args: &[Expr]) -> Result<()> {
        if let Some((left, right, register)) = self.any_sublink_test(node) {
            // The test of IN (subquery): get_sublink_expr prints the
            // SubLink, not the operator.
            let opname = self
                .typer
                .generate_operator_name(operator, self.expr_type(left)?.0, self.expr_type(right)?.0)
                .map_err(engine_error)?;
            return self.get_sublink_expr(register, Some((left, &opname, node)));
        }
        self.open_paren();
        match args {
            [left, right] => {
                self.get_rule_expr_paren(left, true, node)?;
                let opname = self
                    .typer
                    .generate_operator_name(
                        operator,
                        self.expr_type(left)?.0,
                        self.expr_type(right)?.0,
                    )
                    .map_err(engine_error)?;
                self.buf.push_str(&format!(" {opname} "));
                self.get_rule_expr_paren(right, true, node)?;
            }
            [arg] => {
                let opname = self
                    .typer
                    .generate_operator_name(operator, 0, self.expr_type(arg)?.0)
                    .map_err(engine_error)?;
                self.buf.push_str(&format!("{opname} "));
                self.get_rule_expr_paren(arg, true, node)?;
            }
            _ => unreachable!("an operator has one or two operands"),
        }
        self.close_paren();
        Ok(())
    }

    /// The two operands of `node` and the register of the stand-in, when
    /// `node` is the test of `x IN (subquery)`: an operator whose right
    /// operand is the stand-in of the subquery, alone or with the
    /// conversion that the operator needs around it (transformSubLink
    /// makes the test from the Param of the column, and make_op converts
    /// the Param). PostgreSQL has a SubLink node there.
    fn any_sublink_test<'e>(&self, node: &'e Expr) -> Option<(&'e Expr, &'e Expr, usize)> {
        let [left, right] = op_args(node)? else {
            return None;
        };
        let Expr::Typed(typed) = strip_implicit_coercions(right) else {
            return None;
        };
        let Typed::ExecParam { register, .. } = &**typed else {
            return None;
        };
        (self.sublinks[*register].kind == SubLinkKind::Any).then_some((left, right, *register))
    }

    /// `get_sublink_expr` of an EXPR or an ANY SubLink whose query is
    /// `SELECT value` with no other clause. `test` is the left operand, the
    /// operator and the node of the test of an ANY SubLink.
    fn get_sublink_expr(
        &mut self,
        register: usize,
        test: Option<(&Expr, &str, &Expr)>,
    ) -> Result<()> {
        self.buf.push('(');
        if let Some((left, opname, node)) = test {
            // PostgreSQL 18.7 prints the left operand with
            // get_rule_expr_paren (measured: the pretty mode gives
            // `((team + 1) IN ( SELECT 1))`). The source of 18.4 has
            // get_rule_expr here.
            self.get_rule_expr_paren(left, true, node)?;
            if opname == "=" {
                self.buf.push_str(" IN (");
            } else {
                self.buf.push_str(&format!(" {opname} ANY ("));
            }
        }
        self.get_from_less_query(register)?;
        self.buf.push_str(if test.is_some() { "))" } else { ")" });
        Ok(())
    }

    /// `get_query_def` of `SELECT value` with no FROM and no other clause
    /// (get_basic_select_query and get_target_list).
    fn get_from_less_query(&mut self, register: usize) -> Result<()> {
        let sublink = &self.sublinks[register];
        let saved = (self.indent_level, self.varprefix);
        // A query of a SubLink has a namespace above it, so its columns
        // have the name of their table (varprefix).
        self.varprefix = true;
        self.indent_level += PRETTYINDENT_STD;
        self.buf.push_str(" SELECT ");
        // The one column of the target list: a column keeps its own name,
        // another value is named "?column?" unless it has a name.
        let attname = match &sublink.value {
            Expr::Column { column, .. } => {
                self.get_rule_expr(&sublink.value, true)?;
                self.column_name(*column)?.1.to_string()
            }
            value => {
                self.get_rule_expr(value, true)?;
                "?column?".to_string()
            }
        };
        if let Some(colname) = &sublink.name {
            if *colname != attname {
                self.buf
                    .push_str(&format!(" AS {}", quote_identifier(colname)));
            }
        }
        (self.indent_level, self.varprefix) = saved;
        Ok(())
    }

    /// The cast node `node` of `arg`: `get_coercion_expr` unless the cast
    /// is implicit and `showimplicit` is false.
    fn get_cast(
        &mut self,
        node: &Expr,
        arg: &Expr,
        resulttype: Oid,
        resulttypmod: i32,
        format: ast::CoercionForm,
        showimplicit: bool,
    ) -> Result<()> {
        if format == ast::CoercionForm::ImplicitCast && !showimplicit {
            return self.get_rule_expr_paren(arg, false, node);
        }
        self.get_coercion_expr(arg, resulttype, resulttypmod, node)
    }

    /// `get_coercion_expr`: `(arg)::type`, for the cast node `parent`.
    fn get_coercion_expr(
        &mut self,
        arg: &Expr,
        resulttype: Oid,
        resulttypmod: i32,
        parent: &Expr,
    ) -> Result<()> {
        match arg {
            // A constant of the type with no modifier under a cast that
            // gives the modifier prints with no type of its own.
            Expr::Typed(typed)
                if matches!(
                    &**typed,
                    Typed::Const { ty, .. } if ty.id.0 == resulttype && ty.modifier.0 == -1
                ) =>
            {
                let Typed::Const {
                    value,
                    ty,
                    collation,
                } = &**typed
                else {
                    unreachable!("the guard matched a constant");
                };
                self.get_const_expr(value, *ty, *collation, -1)?;
            }
            _ => {
                self.open_paren();
                self.get_rule_expr_paren(arg, false, parent)?;
                self.close_paren();
            }
        }
        let name = self
            .typer
            .format_type_with_typemod(resulttype, resulttypmod)
            .map_err(engine_error)?;
        self.buf.push_str(&format!("::{name}"));
        Ok(())
    }

    /// `get_const_expr`. `showtype` is -1 for no type, 0 for the type when
    /// the parser would not give the constant its type, 1 for the type.
    fn get_const_expr(
        &mut self,
        value: &ast::Datum,
        ty: ast::DialectType,
        collation: ast::CollationId,
        showtype: i32,
    ) -> Result<()> {
        let consttype = ty.id.0;
        let Some(extval) = crate::values::datum_text(value, consttype, self.conn)? else {
            // A NULL always has its type, so that it is read as the same
            // type again.
            self.buf.push_str("NULL");
            if showtype >= 0 {
                let name = self
                    .typer
                    .format_type_with_typemod(consttype, ty.modifier.0)
                    .map_err(engine_error)?;
                self.buf.push_str(&format!("::{name}"));
                self.get_const_collation(consttype, collation)?;
            }
            return Ok(());
        };
        let mut needlabel = false;
        match consttype {
            INT4OID => {
                // A negative integer has quotes and its type, so that it
                // reads as a constant and not as `-` and a constant.
                if extval.starts_with('-') {
                    self.buf.push_str(&format!("'{extval}'"));
                    needlabel = true;
                } else {
                    self.buf.push_str(&extval);
                }
            }
            NUMERICOID => {
                // A numeric that looks like a float constant (with a point
                // or an exponent, and no sign) reads as a numeric.
                if extval.starts_with(|c: char| c.is_ascii_digit())
                    && extval.contains(['e', 'E', '.'])
                {
                    self.buf.push_str(&extval);
                } else {
                    self.buf.push_str(&format!("'{extval}'"));
                    needlabel = true;
                }
            }
            BOOLOID => self
                .buf
                .push_str(if extval == "t" { "true" } else { "false" }),
            // simple_quote_literal with standard_conforming_strings on.
            _ => self
                .buf
                .push_str(&format!("'{}'", extval.replace('\'', "''"))),
        }
        if showtype < 0 {
            return Ok(());
        }
        match consttype {
            BOOLOID | UNKNOWNOID => needlabel = false,
            INT4OID => {}
            // A float constant reads as a numeric, but not with a modifier.
            NUMERICOID => needlabel |= ty.modifier.0 >= 0,
            _ => needlabel = true,
        }
        if needlabel || showtype > 0 {
            let name = self
                .typer
                .format_type_with_typemod(consttype, ty.modifier.0)
                .map_err(engine_error)?;
            self.buf.push_str(&format!("::{name}"));
        }
        self.get_const_collation(consttype, collation)
    }

    /// `get_const_collation`: COLLATE when the collation of the constant is
    /// not the collation of its type.
    fn get_const_collation(&mut self, consttype: Oid, collation: ast::CollationId) -> Result<()> {
        if collation.0 != 0 && collation.0 != self.typer.type_collation(consttype) {
            let name = self
                .typer
                .generate_collation_name(collation.0)
                .map_err(engine_error)?;
            self.buf.push_str(&format!(" COLLATE {name}"));
        }
        Ok(())
    }

    /// `get_func_expr` of `node`, a call of the function `funcid`.
    fn get_func_expr(
        &mut self,
        node: &Expr,
        funcid: Oid,
        args: &[Expr],
        result: ast::DialectType,
        format: ast::CoercionForm,
        showimplicit: bool,
    ) -> Result<()> {
        if format == ast::CoercionForm::ImplicitCast && !showimplicit {
            return self.get_rule_expr_paren(&args[0], false, node);
        }
        if matches!(
            format,
            ast::CoercionForm::ExplicitCast | ast::CoercionForm::ImplicitCast
        ) {
            // exprIsLengthCoercion: the second argument of a cast function
            // with two or three arguments is the modifier.
            let typmod = match args {
                [_, Expr::Typed(second), ..] if args.len() <= 3 => match &**second {
                    Typed::Const {
                        value: ast::Datum::Integer(typmod),
                        ty,
                        ..
                    } if ty.id.0 == INT4OID => {
                        i32::try_from(*typmod).expect("a constant of type integer fits in an i32")
                    }
                    _ => -1,
                },
                _ => -1,
            };
            return self.get_coercion_expr(&args[0], result.id.0, typmod, node);
        }
        if format == ast::CoercionForm::SqlSyntax && self.get_func_sql_syntax(node, funcid, args)? {
            return Ok(());
        }
        let argtypes = args
            .iter()
            .map(|arg| self.expr_type(arg).map(|(ty, _)| ty))
            .collect::<Result<Vec<_>>>()?;
        // funcvariadic is false and no argument is a NamedArgExpr: the
        // translator refuses a call that writes VARIADIC or names an
        // argument (FIXME(pg-variadic) in translate_func_call), so the typed
        // node keeps neither. When it accepts them, the node needs both
        // (funcvariadic and NamedArgExpr), and they go to
        // generate_function_name and to the list below.
        let (name, use_variadic) = self
            .typer
            .generate_function_name(funcid, &argtypes, false)
            .map_err(engine_error)?;
        self.buf.push_str(&format!("{name}("));
        for (position, arg) in args.iter().enumerate() {
            if position > 0 {
                self.buf.push_str(", ");
            }
            if use_variadic && position + 1 == args.len() {
                self.buf.push_str("VARIADIC ");
            }
            self.get_rule_expr(arg, true)?;
        }
        self.buf.push(')');
        Ok(())
    }

    /// `get_func_sql_syntax` of `node`: a call that SQL writes with
    /// keywords, as the grammar read it. False for a function that it does
    /// not know.
    fn get_func_sql_syntax(&mut self, node: &Expr, funcid: Oid, args: &[Expr]) -> Result<bool> {
        let (proname, namespace) = self.typer.function_name(funcid).map_err(engine_error)?;
        if namespace != PG_CATALOG_NAMESPACE {
            return Ok(false);
        }
        let argtypes = args
            .iter()
            .map(|arg| self.expr_type(arg).map(|(ty, _)| ty))
            .collect::<Result<Vec<_>>>()?;
        match (proname.as_str(), args) {
            // AT TIME ZONE, with the arguments in the other order.
            ("timezone", [zone, value]) => {
                self.buf.push('(');
                self.get_rule_expr_paren(value, false, node)?;
                self.buf.push_str(" AT TIME ZONE ");
                self.get_rule_expr_paren(zone, false, node)?;
                self.buf.push(')');
            }
            ("timezone", [value]) => {
                self.buf.push('(');
                self.get_rule_expr_paren(value, false, node)?;
                self.buf.push_str(" AT LOCAL)");
            }
            ("overlaps", [a, b, c, d]) => {
                self.buf.push_str("((");
                self.get_rule_expr(a, false)?;
                self.buf.push_str(", ");
                self.get_rule_expr(b, false)?;
                self.buf.push_str(") OVERLAPS (");
                self.get_rule_expr(c, false)?;
                self.buf.push_str(", ");
                self.get_rule_expr(d, false)?;
                self.buf.push_str("))");
            }
            ("extract", [field, source]) => {
                self.buf.push_str("EXTRACT(");
                self.buf.push_str(&const_text(field));
                self.buf.push_str(" FROM ");
                self.get_rule_expr(source, false)?;
                self.buf.push(')');
            }
            ("is_normalized", [arg, rest @ ..]) => {
                self.buf.push('(');
                self.get_rule_expr_paren(arg, false, node)?;
                self.buf.push_str(" IS");
                if let [form] = rest {
                    self.buf.push(' ');
                    self.buf.push_str(&const_text(form));
                }
                self.buf.push_str(" NORMALIZED)");
            }
            ("pg_collation_for", [arg]) => {
                self.buf.push_str("COLLATION FOR (");
                self.get_rule_expr(arg, false)?;
                self.buf.push(')');
            }
            ("normalize", [arg, rest @ ..]) => {
                self.buf.push_str("NORMALIZE(");
                self.get_rule_expr(arg, false)?;
                if let [form] = rest {
                    self.buf.push_str(", ");
                    self.buf.push_str(&const_text(form));
                }
                self.buf.push(')');
            }
            ("overlay", [a, b, c, rest @ ..]) if rest.len() <= 1 => {
                self.buf.push_str("OVERLAY(");
                self.get_rule_expr(a, false)?;
                self.buf.push_str(" PLACING ");
                self.get_rule_expr(b, false)?;
                self.buf.push_str(" FROM ");
                self.get_rule_expr(c, false)?;
                if let [d] = rest {
                    self.buf.push_str(" FOR ");
                    self.get_rule_expr(d, false)?;
                }
                self.buf.push(')');
            }
            // Extra parentheses, because the arguments are b_expr in the
            // grammar.
            ("position", [string, substring]) => {
                self.buf.push_str("POSITION((");
                self.get_rule_expr(substring, false)?;
                self.buf.push_str(") IN (");
                self.get_rule_expr(string, false)?;
                self.buf.push_str("))");
            }
            // The forms with integer positions. `substring(text, text)` is
            // not one of them, and prints as a call.
            ("substring", [string, from, rest @ ..])
                if rest.len() <= 1 && argtypes[1] == INT4OID =>
            {
                self.buf.push_str("SUBSTRING(");
                self.get_rule_expr(string, false)?;
                self.buf.push_str(" FROM ");
                self.get_rule_expr(from, false)?;
                if let [count] = rest {
                    self.buf.push_str(" FOR ");
                    self.get_rule_expr(count, false)?;
                }
                self.buf.push(')');
            }
            ("substring", [string, pattern, escape]) => {
                self.buf.push_str("SUBSTRING(");
                self.get_rule_expr(string, false)?;
                self.buf.push_str(" SIMILAR ");
                self.get_rule_expr(pattern, false)?;
                self.buf.push_str(" ESCAPE ");
                self.get_rule_expr(escape, false)?;
                self.buf.push(')');
            }
            (trim @ ("btrim" | "ltrim" | "rtrim"), [string, rest @ ..]) if rest.len() <= 1 => {
                self.buf.push_str(match trim {
                    "btrim" => "TRIM(BOTH",
                    "ltrim" => "TRIM(LEADING",
                    _ => "TRIM(TRAILING",
                });
                if let [characters] = rest {
                    self.buf.push(' ');
                    self.get_rule_expr(characters, false)?;
                }
                self.buf.push_str(" FROM ");
                self.get_rule_expr(string, false)?;
                self.buf.push(')');
            }
            ("system_user", []) => self.buf.push_str("SYSTEM_USER"),
            _ => return Ok(false),
        }
        Ok(true)
    }

    /// The CASE case of get_rule_expr, with the newlines and the indent of
    /// PRETTYFLAG_INDENT.
    fn get_case_expr(
        &mut self,
        arg: Option<&Expr>,
        whens: &[(Expr, Expr)],
        default: Option<&Expr>,
    ) -> Result<()> {
        self.append_context_keyword("CASE", 0, PRETTYINDENT_VAR, 0);
        if let Some(arg) = arg {
            self.buf.push(' ');
            self.get_rule_expr(arg, true)?;
        }
        for (condition, result) in whens {
            let mut w = condition;
            // With an argument, each WHEN is `CaseTestExpr = value`, maybe
            // with an implicit cast above the CaseTestExpr. Only the value
            // is printed.
            if arg.is_some() {
                if let Expr::Typed(typed) = condition {
                    if let Typed::Op { args, .. } = &**typed {
                        if let [left, right] = args.as_slice() {
                            if is_case_test(strip_implicit_coercions(left)) {
                                w = right;
                            }
                        }
                    }
                }
            }
            self.append_context_keyword("WHEN ", 0, 0, 0);
            self.get_rule_expr(w, false)?;
            self.buf.push_str(" THEN ");
            self.get_rule_expr(result, true)?;
        }
        let Some(default) = default else {
            unreachable!("parse analysis gives each CASE an ELSE");
        };
        self.append_context_keyword("ELSE ", 0, 0, 0);
        self.get_rule_expr(default, true)?;
        self.append_context_keyword("END", -PRETTYINDENT_VAR, 0, 0);
        Ok(())
    }

    /// `appendContextKeyword` with PRETTYFLAG_INDENT: a new line, the
    /// indent, and `keyword`.
    fn append_context_keyword(
        &mut self,
        keyword: &str,
        indent_before: i32,
        indent_after: i32,
        indent_plus: i32,
    ) {
        self.indent_level += indent_before;
        // removeStringInfoSpaces.
        let kept = self.buf.trim_end_matches(' ').len();
        self.buf.truncate(kept);
        self.buf.push('\n');
        let indent_amount = if self.indent_level < PRETTYINDENT_LIMIT {
            self.indent_level.max(0) + indent_plus
        } else {
            // Deep levels indent less, and wrap, so that the indent does
            // not grow without limit.
            let amount = PRETTYINDENT_LIMIT
                + (self.indent_level - PRETTYINDENT_LIMIT) / (PRETTYINDENT_STD / 2);
            amount % PRETTYINDENT_LIMIT + indent_plus
        };
        self.buf.push_str(
            &" ".repeat(usize::try_from(indent_amount).expect("the indent is not negative")),
        );
        self.buf.push_str(keyword);
        self.indent_level = (self.indent_level + indent_after).max(0);
    }
}

/// The operands of `node` when it is an operator (OpExpr).
fn op_args(node: &Expr) -> Option<&[Expr]> {
    let Expr::Typed(typed) = node else {
        return None;
    };
    match &**typed {
        Typed::Op { args, .. } => Some(args),
        _ => None,
    }
}

/// The parents of isSimpleNode that make a BoolExpr, a test or an operator
/// below them simple: a node with its own parentheses or with other
/// separators between its parts. A call of a function has its own
/// parentheses unless it is printed as a cast or with the keywords of SQL.
fn separates_its_parts(parent: &Expr) -> bool {
    let Expr::Typed(typed) = parent else {
        return false;
    };
    match &**typed {
        Typed::Func { format, .. } => *format == ast::CoercionForm::ExplicitCall,
        Typed::SubscriptingRef { .. }
        | Typed::Array { .. }
        | Typed::Row { .. }
        | Typed::Coalesce { .. }
        | Typed::MinMax { .. }
        | Typed::NullIf { .. }
        | Typed::Aggregate { .. }
        | Typed::Case { .. } => true,
        _ => false,
    }
}

/// The text of a constant of type text that the grammar writes as a
/// keyword argument, such as the field of EXTRACT.
fn const_text(expr: &Expr) -> String {
    match expr {
        Expr::Typed(typed) => match &**typed {
            Typed::Const {
                value: ast::Datum::Text(text),
                ..
            } => text.clone(),
            other => unreachable!("the grammar writes a text constant here, not {other:?}"),
        },
        other => unreachable!("the grammar writes a text constant here, not {other:?}"),
    }
}

/// `strip_implicit_coercions`.
fn strip_implicit_coercions(expr: &Expr) -> &Expr {
    let Expr::Typed(typed) = expr else {
        return expr;
    };
    match &**typed {
        Typed::Func {
            args,
            format: ast::CoercionForm::ImplicitCast,
            ..
        } => strip_implicit_coercions(&args[0]),
        Typed::Relabel {
            arg,
            format: ast::CoercionForm::ImplicitCast,
            ..
        }
        | Typed::CoerceViaIo {
            arg,
            format: ast::CoercionForm::ImplicitCast,
            ..
        }
        | Typed::ArrayCoerce {
            arg,
            format: ast::CoercionForm::ImplicitCast,
            ..
        }
        | Typed::CoerceToDomain {
            arg,
            format: ast::CoercionForm::ImplicitCast,
            ..
        } => strip_implicit_coercions(arg),
        _ => expr,
    }
}

fn is_case_test(expr: &Expr) -> bool {
    matches!(expr, Expr::Typed(typed) if matches!(&**typed, Typed::CaseTest { .. }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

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

    /// The table `name` of the schema `public`, and the schema.
    fn table(conn: &crate::PgConnection, name: &str) -> (NamespaceId, Arc<Table>) {
        let schema = conn.inner().current_schema();
        let public = schema.namespace_named("public").unwrap();
        (public, schema.get_table(public, name).unwrap())
    }

    /// The condition `condition` as the PostgreSQL translator reads it in
    /// the WHERE clause of a query of `table`.
    fn condition(table: &str, condition: &str) -> Expr {
        let sql = format!("SELECT 1 FROM {table} WHERE {condition}");
        let parsed = turso_pg_parser::parse(&sql).unwrap();
        let stmt = turso_pg_parser::translator::PostgreSQLTranslator::new()
            .translate(&parsed)
            .unwrap();
        let ast::Stmt::Select(select) = stmt else {
            panic!("{sql} is a query");
        };
        let ast::OneSelect::Select { where_clause, .. } = select.body.select else {
            panic!("{sql} is a simple query");
        };
        *where_clause.unwrap()
    }

    /// The text that the printer gives each CHECK of the table `zq`, in
    /// the order of the table.
    fn checks(conn: &crate::PgConnection) -> Vec<Result<String>> {
        let (namespace, table) = table(conn, "zq");
        let Table::BTree(btree) = &*table else {
            panic!("zq is a table");
        };
        btree
            .check_constraints
            .iter()
            .map(|check| {
                print_stored_expression(
                    conn.inner(),
                    namespace,
                    AnalyzedExpression::Check(&table),
                    &check.expr,
                    PrintMode::PLAIN,
                )
            })
            .collect()
    }

    /// The pairs are a CHECK and what PostgreSQL 18's pg_get_constraintdef
    /// prints in `CHECK (...)` for it.
    #[test]
    fn checks_print_as_postgres_prints_them() {
        let cases = [
            ("CASE id WHEN 1 THEN true ELSE false END", "\nCASE id\n    WHEN 1 THEN true\n    ELSE false\nEND"),
            ("CASE WHEN id > 1 THEN true END", "\nCASE\n    WHEN (id > 1) THEN true\n    ELSE NULL::boolean\nEND"),
            ("substring(s from 2 for 3) <> 'x'", "(SUBSTRING(s FROM 2 FOR 3) <> 'x'::text)"),
            ("trim(s) <> ''", "(TRIM(BOTH FROM s) <> ''::text)"),
            ("extract(year from ts) > 2000", "(EXTRACT(year FROM ts) > (2000)::numeric)"),
            ("position('a' in s) > 0", "(POSITION(('a'::text) IN (s)) > 0)"),
            ("arr[1] > 0", "(arr[1] > 0)"),
            ("arr[1:2] IS NOT NULL", "(arr[1:2] IS NOT NULL)"),
            ("b IS NOT TRUE", "(b IS NOT TRUE)"),
            ("id IS DISTINCT FROM 2", "(id IS DISTINCT FROM 2)"),
            ("nullif(id, 2) > 0", "(NULLIF(id, 2) > 0)"),
            ("greatest(id, 2) > 0", "(GREATEST(id, 2) > 0)"),
            ("ts AT TIME ZONE 'UTC' > '2000-01-01'", "((ts AT TIME ZONE 'UTC'::text) > '2000-01-01 00:00:00'::timestamp without time zone)"),
            ("id::text <> 'x'", "((id)::text <> 'x'::text)"),
            ("s::int > 0", "((s)::integer > 0)"),
            ("v::varchar(3) <> 'x'", "(((v)::character varying(3))::text <> 'x'::text)"),
            ("ARRAY[1,2] <> arr", "(ARRAY[1, 2] <> arr)"),
            ("NOT b", "(NOT b)"),
            ("id NOT BETWEEN 1 AND 3", "((id < 1) OR (id > 3))"),
            ("s ~ 'a'", "(s ~ 'a'::text)"),
            ("nm > 1.5", "(nm > 1.5)"),
            ("row(id, n) IS NOT NULL", "(ROW(id, n) IS NOT NULL)"),
            ("int4(2.5) > 0", "(int4(2.5) > 0)"),
            ("s COLLATE \"C\" > 'a'", "((s COLLATE \"C\") > 'a'::text)"),
            ("s IS NULL OR id > 0 AND id < 5", "((s IS NULL) OR ((id > 0) AND (id < 5)))"),
            ("COALESCE(n, id) > 0", "(COALESCE(n, (id)::bigint) > 0)"),
        ];
        let conn = connection();
        let columns = "id int, n bigint, s text, v varchar(10), arr int[], ts timestamptz, \
                       b bool, nm numeric(5,2)";
        let constraints: Vec<String> = cases
            .iter()
            .map(|(check, _)| format!("CHECK ({check})"))
            .collect();
        conn.execute(format!(
            "CREATE TABLE zq ({columns}, {})",
            constraints.join(", ")
        ))
        .unwrap();
        for ((check, expected), printed) in cases.iter().zip(checks(&conn)) {
            assert_eq!(printed.unwrap(), *expected, "{check}");
        }
    }

    /// The pairs are a DEFAULT and what PostgreSQL 18's pg_get_expr prints
    /// for it.
    #[test]
    fn defaults_print_as_postgres_prints_them() {
        let cases = [
            ("int DEFAULT -1", "'-1'::integer"),
            ("int DEFAULT prdep(NULL)", "prdep(NULL::integer)"),
            ("numeric DEFAULT 1e3", "'1000'::numeric"),
            ("text DEFAULT 'x'", "'x'::text"),
            ("timestamptz DEFAULT now()", "now()"),
            ("int DEFAULT prs.g(5)", "prs.g((5)::bigint)"),
            ("char(3) DEFAULT 'ab'", "'ab'::bpchar"),
            ("bool DEFAULT true", "true"),
            ("text DEFAULT CURRENT_USER", "CURRENT_USER"),
            (
                "timestamptz DEFAULT CURRENT_TIMESTAMP(2)",
                "CURRENT_TIMESTAMP(2)",
            ),
            ("int[] DEFAULT '{}'", "'{}'::integer[]"),
            ("int DEFAULT 1 + 2", "(1 + 2)"),
            ("bigint DEFAULT 7", "7"),
            ("varchar(5) DEFAULT 'q'", "'q'::character varying"),
            // A function with a variadic parameter of an array type has its
            // last arguments in an array, which prints after VARIADIC. A
            // variadic "any" keeps its arguments.
            (
                "jsonb DEFAULT jsonb_extract_path('{}', 'a', 'b')",
                "jsonb_extract_path('{}'::jsonb, VARIADIC ARRAY['a'::text, 'b'::text])",
            ),
            (
                "text DEFAULT concat_ws(',', 'a', 'b')",
                "concat_ws(','::text, 'a', 'b')",
            ),
        ];
        let conn = connection();
        let columns: Vec<String> = cases
            .iter()
            .enumerate()
            .map(|(i, (column, _))| format!("c{i} {column}"))
            .collect();
        conn.execute(format!(
            "CREATE SCHEMA prs; \
             CREATE FUNCTION prs.g(bigint) RETURNS int LANGUAGE sql AS 'SELECT 1'; \
             CREATE FUNCTION prdep(int) RETURNS int LANGUAGE sql AS 'SELECT $1 + 1'; \
             CREATE TABLE zd ({})",
            columns.join(", ")
        ))
        .unwrap();
        let (namespace, table) = table(&conn, "zd");
        for ((written, expected), column) in cases.iter().zip(table.columns()) {
            let printed = print_stored_expression(
                conn.inner(),
                namespace,
                AnalyzedExpression::Default(column),
                column.default.as_deref().unwrap(),
                PrintMode::PLAIN,
            );
            assert_eq!(printed.unwrap(), *expected, "{written}");
        }
    }

    /// The pairs are a condition of a policy and what PostgreSQL 18's
    /// pg_get_expr prints for it. A FROM-less subquery prints as
    /// get_query_def prints it, with the name of the column from
    /// FigureColname, and a column of the table in it has the name of the
    /// table.
    #[test]
    fn policy_conditions_with_a_from_less_subquery_print_as_postgres_prints_them() {
        let conn = connection();
        conn.execute(
            "CREATE SCHEMA auth; \
             CREATE FUNCTION auth.uid() RETURNS uuid LANGUAGE sql AS 'SELECT NULL::uuid'; \
             CREATE TABLE p (user_id uuid, team int, owner text)",
        )
        .unwrap();
        let (namespace, table) = table(&conn, "p");
        for (written, expected) in [
            (
                "user_id = (SELECT auth.uid())",
                "(user_id = ( SELECT auth.uid() AS uid))",
            ),
            (
                "(SELECT auth.uid()) = user_id",
                "(( SELECT auth.uid() AS uid) = user_id)",
            ),
            ("team IN (SELECT 1)", "(team IN ( SELECT 1))"),
            ("team NOT IN (SELECT 1)", "(NOT (team IN ( SELECT 1)))"),
            // PostgreSQL prints `= ANY (subquery)` as IN (get_sublink_expr).
            ("team = ANY (SELECT 1)", "(team IN ( SELECT 1))"),
            // The test converts the column of the subquery, and the
            // conversion is not printed.
            ("team::oid IN (SELECT 1)", "((team)::oid IN ( SELECT 1))"),
            (
                "team::oid IN (SELECT 1::int8)",
                "((team)::oid IN ( SELECT (1)::bigint AS int8))",
            ),
            ("owner = (SELECT owner)", "(owner = ( SELECT p.owner))"),
            (
                "owner = (SELECT current_user)",
                "(owner = ( SELECT CURRENT_USER AS \"current_user\"))",
            ),
            (
                "team = (SELECT team + 1)",
                "(team = ( SELECT (p.team + 1)))",
            ),
        ] {
            let printed = print_stored_expression(
                conn.inner(),
                namespace,
                AnalyzedExpression::Policy(&table),
                &condition("p", written),
                PrintMode::PLAIN,
            );
            assert_eq!(printed.unwrap(), expected, "{written}");
        }
    }

    /// A subquery that is not `(SELECT value)` with no other clause is
    /// refused with 0A000 where it is printed.
    #[test]
    fn other_subqueries_of_a_policy_are_refused() {
        let conn = connection();
        conn.execute("CREATE TABLE p (team int); CREATE TABLE q (team int)")
            .unwrap();
        let (namespace, table) = table(&conn, "p");
        for written in [
            "team = (SELECT team FROM q)",
            "team IN (SELECT team FROM q)",
            "EXISTS (SELECT 1 FROM q)",
            "team < ANY (SELECT 1)",
            "team = (SELECT (SELECT 1))",
        ] {
            let error = print_stored_expression(
                conn.inner(),
                namespace,
                AnalyzedExpression::Policy(&table),
                &condition("p", written),
                PrintMode::PLAIN,
            )
            .unwrap_err();
            assert_eq!(
                crate::error::sqlstate(&error),
                "0A000",
                "{written}: {error}"
            );
        }
    }
}
