// Translated from PostgreSQL 18.4, src/backend/utils/adt/ruleutils.c. See licenses/postgres-license.md.

//! Port of ruleutils.c: prints a stored expression as `pg_get_expr`,
//! `pg_get_constraintdef`, `pg_get_indexdef` and `pg_policies.qual` do.
//!
//! It prints the typed tree of [turso_core::Connection::analyze_stored_expression].
//! Names are qualified only when the session's search_path does not find them.

use std::sync::Arc;

use std::collections::BTreeMap;

use crate::attributes::{AttrNumber, ColumnNumbers};
use crate::functions::lsyscache::UNKNOWNOID;
use crate::node_tree::NodeTree;
use crate::typing::{Oid, TyperState};
use turso_core::ast::{self, Expr, Typed};
use turso_core::schema::Table;
use turso_core::{AnalyzedExpression, Connection, LimboError, NamespaceId, Result, WalkControl};
use turso_pg_parser::quote_identifier;

use crate::functions::error::{ereport, ERRCODE_INTERNAL_ERROR, ERRCODE_INVALID_PARAMETER_VALUE};

/// `PRETTYINDENT_STD`.
const PRETTYINDENT_STD: i32 = 8;
/// `PRETTYINDENT_VAR`.
const PRETTYINDENT_VAR: i32 = 4;
/// `PRETTYINDENT_LIMIT`.
const PRETTYINDENT_LIMIT: i32 = 40;

const BOOLOID: Oid = 16;
const INT4OID: Oid = 23;
const NUMERICOID: Oid = 1700;
const RECORDOID: Oid = 2249;
const PG_CATALOG_NAMESPACE: Oid = 11;

/// Returns the 0A000 error for an expression that this port cannot print yet.
// FIXME(pg-ruleutils): each caller is a get_rule_expr node that is not ported yet.
fn unprintable(what: &str) -> LimboError {
    crate::environment::unsupported(format!("printing {what} is not supported"))
}

/// A catalog cell for an unprintable expression. Reading it fails with 0A000.
pub(crate) fn unprintable_cell() -> turso_core::Value {
    crate::catalog_columns::unsupported_cell("printing this expression as PostgreSQL prints it")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PrintMode {
    /// pg_get_expr's `pretty` (PRETTYFLAG_PAREN and PRETTYFLAG_SCHEMA).
    pub(crate) pretty: bool,
    /// Writes a CASE on several lines (PRETTYFLAG_INDENT).
    pub(crate) indent: bool,
    pub(crate) relation: NamedRelation,
}

/// The relation that names the columns: pg_get_expr's `relid`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NamedRelation {
    /// The expression's own relation.
    Own,
    /// `relid` 0. Reading a column is an error.
    None,
    Oid(Oid),
}

impl PrintMode {
    /// Not pretty, with columns named by the expression's own table.
    /// pg_get_constraintdef and the catalog views print this way.
    pub(crate) const PLAIN: PrintMode = PrintMode {
        pretty: false,
        indent: true,
        relation: NamedRelation::Own,
    };

    /// `deparse_expression`, which writes `pg_type.typdefault`.
    pub(crate) const ONE_LINE: PrintMode = PrintMode {
        indent: false,
        ..Self::PLAIN
    };
}

/// Prints a stored expression of a table in `namespace` as `pg_get_expr` does.
pub(crate) fn print_stored_expression(
    conn: &Connection,
    namespace: NamespaceId,
    what: AnalyzedExpression<'_>,
    expr: &Expr,
    mode: PrintMode,
) -> Result<String> {
    Ok(deparse_expressions(conn, namespace, what, &[expr], mode)?.text)
}

/// Prints one index key as pg_get_indexdef does: in parentheses unless it looks
/// like a function call.
/// Example: PostgreSQL prints the keys `lower((a)::text)` and `((a + b))`.
pub(crate) fn print_index_key(
    conn: &Connection,
    namespace: NamespaceId,
    table: &Table,
    expr: &Expr,
    mode: PrintMode,
) -> Result<String> {
    let what = AnalyzedExpression::IndexKey(table);
    deparse_expressions(conn, namespace, what, &[expr], mode).map(index_key_text)
}

/// [print_index_key] for the stored expression `tree` of a key of an index of
/// the table `own`, whose columns have the numbers that come with it.
pub(crate) fn print_index_key_tree(
    conn: &Connection,
    tree: &NodeTree,
    own: (&Table, &ColumnNumbers),
    mode: PrintMode,
) -> Result<String> {
    deparse_node_trees(conn, std::slice::from_ref(tree), Some(own), mode).map(index_key_text)
}

/// The text of the one index key that `key` has, as pg_get_indexdef prints it.
fn index_key_text(key: Deparsed) -> String {
    if looks_like_function(&key.analyzed[0]) {
        key.text
    } else {
        format!("({})", key.text)
    }
}

/// Port of `looks_like_function`.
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
        // PostgreSQL also lists XmlExpr and JsonExpr. The typed tree has neither.
        Typed::NullIf { .. }
        | Typed::Coalesce { .. }
        | Typed::MinMax { .. }
        | Typed::SqlValueFunction { .. } => true,
        _ => false,
    }
}

struct Deparsed {
    analyzed: Vec<Expr>,
    text: String,
}

/// `deparse_expression_pretty` of `exprs`. Several expressions print as a List,
/// joined by commas.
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
        | AnalyzedExpression::IndexPredicate(table)
        | AnalyzedExpression::TriggerWhen(table) => Some(table),
        AnalyzedExpression::Default(_) | AnalyzedExpression::DomainCheck => None,
    };
    let mut sublinks = vec![];
    let mut analyzed = Vec::with_capacity(exprs.len());
    for expr in exprs {
        let mut expr = (*expr).clone();
        if let AnalyzedExpression::Policy(table) = what {
            let analyze_stored =
                |what: AnalyzedExpression<'_>, expr: &Expr| analyze(conn, namespace, what, expr);
            replace_sublinks(
                &analyze_stored,
                table,
                &mut expr,
                &mut sublinks,
                Nested::Refuse,
            )?;
        }
        analyzed.push(analyze(conn, namespace, what, &expr)?);
    }
    // `pull_varnos`: a column that a subquery reads counts too.
    let mut reads_a_column = false;
    let values = sublinks.iter().map(|sublink| &sublink.value);
    for expr in analyzed.iter().chain(values) {
        turso_core::walk_expr(expr, &mut |node: &Expr| {
            reads_a_column |= matches!(node, Expr::Column { .. });
            Ok(WalkControl::Continue)
        })?;
    }
    let named;
    // The numbers of the columns of the table of the expression and of the
    // relation that names them, when the two are not the same relation.
    let mut numbers = None;
    let names = match mode.relation {
        NamedRelation::Own => table,
        NamedRelation::None if reads_a_column => {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                "expression contains variables",
            ));
        }
        NamedRelation::Oid(relid) if reads_a_column => {
            let named_numbers;
            (named, named_numbers) = named_relation(conn, relid)?;
            let schema = conn.current_schema();
            // An engine table has no class row: its numbers are its
            // positions, as in the relation that names the columns.
            let own_numbers = table
                .zip(crate::classes::class_catalog(&schema))
                .and_then(|(table, classes)| classes.get_by_name(namespace, table.name()))
                .map(|class| class.columns.clone());
            numbers = own_numbers.map(|own| (own, named_numbers));
            Some(&*named)
        }
        NamedRelation::None | NamedRelation::Oid(_) => None,
    };
    let columns = Columns {
        table,
        types: None,
        names,
        numbers,
    };
    print_analyzed(conn, columns, analyzed, &sublinks, mode)
}

/// What the printer must know about the columns that an expression reads:
/// the type of each column and its name.
struct Columns<'a> {
    /// The table of the expression. The printer takes the type of a column
    /// from it, but only when `types` is None.
    table: Option<&'a Table>,
    /// The type of the column at each position. A saved tree brings the types
    /// of its columns with it, and they are here.
    types: Option<&'a BTreeMap<usize, ast::ValueType>>,
    /// The relation that gives the names of the columns. It is `table`, or
    /// the relation that the caller of `pg_get_expr` gave.
    names: Option<&'a Table>,
    /// Two lists of column numbers: first for the columns that the
    /// expression reads, then for the columns of `names`.
    ///
    /// They are needed when the same column is at one position in the
    /// expression and at another position in `names`. PostgreSQL saves the
    /// number of a column in an expression, not its position. So the printer
    /// takes the number of the column and looks for the column of `names`
    /// that has this number.
    numbers: Option<(ColumnNumbers, ColumnNumbers)>,
}

/// Prints the typed trees `analyzed` as SQL text. `columns` says what the
/// printer must know about their columns. `sublinks` has the subqueries
/// that the trees use.
fn print_analyzed(
    conn: &Connection,
    columns: Columns<'_>,
    analyzed: Vec<Expr>,
    sublinks: &[SubLink],
    mode: PrintMode,
) -> Result<Deparsed> {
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
        columns,
        sublinks,
        buf: String::new(),
        indent_level: 0,
        varprefix: false,
        pretty: mode.pretty,
        indent: mode.indent,
    };
    printer.get_rule_expr_list(&analyzed.iter().collect::<Vec<_>>(), false)?;
    let text = printer.buf;
    Ok(Deparsed { analyzed, text })
}

/// Prints the saved WHEN condition `when` of a trigger on `table`, as
/// pg_get_triggerdef_worker does with get_rule_expr. `numbers` has the number
/// of each column of the table.
pub(crate) fn print_trigger_when(
    conn: &Connection,
    when: &NodeTree,
    table: &Table,
    numbers: &ColumnNumbers,
    pretty: bool,
) -> Result<String> {
    let typer = crate::sql_functions::searching_typer(conn, &conn.current_schema());
    let analyzed = when
        .analyzed(numbers)
        .expect("a column that a WHEN condition reads is not dropped");
    let mut printer = Printer {
        conn,
        typer,
        columns: Columns {
            table: Some(table),
            types: None,
            names: Some(table),
            numbers: None,
        },
        sublinks: &[],
        buf: String::new(),
        // The deparse context of pg_get_triggerdef_worker.
        indent_level: PRETTYINDENT_STD,
        varprefix: true,
        pretty,
        indent: true,
    };
    printer.get_rule_expr(&analyzed, false)?;
    Ok(printer.buf)
}

/// Prints the saved tree `tree` as SQL text, as `pg_get_expr` does.
///
/// `own` is the table of the expression, with the number of each of its
/// columns. It is needed only when `mode` says that the names of the columns
/// come from the table of the expression.
pub(crate) fn print_node_tree(
    conn: &Connection,
    tree: &NodeTree,
    own: Option<(&Table, &ColumnNumbers)>,
    mode: PrintMode,
) -> Result<String> {
    print_node_trees(conn, std::slice::from_ref(tree), own, mode)
}

/// The same as [print_node_tree], for several expressions of one table.
/// The answer has the expressions with a comma between them.
pub(crate) fn print_node_trees(
    conn: &Connection,
    trees: &[NodeTree],
    own: Option<(&Table, &ColumnNumbers)>,
    mode: PrintMode,
) -> Result<String> {
    Ok(deparse_node_trees(conn, trees, own, mode)?.text)
}

/// Does the work of [print_node_tree]. It is the port of
/// `deparse_expression_pretty` of PostgreSQL for saved trees.
///
/// A saved tree has the number and the type of each column that it reads,
/// as a `Var` of PostgreSQL has. So the printer does not need the table of
/// the expression. It needs only a relation to get a name for each column
/// number, and `mode` says which relation that is.
fn deparse_node_trees(
    conn: &Connection,
    trees: &[NodeTree],
    own: Option<(&Table, &ColumnNumbers)>,
    mode: PrintMode,
) -> Result<Deparsed> {
    // To print, put each column at a simple position: the column with the
    // number n goes to the position n - 1. Example: column 3 is at position 2.
    let position = |number: AttrNumber| (number.stored() - 1) as usize;
    let types: BTreeMap<usize, ast::ValueType> = trees
        .iter()
        .flat_map(NodeTree::column_types)
        .map(|(number, ty)| (position(*number), *ty))
        .collect();
    let last = types.keys().next_back().map_or(0, |position| position + 1);
    let numbers = ColumnNumbers::of_new_relation(last);
    let analyzed: Vec<Expr> = trees
        .iter()
        .map(|tree| {
            tree.analyzed(&numbers)
                .expect("the numbers have each column of the expressions")
        })
        .collect();
    let reads_a_table = analyzed.iter().any(|expr| reads_table(expr, |_| true));
    let no_relation = || {
        ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "expression contains variables",
        )
    };
    let named;
    let names = match (mode.relation, own) {
        _ if !reads_a_table => None,
        (NamedRelation::Own, Some((table, own_numbers))) => Some((table, own_numbers.clone())),
        (NamedRelation::Own | NamedRelation::None, _) => return Err(no_relation()),
        (NamedRelation::Oid(relid), _) => {
            // pg_get_expr_worker takes only a tree that reads the first relation, which is OLD
            // in tgqual.
            if analyzed
                .iter()
                .any(|expr| reads_table(expr, |table| table == ast::TableInternalId::NEW_ROW))
            {
                return Err(ereport(
                    ERRCODE_INVALID_PARAMETER_VALUE,
                    "expression contains variables of more than one relation",
                ));
            }
            let named_numbers;
            (named, named_numbers) = named_relation(conn, relid)?;
            Some((&*named, named_numbers))
        }
    };
    let (names, named_numbers) = names.unzip();
    let columns = Columns {
        table: None,
        types: Some(&types),
        names,
        numbers: named_numbers.map(|named| (numbers, named)),
    };
    print_analyzed(conn, columns, analyzed, &[], mode)
}

/// Whether `expr` reads a column or the whole row of a table that `is_table` accepts.
fn reads_table(expr: &Expr, is_table: impl Fn(ast::TableInternalId) -> bool) -> bool {
    let mut reads = false;
    turso_core::walk_expr(expr, &mut |node: &Expr| {
        let table = match node {
            Expr::Column { table, .. } => Some(*table),
            Expr::Typed(typed) => match &**typed {
                Typed::WholeRow { table, .. } => Some(*table),
                _ => None,
            },
            _ => None,
        };
        reads |= table.is_some_and(&is_table);
        Ok(WalkControl::Continue)
    })
    .expect("the walk does not fail");
    reads
}

/// The typed trees of the policy condition `expr` of `table`, which
/// `analyze` types: the condition, then the value of each subquery in it.
pub(crate) fn analyzed_policy_condition(
    analyze: Analyze<'_>,
    table: &Table,
    expr: &Expr,
) -> Result<Vec<Expr>> {
    let mut expr = expr.clone();
    let mut sublinks = vec![];
    replace_sublinks(analyze, table, &mut expr, &mut sublinks, Nested::Analyze)?;
    let condition = analyze(AnalyzedExpression::Policy(table), &expr)?;
    Ok(std::iter::once(condition)
        .chain(sublinks.into_iter().map(|sublink| sublink.value))
        .collect())
}

/// A function that types a stored expression.
type Analyze<'a> = &'a dyn Fn(AnalyzedExpression<'_>, &Expr) -> Result<Expr>;

/// Analyzes a stored expression and turns each inlined SQL function call back into
/// the call, because PostgreSQL prints the call and not its body.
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

/// Replaces each [Typed::InlinableCall] with its call.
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

/// Port of `deparse_context_for`: returns the table that `relid` names.
/// The caller has checked that `relid` exists.
fn named_relation(conn: &Connection, relid: Oid) -> Result<(Arc<Table>, ColumnNumbers)> {
    let schema = conn.current_schema();
    let table = crate::classes::class_catalog(&schema)
        .and_then(|classes| classes.get_by_oid(i64::from(relid)))
        .and_then(|class| {
            let table = schema.get_table(class.relnamespace, &class.relname)?;
            Some((table, class.columns.clone()))
        });
    match table {
        Some((table, numbers)) if matches!(*table, Table::BTree(_)) => Ok((table, numbers)),
        // FIXME(pg-ruleutils): PostgreSQL names the columns of any relation in pg_attribute.
        // Here only user tables work. A pg_attribute lookup would replace this.
        _ => Err(crate::environment::unsupported(
            "pg_get_expr with a relation that is not a table of a user is not supported",
        )),
    }
}

/// A FROM-less subquery of a policy condition, such as `(SELECT 1)`. It prints in
/// place of the [Typed::ExecParam] whose register is its index in `sublinks`.
// FIXME(pg-ruleutils): the typed tree has no SubLink node, so only FROM-less
// `(SELECT value)` prints. A typed SubLink with its query would replace this.
struct SubLink {
    kind: SubLinkKind,
    /// The subquery's one output value, bound and typed.
    value: Expr,
    /// The column name (FigureColname). None when it has none.
    name: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SubLinkKind {
    /// EXPR_SUBLINK: `(SELECT value)`.
    Expr,
    /// ANY_SUBLINK: `lhs IN (SELECT value)` or `lhs < ANY (SELECT value)`.
    Any,
    /// ALL_SUBLINK: `lhs < ALL (SELECT value)`.
    All,
}

/// Replaces each FROM-less subquery with a [Typed::ExecParam] and records the
/// subquery in `sublinks`. Fails with 0A000 on every other subquery.
fn replace_sublinks(
    analyze: Analyze<'_>,
    table: &Table,
    expr: &mut Expr,
    sublinks: &mut Vec<SubLink>,
    nested: Nested,
) -> Result<()> {
    turso_core::walk_expr_mut(expr, &mut |node: &mut Expr| {
        let replaced = match node {
            Expr::Subquery(select) => {
                sublink(analyze, table, select, SubLinkKind::Expr, sublinks, nested)?
            }
            Expr::InSelect { lhs, not, rhs } => {
                replace_sublinks(analyze, table, lhs, sublinks, nested)?;
                let stand_in = sublink(analyze, table, rhs, SubLinkKind::Any, sublinks, nested)?;
                // transformSubLink makes `lhs IN (subquery)` an ANY SubLink with `lhs = value`.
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
            Expr::Unresolved(node) => match &mut **node {
                // The typer makes the ANY or ALL of one value an operator.
                ast::Unresolved::QuantifiedSubLink {
                    name: _,
                    all,
                    left,
                    subquery,
                } => {
                    let Expr::Subquery(select) = subquery else {
                        unreachable!("the right side of a quantified comparison is a subquery");
                    };
                    let kind = if *all {
                        SubLinkKind::All
                    } else {
                        SubLinkKind::Any
                    };
                    replace_sublinks(analyze, table, left, sublinks, nested)?;
                    *subquery = sublink(analyze, table, select, kind, sublinks, nested)?;
                    return Ok(WalkControl::SkipChildren);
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

/// What [replace_sublinks] does with a subquery inside a subquery.
#[derive(Clone, Copy)]
enum Nested {
    /// Fails, because the printer cannot print it.
    Refuse,
    /// Replaces it too, for a caller that reads only the typed trees.
    Analyze,
}

/// Records the subquery in `sublinks` and returns its stand-in.
fn sublink(
    analyze: Analyze<'_>,
    table: &Table,
    select: &ast::Select,
    kind: SubLinkKind,
    sublinks: &mut Vec<SubLink>,
    nested: Nested,
) -> Result<Expr> {
    // FIXME(pg-ruleutils): get_query_def prints any query. There is no analyzed query here.
    let Some((value, alias)) = from_less_value(select) else {
        return Err(unprintable(
            "a subquery with a FROM clause or another clause",
        ));
    };
    let mut has_subquery = false;
    turso_core::walk_expr(value, &mut |node: &Expr| {
        has_subquery |= matches!(
            node,
            Expr::Subquery(_) | Expr::InSelect { .. } | Expr::Exists(_)
        );
        Ok(WalkControl::Continue)
    })?;
    let mut value = value.clone();
    if has_subquery {
        match nested {
            Nested::Refuse => return Err(unprintable("a subquery inside a subquery")),
            Nested::Analyze => replace_sublinks(analyze, table, &mut value, sublinks, nested)?,
        }
    }
    let value = analyze(AnalyzedExpression::PolicySubqueryValue(table), &value)?;
    let Some(ty) = bound_value_type(&value, Some(table)) else {
        unreachable!("the value of a subquery of PostgreSQL has a type");
    };
    let name = match alias {
        Some(ast::As::As(name) | ast::As::Elided(name) | ast::As::ImplicitColumnName(name)) => {
            Some(name.as_str().to_string())
        }
        Some(ast::As::ReplacedColumnName(_)) | None => match &value {
            // FigureColname: a column reference has its column's name.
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

/// The value and alias of a `SELECT value` with no other clause.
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

/// The type, modifier and collation of a bound expression, as PostgreSQL's
/// exprType, exprTypmod and exprCollation return them.
pub(crate) fn bound_value_type(expr: &Expr, table: Option<&Table>) -> Option<ast::ValueType> {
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

/// Port of `deparse_context`. The printed text goes to `buf`.
struct Printer<'a> {
    conn: &'a Connection,
    /// Resolves names with the session's search_path.
    typer: TyperState,
    columns: Columns<'a>,
    sublinks: &'a [SubLink],
    buf: String,
    /// `indentLevel`.
    indent_level: i32,
    /// `varprefix`: qualify columns with their table name.
    varprefix: bool,
    /// PRETTYFLAG_PAREN.
    pretty: bool,
    /// PRETTYFLAG_INDENT.
    indent: bool,
}

impl<'a> Printer<'a> {
    /// `get_rule_expr`. `showimplicit` prints implicit casts too.
    fn get_rule_expr(&mut self, node: &Expr, showimplicit: bool) -> Result<()> {
        match node {
            Expr::Typed(typed) => self.get_typed_expr(node, typed, showimplicit),
            Expr::Column { table, column, .. } => self.get_variable(*table, Some(*column)),
            Expr::Binary(left, op @ (ast::Operator::And | ast::Operator::Or), right) => {
                let keyword = if *op == ast::Operator::And {
                    " AND "
                } else {
                    " OR "
                };
                // makeAndExpr flattens a chain on the left into one BoolExpr. A BoolExpr on
                // the right keeps its own parentheses.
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
                // The typer makes a row's null test a RowNullTest, so this is not a row.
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
            // FIXME(pg-ruleutils): get_sublink_expr. Here the bound tree has a planned
            // subquery's result. Printable subqueries are stand-ins by now.
            Expr::SubqueryResult { .. } => Err(unprintable("a subquery")),
            other => {
                let name: &'static str = other.into();
                Err(unprintable(&format!("the expression {name}")))
            }
        }
    }

    /// The get_rule_expr cases for typed nodes.
    fn get_typed_expr(&mut self, node: &Expr, typed: &Typed, showimplicit: bool) -> Result<()> {
        match typed {
            Typed::InlinableCall { call, body: _ } => self.get_rule_expr(call, showimplicit),
            Typed::Const {
                value,
                ty,
                collation,
            } => self.get_const_expr(value, *ty, *collation, 0),
            // FIXME(pg-ruleutils): get_parameter prints `$n`. Stored expressions have none.
            Typed::Param { .. } => Err(unprintable("a parameter")),
            Typed::ExecParam { register, .. } => {
                let sublink = &self.sublinks[*register];
                assert_eq!(
                    sublink.kind,
                    SubLinkKind::Expr,
                    "the stand-in of an ANY or ALL subquery is the operand of its test"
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
                let element = self.typer.base_element_type(self.expr_type(array)?.0)?;
                let opname = self.typer.generate_operator_name(
                    operator.0,
                    self.expr_type(scalar)?.0,
                    element,
                )?;
                self.open_paren();
                self.get_rule_expr_paren(scalar, true, node)?;
                self.buf
                    .push_str(&format!(" {opname} {} (", if *any { "ANY" } else { "ALL" }));
                self.get_rule_expr_paren(array, true, node)?;
                // `i = ANY ((SELECT ARRAY[5]))` reads back as ANY over the rows of the subquery.
                // A cast makes it an array: `i = ANY ((SELECT ARRAY[5])::integer[])`.
                if matches!(array, Expr::Typed(typed) if matches!(**typed, Typed::ExecParam { .. }))
                {
                    let (ty, modifier) = self.expr_type(array)?;
                    let name = self.typer.format_type_with_typemod(ty, modifier)?;
                    self.buf.push_str(&format!("::{name}"));
                }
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
                // The only cast whose hidden form gets no parentheses in pretty mode.
                if *format == ast::CoercionForm::ImplicitCast && !showimplicit {
                    self.get_rule_expr(arg, false)
                } else {
                    self.get_coercion_expr(arg, ty.0, -1, node)
                }
            }
            Typed::Collate { arg, collation, .. } => {
                self.open_paren();
                self.get_rule_expr_paren(arg, showimplicit, node)?;
                let name = self.typer.generate_collation_name(collation.0)?;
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
            // The node that supplies a CaseTestExpr's value prints it.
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
                // An empty array needs its type to read back: `ARRAY[]::integer[]`.
                if elements.is_empty() {
                    let name = self.typer.format_type_with_typemod(ty.0, -1)?;
                    self.buf.push_str(&format!("::{name}"));
                }
                Ok(())
            }
            Typed::Row { args, ty, format } => {
                // FIXME(pg-composite): get_rule_expr skips dropped columns of a named composite
                // type. The typed tree has no named composite rows yet.
                if ty.0 != RECORDOID {
                    return Err(unprintable("a row of a composite type"));
                }
                self.buf.push_str("ROW(");
                self.get_rule_expr_list(&args.iter().collect::<Vec<_>>(), true)?;
                self.buf.push(')');
                if *format == ast::CoercionForm::ExplicitCast {
                    let name = self.typer.format_type_with_typemod(ty.0, -1)?;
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
            Typed::WholeRow { table, .. } => self.get_variable(*table, None),
            Typed::RowCompare {
                operators,
                left,
                right,
                ..
            } => {
                // PostgreSQL always prints the parentheses and ROW: `(ROW(a, b) < ROW(1, 2))`.
                self.buf.push_str("(ROW(");
                self.get_rule_expr_list(&left.iter().collect::<Vec<_>>(), true)?;
                // PostgreSQL prints the first pair's operator for the whole row.
                let opname = self.typer.generate_operator_name(
                    operators[0].0,
                    self.expr_type(&left[0])?.0,
                    self.expr_type(&right[0])?.0,
                )?;
                self.buf.push_str(&format!(") {opname} ROW("));
                self.get_rule_expr_list(&right.iter().collect::<Vec<_>>(), true)?;
                self.buf.push_str("))");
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
            // FIXME(pg-ruleutils): get_agg_expr. Stored table expressions have no aggregates,
            // and pg_get_viewdef is not supported.
            Typed::Aggregate { .. } => Err(unprintable("an aggregate")),
            // FIXME(pg-ruleutils): PostgreSQL prints window calls with get_windowfunc_expr. We
            // never need to: a CHECK or DEFAULT cannot have one, and we do not support
            // pg_get_viewdef.
            Typed::WindowFunc { .. } => Err(unprintable("a window function call")),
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
            // FIXME(pg-ruleutils): get_sublink_expr prints ARRAY(query). The bound tree has a
            // planned subquery's result.
            Typed::ArraySubLink { .. } => Err(unprintable("ARRAY(subquery)")),
        }
    }

    /// get_rule_expr of a List: the arguments joined by commas.
    fn get_rule_expr_list(&mut self, args: &[&Expr], showimplicit: bool) -> Result<()> {
        for (i, arg) in args.iter().enumerate() {
            if i > 0 {
                self.buf.push_str(", ");
            }
            self.get_rule_expr(arg, showimplicit)?;
        }
        Ok(())
    }

    /// The `(` a node writes when PRETTYFLAG_PAREN is off. With the flag, the
    /// parent decides ([Self::get_rule_expr_paren]).
    fn open_paren(&mut self) {
        if !self.pretty {
            self.buf.push('(');
        }
    }

    fn close_paren(&mut self) {
        if !self.pretty {
            self.buf.push(')');
        }
    }

    /// Port of `get_rule_expr_paren`.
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

    /// Port of `isSimpleNode`, with PRETTYFLAG_PAREN.
    fn is_simple_node(&self, node: &Expr, parent: &Expr) -> Result<bool> {
        let typed = match node {
            // A Var is one word.
            Expr::Column { .. } => return Ok(true),
            // BoolExpr.
            Expr::Binary(_, ast::Operator::And | ast::Operator::Or, _)
            | Expr::Unary(ast::UnaryOperator::Not, _) => {
                return Ok(match parent {
                    // Below AND, an AND or a NOT needs no parentheses but an OR does.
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
            Typed::Const { .. }
            | Typed::Param { .. }
            | Typed::CoerceToDomainValue { .. }
            | Typed::WholeRow { .. } => Ok(true),
            // Function-like: `name(..)` or `name[..]`. CASE keywords act as parentheses.
            Typed::SubscriptingRef { .. }
            | Typed::Array { .. }
            | Typed::Row { .. }
            | Typed::Coalesce { .. }
            | Typed::MinMax { .. }
            | Typed::SqlValueFunction { .. }
            | Typed::NullIf { .. }
            | Typed::Aggregate { .. }
            | Typed::WindowFunc { .. }
            | Typed::Func { .. }
            | Typed::Case { .. } => Ok(true),
            // A cast is simple when its argument is.
            Typed::CoerceToDomain { arg, .. }
            | Typed::Relabel { arg, .. }
            | Typed::CoerceViaIo { arg, .. }
            | Typed::ArrayCoerce { arg, .. } => self.is_simple_node(arg, node),
            Typed::Op { .. } => {
                // The test of an ANY or ALL SubLink is a SubLink, here and below.
                if self.quantified_sublink_test(node).is_none()
                    && self.quantified_sublink_test(parent).is_none()
                {
                    if let Some(parent_args) = op_args(parent) {
                        return self.is_simple_operand(node, parent, parent_args);
                    }
                }
                Ok(self.is_simple_test(parent))
            }
            // The SubLink stand-in, and the tests.
            Typed::ExecParam { .. }
            | Typed::ArraySubLink { .. }
            | Typed::BooleanTest { .. }
            | Typed::RowNullTest { .. }
            | Typed::DistinctFrom { .. } => Ok(self.is_simple_test(parent)),
            // "Those we don't know: in dubio complexo."
            Typed::ScalarArrayOp { .. }
            | Typed::Collate { .. }
            | Typed::CaseTest { .. }
            | Typed::RowCompare { .. } => Ok(false),
        }
    }

    /// The OpExpr-below-OpExpr case of isSimpleNode. Only `+ -` and `* / %` are known.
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
            // Same priority: `(a - b) - c` needs no parentheses, `a - (b - c)` does.
            _ => std::ptr::eq(node, &parent_args[0]),
        })
    }

    /// Port of `get_simple_binary_op_name`.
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
        let name = self.typer.generate_operator_name(
            operator.0,
            self.expr_type(left)?.0,
            self.expr_type(right)?.0,
        )?;
        Ok((name.len() == 1).then_some(name))
    }

    /// isSimpleNode for SubLink, NullTest, BooleanTest, DistinctExpr, and an OpExpr
    /// that is not below an OpExpr.
    fn is_simple_test(&self, parent: &Expr) -> bool {
        matches!(
            parent,
            Expr::Binary(_, ast::Operator::And | ast::Operator::Or, _)
                | Expr::Unary(ast::UnaryOperator::Not, _)
        ) || separates_its_parts(parent)
    }

    /// Port of `get_variable`. The whole row, which `column` None gives, always has the name of
    /// its table: `t.*`.
    fn get_variable(&mut self, table: ast::TableInternalId, column: Option<usize>) -> Result<()> {
        if self.varprefix || column.is_none() {
            let refname = match table {
                ast::TableInternalId::OLD_ROW if self.varprefix => "old",
                ast::TableInternalId::NEW_ROW if self.varprefix => "new",
                ast::TableInternalId::SELF_TABLE | ast::TableInternalId::OLD_ROW => {
                    self.named_relation().name()
                }
                table => unreachable!("a stored expression reads its own table, not {table}"),
            };
            self.buf.push_str(&quote_identifier(refname));
            self.buf.push('.');
        }
        match column {
            Some(column) => {
                let attname = self.column_name(column)?;
                self.buf.push_str(&quote_identifier(attname));
            }
            None => self.buf.push('*'),
        }
        Ok(())
    }

    /// The naming relation's name for column `column`.
    fn column_name(&self, column: usize) -> Result<&'a str> {
        let names = self.named_relation();
        let (attnum, position) = match &self.columns.numbers {
            Some((own, named)) => {
                let number = own.number(column);
                (number.stored(), named.position(number))
            }
            None => (column as i64 + 1, Some(column)),
        };
        match position.and_then(|position| names.columns().get(position)) {
            Some(named) => Ok(&named.name),
            // pg_get_expr's relation has no column with the number.
            // FIXME(pg-ruleutils): get_variable of PostgreSQL prints the name
            // `?dropped?column?` when the number is that of a dropped column
            // of the relation, and fails only for a number above the last
            // column. Here both cases fail. Example: CHECK (b > 0) of t(a, b)
            // printed with o(x, y, z) after o drops y. A check of the number
            // against `ColumnNumbers::last_number` of the relation would
            // replace this.
            None => Err(ereport(
                ERRCODE_INTERNAL_ERROR,
                format!("invalid attnum {attnum} for relation \"{}\"", names.name()),
            )),
        }
    }

    /// The relation that names the columns of the expression.
    fn named_relation(&self) -> &'a Table {
        self.columns
            .names
            .expect("an expression that reads a column has a relation that names it")
    }

    /// exprType and exprTypmod.
    fn expr_type(&self, expr: &Expr) -> Result<(Oid, i32)> {
        let stored_type = match (expr, self.columns.types) {
            (Expr::Column { column, .. }, Some(types)) => types.get(column).copied(),
            _ => None,
        };
        match stored_type.or_else(|| bound_value_type(expr, self.columns.table)) {
            Some(ty) => Ok((ty.ty.id.0, ty.ty.modifier.0)),
            None => Err(unprintable("an expression with no type of PostgreSQL")),
        }
    }

    /// Port of `get_oper_expr`.
    fn get_oper_expr(&mut self, node: &Expr, operator: Oid, args: &[Expr]) -> Result<()> {
        if let Some((left, right, register)) = self.quantified_sublink_test(node) {
            // The test of an ANY or ALL SubLink: get_sublink_expr prints the SubLink.
            let opname = self.typer.generate_operator_name(
                operator,
                self.expr_type(left)?.0,
                self.expr_type(right)?.0,
            )?;
            return self.get_sublink_expr(register, Some((left, &opname, node)));
        }
        self.open_paren();
        match args {
            [left, right] => {
                self.get_rule_expr_paren(left, true, node)?;
                let opname = self.typer.generate_operator_name(
                    operator,
                    self.expr_type(left)?.0,
                    self.expr_type(right)?.0,
                )?;
                self.buf.push_str(&format!(" {opname} "));
                self.get_rule_expr_paren(right, true, node)?;
            }
            [arg] => {
                let opname =
                    self.typer
                        .generate_operator_name(operator, 0, self.expr_type(arg)?.0)?;
                self.buf.push_str(&format!("{opname} "));
                self.get_rule_expr_paren(arg, true, node)?;
            }
            _ => unreachable!("an operator has one or two operands"),
        }
        self.close_paren();
        Ok(())
    }

    /// The operands and stand-in register when `node` is the test of an ANY or ALL SubLink, such
    /// as `x IN (subquery)`: PostgreSQL has a SubLink here. The stand-in can be under a cast.
    fn quantified_sublink_test<'e>(&self, node: &'e Expr) -> Option<(&'e Expr, &'e Expr, usize)> {
        let [left, right] = op_args(node)? else {
            return None;
        };
        let Expr::Typed(typed) = strip_implicit_coercions(right) else {
            return None;
        };
        let Typed::ExecParam { register, .. } = &**typed else {
            return None;
        };
        (self.sublinks[*register].kind != SubLinkKind::Expr).then_some((left, right, *register))
    }

    /// `get_sublink_expr` of an EXPR, ANY or ALL SubLink over `SELECT value`. `test` is
    /// the left operand, operator and node of an ANY or ALL test.
    fn get_sublink_expr(
        &mut self,
        register: usize,
        test: Option<(&Expr, &str, &Expr)>,
    ) -> Result<()> {
        self.buf.push('(');
        if let Some((left, opname, node)) = test {
            // PostgreSQL 18.7 uses get_rule_expr_paren here (measured). 18.4's source has
            // get_rule_expr.
            self.get_rule_expr_paren(left, true, node)?;
            let kind = self.sublinks[register].kind;
            self.buf.push_str(&match kind {
                SubLinkKind::Any if opname == "=" => " IN (".to_string(),
                SubLinkKind::Any => format!(" {opname} ANY ("),
                SubLinkKind::All => format!(" {opname} ALL ("),
                SubLinkKind::Expr => unreachable!("an EXPR SubLink has no test"),
            });
        }
        self.get_from_less_query(register)?;
        self.buf.push_str(if test.is_some() { "))" } else { ")" });
        Ok(())
    }

    /// `get_query_def` of a FROM-less `SELECT value`.
    fn get_from_less_query(&mut self, register: usize) -> Result<()> {
        let sublink = &self.sublinks[register];
        let saved = (self.indent_level, self.varprefix);
        // A SubLink's query has a namespace above it, so columns get their table name.
        self.varprefix = true;
        self.indent_level += PRETTYINDENT_STD;
        self.buf.push_str(" SELECT ");
        // A column keeps its name. Another value is "?column?" unless it has a name.
        let attname = match &sublink.value {
            Expr::Column { column, .. } => {
                self.get_rule_expr(&sublink.value, true)?;
                self.column_name(*column)?.to_string()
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

    /// `get_coercion_expr`, unless the cast is implicit and `showimplicit` is false.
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

    /// Port of `get_coercion_expr`: `(arg)::type`.
    fn get_coercion_expr(
        &mut self,
        arg: &Expr,
        resulttype: Oid,
        resulttypmod: i32,
        parent: &Expr,
    ) -> Result<()> {
        match arg {
            // An unmodified constant under a cast that adds the modifier prints without its type.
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
            .format_type_with_typemod(resulttype, resulttypmod)?;
        self.buf.push_str(&format!("::{name}"));
        Ok(())
    }

    /// Port of `get_const_expr`. `showtype`: -1 never, 0 when needed, 1 always.
    fn get_const_expr(
        &mut self,
        value: &ast::Datum,
        ty: ast::DialectType,
        collation: ast::CollationId,
        showtype: i32,
    ) -> Result<()> {
        let consttype = ty.id.0;
        let Some(extval) = crate::values::datum_text(value, consttype, self.conn)? else {
            // A NULL always has its type, so it reads back as the same type.
            self.buf.push_str("NULL");
            if showtype >= 0 {
                let name = self
                    .typer
                    .format_type_with_typemod(consttype, ty.modifier.0)?;
                self.buf.push_str(&format!("::{name}"));
                self.get_const_collation(consttype, collation)?;
            }
            return Ok(());
        };
        let mut needlabel = false;
        match consttype {
            INT4OID => {
                // A negative integer reads back as one constant only in quotes: `'-1'::integer`.
                if extval.starts_with('-') {
                    self.buf.push_str(&format!("'{extval}'"));
                    needlabel = true;
                } else {
                    self.buf.push_str(&extval);
                }
            }
            NUMERICOID => {
                // A numeric that looks like a float constant reads back as a numeric.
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
                .format_type_with_typemod(consttype, ty.modifier.0)?;
            self.buf.push_str(&format!("::{name}"));
        }
        self.get_const_collation(consttype, collation)
    }

    /// Port of `get_const_collation`.
    fn get_const_collation(&mut self, consttype: Oid, collation: ast::CollationId) -> Result<()> {
        if collation.0 != 0 && collation.0 != self.typer.type_collation(consttype) {
            let name = self.typer.generate_collation_name(collation.0)?;
            self.buf.push_str(&format!(" COLLATE {name}"));
        }
        Ok(())
    }

    /// Port of `get_func_expr`.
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
            // exprIsLengthCoercion: the second argument of a 2 or 3 argument cast function
            // is the modifier.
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
        // funcvariadic is false and there is no NamedArgExpr, because the translator
        // refuses VARIADIC and named arguments (FIXME(pg-variadic)).
        let (name, use_variadic) = self
            .typer
            .generate_function_name(funcid, &argtypes, false)?;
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

    /// Port of `get_func_sql_syntax`. False for a function that it does not know.
    fn get_func_sql_syntax(&mut self, node: &Expr, funcid: Oid, args: &[Expr]) -> Result<bool> {
        let (proname, namespace) = self.typer.function_name(funcid)?;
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
            // Extra parentheses, because the grammar has b_expr arguments.
            ("position", [string, substring]) => {
                self.buf.push_str("POSITION((");
                self.get_rule_expr(substring, false)?;
                self.buf.push_str(") IN (");
                self.get_rule_expr(string, false)?;
                self.buf.push_str("))");
            }
            // The integer-position forms. `substring(text, text)` prints as a call.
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

    /// The CASE case of get_rule_expr.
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
            // With an argument, each WHEN is `CaseTestExpr = value`. Only the value prints.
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
            self.space_unless_indented();
            self.append_context_keyword("WHEN ", 0, 0, 0);
            self.get_rule_expr(w, false)?;
            self.buf.push_str(" THEN ");
            self.get_rule_expr(result, true)?;
        }
        let Some(default) = default else {
            unreachable!("parse analysis gives each CASE an ELSE");
        };
        self.space_unless_indented();
        self.append_context_keyword("ELSE ", 0, 0, 0);
        self.get_rule_expr(default, true)?;
        self.space_unless_indented();
        self.append_context_keyword("END", -PRETTYINDENT_VAR, 0, 0);
        Ok(())
    }

    fn space_unless_indented(&mut self) {
        if !self.indent {
            self.buf.push(' ');
        }
    }

    /// Port of `appendContextKeyword`.
    fn append_context_keyword(
        &mut self,
        keyword: &str,
        indent_before: i32,
        indent_after: i32,
        indent_plus: i32,
    ) {
        if !self.indent {
            self.buf.push_str(keyword);
            return;
        }
        self.indent_level += indent_before;
        // removeStringInfoSpaces.
        let kept = self.buf.trim_end_matches(' ').len();
        self.buf.truncate(kept);
        self.buf.push('\n');
        let indent_amount = if self.indent_level < PRETTYINDENT_LIMIT {
            self.indent_level.max(0) + indent_plus
        } else {
            // Deep levels indent less, and wrap, so the indent stays bounded.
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

/// The operands of an OpExpr.
fn op_args(node: &Expr) -> Option<&[Expr]> {
    let Expr::Typed(typed) = node else {
        return None;
    };
    match &**typed {
        Typed::Op { args, .. } => Some(args),
        _ => None,
    }
}

/// True when `parent` separates its arguments, so that an AND, a test or an operator
/// below it needs no parentheses. Example: `f(a AND b)`. A function call that prints
/// as a cast or with SQL keywords does not separate its arguments.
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
        | Typed::WindowFunc { .. }
        | Typed::Case { .. } => true,
        _ => false,
    }
}

/// The text of a keyword argument constant, such as EXTRACT's field.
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

/// Port of `strip_implicit_coercions`.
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

    fn table(conn: &crate::PgConnection, name: &str) -> (NamespaceId, Arc<Table>) {
        let schema = conn.inner().current_schema();
        let public = schema.namespace_named("public").unwrap();
        (public, schema.get_table(public, name).unwrap())
    }

    /// `condition` as a WHERE clause on `table`.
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

    /// The printed text of each CHECK of table `zq`.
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

    /// Each pair is a CHECK and PostgreSQL 18's pg_get_constraintdef text.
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

    /// Each pair is a DEFAULT and PostgreSQL 18's pg_get_expr text.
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
            // A variadic array parameter prints its last arguments after VARIADIC. A
            // variadic "any" keeps them.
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

    /// Each pair is a policy condition and PostgreSQL 18's pg_get_expr text.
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
            // PostgreSQL prints `= ANY (subquery)` as IN.
            ("team = ANY (SELECT 1)", "(team IN ( SELECT 1))"),
            // The test casts the subquery's column, and the cast does not print.
            ("team::oid IN (SELECT 1)", "((team)::oid IN ( SELECT 1))"),
            ("team < ANY (SELECT 1)", "(team < ANY ( SELECT 1))"),
            ("team <> ALL (SELECT 1)", "(team <> ALL ( SELECT 1))"),
            ("team = ALL (SELECT 1)", "(team = ALL ( SELECT 1))"),
            (
                "team + 1 >= ALL (SELECT 1::int8)",
                "((team + 1) >= ALL ( SELECT (1)::bigint AS int8))",
            ),
            (
                "owner LIKE ANY (SELECT 'a%')",
                "(owner ~~ ANY ( SELECT 'a%'::text))",
            ),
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

    /// Each pair is a policy condition and PostgreSQL 18's pg_get_expr text. That text is
    /// read and printed again, as a restore of a dump does.
    #[test]
    fn any_and_all_of_an_array_subquery_read_back() {
        let conn = connection();
        conn.execute("CREATE TABLE p (team int)").unwrap();
        let (namespace, table) = table(&conn, "p");
        for (written, expected) in [
            (
                "team = ANY ((SELECT ARRAY[5])::int[])",
                "(team = ANY (( SELECT ARRAY[5] AS \"array\")::integer[]))",
            ),
            (
                "team < ALL ((SELECT ARRAY[5, 6])::int[])",
                "(team < ALL (( SELECT ARRAY[5, 6] AS \"array\")::integer[]))",
            ),
            (
                "team = ANY ((SELECT ARRAY[5::int8])::int[])",
                "(team = ANY ((( SELECT ARRAY[(5)::bigint] AS \"array\"))::integer[]))",
            ),
            (
                "team = ANY ((SELECT ARRAY[5]) || 6)",
                "(team = ANY ((( SELECT ARRAY[5] AS \"array\") || 6)))",
            ),
        ] {
            for text in [written, expected] {
                let printed = print_stored_expression(
                    conn.inner(),
                    namespace,
                    AnalyzedExpression::Policy(&table),
                    &condition("p", text),
                    PrintMode::PLAIN,
                );
                assert_eq!(printed.unwrap(), expected, "{text}");
            }
        }
    }

    /// Any other subquery fails with 0A000.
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
            "team < ANY (SELECT team FROM q)",
            "team < ALL (VALUES (1), (2))",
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
