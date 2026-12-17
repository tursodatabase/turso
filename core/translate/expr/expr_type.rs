//! The type of an expression.
//!
//! [`type_of`] is the one place that works out what type an expression has. Code that
//! needs to know whether a value is an array, or what a
//! wire protocol should report for it asks here instead of matching on expression
//! shapes itself.

use crate::ast;

use super::get_expr_affinity;
use crate::dialect::Dialect;
use crate::function::Func;
use crate::schema::{BTreeTable, Column, Schema, Table};
use crate::translate::emitter::Resolver;
use crate::translate::expr_context::TableMetadata;
use crate::translate::plan::{Plan, SelectPlan, TableReferences};
use crate::type_ordering::TypeOrdering;
use crate::vdbe::affinity::Affinity;
use crate::{Result, SymbolTable};

/// The type of an expression, as the rules of SQLite and the arrays of the
/// engine know it.
#[derive(Debug, Clone)]
pub enum ExprType {
    /// An array. `element` is never itself an array: `integer[][]` is an array of
    /// integers with two dimensions. Build one with [`ExprType::array`].
    Array {
        element: Box<ExprType>,
        dimensions: u32,
    },
    Builtin(BuiltinType),
    /// A string literal. Its type comes from where it is used.
    ///
    /// Parameters (`?`) should be untyped too, but are `Builtin(Any)` for now.
    Untyped,
    Null,
    /// A value whose type nothing declares, such as `array_column + 1`, or that
    /// has no type because it is an error, such as `date_column * 2` when no
    /// function runs `*` for a date.
    Unknown,
    /// An expression whose type is known only once its statement is bound and
    /// planned: a name, a subquery, or DEFAULT. `(SELECT s FROM t)` is this
    /// while its statement is bound, and the type of `s` once it is planned.
    NotKnownYet,
    /// Several values, as in `(a, b)` or `(SELECT x, y ...)`.
    RowValue,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BuiltinType {
    Integer,
    Real,
    /// A decimal number written in the statement, such as `0.5` or `1e3`. SQLite
    /// stores it as a REAL. It is apart from `Real` so that the common type of
    /// a decimal and an integer stays a decimal, see [`common_type`].
    Decimal,
    /// A number that may be an integer or a real.
    Numeric,
    /// The result of a comparison, `NOT`, `IN`, `LIKE`, `EXISTS` and the
    /// like: 1, 0 or NULL. SQLite has no boolean type, so this is an integer
    /// wherever SQLite computes with it. A result column of this type is
    /// reported as the type that the schema has for conditions, if it has
    /// one (see `Type::is_type_of_conditions`), and as INTEGER otherwise.
    Boolean,
    Text,
    Blob,
    /// Any value: a column without a declared type, or a SQLite function that may
    /// return any kind of value.
    Any,
}

impl ExprType {
    pub fn array(element: ExprType, dimensions: u32) -> Self {
        match element {
            _ if dimensions == 0 => element,
            Self::Array {
                element,
                dimensions: inner,
            } => Self::Array {
                element,
                dimensions: inner + dimensions,
            },
            element => Self::Array {
                element: Box::new(element),
                dimensions,
            },
        }
    }

    pub fn is_array(&self) -> bool {
        matches!(self, Self::Array { .. })
    }

    /// Whether this is an array whose element type nothing declares, such as
    /// `ARRAY[x]` over a column without a type, or `ARRAY[]`.
    pub(crate) fn is_array_of_unknown_elements(&self) -> bool {
        matches!(self, Self::Array { element, .. } if element.is_unknown_element())
    }

    /// Whether nothing declares the type of this array element.
    pub fn is_unknown_element(&self) -> bool {
        matches!(
            self,
            Self::Builtin(BuiltinType::Any)
                | Self::Null
                | Self::Unknown
                | Self::NotKnownYet
                | Self::RowValue
        )
    }

    pub(crate) fn array_dimensions(&self) -> u32 {
        match self {
            Self::Array { dimensions, .. } => *dimensions,
            _ => 0,
        }
    }
}

/// The type's name for an error message, as a column declares it: `date`,
/// `integer[]`. An array whose element type nothing declares is `anyarray`,
/// as in PostgreSQL.
impl std::fmt::Display for ExprType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Array { element, .. } if element.is_unknown_element() => f.write_str("anyarray"),
            Self::Array {
                element,
                dimensions,
            } => {
                write!(f, "{element}")?;
                f.write_str(&"[]".repeat(*dimensions as usize))
            }
            Self::Builtin(builtin) => f.write_str(match builtin {
                // SQLite has no boolean type, so a message names it as SQLite
                // computes with it.
                BuiltinType::Integer | BuiltinType::Boolean => "integer",
                BuiltinType::Real => "real",
                BuiltinType::Decimal | BuiltinType::Numeric => "numeric",
                BuiltinType::Text => "text",
                BuiltinType::Blob => "blob",
                BuiltinType::Any => "any",
            }),
            Self::Untyped => f.write_str("text"),
            Self::Null => f.write_str("null"),
            Self::Unknown | Self::NotKnownYet => f.write_str("unknown"),
            Self::RowValue => f.write_str("record"),
        }
    }
}

/// What an expression's column references and registers refer to.
pub(crate) enum TypeEnv<'a> {
    /// An expression in a statement being translated. The resolver holds the
    /// table being written (`SELF_TABLE`) and what is known about registers
    /// and subquery results, so every caller sees the same types.
    Statement {
        tables: Option<&'a TableReferences>,
        resolver: &'a Resolver<'a>,
    },
    /// An expression over the columns of one table, such as an index
    /// expression read from the schema. Its columns are `SELF_TABLE` columns
    /// or names of the table's columns.
    Table {
        table: &'a BTreeTable,
        schema: &'a Schema,
        syms: &'a SymbolTable,
        dialect: &'a dyn Dialect,
    },
}

impl<'a> TypeEnv<'a> {
    pub(crate) fn new(tables: Option<&'a TableReferences>, resolver: &'a Resolver<'a>) -> Self {
        Self::Statement { tables, resolver }
    }

    pub(crate) fn over_table(
        table: &'a BTreeTable,
        schema: &'a Schema,
        syms: &'a SymbolTable,
        dialect: &'a dyn Dialect,
    ) -> Self {
        Self::Table {
            table,
            schema,
            syms,
            dialect,
        }
    }

    pub(crate) fn dialect(&self) -> &dyn Dialect {
        match self {
            Self::Statement { resolver, .. } => resolver.catalog.dialect.as_ref(),
            Self::Table { dialect, .. } => *dialect,
        }
    }

    pub(crate) fn schema(&self) -> &Schema {
        match self {
            Self::Statement { resolver, .. } => resolver.schema(),
            Self::Table { schema, .. } => schema,
        }
    }

    pub(super) fn syms(&self) -> &SymbolTable {
        match self {
            Self::Statement { resolver, .. } => resolver.catalog.symbol_table,
            Self::Table { syms, .. } => syms,
        }
    }

    /// The typer of the dialect for the schema of the expression, for code
    /// that holds a typed node: only a dialect with a typer makes one.
    #[track_caller]
    pub(super) fn typer(&self) -> &dyn crate::dialect::DialectTyper {
        self.dialect()
            .typer(Some(self.schema()))
            .expect("only a dialect with a typer has typed nodes")
    }

    /// The function with this name and number of arguments, if there is one.
    pub(crate) fn resolve_function(&self, name: &str, arg_count: usize) -> Result<Option<Func>> {
        match self {
            Self::Statement { resolver, .. } => resolver.resolve_function(name, arg_count),
            // The schema is read without the connection's dialect. Both
            // dialects resolve built-in functions the same way.
            Self::Table { syms, .. } => {
                match crate::dialect::resolve_builtin_function(name, arg_count)? {
                    Some(func) => Ok(Some(func)),
                    None => Ok(syms.resolve_function(name, arg_count).map(Func::External)),
                }
            }
        }
    }

    pub(super) fn tables(&self) -> Option<&TableReferences> {
        match self {
            Self::Statement { tables, .. } => *tables,
            Self::Table { .. } => None,
        }
    }

    pub(super) fn resolver(&self) -> Option<&Resolver<'a>> {
        match self {
            Self::Statement { resolver, .. } => Some(resolver),
            Self::Table { .. } => None,
        }
    }

    /// The type of a name that is not bound: in an expression over a table
    /// that the schema reads before it binds it, a column of the table. In a
    /// statement a name is not bound yet.
    fn name_type(&self, name: &str) -> ExprType {
        match self {
            Self::Table { table, .. } => table
                .get_column(name)
                .map_or(ExprType::NotKnownYet, |(_, column)| {
                    column_type(column, table.is_strict)
                }),
            Self::Statement { .. } => ExprType::NotKnownYet,
        }
    }

    fn self_table_column_type(&self, column: usize) -> Option<ExprType> {
        match self {
            Self::Statement { resolver, .. } => {
                let table = resolver.self_table()?;
                Some(column_type(table.columns().get(column)?, table.is_strict))
            }
            Self::Table { table, .. } => {
                Some(column_type(table.columns().get(column)?, table.is_strict))
            }
        }
    }
}

/// The type of `expr`, as the dialect of the statement gives it. An
/// expression read without a statement, such as an index expression or the body
/// of a type, is typed by the rules of SQLite: the schema is read without a
/// dialect.
pub(crate) fn type_of(expr: &ast::Expr, env: &TypeEnv) -> ExprType {
    let expr = without_wrappers(expr);
    env.dialect().type_of(expr, &ExprTyper { env })
}

/// What a dialect may ask while it types an expression.
pub struct ExprTyper<'a, 'e> {
    env: &'a TypeEnv<'e>,
}

impl ExprTyper<'_, '_> {
    /// The type of the sub-expression `expr`, as the dialect gives it.
    pub fn type_of(&self, expr: &ast::Expr) -> ExprType {
        type_of(expr, self.env)
    }

    /// The schema that the expression is read in.
    pub fn schema(&self) -> &Schema {
        self.env.schema()
    }

    /// The function that a call of `name` with `arg_count` arguments runs.
    pub fn resolve_function(&self, name: &str, arg_count: usize) -> Result<Option<Func>> {
        self.env.resolve_function(name, arg_count)
    }

    /// Whether the expression is read in a statement that is being translated.
    pub fn in_statement(&self) -> bool {
        self.env.resolver().is_some()
    }

    /// The type of column `column` of the table `table`, when the table is
    /// among the tables of the statement or is the table being written.
    pub fn column_reference_type(
        &self,
        table: ast::TableInternalId,
        column: usize,
    ) -> Option<ExprType> {
        column_reference_type(table, column, self.env)
    }

    /// The type of a register that stands for a column and holds its stored form.
    pub fn register_column_type(&self, expr: &ast::Expr) -> Option<ExprType> {
        register_column_type(expr, self.env)
    }

    /// The type of result column `column` of the row-value subquery `subquery_id`.
    pub fn row_value_subquery_type(
        &self,
        subquery_id: ast::TableInternalId,
        column: usize,
    ) -> Option<ExprType> {
        let subquery = self.env.resolver()?.subqueries.row_value(subquery_id)?;
        Some(subquery.column(column)?.expr_type.clone())
    }

    /// The type of a name that is not bound to a column.
    pub fn name_type(&self, name: &str) -> ExprType {
        self.env.name_type(name)
    }

    /// The type that the SQLite affinity of `expr` gives it.
    pub fn affinity_type(&self, expr: &ast::Expr) -> ExprType {
        affinity_type(expr, self.env)
    }
}

/// The types that the unit tests of core need: columns, literals, casts,
/// comparisons and integer arithmetic. Any other expression is `Any`.
#[cfg(test)]
pub(crate) fn type_of_for_tests(expr: &ast::Expr, typer: &ExprTyper) -> ExprType {
    use ast::{Expr, Literal, Operator};
    let integer = ExprType::Builtin(BuiltinType::Integer);
    let is_integer =
        |expr: &Expr| matches!(typer.type_of(expr), ExprType::Builtin(BuiltinType::Integer));
    match without_wrappers(expr) {
        Expr::Literal(Literal::Numeric(text)) if text.parse::<i64>().is_ok() => integer,
        Expr::Literal(Literal::Numeric(_)) => ExprType::Builtin(BuiltinType::Decimal),
        Expr::Literal(Literal::String(_)) => ExprType::Untyped,
        Expr::Literal(Literal::Blob(_)) => ExprType::Builtin(BuiltinType::Blob),
        Expr::Literal(Literal::Null) => ExprType::Null,
        Expr::RowId {
            database: _database,
            table: _table,
        } => integer,
        column @ Expr::Column {
            database: _database,
            table,
            column: index,
            is_rowid_alias: _is_rowid_alias,
        } => typer
            .column_reference_type(*table, *index)
            .unwrap_or_else(|| typer.affinity_type(column)),
        register @ (Expr::Register { .. } | Expr::Parameter(_)) => typer
            .register_column_type(register)
            .unwrap_or_else(|| typer.affinity_type(register)),
        Expr::Id(name) | Expr::Name(name) => typer.name_type(name.as_str()),
        Expr::Cast {
            expr: _expr,
            type_name: Some(type_name),
        } => cast_type(type_name, typer.schema()),
        Expr::Binary(lhs, op, rhs) => match op {
            Operator::Equals
            | Operator::NotEquals
            | Operator::Less
            | Operator::LessEquals
            | Operator::Greater
            | Operator::GreaterEquals
            | Operator::Is
            | Operator::IsNot
            | Operator::And
            | Operator::Or => ExprType::Builtin(BuiltinType::Boolean),
            Operator::Add | Operator::Subtract | Operator::Multiply | Operator::Divide
                if is_integer(lhs) && is_integer(rhs) =>
            {
                integer
            }
            _ => ExprType::Builtin(BuiltinType::Any),
        },
        _ => ExprType::Builtin(BuiltinType::Any),
    }
}

/// The type of a register that stands for a column (see
/// `Resolver::register_columns`). Such a register holds the stored form of
/// the column, so its type is the type the column is stored as.
fn register_column_type(expr: &ast::Expr, env: &TypeEnv) -> Option<ExprType> {
    let ast::Expr::Register { register, .. } = expr else {
        return None;
    };
    let column = env.resolver()?.register_columns.get(register)?;
    Some(sqlite_operand_type(column.column_type.clone()))
}

/// The expression inside parentheses, COLLATE and unary `+`, which give their
/// operand's value unchanged: `(d)`, `d COLLATE NOCASE` and `+d` are all `d`.
pub(crate) fn without_wrappers(mut expr: &ast::Expr) -> &ast::Expr {
    loop {
        expr = match expr {
            ast::Expr::Parenthesized(exprs) if exprs.len() == 1 => &exprs[0],
            ast::Expr::Collate(inner, _)
            | ast::Expr::Unary(ast::UnaryOperator::Positive, inner) => inner,
            _ => return expr,
        };
    }
}

/// None when the column can't be found, for example a reference into a table that
/// isn't among `env`'s tables.
fn column_reference_type(
    table: ast::TableInternalId,
    column: usize,
    env: &TypeEnv,
) -> Option<ExprType> {
    match env
        .tables()
        .and_then(|tables| tables.find_table_by_internal_id(table))
    {
        Some((_, Table::FromClauseSubquery(subquery))) => {
            subquery.column_types.get(column).cloned()
        }
        Some((_, Table::RecursiveCteInput(input))) => input.column_types.get(column).cloned(),
        _ => base_table_column_type(table, column, env),
    }
}

/// The type of column `column` of a query's result. In a compound SELECT it is
/// [compound_column_type], and in a recursive CTE the type the first SELECT
/// gives it, as in PostgreSQL.
pub(crate) fn query_column_type(plan: &Plan, column: usize, resolver: &Resolver) -> ExprType {
    match plan {
        Plan::Select(select) => select_column_type(select, column, resolver),
        Plan::CompoundSelect {
            left, right_most, ..
        } => compound_column_type(
            left.iter()
                .map(|(select, _)| select)
                .chain(core::iter::once(right_most.as_ref())),
            column,
            resolver,
        ),
        Plan::RecursiveCte(plan) => query_column_type(&plan.initial_query, column, resolver),
        Plan::Delete(_) | Plan::Update(_) => {
            unreachable!("DELETE and UPDATE plans have no result columns")
        }
    }
}

/// The type of column `column` of a compound SELECT whose SELECTs are `arms`:
/// the common type of the column in each SELECT. The compound removes
/// duplicates with the order of this type, and an outer query sees this type.
pub(crate) fn compound_column_type<'p>(
    arms: impl IntoIterator<Item = &'p SelectPlan>,
    column: usize,
    resolver: &Resolver,
) -> ExprType {
    common_of_types(
        arms.into_iter()
            .map(|select| select_column_type(select, column, resolver)),
        resolver.schema(),
    )
}

/// The type of column `column` of one SELECT or VALUES list. The result
/// columns of a VALUES list only hold its column names, so its type is the
/// common type of the column in every row.
pub(crate) fn select_column_type(
    select: &SelectPlan,
    column: usize,
    resolver: &Resolver,
) -> ExprType {
    let env = TypeEnv::new(Some(&select.table_references), resolver);
    if column >= select.result_columns.len() {
        return ExprType::Unknown;
    }
    common_type(select.column_exprs(column), &env)
}

/// The type of a column of a table or of the table being written. Derived
/// tables and recursive CTEs are not included: their columns hold what a SELECT
/// computed, which may be the stored form of an array or the array as text.
fn base_table_column_type(
    table: ast::TableInternalId,
    column: usize,
    env: &TypeEnv,
) -> Option<ExprType> {
    if let Some((_, table)) = env
        .tables()
        .and_then(|tables| tables.find_table_by_internal_id(table))
    {
        if matches!(
            table,
            Table::FromClauseSubquery(_) | Table::RecursiveCteInput(_)
        ) {
            return None;
        }
        return Some(column_type(table.get_column_at(column)?, table.is_strict()));
    }
    if table.is_self_table() {
        return env.self_table_column_type(column);
    }
    None
}

/// The order values of this type compare in, if the type has its own: an
/// array, or numeric. A domain has the
/// order of the type it is based on.
pub(crate) fn type_ordering(ty: &ExprType) -> Option<TypeOrdering> {
    match ty {
        ExprType::Array { element, .. } => {
            // Elements compare by their stored form.
            let element_is_text = matches!(
                sqlite_operand_type(element.as_ref().clone()),
                ExprType::Builtin(BuiltinType::Text) | ExprType::Untyped
            );
            Some(if element_is_text {
                TypeOrdering::text_array()
            } else {
                TypeOrdering::array()
            })
        }
        ExprType::Builtin(_)
        | ExprType::Untyped
        | ExprType::Null
        | ExprType::Unknown
        | ExprType::NotKnownYet
        | ExprType::RowValue => None,
    }
}

/// The type of a column. `is_strict` says whether its table is STRICT.
pub(crate) fn column_type(column: &Column, is_strict: bool) -> ExprType {
    let scalar = if is_strict && column.ty_str.eq_ignore_ascii_case("blob") {
        // A BLOB column of a STRICT table holds only blobs. In other tables it
        // may hold any value, as may an ANY column.
        ExprType::Builtin(BuiltinType::Blob)
    } else if column.is_array() {
        // An array column stores blobs, so its affinity says nothing about its
        // elements; the declared element type does.
        ExprType::Builtin(builtin_type_of_affinity(Affinity::affinity(&column.ty_str)))
    } else {
        ExprType::Builtin(builtin_type_of_affinity(column.affinity()))
    };
    ExprType::array(scalar, column.array_dimensions())
}

pub fn cast_type(type_name: &ast::Type) -> ExprType {
    let name = crate::util::dequote(&type_name.name);
    let scalar = match Affinity::of_written_type(&name) {
        // A CAST to BLOB always gives a blob.
        Affinity::Blob => ExprType::Builtin(BuiltinType::Blob),
        affinity @ (Affinity::Integer
        | Affinity::Real
        | Affinity::Numeric
        | Affinity::Text
        | Affinity::None) => ExprType::Builtin(builtin_type_of_affinity(affinity)),
    };
    ExprType::array(scalar, type_name.array_dimensions)
}

/// The type an operand has for SQLite's own arithmetic. A decimal written in
/// the statement is a REAL to SQLite, and a condition is an INTEGER.
fn sqlite_operand_type(ty: ExprType) -> ExprType {
    match &ty {
        ExprType::Builtin(BuiltinType::Decimal) => ExprType::Builtin(BuiltinType::Real),
        ExprType::Builtin(BuiltinType::Boolean) => ExprType::Builtin(BuiltinType::Integer),
        ExprType::Builtin(_)
        | ExprType::Array { .. }
        | ExprType::Untyped
        | ExprType::Null
        | ExprType::Unknown
        | ExprType::NotKnownYet
        | ExprType::RowValue => ty,
    }
}

/// The result of SQLite's arithmetic: `INTEGER + INTEGER` is an integer, an
/// integer or real mixed with a real is a real, and any other mix of built-in
/// values is some number. With an array, a row value or an unknown value on
/// either side the result is unknown. Otherwise, with a value whose type is
/// not known yet on either side, the result's type is not known yet either.
fn arithmetic_type(lhs: &ExprType, rhs: &ExprType) -> ExprType {
    use BuiltinType::{Integer, Numeric, Real};
    let is_decimal = |ty: &ExprType| matches!(ty, ExprType::Builtin(BuiltinType::Decimal));
    assert!(
        !is_decimal(lhs) && !is_decimal(rhs),
        "operands of SQLite arithmetic must be typed as SQLite sees them first"
    );
    let has_no_number_type = |ty: &ExprType| {
        matches!(
            ty,
            ExprType::Array { .. } | ExprType::RowValue | ExprType::Unknown
        )
    };
    if has_no_number_type(lhs) || has_no_number_type(rhs) {
        return ExprType::Unknown;
    }
    if matches!(lhs, ExprType::NotKnownYet) || matches!(rhs, ExprType::NotKnownYet) {
        return ExprType::NotKnownYet;
    }
    ExprType::Builtin(match (lhs, rhs) {
        (ExprType::Builtin(Integer), ExprType::Builtin(Integer)) => Integer,
        (ExprType::Builtin(Integer | Real), ExprType::Builtin(Integer | Real)) => Real,
        _ => Numeric,
    })
}

/// The arguments of `iif(c1, v1, c2, v2, ..., else)` that it may return:
/// every second one from the second on, and a last one without a condition.
pub fn iif_values(args: &[Box<ast::Expr>]) -> impl Iterator<Item = &Box<ast::Expr>> + Clone {
    let has_else = args.len() % 2 == 1;
    args.iter()
        .enumerate()
        .filter(move |(i, _)| i % 2 == 1 || (has_else && *i == args.len() - 1))
        .map(|(_, arg)| arg)
}

/// The arguments of `lag(x, n, default)` that the result is one of: x and the
/// default.
pub fn first_and_third_arguments(
    args: &[Box<ast::Expr>],
) -> impl Iterator<Item = &Box<ast::Expr>> + Clone {
    args.iter()
        .enumerate()
        .filter(|(i, _)| *i != 1)
        .map(|(_, arg)| arg)
}

/// The type of a value that comes from one of several expressions, such as the
/// branches of a CASE or the arguments of COALESCE, under SQLite's rules. The
/// PostgreSQL frontend will choose its own common type through the dialect.
///
/// NULLs don't count. An array wins over anything else, as main has always decoded
/// such a value as an array. Two arrays give an array of the common type of
/// their elements, where elements of unknown type take the other array's
/// element type. Numbers widen as in arithmetic, except that a decimal
/// written in the statement mixed with an integer stays a decimal: both are
/// exact, as in PostgreSQL. String literals count
/// as text. Any other mix is `Any`.
pub(crate) fn common_type<'e>(
    exprs: impl Iterator<Item = &'e ast::Expr>,
    env: &TypeEnv,
) -> ExprType {
    common_of_types(exprs.map(|expr| type_of(expr, env)))
}

fn common_of_types(types: impl Iterator<Item = ExprType>) -> ExprType {
    let mut common: Option<ExprType> = None;
    for ty in types {
        common = Some(match (common, ty) {
            (None, ty) | (Some(ExprType::Null), ty) => ty,
            (Some(common), ExprType::Null) => common,
            (
                Some(ExprType::Array {
                    element: a,
                    dimensions: a_dimensions,
                }),
                ExprType::Array {
                    element: b,
                    dimensions: b_dimensions,
                },
            ) => ExprType::array(common_element_type(*a, *b), a_dimensions.max(b_dimensions)),
            (Some(common @ ExprType::Array { .. }), _) => common,
            (_, ty @ ExprType::Array { .. }) => ty,
            (Some(common), ty) => common_scalar_type(common, ty),
        });
    }
    common.unwrap_or(ExprType::Null)
}

fn common_element_type(a: ExprType, b: ExprType) -> ExprType {
    match (a, b) {
        (a, b) if a.is_unknown_element() => b,
        (a, b) if b.is_unknown_element() => a,
        (a, b) => common_scalar_type(a, b),
    }
}

fn common_scalar_type(a: ExprType, b: ExprType) -> ExprType {
    use BuiltinType::{Decimal, Integer, Numeric, Real, Text};
    match (a, b) {
        (ExprType::Unknown | ExprType::RowValue, _)
        | (_, ExprType::Unknown | ExprType::RowValue) => ExprType::Unknown,
        (ExprType::NotKnownYet, _) | (_, ExprType::NotKnownYet) => ExprType::NotKnownYet,
        (ExprType::Untyped, ExprType::Untyped) => ExprType::Untyped,
        (
            ExprType::Untyped | ExprType::Builtin(Text),
            ExprType::Untyped | ExprType::Builtin(Text),
        ) => ExprType::Builtin(Text),
        (ExprType::Builtin(a), ExprType::Builtin(b)) if a == b => ExprType::Builtin(a),
        // Mixed with another type it is an integer, as it is to SQLite:
        // `CASE WHEN c THEN a < b ELSE 5 END`.
        (ExprType::Builtin(BuiltinType::Boolean), other)
        | (other, ExprType::Builtin(BuiltinType::Boolean)) => {
            common_scalar_type(ExprType::Builtin(Integer), other)
        }
        (ExprType::Builtin(Decimal), ExprType::Builtin(Integer))
        | (ExprType::Builtin(Integer), ExprType::Builtin(Decimal)) => ExprType::Builtin(Decimal),
        (
            a @ ExprType::Builtin(Integer | Real | Decimal | Numeric),
            b @ ExprType::Builtin(Integer | Real | Decimal | Numeric),
        ) => arithmetic_type(&sqlite_operand_type(a), &sqlite_operand_type(b)),
        _ => ExprType::Builtin(BuiltinType::Any),
    }
}

/// For expressions whose type is only known through their SQLite affinity: a column
/// that could not be found, a register, a subquery result.
fn affinity_type(expr: &ast::Expr, env: &TypeEnv) -> ExprType {
    let affinity = match env.resolver() {
        Some(resolver) => get_expr_affinity(expr, &super::ExprContext::new(env.tables(), resolver)),
        None => get_expr_affinity(expr, &TableMetadata::new(env.tables())),
    };
    ExprType::Builtin(builtin_type_of_affinity(affinity))
}

/// The kind of value a column with `affinity` holds. A blob column holds any kind.
fn builtin_type_of_affinity(affinity: Affinity) -> BuiltinType {
    match affinity {
        Affinity::Integer => BuiltinType::Integer,
        Affinity::Real => BuiltinType::Real,
        Affinity::Numeric => BuiltinType::Numeric,
        Affinity::Text => BuiltinType::Text,
        Affinity::Blob | Affinity::None => BuiltinType::Any,
    }
}
