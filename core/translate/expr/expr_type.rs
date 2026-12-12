//! The type of an expression.
//!
//! [`type_of`] is the one place that works out what type an expression has. Code that
//! needs to know whether a value is an array, which custom type it has, or what a
//! wire protocol should report for it asks here instead of matching on expression
//! shapes itself.

use crate::ast;

use super::custom_type_operators::find_operator_call;
use super::get_expr_affinity;
use crate::dialect::{CastSource, Dialect, EngineType, OperandType, TypeIdentity, TypeRef};
use crate::function::Func;
use crate::schema::{BTreeTable, Column, Schema, Table, TypeDef};
use crate::sync::Arc;
use crate::translate::emitter::Resolver;
use crate::translate::expr_context::TableMetadata;
use crate::translate::plan::{Plan, SelectPlan, TableReferences};
use crate::type_ordering::TypeOrdering;
use crate::types::{StorageClass, StrictType, TextOutput};
use crate::vdbe::affinity::Affinity;
use crate::{Result, SymbolTable};

/// Type parameters are kept as written, in the same form as `Column::ty_params`.
#[allow(clippy::vec_box)]
#[derive(Debug, Clone)]
pub enum ExprType {
    /// A type created with CREATE TYPE or CREATE DOMAIN. `params` are the type's
    /// arguments as written, such as `10, 2` in `numeric(10, 2)`.
    Custom {
        type_def: Arc<TypeDef>,
        params: Vec<Box<ast::Expr>>,
    },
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
    /// A record: one value that has a field for each column of a row, such as
    /// the row of a table. `fields` has the name and the type of each field.
    /// A record is stored as an array of the values of its fields.
    Record {
        fields: Vec<(String, ExprType)>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BuiltinType {
    Integer,
    Real,
    /// A decimal number written in the statement, such as `0.5` or `1e3`. SQLite
    /// stores it as a REAL, but like a PostgreSQL numeric literal it is exact to
    /// a custom type's operators: `numeric_column * 0.1` computes with 0.1, not
    /// with the REAL nearest to it.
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

impl BuiltinType {
    pub(crate) fn affinity(self) -> Affinity {
        match self {
            Self::Integer | Self::Boolean => Affinity::Integer,
            Self::Real | Self::Decimal => Affinity::Real,
            Self::Numeric => Affinity::Numeric,
            Self::Text => Affinity::Text,
            Self::Blob | Self::Any => Affinity::Blob,
        }
    }

    /// The name SQLite gives the type, so that SQLite's NUMERIC, whose values are
    /// integers or reals, isn't mistaken for the custom numeric type. A decimal
    /// written in the statement is a REAL to SQLite.
    pub(in crate::translate) fn sqlite_name(self) -> &'static str {
        match self {
            Self::Integer | Self::Boolean => "INTEGER",
            Self::Real | Self::Decimal => "REAL",
            Self::Numeric => "NUMERIC",
            Self::Text => "TEXT",
            Self::Blob => "BLOB",
            Self::Any => "ANY",
        }
    }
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

    /// The OUTPUT of the element type of an array. A condition is a value of
    /// the schema's type for conditions, and a domain has the OUTPUT of its
    /// base type.
    pub(in crate::translate) fn element_output(&self, schema: &Schema) -> Option<TextOutput> {
        let Self::Array { element, .. } = self else {
            return None;
        };
        element.output(schema)
    }

    /// The OUTPUT of a value of this type, when the type is not an array.
    pub(super) fn output(&self, schema: &Schema) -> Option<TextOutput> {
        match self {
            Self::Custom { type_def, .. } => schema.type_output(type_def.stored_name(), true),
            Self::Builtin(BuiltinType::Boolean) => {
                schema.type_output(schema.type_of_conditions()?.stored_name(), true)
            }
            _ => None,
        }
    }

    pub fn is_array(&self) -> bool {
        matches!(self, Self::Array { .. })
    }

    /// Whether this is an array whose element type nothing declares, such as
    /// `ARRAY[x]` over a column without a type, or `ARRAY[]`.
    pub(in crate::translate) fn is_array_of_unknown_elements(&self) -> bool {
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

    pub(in crate::translate) fn array_dimensions(&self) -> u32 {
        match self {
            Self::Array { dimensions, .. } => *dimensions,
            _ => 0,
        }
    }
}

impl ExprType {
    /// Whether the value is a condition: a comparison, or a value of the
    /// schema's type for conditions.
    pub(in crate::translate) fn is_condition(&self) -> bool {
        match self {
            Self::Builtin(BuiltinType::Boolean) => true,
            Self::Custom { type_def, .. } => type_def.is_type_of_conditions,
            _ => false,
        }
    }
}

/// The type's name for an error message, as a column declares it: `date`,
/// `integer[]`. An array whose element type nothing declares is `anyarray`,
/// as in PostgreSQL.
impl std::fmt::Display for ExprType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.write_name(f, TypeDef::display_name)
    }
}

impl ExprType {
    /// The name that the schema stores the type under, which a lookup by name finds again.
    fn stored_name_text(&self) -> String {
        struct Stored<'a>(&'a ExprType);
        impl std::fmt::Display for Stored<'_> {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                self.0.write_name(f, TypeDef::stored_name)
            }
        }
        Stored(self).to_string()
    }

    fn write_name(
        &self,
        f: &mut std::fmt::Formatter<'_>,
        custom_name: fn(&TypeDef) -> &str,
    ) -> std::fmt::Result {
        match self {
            Self::Custom { type_def, .. } => f.write_str(custom_name(type_def)),
            Self::Array { element, .. } if element.is_unknown_element() => f.write_str("anyarray"),
            Self::Array {
                element,
                dimensions,
            } => {
                element.write_name(f, custom_name)?;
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
            Self::RowValue | Self::Record { .. } => f.write_str("record"),
        }
    }
}

/// Type names are unique within a schema, so two definitions with the same name
/// are the same type.
pub fn same_type_def(a: &TypeDef, b: &TypeDef) -> bool {
    a.stored_name().eq_ignore_ascii_case(b.stored_name())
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

    pub(in crate::translate) fn over_table(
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

    /// The dialect typer, for code that holds a typed node.
    #[track_caller]
    pub(super) fn typer(&self) -> &dyn crate::dialect::DialectTyper {
        self.dialect()
            .typer(Some(self.schema()))
            .expect("only a typed dialect has typed nodes")
    }

    /// The function a custom type's operator calls.
    pub(super) fn resolve_function(&self, name: &str, arg_count: usize) -> Result<Option<Func>> {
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
            Self::Table { table, schema, .. } => table
                .get_column(name)
                .map_or(ExprType::NotKnownYet, |(_, column)| {
                    column_type(column, table.is_strict, schema)
                }),
            Self::Statement { .. } => ExprType::NotKnownYet,
        }
    }

    fn self_table_column_type(&self, column: usize) -> Option<ExprType> {
        match self {
            Self::Statement { resolver, .. } => {
                let table = resolver.self_table()?;
                Some(column_type(
                    table.columns().get(column)?,
                    table.is_strict,
                    resolver.schema(),
                ))
            }
            Self::Table { table, schema, .. } => Some(column_type(
                table.columns().get(column)?,
                table.is_strict,
                schema,
            )),
        }
    }
}

/// The type of `expr`, as the dialect of the statement gives it. An
/// expression read without a statement, such as an index expression or the body
/// of a type, is typed by the rules of SQLite: the schema is read without a
/// dialect.
pub(in crate::translate) fn type_of(expr: &ast::Expr, env: &TypeEnv) -> ExprType {
    let expr = without_wrappers(expr);
    // A call of an SQL function has the return type of the function. A
    // dialect types a call by the built-in or extension function of that
    // name, which an SQL function comes before.
    if let Some(ty) = sql_function_call_type(expr, env) {
        return ty;
    }
    env.dialect().type_of(expr, &ExprTyper { env })
}

/// The return type of the SQL function that `expr` calls. None when `expr`
/// is not a call of an SQL function. An expression that is read without a
/// statement calls no SQL function: nothing says where to look one up.
fn sql_function_call_type(expr: &ast::Expr, env: &TypeEnv) -> Option<ExprType> {
    let ast::Expr::FunctionCall { name, args, .. } = expr else {
        return None;
    };
    let function = env
        .resolver()?
        .catalog
        .resolve_sql_function(name.as_str(), args.len())
        .ok()??;
    Some(cast_type(&function.return_type, env.schema()))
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

    /// The custom type of a column read, or of a register or parameter that
    /// holds a decoded column value.
    pub fn column_custom_type(&self, expr: &ast::Expr) -> Option<ExprType> {
        column_custom_type(expr, self.env).map(|ty| ExprType::Custom {
            type_def: ty.type_def,
            params: ty.params,
        })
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

    /// The type that the schema registers under `name`, with no parameters.
    pub fn registered_type(&self, name: &str) -> Option<ExprType> {
        let type_def = self.schema().get_type_def_unchecked(name)?;
        Some(ExprType::Custom {
            type_def: Arc::clone(type_def),
            params: Vec::new(),
        })
    }

    /// The type of the call `record(name1, value1, name2, value2, ...)`: a
    /// record with the names that the call gives and the types of its values.
    pub fn record_type(&self, args: &[Box<ast::Expr>]) -> ExprType {
        ExprType::Record {
            fields: args
                .chunks_exact(2)
                .map(|field| {
                    let name = super::extract_string_literal(&field[0]).unwrap_or_default();
                    (name, self.type_of(&field[1]))
                })
                .collect(),
        }
    }

    /// The type of a name that is not bound to a column.
    pub fn name_type(&self, name: &str) -> ExprType {
        self.env.name_type(name)
    }

    /// The type that the dialect chooses for the values of `exprs`, whose
    /// types are `types`, when it chooses one.
    pub fn chosen_common_type<'e>(
        &self,
        exprs: impl Iterator<Item = &'e ast::Expr> + Clone,
        types: &[ExprType],
    ) -> Option<ExprType> {
        dialect_common_type(exprs, types, self.env)
    }

    /// The type that the SQLite affinity of `expr` gives it.
    pub fn affinity_type(&self, expr: &ast::Expr) -> ExprType {
        affinity_type(expr, self.env)
    }

    /// The type that the function of a custom type's operator returns for the
    /// operator expression `expr` on operands of these types. `None` when no
    /// such function runs it.
    pub fn operator_call_result(
        &self,
        expr: &ast::Expr,
        types: &[ExprType],
    ) -> Result<Option<ast::Type>> {
        Ok(find_operator_call(expr, types, self.env)?.map(|call| call.result))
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

/// The custom type of a column reference, for code that must know whether a register
/// holds a custom type's decoded or stored form.
///
/// Only a column read has a known form today: operators read columns decoded and
/// the sorter reads them stored, while a CAST to a custom type gives the stored form
/// and other expressions aren't tracked. A register or parameter that holds a
/// decoded column value counts as a column read. Once registers always hold the stored form,
/// `type_of` is enough and this goes away.
fn column_custom_type(expr: &ast::Expr, env: &TypeEnv) -> Option<ColumnCustomType> {
    match without_wrappers(expr) {
        ast::Expr::Column {
            table,
            column,
            database: _database,
            is_rowid_alias: _is_rowid_alias,
        } => match base_table_column_type(*table, *column, env)? {
            ExprType::Custom { type_def, params } => Some(ColumnCustomType { type_def, params }),
            _ => None,
        },
        ast::Expr::Register {
            custom_type,
            register: _register,
        } => Some(ColumnCustomType::from_type_name(
            custom_type.as_deref()?,
            env.schema(),
        )),
        ast::Expr::Parameter(parameter) => Some(ColumnCustomType::from_type_name(
            parameter.custom_type()?,
            env.schema(),
        )),
        _ => None,
    }
}

/// The type of a register that stands for a column (see
/// `Resolver::register_columns`), when it doesn't say it holds a decoded
/// custom-type value. Such a register holds a custom type's stored form, so
/// its type is the type the custom type is stored as.
fn register_column_type(expr: &ast::Expr, env: &TypeEnv) -> Option<ExprType> {
    let ast::Expr::Register { register, .. } = expr else {
        return None;
    };
    let column = env.resolver()?.register_columns.get(register)?;
    Some(stored_operand_type(column.column_type.clone()))
}

/// The expression inside parentheses, COLLATE and unary `+`, which give their
/// operand's value unchanged: `(d)`, `d COLLATE NOCASE` and `+d` are all `d`.
pub(in crate::translate) fn without_wrappers(mut expr: &ast::Expr) -> &ast::Expr {
    loop {
        expr = match expr {
            ast::Expr::Parenthesized(exprs) if exprs.len() == 1 => &exprs[0],
            ast::Expr::Collate(inner, _)
            | ast::Expr::Unary(ast::UnaryOperator::Positive, inner) => inner,
            _ => return expr,
        };
    }
}

/// The custom type of a column of a table, for a register that holds its
/// decoded value.
pub(in crate::translate) fn column_custom_type_of(
    column: &Column,
    is_strict: bool,
    schema: &Schema,
) -> Option<ColumnCustomType> {
    match column_type(column, is_strict, schema) {
        ExprType::Custom { type_def, params } => Some(ColumnCustomType { type_def, params }),
        _ => None,
    }
}

/// The custom type of each column, written the way a CAST names it, e.g.
/// `numeric(10, 2)`, for registers or parameters that hold the decoded values.
#[allow(clippy::vec_box)]
pub(in crate::translate) fn column_custom_type_names(
    columns: &[Column],
    is_strict: bool,
    schema: &Schema,
) -> Vec<Option<Box<ast::Type>>> {
    columns
        .iter()
        .map(|column| {
            column_custom_type_of(column, is_strict, schema).map(|ty| Box::new(ty.type_name()))
        })
        .collect()
}

#[allow(clippy::vec_box)]
#[derive(Clone)]
pub(crate) struct ColumnCustomType {
    pub(super) type_def: Arc<TypeDef>,
    pub(crate) params: Vec<Box<ast::Expr>>,
}

impl ColumnCustomType {
    /// The type written the way a CAST names it, e.g. `numeric(10, 2)`.
    pub(in crate::translate) fn type_name(&self) -> ast::Type {
        let size = match self.params.as_slice() {
            [] => None,
            [max] => Some(ast::TypeSize::MaxSize(max.clone())),
            [precision, scale] => Some(ast::TypeSize::TypeSize(precision.clone(), scale.clone())),
            _ => unreachable!("a column type has at most two parameters"),
        };
        ast::Type {
            namespace: None,
            name: self.type_def.stored_name().to_string(),
            size,
            array_dimensions: 0,
        }
    }

    /// The inverse of [Self::type_name]. The name was written from a column's
    /// type, so the type exists. Like the column, it may leave out the type's
    /// arguments, as `varchar` does for `varchar(maxlen)`, which a CAST can't.
    fn from_type_name(type_name: &ast::Type, schema: &Schema) -> Self {
        let type_def = schema
            .get_type_def_unchecked(&type_name.name)
            .unwrap_or_else(|| panic!("custom type {} must exist", type_name.name));
        Self {
            type_def: Arc::clone(type_def),
            params: written_type_params(type_name),
        }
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
pub(in crate::translate) fn query_column_type(
    plan: &Plan,
    column: usize,
    resolver: &Resolver,
) -> ExprType {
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
fn compound_column_type<'p>(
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
pub(in crate::translate) fn select_column_type(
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
/// computed, which may be a custom type's stored or decoded form.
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
        return Some(table_column_type(table, table.get_column_at(column)?, env));
    }
    if table.is_self_table() {
        return env.self_table_column_type(column);
    }
    None
}

/// The type of a column of `table`, which for a virtual table is its declared registered type,
/// or an array of it.
fn table_column_type(table: &Table, column: &Column, env: &TypeEnv) -> ExprType {
    let schema = env.schema();
    let declared = matches!(table, Table::Virtual(_))
        && env.resolver().is_some_and(|resolver| {
            resolver
                .catalog
                .dialect
                .virtual_columns_have_declared_types()
        });
    if declared {
        if let Some(type_def) = schema.get_type_def_unchecked(&column.ty_str) {
            let scalar = ExprType::Custom {
                type_def: Arc::clone(type_def),
                params: column.ty_params.clone(),
            };
            return ExprType::array(scalar, column.array_dimensions());
        }
    }
    column_type(column, table.is_strict(), schema)
}

/// The type of a struct field or union variant, as declared in CREATE TYPE.
pub fn field_type(
    base: &ExprType,
    resolution: &ast::FieldAccessResolution,
    schema: &Schema,
) -> ExprType {
    let ExprType::Custom { type_def, .. } = base else {
        return ExprType::Unknown;
    };
    let type_name = match resolution {
        ast::FieldAccessResolution::StructField { field_index } => type_def
            .struct_def()
            .and_then(|def| def.fields.get(*field_index))
            .map(|field| &field.type_name),
        ast::FieldAccessResolution::UnionVariant { tag_index } => type_def
            .union_def()
            .and_then(|def| def.variants.iter().find(|v| v.tag_index == *tag_index))
            .map(|variant| &variant.type_name),
    };
    match type_name {
        Some(name) => match schema.get_type_def(name, true) {
            Some(type_def) => ExprType::Custom {
                type_def: Arc::clone(type_def),
                params: Vec::new(),
            },
            None => ExprType::Builtin(builtin_type_of_affinity(Affinity::affinity(name))),
        },
        None => ExprType::Unknown,
    }
}

/// The order values of this type compare in, if the type has its own: an
/// array, or numeric. A domain has the
/// order of the type it is based on.
pub(crate) fn type_ordering(ty: &ExprType, schema: &Schema) -> Option<TypeOrdering> {
    match ty {
        ExprType::Custom { type_def, .. } => schema.type_ordering(type_def),
        ExprType::Array { element, .. } => {
            // Elements compare by their stored form.
            let element_is_text = matches!(
                stored_operand_type(element.as_ref().clone()),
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
        | ExprType::RowValue
        | ExprType::Record { .. } => None,
    }
}

/// Custom types only apply to columns of STRICT tables.
pub(crate) fn column_type(column: &Column, is_strict: bool, schema: &Schema) -> ExprType {
    // A column with a dialect type has no custom type.
    let type_def = match column.value_type() {
        Some(_) => None,
        None => schema.get_type_def(&column.ty_str, is_strict),
    };
    let scalar = match type_def {
        Some(type_def) => ExprType::Custom {
            type_def: Arc::clone(type_def),
            params: column.ty_params.clone(),
        },
        // A BLOB column of a STRICT table holds only blobs. In other tables it
        // may hold any value, as may an ANY column.
        None if is_strict && column.ty_str.eq_ignore_ascii_case("blob") => {
            ExprType::Builtin(BuiltinType::Blob)
        }
        // An array column stores blobs, so its affinity says nothing about its
        // elements; the declared element type does.
        None if column.is_array() => {
            ExprType::Builtin(builtin_type_of_affinity(Affinity::affinity(&column.ty_str)))
        }
        None => ExprType::Builtin(builtin_type_of_affinity(column.affinity())),
    };
    ExprType::array(scalar, column.array_dimensions())
}

pub fn cast_type(type_name: &ast::Type, schema: &Schema) -> ExprType {
    let name = crate::util::dequote(&type_name.name);
    let scalar = match custom_cast_target(&name, type_name, schema) {
        Some(custom) => custom,
        None => match Affinity::of_written_type(&name) {
            // A CAST to BLOB always gives a blob.
            Affinity::Blob => ExprType::Builtin(BuiltinType::Blob),
            affinity @ (Affinity::Integer
            | Affinity::Real
            | Affinity::Numeric
            | Affinity::Text
            | Affinity::None) => ExprType::Builtin(builtin_type_of_affinity(affinity)),
        },
    };
    ExprType::array(scalar, type_name.array_dimensions)
}

fn custom_cast_target(name: &str, type_name: &ast::Type, schema: &Schema) -> Option<ExprType> {
    let type_def = schema.get_type_def_unchecked(name)?;
    if super::is_sqlite_cast_to(type_def, type_name) {
        return None;
    }
    Some(ExprType::Custom {
        type_def: Arc::clone(type_def),
        params: written_type_params(type_name),
    })
}

/// The arguments written after a type name: `10, 2` in `numeric(10, 2)`.
#[allow(clippy::vec_box)]
pub(super) fn written_type_params(type_name: &ast::Type) -> Vec<Box<ast::Expr>> {
    match &type_name.size {
        Some(ast::TypeSize::MaxSize(e)) => vec![e.clone()],
        Some(ast::TypeSize::TypeSize(e1, e2)) => vec![e1.clone(), e2.clone()],
        None => Vec::new(),
    }
}

/// The array that a value of `ty` is when its type has arrays as values, else `ty`.
pub fn array_valued_type(ty: ExprType, schema: &Schema) -> ExprType {
    let ExprType::Custom { type_def, .. } = &ty else {
        return ty;
    };
    let Some(element) = type_def.array_element.as_deref() else {
        return ty;
    };
    let scalar = match schema.get_type_def_unchecked(element) {
        Some(type_def) => ExprType::Custom {
            type_def: Arc::clone(type_def),
            params: Vec::new(),
        },
        None => ExprType::Builtin(builtin_type_of_affinity(Affinity::of_written_type(element))),
    };
    ExprType::array(scalar, 1)
}

/// The type an operand has for SQLite's own arithmetic. A custom value that no
/// function of its type runs goes to SQLite's operator as the kind of value its
/// type stores: `smallint * 2` is an integer. A decimal written in the
/// statement is a REAL to SQLite.
pub(super) fn sqlite_operand_type(ty: ExprType) -> ExprType {
    operand_type(ty, stored_type)
}

/// Like [`sqlite_operand_type`], for a value in its stored form: a custom
/// value is a value of the type it is stored as.
fn stored_operand_type(ty: ExprType) -> ExprType {
    operand_type(ty, stored_type)
}

/// The type an operand has for SQLite's own arithmetic, where `custom_type`
/// gives the type of a custom value.
fn operand_type(ty: ExprType, custom_type: impl FnOnce(&TypeDef) -> ExprType) -> ExprType {
    match &ty {
        ExprType::Custom { type_def, .. } => custom_type(type_def),
        ExprType::Builtin(BuiltinType::Decimal) => ExprType::Builtin(BuiltinType::Real),
        ExprType::Builtin(BuiltinType::Boolean) => ExprType::Builtin(BuiltinType::Integer),
        ExprType::Builtin(_)
        | ExprType::Array { .. }
        | ExprType::Untyped
        | ExprType::Null
        | ExprType::Unknown
        | ExprType::NotKnownYet
        | ExprType::RowValue
        | ExprType::Record { .. } => ty,
    }
}

/// The built-in type a custom type's values are stored as.
fn stored_type(type_def: &TypeDef) -> ExprType {
    ExprType::Builtin(type_def.stored_type())
}

/// The kind of value a type stores: that of its BASE, which is a SQLite type
/// or, for a domain, the type the domain is based on.
pub(crate) fn stored_value_type(type_def: &TypeDef, schema: &Schema) -> Option<BuiltinType> {
    match schema.get_type_def_unchecked(type_def.base()) {
        Some(base) => Some(base.stored_type()),
        None => primitive_value_type(type_def.base()),
    }
}

/// The kind of value a BASE such as `integer` holds. A BASE is stored like a
/// STRICT column, so None for ANY and for a name a STRICT column can't be
/// declared with.
pub(crate) fn primitive_value_type(primitive: &str) -> Option<BuiltinType> {
    match StrictType::named(primitive)? {
        StrictType::Stores(StorageClass::Integer) => Some(BuiltinType::Integer),
        StrictType::Stores(StorageClass::Real) => Some(BuiltinType::Real),
        StrictType::Stores(StorageClass::Text) => Some(BuiltinType::Text),
        StrictType::Stores(StorageClass::Blob) => Some(BuiltinType::Blob),
        StrictType::Any => None,
    }
}

/// The result of SQLite's arithmetic: `INTEGER + INTEGER` is an integer, an
/// integer or real mixed with a real is a real, and any other mix of built-in
/// values is some number. With an array, a row value or an unknown value on
/// either side the result is unknown. Otherwise, with a value whose type is
/// not known yet on either side, the result's type is not known yet either.
fn arithmetic_type(lhs: &ExprType, rhs: &ExprType) -> ExprType {
    use BuiltinType::{Integer, Numeric, Real};
    let is_custom_or_decimal = |ty: &ExprType| {
        matches!(
            ty,
            ExprType::Custom { .. } | ExprType::Builtin(BuiltinType::Decimal)
        )
    };
    assert!(
        !is_custom_or_decimal(lhs) && !is_custom_or_decimal(rhs),
        "operands of SQLite arithmetic must be typed as SQLite sees them first"
    );
    let has_no_number_type = |ty: &ExprType| {
        matches!(
            ty,
            ExprType::Array { .. }
                | ExprType::RowValue
                | ExprType::Record { .. }
                | ExprType::Unknown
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
/// as text. The same custom type with different parameters, such as numeric(10,2)
/// and numeric(5,1), is that type without parameters. A type that computes with
/// exact numbers, such as numeric, mixed with an integer or a decimal is that
/// type without parameters. A custom type mixed with any other type counts as
/// the type it is stored as. Any other mix is `Any`.
pub(super) fn common_type<'e>(
    exprs: impl Iterator<Item = &'e ast::Expr> + Clone,
    env: &TypeEnv,
) -> ExprType {
    // The type of each expression is computed one time. A CASE in a branch of
    // a CASE computes the types of its own branches, so a second computation
    // would double the work at each level of nesting.
    let types: Vec<ExprType> = exprs.clone().map(|expr| type_of(expr, env)).collect();
    if let Some(ty) = dialect_common_type(exprs, &types, env) {
        return ty;
    }
    common_of_types(types.into_iter(), env.schema())
}

/// The type that the dialect gives the values of `exprs`, when it decides.
fn dialect_common_type<'e>(
    exprs: impl Iterator<Item = &'e ast::Expr> + Clone,
    types: &[ExprType],
    env: &TypeEnv,
) -> Option<ExprType> {
    let resolver = env.resolver()?;
    let chosen = resolver
        .catalog
        .dialect
        .choose_common_type("CASE", &|| {
            exprs
                .clone()
                .zip(types)
                .map(|(expr, ty)| super::common_type_input_of_type(expr, ty.clone(), env))
                .collect()
        })
        .ok()??;
    Some(cast_type(&chosen, resolver.schema()))
}

/// The type of the operand `expr`, whose type is `ty`, as a dialect sees it.
/// A plain type is only named for a value whose type is declared (see
/// [reads_only_declared_types]).
pub(super) fn dialect_operand_type(expr: &ast::Expr, ty: ExprType, env: &TypeEnv) -> OperandType {
    let schema = env.schema();
    let (element, dimensions) = match without_domain(ty, schema) {
        ExprType::Array {
            element,
            dimensions,
        } => (without_domain(*element, schema), dimensions),
        scalar => (scalar, 0),
    };
    // FIXME(pg-catalog): PostgreSQL types have no dimensions, so every array is one type, such as int4[]. An expression tree that carries PostgreSQL types replaces this clamp.
    let dimensions = dimensions.min(1);
    let registered = |name: &str| {
        OperandType::Registered(ast::Type {
            namespace: None,
            name: name.to_string(),
            size: None,
            array_dimensions: dimensions,
        })
    };
    let engine = |ty| OperandType::Engine {
        ty,
        array_dimensions: dimensions,
    };
    match element {
        ExprType::Untyped => match without_wrappers(expr) {
            ast::Expr::Literal(ast::Literal::String(text)) => {
                OperandType::StringLiteral(super::sanitize_string(text))
            }
            // Only a string literal itself takes its type from where it is
            // used. A CASE, a subquery, a column of a VALUES list or an array
            // whose values are string literals holds their text, and
            // PostgreSQL resolves such an expression to text too.
            _ => engine(EngineType::Text),
        },
        // PostgreSQL resolves a CASE, coalesce or nullif of only NULLs to text.
        ExprType::Null => engine(EngineType::Text),
        ExprType::Builtin(BuiltinType::Any) => OperandType::Untyped,
        ExprType::Custom { type_def, .. } if type_def.enum_values().is_some() => {
            OperandType::Enum(ast::Type {
                namespace: None,
                name: type_def.stored_name().to_string(),
                size: None,
                array_dimensions: dimensions,
            })
        }
        ExprType::Custom { type_def, .. } => registered(type_def.stored_name()),
        ExprType::Record { .. } if dimensions == 0 => OperandType::Record,
        ExprType::Builtin(BuiltinType::Boolean) => match schema.type_of_conditions() {
            Some(type_def) => registered(type_def.stored_name()),
            None => engine(EngineType::Integer),
        },
        ExprType::Builtin(builtin) if reads_only_declared_types(expr, env) => {
            engine(match builtin {
                BuiltinType::Integer | BuiltinType::Boolean => EngineType::Integer,
                BuiltinType::Real => EngineType::Real,
                BuiltinType::Decimal => EngineType::Decimal,
                BuiltinType::Numeric => EngineType::Number,
                BuiltinType::Text => EngineType::Text,
                BuiltinType::Blob => EngineType::Blob,
                BuiltinType::Any => return OperandType::Untyped,
            })
        }
        _ => OperandType::Unnamed,
    }
}

/// FIXME(registered-types): The catalog tables declare some columns with another type than PostgreSQL (a boolean as INTEGER, a regproc as TEXT), and a subquery column does not say what type it has. So an operand that reads any of them is not checked. Once types are registered, every column and subquery column has its own type and this function goes away.
/// Whether every value that `expr` reads has a declared type. A column of a
/// table that is not STRICT, such as a virtual table, may hold any value, and
/// the type of a subquery's column does not say where its values come from.
fn reads_only_declared_types(expr: &ast::Expr, env: &TypeEnv) -> bool {
    let mut declared = true;
    let _ = super::walk_expr(
        expr,
        &mut |expr: &ast::Expr| -> Result<super::WalkControl> {
            declared &= match expr {
                ast::Expr::Column {
                    table,
                    database: _database,
                    column: _column,
                    is_rowid_alias: _is_rowid_alias,
                } => env
                    .tables()
                    .and_then(|tables| tables.find_table_by_internal_id(*table))
                    .is_some_and(|(_, table)| table.is_strict()),
                ast::Expr::SubqueryResult { .. }
                | ast::Expr::Subquery(_)
                | ast::Expr::Register { .. } => false,
                _ => true,
            };
            Ok(super::WalkControl::Continue)
        },
    );
    declared
}

/// The source of a value read from `column`.
pub(in crate::translate) fn cast_source_of_column_type(
    column: &Column,
    schema: &Schema,
) -> CastSource {
    if column.ty_str.is_empty() {
        return CastSource::Unnamed;
    }
    CastSource::Typed(
        type_ref_of_name(
            &column.ty_str,
            column.array_dimensions(),
            column_modifiers(column),
            schema,
        ),
        None,
    )
}

/// The source of a value that is the result of `expr`, as a dialect sees it.
/// A parameter has no type of its own, as a string literal has none.
pub(in crate::translate) fn cast_source_of(
    expr: &ast::Expr,
    env: &TypeEnv,
    schema: &Schema,
) -> CastSource {
    let ty = type_of(expr, env);
    let is_parameter = matches!(without_wrappers(expr), ast::Expr::Parameter(_));
    if is_parameter && matches!(ty, ExprType::Builtin(BuiltinType::Any)) {
        return CastSource::Untyped;
    }
    let mut source = dialect_cast_source(ty, schema);
    if let (CastSource::Typed(_, dialect_type), TypeEnv::Statement { tables, resolver }) =
        (&mut source, env)
    {
        *dialect_type = crate::translate::expr::expr_dialect_type(expr, *tables, resolver);
    }
    source
}

/// The type of a cast operand as a dialect sees it.
pub(in crate::translate) fn dialect_cast_source(ty: ExprType, schema: &Schema) -> CastSource {
    let typed = |identity, array_dimensions| {
        CastSource::Typed(
            TypeRef {
                identity,
                array_dimensions,
                modifiers: Vec::new(),
            },
            None,
        )
    };
    let named = |name: &str| typed(TypeIdentity::Name(name.to_string()), 0);
    match without_domain(ty, schema) {
        ExprType::Untyped => CastSource::Untyped,
        // A value of any kind, such as the result of most functions.
        ExprType::Builtin(BuiltinType::Any) => CastSource::Unnamed,
        ExprType::Builtin(BuiltinType::Decimal | BuiltinType::Numeric) => named("NUMERIC"),
        ExprType::Builtin(BuiltinType::Boolean) => match schema.type_of_conditions() {
            Some(type_def) => typed(TypeIdentity::Registered(Arc::clone(type_def)), 0),
            None => named(BuiltinType::Boolean.sqlite_name()),
        },
        ExprType::Builtin(builtin) => named(builtin.sqlite_name()),
        ExprType::Custom { type_def, .. } => typed(TypeIdentity::Registered(type_def), 0),
        ExprType::Array {
            element,
            dimensions,
        } => match dialect_cast_source(*element, schema) {
            CastSource::Typed(element, _) => typed(element.identity, dimensions),
            // FIXME(pg-catalog): PostgreSQL resolves an array of untyped elements to text[]. A dialect that types the expression replaces this.
            CastSource::Untyped => typed(TypeIdentity::Name("TEXT".to_string()), dimensions),
            CastSource::Unnamed => typed(TypeIdentity::Name("ANY".to_string()), dimensions),
        },
        _ => CastSource::Unnamed,
    }
}

/// The modifiers that `column` is declared with.
pub(in crate::translate) fn column_modifiers(column: &crate::schema::Column) -> Vec<ast::Expr> {
    column
        .ty_params
        .iter()
        .map(|param| (**param).clone())
        .collect()
}

/// The declared type of the table column `column`, with its modifiers, and
/// the type of its values: the declared type without its domains, also the
/// domain of the elements of an array. None when the column holds values of
/// any type, as a column without a declared type does.
pub fn column_type_refs(
    column: &crate::schema::Column,
    is_strict: bool,
    schema: &Schema,
) -> Option<(TypeRef, TypeRef)> {
    let CastSource::Typed(base, _) =
        dialect_cast_source(column_type(column, is_strict, schema), schema)
    else {
        return None;
    };
    let declared = type_ref_of_name(
        &column.ty_str,
        column.array_dimensions(),
        column_modifiers(column),
        schema,
    );
    Some((declared, base))
}

/// The type that a cast to `target` converts a value to: a domain casts as
/// the type it is based on, as a domain is a value of that type in a cast
/// source too (see [dialect_cast_source]). The checks of the domain run when
/// the value takes the domain, after the conversion. A domain over a type
/// that is not registered casts as that type, by its name.
pub(in crate::translate) fn cast_target_of(target: TypeRef, schema: &Schema) -> Result<TypeRef> {
    let TypeIdentity::Registered(type_def) = &target.identity else {
        return Ok(target);
    };

    if !type_def.is_domain {
        return Ok(target);
    }

    let resolved = schema
        .resolve_type_unchecked(type_def.stored_name())?
        .ok_or_else(|| {
            crate::LimboError::InternalError(format!(
                "domain {} is not registered",
                type_def.display_name()
            ))
        })?;
    let identity = match resolved.base_type() {
        Some(base) => TypeIdentity::Registered(Arc::clone(base)),
        None => TypeIdentity::Name(resolved.primitive.clone()),
    };

    Ok(TypeRef { identity, ..target })
}

/// The type written as `name`, with `array_dimensions` dimensions and the
/// modifiers `modifiers`: the registered type of that name when the schema has
/// one.
pub(in crate::translate) fn type_ref_of_name(
    name: &str,
    array_dimensions: u32,
    modifiers: Vec<ast::Expr>,
    schema: &Schema,
) -> TypeRef {
    let identity = match schema.get_type_def_unchecked(name) {
        Some(type_def) => TypeIdentity::Registered(Arc::clone(type_def)),
        None => TypeIdentity::Name(name.to_string()),
    };

    TypeRef {
        identity,
        array_dimensions,
        modifiers,
    }
}

fn common_of_types(types: impl Iterator<Item = ExprType>, schema: &Schema) -> ExprType {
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
            ) => ExprType::array(
                common_element_type(*a, *b, schema),
                a_dimensions.max(b_dimensions),
            ),
            (Some(common @ ExprType::Array { .. }), _) => common,
            (_, ty @ ExprType::Array { .. }) => ty,
            (Some(common), ty) => common_scalar_type(common, ty, schema),
        });
    }
    common.unwrap_or(ExprType::Null)
}

fn common_element_type(a: ExprType, b: ExprType, schema: &Schema) -> ExprType {
    match (a, b) {
        (a, b) if a.is_unknown_element() => b,
        (a, b) if b.is_unknown_element() => a,
        (a, b) => common_scalar_type(a, b, schema),
    }
}

fn common_scalar_type(a: ExprType, b: ExprType, schema: &Schema) -> ExprType {
    use BuiltinType::{Decimal, Integer, Numeric, Real, Text};
    match (a, b) {
        (ExprType::Unknown | ExprType::RowValue | ExprType::Record { .. }, _)
        | (_, ExprType::Unknown | ExprType::RowValue | ExprType::Record { .. }) => {
            ExprType::Unknown
        }
        (ExprType::NotKnownYet, _) | (_, ExprType::NotKnownYet) => ExprType::NotKnownYet,
        (ExprType::Untyped, ExprType::Untyped) => ExprType::Untyped,
        (
            ExprType::Untyped | ExprType::Builtin(Text),
            ExprType::Untyped | ExprType::Builtin(Text),
        ) => ExprType::Builtin(Text),
        (ExprType::Builtin(a), ExprType::Builtin(b)) if a == b => ExprType::Builtin(a),
        // The result of a comparison mixed with a value of the schema's type
        // for conditions is a value of that type: `coalesce(a < b, flag)`.
        (ExprType::Builtin(BuiltinType::Boolean), conditions @ ExprType::Custom { .. })
        | (conditions @ ExprType::Custom { .. }, ExprType::Builtin(BuiltinType::Boolean))
            if matches!(&conditions, ExprType::Custom { type_def, .. } if type_def.is_type_of_conditions) =>
        {
            conditions
        }
        // Mixed with another type it is an integer, as it is to SQLite:
        // `CASE WHEN c THEN a < b ELSE 5 END`.
        (ExprType::Builtin(BuiltinType::Boolean), other)
        | (other, ExprType::Builtin(BuiltinType::Boolean)) => {
            common_scalar_type(ExprType::Builtin(Integer), other, schema)
        }
        (ExprType::Builtin(Decimal), ExprType::Builtin(Integer))
        | (ExprType::Builtin(Integer), ExprType::Builtin(Decimal)) => ExprType::Builtin(Decimal),
        (
            a @ ExprType::Builtin(Integer | Real | Decimal | Numeric),
            b @ ExprType::Builtin(Integer | Real | Decimal | Numeric),
        ) => arithmetic_type(&sqlite_operand_type(a), &sqlite_operand_type(b)),
        (
            ExprType::Custom {
                type_def,
                params: a_params,
            },
            ExprType::Custom {
                type_def: b_type_def,
                params: b_params,
            },
        ) if same_type_def(&type_def, &b_type_def) => ExprType::Custom {
            type_def,
            params: if a_params == b_params {
                a_params
            } else {
                Vec::new()
            },
        },
        // A string literal is a value of the custom type it is mixed with, as in
        // PostgreSQL: coalesce(date_column, '2024-01-01') is a date.
        (custom @ ExprType::Custom { .. }, ExprType::Untyped)
        | (ExprType::Untyped, custom @ ExprType::Custom { .. }) => custom,
        // As in PostgreSQL, a domain mixed with any other type is a value of the
        // type it is based on: with `CREATE DOMAIN money AS numeric`,
        // coalesce(money_column, 2) is a numeric.
        (a, b) if is_domain(&a) || is_domain(&b) => {
            common_scalar_type(without_domain(a, schema), without_domain(b, schema), schema)
        }
        // A number mixed with a type that computes with exact numbers is a value
        // of that type without parameters: coalesce(numeric_column, 0) is a
        // numeric, and in `SELECT n FROM t UNION SELECT 10` and `SELECT n FROM t
        // UNION SELECT real_column` the column compares in numeric order. Its
        // stored form, a blob, would not compare with the other SELECT's numbers.
        (
            ExprType::Custom { type_def, .. },
            ExprType::Builtin(Integer | Decimal | Real | Numeric),
        )
        | (
            ExprType::Builtin(Integer | Decimal | Real | Numeric),
            ExprType::Custom { type_def, .. },
        ) if type_def.computes_with_exact_numbers() => ExprType::Custom {
            type_def,
            params: Vec::new(),
        },
        // Mixed with anything else, a custom type that does not compute with
        // exact numbers is a value of the kind its type reads as:
        // coalesce(smallint_column, 0) is an integer, and
        // coalesce(numeric_column, bigint_column) is a numeric.
        (a, b) if lacks_exact_numbers(&a) || lacks_exact_numbers(&b) => common_scalar_type(
            read_type_unless_exact_numbers(a),
            read_type_unless_exact_numbers(b),
            schema,
        ),
        // Two different types that compute with exact numbers.
        (ExprType::Custom { type_def, .. }, other) | (other, ExprType::Custom { type_def, .. }) => {
            common_scalar_type(stored_type(&type_def), other, schema)
        }
        _ => ExprType::Builtin(BuiltinType::Any),
    }
}

fn lacks_exact_numbers(ty: &ExprType) -> bool {
    matches!(ty, ExprType::Custom { type_def, .. } if !type_def.computes_with_exact_numbers())
}

fn read_type_unless_exact_numbers(ty: ExprType) -> ExprType {
    match &ty {
        ExprType::Custom { type_def, .. } if lacks_exact_numbers(&ty) => stored_type(type_def),
        ExprType::Custom { .. }
        | ExprType::Builtin(_)
        | ExprType::Array { .. }
        | ExprType::Untyped
        | ExprType::Null
        | ExprType::Unknown
        | ExprType::NotKnownYet
        | ExprType::RowValue
        | ExprType::Record { .. } => ty,
    }
}

pub fn is_domain(ty: &ExprType) -> bool {
    matches!(ty, ExprType::Custom { type_def, .. } if type_def.is_domain)
}

/// The type's name with each domain replaced by its base type: `boolean[]`
/// for an array of a domain over boolean. A condition, such as `1 = 1`, has
/// the name of the schema's type of conditions when the schema has one.
fn name_without_domains(ty: ExprType, schema: &Schema) -> String {
    let scalar = |ty: ExprType| match (without_domain(ty, schema), schema.type_of_conditions()) {
        (ExprType::Builtin(BuiltinType::Boolean), Some(type_def)) => ExprType::Custom {
            type_def: Arc::clone(type_def),
            params: Vec::new(),
        },
        (ty, _) => ty,
    };
    match ty {
        ExprType::Array {
            element,
            dimensions,
        } => ExprType::array(scalar(*element), dimensions).stored_name_text(),
        ty => scalar(ty).stored_name_text(),
    }
}

/// The type as a function that receives the types of its arguments gets it:
/// the name that [name_without_domains] gives, and for a record also its
/// fields, as `record("id" integer, "s" text)`. The name `record` alone does
/// not say what a record value holds.
pub(super) fn argument_type_text(ty: ExprType, schema: &Schema) -> String {
    match ty {
        ExprType::Record { fields } => {
            let fields: Vec<String> = fields
                .into_iter()
                .map(|(name, ty)| {
                    let name = name.replace('"', "\"\"");
                    format!("\"{name}\" {}", argument_type_text(ty, schema))
                })
                .collect();
            format!("record({})", fields.join(", "))
        }
        ty => name_without_domains(ty, schema),
    }
}

/// The type a domain is based on, without parameters: the first custom type
/// under the domain, or the built-in type it reads as. Other types are
/// returned unchanged.
pub fn without_domain(ty: ExprType, schema: &Schema) -> ExprType {
    let ExprType::Custom { type_def, .. } = &ty else {
        return ty;
    };
    if !type_def.is_domain {
        return ty;
    }
    match schema.without_domains(type_def).ok().flatten() {
        Some(type_def) => ExprType::Custom {
            type_def,
            params: Vec::new(),
        },
        None => stored_type(type_def),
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

#[cfg(test)]
mod type_name_tests {
    use super::*;

    fn type_of_schema(key: &str) -> ExprType {
        ExprType::Custom {
            type_def: Arc::new(TypeDef::from_domain(
                key,
                "integer",
                false,
                &[],
                None,
                format!("CREATE DOMAIN {key} AS integer"),
            )),
            params: Vec::new(),
        }
    }

    #[test]
    fn a_message_names_a_user_type_without_the_prefix_of_its_key() {
        let ty = type_of_schema("__turso_ns2_color");
        assert_eq!(ty.to_string(), "color");
        assert_eq!(ExprType::array(ty, 2).to_string(), "color[][]");
    }

    #[test]
    fn a_lookup_name_keeps_the_key_of_a_user_type() {
        let ty = type_of_schema("__turso_ns2_color");
        assert_eq!(ty.stored_name_text(), "__turso_ns2_color");
        assert_eq!(
            ExprType::array(ty, 1).stored_name_text(),
            "__turso_ns2_color[]"
        );
    }
}
