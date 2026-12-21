mod sqlite_schema_alter_rows;
mod sqlite_schema_rows;

pub use sqlite_schema_rows::SqliteCatalog;
pub(crate) use sqlite_schema_rows::{
    alloc_sqlite_schema_cursor, emit_delete_sequence_backing_table_row,
    emit_open_sqlite_schema_cursor, emit_schema_entry, open_sqlite_schema_for_write,
    SchemaEntryType,
};

use crate::dialect::{
    AutomaticIndex, CastSource, CatalogCmd, CmdContext, CreateSchema, CreateTable, CreateType,
    CreateVirtualTable, DomainDefinition, DropSchema, DropTable, DropType, EnumLabelChange,
    ForeignKeyColumnCountCheck, TableText, TypeIdentity, TypeRef,
};
use std::collections::BTreeSet;

use crate::sync::Arc;
use crate::LimboError;

use crate::ext::VTabImpl;
use crate::function::{Deterministic, Func, ResultType, ReturnType};
use crate::namespace::is_reserved_object_name;
use crate::namespace::{NamespaceId, NamespaceRef};

use crate::schema::{
    create_table, translate_ident_to_string_literal, type_registry_key, BTreeCharacteristics,
    BTreeTable, ColDef, Column, ConstraintPlacement, ForeignKey, ForeignKeyTargetProblem,
    RelationKind, Schema, SchemaObjectType, StructDef, Table, Type, TypeDef, TypeDefKind, UnionDef,
    SQLITE_SEQUENCE_TABLE_NAME, TURSO_TYPES_TABLE_NAME,
};
use crate::stats::STATS_TABLE;
use crate::storage::pager::CreateBTreeFlags;
use crate::translate::catalog::CatalogContext;
use crate::translate::collate::CollationSeq;
use crate::translate::delete::emit_delete_of_dropped_table;
use crate::translate::emitter::{prepare_cdc_if_necessary, Resolver};
use crate::translate::expr::{
    bind_generated_column, bind_self_reference, takes_input_of_type, walk_expr, SelfReference,
    WalkControl,
};
use crate::translate::index::check_index_key_column_type;
use crate::translate::plan::{compound_column_affinity, Plan, QueryDestination};
use crate::translate::select::{emit_select_plan, prepare_select_plan};
use crate::translate::stored_names::StoredNames;
use crate::translate::{roles, ProgramBuilder, ProgramBuilderOpts};
use crate::util::{
    check_expr_references_column, column_declared_type, dequote, escape_sql_string_literal,
    is_builtin_strict_type, normalize_ident, quote_identifier, walk_expr_with_subqueries,
    walk_schema_expressions, SchemaExprOwner, PRIMARY_KEY_AUTOMATIC_INDEX_NAME_PREFIX,
};
use crate::vdbe::builder::CursorType;
use crate::vdbe::insn::{
    to_u32, {CmpInsFlags, Cookie, InsertFlags, Insn, RegisterOrLiteral, TypeText},
};
use crate::{bail_error, bail_parse_error, turso_assert, turso_assert_eq, Result};
use crate::{Connection, Value, MAIN_DB_ID};

use crate::ast;
use crate::ast::{ColumnDefinition, TableInternalId};
use turso_ext::VTabKind;

pub(super) fn validate_default_expr(expr: &ast::Expr, col: &ColumnDefinition) -> Result<()> {
    let expr = translate_ident_to_string_literal(expr).unwrap_or_else(|| Box::new(expr.clone()));
    walk_expr(&expr, &mut |e: &ast::Expr| -> Result<WalkControl> {
        match e {
            ast::Expr::Column { .. }
            | ast::Expr::RowId { .. }
            | ast::Expr::Name(_)
            | ast::Expr::Qualified(_, _)
            | ast::Expr::DoublyQualified(_, _, _)
            | ast::Expr::Parameter(_)
            | ast::Expr::Raise(_, _)
            | ast::Expr::Exists(_)
            | ast::Expr::InSelect { .. }
            | ast::Expr::InTable { .. }
            | ast::Expr::Subquery(_)
            | ast::Expr::SubqueryResult { .. }
            | ast::Expr::Id(_) => {
                bail_parse_error!(
                    "default value of column [{}] is not constant",
                    col.col_name.as_str()
                );
            }
            ast::Expr::FunctionCall { filter_over, .. }
            | ast::Expr::FunctionCallStar { filter_over, .. }
                if filter_over.filter_clause.is_some() || filter_over.over_clause.is_some() =>
            {
                bail_parse_error!(
                    "default value of column [{}] is not constant",
                    col.col_name.as_str()
                );
            }
            _ => Ok(WalkControl::Continue),
        }
    })?;
    Ok(())
}

/// Resolved type of an expression node for strict type checking of CHECK constraints.
/// In STRICT tables, every comparison operand must have a determinable, compatible type.
/// If a type cannot be determined (e.g. function calls), the user must use an explicit CAST.
// FIXME(registered-types): This checks the kinds of values that the engine has, not the types of the dialect, so it refuses `bytea_column = '\x6162'` where PostgreSQL reads the literal as bytea. A typed expression tree gives the check the types it needs.
#[derive(Debug, Clone, PartialEq)]
enum CheckExprType {
    Integer,
    Real,
    Text,
    Blob,
    Any,
    Null,
}

impl CheckExprType {
    fn is_numeric(&self) -> bool {
        matches!(self, Self::Integer | Self::Real)
    }

    /// A value of unknown type, such as `coalesce(int_col, text_col)`, may be
    /// a number, so arithmetic on it is allowed, as comparing it is.
    fn may_be_numeric(&self) -> bool {
        self.is_numeric() || *self == Self::Any
    }

    fn is_compatible_with(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Null, _) | (_, Self::Null) => true,
            (Self::Any, _) | (_, Self::Any) => true,
            (a, b) if a == b => true,
            (a, b) if a.is_numeric() && b.is_numeric() => true,
            _ => false,
        }
    }

    fn display_name(&self) -> &str {
        match self {
            Self::Integer => "INTEGER",
            Self::Real => "REAL",
            Self::Text => "TEXT",
            Self::Blob => "BLOB",
            Self::Any => "ANY",
            Self::Null => "NULL",
        }
    }
}

/// Resolve the type of an expression node in a CHECK constraint, whose
/// names are bound to the columns of the table.
/// Returns an error if the type cannot be determined — the user must use CAST.
fn resolve_check_expr_type(
    expr: &ast::Expr,
    columns: &[&ast::ColumnDefinition],
    resolver: &CatalogContext,
) -> Result<CheckExprType> {
    use ast::{Literal, Operator, UnaryOperator};
    match expr {
        ast::Expr::Column {
            column,
            database: _database,
            table: _table,
            is_rowid_alias: _is_rowid_alias,
        } => resolve_column_type(columns[*column], resolver),
        ast::Expr::RowId {
            database: _database,
            table: _table,
        } => Ok(CheckExprType::Integer),
        ast::Expr::Literal(lit) => match lit {
            Literal::Numeric(s) => {
                if s.contains('.') || s.contains('e') || s.contains('E') {
                    Ok(CheckExprType::Real)
                } else {
                    Ok(CheckExprType::Integer)
                }
            }
            Literal::String(_) => Ok(CheckExprType::Text),
            Literal::Blob(_) => Ok(CheckExprType::Blob),
            Literal::Null => Ok(CheckExprType::Null),
            Literal::True | Literal::False => Ok(CheckExprType::Integer),
            Literal::CurrentDate | Literal::CurrentTime | Literal::CurrentTimestamp => {
                Ok(CheckExprType::Text)
            }
            Literal::Keyword(s) => {
                bail_parse_error!(
                    "cannot determine type of '{}' in CHECK constraint; use CAST",
                    s
                );
            }
        },
        ast::Expr::Parenthesized(exprs) => {
            if exprs.len() == 1 {
                resolve_check_expr_type(&exprs[0], columns, resolver)
            } else {
                bail_parse_error!(
                    "cannot determine type of expression in CHECK constraint; use CAST"
                );
            }
        }
        ast::Expr::Collate(inner, _) => resolve_check_expr_type(inner, columns, resolver),
        ast::Expr::Cast {
            type_name,
            expr: _expr,
        } => {
            if let Some(ref tn) = type_name {
                resolve_type_name(&dequote(&tn.name), resolver)
            } else {
                bail_parse_error!(
                    "cannot determine type of CAST in CHECK constraint; use CAST with explicit type"
                );
            }
        }
        ast::Expr::Unary(op, inner) => match op {
            UnaryOperator::Negative | UnaryOperator::Positive => {
                let inner_ty = resolve_check_expr_type(inner, columns, resolver)?;
                if !inner_ty.may_be_numeric() && inner_ty != CheckExprType::Null {
                    bail_parse_error!(
                        "unary minus/plus requires a numeric type, got {}",
                        inner_ty.display_name()
                    );
                }
                Ok(inner_ty)
            }
            UnaryOperator::BitwiseNot => Ok(CheckExprType::Integer),
            UnaryOperator::Not => Ok(CheckExprType::Integer),
        },
        ast::Expr::Binary(lhs, op, rhs) => {
            match op {
                // Arithmetic: both must be numeric, result follows promotion rules
                Operator::Add | Operator::Subtract | Operator::Multiply | Operator::Divide => {
                    let lty = resolve_check_expr_type(lhs, columns, resolver)?;
                    let rty = resolve_check_expr_type(rhs, columns, resolver)?;
                    if lty == CheckExprType::Null || rty == CheckExprType::Null {
                        return Ok(CheckExprType::Null);
                    }
                    if !lty.may_be_numeric() || !rty.may_be_numeric() {
                        bail_parse_error!(
                            "arithmetic requires numeric types, got {} and {}",
                            lty.display_name(),
                            rty.display_name()
                        );
                    }
                    if lty == CheckExprType::Any || rty == CheckExprType::Any {
                        Ok(CheckExprType::Any)
                    } else if lty == CheckExprType::Real || rty == CheckExprType::Real {
                        Ok(CheckExprType::Real)
                    } else {
                        Ok(CheckExprType::Integer)
                    }
                }
                Operator::Modulus => Ok(CheckExprType::Integer),
                Operator::Concat => Ok(CheckExprType::Text),
                Operator::BitwiseAnd
                | Operator::BitwiseOr
                | Operator::LeftShift
                | Operator::RightShift => Ok(CheckExprType::Integer),
                // Logical: recurse to find nested comparisons
                Operator::And | Operator::Or => {
                    // The result of AND/OR is boolean (integer), but we need to
                    // recurse to validate any comparisons inside.
                    validate_check_types_in_expr(lhs, columns, resolver)?;
                    validate_check_types_in_expr(rhs, columns, resolver)?;
                    Ok(CheckExprType::Integer)
                }
                // Comparison operators: validate type compatibility and return Integer (boolean)
                Operator::Equals
                | Operator::NotEquals
                | Operator::Less
                | Operator::LessEquals
                | Operator::Greater
                | Operator::GreaterEquals => {
                    let lty = resolve_check_expr_type(lhs, columns, resolver)?;
                    let rty = resolve_check_expr_type(rhs, columns, resolver)?;
                    if !can_compare(&lty, &rty, resolver) {
                        bail_parse_error!(
                            "type mismatch in CHECK constraint: cannot compare {} with {}",
                            lty.display_name(),
                            rty.display_name()
                        );
                    }
                    Ok(CheckExprType::Integer)
                }
                // IS/IS NOT are NULL-checking operators, skip type validation
                Operator::Is | Operator::IsNot => Ok(CheckExprType::Integer),
                _ => {
                    bail_parse_error!(
                        "cannot determine type of expression in CHECK constraint; use CAST"
                    );
                }
            }
        }
        ast::Expr::NotNull(_) | ast::Expr::IsNull(_) => Ok(CheckExprType::Integer),
        ast::Expr::FunctionCall {
            name,
            args,
            distinctness: _distinctness,
            order_by: _order_by,
            within_group: _within_group,
            filter_over: _filter_over,
            schema_expr: _schema_expr,
        } => {
            if let Some(func) = resolver.resolve_function(name.as_str(), args.len())? {
                resolve_func_return_type(&func, name.as_str(), args, columns, resolver)
            } else {
                bail_parse_error!(
                    "cannot determine return type of function {}() in CHECK constraint; \
                     wrap with CAST to specify the type, e.g. CAST({}(...) AS INTEGER)",
                    name.as_str(),
                    name.as_str()
                );
            }
        }
        ast::Expr::FunctionCallStar {
            name,
            filter_over: _filter_over,
            schema_expr: _schema_expr,
        } => {
            if let Some(func) = resolver.resolve_function(name.as_str(), 0)? {
                resolve_func_return_type(&func, name.as_str(), &[], columns, resolver)
            } else {
                bail_parse_error!(
                    "cannot determine return type of function {}() in CHECK constraint; \
                     wrap with CAST to specify the type, e.g. CAST({}(...) AS INTEGER)",
                    name.as_str(),
                    name.as_str()
                );
            }
        }
        _ => {
            bail_parse_error!("cannot determine type of expression in CHECK constraint; use CAST");
        }
    }
}

/// Resolve the return type of a function for CHECK constraint type checking.
fn resolve_func_return_type(
    func: &Func,
    name: &str,
    args: &[Box<ast::Expr>],
    columns: &[&ast::ColumnDefinition],
    resolver: &CatalogContext,
) -> Result<CheckExprType> {
    if func.is_aggregate() {
        bail_error!(MisusedAggregate, "misuse of aggregate function {}()", name);
    }
    let type_of = |arg: &ast::Expr| resolve_check_expr_type(arg, columns, resolver);
    // A call with the wrong number of arguments is reported when it is translated.
    let first_argument = || args.first().map(|arg| type_of(arg)).transpose();
    match func.result_type() {
        ResultType::Declared(ReturnType::Integer | ReturnType::Boolean) => {
            Ok(CheckExprType::Integer)
        }
        ResultType::Declared(ReturnType::Real) => Ok(CheckExprType::Real),
        ResultType::Declared(ReturnType::Text) => Ok(CheckExprType::Text),
        ResultType::Declared(ReturnType::Blob) => Ok(CheckExprType::Blob),
        ResultType::FirstArgument => Ok(first_argument()?.unwrap_or(CheckExprType::Any)),
        ResultType::OneOfTheArguments => common_check_type(args.iter().map(|arg| type_of(arg))),
        ResultType::OneOfTheIifValues => {
            common_check_type(iif_values(args).map(|arg| type_of(arg)))
        }
        ResultType::OneOfTheFirstAndThirdArguments => {
            common_check_type(first_and_third_arguments(args).map(|arg| type_of(arg)))
        }
        // ceil, floor and trunc give an integer for an integer and a real for
        // a real. A text or blob argument is first converted to a number,
        // which may be either.
        ResultType::NumberOfTheFirstArgumentsType => Ok(match first_argument()? {
            Some(ty @ (CheckExprType::Integer | CheckExprType::Real | CheckExprType::Null)) => ty,
            _ => CheckExprType::Any,
        }),
        // abs gives a real for text or a blob, without converting it first.
        ResultType::AbsOfTheFirstArgument => Ok(match first_argument()? {
            Some(
                ty @ (CheckExprType::Integer
                | CheckExprType::Real
                | CheckExprType::Null
                | CheckExprType::CustomType(_)),
            ) => ty,
            Some(CheckExprType::Text | CheckExprType::Blob) => CheckExprType::Real,
            Some(CheckExprType::Any) | None => CheckExprType::Any,
        }),
        ResultType::RealForARealArgument => Ok(CheckExprType::Real),
        // substr returns a blob for a blob and text for a number or text.
        ResultType::TextOrBlobLikeTheFirstArgument => Ok(match first_argument()? {
            Some(ty @ (CheckExprType::Blob | CheckExprType::Any | CheckExprType::Null)) => ty,
            Some(CheckExprType::Integer | CheckExprType::Real | CheckExprType::Text) => {
                CheckExprType::Text
            }
            Some(CheckExprType::CustomType(_)) | None => CheckExprType::Any,
        }),
        ResultType::Unknown if matches!(func, Func::External(_)) => {
            bail_parse_error!(
                "cannot determine return type of function {}() in CHECK constraint; \
                 wrap with CAST to specify the type, e.g. CAST({}(...) AS INTEGER)",
                name,
                name
            );
        }
        ResultType::Unknown => Ok(CheckExprType::Any),
    }
}

/// The type of a function that returns one of several values: the type they
/// all share, REAL for a mix of integers and reals, and otherwise any type.
/// NULL values don't count.
fn common_check_type(types: impl Iterator<Item = Result<CheckExprType>>) -> Result<CheckExprType> {
    let mut common = CheckExprType::Null;
    for ty in types {
        let ty = ty?;
        common = match (common, ty) {
            (common, CheckExprType::Null) => common,
            (CheckExprType::Null, ty) => ty,
            (common, ty) if common == ty => common,
            (
                CheckExprType::Integer | CheckExprType::Real,
                CheckExprType::Integer | CheckExprType::Real,
            ) => CheckExprType::Real,
            _ => CheckExprType::Any,
        };
    }
    Ok(common)
}

/// Resolve a column's type from its definition.
fn resolve_column_type(
    col: &ast::ColumnDefinition,
    resolver: &CatalogContext,
) -> Result<CheckExprType> {
    if let Some(ref col_type) = col.col_type {
        resolve_type_name(&column_declared_type(&col_type.name), resolver)
    } else {
        // No type specified — in STRICT tables this would be caught elsewhere,
        // but treat as ANY for CHECK validation purposes.
        Ok(CheckExprType::Any)
    }
}

/// Resolve a type name string to a CheckExprType.
fn resolve_type_name(type_name: &str, resolver: &CatalogContext) -> Result<CheckExprType> {
    let name_bytes = type_name.as_bytes();
    let result = turso_macros::match_ignore_ascii_case!(match name_bytes {
        b"INT" | b"INTEGER" => Some(CheckExprType::Integer),
        b"REAL" | b"FLOAT" | b"DOUBLE" => Some(CheckExprType::Real),
        b"TEXT" => Some(CheckExprType::Text),
        b"BLOB" => Some(CheckExprType::Blob),
        b"ANY" => Some(CheckExprType::Any),
        _ => None,
    });
    if let Some(ty) = result {
        return Ok(ty);
    }
    bail_parse_error!("unknown type '{}' in CHECK constraint", type_name);
}

/// Walk a CHECK expression and validate that all comparisons have compatible types.
/// Only called for STRICT tables.
fn validate_check_types_in_expr(
    expr: &ast::Expr,
    columns: &[&ast::ColumnDefinition],
    resolver: &CatalogContext,
) -> Result<()> {
    use ast::Operator;
    match expr {
        ast::Expr::Binary(lhs, op, rhs) => {
            match op {
                Operator::Equals
                | Operator::NotEquals
                | Operator::Less
                | Operator::LessEquals
                | Operator::Greater
                | Operator::GreaterEquals => {
                    let lty = resolve_check_expr_type(lhs, columns, resolver)?;
                    let rty = resolve_check_expr_type(rhs, columns, resolver)?;
                    if !can_compare(&lty, &rty, resolver) {
                        bail_parse_error!(
                            "type mismatch in CHECK constraint: cannot compare {} with {}",
                            lty.display_name(),
                            rty.display_name()
                        );
                    }
                }
                Operator::And | Operator::Or => {
                    validate_check_types_in_expr(lhs, columns, resolver)?;
                    validate_check_types_in_expr(rhs, columns, resolver)?;
                }
                // Arithmetic, concat, bitwise — recurse to find nested comparisons
                _ => {
                    validate_check_types_in_expr(lhs, columns, resolver)?;
                    validate_check_types_in_expr(rhs, columns, resolver)?;
                }
            }
        }
        ast::Expr::Between {
            lhs,
            start,
            end,
            not: _not,
        } => {
            let lty = resolve_check_expr_type(lhs, columns, resolver)?;
            let sty = resolve_check_expr_type(start, columns, resolver)?;
            let ety = resolve_check_expr_type(end, columns, resolver)?;
            if !can_compare(&lty, &sty, resolver) {
                bail_parse_error!(
                    "type mismatch in CHECK BETWEEN: cannot compare {} with {}",
                    lty.display_name(),
                    sty.display_name()
                );
            }
            if !can_compare(&lty, &ety, resolver) {
                bail_parse_error!(
                    "type mismatch in CHECK BETWEEN: cannot compare {} with {}",
                    lty.display_name(),
                    ety.display_name()
                );
            }
        }
        ast::Expr::InList {
            lhs,
            rhs,
            not: _not,
        } => {
            let lty = resolve_check_expr_type(lhs, columns, resolver)?;
            for item in rhs {
                let ity = resolve_check_expr_type(item, columns, resolver)?;
                if !can_compare(&lty, &ity, resolver) {
                    bail_parse_error!(
                        "type mismatch in CHECK IN list: cannot compare {} with {}",
                        lty.display_name(),
                        ity.display_name()
                    );
                }
            }
        }
        ast::Expr::Parenthesized(exprs) => {
            for e in exprs {
                validate_check_types_in_expr(e, columns, resolver)?;
            }
        }
        ast::Expr::Unary(_, inner) => {
            validate_check_types_in_expr(inner, columns, resolver)?;
        }
        ast::Expr::Case {
            base,
            when_then_pairs,
            else_expr,
        } => {
            if let Some(op) = base {
                validate_check_types_in_expr(op, columns, resolver)?;
            }
            for (when_expr, then_expr) in when_then_pairs {
                validate_check_types_in_expr(when_expr, columns, resolver)?;
                validate_check_types_in_expr(then_expr, columns, resolver)?;
            }
            if let Some(else_e) = else_expr {
                validate_check_types_in_expr(else_e, columns, resolver)?;
            }
        }
        ast::Expr::FunctionCall {
            args,
            name: _name,
            distinctness: _distinctness,
            order_by: _order_by,
            within_group: _within_group,
            filter_over: _filter_over,
            schema_expr: _schema_expr,
        } => {
            for arg in args {
                validate_check_types_in_expr(arg, columns, resolver)?;
            }
        }
        ast::Expr::TypedCall { args, .. } => {
            for arg in args {
                validate_check_types_in_expr(arg, columns, resolver)?;
            }
        }
        // The typer already checked the types.
        ast::Expr::Typed(_) => {}
        ast::Expr::Unresolved(_) => unreachable!("name binding replaces each unresolved node"),
        // The child expressions of these variants are not checked. SQLite accepts
        // a CHECK with a mismatched comparison inside them, so databases that hold
        // such a CHECK must still open and vacuum.
        ast::Expr::Cast { .. }
        | ast::Expr::Collate(_, _)
        | ast::Expr::IsNull(_)
        | ast::Expr::NotNull(_)
        | ast::Expr::Like { .. }
        | ast::Expr::InSelect { .. }
        | ast::Expr::InTable { .. }
        | ast::Expr::Array { .. }
        | ast::Expr::MergedColumn(_) => {}
        // Leaves, and subqueries, which a CHECK constraint cannot contain
        ast::Expr::Id(_)
        | ast::Expr::Name(_)
        | ast::Expr::Qualified(_, _)
        | ast::Expr::DoublyQualified(_, _, _)
        | ast::Expr::Literal(_)
        | ast::Expr::Parameter(_)
        | ast::Expr::Register { .. }
        | ast::Expr::AggregateOfEnclosingQuery { .. }
        | ast::Expr::Column { .. }
        | ast::Expr::RowId { .. }
        | ast::Expr::Default
        | ast::Expr::FunctionCallStar { .. }
        | ast::Expr::Raise(_, _)
        | ast::Expr::Exists(_)
        | ast::Expr::Subquery(_)
        | ast::Expr::SubqueryResult { .. } => {}
    }
    Ok(())
}

fn validate(
    body: &ast::CreateTableBody,
    table_name: &str,
    namespace: NamespaceRef,
    binder: &Resolver,
    connection: &Arc<Connection>,
) -> Result<()> {
    let is_nested = connection.is_nested_stmt();
    let resolver = &binder.catalog;
    if let ast::CreateTableBody::ColumnsAndConstraints {
        options,
        columns,
        constraints,
    } = &body
    {
        if columns.len() > crate::types::MAX_COLUMN {
            return Err(LimboError::ParseError(format!(
                "too many columns on {table_name}"
            )));
        }
        for i in 0..columns.len() {
            let col_i = &columns[i];
            for constraint in &col_i.constraints {
                match &constraint.constraint {
                    ast::ColumnConstraint::Default(expr) => {
                        validate_default_expr(expr, col_i)?;
                    }
                    // In a typed dialect, the typer reads the collation with the column's type.
                    ast::ColumnConstraint::Collate { .. } if binder.typing.has_typer() => {}
                    ast::ColumnConstraint::Collate { collation_name } => {
                        let collation = resolver.resolve_collation(collation_name.as_str())?;
                        if collation.is_custom() {
                            bail_parse_error!(
                                "custom collations are not supported in schema definitions"
                            );
                        }
                    }
                    _ => {}
                }
            }
            for j in &columns[(i + 1)..] {
                if crate::schema::ident::same(
                    resolver.schema().ident_rules(),
                    col_i.col_name.as_str(),
                    j.col_name.as_str(),
                ) {
                    bail_error!(
                        DuplicateColumn,
                        "duplicate column name: {}",
                        j.col_name.as_str()
                    );
                }
            }
        }
        let is_strict = options.contains_strict();

        for c in columns {
            check_column_type(c, table_name, is_strict, resolver)?;
        }

        let mut table = create_table(
            table_name,
            body,
            0,
            resolver.dialect.supports_namespaces(),
            resolver.schema().ident_rules(),
            resolver.dialect.foreign_key_column_count_check(),
            crate::schema::ColumnTyping {
                typer: resolver.typer_if_any(),
                search_order: resolver.search_order(),
                usage_role: resolver.usage_role(),
            },
        )?;
        // As in SQLite's sqlite3EndTable, the CHECK constraints are bound
        // first and the generated columns after them.
        let self_table = Table::BTree(Arc::new(table.clone()));
        let bind = |expr: &ast::Expr, kind| {
            let mut expr = expr.clone();
            bind_self_reference(
                &mut expr,
                &self_table,
                TableInternalId::SELF_TABLE,
                namespace,
                kind,
                binder,
            )?;
            Ok::<_, LimboError>(expr)
        };
        // In STRICT tables, validate that CHECK constraint comparisons have
        // compatible types. This catches type mismatches at CREATE TABLE time
        // rather than producing wrong results at INSERT/UPDATE time.
        let col_refs: Vec<&ast::ColumnDefinition> = columns.iter().collect();
        let column_constraints = columns.iter().flat_map(|c| &c.constraints);
        let column_checks = column_constraints
            .clone()
            .filter_map(|c| match &c.constraint {
                ast::ColumnConstraint::Check { expr, .. } => Some(expr),
                _ => None,
            });
        let table_checks = constraints.iter().filter_map(|c| match &c.constraint {
            ast::TableConstraint::Check { expr, .. } => Some(expr),
            _ => None,
        });
        for expr in column_checks.chain(table_checks) {
            let expr = bind(expr, SelfReference::Check)?;
            if is_strict && resolver.dialect.core_checks_check_constraint_types() {
                validate_check_types_in_expr(&expr, &col_refs, resolver)?;
            }
        }
        for (pos, column) in columns.iter().enumerate() {
            for constraint in &column.constraints {
                if let ast::ColumnConstraint::Generated { expr, .. } = &constraint.constraint {
                    bind_generated_column(
                        &mut expr.as_ref().clone(),
                        &self_table,
                        pos,
                        TableInternalId::SELF_TABLE,
                        namespace,
                        binder,
                    )?;
                }
            }
        }
        // Rules for new tables only: VACUUM creates the tables the database
        // already has as nested statements, and those may break these rules.
        if !is_nested {
            // Checked here rather than in `create_table` so that databases
            // where older Turso versions stored such tables still open.
            for constraint in constraints {
                if let ast::TableConstraint::ForeignKey { columns, .. } = &constraint.constraint {
                    check_foreign_key_columns_exist(&table, columns)?;
                }
            }
            if !table.has_rowid {
                if table.has_autoincrement {
                    bail_parse_error!("AUTOINCREMENT is not allowed on WITHOUT ROWID tables");
                }
                if table.primary_key_columns.is_empty() {
                    bail_parse_error!("PRIMARY KEY missing on table {}", table_name);
                }
                if table.unique_sets.iter().any(|us| !us.is_primary_key) {
                    bail_parse_error!(
                        "secondary UNIQUE constraints on WITHOUT ROWID tables are not supported"
                    );
                }
            } else if table.has_autoincrement {
                // SQLite allows AUTOINCREMENT only on a key declared exactly as
                // INTEGER PRIMARY KEY: quotes around INTEGER are allowed, a size
                // such as INTEGER(8), an array type such as INTEGER[] and an
                // inline DESC are not. This is checked here rather than in
                // `create_table` so that databases where older Turso versions
                // stored such tables still open.
                let (pk_name, pk_order) = &table.primary_key_columns[0];
                let is_integer_primary_key = table.get_column(pk_name).is_some_and(|(_, col)| {
                    col.ty_str.eq_ignore_ascii_case("INTEGER")
                        && col.ty_params.is_empty()
                        && !col.is_array()
                }) && !(table.primary_key_placement
                    == Some(ConstraintPlacement::Column)
                    && *pk_order == ast::SortOrder::Desc);
                if !is_integer_primary_key {
                    bail_parse_error!("AUTOINCREMENT is only allowed on an INTEGER PRIMARY KEY");
                }
            }
            // Each UNIQUE and PRIMARY KEY constraint gets an index, so the
            // dialect checks the types of its columns as in CREATE INDEX.
            // PostgreSQL makes the indexes after it checks the CHECK
            // constraints. Then it checks the targets of the foreign keys. This
            // code gives the errors in the same order.
            for key in table.unique_sets.iter().flat_map(|set| &set.columns) {
                if let Some((_, column)) = table.get_column(&key.name) {
                    check_index_key_column_type(column, &table, binder, connection.mvcc_enabled())?;
                }
            }
            // The table's rows are in rowid order, which orders alias values as integers.
            if let Some((_, column)) = table.get_rowid_alias_column() {
                if let Some(ty) = column.value_type() {
                    check_index_key_column_type(column, &table, binder, connection.mvcc_enabled())?;
                    // FIXME(pg-opfamily): a table's rows are in rowid order, and no typed
                    // comparison can change it. PostgreSQL keeps a primary key in an index.
                    crate::translate::collate::engine_order_collation(
                        resolver.typer(),
                        ty,
                        crate::dialect::KeyRequirement::Order,
                    )?;
                }
            }
            check_foreign_key_targets(&table, namespace, binder, connection)?;
        }
    }
    Ok(())
}

/// Lets the dialect refuse a foreign key of the new table `table` that
/// references a table or columns that cannot be its parent key, or columns
/// whose types cannot be compared with the types of its own columns, and
/// checks that the role may reference the parent table.
fn check_foreign_key_targets(
    table: &BTreeTable,
    namespace: NamespaceRef,
    binder: &Resolver,
    connection: &Arc<Connection>,
) -> Result<()> {
    let checks = binder.catalog.dialect.checks();
    let schema = binder.catalog.schema();
    let typer = binder.catalog.typer_if_any();
    for fk in &table.foreign_keys {
        checks.check_foreign_key_target(&|| {
            foreign_key_target_problem(fk, table, true, namespace, binder)
        })?;
        check_references_privilege(fk, namespace.database_id, binder, connection)?;
        // PostgreSQL checks the privilege before the types. A dialect that
        // accepts a key to a table that does not exist, as SQLite does, has no
        // column types to check.
        if references_new_table(fk, table, namespace) {
            check_foreign_key_column_types(typer, fk, table, table)?;
        } else if let Some(parent) =
            schema.get_btree_table(fk.parent_namespace, fk.parent_table.as_str())
        {
            check_foreign_key_column_types(typer, fk, table, &parent)?;
        }
    }
    Ok(())
}

/// Fails when a column of the foreign key `fk` cannot be compared with the parent column it
/// references, as in PostgreSQL. Skips missing columns (a later check reports them) and pairs
/// of untyped columns.
pub(super) fn check_foreign_key_column_types(
    typer: Option<&dyn crate::dialect::DialectTyper>,
    fk: &ForeignKey,
    child: &BTreeTable,
    parent: &BTreeTable,
) -> Result<()> {
    let parent_columns: Vec<&str> = if fk.parent_columns.is_empty() {
        parent
            .primary_key_columns
            .iter()
            .map(|(name, _)| name.as_str())
            .collect()
    } else {
        fk.parent_columns.iter().map(String::as_str).collect()
    };
    for (child_column, parent_column) in fk.child_columns.iter().zip(parent_columns) {
        let (Some((_, child_column)), Some((_, parent_column))) = (
            child.get_column(child_column),
            parent.get_column(parent_column),
        ) else {
            continue;
        };
        if (child_column.value_type(), parent_column.value_type()) == (None, None) {
            continue;
        }
        crate::schema::typed_key_column_comparison(typer, fk, child, child_column, parent_column)?;
    }
    Ok(())
}

/// Fails when the role lacks the REFERENCES privilege on the parent table of
/// `fk` and on a column that `fk` refers to, as in PostgreSQL: the checks of
/// the foreign key read these columns of the parent table. A parent that the
/// schema does not have yet is the new table itself.
pub(super) fn check_references_privilege(
    fk: &ForeignKey,
    database_id: usize,
    resolver: &Resolver,
    connection: &Arc<Connection>,
) -> Result<()> {
    let parent = resolver.with_schema(database_id, |s| {
        s.get_btree_table(fk.parent_namespace, fk.parent_table.as_str())
    });
    let Some(parent) = parent else {
        return Ok(());
    };
    let parent_columns: Vec<&str> = if fk.parent_columns.is_empty() {
        parent
            .primary_key_columns
            .iter()
            .map(|(column, _)| column.as_str())
            .collect()
    } else {
        fk.parent_columns.iter().map(String::as_str).collect()
    };
    // A key that names a column that the parent does not have is an error of
    // its own. Only the privilege on the table lets the statement get there.
    let referenced: Option<Vec<&str>> = parent_columns
        .iter()
        .map(|column| {
            let (_, column) = parent.get_column(column)?;
            Some(column.name.as_str())
        })
        .collect();
    roles::check_privilege_on_columns(
        resolver,
        connection,
        NamespaceRef {
            database_id,
            id: fk.parent_namespace,
        },
        parent.name.as_str(),
        ast::Privilege::References,
        &referenced.unwrap_or_default(),
    )
}

/// Fails when `columns`, the child columns of a FOREIGN KEY table
/// constraint, name a column that `table` does not have.
pub(super) fn check_foreign_key_columns_exist(
    table: &BTreeTable,
    columns: &[ast::IndexedColumn],
) -> Result<()> {
    if let Some(unknown) = columns
        .iter()
        .find(|c| table.get_column(c.col_name.as_str()).is_none())
    {
        return Err(LimboError::UndefinedColumn(format!(
            "unknown column \"{}\" in foreign key definition",
            unknown.col_name.as_str()
        )));
    }
    Ok(())
}

/// What is wrong with the table or columns that `fk`, a foreign key of `table`,
/// references. If `table_is_new` is true, CREATE TABLE makes `table`, and a
/// foreign key can reference `table` before the schema has it. If
/// `table_is_new` is false, the schema has `table` and its unique indexes, as
/// for ALTER TABLE.
pub(super) fn foreign_key_target_problem<'a>(
    fk: &'a ForeignKey,
    table: &BTreeTable,
    table_is_new: bool,
    namespace: NamespaceRef,
    binder: &Resolver,
) -> Option<ForeignKeyTargetProblem<'a>> {
    use ForeignKeyTargetProblem::*;
    let schema = binder.catalog.schema();
    let parent_table = fk.parent_table.as_str();
    let references_itself = table_is_new && references_new_table(fk, table, namespace);
    let existing_parent;
    let parent = if references_itself {
        table
    } else {
        // relation_kind tells a materialized view from its B-tree table.
        match schema.relation_kind(fk.parent_namespace, parent_table) {
            Some(RelationKind::Table) => {
                // User statements see a table with an overlay as a virtual
                // table, not as its stored B-tree table.
                let parent_namespace = NamespaceRef {
                    database_id: namespace.database_id,
                    id: fk.parent_namespace,
                };
                if binder
                    .table_overlay(parent_namespace, parent_table)
                    .is_some()
                {
                    return Some(VirtualTable {
                        table: parent_table,
                    });
                }
                let Some(found) = schema.get_btree_table(fk.parent_namespace, parent_table) else {
                    return Some(VirtualTable {
                        table: parent_table,
                    });
                };
                existing_parent = found;
                existing_parent.as_ref()
            }
            Some(RelationKind::Index) => {
                return Some(Index {
                    index: parent_table,
                })
            }
            Some(RelationKind::View | RelationKind::MaterializedView | RelationKind::Sequence) => {
                return Some(ViewOrSequence {
                    relation: parent_table,
                });
            }
            None => {
                return Some(MissingRelation {
                    relation: parent_table,
                })
            }
        }
    };
    // The referenced columns as positions in the parent table, in the order
    // of the foreign key. `get_column` matches names as the engine does.
    let parent_columns: Vec<usize> = if fk.parent_columns.is_empty() {
        if parent.primary_key_columns.is_empty() {
            return Some(NoPrimaryKey {
                table: parent_table,
            });
        }
        // A new table can name a key column that it does not have, in the
        // PostgreSQL frontend. A later check of the table reports that.
        key_column_positions(
            parent,
            parent.primary_key_columns.iter().map(|(name, _)| name),
        )?
    } else {
        let mut positions = Vec::with_capacity(fk.parent_columns.len());
        for name in fk.parent_columns.iter() {
            let Some((position, _)) = parent.get_column(name) else {
                return Some(MissingColumn { column: name });
            };
            positions.push(position);
        }
        positions
    };
    let parent_column_set: BTreeSet<usize> = parent_columns.iter().copied().collect();
    // Only a column list that the foreign key writes is checked for repeats.
    if !fk.parent_columns.is_empty() && parent_column_set.len() < parent_columns.len() {
        return Some(RepeatedColumn);
    }
    let candidates = parent_key_candidates(parent, references_itself, schema, fk.parent_namespace);
    // A candidate matches when it has the same columns. The length check keeps
    // a key that repeats a column, such as (a, a), from matching (a).
    let mut candidates_with_the_same_columns = candidates
        .iter()
        .filter(|candidate| {
            candidate.columns.len() == parent_columns.len()
                && candidate.column_set == parent_column_set
        })
        .peekable();
    if candidates_with_the_same_columns.peek().is_none() {
        return Some(NoMatchingUniqueKey {
            table: parent_table,
        });
    }
    // PostgreSQL looks for the unique key before it compares the column
    // counts.
    if parent_columns.len() != fk.child_columns.len() {
        return Some(ColumnCountMismatch);
    }
    if !candidates_with_the_same_columns.any(|candidate| candidate.columns == parent_columns) {
        return Some(ColumnsInOtherOrder {
            table: parent_table,
        });
    }
    None
}

/// Whether `fk`, a foreign key of the new table `table` in `namespace`,
/// references `table` itself.
fn references_new_table(fk: &ForeignKey, table: &BTreeTable, namespace: NamespaceRef) -> bool {
    fk.parent_namespace == namespace.id && fk.parent_table.is(table.name.as_str())
}

/// A unique key of a parent table that can be the parent key of a foreign
/// key: its primary key, a [crate::schema::UniqueSet], or a unique index. The
/// foreign key check compares its columns by their positions in the table.
struct ParentKeyCandidate {
    /// The positions in the order of the key.
    columns: Vec<usize>,
    /// The same positions, as a set.
    column_set: BTreeSet<usize>,
}

impl ParentKeyCandidate {
    fn new(columns: Vec<usize>) -> Self {
        let column_set = columns.iter().copied().collect();
        Self {
            columns,
            column_set,
        }
    }
}

/// The parent key candidates of `table`: its primary key and its unique
/// constraints, and for a table that exists already, its unique indexes. A
/// partial index or an index on an expression is not one. A key that names a
/// column the table does not have is left out; a later check of the table
/// reports it.
fn parent_key_candidates(
    table: &BTreeTable,
    is_new_table: bool,
    schema: &Schema,
    namespace: NamespaceId,
) -> Vec<ParentKeyCandidate> {
    let mut candidates = vec![];
    if !table.primary_key_columns.is_empty() {
        candidates.extend(
            key_column_positions(
                table,
                table.primary_key_columns.iter().map(|(name, _)| name),
            )
            .map(ParentKeyCandidate::new),
        );
    }
    if is_new_table {
        candidates.extend(table.unique_sets.iter().filter_map(|set| {
            key_column_positions(table, set.columns.iter().map(|column| &column.name))
                .map(ParentKeyCandidate::new)
        }));
    } else {
        candidates.extend(
            schema
                .get_indices(namespace, table.name.as_str())
                .filter(|index| index.unique && index.where_clause.is_none())
                .filter(|index| index.columns.iter().all(|c| c.expression().is_none()))
                .map(|index| {
                    ParentKeyCandidate::new(index.columns.iter().map(|c| c.pos_in_table).collect())
                }),
        );
    }
    candidates
}

/// The positions of the columns `names` of `table`, or None when `table` has
/// no column of one of the names.
fn key_column_positions<'a>(
    table: &BTreeTable,
    names: impl Iterator<Item = &'a String>,
) -> Option<Vec<usize>> {
    names
        .map(|name| table.get_column(name).map(|(position, _)| position))
        .collect()
}

/// Asks the dialect whether `expr`, the expression of a CHECK constraint of
/// `table`, has a type that a condition can have. It also asks this for each
/// argument of NOT, AND and OR in `expr`. `bound` is `expr` bound to the table,
/// so that each column it reads has the column's type.
pub(super) fn check_check_constraint_type(
    expr: &ast::Expr,
    bound: &ast::Expr,
    table: &BTreeTable,
    resolver: &CatalogContext,
) -> Result<()> {
    let schema = resolver.schema();
    let Some(condition_type) = schema.type_of_conditions() else {
        return Ok(());
    };
    let condition_type = TypeRef {
        identity: TypeIdentity::Registered(Arc::clone(condition_type)),
        array_dimensions: 0,
        modifiers: Vec::new(),
    };
    // `bound` is `condition` bound to the table.
    let check = |construct: &str, condition: &ast::Expr, bound: &ast::Expr| {
        let expr_type = || {
            crate::translate::index::expression_type(
                bound,
                table,
                schema,
                resolver.symbol_table,
                resolver.dialect.as_ref(),
            )
        };
        let source = || match expr_type() {
            // Like a string literal, a NULL gets its type from its context.
            ExprType::Null => CastSource::Untyped,
            ty => dialect_cast_source(ty, schema),
        };
        let domain = || match expr_type() {
            ExprType::Custom { type_def, .. } if type_def.is_domain => {
                Some(type_def.display_name().to_string())
            }
            _ => None,
        };
        resolver.dialect.checks().check_condition_type(
            construct,
            condition,
            &source,
            &domain,
            &condition_type,
        )
    };
    // PostgreSQL checks the arguments before the whole expression.
    check_argument_types(bound, &|construct, argument| {
        check(construct, argument, argument)
    })?;
    check("CHECK", expr, bound)
}

/// Calls `check` for each argument of NOT, AND and OR in `expr`, with the name
/// of the operator. The order is the order of PostgreSQL:
/// - The arguments of an inner operator come before the inner operator, which
///   is an argument of the outer operator.
/// - The arguments of one operator come from left to right.
fn check_argument_types(
    expr: &ast::Expr,
    check: &dyn Fn(&str, &ast::Expr) -> Result<()>,
) -> Result<()> {
    match without_wrappers(expr) {
        ast::Expr::Unary(ast::UnaryOperator::Not, argument) => {
            check_argument_types(argument, check)?;
            check("NOT", without_wrappers(argument))
        }
        ast::Expr::Binary(left, operator @ (ast::Operator::And | ast::Operator::Or), right) => {
            let name = if *operator == ast::Operator::And {
                "AND"
            } else {
                "OR"
            };
            for argument in [left, right] {
                check_argument_types(argument, check)?;
                check(name, without_wrappers(argument))?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// Refuses a column type that a table cannot have. CREATE TABLE, ADD COLUMN
/// and ALTER COLUMN all call this, so ALTER cannot give a column a type that
/// CREATE TABLE refuses.
pub(super) fn check_column_type(
    column: &ast::ColumnDefinition,
    table_name: &str,
    is_strict: bool,
) -> Result<()> {
    let Some(col_type) = &column.col_type else {
        if is_strict {
            bail_parse_error!("missing datatype for {}.{}", table_name, column.col_name);
        }
        return Ok(());
    };
    let type_name = &column_declared_type(&col_type.name);
    let is_builtin = is_builtin_strict_type(&col_type.name);

    let type_def = schema.get_type_def_unchecked(type_name);
    if let Some(td) = type_def {
        catalog.dialect.checks().check_column_type(
            column.col_name.as_str(),
            td,
            col_type.array_dimensions,
        )?;
    }
    if col_type.is_array() {
        // Arrays are encoded and decoded only in STRICT tables.
        if !is_strict {
            bail_parse_error!(
                "array type columns require STRICT tables: {}.{}",
                table_name,
                column.col_name
            );
        }
        schema.check_array_element_type(type_name)?;
    }
    if is_builtin {
        return Ok(());
    }

    if !is_strict {
        // Domain constraints (CHECK, NOT NULL, DEFAULT) are enforced only in
        // STRICT tables. Any other name is a plain declared type with an affinity.
        if type_def.is_some_and(|td| td.is_domain) {
            bail_parse_error!(
                "domain type columns require STRICT tables: {}.{}",
                table_name,
                column.col_name
            );
        }
        return Ok(());
    }
    let Some(td) = type_def else {
        bail_parse_error!(
            "unknown datatype for {}.{}: \"{}\"",
            table_name,
            column.col_name,
            type_name
        );
    };
    // A column gives one modifier for each type parameter besides `value`, as
    // in `p(10)`, and none for a type without such parameters.
    let expected = td.user_params().count();
    let provided = match &col_type.size {
        Some(ast::TypeSize::TypeSize(_, _)) => 2,
        Some(ast::TypeSize::MaxSize(_)) => 1,
        None => 0,
    };
    if provided != expected && !(provided == 0 && td.params_optional) {
        bail_parse_error!(
            "type \"{}\" requires {} parameter(s), got {}",
            type_name,
            expected,
            provided
        );
    }
    Ok(())
}

/// Schema information derived from a CTAS SELECT.
struct CtasInfo {
    plan: Plan,
    schema_sql: String,
    /// Whether `schema_sql` is in the dialect's syntax ([typed_ctas_columns]). If not, it is
    /// SQLite text.
    dialect_text: bool,
}

/// Pre-plan the SELECT to derive the schema for a CTAS table.
/// Returns the plan (for reuse in emission) along with the complete schema SQL and column definitions.
fn derive_ctas_schema(
    select: ast::Select,
    table_name_in_sql: &str,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<Connection>,
) -> Result<(CtasInfo, Vec<ColumnDefinition>)> {
    let plan = prepare_select_plan(
        select,
        resolver,
        program,
        QueryDestination::ResultRows,
        connection,
    )?;

    // For compound selects, use the leftmost select's columns for naming (matching SQLite).
    // The planner guarantees `left` is always non-empty in a CompoundSelect.
    let (result_columns, table_refs) = match &plan {
        Plan::Select(sp) => (&sp.result_columns, &sp.table_references),
        Plan::CompoundSelect { left, .. } => {
            (&left[0].0.result_columns, &left[0].0.table_references)
        }
        _ => bail_parse_error!("unexpected plan type for CTAS"),
    };
    // SQLite derives a compound output affinity from all arms, not only the leftmost arm.
    let compound_arms = match &plan {
        Plan::CompoundSelect {
            left, right_most, ..
        } => {
            let mut arms = Vec::with_capacity(left.len() + 1);
            arms.extend(left.iter().map(|(select, _)| select));
            arms.push(right_most);
            Some(arms)
        }
        _ => None,
    };

    // Collect names first, then make them unique as a FROM subquery does.
    let mut names: Vec<String> = result_columns
        .iter()
        .map(|col| {
            col.output_column_name(table_refs)
                .map_or_else(|| col.expr.to_string(), String::from)
        })
        .collect();
    crate::translate::plan::make_column_names_unique(resolver.schema().ident_rules(), &mut names);

    // Typed result columns come from the typer. Without a typer they are None.
    if let Some(types) = plan.result_value_types() {
        let (sql_parts, col_defs) = typed_ctas_columns(types, &names, resolver)?;
        let info = CtasInfo {
            plan,
            schema_sql: format!("CREATE TABLE {table_name_in_sql}({})", sql_parts.join(",")),
            dialect_text: true,
        };
        return Ok((info, col_defs));
    }
    resolver
        .typing
        .assert_no_untyped_result_columns(result_columns);

    let mut sql_parts = Vec::with_capacity(result_columns.len());
    let mut col_defs = Vec::with_capacity(result_columns.len());

    for (column_index, (col, name)) in result_columns.iter().zip(&names).enumerate() {
        // Names come from the leftmost arm, but compound affinity can weaken its type.
        let ty = compound_arms
            .as_ref()
            .map(|arms| compound_column_affinity(arms, column_index, resolver).short_type_name())
            .unwrap_or_else(|| col.declared_type(table_refs, resolver));

        let (ty, array_dimensions) =
            registered_type_to_declare(&plan, column_index, resolver, connection)
                .unwrap_or_else(|| (ty.to_string(), 0));
        declared.push((name, ty, array_dimensions));
    }

    // A STRICT table has a type for each column. A column with none keeps its values as they are.
    let strict = declared.iter().any(|(_, _, dimensions)| *dimensions > 0);
    for (name, ty, array_dimensions) in declared {
        let ty = if ty.is_empty() && strict {
            "ANY".to_string()
        } else {
            ty
        };
        let quoted = quote_identifier(name);
        if ty.is_empty() {
            sql_parts.push(quoted);
        } else {
            sql_parts.push(format!(
                "{quoted} {ty}{}",
                "[]".repeat(array_dimensions as usize)
            ));
        }

        let col_type = if ty.is_empty() {
            None
        } else {
            Some(ast::Type {
                namespace: None,
                name: ty,
                size: None,
                array_dimensions,
            })
        };
        col_defs.push(ColumnDefinition {
            col_name: ast::Name::exact(name.clone()),
            col_type,
            constraints: vec![],
        });
    }

    let info = CtasInfo {
        plan,
        column_names: names,
        schema_sql: format!(
            "CREATE TABLE {table_name_in_sql}({}){}",
            sql_parts.join(","),
            if strict { " STRICT" } else { "" }
        ),
        strict,
        dialect_text: false,
    };
    Ok((info, col_defs))
}

/// The column definitions and SQL text that CREATE TABLE AS makes for typed result columns.
/// Each type name is quoted, so that it reads back as the same type: in PostgreSQL a bare
/// `char` or `bit` gets a type modifier.
fn typed_ctas_columns(
    types: Vec<ast::ValueType>,
    names: &[String],
    resolver: &Resolver,
) -> Result<(Vec<String>, Vec<ColumnDefinition>)> {
    let typer = resolver.catalog.typer();
    let mut sql_parts = Vec::with_capacity(names.len());
    let mut col_defs = Vec::with_capacity(names.len());
    for (name, ty) in names.iter().zip(types) {
        let declared = typer.declaration_of_type(name, ty)?;
        let read_back = typer
            .type_of_declaration(
                &declared.ty,
                declared.collation.as_ref(),
                &[],
                &crate::UsageRole::none(),
            )
            .unwrap_or_else(|error| {
                panic!("the declared type of column {name} of CREATE TABLE AS fails: {error}")
            });
        turso_assert!(
            read_back == ty,
            "the declared type of a column of CREATE TABLE AS reads back as the type of the column"
        );
        // Quote each name so that a dialect that folds unquoted names, like PostgreSQL, keeps it.
        let quoted = |name: &str| format!("\"{}\"", name.replace('"', "\"\""));
        let mut text = format!("{} {}", quoted(name), quoted(&declared.ty.name));
        if let Some(size) = &declared.ty.size {
            text.push_str(&format!("({size})"));
        }
        text.push_str(&"[]".repeat(declared.ty.array_dimensions as usize));
        let mut constraints = Vec::new();
        if let Some(collation) = declared.collation {
            text.push_str(&format!(" COLLATE {}", quoted(collation.as_str())));
            constraints.push(ast::NamedColumnConstraint {
                name: None,
                constraint: ast::ColumnConstraint::Collate {
                    collation_name: collation,
                },
            });
        }
        sql_parts.push(text);
        col_defs.push(ColumnDefinition {
            col_name: ast::Name::exact(name.clone()),
            col_type: Some(declared.ty),
            constraints,
        });
    }
    Ok((sql_parts, col_defs))
}

/// Emit bytecode to populate a newly-created CTAS table from the SELECT.
/// Uses a coroutine to run the SELECT and insert each result row.
/// Takes an already-prepared plan (from `derive_ctas_schema`) to avoid double planning.
#[expect(clippy::too_many_arguments)]
fn emit_ctas_insert(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    mut plan: Plan,
    body: &ast::CreateTableBody,
    table_root_reg: usize,
    col_count: usize,
    database_id: usize,
    table_name: &str,
    connection: &Arc<Connection>,
) -> Result<()> {
    let opts = ProgramBuilderOpts {
        num_cursors: 2,
        approx_num_insns: 20,
        approx_num_labels: 3,
    };
    program.extend(&opts);

    // Set up coroutine for the SELECT
    let yield_reg = program.alloc_register();
    let jump_on_definition_label = program.allocate_label();
    let start_offset_label = program.allocate_label();
    let halt_label = program.allocate_label();

    program.emit_insn(Insn::InitCoroutine {
        yield_reg,
        jump_on_definition: jump_on_definition_label,
        start_offset: start_offset_label,
    });
    program.preassign_label_to_next_insn(start_offset_label);

    // Switch the plan's destination to coroutine yield mode.
    let dest = plan.select_query_destination_mut().ok_or_else(|| {
        crate::LimboError::InternalError("CTAS plan must be a SELECT or CompoundSelect".into())
    })?;
    *dest = QueryDestination::CoroutineYield {
        yield_reg,
        coroutine_implementation_start: halt_label,
    };

    let num_result_cols =
        program.nested(|program| emit_select_plan(plan, resolver, program, connection))?;

    if num_result_cols != col_count {
        bail_parse_error!(
            "CTAS internal error: expected {} columns from SELECT but got {}",
            col_count,
            num_result_cols
        );
    }

    program.emit_insn(Insn::EndCoroutine { yield_reg });
    program.preassign_label_to_next_insn(jump_on_definition_label);

    // Open the new table for writing using the root page from CreateBtree.
    let ctas_btree = Arc::new(create_table(
        table_name,
        body,
        0,
        resolver.catalog.dialect.supports_namespaces(),
        resolver.schema().ident_rules(),
        // CREATE TABLE AS has no foreign keys.
        ForeignKeyColumnCountCheck::WhenParsed,
        crate::schema::ColumnTyping {
            typer: resolver.catalog.typer_if_any(),
            search_order: resolver.catalog.search_order(),
            usage_role: resolver.catalog.usage_role(),
        },
    )?);
    // SQLite applies the derived CTAS affinity in MakeRecord. This keeps each
    // stored value consistent with the declared type of the CTAS column.
    let affinity_str = ctas_btree
        .columns()
        .iter()
        .map(|column| column.affinity().aff_mask())
        .collect();
    let new_table_cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(ctas_btree));
    program.emit_insn(Insn::OpenWrite {
        cursor_id: new_table_cursor_id,
        root_page: RegisterOrLiteral::Register(table_root_reg),
        db: database_id,
    });

    // Main insert loop: yield from coroutine, make record, insert
    let loop_start = program.allocate_label();
    let loop_end = program.allocate_label();

    program.preassign_label_to_next_insn(loop_start);
    program.emit_insn(Insn::Yield {
        yield_reg,
        end_offset: loop_end,
        subtype_clear_start_reg: 0,
        subtype_clear_count: 0,
    });

    let result_start_reg = program.reg_result_cols_start.ok_or_else(|| {
        crate::LimboError::InternalError(
            "CTAS internal error: result column start register not set".into(),
        )
    })?;
    let record_reg = program.alloc_register();
    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(result_start_reg),
        count: to_u32(col_count),
        dest_reg: to_u32(record_reg),
        index_name: None,
        affinity_str: Some(affinity_str),
    });

    let rowid_reg = program.alloc_register();
    program.emit_insn(Insn::NewRowid {
        cursor: new_table_cursor_id,
        rowid_reg,
        prev_largest_reg: 0,
    });

    program.emit_insn(Insn::Insert {
        cursor: new_table_cursor_id,
        key_reg: rowid_reg,
        record_reg,
        flag: InsertFlags::new(),
        table_name: table_name.into(),
    });

    program.emit_insn(Insn::Goto {
        target_pc: loop_start,
    });

    program.preassign_label_to_next_insn(loop_end);
    program.preassign_label_to_next_insn(halt_label);

    program.result_columns.clear();

    Ok(())
}

#[expect(clippy::too_many_arguments)]
pub(super) fn translate_create_table(
    tbl_name: ast::QualifiedName,
    resolver: &Resolver,
    temporary: bool,
    if_not_exists: bool,
    body: ast::CreateTableBody,
    program: &mut ProgramBuilder,
    connection: &Arc<Connection>,
    input: &str,
    stored_names: StoredNames,
) -> Result<()> {
    // For CTAS, extract the SELECT, determine column info, and convert to a
    // regular ColumnsAndConstraints body + separate SELECT for data insertion.
    let (body, ctas_info) = match body {
        ast::CreateTableBody::AsSelect(select) => {
            let (info, col_defs) = derive_ctas_schema(
                select,
                &resolver
                    .name_in_sql(
                        resolver.resolve_namespace_for_create(&tbl_name)?,
                        &tbl_name.name,
                    )
                    .as_ident(),
                resolver,
                program,
                connection,
            )?;
            let body = ast::CreateTableBody::ColumnsAndConstraints {
                columns: col_defs,
                constraints: vec![],
                options,
            };
            (body, Some(info))
        }
        other => (other, None),
    };

    let namespace = if temporary {
        NamespaceRef::root_of(crate::TEMP_DB_ID)
    } else {
        resolver.resolve_namespace_for_create(&tbl_name)?
    };
    let database_id = namespace.database_id;
    program.begin_write_on_database(database_id, resolver)?;
    let normalized_tbl_name =
        normalize_ident(resolver.schema().ident_rules(), tbl_name.name.as_str());
    let mangled_tbl_name = resolver.mangle_name(namespace, &normalized_tbl_name);

    if !connection.experimental_without_rowid_enabled() {
        if let ast::CreateTableBody::ColumnsAndConstraints { options, .. } = &body {
            if options.contains_without_rowid() {
                bail_parse_error!(
                    "WITHOUT ROWID tables are an experimental feature. Enable with --experimental-without-rowid flag"
                );
            }
        }
    }

    let opts = ProgramBuilderOpts::new(1, 30, 1);
    program.extend(&opts);

    if table_name_is_taken(
        &tbl_name,
        namespace,
        &normalized_tbl_name,
        if_not_exists,
        resolver,
        connection,
    )? {
        return Ok(());
    }

    // Like SQLite, the body is only checked when the table is really created,
    // so IF NOT EXISTS on an existing table succeeds whatever the body says.
    validate(&body, &normalized_tbl_name, namespace, resolver, connection)?;
    let mut has_autoincrement = false;
    if let ast::CreateTableBody::ColumnsAndConstraints {
        columns,
        constraints,
        ..
    } = &body
    {
        for col in columns {
            for constraint in &col.constraints {
                if let ast::ColumnConstraint::PrimaryKey { auto_increment, .. } =
                    constraint.constraint
                {
                    if auto_increment {
                        has_autoincrement = true;
                        break;
                    }
                }
            }
            if has_autoincrement {
                break;
            }
        }
        if !has_autoincrement {
            for constraint in constraints {
                if let ast::TableConstraint::PrimaryKey { auto_increment, .. } =
                    constraint.constraint
                {
                    if auto_increment {
                        has_autoincrement = true;
                        break;
                    }
                }
            }
        }
    }

    let cdc_table = prepare_cdc_if_necessary(
        program,
        resolver.schema(),
        database_id,
        Some(SQLITE_TABLEID),
    )?;

    let create_btree_label = program.allocate_label();
    let database_format_reg = program.alloc_register();
    program.emit_insn(Insn::ReadCookie {
        db: database_id,
        dest: database_format_reg,
        cookie: Cookie::DatabaseFormat,
    });
    program.emit_insn(Insn::If {
        reg: database_format_reg,
        target_pc: create_btree_label,
        jump_if_null: false,
    });
    program.emit_insn(Insn::SetCookie {
        db: database_id,
        cookie: Cookie::DatabaseFormat,
        value: 4,
        p5: 0,
    });
    program.emit_insn(Insn::SetCookie {
        db: database_id,
        cookie: Cookie::DatabaseTextEncoding,
        value: 1,
        p5: 0,
    });
    program.preassign_label_to_next_insn(create_btree_label);

    let created_sequence_table = if has_autoincrement
        && resolver.with_schema(database_id, |s| {
            s.get_table(NamespaceId::ROOT, SQLITE_SEQUENCE_TABLE_NAME)
                .is_none()
        }) {
        let sqlite_schema_cursor_id = open_sqlite_schema_for_write(program, resolver, database_id);
        let seq_table_root_reg = program.alloc_register();
        program.emit_insn(Insn::CreateBtree {
            db: database_id,
            root: seq_table_root_reg,
            flags: CreateBTreeFlags::new_table(),
        });

        let seq_sql = "CREATE TABLE sqlite_sequence(name,seq)";
        emit_schema_entry(
            program,
            resolver,
            sqlite_schema_cursor_id,
            cdc_table.as_ref().map(|x| x.0),
            SchemaEntryType::Table,
            SQLITE_SEQUENCE_TABLE_NAME,
            SQLITE_SEQUENCE_TABLE_NAME,
            seq_table_root_reg,
            Some(seq_sql.to_string()),
        )?;
        true
    } else {
        false
    };

    let parse_schema_label = program.allocate_label();

    let table_root_reg = program.alloc_register();
    let btree_flags = match &body {
        ast::CreateTableBody::ColumnsAndConstraints { options, .. }
            if options.contains_without_rowid() =>
        {
            CreateBTreeFlags::new_index()
        }
        _ => CreateBTreeFlags::new_table(),
    };
    program.emit_insn(Insn::CreateBtree {
        db: database_id,
        root: table_root_reg,
        flags: btree_flags,
    });

    // Create an automatic index B-tree if needed
    //
    // NOTE: we are deviating from SQLite bytecode here. For some reason, SQLite first creates a placeholder entry
    // for the table in sqlite_schema, then writes the index to sqlite_schema, then UPDATEs the table placeholder entry
    // in sqlite_schema with actual data.
    //
    // What we do instead is:
    // 1. Create the table B-tree
    // 2. Create the index B-tree
    // 3. Add the table entry to sqlite_schema
    // 4. Add the index entry to sqlite_schema
    //
    // I.e. we skip the weird song and dance with the placeholder entry. Unclear why sqlite does this.
    // The sqlite code has this comment:
    //
    // "This just creates a place-holder record in the sqlite_schema table.
    // The record created does not contain anything yet.  It will be replaced
    // by the real entry in code generated at sqlite3EndTable()."
    //
    // References:
    // https://github.com/sqlite/sqlite/blob/95f6df5b8d55e67d1e34d2bff217305a2f21b1fb/src/build.c#L1355
    // https://github.com/sqlite/sqlite/blob/95f6df5b8d55e67d1e34d2bff217305a2f21b1fb/src/build.c#L2856-L2871
    // https://github.com/sqlite/sqlite/blob/95f6df5b8d55e67d1e34d2bff217305a2f21b1fb/src/build.c#L1334C5-L1336C65

    let mut table = create_table(
        &mangled_tbl_name,
        &body,
        0,
        resolver.catalog.dialect.supports_namespaces(),
        resolver.schema().ident_rules(),
        resolver.catalog.dialect.foreign_key_column_count_check(),
        crate::schema::ColumnTyping {
            typer: resolver.catalog.typer_if_any(),
            search_order: resolver.catalog.search_order(),
            usage_role: resolver.catalog.usage_role(),
        },
    )?;
    for column in table.columns_mut().iter_mut() {
        column.bind_default(resolver)?;
    }
    // The catalog command of the dialect reads the key columns of each
    // constraint, so a key column that the table does not have must fail
    // here, before the dialect sees the table.
    check_key_columns_exist(&table, &normalized_tbl_name)?;
    let index_regs = collect_autoindexes(&table, program)?;

    // SQLite compiles `SELECT * FROM t` at the end of CREATE TABLE, after all other
    // checks, and that fails on a RAISE outside a trigger. The SELECT reads STORED
    // columns from the row, so only VIRTUAL columns are checked. ALTER TABLE ADD
    // COLUMN does not compile it, so `bind_self_reference` does not do this check.
    if let ast::CreateTableBody::ColumnsAndConstraints { columns, .. } = &body {
        for constraint in columns.iter().flat_map(|c| &c.constraints) {
            if let ast::ColumnConstraint::Generated { expr, typ, .. } = &constraint.constraint {
                if matches!(typ, Some(ast::GeneratedColumnType::Stored)) {
                    continue;
                }
                walk_expr(expr, &mut |e: &ast::Expr| -> Result<WalkControl> {
                    if matches!(e, ast::Expr::Raise(..)) {
                        bail_parse_error!("RAISE() may only be used within a trigger-program");
                    }
                    Ok(WalkControl::Continue)
                })?;
            }
        }
    }

    if let Some(index_regs) = index_regs.as_ref() {
        for index_reg in index_regs.iter() {
            program.emit_insn(Insn::CreateBtree {
                db: database_id,
                root: *index_reg,
                flags: CreateBTreeFlags::new_index(),
            });
        }
    }

    let automatic_indexes: Vec<AutomaticIndex> = index_regs
        .into_iter()
        .flatten()
        .enumerate()
        .map(|(idx, root_reg)| AutomaticIndex {
            name: format!(
                "{PRIMARY_KEY_AUTOMATIC_INDEX_NAME_PREFIX}{}_{}",
                mangled_tbl_name,
                idx + 1
            ),
            root_reg,
        })
        .collect();
    let text = if let Some(ref info) = ctas_info {
        // The dialect stores the text in its own syntax, like a CREATE TABLE,
        // so that it reads the types back.
        match info.dialect_text {
            true => TableText::Statement(&info.schema_sql),
            false => TableText::FromSelect(&info.schema_sql),
        }
    } else if stored_names == StoredNames::Bound {
        TableText::Rewritten
    } else {
        TableText::Statement(input)
    };
    let cmd_context = CmdContext::new(connection, resolver, database_id);
    resolver.catalog.dialect.catalog().emit(
        program,
        &cmd_context,
        &CatalogCmd::CreateTable(CreateTable {
            namespace: namespace.id,
            name: &normalized_tbl_name,
            written_name: &tbl_name.name,
            temporary,
            if_not_exists,
            body: &body,
            table: &table,
            text,
            root_reg: table_root_reg,
            automatic_indexes: &automatic_indexes,
        }),
    )?;

    // Create the backing table for the hidden AUTOINCREMENT sequence. The
    // `__turso_internal_autoincrement_` prefix identifies the sequence object;
    // `sequence_backing_table_name` then maps it to the physical
    // `__turso_internal_seq_<sequence-name>` table.
    // Skip if it already exists (e.g. VACUUM INTO copies all tables first).
    if has_autoincrement {
        let autoinc_seq_name = crate::schema::autoincrement_sequence_name(&mangled_tbl_name);
        let backing_table_name =
            crate::translate::sequence::sequence_backing_table_name(&autoinc_seq_name);
        let already_exists = resolver.with_schema(database_id, |s| {
            s.get_btree_table(NamespaceId::ROOT, &backing_table_name)
                .is_some()
        });
        if !already_exists {
            let sqlite_schema_cursor_id = cmd_context.sqlite_schema_cursor(program);
            crate::translate::sequence::emit_sequence_backing_table(
                program,
                resolver,
                database_id,
                sqlite_schema_cursor_id,
                &crate::schema::Sequence::autoincrement(autoinc_seq_name),
            )?;
        }
    }

    // For CTAS, fill the new table from the SELECT before the in-memory
    // schema changes, as SQLite does. The SELECT can fail, and a statement
    // rollback undoes only the pages: it does not undo SetCookie and
    // ParseSchema in the in-memory schema.
    if let Some(info) = ctas_info {
        let col_count = match &body {
            ast::CreateTableBody::ColumnsAndConstraints { columns, .. } => columns.len(),
            _ => unreachable!("CTAS body was converted to ColumnsAndConstraints above"),
        };
        emit_ctas_insert(
            program,
            resolver,
            info.plan,
            &body,
            table_root_reg,
            col_count,
            database_id,
            &normalized_tbl_name,
            connection,
        )?;
    }

    program.preassign_label_to_next_insn(parse_schema_label);
    let schema_version = resolver.with_schema(database_id, |s| s.schema_version);
    program.emit_insn(Insn::SetCookie {
        db: database_id,
        cookie: Cookie::SchemaVersion,
        value: schema_version as i32 + 1,
        p5: 0,
    });

    // The rows of the table have the name as the statement wrote it.
    let escaped_tbl_name =
        escape_sql_string_literal(&resolver.mangle_name(namespace, tbl_name.name.as_str()));
    let mut parse_schema_where_clause = String::with_capacity(
        "tbl_name = '' AND type != 'trigger'".len()
            + escaped_tbl_name.len()
            + if created_sequence_table {
                " OR tbl_name = 'sqlite_sequence'".len()
            } else {
                0
            },
    );
    parse_schema_where_clause.push_str("tbl_name = '");
    parse_schema_where_clause.push_str(&escaped_tbl_name);
    parse_schema_where_clause.push_str("' AND type != 'trigger'");
    if created_sequence_table {
        parse_schema_where_clause.push_str(" OR tbl_name = 'sqlite_sequence'");
    }

    program.emit_insn(Insn::ParseSchema {
        db: database_id,
        where_clause: Some(parse_schema_where_clause),
        trigger_target_database_id: None,
    });

    Ok(())
}

/// Whether a relation of `namespace` already has `normalized_tbl_name`, the
/// name of a new table. Ok(true) when `if_not_exists` makes the statement
/// skip; an error when the name is reserved, or taken and IF NOT EXISTS
/// does not cover it; Ok(false) when the name is free.
pub(super) fn table_name_is_taken(
    tbl_name: &ast::QualifiedName,
    namespace: NamespaceRef,
    normalized_tbl_name: &str,
    if_not_exists: bool,
    resolver: &Resolver,
    connection: &Connection,
) -> Result<bool> {
    if !connection.is_mvcc_bootstrap_connection()
        && is_reserved_object_name(
            connection.dialect().supports_namespaces(),
            normalized_tbl_name,
        )
        && !connection.is_nested_stmt()
    {
        bail_parse_error!(
            "Object name reserved for internal use: {}",
            tbl_name.name.as_str()
        );
    }

    if relation_name_is_taken(resolver, namespace, normalized_tbl_name, if_not_exists)? {
        return Ok(true);
    }
    // Check for name conflicts with existing schema objects
    let Some(object_type) = resolver.with_schema(namespace.database_id, |s| {
        s.get_object_type(namespace.id, normalized_tbl_name)
    }) else {
        return Ok(false);
    };
    match object_type {
        // IF NOT EXISTS suppresses errors for table/view conflicts
        SchemaObjectType::Table | SchemaObjectType::View if if_not_exists => Ok(true),
        _ => {
            // SQLite echoes the new table's name token as written
            // (`table "t" already exists`), except when the name clashes
            // with an index, which gets its own message shape.
            let token = crate::util::identifier_token_for_error(&tbl_name.name);
            match object_type {
                SchemaObjectType::Table => {
                    bail_error!(DuplicateTable, "table {} already exists", token)
                }
                SchemaObjectType::View => {
                    bail_error!(DuplicateTable, "view {} already exists", token)
                }
                SchemaObjectType::Index => {
                    bail_parse_error!("there is already an index named {}", tbl_name.name.as_str())
                }
            }
        }
    }
}

/// Translates `CREATE SCHEMA name`: a new namespace of the main
/// database. The catalog of the dialect stores it and gives it its id.
/// Only a dialect that supports namespaces has them.
pub(super) fn translate_create_schema(
    name: &ast::Name,
    resolver: &Resolver,
    connection: &Arc<Connection>,
    program: &mut ProgramBuilder,
) -> Result<()> {
    if !resolver.catalog.dialect.supports_namespaces() {
        bail_parse_error!("CREATE SCHEMA is not supported");
    }
    let normalized_name = normalize_ident(resolver.schema().ident_rules(), name.as_str());
    if resolver
        .catalog
        .namespace_database_id(&normalized_name)
        .is_some()
    {
        bail_error!(DuplicateSchema, "schema {normalized_name} already exists");
    }
    let schema_version = program.begin_write_on_database(MAIN_DB_ID, resolver)?;

    let id_reg = program.alloc_register();
    let cmd_context = CmdContext::new(connection, resolver, MAIN_DB_ID);
    resolver.catalog.dialect.catalog().emit(
        program,
        &cmd_context,
        &CatalogCmd::CreateSchema(CreateSchema {
            id_reg,
            name: &normalized_name,
        }),
    )?;
    program.emit_insn(Insn::AddNamespace {
        db: MAIN_DB_ID,
        namespace_reg: id_reg,
        name: normalized_name,
    });
    program.emit_insn(Insn::SetCookie {
        db: MAIN_DB_ID,
        cookie: Cookie::SchemaVersion,
        value: schema_version as i32 + 1,
        p5: 0,
    });
    Ok(())
}

/// Translates `DROP SCHEMA name`: the catalog of the dialect removes the
/// namespace that it stores, and the schema forgets its name. The objects stored under its id
/// stay until they are dropped, so the caller drops them first.
pub(super) fn translate_drop_schema(
    name: &ast::Name,
    resolver: &Resolver,
    connection: &Arc<Connection>,
    program: &mut ProgramBuilder,
) -> Result<()> {
    if !resolver.catalog.dialect.supports_namespaces() {
        bail_parse_error!("DROP SCHEMA is not supported");
    }
    let normalized_name = normalize_ident(resolver.schema().ident_rules(), name.as_str());
    let Some(id) = resolver.with_schema(MAIN_DB_ID, |s| s.namespace_named(&normalized_name)) else {
        bail_parse_error!("no such schema: {normalized_name}");
    };
    let schema_version = program.begin_write_on_database(MAIN_DB_ID, resolver)?;

    let cmd_context = CmdContext::new(connection, resolver, MAIN_DB_ID);
    resolver.catalog.dialect.catalog().emit(
        program,
        &cmd_context,
        &CatalogCmd::DropSchema(DropSchema {
            id,
            name: &normalized_name,
        }),
    )?;

    program.emit_insn(Insn::DropNamespace {
        db: MAIN_DB_ID,
        namespace: id,
    });
    program.emit_insn(Insn::SetCookie {
        db: MAIN_DB_ID,
        cookie: Cookie::SchemaVersion,
        value: schema_version as i32 + 1,
        p5: 0,
    });
    Ok(())
}

const SQLITE_TABLEID: &str = "sqlite_schema";

/// Check if an automatic PRIMARY KEY index is required for the table.
/// If so, create a register for the index root page and return it.
///
/// An automatic PRIMARY KEY index is not required if:
/// - The table has no PRIMARY KEY
/// - The table has a single-column PRIMARY KEY whose typename is _exactly_ "INTEGER" e.g. not "INT".
///   In this case, the PRIMARY KEY column becomes an alias for the rowid.
///
/// Otherwise, an automatic PRIMARY KEY index is required.
fn collect_autoindexes(
    table: &BTreeTable,
    program: &mut ProgramBuilder,
) -> Result<Option<Vec<usize>>> {
    let mut regs: Vec<usize> = Vec::new();

    // include UNIQUE singles, include PK single only if not rowid alias
    for us in table.unique_sets.iter().filter(|us| us.columns.len() == 1) {
        if us.is_primary_key && !table.has_rowid {
            continue;
        }
        let col_name = &us.columns.first().unwrap().name;
        let Some((_pos, col)) = table.get_column(col_name) else {
            bail_error!(
                UndefinedColumn,
                "Column {col_name} not found in table {}",
                table.name.key()
            );
        };

        let needs_index = if us.is_primary_key {
            !(col.primary_key() && col.is_rowid_alias())
        } else {
            // UNIQUE single needs an index
            true
        };

        if needs_index {
            regs.push(program.alloc_register());
        }
    }

    for _us in table.unique_sets.iter().filter(|us| us.columns.len() > 1) {
        if !table.has_rowid && _us.is_primary_key {
            continue;
        }
        regs.push(program.alloc_register());
    }
    if regs.is_empty() {
        Ok(None)
    } else {
        Ok(Some(regs))
    }
}

/// Fails when a PRIMARY KEY or UNIQUE constraint of `table` names a column
/// that the table does not have. `name` is the name of the table as the
/// statement wrote it.
fn check_key_columns_exist(table: &BTreeTable, name: &str) -> Result<()> {
    for column in table.unique_sets.iter().flat_map(|set| &set.columns) {
        if table.get_column(&column.name).is_none() {
            bail_error!(
                UndefinedColumn,
                "Column {} not found in table {name}",
                column.name
            );
        }
    }
    Ok(())
}

fn create_vtable_body_to_str(vtab: &ast::CreateVirtualTable, module: Arc<VTabImpl>) -> String {
    let args = vtab
        .args
        .iter()
        .map(|arg| arg.to_string())
        .collect::<Vec<String>>()
        .join(", ");
    let if_not_exists = if vtab.if_not_exists {
        "IF NOT EXISTS "
    } else {
        ""
    };
    let module_args = vtab
        .args
        .iter()
        .map(|a| Value::from_text(a.to_string()))
        .collect::<Vec<_>>();
    let schema = module
        .implementation
        .create_schema(module_args)
        .unwrap_or_default();
    let vtab_args = if let Some(first_paren) = schema.find('(') {
        let closing_paren = schema.rfind(')').unwrap_or_default();
        &schema[first_paren..=closing_paren]
    } else {
        "()"
    };
    format!(
        "CREATE VIRTUAL TABLE {} {} USING {}{}\n /*{}{}*/",
        vtab.tbl_name.name.as_ident(),
        if_not_exists,
        vtab.module_name.as_ident(),
        if args.is_empty() {
            String::new()
        } else {
            format!("({args})")
        },
        vtab.tbl_name.name.as_ident(),
        vtab_args
    )
}

pub(super) fn translate_create_virtual_table(
    vtab: ast::CreateVirtualTable,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<crate::Connection>,
) -> Result<()> {
    if connection.mvcc_enabled() {
        bail_parse_error!("Virtual tables are not supported in MVCC mode");
    }
    let ast::CreateVirtualTable {
        if_not_exists,
        tbl_name,
        module_name,
        args,
    } = &vtab;

    let table_name = tbl_name.name.as_str().to_string();
    let module_name_str = module_name.as_str().to_string();
    let args_vec = args.clone();
    let Some(vtab_module) = resolver
        .catalog
        .symbol_table
        .vtab_modules
        .get(&module_name_str)
    else {
        bail_parse_error!("no such module: {}", module_name_str);
    };
    if !vtab_module.module_kind.eq(&VTabKind::VirtualTable) {
        bail_parse_error!("module {} is not a virtual table", module_name_str);
    };
    if resolver
        .schema()
        .get_table(NamespaceId::ROOT, &table_name)
        .is_some()
    {
        if *if_not_exists {
            return Ok(());
        }
        bail_error!(
            DuplicateTable,
            "table {} already exists",
            crate::util::identifier_token_for_error(&tbl_name.name)
        );
    }

    let opts = ProgramBuilderOpts::new(2, 40, 2);
    program.extend(&opts);
    let module_name_reg = program.emit_string8_new_reg(module_name_str.clone());
    let table_name_reg = program.emit_string8_new_reg(table_name);
    let args_reg = if !args_vec.is_empty() {
        let args_start = program.alloc_registers(args_vec.len());

        // Emit string8 instructions for each arg
        for (i, arg) in args_vec.iter().enumerate() {
            program.emit_string8(arg.clone(), args_start + i);
        }
        let args_record_reg = program.alloc_register();

        // VCreate expects an array of args as a record
        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(args_start),
            count: to_u32(args_vec.len()),
            dest_reg: to_u32(args_record_reg),
            index_name: None,
            affinity_str: None,
        });
        Some(args_record_reg)
    } else {
        None
    };

    program.emit_insn(Insn::VCreate {
        module_name: module_name_reg,
        table_name: table_name_reg,
        args_reg,
    });
    let sql = create_vtable_body_to_str(&vtab, vtab_module.clone());
    let cmd_context = CmdContext::new(connection, resolver, crate::MAIN_DB_ID);
    resolver.catalog.dialect.catalog().emit(
        program,
        &cmd_context,
        &CatalogCmd::CreateVirtualTable(CreateVirtualTable {
            name: tbl_name.name.as_str(),
            sql: &sql,
        }),
    )?;

    program.emit_insn(Insn::SetCookie {
        db: crate::MAIN_DB_ID,
        cookie: Cookie::SchemaVersion,
        value: resolver.schema().schema_version as i32 + 1,
        p5: 0,
    });
    // The row of the table has the name as the statement wrote it.
    let escaped_table_name = escape_sql_string_literal(tbl_name.name.as_str());
    let parse_schema_where_clause =
        format!("tbl_name = '{escaped_table_name}' AND type != 'trigger'");
    program.emit_insn(Insn::ParseSchema {
        db: crate::MAIN_DB_ID,
        where_clause: Some(parse_schema_where_clause),
        trigger_target_database_id: None,
    });

    Ok(())
}

/// Validates whether a DROP TABLE operation is allowed on the given table name.
fn validate_drop_table(
    resolver: &CatalogContext,
    namespace: NamespaceRef,
    tbl_name: &str,
    connection: &Arc<Connection>,
) -> Result<()> {
    if !connection.is_nested_stmt()
        && crate::schema::is_system_table(tbl_name)
        // special case, allow dropping `sqlite_stat1`
        && !tbl_name.eq_ignore_ascii_case(STATS_TABLE)
    {
        bail_parse_error!("Cannot drop system table {}", tbl_name);
    }
    // Check if this is a materialized view - if so, refuse to drop it with DROP TABLE
    if resolver.with_schema(namespace.database_id, |schema| {
        schema.is_materialized_view(namespace.id, tbl_name)
    }) {
        bail_parse_error!(
            "Cannot DROP TABLE on materialized view {tbl_name}. Use DROP VIEW instead.",
        );
    }
    let dependent_views = resolver.with_schema(namespace.database_id, |schema| {
        schema.get_dependent_materialized_views(namespace.id, tbl_name)
    });
    if !dependent_views.is_empty() {
        bail_parse_error!(
            "cannot drop table \"{tbl_name}\": it has dependent materialized view(s): {}",
            dependent_views.join(", ")
        );
    }
    Ok(())
}

pub(super) fn translate_drop_table(
    tbl_name: ast::QualifiedName,
    resolver: &mut Resolver,
    if_exists: bool,
    program: &mut ProgramBuilder,
    connection: &Arc<Connection>,
) -> Result<()> {
    let name = tbl_name.name.as_str();
    let opts = ProgramBuilderOpts::new(4, 40, 4);
    program.extend(&opts);

    let Some(namespace) = resolver.find_existing_table(&tbl_name)? else {
        if if_exists {
            return Ok(());
        }
        bail_error!(
            UndefinedTable,
            "no such table: {}",
            crate::util::table_name_for_error(&tbl_name)
        );
    };
    let database_id = namespace.database_id;
    let normalized_name = normalize_ident(resolver.schema().ident_rules(), name);
    let mangled_name = resolver.mangle_name(namespace, &normalized_name);

    program.begin_write_on_database(database_id, resolver)?;

    let Some(table) = resolver.with_schema(database_id, |s| s.get_table(namespace.id, name)) else {
        if if_exists {
            return Ok(());
        }
        bail_error!(
            UndefinedTable,
            "no such table: {}",
            crate::util::table_name_for_error(&tbl_name)
        );
    };
    validate_drop_table(&resolver.catalog, namespace, name, connection)?;
    let mut dependents = crate::translate::view::dependents_blocking_drop(
        resolver,
        connection,
        namespace,
        &normalized_name,
    );
    if !dependents.is_empty() {
        return Err(LimboError::dependent_objects(
            format!(
                "table {}",
                resolver.with_schema(database_id, |schema| {
                    connection.dialect().relation_name_in_messages(
                        connection,
                        schema,
                        namespace.id,
                        &normalized_name,
                    )
                })
            ),
            dependents,
        ));
    }
    emit_delete_of_dropped_table(program, resolver, connection, &tbl_name, &table, namespace)?;
    // r1 and r2. The catalog may overwrite both while it deletes its rows.
    // r2 then gets the root page that `Destroy` moved, as in SQLite's
    // bytecode.
    let scratch_reg = program.alloc_register();
    let table_name_and_root_page_register = program.alloc_register();
    let indices: Vec<_> = resolver.with_schema(database_id, |s| {
        s.get_indices(namespace.id, tbl_name.name.as_str())
            .chain(s.get_unowned_backing_btrees(namespace.id, tbl_name.name.as_str()))
            .cloned()
            .collect()
    });
    let index_names: Vec<&str> = indices.iter().map(|index| index.name.as_str()).collect();
    let cmd_context = CmdContext::new(connection, resolver, database_id);
    resolver.catalog.dialect.catalog().emit(
        program,
        &cmd_context,
        &CatalogCmd::DropTable(DropTable {
            namespace: namespace.id,
            name: &normalized_name,
            is_virtual: table.btree().is_none(),
            indexes: &index_names,
            scratch_regs: [scratch_reg, table_name_and_root_page_register],
        }),
    )?;

    //  2. Destroy the indices within a loop
    for index in &indices {
        if index.index_method.is_some() && !index.is_backing_btree_index() {
            // Index methods without backing btree need special destroy handling
            let cursor_id = program.alloc_cursor_index(None, index)?;
            program.emit_insn(Insn::IndexMethodDestroy {
                db: database_id,
                cursor_id,
            });
        } else {
            program.emit_insn(Insn::Destroy {
                db: database_id,
                root: index.root_page,
                former_root_reg: 0, //  no autovacuum (https://www.sqlite.org/opcode.html#Destroy)
                is_temp: 0,
            });
        }

        //  3. TODO: Open an ephemeral table, and read over triggers from schema table into ephemeral table
        //  Requires support via https://github.com/tursodatabase/turso/pull/768

        //  4. TODO: Open a write cursor to the schema table and re-insert all triggers into the sqlite schema table from the ephemeral table and delete old trigger
        //  Requires support via https://github.com/tursodatabase/turso/pull/768
    }

    //  3. Destroy the table structure
    match table.as_ref() {
        Table::BTree(table) => {
            program.emit_insn(Insn::Destroy {
                db: database_id,
                root: table.root_page,
                former_root_reg: table_name_and_root_page_register,
                is_temp: 0,
            });
        }
        Table::Virtual(vtab) => {
            if !vtab.is_droppable {
                return Err(crate::LimboError::ParseError(format!(
                    "table {} may not be dropped",
                    vtab.name
                )));
            }
            program.emit_insn(Insn::VDestroy {
                table_name: vtab.name.clone(),
                db: database_id,
            });
        }
        Table::FromClauseSubquery(..) => panic!("FromClauseSubquery can't be dropped"),
        Table::RecursiveCteInput(..) => panic!("recursive CTE inputs cannot be dropped"),
    };

    let schema_data_register = program.alloc_register();
    let schema_row_id_register = program.alloc_register();
    program.emit_null(schema_data_register, Some(schema_row_id_register));

    // All of the following processing needs to be done only if the table is not a virtual table
    if table.btree().is_some() {
        // 4. Open an ephemeral table, and read over the entry from the schema table whose root page was moved in the destroy operation

        // cursor id 1
        let schema_table = resolver
            .schema()
            .get_btree_table(NamespaceId::ROOT, SQLITE_TABLEID)
            .unwrap();
        let sqlite_schema_cursor_id_1 =
            program.alloc_cursor_id(CursorType::BTreeTable(schema_table));
        let columns = crate::alloc::try_vec![Column::new(
            "rowid".to_string(),
            "INTEGER".to_string(),
            None,
            None,
            Type::Integer,
            None,
            ColDef::default(),
        )]?;
        let simple_table_rc = Arc::new(BTreeTable::new(
            resolver.schema().ident_rules(),
            0, // root_page, not relevant for ephemeral table definition
            "ephemeral_scratch".to_string(),
            crate::alloc::vec![],
            columns,
            BTreeCharacteristics::HAS_ROWID,
            crate::alloc::vec![],
            crate::alloc::vec![],
            crate::alloc::vec![],
            None,
        ));
        // cursor id 2
        let ephemeral_cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(simple_table_rc));
        program.emit_insn(Insn::OpenEphemeral {
            cursor_id: ephemeral_cursor_id,
            is_table: true,
        });
        let if_not_label = program.allocate_label();
        program.emit_insn(Insn::IfNot {
            reg: table_name_and_root_page_register,
            target_pc: if_not_label,
            jump_if_null: true, //  jump anyway
        });
        program.emit_insn(Insn::OpenRead {
            cursor_id: sqlite_schema_cursor_id_1,
            root_page: 1i64,
            db: database_id,
        });

        let schema_column_0_register = program.alloc_register();
        let schema_column_1_register = program.alloc_register();
        let schema_column_2_register = program.alloc_register();
        let moved_to_root_page_register = program.alloc_register(); //  the register that will contain the root page number the last root page is moved to
        let schema_column_4_register = program.alloc_register();
        let prev_root_page_register = program.alloc_register(); //  the register that will contain the root page number that the last root page was on before VACUUM
        let _r14 = program.alloc_register(); //  Unsure why this register is allocated but putting it in here to make comparison with SQLite easier
        let new_record_register = program.alloc_register();

        //  Loop to copy over row id's from the schema table for rows that have the same root page as the one that was moved
        let copy_schema_to_temp_table_loop_end_label = program.allocate_label();
        let copy_schema_to_temp_table_loop = program.allocate_label();
        program.emit_insn(Insn::Rewind {
            cursor_id: sqlite_schema_cursor_id_1,
            pc_if_empty: copy_schema_to_temp_table_loop_end_label,
        });
        program.preassign_label_to_next_insn(copy_schema_to_temp_table_loop);
        // start loop on schema table
        program.emit_column_or_rowid(sqlite_schema_cursor_id_1, 3, prev_root_page_register);
        // The label and Insn::Ne are used to skip over any rows in the schema table that don't have the root page that was moved
        let next_label = program.allocate_label();
        program.emit_insn(Insn::Ne {
            lhs: prev_root_page_register,
            rhs: table_name_and_root_page_register,
            target_pc: next_label,
            flags: CmpInsFlags::default(),
            collation: CollationSeq::for_internal_values(),
        });
        program.emit_insn(Insn::RowId {
            cursor_id: sqlite_schema_cursor_id_1,
            dest: schema_row_id_register,
        });
        program.emit_insn(Insn::Insert {
            cursor: ephemeral_cursor_id,
            key_reg: schema_row_id_register,
            record_reg: schema_data_register,
            flag: InsertFlags::new(),
            table_name: "scratch_table".into(),
        });

        program.preassign_label_to_next_insn(next_label);
        program.emit_insn(Insn::Next {
            cursor_id: sqlite_schema_cursor_id_1,
            pc_if_next: copy_schema_to_temp_table_loop,
            fullscan: false,
            is_index: false,
        });
        program.preassign_label_to_next_insn(copy_schema_to_temp_table_loop_end_label);
        // End loop to copy over row id's from the schema table for rows that have the same root page as the one that was moved

        program.preassign_label_to_next_insn(if_not_label);

        // 5. Open a write cursor to the schema table and re-insert the records placed in the ephemeral table but insert the correct root page now
        program.emit_insn(Insn::OpenWrite {
            cursor_id: sqlite_schema_cursor_id_1,
            root_page: 1i64.into(),
            db: database_id,
        });

        // Loop to copy over row id's from the ephemeral table and then re-insert into the schema table with the correct root page
        let copy_temp_table_to_schema_loop_end_label = program.allocate_label();
        let copy_temp_table_to_schema_loop = program.allocate_label();
        program.emit_insn(Insn::Rewind {
            cursor_id: ephemeral_cursor_id,
            pc_if_empty: copy_temp_table_to_schema_loop_end_label,
        });
        program.preassign_label_to_next_insn(copy_temp_table_to_schema_loop);
        //  start loop on schema table
        program.emit_insn(Insn::RowId {
            cursor_id: ephemeral_cursor_id,
            dest: schema_row_id_register,
        });
        //  the next_label and Insn::NotExists are used to skip patching any rows in the schema table that don't have the row id that was written to the ephemeral table
        let next_label = program.allocate_label();
        program.emit_insn(Insn::NotExists {
            cursor: sqlite_schema_cursor_id_1,
            rowid_reg: schema_row_id_register,
            target_pc: next_label,
        });
        program.emit_column_or_rowid(sqlite_schema_cursor_id_1, 0, schema_column_0_register);
        program.emit_column_or_rowid(sqlite_schema_cursor_id_1, 1, schema_column_1_register);
        program.emit_column_or_rowid(sqlite_schema_cursor_id_1, 2, schema_column_2_register);
        let root_page = table.get_root_page()?;
        program.emit_insn(Insn::Integer {
            value: root_page,
            dest: moved_to_root_page_register,
        });
        program.emit_column_or_rowid(sqlite_schema_cursor_id_1, 4, schema_column_4_register);
        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(schema_column_0_register),
            count: to_u32(5),
            dest_reg: to_u32(new_record_register),
            index_name: None,
            affinity_str: None,
        });
        program.emit_insn(Insn::Delete {
            cursor_id: sqlite_schema_cursor_id_1,
            table_name: SQLITE_TABLEID.into(),
            is_part_of_update: false,
        });
        program.emit_insn(Insn::Insert {
            cursor: sqlite_schema_cursor_id_1,
            key_reg: schema_row_id_register,
            record_reg: new_record_register,
            flag: InsertFlags::new(),
            table_name: SQLITE_TABLEID.into(),
        });

        program.preassign_label_to_next_insn(next_label);
        program.emit_insn(Insn::Next {
            cursor_id: ephemeral_cursor_id,
            pc_if_next: copy_temp_table_to_schema_loop,
            fullscan: false,
            is_index: false,
        });
        program.preassign_label_to_next_insn(copy_temp_table_to_schema_loop_end_label);
        // End loop to copy over row id's from the ephemeral table and then re-insert into the schema table with the correct root page
    }

    // If the dropped table had AUTOINCREMENT, clear its `sqlite_sequence` row.
    // Look up the table in the TARGET database's schema (not the main one).
    // `resolver.schema()` returns the MAIN schema, so for `DROP TABLE aux.t`
    // it would either (a) skip the cleanup entirely when main lacks
    // `sqlite_sequence`, leaving a stale high-water-mark in `aux.sqlite_sequence`
    // that the next AUTOINCREMENT INSERT into a same-named table would
    // resume from, or (b) — worse — open the cursor against the attached
    // database using main's root page, corrupting whatever lived there.
    // The matching `OpenWrite` below passes `db: database_id`, so the root
    // page must come from the same schema.
    if let Some(seq_table) = resolver.with_schema(database_id, |s| {
        s.get_btree_table(NamespaceId::ROOT, SQLITE_SEQUENCE_TABLE_NAME)
    }) {
        let seq_cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(seq_table.clone()));
        let seq_table_name_reg = program.alloc_register();
        let dropped_table_name_reg = program.emit_string8_new_reg(mangled_name.clone());
        program.mark_last_insn_constant();

        program.emit_insn(Insn::OpenWrite {
            cursor_id: seq_cursor_id,
            root_page: seq_table.root_page.into(),
            db: database_id,
        });

        let end_loop_label = program.allocate_label();
        let loop_start_label = program.allocate_label();

        program.emit_insn(Insn::Rewind {
            cursor_id: seq_cursor_id,
            pc_if_empty: end_loop_label,
        });

        program.preassign_label_to_next_insn(loop_start_label);

        program.emit_column_or_rowid(seq_cursor_id, 0, seq_table_name_reg);

        let continue_loop_label = program.allocate_label();
        program.emit_insn(Insn::Ne {
            lhs: seq_table_name_reg,
            rhs: dropped_table_name_reg,
            target_pc: continue_loop_label,
            flags: CmpInsFlags::default().jump_if_null(),
            collation: resolver.schema().ident_rules().collation(),
        });

        program.emit_insn(Insn::Delete {
            cursor_id: seq_cursor_id,
            table_name: SQLITE_SEQUENCE_TABLE_NAME.into(),
            is_part_of_update: false,
        });

        program.preassign_label_to_next_insn(continue_loop_label);
        program.emit_insn(Insn::Next {
            cursor_id: seq_cursor_id,
            pc_if_next: loop_start_label,
            fullscan: false,
            is_index: false,
        });

        program.preassign_label_to_next_insn(end_loop_label);
    }

    // Clean up turso_cdc_version entry for the dropped table (if version table exists)
    if let Some(version_table) = resolver
        .schema()
        .get_table(NamespaceId::ROOT, crate::cdc::TURSO_CDC_VERSION_TABLE_NAME)
        .and_then(|t| t.btree())
    {
        let version_index_name = format!(
            "{PRIMARY_KEY_AUTOMATIC_INDEX_NAME_PREFIX}{}_1",
            crate::cdc::TURSO_CDC_VERSION_TABLE_NAME
        );
        let version_index = resolver
            .schema()
            .get_index(
                NamespaceId::ROOT,
                crate::cdc::TURSO_CDC_VERSION_TABLE_NAME,
                &version_index_name,
            )
            .cloned();
        let ver_cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(version_table.clone()));
        let ver_index_cursor_id = version_index
            .as_ref()
            .map(|index| program.alloc_cursor_index(None, index))
            .transpose()?;
        let ver_table_name_reg = program.alloc_register();
        let dropped_name_reg = program.emit_string8_new_reg(mangled_name.clone());
        program.mark_last_insn_constant();

        program.emit_insn(Insn::OpenWrite {
            cursor_id: ver_cursor_id,
            root_page: version_table.root_page.into(),
            db: crate::MAIN_DB_ID,
        });
        if let (Some(index), Some(cursor_id)) = (&version_index, ver_index_cursor_id) {
            program.emit_insn(Insn::OpenWrite {
                cursor_id,
                root_page: index.root_page.into(),
                db: crate::MAIN_DB_ID,
            });
        }

        let end_ver_loop_label = program.allocate_label();
        let ver_loop_start_label = program.allocate_label();

        program.emit_insn(Insn::Rewind {
            cursor_id: ver_cursor_id,
            pc_if_empty: end_ver_loop_label,
        });

        program.preassign_label_to_next_insn(ver_loop_start_label);

        program.emit_column_or_rowid(ver_cursor_id, 0, ver_table_name_reg);

        let continue_ver_label = program.allocate_label();
        // The table can have one version row for each spelling of its name.
        program.emit_insn(Insn::Ne {
            lhs: ver_table_name_reg,
            rhs: dropped_name_reg,
            target_pc: continue_ver_label,
            flags: CmpInsFlags::default(),
            collation: resolver.schema().ident_rules().collation(),
        });

        if let (Some(index), Some(cursor_id)) = (&version_index, ver_index_cursor_id) {
            turso_assert_eq!(index.columns.len(), 1);
            turso_assert!(index.has_rowid);
            turso_assert!(index.where_clause.is_none());
            turso_assert!(index.columns[0].expr.is_none());

            let index_key_reg = program.alloc_registers(2);
            program.emit_column_or_rowid(
                ver_cursor_id,
                index.columns[0].pos_in_table,
                index_key_reg,
            );
            program.emit_insn(Insn::RowId {
                cursor_id: ver_cursor_id,
                dest: index_key_reg + 1,
            });
            program.emit_insn(Insn::IdxDelete {
                start_reg: index_key_reg,
                num_regs: 2,
                cursor_id,
                raise_error_if_no_matching_entry: true,
            });
        }

        program.emit_insn(Insn::Delete {
            cursor_id: ver_cursor_id,
            table_name: crate::cdc::TURSO_CDC_VERSION_TABLE_NAME.into(),
            is_part_of_update: false,
        });

        program.preassign_label_to_next_insn(continue_ver_label);
        program.emit_insn(Insn::Next {
            cursor_id: ver_cursor_id,
            pc_if_next: ver_loop_start_label,
            fullscan: false,
            is_index: false,
        });

        program.preassign_label_to_next_insn(end_ver_loop_label);
    }

    // Drop the in-memory structures for the table
    program.emit_insn(Insn::DropTable {
        db: database_id,
        namespace: namespace.id,
        _p2: 0,
        _p3: 0,
        table_name: name.to_string(),
    });

    // If the dropped table owned an implicit AUTOINCREMENT sequence, tear
    // down its backing table too: destroy the B-tree root, remove the
    // sqlite_schema entry, and drop the in-memory `Sequence`. Without this
    // the `__turso_internal_seq_<…>` backing table outlives its parent,
    // and a subsequent `CREATE TABLE <name>` with the same name and
    // AUTOINCREMENT under MVCC would resume nextval at the old watermark
    // (and the orphan table bloats the DB indefinitely in WAL mode).
    // Schema-cookie bump is shared with the table-drop below; the helper
    // never touches it. No-op when has_autoincrement is false or the
    // sequence/backing-table is somehow already missing — same idempotency
    // contract as DROP SEQUENCE IF EXISTS.
    if table.btree().is_some_and(|bt| bt.has_autoincrement) {
        let seq_name = crate::schema::autoincrement_sequence_name(&mangled_name);
        crate::translate::sequence::emit_drop_sequence_cleanup(
            program,
            resolver,
            NamespaceRef::root_of(database_id),
            &seq_name,
        )?;
    }

    for sequence in &owned_sequences {
        crate::translate::sequence::emit_drop_sequence(
            program, resolver, connection, namespace, sequence,
        )?;
    }

    let current_schema_version = resolver.with_schema(database_id, |s| s.schema_version);
    program.emit_insn(Insn::SetCookie {
        db: database_id,
        cookie: Cookie::SchemaVersion,
        value: current_schema_version as i32 + 1,
        p5: 0,
    });

    Ok(())
}

/// What a statement drops together with the sequences it checks. The
/// expressions of the dropped object do not count as uses of them.
#[derive(Clone, Copy)]
pub(super) enum DroppedWithSequences<'a> {
    Nothing,
    Table(&'a str),
    Column { table: &'a str, column: &'a str },
}

/// Describes the first object that still calls a sequence function on one
/// of `sequences` of `namespace` once `dropped` is gone: a column default,
/// generated column, CHECK constraint, row security policy, index, view or
/// trigger. Objects of a relation in the connection's removal scope do not
/// count, because the statement removes them too.
// FIXME(pg-depend): This finds the users of the sequences by walking every
// expression that the schema stores. The pg_depend rows of the sequences
// replace this scan.
pub(super) fn find_object_using_sequence(
    resolver: &Resolver,
    connection: &Connection,
    namespace: NamespaceRef,
    sequences: &[String],
    dropped: DroppedWithSequences,
) -> Result<Option<String>> {
    if sequences.is_empty() {
        return Ok(None);
    }

    let removal_scope = (namespace.database_id == MAIN_DB_ID)
        .then(|| connection.removal_scope())
        .flatten();
    let is_dropped_table = |owner_namespace: NamespaceId, table_name: &str| {
        owner_namespace == namespace.id
            && matches!(dropped, DroppedWithSequences::Table(table) if table == table_name)
    };
    let is_dropped_column = |owner_namespace: NamespaceId, table_name: &str, column: &str| {
        owner_namespace == namespace.id
            && matches!(
                dropped,
                DroppedWithSequences::Column { table: dropped_table, column: dropped_column }
                    if dropped_table == table_name && crate::schema::ident::same(resolver.schema().ident_rules(), dropped_column, column)
            )
    };
    let is_dropped = |database_id: usize, owner_namespace: NamespaceId, owner: &SchemaExprOwner| {
        if database_id != namespace.database_id {
            return false;
        }

        if removal_scope
            .as_ref()
            .is_some_and(|scope| scope.removes(owner_namespace, owner.relation_name()))
        {
            return true;
        }
        match owner {
            SchemaExprOwner::ColumnDefault { table, column } => {
                is_dropped_table(owner_namespace, &table.legacy_name())
                    || is_dropped_column(owner_namespace, &table.legacy_name(), &column.name)
            }
            SchemaExprOwner::CheckConstraint { table, constraint } => {
                is_dropped_table(owner_namespace, &table.legacy_name())
                    || constraint.column.as_deref().is_some_and(|column| {
                        is_dropped_column(owner_namespace, &table.legacy_name(), column)
                            && check_expr_references_column(&constraint.expr, column)
                    })
            }
            SchemaExprOwner::GeneratedColumn { table, .. }
            | SchemaExprOwner::Policy { table, .. } => {
                is_dropped_table(owner_namespace, &table.legacy_name())
            }
            SchemaExprOwner::Index(index) => is_dropped_table(owner_namespace, &index.table_name),
            SchemaExprOwner::Trigger(trigger) => {
                is_dropped_table(owner_namespace, &trigger.table_name)
            }
            SchemaExprOwner::View(_) | SchemaExprOwner::MaterializedView(_) => false,
        }
    };
    let checked_sequence_called_by = |expr: &ast::Expr| {
        crate::translate::sequence::sequence_called_by(expr, resolver)
            .filter(|(sequence_namespace, sequence)| {
                sequence_namespace.database_id == namespace.database_id
                    && sequence_namespace.id == namespace.id
                    && sequences.contains(sequence)
            })
            .map(|(_, sequence)| sequence)
    };
    let dialect = resolver.catalog.dialect.as_ref();
    let mut usage = None;
    for (database_id, _, _) in connection.list_all_databases() {
        resolver.with_schema(database_id, |schema| {
            walk_schema_expressions(schema, dialect, &mut |owner_namespace, owner, expr| {
                // Most nodes call no sequence, so the owner test, which scans
                // the removal scope and allocates, runs only on a call.
                if usage.is_none() {
                    usage = checked_sequence_called_by(expr)
                        .filter(|_| !is_dropped(database_id, owner_namespace, &owner))
                        .map(|sequence| (owner.to_string(), sequence));
                }
                Ok(if usage.is_some() {
                    WalkControl::SkipChildren
                } else {
                    WalkControl::Continue
                })
            })
        })?;
    }
    Ok(usage.map(|(owner, sequence)| {
        let sequence = resolver.with_schema(namespace.database_id, |schema| {
            dialect.relation_name_in_messages(connection, schema, namespace.id, &sequence)
        });
        format!("{owner} depends on sequence {sequence}")
    }))
}

/// Validate an encode or coerce expression for safety.
/// Rejects subqueries, aggregates, and window functions.
fn validate_type_expr(expr: &ast::Expr, kind: &str, resolver: &CatalogContext) -> Result<()> {
    walk_expr(expr, &mut |e: &ast::Expr| -> Result<WalkControl> {
        match e {
            ast::Expr::Subquery(_) | ast::Expr::Exists(_) | ast::Expr::InSelect { .. } => {
                bail_parse_error!("subqueries prohibited in {kind} expressions");
            }
            ast::Expr::FunctionCall {
                name,
                args,
                filter_over,
                distinctness: _distinctness,
                order_by: _order_by,
                within_group: _within_group,
                schema_expr: _schema_expr,
            } => {
                if filter_over.over_clause.is_some() {
                    bail_parse_error!("window functions prohibited in {kind} expressions");
                }
                // An SQL function could cast to the type, and the cast would
                // then inline the function again, without end. A domain or
                // type also keeps values that the function computed.
                resolver.refuse_sql_function_call(
                    name.as_str(),
                    args.len(),
                    &format!("{kind} expressions"),
                )?;
                if let Some(func) = resolver.resolve_function(name.as_str(), args.len())? {
                    if func.is_aggregate() {
                        bail_parse_error!(
                            "aggregate functions prohibited in {kind} expressions: {}",
                            name.as_str()
                        );
                    }
                    // Reject known non-deterministic built-in functions.
                    // External functions are excluded from this check since
                    // they default to non-deterministic but may actually be
                    // deterministic (e.g. uuid_blob).
                    if !matches!(func, Func::External(_)) && !func.is_deterministic() {
                        bail_parse_error!(
                            "non-deterministic functions prohibited in {kind} expressions: {}",
                            name.as_str()
                        );
                    }
                }
            }
            ast::Expr::FunctionCallStar {
                name,
                filter_over: _filter_over,
                schema_expr: _schema_expr,
            } => {
                bail_parse_error!(
                    "aggregate functions prohibited in {kind} expressions: {}",
                    name.as_str()
                );
            }
            _ => {}
        }
        Ok(WalkControl::Continue)
    })?;
    Ok(())
}

/// Stores a type through the catalog, as a new row or in place of the row
/// it has, and registers it in the schema of the connection.
fn emit_type_definition(
    program: &mut ProgramBuilder,
    cmd_context: &CmdContext<'_>,
    name: &str,
    sql: TypeText,
    domain: Option<DomainDefinition<'_>>,
    replace: bool,
) -> Result<()> {
    let create = CreateType {
        name,
        sql: &sql,
        domain,
    };
    let cmd = if replace {
        CatalogCmd::ReplaceType(create)
    } else {
        CatalogCmd::CreateType(create)
    };
    cmd_context
        .resolver
        .catalog
        .dialect
        .catalog()
        .emit(program, cmd_context, &cmd)?;
    program.emit_insn(Insn::AddType {
        db: MAIN_DB_ID,
        sql,
    });
    Ok(())
}

/// Stores a new type or domain through the catalog and adds it to the
/// schema of the connection.
fn persist_type_definition(
    normalized_name: String,
    sql: TypeText,
    domain: Option<DomainDefinition<'_>>,
    resolver: &Resolver,
    connection: &Arc<Connection>,
    program: &mut ProgramBuilder,
) -> Result<()> {
    // The catalog creates the types table when the database has none, and
    // creating it sets the schema cookie.
    let types_table_exists = resolver
        .schema()
        .get_btree_table(NamespaceId::ROOT, TURSO_TYPES_TABLE_NAME)
        .is_some();

    let cmd_context = CmdContext::new(connection, resolver, MAIN_DB_ID);
    emit_type_definition(program, &cmd_context, &normalized_name, sql, domain, false)?;

    if types_table_exists {
        // Only when this path emitted no cookie above. `AddType` registers the type in the
        // connection schema but allocates nothing, so its failure needs no restore and a cookie
        // emitted before it only leaves the connection and the database out of step: inside an
        // explicit transaction, the statement rollback restores neither and `COMMIT` fails with
        // "Database schema changed".
        emit_schema_cookie(resolver, program);
    }

    Ok(())
}

/// Marks the transaction as having changed the schema, so that a rollback restores the connection
/// schema, and bumps the schema cookie of the main database.
pub(super) fn emit_schema_cookie(resolver: &Resolver, program: &mut ProgramBuilder) {
    program.emit_insn(Insn::SetCookie {
        db: MAIN_DB_ID,
        cookie: Cookie::SchemaVersion,
        value: (resolver.schema().schema_version + 1) as i32,
        p5: 0,
    });
}

/// Whether a relation of `namespace` already has `name`, in a dialect whose
/// relation names are unique per schema across kinds. Ok(true) when
/// `if_not_exists` makes the statement skip; an error when the name is
/// taken and the statement has no IF NOT EXISTS; Ok(false) when the name
/// is free, or the dialect keeps its own, kind-specific rules.
pub(super) fn relation_name_is_taken(
    resolver: &Resolver,
    namespace: NamespaceRef,
    name: &str,
    if_not_exists: bool,
) -> Result<bool> {
    if !resolver
        .catalog
        .dialect
        .relation_names_unique_across_kinds()
    {
        return Ok(false);
    }
    let taken = resolver.with_schema(namespace.database_id, |schema| {
        schema.relation_kind(namespace.id, name).is_some()
    });
    if !taken {
        return Ok(false);
    }
    if if_not_exists {
        return Ok(true);
    }
    bail_error!(DuplicateTable, "relation \"{name}\" already exists")
}
