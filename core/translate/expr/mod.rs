use crate::ast::{self, Expr, ResolveType, SubqueryType, TableInternalId, UnaryOperator};
use crate::error::{SQLITE_CONSTRAINT_TRIGGER, SQLITE_ERROR};
use crate::translate::optimizer::constraints::ConstraintOperator;
use crate::turso_assert;
use tracing::{instrument, Level};

use super::collate::{comparison_collation, first_collation, in_list_collation, CollationSeq};
use super::emitter::Resolver;
use super::expr_context::{ExprContext, ExprProperties};
use super::optimizer::Optimizable;
use super::plan::TableReferences;
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
use crate::function::FtsFunc;
#[cfg(feature = "json")]
use crate::function::JsonFunc;
use crate::function::{Func, FuncCtx, MathFuncArity, ScalarFunc};
use crate::schema::{
    BTreeTable, Column, ColumnLayout, GeneratedType, ParenthesizedJoinColumn,
    ParenthesizedJoinColumnVisibility, Table, Type,
};
use crate::sync::Arc;
use crate::translate::expression_index::selected_expression_index;
use crate::translate::plan::{NameSource, Operation, ResultSetColumn, Search};
use crate::translate::planner::parse_row_id;
use crate::util::{
    exprs_are_equivalent, normalize_ident, parse_negated_numeric_literal, parse_numeric_literal,
};
use crate::vdbe::affinity::Affinity;
use crate::vdbe::builder::{CursorKey, DmlColumnContext, SelfTableContext};
use crate::vdbe::{
    builder::ProgramBuilder,
    insn::{CmpInsFlags, ConstraintInfo, InsertFlags, Insn},
    BranchOffset, CursorID,
};
use crate::{LimboError, Numeric, Result, Value};

#[macro_use]
mod metadata;

mod affinity;
mod binary;
mod binding;
pub use binding::AnalyzedExpression;
pub use binding::SelfReference;
pub(crate) use binding::{
    analyze_stored_expression, bind_column_default, bind_self_reference,
    bind_stored_self_reference, bound_to_table, finish_stored_analysis, QueryBindContext,
};
pub(crate) use binding::{pure_call_place, validate_function_tail};
mod columns;
mod comparison;
mod condition;
mod dml_index;
mod emission;
pub(crate) mod functions;
mod translator;
mod typed;
mod utils;
mod vectors;
mod walk;

#[allow(unused_imports)]
use affinity::*;
#[allow(unused_imports)]
use binary::*;
#[allow(unused_imports)]
use binding::*;
#[allow(unused_imports)]
use columns::*;
#[allow(unused_imports)]
use condition::*;
#[allow(unused_imports)]
use emission::*;
#[allow(unused_imports)]
use functions::*;
#[allow(unused_imports)]
use metadata::*;
#[allow(unused_imports)]
use translator::*;
#[allow(unused_imports)]
use utils::*;
#[allow(unused_imports)]
use vectors::*;
#[allow(unused_imports)]
use walk::*;

pub(crate) use affinity::{
    comparison_affinity, do_comparison_affinity, expr_data_type, get_expr_affinity,
    StorageClassMask,
};
pub(crate) use binary::row_value_component_expr;
pub use binding::{bind_and_rewrite_expr, BindScope};
pub(crate) use binding::{
    bind_domain_check, bind_generated_column, bind_policy_subquery_value,
    bind_stored_generated_column, check_column_has_type, check_result_column_reads_no_aggregate,
    check_typed_sql_function_body, DefaultBind, FinishMode,
};
pub(super) use binding::{
    bind_names_and_subqueries, bind_typed_window_clause, call_has_over_clause, contains_over_clause,
};
pub(super) use binding::{find_unqualified_column, for_each_outer_read, lookup_unqualified_column};
pub use columns::{emit_stored_column, emit_table_column};
pub(in crate::translate) use comparison::KeyUse;
pub(crate) use comparison::{comparison_of, key_operand, Comparison, HashUse, Rhs};
pub(crate) use condition::{
    emit_schema_condition_flag, translate_check_constraint_jumps, translate_jump_if_not_true,
    ComputedOperand, ConditionKind,
};
pub(in crate::translate) use condition::{translate_jump_if_not_all_true, translate_terms};
pub(crate) use dml_index::{emit_dml_expr_index_value, emit_dml_partial_index_where};
pub use emission::{emit_function_call, emit_literal, process_returning_clause};
pub(crate) use emission::{
    emit_returning_results, emit_returning_scan_back, restore_returning_row_image_in_cache,
    seed_returning_row_image_in_cache, ReturningBufferCtx,
};
pub(in crate::translate) use metadata::supports_row_value_binary_comparison;
pub use translator::{
    resolve_expr, translate_expr, translate_expr_no_constant_opt, NoConstantOptReason,
};
pub(crate) use typed::{
    assert_no_untyped_nodes, emit_typed_constraint_values_output, is_untyped_node,
    translate_checked_count, translate_ntile, translate_range_bound, with_case_test,
};
pub use utils::{
    as_binary_components, as_comparison, maybe_apply_affinity, sanitize_string,
    skip_parens_and_collate, truth_test_rhs, unwrap_parens, unwrap_parens_owned,
};
pub(crate) use utils::{
    as_typed_any_of_list, as_typed_operator, column_reference_name, default_for_row,
    in_list_operands, in_operand_columns,
};
pub(crate) use vectors::compares_row_values_of_different_sizes;
pub use vectors::expr_vector_size;
pub(in crate::translate) use walk::expr_contains;
pub use walk::{
    expr_is_nondeterministic, expr_is_volatile, expr_references_any_subquery,
    expr_references_outer_query, expr_references_subquery_id, walk_expr, walk_expr_mut,
    WalkControl,
};
pub(crate) use walk::{expression_can_fail_on_input, typed_node_volatility};

/// Panics when code applies a SQLite rule, such as affinity, to a typed node. The dialect decides
/// everything about such a node, so the caller has a bug. `node` is the variant name.
#[cold]
pub(super) fn panic_sqlite_rule_on_typed_node(rule: &str, node: &'static str) -> ! {
    panic!("the engine's {rule} do not apply to a typed {node} node")
}
