use crate::ast::{self, Expr, ResolveType, SubqueryType, TableInternalId, UnaryOperator};
use crate::error::{SQLITE_CONSTRAINT_TRIGGER, SQLITE_ERROR};
use crate::translate::optimizer::constraints::ConstraintOperator;
use crate::turso_assert;
use tracing::{instrument, Level};

use super::collate::{
    check_collate_operand, check_expr_collation, comparison_collation, first_collation,
    in_list_collation, CollationSeq,
};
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
    BTreeTable, ColDef, Column, ColumnLayout, GeneratedType, ParenthesizedJoinColumn,
    ParenthesizedJoinColumnVisibility, Table, Type, TypeDef,
};
use crate::sync::Arc;
use crate::translate::expression_index::selected_expression_index;
use crate::translate::plan::{ColumnMask, NameSource, Operation, ResultSetColumn, Search};
use crate::translate::planner::parse_row_id;
use crate::util::{
    exprs_are_equivalent, normalize_ident, parse_negated_numeric_literal, parse_numeric_literal,
};
use crate::vdbe::affinity::Affinity;
use crate::vdbe::builder::{CursorKey, DmlColumnContext, DmlRowForm, SelfTableContext};
use crate::vdbe::{
    builder::ProgramBuilder,
    insn::{CmpInsFlags, ConstraintInfo, InsertFlags, Insn},
    BranchOffset, CursorID,
};
use crate::{LimboError, Numeric, Result, Value};

#[macro_use]
mod metadata;

mod affinity;
mod arrays;
mod binary;
mod binding;
pub use binding::SelfReference;
pub(crate) use binding::{
    bind_column_default, bind_self_reference, bind_stored_self_reference, bound_to_table,
    check_sequence_namespace_usage, QueryBindContext,
};
pub(crate) use binding::{
    column_dialect_type, expr_dialect_type, pure_call_place, refused_clause, typing_context,
    validate_function_tail,
};
mod columns;
mod comparison;
mod condition;
mod custom_type_operators;
mod custom_types;
mod emission;
pub(crate) mod expr_type;
pub(crate) mod functions;
mod translator;
mod typed;
mod utils;
mod vectors;
mod walk;

#[allow(unused_imports)]
use affinity::*;
#[allow(unused_imports)]
use arrays::*;
#[allow(unused_imports)]
use binary::*;
#[allow(unused_imports)]
use binding::*;
#[allow(unused_imports)]
use columns::*;
#[allow(unused_imports)]
use condition::*;
#[allow(unused_imports)]
use custom_type_operators::*;
#[allow(unused_imports)]
use custom_types::*;
#[allow(unused_imports)]
use emission::*;
#[allow(unused_imports)]
use expr_type::*;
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
pub(crate) use arrays::{
    assert_engine_arrays, emit_array_leaf_loop, emit_custom_type_encode_columns, ArrayInput,
};
pub(crate) use binary::{row_value_component_expr, row_value_len};
pub(crate) use binding::bind_domain_check;
pub(crate) use binding::bind_generated_column;
pub(super) use binding::bind_names_and_subqueries;
pub(crate) use binding::bind_stored_generated_column;
pub(crate) use binding::check_column_has_type;
pub(crate) use binding::check_result_column_reads_no_aggregate;
pub(crate) use binding::check_typed_sql_function_body;
pub(super) use binding::find_unqualified_column;
pub(super) use binding::for_each_outer_read;
pub(super) use binding::lookup_unqualified_column;
pub(crate) use binding::Completion;
pub(crate) use binding::DefaultBind;
pub use binding::{bind_and_rewrite_expr, BindScope};
pub(crate) use columns::{emit_encoded_default, DefaultTarget};
pub use columns::{emit_stored_column, emit_table_column};
pub(crate) use comparison::{
    comparison_of, key_operand, opposite_cmp_op, Comparison, HashUse, Rhs,
};
pub use condition::translate_condition_expr;
pub(crate) use condition::{emit_schema_condition_flag, translate_check_constraint_jumps};
pub(crate) use custom_type_operators::{
    check_custom_operator, choose_aggregate_function, common_type_input, custom_operator_call,
    emit_operator_call_on_registers, in_subquery_operator_casts, read_literal_operands,
};
pub(crate) use custom_types::read_untyped_operand_as;
pub(super) use custom_types::Coerce;
pub(crate) use custom_types::{
    emit_coerce_rowid, emit_constraint_values_output, emit_conversion_with_params,
    emit_dml_expr_index_value, emit_dml_partial_index_where, emit_encode_for_comparison,
    emit_output_for_assignment, emit_output_for_other_type, emit_store_value,
    emit_untyped_operand_store,
};
pub(crate) use custom_types::{runs_custom_type_function, takes_input_of_type};
pub use emission::{
    emit_function_call, emit_literal, process_returning_clause, ReturningBufferCtx,
};
pub(crate) use emission::{
    emit_returning_results, emit_returning_scan_back, restore_returning_row_image_in_cache,
    seed_returning_row_image_in_cache,
};
pub use metadata::ConditionMetadata;
pub(crate) use translator::is_sqlite_cast_to;
pub use translator::{
    resolve_expr, translate_expr, translate_expr_no_constant_opt, NoConstantOptReason,
};
pub(crate) use typed::{assert_no_engine_code, translate_row_count, with_case_test};
pub use utils::{
    as_binary_components, as_comparison, maybe_apply_affinity, sanitize_string,
    skip_parens_and_collate, truth_test_rhs, unwrap_parens, unwrap_parens_owned,
};
pub(crate) use utils::{
    as_typed_any_of_list, as_typed_operator, column_reference_name, in_list_operands,
};
pub use vectors::expr_vector_size;
pub(crate) use walk::{
    expr_contains_function, expression_can_fail_on_input, is_volatile_function,
    typed_node_volatility,
};
pub use walk::{
    expr_is_nondeterministic, expr_is_volatile, expr_references_any_subquery,
    expr_references_outer_query, expr_references_subquery_id, walk_expr, walk_expr_mut,
    WalkControl,
};

/// Stops when a rule of the engine is asked about a node of a dialect that
/// types. `node` is the name of its variant. The dialect decides everything about such a node, so a caller
/// that gets here has a bug: it must not ask the engine's rule in a dialect
/// that types.
#[cold]
pub(super) fn engine_rule_on_dialect_node(rule: &str, node: &'static str) -> ! {
    panic!("the engine's {rule} do not apply to the {node} node of a dialect that types")
}
