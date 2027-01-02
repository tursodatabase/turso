//! Ports of the questions of PostgreSQL's clauses.c about one node of an expression:
//! `contain_leaked_vars` and `contain_volatile_functions`.

use turso_core::ast::{FunctionId, Typed};
use turso_core::dialect::{DialectTyper, FunctionVolatility, NodeProperties};

use super::catalog::Catalog;
use crate::typer::PgTyper;

/// [DialectTyper::node_properties].
pub(crate) fn node_properties(typer: &PgTyper, node: &Typed) -> NodeProperties {
    use FunctionVolatility::{Immutable, Stable};
    let volatility_of = |functions: &[FunctionId]| {
        functions
            .iter()
            .map(|function| typer.function_info(*function).volatility)
            .max()
            .unwrap_or(Immutable)
    };
    let (volatility, can_fail) = match node {
        // A call fails for some values when its function is not leakproof.
        // A call with OVER is a call too: for example ntile(0) fails.
        Typed::Func { .. }
        | Typed::Op { .. }
        | Typed::DistinctFrom { .. }
        | Typed::NullIf { .. }
        | Typed::ScalarArrayOp { .. }
        | Typed::Aggregate { .. }
        | Typed::WindowFunc { .. }
        | Typed::MinMax { .. }
        | Typed::RowCompare { .. } => {
            let functions = node.functions();
            let can_fail = functions
                .iter()
                .any(|function| !is_leakproof(typer, *function));
            (volatility_of(functions), can_fail)
        }
        // The input function refuses text that is not a valid value.
        Typed::CoerceViaIo { source, ty, .. } => {
            let io = typer.io_coercion(*source, *ty);
            (volatility_of(&[io.output, io.input]), true)
        }
        // These read the clock or the session and keep one value per statement.
        Typed::SqlValueFunction { .. } => (Stable, false),
        // The input function can refuse the text of an element.
        Typed::ArrayCoerce { .. } => (Immutable, true),
        // The constraints of the domain refuse some values. PostgreSQL ignores their volatility.
        Typed::CoerceToDomain { .. } => (Immutable, true),
        // The sub-arrays must have the same dimensions.
        Typed::Array { multidims, .. } => (Immutable, *multidims),
        // The rows that are arrays must have the same dimensions.
        Typed::ArraySubLink { .. } => (Immutable, true),
        // The body, a sub-expression of the node, runs the code, and it can be any expression.
        // Inlining replaces this node before the planner asks if it can fail.
        Typed::InlinableCall { .. } => (Immutable, true),
        // These nodes call no function.
        Typed::Const { .. }
        | Typed::Param { .. }
        | Typed::ExecParam { .. }
        | Typed::Relabel { .. }
        | Typed::Collate { .. }
        | Typed::Case { .. }
        | Typed::CaseTest { .. }
        | Typed::CoerceToDomainValue { .. }
        | Typed::Row { .. }
        | Typed::WholeRow { .. }
        | Typed::Coalesce { .. }
        | Typed::BooleanTest { .. }
        | Typed::RowNullTest { .. }
        | Typed::SubscriptingRef { .. } => (Immutable, false),
    };
    NodeProperties {
        volatility,
        can_fail,
    }
}

/// Whether pg_proc says that the function never fails for any argument.
fn is_leakproof(typer: &PgTyper, function: FunctionId) -> bool {
    typer
        .catalog()
        .proc_by_oid(function.0)
        .unwrap_or_else(|| panic!("a typed node names function {}", function.0))
        .proleakproof
}
