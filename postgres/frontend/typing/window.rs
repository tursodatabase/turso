// Translated from PostgreSQL 18.4, src/backend/parser/parse_clause.c and src/backend/utils/cache/lsyscache.c. See licenses/postgres-license.md.

//! The checks of a frame in `transformWindowDefinitions` and `transformFrameOffset`. Core does the
//! binding and the checks of a window that builds on another window.

use turso_ast::{ColumnTypes, Expr, FrameClause, FrameMode, Over, Window};
use turso_core::{walk_expr_mut, WalkControl};
use turso_pg_catalog::PG_AMPROC;
use turso_pg_parser::errcodes;

use crate::functions::error::Report;
use crate::functions::lsyscache::{
    format_type_be, get_ordering_op_properties, BTINRANGE_PROC, INT8OID, UNKNOWNOID,
};
use crate::functions::INVALID_OID;
use crate::typing::catalog::Oid;
use crate::typing::coerce::CoercionContext;
use crate::typing::expr::contain_vars_of_level;
use crate::typing::typer::{ParseState, StatementTyperState, TyperState};
use turso_core::Result;

/// Empties each `OVER (...)` in `term`, an ORDER BY term of a set operation. PostgreSQL reads what is
/// in it after all the clauses of the query (`transformWindowDefinitions`), and refuses a window call
/// in this ORDER BY before that. So `row_number() OVER (ORDER BY nosuch)` does not report the missing
/// column. A subquery in the term is a query of its own, so its windows stay.
///
/// FIXME(pg-window): core binds a window together with its call. If it binds the windows after the
/// clauses, this function is not necessary.
pub(crate) fn empty_window_definitions(term: &mut Expr) {
    walk_expr_mut(term, &mut |node: &mut Expr| {
        if let Expr::FunctionCall { filter_over, .. } | Expr::FunctionCallStar { filter_over, .. } =
            node
        {
            if let Some(Over::Window(window)) = filter_over.over_clause.as_deref_mut() {
                *window = Window {
                    base: None,
                    partition_by: Vec::new(),
                    order_by: Vec::new(),
                    frame_clause: None,
                };
            }
        }
        Ok(WalkControl::Continue)
    })
    .expect("the walk does not fail");
}

impl StatementTyperState {
    /// Port of the checks of a frame in `transformWindowDefinitions`. Example: `GROUPS 1 PRECEDING`
    /// with no ORDER BY fails with 42P20.
    pub(crate) fn check_window_frame(
        &mut self,
        frame: &FrameClause,
        order_by: &[&Expr],
        context: &dyn ColumnTypes,
    ) -> Result<()> {
        let has_offset = frame.offsets().next().is_some();
        match (frame.mode, order_by) {
            (FrameMode::Range, [key]) if has_offset => {
                let parse = self.parse_state(context);
                parse.ordering_family_of_type(parse.expr_type(key)?)?;
                Ok(())
            }
            (FrameMode::Range, _) if has_offset => Err(Report::new(
                errcodes::ERRCODE_WINDOWING_ERROR,
                "RANGE with offset PRECEDING/FOLLOWING requires exactly one ORDER BY column",
            )
            .into()),
            (FrameMode::Groups, []) => Err(Report::new(
                errcodes::ERRCODE_WINDOWING_ERROR,
                "GROUPS mode requires an ORDER BY clause",
            )
            .into()),
            _ => Ok(()),
        }
    }

    /// Casts an offset of a frame, as `transformFrameOffset` does, and refuses a column in it.
    pub(crate) fn window_frame_offset(
        &mut self,
        offset: &mut Expr,
        mode: FrameMode,
        order_by: &[&Expr],
        context: &dyn ColumnTypes,
    ) -> Result<()> {
        let mut parse = self.parse_state(context);
        let range_family = match (mode, order_by) {
            (FrameMode::Range, [key]) => {
                Some(parse.ordering_family_of_type(parse.expr_type(key)?)?)
            }
            _ => None,
        };
        *offset = parse.transform_frame_offset(mode, range_family, std::mem::take(offset))?;
        // Port of `checkExprIsVarFree`. Example: `ROWS a PRECEDING` fails.
        if contain_vars_of_level(context, offset) {
            let clause = match mode {
                FrameMode::Rows => "ROWS",
                FrameMode::Range => "RANGE",
                FrameMode::Groups => "GROUPS",
            };
            return Err(Report::new(
                errcodes::ERRCODE_INVALID_COLUMN_REFERENCE,
                format!("argument of {clause} must not contain variables"),
            )
            .into());
        }
        parse.assign_expr_collations(offset)
    }
}

impl TyperState {
    /// Finds the in_range function for an ORDER BY key and an offset of these types. Example:
    /// `in_range(date, date, interval, bool, bool)` for a date key. It must exist, because the
    /// cast of the offset already picked it. PostgreSQL keeps it in
    /// WindowClause.startInRangeFunc.
    pub(crate) fn in_range_function(&self, key: Oid, offset: Oid) -> Result<Oid> {
        let (rangeopfamily, rangeopcintype) = self.ordering_family_of_type(key)?;
        Ok(self
            .catalog
            .amproc(rangeopfamily, rangeopcintype, offset, BTINRANGE_PROC)
            .expect("the cast of the offset picked a type that has an in_range function"))
    }

    /// Which operator family sorts this type, and with which input type. Same answer for ASC and
    /// DESC, because `<` and `>` are in one family.
    fn ordering_family_of_type(&self, restype: Oid) -> Result<(Oid, Oid)> {
        let sortop = self
            .get_sort_group_operators(restype, true, false, false)?
            .lt_opr;
        let (family, input_type, _strategy) = get_ordering_op_properties(sortop)
            .unwrap_or_else(|| panic!("operator {sortop} is not a valid ordering operator"));
        Ok((family, input_type))
    }
}

impl ParseState<'_> {
    /// Port of `transformFrameOffset`: casts one offset. `range_family` comes from the ORDER BY
    /// key and is only for RANGE.
    fn transform_frame_offset(
        &mut self,
        mode: FrameMode,
        range_family: Option<(Oid, Oid)>,
        node: Expr,
    ) -> Result<Expr> {
        match mode {
            // An int8, as for LIMIT.
            FrameMode::Rows => self.coerce_to_specific_type(node, INT8OID, "ROWS"),
            FrameMode::Groups => self.coerce_to_specific_type(node, INT8OID, "GROUPS"),
            FrameMode::Range => {
                let (rangeopfamily, rangeopcintype) =
                    range_family.expect("a RANGE frame with an offset has its ORDER BY key");
                let node_type = self.expr_type(&node)?;
                // There can be more than one in_range function. Take the one for the offset's
                // type. If the offset has no type yet, as in `RANGE '1' PRECEDING`, take the one
                // for the key's type.
                let preferred_type = if node_type != UNKNOWNOID {
                    node_type
                } else {
                    rangeopcintype
                };
                let candidates: Vec<Oid> = PG_AMPROC
                    .iter()
                    .filter(|row| {
                        row.amprocfamily == rangeopfamily
                            && row.amproclefttype == rangeopcintype
                            && row.amprocnum == BTINRANGE_PROC
                    })
                    .map(|row| row.amprocrighttype)
                    .collect();
                let mut nmatches = 0;
                let mut selected_type = INVALID_OID;
                for right_type in &candidates {
                    // The offset cannot be cast to this type.
                    if !self.can_coerce_type(
                        &[node_type],
                        &[*right_type],
                        CoercionContext::Implicit,
                    )? {
                        continue;
                    }
                    nmatches += 1;
                    if selected_type != preferred_type {
                        selected_type = *right_type;
                    }
                }
                let column_type = format_type_be(self, rangeopcintype)?;
                if candidates.is_empty() {
                    return Err(Report::unsupported(format!(
                        "RANGE with offset PRECEDING/FOLLOWING is not supported for column type {column_type}"
                    )).into());
                }
                if nmatches == 0 {
                    return Err(Report::unsupported(format!(
                        "RANGE with offset PRECEDING/FOLLOWING is not supported for column type {column_type} and offset type {}",
                        format_type_be(self, node_type)?
                    ))
                    .hint("Cast the offset value to an appropriate type.").into());
                }
                if nmatches != 1 && selected_type != preferred_type {
                    return Err(Report::unsupported(format!(
                        "RANGE with offset PRECEDING/FOLLOWING has multiple interpretations for column type {column_type} and offset type {}",
                        format_type_be(self, node_type)?
                    ))
                    .hint("Cast the offset value to the exact intended type.").into());
                }
                self.coerce_to_specific_type(node, selected_type, "RANGE")
            }
        }
    }
}
