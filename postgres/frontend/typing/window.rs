// Translated from PostgreSQL 18.4, src/backend/parser/parse_clause.c and src/backend/utils/cache/lsyscache.c. See licenses/postgres-license.md.

//! The checks of `transformWindowDefinitions` and `transformFrameOffset`. Core does the binding.
//! The code here only says no to bad windows and casts the offsets.

use turso_ast::typed::WindowDefinition;
use turso_ast::{ColumnTypes, Expr, FrameClause, FrameMode};
use turso_pg_catalog::errcodes;

use crate::functions::error::Report;
use crate::functions::lsyscache::{
    format_type_be, BTINRANGE_PROC, BTREE_AM_OID, BT_GREATER_STRATEGY_NUMBER,
    BT_LESS_STRATEGY_NUMBER, INT8OID, UNKNOWNOID,
};
use crate::functions::INVALID_OID;
use crate::typing::catalog::Oid;
use crate::typing::coerce::CoercionContext;
use crate::typing::typer::{ParseState, StatementTyperState, TyperState};
use turso_core::Result;

impl StatementTyperState {
    /// Checks a window that builds on another window, as `transformWindowDefinitions` does.
    /// Example: `OVER (w ORDER BY b)` fails when w already has an ORDER BY.
    pub(crate) fn window_definition(&self, definition: &WindowDefinition<'_>) -> Result<()> {
        if let Some((name, true)) = definition.name {
            return Err(Report::new(
                errcodes::ERRCODE_WINDOWING_ERROR,
                format!("window \"{name}\" is already defined"),
            )
            .into());
        }
        let Some(base) = definition.base else {
            return Ok(());
        };
        let Some(parts) = base.parts else {
            return Err(Report::new(
                errcodes::ERRCODE_UNDEFINED_OBJECT,
                format!("window \"{}\" does not exist", base.name),
            )
            .into());
        };
        let Some(own) = definition.own else {
            // A plain `OVER w` can use everything from w, also its frame.
            return Ok(());
        };
        if !own.partition_by.is_empty() {
            return Err(Report::new(
                errcodes::ERRCODE_WINDOWING_ERROR,
                format!(
                    "cannot override PARTITION BY clause of window \"{}\"",
                    base.name
                ),
            )
            .into());
        }
        if !own.order_by.is_empty() && parts.order_by {
            return Err(Report::new(
                errcodes::ERRCODE_WINDOWING_ERROR,
                format!(
                    "cannot override ORDER BY clause of window \"{}\"",
                    base.name
                ),
            )
            .into());
        }
        if parts.frame {
            let error = Report::new(
                errcodes::ERRCODE_WINDOWING_ERROR,
                format!(
                    "cannot copy window \"{}\" because it has a frame clause",
                    base.name
                ),
            );
            // Only `OVER (w)` gets the hint, because there the user can just drop the
            // parentheses.
            if definition.name.is_some() || !own.order_by.is_empty() || own.frame_clause.is_some() {
                return Err(error.into());
            }
            return Err(error
                .hint("Omit the parentheses in this OVER clause.")
                .into());
        }
        Ok(())
    }

    /// Checks a frame and casts its offsets, as `transformWindowDefinitions` and
    /// `transformFrameOffset` do. Example: `GROUPS 1 PRECEDING` with no ORDER BY fails with
    /// 42P20.
    /// FIXME(pg-window): when a frame has two mistakes, we can report the other one. In `ROWS
    /// BETWEEN a PRECEDING AND true FOLLOWING`, PostgreSQL complains about the column a and we
    /// complain about true. We cannot tell here if a belongs to this query or to an outer one, so
    /// core checks that later (`check_row_count_column`).
    pub(crate) fn window_frame(
        &mut self,
        frame: &mut FrameClause,
        order_by: &[&Expr],
        context: &dyn ColumnTypes,
    ) -> Result<()> {
        let mut parse = self.parse_state(context);
        let mut range_family = None;
        if frame.mode == FrameMode::Range && frame.offsets().next().is_some() {
            let [key] = order_by else {
                return Err(Report::new(
                    errcodes::ERRCODE_WINDOWING_ERROR,
                    "RANGE with offset PRECEDING/FOLLOWING requires exactly one ORDER BY column",
                )
                .into());
            };
            range_family = Some(parse.ordering_family_of_type(parse.expr_type(key)?)?);
        }
        if frame.mode == FrameMode::Groups && order_by.is_empty() {
            return Err(Report::new(
                errcodes::ERRCODE_WINDOWING_ERROR,
                "GROUPS mode requires an ORDER BY clause",
            )
            .into());
        }
        let mode = frame.mode;
        for offset in frame.offsets_mut() {
            let node = std::mem::take(offset);
            *offset = parse.transform_frame_offset(mode, range_family, node)?;
            parse.assign_expr_collations(offset)?;
        }
        Ok(())
    }
}

impl TyperState {
    /// Finds the in_range function for an ORDER BY key and an offset of these types. Example:
    /// `in_range(date, date, interval, bool, bool)` for a date key. It must exist, because the
    /// cast of the offset already picked it. PostgreSQL keeps it in
    /// WindowClause.startInRangeFunc.
    pub(crate) fn in_range_function(&self, key: Oid, offset: Oid) -> Result<Oid> {
        let (rangeopfamily, rangeopcintype) = self.ordering_family_of_type(key)?;
        self.catalog
            .amproc(rangeopfamily, rangeopcintype, offset, BTINRANGE_PROC)
            .ok_or_else(|| {
                Report::internal(format!(
                    "no in_range function of family {rangeopfamily} for types {rangeopcintype} and {offset}"
                ))
                .into()
            })
    }

    /// Which operator family sorts this type, and with which input type
    /// (`get_ordering_op_properties`). Same answer for ASC and DESC, because `<` and `>` are in
    /// one family.
    fn ordering_family_of_type(&self, restype: Oid) -> Result<(Oid, Oid)> {
        let sortop = self
            .get_sort_group_operators(restype, true, false, false)?
            .lt_opr;
        // If there are more, take the one with the smallest family oid. PostgreSQL reads its
        // index in that order.
        self.catalog
            .amops_of_operator(sortop)
            .into_iter()
            .find(|amop| {
                amop.amopmethod == BTREE_AM_OID
                    && matches!(
                        amop.amopstrategy,
                        BT_LESS_STRATEGY_NUMBER | BT_GREATER_STRATEGY_NUMBER
                    )
                    && amop.amoplefttype == amop.amoprighttype
            })
            .map(|amop| (amop.amopfamily, amop.amoplefttype))
            .ok_or_else(|| {
                Report::internal(format!(
                    "operator {sortop} is not a valid ordering operator"
                ))
                .into()
            })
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
                let candidates = self.catalog.amprocs_of_left_type(
                    rangeopfamily,
                    rangeopcintype,
                    BTINRANGE_PROC,
                );
                let mut nmatches = 0;
                let mut selected_type = INVALID_OID;
                for (right_type, _function) in &candidates {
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
