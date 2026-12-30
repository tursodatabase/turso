use super::*;
use crate::translate::main_loop::emit_in_values_index;
use compact_str::CompactString;

/// Core implementation of IN expression logic that can be used in both conditional and expression contexts.
/// This follows SQLite's approach where a single core function handles all InList cases.
///
/// This is extracted from the original conditional implementation to be reusable.
/// The logic exactly matches the original conditional InList implementation.
///
/// An IN expression has one of the following formats:
///  ```sql
///      x IN (y1, y2,...,yN)
///      x IN (subquery) (Not yet implemented)
///  ```
/// The result of an IN operator is one of TRUE, FALSE, or NULL.  A NULL result
/// means that it cannot be determined if the LHS is contained in the RHS due
/// to the presence of NULL values.
///
/// A long list of constants is written to a temporary index, see [in_list_uses_index]. For other
/// lists, the algorithm is:
/// 1. Set the null-flag to false
/// 2. For each row in the RHS:
///     - Compare LHS and RHS
///     - If LHS matches RHS, returns TRUE
///     - If the comparison results in NULL, set the null-flag to true
/// 3. If the null-flag is true, return NULL
/// 4. Return FALSE
///
/// A "NOT IN" operator is computed by first computing the equivalent IN
/// operator, then interchanging the TRUE and FALSE results.
/// Compute the affinity for an IN expression.
/// For `x IN (y1, y2, ..., yN)`, the affinity is determined by the LHS expression `x`.
/// This follows SQLite's `exprINAffinity()` function.
fn in_expr_affinity(lhs: &ast::Expr, metadata: &impl ExprProperties) -> Affinity {
    // For parenthesized expressions (vectors), we take the first element's affinity
    // since scalar IN comparisons only use the first element
    match lhs {
        Expr::Parenthesized(exprs) if !exprs.is_empty() => get_expr_affinity(&exprs[0], metadata),
        _ => get_expr_affinity(lhs, metadata),
    }
}

#[instrument(skip(program, referenced_tables, resolver), level = Level::DEBUG)]
pub(super) fn translate_in_list(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    lhs: &ast::Expr,
    rhs: &[Box<ast::Expr>],
    condition_metadata: ConditionMetadata,
    // dest if null should be in ConditionMetadata
    resolver: &Resolver,
) -> Result<()> {
    if in_list_uses_index(program, referenced_tables, lhs, rhs, resolver) {
        return translate_in_list_with_index(
            program,
            referenced_tables,
            lhs,
            rhs,
            condition_metadata,
            resolver,
        );
    }
    let lhs_arity = expr_vector_size(lhs)?;
    let lhs_reg = program.alloc_registers(lhs_arity);
    translate_row_value(
        program,
        referenced_tables,
        lhs,
        lhs_arity,
        lhs_reg,
        resolver,
    )?;
    let mut check_null_reg = 0;
    let mut check_null_in_row_values_reg = 0;
    let label_ok = program.allocate_label();
    let false_null_jump_targets_differ =
        condition_metadata.jump_target_when_false != condition_metadata.jump_target_when_null;

    // Compute the affinity for the IN comparison based on the LHS expression
    // This follows SQLite's exprINAffinity() approach
    let metadata = ExprContext::new(referenced_tables, resolver);
    let affinity = in_expr_affinity(lhs, &metadata);
    let cmp_flags = CmpInsFlags::default().with_affinity(affinity);
    let collation = in_list_collation(lhs, rhs, &metadata)?;

    if lhs_arity == 1 && false_null_jump_targets_differ {
        check_null_reg = program.alloc_register();
        program.emit_insn(Insn::BitAnd {
            lhs: lhs_reg,
            rhs: lhs_reg,
            dest: check_null_reg,
        });
    } else if lhs_arity > 1 {
        // Checking for NULL values in LHS so we can resolve to NULL early if found.
        // We can only early-jump if the expression can treat FALSE and NULL values the same.
        if !false_null_jump_targets_differ {
            for j in 0..lhs_arity {
                program.emit_insn(Insn::IsNull {
                    reg: lhs_reg + j,
                    target_pc: condition_metadata.jump_target_when_null,
                });
            }
        } else {
            check_null_in_row_values_reg = program.alloc_register();
            program.emit_insn(Insn::Integer {
                dest: check_null_in_row_values_reg,
                value: 0,
            });
        }
    }

    // Each value takes at least two instructions: the value and its comparison.
    program.reserve_insns(rhs.len() * 2);
    for (i, expr) in rhs.iter().enumerate() {
        let last_condition = i == rhs.len() - 1;
        let rhs_reg = program.alloc_registers(lhs_arity);
        translate_row_value(
            program,
            referenced_tables,
            expr,
            lhs_arity,
            rhs_reg,
            resolver,
        )?;

        if lhs_arity == 1 {
            // Scalar comparison path
            if check_null_reg != 0 && expr.can_be_null() {
                program.emit_insn(Insn::BitAnd {
                    lhs: check_null_reg,
                    rhs: rhs_reg,
                    dest: check_null_reg,
                });
            }

            if !last_condition || false_null_jump_targets_differ {
                if lhs_reg != rhs_reg {
                    program.emit_insn(Insn::Eq {
                        lhs: lhs_reg,
                        rhs: rhs_reg,
                        target_pc: label_ok,
                        flags: cmp_flags,
                        collation: collation.clone(),
                    });
                } else {
                    program.emit_insn(Insn::NotNull {
                        reg: lhs_reg,
                        target_pc: label_ok,
                    });
                }
            } else if lhs_reg != rhs_reg {
                program.emit_insn(Insn::Ne {
                    lhs: lhs_reg,
                    rhs: rhs_reg,
                    target_pc: condition_metadata.jump_target_when_false,
                    flags: cmp_flags.jump_if_null(),
                    collation: collation.clone(),
                });
            } else {
                program.emit_insn(Insn::IsNull {
                    reg: lhs_reg,
                    target_pc: condition_metadata.jump_target_when_false,
                });
            }
        } else {
            // Row-valued comparison path: compare each component
            if !last_condition || false_null_jump_targets_differ {
                // If all components match, jump to label_ok; otherwise skip to next RHS item
                let skip_label = program.allocate_label();

                // Check for unequal values and skip if one is found.
                for j in 0..lhs_arity {
                    let (aff, collation) =
                        row_component_affinity_collation(lhs, expr, j, &metadata)?;
                    let flags = CmpInsFlags::default().with_affinity(aff);
                    program.emit_insn(Insn::Ne {
                        lhs: lhs_reg + j,
                        rhs: rhs_reg + j,
                        target_pc: skip_label,
                        flags,
                        collation,
                    });
                }

                // Checking for null values after fully confirming there are no inequalities.
                // The goal is to avoid prematurely resolving the result to NULL when inequalities are
                // found when comparing row-values component-by-component. E.g. (NULL,1) IN ((2,2)) resolves
                // to FALSE but (NULL,2) IN ((2,2)) resolves to NULL.
                let set_null_flag_label = program.allocate_label();
                let null_target_label = if false_null_jump_targets_differ {
                    set_null_flag_label
                } else {
                    // skip setting the null flag when nulls are treated the same way as falses
                    skip_label
                };
                for j in 0..lhs_arity {
                    // keep this explicit so NULL checks are not unnecessarily emitted
                    if false_null_jump_targets_differ {
                        program.emit_insn(Insn::IsNull {
                            reg: lhs_reg + j,
                            target_pc: null_target_label,
                        })
                    }
                    program.emit_insn(Insn::IsNull {
                        reg: rhs_reg + j,
                        target_pc: null_target_label,
                    });
                }
                program.emit_insn(Insn::Goto {
                    target_pc: label_ok,
                });

                if check_null_in_row_values_reg != 0 {
                    program.preassign_label_to_next_insn(set_null_flag_label);
                    program.emit_insn(Insn::Integer {
                        value: 1,
                        dest: check_null_in_row_values_reg,
                    });
                }

                program.preassign_label_to_next_insn(skip_label);
            } else {
                // Last condition, simple case: jump to false if any component doesn't match
                for j in 0..lhs_arity {
                    let (aff, collation) =
                        row_component_affinity_collation(lhs, expr, j, &metadata)?;
                    let flags = CmpInsFlags::default().with_affinity(aff).jump_if_null();
                    program.emit_insn(Insn::Ne {
                        lhs: lhs_reg + j,
                        rhs: rhs_reg + j,
                        target_pc: condition_metadata.jump_target_when_false,
                        flags,
                        collation,
                    });
                }
            }
        }
    }
    if check_null_reg != 0 {
        program.emit_insn(Insn::IsNull {
            reg: check_null_reg,
            target_pc: condition_metadata.jump_target_when_null,
        });
        program.emit_insn(Insn::Goto {
            target_pc: condition_metadata.jump_target_when_false,
        });
    }

    if check_null_in_row_values_reg != 0 {
        program.emit_insn(Insn::If {
            reg: check_null_in_row_values_reg,
            target_pc: condition_metadata.jump_target_when_null,
            jump_if_null: false,
        });
        program.emit_insn(Insn::Goto {
            target_pc: condition_metadata.jump_target_when_false,
        });
    }

    // we don't know exactly what instruction will came next and it's important to chain label to the execution flow rather then exact next instruction
    // for example, next instruction can be register assignment, which can be moved by optimized to the constant section
    // in this case, label_ok must be changed accordingly and be re-binded to another instruction followed the current translation unit after constants reording
    program.preassign_label_to_next_insn(label_ok);

    // by default if IN expression is true we just continue to the next instruction
    if condition_metadata.jump_if_condition_is_true {
        program.emit_insn(Insn::Goto {
            target_pc: condition_metadata.jump_target_when_true,
        });
    }
    // todo: deallocate check_null_reg

    Ok(())
}

/// Whether the test `lhs IN (rhs)` searches a temporary index with the values of the list.
fn in_list_uses_index(
    program: &ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    lhs: &ast::Expr,
    rhs: &[Box<ast::Expr>],
    resolver: &Resolver,
) -> bool {
    let Some(tables) = referenced_tables else {
        return false;
    };
    // SQLite makes an index for three values or more. Here, the comparisons are faster for a short
    // list, and for a few rows. A scan usually tests many rows. Then the index is not slower for 30
    // values, also if each row matches. A search usually finds fewer rows. For 100 values, the index
    // is faster if the program tests about 60 rows.
    let min_values = if tables.scans_a_table() { 30 } else { 100 };
    rhs.len() >= min_values
        && !tables
            .joined_tables()
            .iter()
            .all(|table| table.op.affects_max_1_row())
        // The code of a schema condition runs for each row that a statement inserts. This is often
        // one row.
        && !program.constants_in_place()
        && expr_vector_size(lhs).is_ok_and(|size| size == 1)
        && rhs.iter().all(|value| value.is_constant(resolver))
}

/// Translates `lhs IN (rhs)` for a long list of constants. As in SQLite, the first test writes the
/// list to a temporary index, and then each test is a search.
fn translate_in_list_with_index(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    lhs: &ast::Expr,
    rhs: &[Box<ast::Expr>],
    condition_metadata: ConditionMetadata,
    resolver: &Resolver,
) -> Result<()> {
    let context = ExprContext::new(referenced_tables, resolver);
    let affinity = match in_expr_affinity(lhs, &context) {
        // As in SQLite, because REAL rounds a large integer of the list.
        Affinity::Real => Affinity::Numeric,
        affinity => affinity,
    };
    let cursor_id = emit_in_values_index(
        program,
        referenced_tables,
        rhs.iter().map(|value| value.as_ref()),
        affinity,
        in_list_collation(lhs, rhs, &context)?,
        true,
        resolver,
    )?;
    emit_in_test(
        program,
        referenced_tables,
        lhs,
        false,
        &InRows {
            cursor_id,
            affinities: affinity.aff_mask().encode_utf8(&mut [0; 4]),
            tests: &[],
            can_have_null: rhs.iter().any(|value| value.can_be_null()),
        },
        condition_metadata,
        resolver,
    )
}

/// The values on the right side of an IN, in a B-tree that the test searches.
struct InRows<'e> {
    /// The cursor of an index that starts with the values, or of a table that has them as its rowid.
    cursor_id: CursorID,
    /// The affinity of the comparison with each column.
    affinities: &'e str,
    /// The comparison of the typer with each column. Empty without a typer.
    tests: &'e [ast::InSubqueryColumnTest],
    /// Whether one of the values can be NULL.
    can_have_null: bool,
}

/// Translates `lhs IN (SELECT ...)` or `lhs NOT IN (SELECT ...)` as jumps. The rows of the subquery
/// are in an index, or they are the rowids of a table.
#[inline(never)]
pub(super) fn translate_in_subquery(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    expr: &ast::Expr,
    condition_metadata: ConditionMetadata,
    resolver: &Resolver,
) -> Result<()> {
    let ast::Expr::SubqueryResult {
        lhs: Some(lhs),
        not_in,
        query_type:
            SubqueryType::In {
                cursor_id,
                affinity_str,
                tests,
                scan: false,
            },
        subquery_id: _subquery_id,
    } = expr
    else {
        unreachable!("the caller has an IN subquery that a search can test");
    };
    let rows = InRows {
        cursor_id: *cursor_id,
        affinities: affinity_str,
        tests,
        can_have_null: program.btree_table_from_cursor(*cursor_id).is_none(),
    };
    emit_in_test(
        program,
        referenced_tables,
        lhs,
        *not_in,
        &rows,
        condition_metadata,
        resolver,
    )
}

/// Tests as jumps if `lhs` is IN `rows`, or NOT IN `rows`.
///
/// As in SQLite's sqlite3ExprCodeIN(), the test is one search. The program looks for a NULL only if
/// NULL and "not found" have different jump targets. In `WHERE a IN (SELECT ...)`, they have the same
/// target.
///
/// The test does not use Rewind, because Rewind also clears the Bloom filter of the cursor.
fn emit_in_test(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    lhs: &ast::Expr,
    not_in: bool,
    rows: &InRows,
    condition_metadata: ConditionMetadata,
    resolver: &Resolver,
) -> Result<()> {
    let cursor_id = rows.cursor_id;
    let ConditionMetadata {
        jump_if_condition_is_true,
        jump_target_when_true: is_true,
        jump_target_when_false: is_false,
        jump_target_when_null: is_null,
    } = condition_metadata;
    let (found, not_found) = if not_in {
        (is_false, is_true)
    } else {
        (is_true, is_false)
    };

    if !rows.tests.is_empty() {
        // A typed dialect does not compute the left side when the subquery has no row.
        // Example: `1 / a IN (SELECT 1 WHERE false)` is false when `a` is 0.
        program.emit_insn(Insn::Last {
            cursor_id,
            pc_if_empty: not_found,
        });
    }
    let lhs_columns = in_operand_columns(lhs)?;
    let num_regs = lhs_columns.len();
    let lhs_reg = program.alloc_registers(num_regs);
    for (i, column) in lhs_columns.iter().enumerate() {
        translate_expr(program, referenced_tables, column, lhs_reg + i, resolver)?;
    }

    // Where the program continues if no row is equal to the left side.
    let is_missing = if is_null != not_found && (rows.can_have_null || num_regs > 1) {
        program.allocate_label()
    } else {
        not_found
    };
    // These NULL tests are necessary for a NOT NULL column too, because NullRow makes each column
    // of a table NULL.
    if is_null != not_found && num_regs == 1 {
        let search = program.allocate_label();
        program.emit_insn(Insn::NotNull {
            reg: lhs_reg,
            target_pc: search,
        });
        // `NULL IN (SELECT ...)` is false when the subquery has no row.
        program.emit_insn(Insn::Last {
            cursor_id,
            pc_if_empty: not_found,
        });
        program.emit_insn(Insn::Goto { target_pc: is_null });
        program.preassign_label_to_next_insn(search);
    } else {
        for reg in lhs_reg..lhs_reg + num_regs {
            program.emit_insn(Insn::IsNull {
                reg,
                target_pc: is_missing,
            });
        }
    }

    // After the search, a test that is true continues with the next instruction.
    if program.btree_table_from_cursor(cursor_id).is_some() {
        // SeekRowid also converts the left side for the comparison.
        let no_rowid = if not_in {
            program.allocate_label()
        } else {
            not_found
        };
        program.emit_insn(Insn::SeekRowid {
            cursor_id,
            src_reg: lhs_reg,
            target_pc: no_rowid,
        });
        if not_in {
            program.emit_insn(Insn::Goto { target_pc: found });
            program.preassign_label_to_next_insn(no_rowid);
        }
    } else {
        let converts_lhs = !rows
            .affinities
            .chars()
            .zip(&lhs_columns)
            .all(|(affinity, column)| {
                Affinity::from_char(affinity).expr_needs_no_affinity_change(column)
            });
        if converts_lhs {
            program.emit_insn(Insn::Affinity {
                start_reg: lhs_reg,
                count: std::num::NonZeroUsize::new(num_regs)
                    .expect("the left side of an IN has a column"),
                affinities: CompactString::from(rows.affinities),
            });
        }
        if program.in_rows_have_bloom_filter(cursor_id) {
            program.emit_insn(Insn::Filter {
                cursor_id,
                target_pc: is_missing,
                key_reg: lhs_reg,
                num_keys: num_regs,
            });
        }
        if not_in || is_missing != not_found {
            program.emit_insn(Insn::Found {
                cursor_id,
                target_pc: found,
                record_reg: lhs_reg,
                num_regs,
            });
        } else {
            program.emit_insn(Insn::NotFound {
                cursor_id,
                target_pc: not_found,
                record_reg: lhs_reg,
                num_regs,
            });
        }
        if is_missing != not_found {
            program.preassign_label_to_next_insn(is_missing);
            if num_regs == 1 {
                emit_jump_if_in_row_is_null(program, cursor_id, is_null);
            } else {
                emit_jump_if_in_row_can_be_equal(
                    program,
                    referenced_tables,
                    &lhs_columns,
                    lhs_reg,
                    rows,
                    is_null,
                    resolver,
                )?;
            }
            if !not_in {
                program.emit_insn(Insn::Goto {
                    target_pc: not_found,
                });
                return Ok(());
            }
        }
    }
    if jump_if_condition_is_true {
        program.emit_insn(Insn::Goto { target_pc: is_true });
    }
    Ok(())
}

/// Jumps to `is_null` if one of the values of an IN is NULL. The values have one column.
fn emit_jump_if_in_row_is_null(
    program: &mut ProgramBuilder,
    cursor_id: CursorID,
    is_null: BranchOffset,
) {
    let null_reg = program.alloc_register();
    if !program.in_rows_are_constant(cursor_id) {
        program.emit_null(null_reg, None);
        program.emit_insn(Insn::Found {
            cursor_id,
            target_pc: is_null,
            record_reg: null_reg,
            num_regs: 1,
        });
        return;
    }
    // As in SQLite's sqlite3SetHasNullFlag(), the program looks for a NULL one time. The register
    // stays NULL if there is one.
    let is_known = program.allocate_label();
    program.emit_insn(Insn::Once {
        target_pc_when_reentered: is_known,
    });
    program.emit_null(null_reg, None);
    program.emit_insn(Insn::Found {
        cursor_id,
        target_pc: is_known,
        record_reg: null_reg,
        num_regs: 1,
    });
    program.emit_int(0, null_reg);
    program.preassign_label_to_next_insn(is_known);
    program.emit_insn(Insn::IsNull {
        reg: null_reg,
        target_pc: is_null,
    });
}

/// Jumps to `is_null` if one of `rows` is equal to the left side in each column that is not NULL on
/// one of the sides. The rows have more than one column.
fn emit_jump_if_in_row_can_be_equal(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    lhs_columns: &[&ast::Expr],
    lhs_reg: usize,
    rows: &InRows,
    is_null: BranchOffset,
    resolver: &Resolver,
) -> Result<()> {
    let cursor_id = rows.cursor_id;
    let [compare_row, next_row, no_more_rows] = std::array::from_fn(|_| program.allocate_label());
    program.emit_insn(Insn::Last {
        cursor_id,
        pc_if_empty: no_more_rows,
    });
    program.preassign_label_to_next_insn(compare_row);
    let column_reg = program.alloc_register();
    for (i, (affinity, lhs)) in rows.affinities.chars().zip(lhs_columns).enumerate() {
        program.emit_insn(Insn::Column {
            cursor_id,
            column: i,
            dest: column_reg,
            default: None,
        });
        // Like SQLite, this compares with the collation of the left side alone.
        // A typed IN compares with the collation of the index column. The search uses the same
        // collation, so both find the same values equal.
        let collation = if rows.tests.is_empty() {
            ExprContext::new(referenced_tables, resolver).expr_collation(lhs)?
        } else {
            let Some(crate::CursorType::BTreeIndex(index)) = program.get_cursor_type(cursor_id)
            else {
                unreachable!("a typed IN subquery writes its rows to an index");
            };
            index.columns[i].collation.clone()
        };
        // Ne does not jump if one of the values is NULL.
        program.emit_insn(Insn::Ne {
            lhs: lhs_reg + i,
            rhs: column_reg,
            target_pc: next_row,
            flags: CmpInsFlags::default().with_affinity(Affinity::from_char(affinity)),
            collation,
        });
    }
    program.emit_insn(Insn::Goto { target_pc: is_null });
    program.preassign_label_to_next_insn(next_row);
    program.emit_insn(Insn::Prev {
        cursor_id,
        pc_if_prev: compare_row,
        fullscan: false,
        is_index: false,
    });
    program.preassign_label_to_next_insn(no_more_rows);
    Ok(())
}

/// Sets `dest_reg` to 1 when the schema condition `expr` is true, and to 0
/// when it is false or NULL. As in SQLite, the condition is coded as jumps, so
/// an AND or OR does not run an operand that cannot change its result.
pub(crate) fn emit_schema_condition_flag(
    program: &mut ProgramBuilder,
    referenced_tables: &TableReferences,
    expr: &ast::Expr,
    dest_reg: usize,
    resolver: &Resolver,
) -> Result<()> {
    let is_true = program.allocate_label();
    let is_false = program.allocate_label();
    program.emit_int(0, dest_reg);
    translate_schema_condition_expr(
        program,
        referenced_tables,
        expr,
        ConditionMetadata {
            jump_if_condition_is_true: false,
            jump_target_when_true: is_true,
            jump_target_when_false: is_false,
            jump_target_when_null: is_false,
        },
        resolver,
    )?;
    program.preassign_label_to_next_insn(is_true);
    program.emit_int(1, dest_reg);
    program.preassign_label_to_next_insn(is_false);
    Ok(())
}

/// Translates the CHECK constraint `expr` as jumps: to `passed_label` when
/// it is true or NULL, and to the next instruction when it is false. As in
/// SQLite's sqlite3ExprIfTrue() with SQLITE_JUMPIFNULL, an AND, OR or NOT is
/// coded as jumps, so an operand that cannot change the result does not run.
pub(crate) fn translate_check_constraint_jumps(
    program: &mut ProgramBuilder,
    referenced_tables: &TableReferences,
    expr: &ast::Expr,
    passed_label: BranchOffset,
    resolver: &Resolver,
) -> Result<()> {
    let failed = program.allocate_label();
    translate_schema_condition_expr(
        program,
        referenced_tables,
        expr,
        ConditionMetadata {
            jump_if_condition_is_true: true,
            jump_target_when_true: passed_label,
            jump_target_when_false: failed,
            jump_target_when_null: passed_label,
        },
        resolver,
    )?;
    program.preassign_label_to_next_insn(failed);
    Ok(())
}

/// Translates a CHECK constraint or the WHERE clause of a partial index as a
/// condition, as [translate_condition()] does, but keeps all of its code
/// in place. No constant part moves to the init section, because there it runs
/// even when the AND or OR around it skips it. A date() call that reads the
/// clock fails when it runs in a schema expression.
fn translate_schema_condition_expr(
    program: &mut ProgramBuilder,
    referenced_tables: &TableReferences,
    expr: &ast::Expr,
    condition_metadata: ConditionMetadata,
    resolver: &Resolver,
) -> Result<()> {
    let next_span_idx = program.constants_in_place_start();
    translate_condition(
        program,
        referenced_tables,
        expr,
        ConditionKind::Clause,
        condition_metadata,
        resolver,
    )?;
    program.constant_spans_invalidate_after(next_span_idx);
    Ok(())
}

/// Which operands of AND and OR a condition skips in a dialect with
/// [crate::dialect::ValueFacts::and_or_stop_only_at_deciding_operand].
// FIXME(pg-canonicalize-qual): PostgreSQL's planner makes a clause into a list of terms
// (canonicalize_qual and make_ands_implicit), and a NULL ends the clause only between these terms.
// Such a list replaces this enum. Then `(x AND 10 / a > 1) OR y` fails if x is NULL and a is 0, and
// `DO UPDATE ... WHERE x AND 10 / a > 1` does not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ConditionKind {
    /// A WHERE, ON or HAVING clause, or a CHECK. The jumps skip each operand that cannot change
    /// what the clause does with the row. So they also skip an operand after a NULL, as PostgreSQL
    /// does for the terms of the top-level AND. For other operands, a statement that fails in
    /// PostgreSQL can give a result here.
    Clause,
    /// Any other condition, for example of CASE or FILTER, or the operand of a truth test. The
    /// jumps skip an operand only if the operand before it decides the result.
    Operand,
}

/// Jumps to `not_true` when `condition` is false or NULL, and continues with the next instruction
/// when it is true.
///
/// As in SQLite's sqlite3ExprIfFalse(), comparisons jump directly, and an AND or OR does not run an
/// operand that cannot change the result.
///
/// Returns the operand that `condition` always computes, see [translate_condition()].
pub(crate) fn translate_jump_if_not_true<'e>(
    program: &mut ProgramBuilder,
    referenced_tables: Option<&TableReferences>,
    condition: &'e ast::Expr,
    kind: ConditionKind,
    not_true: BranchOffset,
    resolver: &Resolver,
) -> Result<Option<ComputedOperand<'e>>> {
    let is_true = program.allocate_label();
    let operand = translate_condition(
        program,
        referenced_tables.unwrap_or(&TableReferences::new_empty()),
        condition,
        kind,
        ConditionMetadata {
            jump_if_condition_is_true: false,
            jump_target_when_true: is_true,
            jump_target_when_false: not_true,
            jump_target_when_null: not_true,
        },
        resolver,
    )?;
    program.preassign_label_to_next_insn(is_true);
    Ok(operand)
}

/// Jumps to `not_true` at the first of `terms` that is false or NULL, and continues with the next
/// instruction when all terms are true. `terms` are terms of the top-level AND of a clause.
pub(in crate::translate) fn translate_jump_if_not_all_true<'e>(
    program: &mut ProgramBuilder,
    referenced_tables: &TableReferences,
    terms: impl IntoIterator<Item = &'e ast::Expr>,
    not_true: BranchOffset,
    resolver: &Resolver,
) -> Result<()> {
    translate_terms(
        terms,
        |term| term,
        resolver,
        |term, resolver| {
            translate_jump_if_not_true(
                program,
                Some(referenced_tables),
                term,
                ConditionKind::Clause,
                not_true,
                resolver,
            )
        },
    )
}

/// Calls `translate` for each of `terms`, which are the terms of a clause in the order in which
/// they run. `translate` returns the operand that the term always computes. If the next term
/// contains this operand, the resolver for it has the register of the operand.
pub(in crate::translate) fn translate_terms<'e, T: Copy>(
    terms: impl IntoIterator<Item = T>,
    expr_of: impl Fn(T) -> &'e ast::Expr,
    resolver: &Resolver,
    mut translate: impl FnMut(T, &Resolver) -> Result<Option<ComputedOperand<'e>>>,
) -> Result<()> {
    let mut terms = terms.into_iter().peekable();
    // Has the register of an operand that the terms before the current one computed.
    let mut term_resolver: Option<Box<Resolver>> = None;
    while let Some(term) = terms.next() {
        let current = term_resolver.as_deref().unwrap_or(resolver);
        let new_operand = translate(term, current)?
            .filter(|operand| current.resolve_cached_expr_reg(operand.expr).is_none());
        if let Some(&next) = terms.peek() {
            // This starts from `resolver`, so that the cache does not grow with each operand.
            let next_resolver = resolver_with_operand(new_operand, expr_of(next), resolver)?;
            term_resolver = next_resolver.or(term_resolver);
        }
    }
    Ok(())
}

/// The left operand of the comparison, or other binary operator, that a condition runs first, and
/// the register of its value. The condition computes this operand before its first jump, so a
/// condition that runs later for the same row can read the register.
#[derive(Clone, Copy)]
pub(crate) struct ComputedOperand<'e> {
    expr: &'e ast::Expr,
    pub(super) reg: usize,
}

/// The resolver for `next`, a condition that runs only after another condition computed `operand`.
/// It has the register of the operand. Returns `None` if `next` does not contain this expression,
/// or must compute it again.
fn resolver_with_operand<'a>(
    operand: Option<ComputedOperand<'a>>,
    next: &ast::Expr,
    resolver: &Resolver<'a>,
) -> Result<Option<Box<Resolver<'a>>>> {
    let Some(ComputedOperand { expr, reg }) = operand else {
        return Ok(None);
    };
    // The columns of a row that a statement writes are in registers already. The fork of the
    // resolver costs more than it saves for the condition of a partial index on them.
    if matches!(expr, ast::Expr::Column { table, .. } if table.is_self_table()) {
        return Ok(None);
    }
    // A cache that is not enabled yet has expressions for registers that nothing has written.
    let cache_is_usable =
        resolver.expr_to_reg_cache_enabled || resolver.expr_to_reg_cache.is_empty();
    if !cache_is_usable
        || !expr_contains(next, expr)
        || resolver.resolve_cached_expr_reg(expr).is_some()
        || expr.is_constant(resolver)
        || expr_is_volatile(expr, resolver)?
    {
        return Ok(None);
    }
    let mut resolver = Box::new(resolver.fork_with_expr_cache());
    resolver.enable_expr_to_reg_cache();
    resolver.cache_expr_reg(std::borrow::Cow::Borrowed(expr), reg);
    Ok(Some(resolver))
}

/// Translates a condition as jumps to the targets in `condition_metadata`. Returns the operand that
/// the condition always computes. This is `None` if the condition does not start with a binary
/// operator, or if a register or an index already has the result.
#[instrument(skip(program, referenced_tables, expr, resolver), level = Level::DEBUG)]
pub(super) fn translate_condition<'e>(
    program: &mut ProgramBuilder,
    referenced_tables: &TableReferences,
    expr: &'e ast::Expr,
    kind: ConditionKind,
    condition_metadata: ConditionMetadata,
    resolver: &Resolver,
) -> Result<Option<ComputedOperand<'e>>> {
    // A register or an index can have the value of `expr`, but not the value of one of its operands.
    // So look for the value of `expr` before an operand without an effect goes away.
    if resolver.resolve_cached_expr_reg(expr).is_some() {
        let reg = program.alloc_register();
        translate_expr(program, Some(referenced_tables), expr, reg, resolver)?;
        emit_cond_jump(program, condition_metadata, reg);
        return Ok(None);
    }
    if has_expression_index_values(program, Some(referenced_tables)) {
        let index_value_reg = program.alloc_register();
        if try_emit_expression_index_value(
            program,
            Some(referenced_tables),
            expr,
            index_value_reg,
            resolver,
        )? {
            emit_cond_jump(program, condition_metadata, index_value_reg);
            return Ok(None);
        }
        program.release_registers(index_value_reg, 1);
    }
    if let Some(operand) = operand_with_the_result(expr) {
        return translate_condition(
            program,
            referenced_tables,
            operand,
            kind,
            condition_metadata,
            resolver,
        );
    }
    if let Some(test) = truth_test(expr) {
        // SQLite also codes a truth test as jumps on its operand (TK_TRUTH).
        let ConditionMetadata {
            jump_if_condition_is_true,
            jump_target_when_true,
            jump_target_when_false,
            jump_target_when_null: _,
        } = condition_metadata;
        let jump_target_when_null = if test.result_when_null {
            jump_target_when_true
        } else {
            jump_target_when_false
        };
        let operand_metadata = if test.result_when_true {
            ConditionMetadata {
                jump_target_when_null,
                ..condition_metadata
            }
        } else {
            ConditionMetadata {
                jump_if_condition_is_true: !jump_if_condition_is_true,
                jump_target_when_true: jump_target_when_false,
                jump_target_when_false: jump_target_when_true,
                jump_target_when_null,
            }
        };
        return translate_condition(
            program,
            referenced_tables,
            test.operand,
            ConditionKind::Operand,
            operand_metadata,
            resolver,
        );
    }
    if kind == ConditionKind::Operand
        && skips_a_computed_operand(expr, referenced_tables, condition_metadata, resolver)?
    {
        let reg = program.alloc_register();
        translate_expr(program, Some(referenced_tables), expr, reg, resolver)?;
        emit_cond_jump(program, condition_metadata, reg);
        return Ok(None);
    }
    match expr {
        ast::Expr::Binary(lhs, ast::Operator::And, rhs) => {
            // In a binary AND, never jump to the parent 'jump_target_when_true' label on the first condition, because
            // the second condition MUST also be true. Instead we instruct the child expression to jump to a local
            // true label.
            // A NULL left side goes to the NULL target only when that is the
            // false target. Otherwise the right side decides between false
            // and NULL, as with SQLite's jumpIfNull^SQLITE_JUMPIFNULL.
            let jump_target_when_true = program.allocate_label();
            let null_is_false = condition_metadata.jump_target_when_null
                == condition_metadata.jump_target_when_false;
            let operand = translate_condition(
                program,
                referenced_tables,
                lhs,
                kind,
                ConditionMetadata {
                    jump_if_condition_is_true: false,
                    jump_target_when_true,
                    jump_target_when_null: if null_is_false {
                        condition_metadata.jump_target_when_false
                    } else {
                        jump_target_when_true
                    },
                    ..condition_metadata
                },
                resolver,
            )?;
            program.preassign_label_to_next_insn(jump_target_when_true);
            let rhs_resolver = resolver_with_operand(operand, rhs, resolver)?;
            translate_condition(
                program,
                referenced_tables,
                rhs,
                kind,
                condition_metadata,
                rhs_resolver.as_deref().unwrap_or(resolver),
            )?;
            Ok(operand)
        }
        ast::Expr::Binary(lhs, ast::Operator::Or, rhs) => {
            // In a binary OR, never jump to the parent 'jump_target_when_false' or
            // 'jump_target_when_null' label on the first condition, because the second
            // condition CAN also be true. Instead we instruct the child expression to
            // jump to a local false label so the right side of OR gets evaluated.
            // This is critical for cases like `x IN (NULL, 3) OR b` where the left side
            // evaluates to NULL — we must still evaluate the right side.
            // When the NULL target is the true target, a NULL left side goes
            // there at once, because the OR is then true or NULL.
            let jump_target_when_false = program.allocate_label();
            let null_is_true = condition_metadata.jump_target_when_null
                == condition_metadata.jump_target_when_true;
            let operand = translate_condition(
                program,
                referenced_tables,
                lhs,
                kind,
                ConditionMetadata {
                    jump_if_condition_is_true: true,
                    jump_target_when_false,
                    jump_target_when_null: if null_is_true {
                        condition_metadata.jump_target_when_true
                    } else {
                        jump_target_when_false
                    },
                    ..condition_metadata
                },
                resolver,
            )?;
            program.preassign_label_to_next_insn(jump_target_when_false);
            let rhs_resolver = resolver_with_operand(operand, rhs, resolver)?;
            translate_condition(
                program,
                referenced_tables,
                rhs,
                kind,
                condition_metadata,
                rhs_resolver.as_deref().unwrap_or(resolver),
            )?;
            Ok(operand)
        }
        ast::Expr::Parenthesized(exprs) if exprs.len() == 1 => translate_condition(
            program,
            referenced_tables,
            &exprs[0],
            kind,
            condition_metadata,
            resolver,
        ),
        // As in SQLite's sqlite3ExprIfTrue() and sqlite3ExprIfFalse(), NOT is
        // coded as jumps on its operand with the true and false targets
        // swapped. Then an AND or OR under NOT does not run an operand that
        // cannot change the result. NOT NULL is NULL, so the NULL target stays.
        ast::Expr::Unary(ast::UnaryOperator::Not, inner) => translate_condition(
            program,
            referenced_tables,
            inner,
            kind,
            ConditionMetadata {
                jump_if_condition_is_true: !condition_metadata.jump_if_condition_is_true,
                jump_target_when_true: condition_metadata.jump_target_when_false,
                jump_target_when_false: condition_metadata.jump_target_when_true,
                jump_target_when_null: condition_metadata.jump_target_when_null,
            },
            resolver,
        ),
        _ => translate_leaf_condition_expr(
            program,
            referenced_tables,
            expr,
            kind,
            condition_metadata,
            resolver,
        ),
    }
}

/// Whether the jumps of the AND or OR `expr` skip its second operand in a case in which the dialect
/// computes this operand or a constant in it, and that can be observed: the operand can fail, or it
/// is volatile.
fn skips_a_computed_operand(
    expr: &ast::Expr,
    referenced_tables: &TableReferences,
    condition_metadata: ConditionMetadata,
    resolver: &Resolver,
) -> Result<bool> {
    let (deciding_target, rhs) = match expr {
        ast::Expr::Binary(_, ast::Operator::And, rhs) => {
            (condition_metadata.jump_target_when_false, rhs)
        }
        ast::Expr::Binary(_, ast::Operator::Or, rhs) => {
            (condition_metadata.jump_target_when_true, rhs)
        }
        _ => return Ok(false),
    };
    if !resolver.facts().values.and_or_stop_only_at_deciding_operand {
        return Ok(false);
    }
    let ctx = ExprContext::new(Some(referenced_tables), resolver);
    let skips_after_null = condition_metadata.jump_target_when_null == deciding_target;
    Ok(if skips_after_null {
        expression_can_fail_on_input(rhs, &ctx) || expr_is_volatile(rhs, resolver)?
    } else {
        has_constant_that_can_fail(rhs, &ctx)
    })
}

/// The operand of the AND or OR `expr` that has the same result as `expr`, because the truth value
/// of one of the operands is known. For example, this is `1` for `x OR 1`, and `x` for `x AND 1`.
/// As in SQLite's sqlite3ExprSimplifiedAndOr(), the other operand does not run.
fn operand_with_the_result(expr: &ast::Expr) -> Option<&ast::Expr> {
    let ast::Expr::Binary(lhs, op @ (ast::Operator::And | ast::Operator::Or), rhs) = expr else {
        return None;
    };
    let (lhs_value, rhs_value) = (known_truth_value(lhs), known_truth_value(rhs));
    // FALSE decides an AND, and TRUE has no effect on it. For an OR, it is the opposite.
    let deciding = *op == ast::Operator::Or;
    if lhs_value == Some(deciding) || rhs_value == Some(!deciding) {
        Some(lhs)
    } else if rhs_value == Some(deciding) || lhs_value == Some(!deciding) {
        Some(rhs)
    } else {
        None
    }
}

/// The truth value that SQLite gives an expression while it parses it: an
/// integer literal that fits in 32 bits, or TRUE or FALSE. These are the
/// expressions that SQLite marks EP_IsTrue or EP_IsFalse. The value of an AND
/// or OR of them is also known. Other constants are not known, so an operand
/// next to them still runs, as in SQLite.
fn known_truth_value(expr: &ast::Expr) -> Option<bool> {
    match expr {
        ast::Expr::Parenthesized(exprs) if exprs.len() == 1 => known_truth_value(&exprs[0]),
        ast::Expr::Binary(lhs, op @ (ast::Operator::And | ast::Operator::Or), rhs) => {
            let deciding = *op == ast::Operator::Or;
            match (known_truth_value(lhs), known_truth_value(rhs)) {
                (Some(value), _) | (_, Some(value)) if value == deciding => Some(deciding),
                (Some(_), Some(_)) => Some(!deciding),
                _ => None,
            }
        }
        ast::Expr::Literal(ast::Literal::True) => Some(true),
        ast::Expr::Literal(ast::Literal::False) => Some(false),
        ast::Expr::Literal(ast::Literal::Numeric(text)) => {
            let value = match text.strip_prefix("0x").or_else(|| text.strip_prefix("0X")) {
                Some(hex) if !hex.is_empty() && hex.bytes().all(|b| b.is_ascii_hexdigit()) => {
                    u32::from_str_radix(hex.trim_start_matches('0'), 16)
                        .ok()
                        .or_else(|| hex.bytes().all(|b| b == b'0').then_some(0))
                        .filter(|v| v & 0x8000_0000 == 0)? as i64
                }
                Some(_) => return None,
                None if !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()) => {
                    text.parse::<i32>().ok()? as i64
                }
                None => return None,
            };
            Some(value != 0)
        }
        _ => None,
    }
}

/// Translates a condition that is not an AND, an OR, a NOT, or a parenthesized
/// condition. It is never inlined, so that the recursion over AND and OR in
/// [translate_condition()] does not pay for its stack frame at every level.
#[inline(never)]
fn translate_leaf_condition_expr<'e>(
    program: &mut ProgramBuilder,
    referenced_tables: &TableReferences,
    expr: &'e ast::Expr,
    kind: ConditionKind,
    condition_metadata: ConditionMetadata,
    resolver: &Resolver,
) -> Result<Option<ComputedOperand<'e>>> {
    let mut operand = None;
    match expr {
        ast::Expr::SubqueryResult { query_type, .. } => match query_type {
            SubqueryType::Exists { result_reg } => {
                emit_cond_jump(program, condition_metadata, *result_reg);
            }
            SubqueryType::In { scan: false, .. } => translate_in_subquery(
                program,
                Some(referenced_tables),
                expr,
                condition_metadata,
                resolver,
            )?,
            SubqueryType::In { scan: true, .. } => {
                let result_reg = program.alloc_register();
                translate_expr(program, Some(referenced_tables), expr, result_reg, resolver)?;
                emit_cond_jump(program, condition_metadata, result_reg);
            }
            SubqueryType::Array { .. } => {
                unreachable!("the typer wraps an ARRAY sublink in a typed node")
            }
            SubqueryType::RowValue { num_regs, .. } => {
                if *num_regs != 1 {
                    // A query like SELECT * FROM t WHERE (SELECT ...) must return a single column.
                    return Err(resolver.catalog.dialect.refusal_error(
                        crate::dialect::Refusal::ScalarSubqueryColumnCount {
                            columns: *num_regs,
                            in_result_list: false,
                        },
                    ));
                }
                let result_reg = program.alloc_register();
                translate_expr(program, Some(referenced_tables), expr, result_reg, resolver)?;
                emit_cond_jump(program, condition_metadata, result_reg);
            }
        },
        ast::Expr::DoublyQualified(_, _, _) | ast::Expr::Qualified(_, _) => {
            crate::bail_parse_error!(
                "DoublyQualified/Qualified should have been rewritten to Column during binding"
            );
        }
        ast::Expr::Between {
            lhs,
            not: _not,
            start: _start,
            end: _end,
        } => {
            let lhs_reg = translate_between_condition(
                program,
                referenced_tables,
                expr,
                kind,
                condition_metadata,
                resolver,
            )?;
            operand = lhs_reg.map(|reg| ComputedOperand { expr: lhs, reg });
        }
        ast::Expr::Binary(_, ast::Operator::And | ast::Operator::Or, _) => {
            unreachable!("AND and OR are translated by translate_condition()")
        }
        // Handle IS NULL/IS NOT NULL in conditions using IsNull/NotNull opcodes.
        // "a IS NULL" is parsed as Binary(a, Is, Null), but we need to use the IsNull opcode
        // (not Eq/Ne with null_eq flag) for correct NULL handling in WHERE clauses.
        ast::Expr::Binary(e1, ast::Operator::Is, e2)
            if matches!(e2.as_ref(), ast::Expr::Literal(ast::Literal::Null)) =>
        {
            let cur_reg = program.alloc_register();
            translate_expr(program, Some(referenced_tables), e1, cur_reg, resolver)?;
            operand = Some(ComputedOperand {
                expr: e1,
                reg: cur_reg,
            });
            if condition_metadata.jump_if_condition_is_true {
                program.emit_insn(Insn::IsNull {
                    reg: cur_reg,
                    target_pc: condition_metadata.jump_target_when_true,
                });
            } else {
                program.emit_insn(Insn::NotNull {
                    reg: cur_reg,
                    target_pc: condition_metadata.jump_target_when_false,
                });
            }
        }
        ast::Expr::Binary(e1, ast::Operator::IsNot, e2)
            if matches!(e2.as_ref(), ast::Expr::Literal(ast::Literal::Null)) =>
        {
            let cur_reg = program.alloc_register();
            translate_expr(program, Some(referenced_tables), e1, cur_reg, resolver)?;
            operand = Some(ComputedOperand {
                expr: e1,
                reg: cur_reg,
            });
            if condition_metadata.jump_if_condition_is_true {
                program.emit_insn(Insn::NotNull {
                    reg: cur_reg,
                    target_pc: condition_metadata.jump_target_when_true,
                });
            } else {
                program.emit_insn(Insn::IsNull {
                    reg: cur_reg,
                    target_pc: condition_metadata.jump_target_when_false,
                });
            }
        }
        ast::Expr::Binary(e1, op, e2) => {
            let result_reg = program.alloc_register();
            let e1_reg = binary_expr_shared(
                program,
                Some(referenced_tables),
                e1,
                e2,
                op,
                result_reg,
                resolver,
                BinaryEmitMode::Condition(condition_metadata),
            )?;
            operand = e1_reg.map(|reg| ComputedOperand { expr: e1, reg });
        }
        ast::Expr::Unresolved(_) => {
            unreachable!("name binding replaces each unresolved node")
        }
        // These expressions give a value, and the jump tests this value. [translate_expr] refuses
        // the ones that are not supported.
        ast::Expr::Literal(_)
        | ast::Expr::Parameter(_)
        | ast::Expr::Typed(_)
        | ast::Expr::Cast { .. }
        | ast::Expr::Collate(_, _)
        | ast::Expr::FunctionCall { .. }
        | ast::Expr::FunctionCallStar { .. }
        | ast::Expr::AggregateOfEnclosingQuery { .. }
        | ast::Expr::MergedColumn(_)
        | ast::Expr::Column { .. }
        | ast::Expr::RowId { .. }
        | ast::Expr::Register { .. }
        | ast::Expr::Id(_)
        | ast::Expr::Name(_)
        | ast::Expr::Case { .. }
        | ast::Expr::Raise(_, _)
        | ast::Expr::Exists(_)
        | ast::Expr::Subquery(_)
        | ast::Expr::InSelect { .. }
        | ast::Expr::InTable { .. } => {
            let reg = program.alloc_register();
            translate_expr(program, Some(referenced_tables), expr, reg, resolver)?;
            emit_cond_jump(program, condition_metadata, reg);
        }

        ast::Expr::InList { lhs, not, rhs } => {
            let ConditionMetadata {
                jump_if_condition_is_true,
                jump_target_when_true,
                jump_target_when_false,
                jump_target_when_null,
            } = condition_metadata;

            // Adjust targets if `NOT IN`
            let (adjusted_metadata, not_true_label, not_false_label) = if *not {
                let not_true_label = program.allocate_label();
                let not_false_label = program.allocate_label();
                (
                    ConditionMetadata {
                        jump_if_condition_is_true,
                        jump_target_when_true: not_true_label,
                        jump_target_when_false: not_false_label,
                        jump_target_when_null,
                    },
                    Some(not_true_label),
                    Some(not_false_label),
                )
            } else {
                (condition_metadata, None, None)
            };

            translate_in_list(
                program,
                Some(referenced_tables),
                lhs,
                rhs,
                adjusted_metadata,
                resolver,
            )?;

            if *not {
                // When IN is TRUE (match found), NOT IN should be FALSE
                program.preassign_label_to_next_insn(not_true_label.unwrap());
                program.emit_insn(Insn::Goto {
                    target_pc: jump_target_when_false,
                });

                // When IN is FALSE (no match), NOT IN should be TRUE
                program.preassign_label_to_next_insn(not_false_label.unwrap());
                program.emit_insn(Insn::Goto {
                    target_pc: jump_target_when_true,
                });
            }
        }
        ast::Expr::Like { not, .. } => {
            let cur_reg = program.alloc_register();
            translate_like_base(program, Some(referenced_tables), expr, cur_reg, resolver)?;
            if !*not {
                emit_cond_jump(program, condition_metadata, cur_reg);
            } else if condition_metadata.jump_if_condition_is_true {
                program.emit_insn(Insn::IfNot {
                    reg: cur_reg,
                    target_pc: condition_metadata.jump_target_when_true,
                    jump_if_null: condition_metadata.null_jumps(),
                });
            } else {
                program.emit_insn(Insn::If {
                    reg: cur_reg,
                    target_pc: condition_metadata.jump_target_when_false,
                    jump_if_null: condition_metadata.null_jumps(),
                });
            }
        }
        ast::Expr::Parenthesized(exprs) => {
            turso_assert!(exprs.len() != 1);
            crate::bail_parse_error!(
                "parenthesized conditional should have exactly one expression"
            );
        }
        ast::Expr::NotNull(expr) => {
            let cur_reg = program.alloc_register();
            translate_expr(program, Some(referenced_tables), expr, cur_reg, resolver)?;
            if condition_metadata.jump_if_condition_is_true {
                program.emit_insn(Insn::NotNull {
                    reg: cur_reg,
                    target_pc: condition_metadata.jump_target_when_true,
                });
            } else {
                program.emit_insn(Insn::IsNull {
                    reg: cur_reg,
                    target_pc: condition_metadata.jump_target_when_false,
                });
            }
        }
        ast::Expr::IsNull(expr) => {
            let cur_reg = program.alloc_register();
            translate_expr(program, Some(referenced_tables), expr, cur_reg, resolver)?;
            if condition_metadata.jump_if_condition_is_true {
                program.emit_insn(Insn::IsNull {
                    reg: cur_reg,
                    target_pc: condition_metadata.jump_target_when_true,
                });
            } else {
                program.emit_insn(Insn::NotNull {
                    reg: cur_reg,
                    target_pc: condition_metadata.jump_target_when_false,
                });
            }
        }
        // NOT is coded as jumps by translate_condition(). The other unary
        // operators give a value, so the jump tests that value.
        ast::Expr::Unary(_, _) => {
            let expr_reg = program.alloc_register();
            translate_expr(program, Some(referenced_tables), expr, expr_reg, resolver)?;
            emit_cond_jump(program, condition_metadata, expr_reg);
        }
        ast::Expr::Default => {
            crate::bail_parse_error!("DEFAULT is only valid in INSERT VALUES");
        }
    }
    Ok(operand)
}
