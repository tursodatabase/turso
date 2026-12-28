use super::*;
use crate::alloc::TursoIteratorExt;
use crate::schema::BTreeCharacteristics;
use crate::translate::plan::{
    result_column_name_from_subquery, whole_row_name, JoinedTable, NonFromClauseSubquery,
};
use crate::vdbe::builder::CursorType;
use compact_str::CompactString;

/// Emit literal values - shared between regular and RETURNING expression evaluation
pub fn emit_literal(
    program: &mut ProgramBuilder,
    literal: &ast::Literal,
    target_register: usize,
) -> Result<usize> {
    match literal {
        ast::Literal::Numeric(val) => {
            match parse_numeric_literal(val)? {
                Value::Numeric(Numeric::Integer(int_value)) => {
                    program.emit_insn(Insn::Integer {
                        value: int_value,
                        dest: target_register,
                    });
                }
                Value::Numeric(Numeric::Float(real_value)) => {
                    program.emit_insn(Insn::Real {
                        value: real_value.into(),
                        dest: target_register,
                    });
                }
                _ => unreachable!(),
            }
            Ok(target_register)
        }
        ast::Literal::String(s) => {
            program.emit_insn(Insn::String8 {
                value: sanitize_string(s),
                dest: target_register,
            });
            Ok(target_register)
        }
        ast::Literal::Blob(s) => {
            let bytes = ast::blob_literal_bytes(s).try_collect()?;
            program.emit_insn(Insn::Blob {
                value: bytes,
                dest: target_register,
            });
            Ok(target_register)
        }
        ast::Literal::Keyword(_) => {
            crate::bail_parse_error!("Keyword in WHERE clause is not supported")
        }
        ast::Literal::Null => {
            program.emit_insn(Insn::Null {
                dest: target_register,
                dest_end: None,
            });
            Ok(target_register)
        }
        ast::Literal::True => {
            program.emit_insn(Insn::Integer {
                value: 1,
                dest: target_register,
            });
            Ok(target_register)
        }
        ast::Literal::False => {
            program.emit_insn(Insn::Integer {
                value: 0,
                dest: target_register,
            });
            Ok(target_register)
        }
        ast::Literal::CurrentDate => {
            emit_current_time_function(program, ScalarFunc::Date, target_register)
        }
        ast::Literal::CurrentTime => {
            emit_current_time_function(program, ScalarFunc::Time, target_register)
        }
        ast::Literal::CurrentTimestamp => {
            emit_current_time_function(program, ScalarFunc::DateTime, target_register)
        }
    }
}

fn emit_current_time_function(
    program: &mut ProgramBuilder,
    func: ScalarFunc,
    target_register: usize,
) -> Result<usize> {
    emit_function_call(
        program,
        FuncCtx::new(Func::Scalar(func), 0),
        &[],
        target_register,
    )?;
    Ok(target_register)
}

/// Emit a function call instruction with pre-allocated argument registers
/// This is shared between different function call contexts
pub fn emit_function_call(
    program: &mut ProgramBuilder,
    func_ctx: FuncCtx,
    arg_registers: &[usize],
    target_register: usize,
) -> Result<()> {
    let start_reg = if arg_registers.is_empty() {
        target_register // If no arguments, use target register as start
    } else {
        arg_registers[0] // Use first argument register as start
    };

    program.emit_insn(Insn::Function {
        constant_mask: 0,
        start_reg: crate::vdbe::insn::to_u32(start_reg),
        dest: crate::vdbe::insn::to_u32(target_register),
        func: func_ctx,
    });

    Ok(())
}

/// Process a RETURNING clause, converting ResultColumn expressions into ResultSetColumn structures
/// with proper column binding and alias handling. `subqueries` holds the
/// planned subqueries of the clause.
pub fn process_returning_clause(
    returning: &mut [ast::ResultColumn],
    table_references: &mut TableReferences,
    subqueries: &[NonFromClauseSubquery],
    resolver: &Resolver,
) -> Result<Vec<ResultSetColumn>> {
    let mut result_columns = Vec::with_capacity(returning.len());
    // bind_returning bound the names, so they are not bound
    // here again.
    crate::translate::select::debug_assert_exprs_bound(returning.iter().filter_map(
        |rc| match rc {
            ast::ResultColumn::Expr(expr, _) => Some(expr.as_ref()),
            ast::ResultColumn::Star | ast::ResultColumn::TableStar(_) => None,
        },
    ));

    for rc in returning.iter_mut() {
        match rc {
            ast::ResultColumn::Expr(expr, alias) => {
                let vec_size = expr_vector_size(expr)?;
                if vec_size != 1 {
                    crate::bail_parse_error!(
                        "sub-select returns {} columns - expected 1",
                        vec_size
                    );
                }

                // An implicit column name is the verbatim SQL text of the
                // expression, not a user-written alias. Keeping the two apart
                // lets a plain column reference report its own name, so
                // RETURNING "t"."id" is named `id` just like SELECT is.
                let (alias, implicit_column_name) = match alias.as_ref() {
                    Some(ast::As::As(name)) | Some(ast::As::Elided(name)) => {
                        (Some(CompactString::from(name.as_str())), None)
                    }
                    Some(ast::As::ImplicitColumnName(name)) => {
                        (None, Some(CompactString::from(name.as_str())))
                    }
                    Some(ast::As::ReplacedColumnName(_)) => (None, None),
                    // A dialect can name a column without a name after a
                    // scalar subquery in it.
                    None => (
                        whole_row_name(expr, table_references)
                            .or_else(|| {
                                result_column_name_from_subquery(expr, subqueries, resolver)
                            })
                            .map(CompactString::from),
                        None,
                    ),
                };

                let column = ResultSetColumn {
                    expr: expr.as_ref().clone(),
                    alias,
                    implicit_column_name,
                    written_name: None,
                    contains_aggregates: false,
                    value_type: resolver.typing.value_type(expr, Some(&*table_references)),
                    name_source: NameSource::of(expr, Some(&*table_references)),
                };
                resolver
                    .typing
                    .assert_result_column_has_name(&column, table_references);
                result_columns.push(column);
            }
            ast::ResultColumn::Star => {
                let table = table_references
                    .joined_tables()
                    .first()
                    .expect("RETURNING clause must reference at least one table");
                let internal_id = table.internal_id;

                // Handle RETURNING * by expanding to the columns SELECT * shows.
                // Use the shared internal_id for all columns
                for (column_index, column) in table.columns_for_star() {
                    let column_expr = Expr::Column {
                        database: None,
                        table: internal_id,
                        column: column_index,
                        is_rowid_alias: column.is_rowid_alias(),
                    };

                    result_columns.push(ResultSetColumn {
                        value_type: resolver
                            .typing
                            .value_type(&column_expr, Some(&*table_references)),
                        expr: column_expr,
                        alias: Some(column.name.as_str().into()),
                        implicit_column_name: None,
                        written_name: None,
                        contains_aggregates: false,
                        name_source: NameSource::Expression,
                    });
                }
            }
            ast::ResultColumn::TableStar(_) => {
                unreachable!("bind_returning refuses TABLE.* in RETURNING")
            }
        }
    }

    Ok(result_columns)
}

/// Holds the RETURNING rows of a DML statement until the statement made all of
/// its changes. Then [emit_returning_scan_back] gives them to the caller.
pub(crate) enum ReturningBufferCtx {
    /// An ephemeral table holds one row for each row that the statement changed.
    EphemeralTable {
        cursor_id: usize,
        /// Number of RETURNING columns (used for scan-back)
        num_columns: usize,
    },
    /// The statement changes at most one row, so its RETURNING row stays in
    /// registers.
    Registers {
        start_reg: usize,
        num_columns: usize,
        /// 1 after the statement changed its row, 0 before that.
        has_row_reg: usize,
    },
}

impl ReturningBufferCtx {
    /// Opens the buffer for the RETURNING rows of a statement that changes
    /// `table_name`. `max_one_row` tells that the statement changes at most one
    /// row. The columns of an ephemeral table are the RETURNING columns, in
    /// order, because that is the record each buffered row holds.
    pub(crate) fn open(
        program: &mut ProgramBuilder,
        table_name: &str,
        result_columns: &[ResultSetColumn],
        table_references: &TableReferences,
        max_one_row: bool,
    ) -> Result<Self> {
        let num_columns = result_columns.len();
        if max_one_row {
            let has_row_reg = program.alloc_register();
            program.emit_int(0, has_row_reg);
            return Ok(Self::Registers {
                start_reg: program.alloc_registers(num_columns),
                num_columns,
                has_row_reg,
            });
        }
        let columns = result_columns
            .iter()
            .enumerate()
            .map(|(index, column)| {
                let name = column.name(table_references).map_or_else(
                    || crate::translate::plan::default_column_name(index),
                    String::from,
                );
                Column::new_default_text(name, String::new(), None)
            })
            .try_collect()?;
        let buffer_table = Arc::new(BTreeTable::new(
            program.ident_rules(),
            0,
            table_name.to_string(),
            crate::alloc::vec![],
            columns,
            BTreeCharacteristics::HAS_ROWID,
            crate::alloc::vec![],
            crate::alloc::vec![],
            crate::alloc::vec![],
            None,
        ));
        let cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(buffer_table));
        program.emit_insn(Insn::OpenEphemeral {
            cursor_id,
            is_table: true,
        });
        Ok(Self::EphemeralTable {
            cursor_id,
            num_columns,
        })
    }
}

/// Yields the buffered RETURNING rows via ResultRow. Called after all DML is complete.
pub(crate) fn emit_returning_scan_back(program: &mut ProgramBuilder, buf: &ReturningBufferCtx) {
    let end_label = program.allocate_label();
    match *buf {
        ReturningBufferCtx::EphemeralTable {
            cursor_id,
            num_columns,
        } => {
            let scan_start = program.allocate_label();
            program.emit_insn(Insn::Rewind {
                cursor_id,
                pc_if_empty: end_label,
            });
            program.preassign_label_to_next_insn(scan_start);

            let result_start_reg = program.alloc_registers(num_columns);
            for i in 0..num_columns {
                program.emit_insn(Insn::Column {
                    cursor_id,
                    column: i,
                    dest: result_start_reg + i,
                    default: None,
                });
            }
            program.emit_insn(Insn::ResultRow {
                start_reg: result_start_reg,
                count: num_columns,
            });
            program.emit_insn(Insn::Next {
                cursor_id,
                pc_if_next: scan_start,
                fullscan: false,
                is_index: false,
            });
        }
        ReturningBufferCtx::Registers {
            start_reg,
            num_columns,
            has_row_reg,
        } => {
            program.emit_insn(Insn::IfNot {
                reg: has_row_reg,
                target_pc: end_label,
                jump_if_null: true,
            });
            program.emit_insn(Insn::ResultRow {
                start_reg,
                count: num_columns,
            });
        }
    }
    program.preassign_label_to_next_insn(end_label);
}

/// Emit bytecode to evaluate RETURNING expressions and produce result rows.
/// RETURNING result expressions are otherwise evaluated as normal, but the columns of `target`
/// are added to [Resolver::expr_to_reg_cache], meaning a reference to e.g tbl.col will effectively
/// refer to a register where the OLD/NEW value of tbl.col is stored after an INSERT/UPDATE/DELETE.
///
/// The results go to `returning_buffer` instead of being yielded immediately. A subsequent
/// call to `emit_returning_scan_back` will drain the buffer and yield the rows to the caller.
#[expect(clippy::too_many_arguments)]
pub(crate) fn emit_returning_results<'a>(
    program: &mut ProgramBuilder,
    table_references: &TableReferences,
    target: &JoinedTable,
    result_columns: &[ResultSetColumn],
    reg_columns_start: usize,
    rowid_reg: usize,
    resolver: &mut Resolver<'a>,
    returning_buffer: Option<&ReturningBufferCtx>,
    layout: &ColumnLayout,
) -> Result<()> {
    if result_columns.is_empty() {
        return Ok(());
    }

    let cache_state =
        seed_returning_row_image_in_cache(target, reg_columns_start, rowid_reg, resolver, layout)?;

    let result = (|| {
        let result_start_reg = match returning_buffer {
            Some(ReturningBufferCtx::Registers { start_reg, .. }) => *start_reg,
            _ => program.alloc_registers(result_columns.len()),
        };

        for (i, result_column) in result_columns.iter().enumerate() {
            let reg = result_start_reg + i;
            translate_expr_no_constant_opt(
                program,
                Some(table_references),
                &result_column.expr,
                reg,
                resolver,
                NoConstantOptReason::RegisterReuse,
            )?;
        }

        // Buffer the row instead of yielding it directly.
        // All DML completes before any RETURNING rows are yielded to the caller.
        match returning_buffer {
            Some(ReturningBufferCtx::EphemeralTable { cursor_id, .. }) => {
                let record_reg = program.alloc_register();
                let eph_rowid_reg = program.alloc_register();
                program.emit_insn(Insn::MakeRecord {
                    start_reg: crate::vdbe::insn::to_u32(result_start_reg),
                    count: crate::vdbe::insn::to_u32(result_columns.len()),
                    dest_reg: crate::vdbe::insn::to_u32(record_reg),
                    index_name: None,
                    affinity_str: None,
                });
                program.emit_insn(Insn::NewRowid {
                    cursor: *cursor_id,
                    rowid_reg: eph_rowid_reg,
                    prev_largest_reg: 0,
                });
                program.emit_insn(Insn::Insert {
                    cursor: *cursor_id,
                    key_reg: eph_rowid_reg,
                    record_reg,
                    flag: InsertFlags::new().is_ephemeral_table_insert(),
                    table_name: CompactString::default(),
                });
            }
            Some(ReturningBufferCtx::Registers { has_row_reg, .. }) => {
                program.emit_int(1, *has_row_reg);
            }
            None => {
                program.emit_insn(Insn::ResultRow {
                    start_reg: result_start_reg,
                    count: result_columns.len(),
                });
            }
        }

        Ok(())
    })();

    restore_returning_row_image_in_cache(resolver, cache_state);
    result
}

pub(crate) struct ReturningRowImageCacheState {
    cache_len: usize,
    cache_enabled: bool,
}

/// Maps the columns and the rowid of `target`, the table that the statement
/// writes, to the registers of the row image. The caller gives `target` because
/// it is not always the first joined table: an UPDATE with a write set joins only
/// its scratch table and keeps `target` as an outer reference. If the cache misses,
/// a column reference reads the cursor of `target`, and an FK action can already
/// have changed that row.
pub(crate) fn seed_returning_row_image_in_cache<'a>(
    target: &JoinedTable,
    reg_columns_start: usize,
    rowid_reg: usize,
    resolver: &mut Resolver<'a>,
    layout: &ColumnLayout,
) -> Result<ReturningRowImageCacheState> {
    let cache_len = resolver.expr_to_reg_cache.len();
    let cache_enabled = resolver.expr_to_reg_cache_enabled;
    resolver.enable_expr_to_reg_cache();
    resolver.cache_expr_reg(
        std::borrow::Cow::Owned(Expr::RowId {
            database: None,
            table: target.internal_id,
        }),
        rowid_reg,
    );
    for (i, column) in target.columns().iter().enumerate() {
        let raw_reg = layout.column_register(reg_columns_start, rowid_reg, i, column);
        let expr = Expr::Column {
            database: None,
            table: target.internal_id,
            column: i,
            is_rowid_alias: column.is_rowid_alias(),
        };
        resolver.cache_expr_reg(std::borrow::Cow::Owned(expr), raw_reg);
    }

    Ok(ReturningRowImageCacheState {
        cache_len,
        cache_enabled,
    })
}

pub(crate) fn restore_returning_row_image_in_cache(
    resolver: &mut Resolver<'_>,
    state: ReturningRowImageCacheState,
) {
    resolver.expr_to_reg_cache.truncate(state.cache_len);
    resolver.expr_to_reg_cache_enabled = state.cache_enabled;
}
