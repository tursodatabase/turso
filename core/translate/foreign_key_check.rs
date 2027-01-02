use crate::alloc::{vec, Arc, TursoIteratorExt, TursoTryWithCapacityExt, TursoVecExt, Vec};
use crate::mvcc::database::read_set::CursorMark;
use crate::namespace::NamespaceId;
use crate::schema::{
    BTreeTable, FkCheckItem, FkCheckParent, ForeignKeyColumn, Index, Schema, Table,
};
use crate::translate::emitter::{emit_columns_and_dependencies, Resolver};
use crate::translate::fkeys::{
    build_index_affinity_string, emit_child_key_in_parent_form, emit_child_value_in_parent_form,
    open_read_index, open_read_table,
};
use crate::vdbe::{
    builder::{DmlColumnContext, ProgramBuilder},
    insn::Insn,
};
use crate::{LimboError, Result};

struct ChildToCheck {
    table: Arc<BTreeTable>,
    items: Vec<FkCheckItem>,
}

pub(super) fn translate_foreign_key_check(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    database_id: usize,
    namespace_id: NamespaceId,
    table_name: Option<&str>,
) -> Result<()> {
    let children = resolver.with_schema(database_id, |schema| match table_name {
        Some(table_name) => children_of_table(schema, namespace_id, table_name),
        None => children_of_all_tables(schema),
    })?;

    for child in &children {
        let result_base = program.alloc_registers(4);
        emit_check_of_child(
            program,
            resolver,
            database_id,
            &child.table,
            &child.items,
            |program, item, _, rowid_reg| {
                program.emit_string8(child.table.name.as_str().to_string(), result_base);
                program.emit_insn(Insn::Copy {
                    src_reg: rowid_reg,
                    dst_reg: result_base + 1,
                    extra_amount: 0,
                });
                program.emit_string8(item.parent_table.clone(), result_base + 2);
                program.emit_int(item.fkid as i64, result_base + 3);
                program.emit_result_row(result_base, 4);
                Ok(())
            },
        )?;
    }
    Ok(())
}

fn children_of_table(
    schema: &Schema,
    namespace_id: NamespaceId,
    table_name: &str,
) -> Result<Vec<ChildToCheck>> {
    let table = match schema.get_table(namespace_id, table_name) {
        Some(table) => table.btree(),
        None if schema.get_view(namespace_id, table_name).is_some()
            || schema
                .get_materialized_view(namespace_id, table_name)
                .is_some() =>
        {
            None
        }
        None => {
            return Err(LimboError::UndefinedTable(format!(
                "no such table: {table_name}"
            )))
        }
    };
    let Some(table) = table else {
        return Ok(vec![]);
    };
    Ok(child_to_check(schema, namespace_id, table)?
        .into_iter()
        .try_collect()?)
}

fn children_of_all_tables(schema: &Schema) -> Result<Vec<ChildToCheck>> {
    let mut children = vec![];
    for namespace_id in schema.namespace_ids() {
        for table in schema.tables(namespace_id) {
            let Table::BTree(table) = table.as_ref() else {
                continue;
            };
            children.extend(child_to_check(schema, namespace_id, table.clone())?);
        }
    }
    Ok(children)
}

fn child_to_check(
    schema: &Schema,
    namespace_id: NamespaceId,
    table: Arc<BTreeTable>,
) -> Result<Option<ChildToCheck>> {
    if table.foreign_keys.is_empty() {
        return Ok(None);
    }
    let items = schema.resolved_fks_for_check(namespace_id, &table)?;
    Ok(Some(ChildToCheck { table, items }))
}

enum OpenParent<'a> {
    Missing,
    Rowid {
        cursor_id: usize,
        columns: &'a [ForeignKeyColumn],
    },
    Index {
        cursor_id: usize,
        parent_tbl: &'a Arc<BTreeTable>,
        index: &'a Arc<Index>,
        columns: &'a [ForeignKeyColumn],
    },
}

/// Emits a loop over the rows of `table`. For each row and each foreign key of
/// `items` that the row breaks, the loop runs the bytecode of `on_violation`. A
/// row breaks a foreign key when its key has no NULL and no parent row has that
/// key. `on_violation` gets the foreign key, the registers of the columns of
/// the row and the register of its rowid.
///
/// The cursors have no `CommitCheck`. PRAGMA foreign_key_check
/// checks no write, and ALTER TABLE takes the exclusive lock, which it does not
/// get when another transaction committed after its snapshot.
pub(super) fn emit_check_of_child(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    database_id: usize,
    table: &Arc<BTreeTable>,
    items: &[FkCheckItem],
    mut on_violation: impl FnMut(
        &mut ProgramBuilder,
        &FkCheckItem,
        &DmlColumnContext,
        usize,
    ) -> Result<()>,
) -> Result<()> {
    let child_cursor_id =
        open_read_table(program, table, database_id, CursorMark::TransactionDefault)?;
    let mut parents: Vec<OpenParent> = Vec::try_with_capacity_ext(items.len())?;

    for item in items {
        parents.try_push(match &item.parent {
            FkCheckParent::Missing => OpenParent::Missing,
            FkCheckParent::Rowid {
                parent_tbl,
                columns,
            } => OpenParent::Rowid {
                cursor_id: open_read_table(
                    program,
                    parent_tbl,
                    database_id,
                    CursorMark::TransactionDefault,
                )?,
                columns,
            },
            FkCheckParent::Index {
                parent_tbl,
                index,
                columns,
            } => OpenParent::Index {
                cursor_id: open_read_index(
                    program,
                    index,
                    database_id,
                    CursorMark::TransactionDefault,
                )?,
                parent_tbl,
                index,
                columns,
            },
        })?;
    }

    let rowid_reg = program.alloc_register();
    let loop_end = program.allocate_label();
    let loop_start = program.allocate_label();
    program.emit_insn(Insn::Rewind {
        cursor_id: child_cursor_id,
        pc_if_empty: loop_end,
    });
    program.preassign_label_to_next_insn(loop_start);

    program.emit_insn(Insn::RowId {
        cursor_id: child_cursor_id,
        dest: rowid_reg,
    });
    let key_columns = items.iter().flat_map(|item| item.child_pos.iter().copied());
    let columns = emit_columns_and_dependencies(
        program,
        table,
        child_cursor_id,
        rowid_reg,
        key_columns,
        resolver,
    )?;

    for (item, parent) in items.iter().zip(&parents) {
        let next_fk = program.allocate_label();
        for &pos in item.child_pos.iter() {
            program.emit_insn(Insn::IsNull {
                reg: columns.to_column_reg(pos),
                target_pc: next_fk,
            });
        }

        match parent {
            OpenParent::Missing => {}
            OpenParent::Rowid {
                cursor_id,
                columns: fk_columns,
            } => {
                let violation = program.allocate_label();
                let child_value = emit_child_value_in_parent_form(
                    program,
                    resolver,
                    table,
                    &fk_columns[0],
                    columns.to_column_reg(item.child_pos[0]),
                )?;
                let key_reg = program.alloc_register();
                program.emit_insn(Insn::Copy {
                    src_reg: child_value,
                    dst_reg: key_reg,
                    extra_amount: 0,
                });
                program.emit_insn(Insn::MustBeInt {
                    reg: key_reg,
                    target_pc: Some(violation),
                });
                program.emit_insn(Insn::NotExists {
                    cursor: *cursor_id,
                    rowid_reg: key_reg,
                    target_pc: violation,
                });
                program.emit_insn(Insn::Goto { target_pc: next_fk });
                program.preassign_label_to_next_insn(violation);
            }
            OpenParent::Index {
                cursor_id,
                parent_tbl,
                index,
                columns: fk_columns,
            } => {
                // The key in adjacent registers, in the stored form of the
                // parent columns, with the affinities of the parent index.
                let violation = program.allocate_label();
                let key_len = item.child_pos.len();
                let key_start = program.alloc_registers(key_len);

                for (i, &pos) in item.child_pos.iter().enumerate() {
                    program.emit_insn(Insn::Copy {
                        src_reg: columns.to_column_reg(pos),
                        dst_reg: key_start + i,
                        extra_amount: 0,
                    });
                }

                emit_child_key_in_parent_form(program, resolver, table, fk_columns, key_start)?;

                if let Some(count) = std::num::NonZeroUsize::new(key_len) {
                    program.emit_insn(Insn::Affinity {
                        start_reg: key_start,
                        count,
                        affinities: build_index_affinity_string(index, parent_tbl),
                    });
                }

                program.emit_insn(Insn::Found {
                    cursor_id: *cursor_id,
                    target_pc: next_fk,
                    record_reg: key_start,
                    num_regs: key_len,
                });
                program.preassign_label_to_next_insn(violation);
            }
        }

        on_violation(program, item, &columns, rowid_reg)?;
        program.preassign_label_to_next_insn(next_fk);
    }

    program.emit_insn(Insn::Next {
        cursor_id: child_cursor_id,
        pc_if_next: loop_start,
        fullscan: false,
        is_index: false,
    });
    program.preassign_label_to_next_insn(loop_end);

    program.emit_insn(Insn::Close {
        cursor_id: child_cursor_id,
    });
    for parent in &parents {
        match parent {
            OpenParent::Missing => {}
            OpenParent::Rowid { cursor_id, .. } | OpenParent::Index { cursor_id, .. } => {
                program.emit_insn(Insn::Close {
                    cursor_id: *cursor_id,
                });
            }
        }
    }
    Ok(())
}
