//! Bytecode that writes the stored table of a catalog of
//! [`crate::catalog_table`] inside the statement that changes the catalog.
//!
//! The bytecode writes the table through a cursor, which does not maintain
//! the indexes as an INSERT, a DELETE or an UPDATE does. A [`CatalogWriter`]
//! opens the table with every index that the schema has for it, and each
//! write of a row also writes the keys of the row in those indexes. The
//! order is the order of SQLite: the index keys first, then the row.

use std::sync::Arc;

use turso_core::namespace::NamespaceId;
use turso_core::schema::Schema;
use turso_core::{
    to_u32, BranchOffset, CmdContext, CmpInsFlags, CollationSeq, CursorType, HaltAction,
    IdxInsertFlags, InsertFlags, Insn, LimboError, Numeric, ProgramBuilder, RegisterOrLiteral,
    Result, Value, MAIN_DB_ID, SQLITE_CONSTRAINT_UNIQUE, SQLITE_ERROR,
};

use turso_pg_catalog::errcodes::ERRCODE_READ_ONLY_SQL_TRANSACTION;

use crate::catalog_table::Catalog;
use crate::error::sqlstate_error;
use crate::oids::{emit_allocate_oid, FIRST_NORMAL_OBJECT_ID};

/// The cursors of one statement's writes to the stored table of a catalog.
pub(crate) struct CatalogWriter {
    table_name: String,
    table_cursor: usize,
    column_count: usize,
    /// The position of the `INTEGER PRIMARY KEY` column, which is the `oid`
    /// of a catalog that has one. The record of a row holds NULL there, and
    /// the value is the rowid.
    rowid_alias: Option<usize>,
    /// The position of the column with the oid of the object that a row
    /// belongs to. None for a table that has no built-in rows.
    object_oid_column: Option<usize>,
    indexes: Vec<IndexCursor>,
}

struct IndexCursor {
    cursor: usize,
    name: String,
    unique: bool,
    /// The positions in the table of the columns of the index.
    columns: Vec<usize>,
}

/// The registers of one row of a catalog: one for each column, in a row
/// from `columns`, and `rowid`. The register of the `INTEGER PRIMARY KEY`
/// column holds NULL. Its value is in `rowid`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RowRegs {
    pub(crate) columns: usize,
    pub(crate) rowid: usize,
}

impl RowRegs {
    /// The register of the column at `position`.
    pub(crate) fn column(&self, position: usize) -> usize {
        self.columns + position
    }
}

/// What a write does when a unique index already has the key of the row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Duplicates {
    /// The statement fails, as in PostgreSQL.
    Refuse,
    /// The key is added without a check. For a statement that gives the row
    /// with the same key another key, or deletes it, before it ends.
    Allow,
}

impl CatalogWriter {
    /// Opens the stored table of `catalog` in the main database and its
    /// indexes for writing. None when the database has no such table, which
    /// only happens for a database that the frontend never opened writable.
    pub(crate) fn open(
        program: &mut ProgramBuilder,
        schema: &Schema,
        catalog: &Catalog,
    ) -> Result<Option<Self>> {
        let writer = Self::open_table(program, schema, catalog.name(), catalog.index_count())?;
        Ok(writer.map(|writer| Self {
            object_oid_column: Some(catalog.object_oid_column()),
            ..writer
        }))
    }

    /// [`Self::open`] for a statement that needs the table. Fails when the
    /// database has no such table, which only happens for a database that
    /// the frontend never opened writable.
    pub(crate) fn open_existing(
        program: &mut ProgramBuilder,
        schema: &Schema,
        catalog: &Catalog,
    ) -> Result<Self> {
        Self::open(program, schema, catalog)?.ok_or_else(|| {
            sqlstate_error(
                ERRCODE_READ_ONLY_SQL_TRANSACTION,
                format!("the database has no {} table", catalog.name()),
                None,
            )
        })
    }

    /// Opens the table `table_name` of the frontend in the main database and
    /// its indexes for writing. `index_count` is the number of indexes that
    /// the frontend creates on the table. None when the database has no such
    /// table.
    pub(crate) fn open_table(
        program: &mut ProgramBuilder,
        schema: &Schema,
        table_name: &str,
        index_count: usize,
    ) -> Result<Option<Self>> {
        let Some(table) = schema.get_btree_table(NamespaceId::ROOT, table_name) else {
            return Ok(None);
        };
        let table_cursor = program.alloc_cursor_id(CursorType::BTreeTable(Arc::clone(&table)));
        program.emit_insn(Insn::OpenWrite {
            cursor_id: table_cursor,
            root_page: RegisterOrLiteral::Literal(table.root_page),
            db: MAIN_DB_ID,
        });
        let mut indexes = Vec::new();
        for index in schema.get_indices(NamespaceId::ROOT, table_name) {
            assert!(
                index.has_rowid
                    && index.where_clause.is_none()
                    && index.index_method.is_none()
                    && index.columns.iter().all(|column| column.expr.is_none()),
                "the index {} of {table_name} is a plain index on columns",
                index.name.as_str()
            );
            let cursor = program.alloc_cursor_index(None, index)?;
            program.emit_insn(Insn::OpenWrite {
                cursor_id: cursor,
                root_page: RegisterOrLiteral::Literal(index.root_page),
                db: MAIN_DB_ID,
            });
            indexes.push(IndexCursor {
                cursor,
                name: index.name.as_str().to_string(),
                unique: index.unique,
                columns: index
                    .columns
                    .iter()
                    .map(|column| column.pos_in_table)
                    .collect(),
            });
        }
        // A write that misses an index leaves the index wrong.
        if indexes.len() != index_count {
            return Err(LimboError::Corrupt(format!(
                "{table_name} has {} indexes, and the frontend creates {index_count}",
                indexes.len()
            )));
        }
        let columns = table.columns();
        Ok(Some(Self {
            table_name: table_name.to_string(),
            table_cursor,
            column_count: columns.len(),
            rowid_alias: columns.iter().position(|column| column.is_rowid_alias()),
            object_oid_column: None,
            indexes,
        }))
    }

    /// The cursor of the stored table, for a statement that takes the next
    /// rowid of the table.
    pub(crate) fn table_cursor(&self) -> usize {
        self.table_cursor
    }

    /// The registers of a new row, with NULL in every column.
    pub(crate) fn alloc_row(&self, program: &mut ProgramBuilder) -> RowRegs {
        let row = RowRegs {
            columns: program.alloc_registers(self.column_count),
            rowid: program.alloc_register(),
        };
        program.emit_insn(Insn::Null {
            dest: row.columns,
            dest_end: (self.column_count > 1).then(|| row.columns + self.column_count - 1),
        });
        row
    }

    /// The registers of a new row whose rowid is the next oid of the
    /// database. The rowid of a catalog table is the oid of the object that
    /// the row describes, so every catalog takes its oids here, from the one
    /// counter of [`crate::oids`]. The insert of the row puts the oid in the
    /// column `oid` of a catalog whose `oid` is not the rowid.
    pub(crate) fn alloc_row_with_oid(
        &self,
        program: &mut ProgramBuilder,
        ctx: &CmdContext<'_>,
    ) -> Result<RowRegs> {
        let row = self.alloc_row(program);
        let oid_reg = emit_allocate_oid(program, ctx)?;
        program.emit_insn(Insn::Copy {
            src_reg: oid_reg,
            dst_reg: row.rowid,
            extra_amount: 0,
        });
        Ok(row)
    }

    /// Inserts `row`. Fails when a unique index already has its key, and
    /// when the row belongs to a built-in object.
    pub(crate) fn insert(&self, program: &mut ProgramBuilder, row: &RowRegs) {
        self.refuse_builtin_object(program, row);
        for index in &self.indexes {
            self.insert_key(program, index, row, Duplicates::Refuse);
        }
        // The caller can take the rowid from a place that does not move the
        // table cursor, such as the oid counter, so the insert seeks.
        self.write_row(
            program,
            row,
            InsertFlags::new().require_seek().skip_all_change_counts(),
        );
    }

    /// Inserts `row`, which replaces a built-in row with the same key. The
    /// caller writes the tombstone of the built-in row in the same
    /// statement. Fails when a unique index already has its key.
    pub(crate) fn insert_replacing_builtin(&self, program: &mut ProgramBuilder, row: &RowRegs) {
        for index in &self.indexes {
            self.insert_key(program, index, row, Duplicates::Refuse);
        }
        self.write_row(
            program,
            row,
            InsertFlags::new().require_seek().skip_all_change_counts(),
        );
    }

    /// Runs `body` for each row of the table, with the table cursor on the
    /// row and the row in registers. `body` jumps to the label it gets to go
    /// on to the next row.
    pub(crate) fn for_each_row(
        &self,
        program: &mut ProgramBuilder,
        body: impl FnOnce(&mut ProgramBuilder, &RowRegs, BranchOffset),
    ) {
        let loop_end = program.allocate_label();
        program.emit_insn(Insn::Rewind {
            cursor_id: self.table_cursor,
            pc_if_empty: loop_end,
        });
        let loop_start = program.allocate_label();
        program.preassign_label_to_next_insn(loop_start);
        let next = program.allocate_label();

        let row = self.read_row(program);
        body(program, &row, next);

        program.preassign_label_to_next_insn(next);
        program.emit_insn(Insn::Next {
            cursor_id: self.table_cursor,
            pc_if_next: loop_start,
            fullscan: false,
            is_index: false,
        });
        program.preassign_label_to_next_insn(loop_end);
    }

    /// Reads the row that the table cursor is on into new registers.
    pub(crate) fn read_row(&self, program: &mut ProgramBuilder) -> RowRegs {
        let row = RowRegs {
            columns: program.alloc_registers(self.column_count),
            rowid: program.alloc_register(),
        };
        for position in 0..self.column_count {
            if self.rowid_alias == Some(position) {
                program.emit_insn(Insn::Null {
                    dest: row.column(position),
                    dest_end: None,
                });
            } else {
                program.emit_column_or_rowid(self.table_cursor, position, row.column(position));
            }
        }
        program.emit_insn(Insn::RowId {
            cursor_id: self.table_cursor,
            dest: row.rowid,
        });
        row
    }

    /// Moves the table cursor to the row whose rowid is in `rowid_reg` and
    /// reads the row. The statement fails with `missing` when the table has
    /// no such row.
    pub(crate) fn seek_row(
        &self,
        program: &mut ProgramBuilder,
        rowid_reg: usize,
        missing: String,
    ) -> RowRegs {
        let found = program.allocate_label();
        let not_found = program.allocate_label();
        program.emit_insn(Insn::NotExists {
            cursor: self.table_cursor,
            rowid_reg,
            target_pc: not_found,
        });
        program.emit_insn(Insn::Goto { target_pc: found });
        program.preassign_label_to_next_insn(not_found);
        program.emit_insn(Insn::Halt {
            constraint_info: None,
            err_code: SQLITE_ERROR,
            description: missing.into(),
            on_error: HaltAction::ABORT,
            description_reg: None,
        });
        program.preassign_label_to_next_insn(found);
        self.read_row(program)
    }

    /// Deletes `row`, the row that the table cursor is on.
    pub(crate) fn delete(&self, program: &mut ProgramBuilder, row: &RowRegs) {
        for index in &self.indexes {
            self.delete_key(program, index, row);
        }
        // Marked as part of an update so that changes() does not count it.
        program.emit_insn(Insn::Delete {
            cursor_id: self.table_cursor,
            table_name: self.table_name.as_str().into(),
            is_part_of_update: true,
        });
    }

    /// Changes `row`, the row that the table cursor is on. `change` emits
    /// the bytecode that puts the new values into the registers of the
    /// columns at the positions `changed`, and changes no other register of
    /// the row. Only the indexes on those columns get a new key. Fails when
    /// the change gives the row to a built-in object.
    pub(crate) fn update(
        &self,
        program: &mut ProgramBuilder,
        row: &RowRegs,
        changed: &[usize],
        duplicates: Duplicates,
        change: impl FnOnce(&mut ProgramBuilder),
    ) {
        assert!(
            changed
                .iter()
                .all(|&position| position < self.column_count
                    && self.rowid_alias != Some(position)),
            "an update of {} changes stored columns",
            self.table_name
        );
        let changed_indexes = || {
            self.indexes
                .iter()
                .filter(|index| index.columns.iter().any(|column| changed.contains(column)))
        };
        for index in changed_indexes() {
            self.delete_key(program, index, row);
        }
        change(program);
        // A change of the oid of the object can move the row to a built-in
        // object.
        if self
            .object_oid_column
            .is_some_and(|column| changed.contains(&column))
        {
            self.refuse_builtin_object(program, row);
        }
        for index in changed_indexes() {
            self.insert_key(program, index, row, duplicates);
        }
        // A PostgreSQL database is in MVCC mode, where an update is a delete
        // and an insert: the delete ends the old version of the row.
        program.emit_insn(Insn::Delete {
            cursor_id: self.table_cursor,
            table_name: self.table_name.as_str().into(),
            is_part_of_update: true,
        });
        self.write_row(
            program,
            row,
            InsertFlags::new().skip_all_change_counts().require_seek(),
        );
    }

    /// Stops the statement when `row` belongs to an object of PostgreSQL
    /// itself. The catalog has the rows of such an object as built-in rows.
    /// A statement can replace only some of them, and each replacement needs
    /// a tombstone, which only the statements of [`Catalog`] write.
    fn refuse_builtin_object(&self, program: &mut ProgramBuilder, row: &RowRegs) {
        let Some(column) = self.object_oid_column else {
            return;
        };
        let oid_reg = if self.rowid_alias == Some(column) {
            row.rowid
        } else {
            row.column(column)
        };
        let first_normal_reg = program.alloc_register();
        program.emit_int(FIRST_NORMAL_OBJECT_ID, first_normal_reg);
        let allowed = program.allocate_label();
        // The comparison with NULL does not jump, so a row without the oid
        // of its object stops the statement too.
        program.emit_insn(Insn::Ge {
            lhs: oid_reg,
            rhs: first_normal_reg,
            target_pc: allowed,
            flags: CmpInsFlags::default(),
            collation: CollationSeq::for_internal_values(),
        });
        program.emit_insn(Insn::Halt {
            constraint_info: None,
            err_code: SQLITE_ERROR,
            description: format!(
                "cannot insert a row of a built-in object into {}",
                self.table_name
            )
            .into(),
            on_error: HaltAction::ABORT,
            description_reg: None,
        });
        program.preassign_label_to_next_insn(allowed);
    }

    fn write_row(&self, program: &mut ProgramBuilder, row: &RowRegs, flag: InsertFlags) {
        let record_reg = program.alloc_register();
        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(row.columns),
            count: to_u32(self.column_count),
            dest_reg: to_u32(record_reg),
            index_name: None,
            affinity_str: None,
        });
        program.emit_insn(Insn::Insert {
            cursor: self.table_cursor,
            key_reg: row.rowid,
            record_reg,
            flag,
            table_name: self.table_name.as_str().into(),
        });
    }

    /// Copies the key of `row` in `index` to new registers: the columns of
    /// the index, then the rowid. Returns the first register.
    fn key(&self, program: &mut ProgramBuilder, index: &IndexCursor, row: &RowRegs) -> usize {
        let key_reg = program.alloc_registers(index.columns.len() + 1);
        let values = index.columns.iter().map(|&position| {
            if self.rowid_alias == Some(position) {
                row.rowid
            } else {
                row.column(position)
            }
        });
        for (offset, src_reg) in values.chain([row.rowid]).enumerate() {
            program.emit_insn(Insn::Copy {
                src_reg,
                dst_reg: key_reg + offset,
                extra_amount: 0,
            });
        }
        key_reg
    }

    fn insert_key(
        &self,
        program: &mut ProgramBuilder,
        index: &IndexCursor,
        row: &RowRegs,
        duplicates: Duplicates,
    ) {
        let key_reg = self.key(program, index, row);
        let key_len = index.columns.len() + 1;
        if index.unique && duplicates == Duplicates::Refuse {
            let no_conflict = program.allocate_label();
            program.emit_insn(Insn::NoConflict {
                cursor_id: index.cursor,
                target_pc: no_conflict,
                record_reg: key_reg,
                num_regs: index.columns.len(),
            });
            program.emit_insn(Insn::Halt {
                constraint_info: None,
                err_code: SQLITE_CONSTRAINT_UNIQUE,
                description: format!(
                    "duplicate key value violates unique constraint \"{}\"",
                    index.name
                )
                .into(),
                on_error: HaltAction::ABORT,
                description_reg: None,
            });
            program.preassign_label_to_next_insn(no_conflict);
        }
        let record_reg = program.alloc_register();
        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(key_reg),
            count: to_u32(key_len),
            dest_reg: to_u32(record_reg),
            index_name: Some(index.name.as_str().into()),
            affinity_str: None,
        });
        program.emit_insn(Insn::IdxInsert {
            cursor_id: index.cursor,
            record_reg,
            unpacked_start: Some(key_reg),
            unpacked_count: Some(to_u32(key_len)),
            flags: IdxInsertFlags::new(),
        });
    }

    fn delete_key(&self, program: &mut ProgramBuilder, index: &IndexCursor, row: &RowRegs) {
        let key_reg = self.key(program, index, row);
        program.emit_insn(Insn::IdxDelete {
            start_reg: key_reg,
            num_regs: index.columns.len() + 1,
            cursor_id: index.cursor,
            raise_error_if_no_matching_entry: true,
        });
    }
}

/// Emits the text `{"<key>":<oid>}` into the register `dest`, with the oid
/// that the register `oid_reg` holds. It is the stored form of a column of
/// the type `pg_node_tree` whose row only names the object that has the
/// expression. The statement only has the oid in a register, so the
/// bytecode makes the text.
pub(crate) fn emit_oid_reference(
    program: &mut ProgramBuilder,
    key: &str,
    oid_reg: usize,
    dest: usize,
) {
    emit_text_around_oid(program, format!("{{\"{key}\":"), oid_reg, "}", dest);
}

/// Emits the text `before`, the oid that the register `oid_reg` holds, and
/// `after` into the register `dest`.
pub(crate) fn emit_text_around_oid(
    program: &mut ProgramBuilder,
    before: String,
    oid_reg: usize,
    after: &str,
    dest: usize,
) {
    program.emit_insn(Insn::String8 {
        value: before,
        dest,
    });
    program.emit_insn(Insn::Concat {
        lhs: dest,
        rhs: oid_reg,
        dest,
    });
    let end_reg = program.emit_string8_new_reg(after.to_string());
    program.emit_insn(Insn::Concat {
        lhs: dest,
        rhs: end_reg,
        dest,
    });
}

/// Emits `value` into the register `dest`. `value` is a value of a row of
/// a catalog in the form of the built-in rows, as `write_values` of the
/// struct of the catalog writes it.
pub(crate) fn emit_stored_value(program: &mut ProgramBuilder, value: Value, dest: usize) {
    match value {
        Value::Null => program.emit_insn(Insn::Null {
            dest,
            dest_end: None,
        }),
        Value::Numeric(Numeric::Integer(value)) => program.emit_insn(Insn::Integer { value, dest }),
        Value::Numeric(Numeric::Float(value)) => program.emit_insn(Insn::Real {
            value: f64::from(value),
            dest,
        }),
        Value::Text(text) => program.emit_insn(Insn::String8 {
            value: text.as_str().to_string(),
            dest,
        }),
        Value::Blob(_) => unreachable!("a row of a catalog holds no blob"),
    }
}

/// Emits `value` into a new register, and returns the register.
pub(crate) fn emit_int_new_reg(program: &mut ProgramBuilder, value: i64) -> usize {
    let reg = program.alloc_register();
    program.emit_int(value, reg);
    reg
}

/// Emits a jump to `next` unless the registers `value_reg` and
/// `expected_reg` hold equal values.
pub(crate) fn emit_skip_row_unless_equal(
    program: &mut ProgramBuilder,
    value_reg: usize,
    expected_reg: usize,
    next: BranchOffset,
) {
    program.emit_insn(Insn::Ne {
        lhs: value_reg,
        rhs: expected_reg,
        target_pc: next,
        flags: CmpInsFlags::default().jump_if_null(),
        collation: CollationSeq::for_internal_values(),
    });
}
