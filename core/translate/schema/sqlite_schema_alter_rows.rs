//! Bytecode that rewrites stored rows for `ALTER TABLE`: the rows of
//! `sqlite_schema`, and the rows of engine tables that name a user table.

use crate::ast;
use crate::dialect::{
    AddColumn, AddConstraint, AlterColumn, CmdContext, DropColumn, RenameColumn, RenameTable,
};
use crate::function::{AlterTableFunc, Func, FuncCtx};
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::schema::BTreeTable;
use crate::sync::Arc;
use crate::translate::alter::database_uses_mvcc;
use crate::translate::collate::CollationSeq;
use crate::translate::emitter::Resolver;
use crate::translate::schema::sqlite_schema_rows::{
    emit_automatic_index_rows, open_sqlite_schema_for_write,
};
use crate::translate::schema::SQLITE_TABLEID;
use crate::translate::update::translate_update_for_schema_change;
use crate::util::{escape_sql_string_literal, quote_identifier};
use crate::vdbe::builder::{CursorType, ProgramBuilder};
use crate::vdbe::insn::{to_u32, CmpInsFlags, InsertFlags, Insn, RegisterOrLiteral};
use crate::{LimboError, Result, TEMP_DB_ID};
use compact_str::CompactString;

/// Renames a table in every row of `sqlite_schema` of its database, in its
/// row of `sqlite_sequence`, in the row of its AUTOINCREMENT backing table,
/// and in the triggers and views of the temp database.
pub(super) fn emit_rename_table_rows(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    table: &RenameTable<'_>,
) -> Result<()> {
    let resolver = ctx.resolver;
    let stored_old_name = table.stored_old_name;
    let stored_new_name = table.stored_new_name;

    // The rewrite function normalizes the old name it is given, and a
    // virtual table is in no namespace that changes its stored name.
    let old_name_argument = if table.is_virtual {
        table.written_old_name
    } else {
        stored_old_name
    };
    // The rewrite function stores this name in the `name` and `tbl_name`
    // columns. SQLite stores the new name with the case the statement gave it.
    let new_name_argument = resolver.mangle_name(
        NamespaceRef {
            database_id: ctx.database_id,
            id: table.namespace,
        },
        table.written_new_name,
    );
    // A view or trigger names the table with the name of its database. A
    // TEMP view or trigger can name a table of another database with the
    // same name, as `main.t`, which keeps its name.
    let database_name = resolver.namespace_name(ctx.database_id).ok_or_else(|| {
        LimboError::InternalError(format!(
            "unknown database id {} during ALTER TABLE",
            ctx.database_id
        ))
    })?;
    emit_rewrite_of_every_row(
        program,
        ctx,
        AlterTableFunc::RenameTable,
        &[
            old_name_argument.to_string(),
            new_name_argument.clone(),
            database_name,
        ],
        None,
        table.written_old_name,
    );
    if table.is_virtual {
        return emit_rename_in_temp_rows(program, ctx, table);
    }

    // Like the rows of sqlite_schema, the row of sqlite_sequence gets the
    // new name with the case the statement gave it. The row has the old
    // name as CREATE TABLE wrote it, or the normalized name when an older
    // Turso version wrote it.
    let written_old_row_name = resolver
        .with_schema(ctx.database_id, |s| {
            s.written_table_row_name(stored_old_name)
        })
        .unwrap_or_else(|| stored_old_name.to_string());
    emit_rename_sqlite_sequence_entry(
        program,
        resolver,
        ctx.connection,
        ctx.database_id,
        stored_old_name,
        &written_old_row_name,
        &new_name_argument,
    );
    let has_autoincrement_backing_table = resolver.with_schema(ctx.database_id, |s| {
        s.get_sequence(
            NamespaceId::ROOT,
            &crate::schema::autoincrement_sequence_name(stored_old_name),
        )
        .is_some()
    });
    if has_autoincrement_backing_table {
        emit_rename_autoincrement_backing_table_entry(
            program,
            resolver,
            ctx.connection,
            ctx.database_id,
            stored_old_name,
            stored_new_name,
        );
    }
    emit_rename_in_temp_rows(program, ctx, table)
}

/// Stores the new text of the triggers and views of the temp database that
/// name the renamed table.
fn emit_rename_in_temp_rows(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    table: &RenameTable<'_>,
) -> Result<()> {
    for trigger in table.temp_triggers {
        emit_update_of_stored_sql(
            program,
            ctx,
            &StoredSqlUpdate {
                database_id: TEMP_DB_ID,
                object_type: "trigger",
                name_for_errors: &trigger.name,
                name: &trigger.name,
                sql: &trigger.sql,
                new_tbl_name: trigger.is_on_the_table.then_some(table.written_new_name),
                statement: table.statement,
            },
        )?;
    }
    for view in table.temp_views {
        emit_update_of_stored_sql(
            program,
            ctx,
            &StoredSqlUpdate {
                database_id: TEMP_DB_ID,
                object_type: "view",
                name_for_errors: &view.name,
                name: &view.name,
                sql: &view.sql,
                new_tbl_name: None,
                statement: table.statement,
            },
        )?;
    }
    Ok(())
}

/// Renames a column in every row of `sqlite_schema` of the table's
/// database, and stores the new text of the triggers and views that name
/// the column.
pub(super) fn emit_rename_column_rows(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    column: &RenameColumn<'_>,
) -> Result<()> {
    let resolver = ctx.resolver;
    let namespace = NamespaceRef {
        database_id: ctx.database_id,
        id: column.namespace,
    };
    let new_definition = ast::ColumnDefinition {
        col_name: column.new_name.clone(),
        col_type: None,
        constraints: vec![],
    };
    emit_rewrite_of_every_row(
        program,
        ctx,
        AlterTableFunc::RenameColumn,
        &[
            resolver.mangle_name(namespace, column.table),
            column.written_old_name.to_string(),
            new_definition.to_string(),
        ],
        Some(table_has_row_id(resolver, namespace, column.table)),
        column.written_table_name,
    );

    for trigger in column.triggers {
        let stored_name = resolver.mangle_name(trigger.namespace, &trigger.name);
        emit_update_of_stored_sql(
            program,
            ctx,
            &StoredSqlUpdate {
                database_id: trigger.namespace.database_id,
                object_type: "trigger",
                name_for_errors: &trigger.name,
                name: &stored_name,
                sql: &trigger.sql,
                new_tbl_name: None,
                statement: column.statement,
            },
        )?;
    }
    for view in column.views {
        let stored_name = resolver.mangle_name(view.namespace, &view.name);
        emit_update_of_stored_sql(
            program,
            ctx,
            &StoredSqlUpdate {
                database_id: view.namespace.database_id,
                object_type: "view",
                name_for_errors: &stored_name,
                name: &stored_name,
                sql: &view.sql,
                new_tbl_name: None,
                statement: column.statement,
            },
        )?;
    }
    Ok(())
}

/// Replaces the definition of a column in every row of `sqlite_schema` of
/// the table's database.
pub(super) fn emit_alter_column_rows(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    column: &AlterColumn<'_>,
) -> Result<()> {
    let namespace = NamespaceRef {
        database_id: ctx.database_id,
        id: column.namespace,
    };
    emit_rewrite_of_every_row(
        program,
        ctx,
        AlterTableFunc::AlterColumn,
        &[
            ctx.resolver.mangle_name(namespace, column.table),
            column.written_old_name.to_string(),
            column.definition.to_string(),
        ],
        Some(table_has_row_id(ctx.resolver, namespace, column.table)),
        column.written_table_name,
    );
    Ok(())
}

/// Whether the table `table` of `namespace`, which a statement renames or
/// alters a column of, has a row id, see [rename_identifiers].
///
/// [rename_identifiers]: crate::schema::alter_table::rename_identifiers
fn table_has_row_id(resolver: &Resolver, namespace: NamespaceRef, table: &str) -> bool {
    resolver.with_schema(namespace.database_id, |schema| {
        schema
            .get_btree_table(namespace.id, table)
            .expect("table whose column is renamed should be in the schema")
            .has_rowid
    })
}

/// Stores the `CREATE TABLE` text of a table with its new column.
pub(super) fn emit_add_column_rows(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    column: &AddColumn<'_>,
) -> Result<()> {
    emit_update_of_table_sql(
        program,
        ctx,
        column.namespace,
        column.name,
        column.table,
        column.statement,
    )?;
    Ok(())
}

/// Stores the `CREATE TABLE` text of a table without its dropped column.
pub(super) fn emit_drop_column_rows(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    column: &DropColumn<'_>,
) -> Result<()> {
    emit_update_of_table_sql(
        program,
        ctx,
        column.namespace,
        column.name,
        column.table,
        column.statement,
    )?;
    Ok(())
}

/// Stores the `CREATE TABLE` text of a table with its new constraint, and
/// the row of the automatic index of a new UNIQUE constraint.
pub(super) fn emit_add_constraint_rows(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    constraint: &AddConstraint<'_>,
) -> Result<()> {
    emit_update_of_table_sql(
        program,
        ctx,
        constraint.namespace,
        constraint.name,
        constraint.table,
        constraint.statement,
    )?;
    let Some(index) = constraint.automatic_index else {
        return Ok(());
    };
    let resolver = ctx.resolver;
    let namespace = NamespaceRef {
        database_id: ctx.database_id,
        id: constraint.namespace,
    };
    let sqlite_schema_cursor_id = ctx.sqlite_schema_cursor(program);
    emit_automatic_index_rows(
        program,
        resolver,
        namespace,
        sqlite_schema_cursor_id,
        &resolver.mangle_name(namespace, constraint.table.name.as_str()),
        &resolver.mangle_name(namespace, constraint.name),
        constraint.table.constraint_index_name,
        std::slice::from_ref(index),
    )
}

/// Emits a loop over every row of `sqlite_schema` of the database the
/// statement changes. `func` gets the five columns of a row, then
/// `arguments`, and then `table_has_row_id` as an integer when it is given,
/// and gives the five columns to store in place of the row.
/// `written_table_name` is the table the statement alters, as the statement
/// spells it.
fn emit_rewrite_of_every_row(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    func: AlterTableFunc,
    arguments: &[String],
    table_has_row_id: Option<bool>,
    written_table_name: &str,
) {
    let cursor_id = ctx.sqlite_schema_cursor(program);
    program.cursor_loop(cursor_id, |program, rowid| {
        let first_column = program.alloc_registers(SQLITE_SCHEMA_COLUMN_COUNT);
        for i in 0..SQLITE_SCHEMA_COLUMN_COUNT {
            program.emit_column_or_rowid(cursor_id, i, first_column + i);
        }
        for argument in arguments {
            program.emit_string8_new_reg(argument.clone());
            program.mark_last_insn_constant();
        }
        if let Some(has_row_id) = table_has_row_id {
            let register = program.alloc_register();
            program.emit_bool(has_row_id, register);
            program.mark_last_insn_constant();
        }

        let out = program.alloc_registers(SQLITE_SCHEMA_COLUMN_COUNT);
        program.emit_insn(Insn::Function {
            constant_mask: 0,
            start_reg: crate::vdbe::insn::to_u32(first_column),
            dest: crate::vdbe::insn::to_u32(out),
            func: FuncCtx::new(
                Func::AlterTable(func),
                SQLITE_SCHEMA_COLUMN_COUNT
                    + arguments.len()
                    + usize::from(table_has_row_id.is_some()),
            ),
        });

        let record = program.alloc_register();
        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(out),
            count: to_u32(SQLITE_SCHEMA_COLUMN_COUNT),
            dest_reg: to_u32(record),
            index_name: None,
            affinity_str: None,
        });

        // In MVCC mode, we need to delete before insert to properly
        // end the old version (Hekaton-style UPDATE = DELETE + INSERT)
        if database_uses_mvcc(ctx.connection, ctx.database_id) {
            program.emit_insn(Insn::Delete {
                cursor_id,
                table_name: SQLITE_TABLEID.into(),
                is_part_of_update: true,
            });
        }

        program.emit_insn(Insn::Insert {
            cursor: cursor_id,
            key_reg: rowid,
            record_reg: record,
            flag: InsertFlags(0),
            table_name: written_table_name.into(),
        });
    });
}

const SQLITE_SCHEMA_COLUMN_COUNT: usize = 5;

/// Rewrite the sqlite_schema row for the AUTOINCREMENT backing table when
/// the parent table is renamed. The backing table is keyed by name
/// `__turso_internal_seq___turso_internal_autoincrement_<table>`, so its
/// row is not touched by the general `Func::AlterTable::RenameTable` sweep
/// (which only matches rows whose `tbl_name` column equals the renamed
/// user table). Without this rewrite, the persistent sqlite_schema row
/// keeps the old backing-table name and SQL, so the next process to open
/// the DB rebuilds the in-memory schema with the stale backing table —
/// and an INSERT into the renamed table fails with "missing implicit
/// sequence for AUTOINCREMENT table".
///
/// Mirrors the existing `emit_rename_sqlite_sequence_entry` helper for
/// the `sqlite_sequence` row; the in-memory rename of `schema.sequences`
/// and `schema.tables` happens in `op_rename_table`.
fn emit_rename_autoincrement_backing_table_entry(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    connection: &Arc<crate::Connection>,
    database_id: usize,
    old_table_name_norm: &str,
    new_table_name_norm: &str,
) {
    use crate::schema::autoincrement_sequence_name;
    use crate::translate::sequence::{sequence_backing_table_name, sequence_backing_table_sql};

    let old_backing_name =
        sequence_backing_table_name(&autoincrement_sequence_name(old_table_name_norm));
    let new_seq_name = autoincrement_sequence_name(new_table_name_norm);
    let new_backing_name = sequence_backing_table_name(&new_seq_name);
    let new_backing_sql = sequence_backing_table_sql(&new_seq_name);

    let cursor_id = open_sqlite_schema_for_write(program, resolver, database_id);

    let old_backing_reg = program.emit_string8_new_reg(old_backing_name);
    program.mark_last_insn_constant();
    let new_backing_reg = program.emit_string8_new_reg(new_backing_name);
    program.mark_last_insn_constant();
    let new_sql_reg = program.emit_string8_new_reg(new_backing_sql);
    program.mark_last_insn_constant();

    program.cursor_loop(cursor_id, |program, rowid| {
        let name_reg = program.alloc_register();
        program.emit_column_or_rowid(cursor_id, 1, name_reg);

        let continue_label = program.allocate_label();
        program.emit_insn(Insn::Ne {
            lhs: name_reg,
            rhs: old_backing_reg,
            target_pc: continue_label,
            flags: CmpInsFlags::default(),
            collation: CollationSeq::for_internal_values(),
        });

        // Preserve type (col 0) and rootpage (col 3); overwrite name/tbl_name
        // (cols 1, 2) and sql (col 4). The backing table is INTERNAL — its
        // sql is regenerated from `sequence_backing_table_sql(new_seq_name)`
        // and never altered by user DDL, so we don't need to AST-rewrite it.
        let rec_start = program.alloc_registers(5);
        program.emit_column_or_rowid(cursor_id, 0, rec_start); // type
        program.emit_insn(Insn::Copy {
            src_reg: new_backing_reg,
            dst_reg: rec_start + 1, // name
            extra_amount: 0,
        });
        program.emit_insn(Insn::Copy {
            src_reg: new_backing_reg,
            dst_reg: rec_start + 2, // tbl_name
            extra_amount: 0,
        });
        program.emit_column_or_rowid(cursor_id, 3, rec_start + 3); // rootpage
        program.emit_insn(Insn::Copy {
            src_reg: new_sql_reg,
            dst_reg: rec_start + 4, // sql
            extra_amount: 0,
        });

        let record_reg = program.alloc_register();
        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(rec_start),
            count: to_u32(5),
            dest_reg: to_u32(record_reg),
            index_name: None,
            affinity_str: None,
        });

        // MVCC: end the old version before writing the new one
        // (Hekaton-style UPDATE = DELETE + INSERT), mirroring the
        // pattern used by `emit_rename_sqlite_sequence_entry` and the
        // main-table rewrite cursor_loop.
        if database_uses_mvcc(connection, database_id) {
            program.emit_insn(Insn::Delete {
                cursor_id,
                table_name: SQLITE_TABLEID.into(),
                is_part_of_update: true,
            });
        }

        program.emit_insn(Insn::Insert {
            cursor: cursor_id,
            key_reg: rowid,
            record_reg,
            flag: crate::vdbe::insn::InsertFlags(0),
            table_name: SQLITE_TABLEID.into(),
        });

        program.preassign_label_to_next_insn(continue_label);
    });
}

fn emit_rename_sqlite_sequence_entry(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    connection: &Arc<crate::Connection>,
    database_id: usize,
    old_table_name_norm: &str,
    written_old_table_name: &str,
    new_table_name: &str,
) {
    let Some(sqlite_sequence) = resolver.with_schema(database_id, |s| {
        s.get_btree_table(NamespaceId::ROOT, crate::schema::SQLITE_SEQUENCE_TABLE_NAME)
    }) else {
        return;
    };

    let seq_cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(sqlite_sequence.clone()));
    let sequence_name_reg = program.alloc_register();
    let sequence_value_reg = program.alloc_register();
    let row_name_to_replace_reg = program.emit_string8_new_reg(old_table_name_norm.to_string());
    program.mark_last_insn_constant();
    let replacement_row_name_reg = program.emit_string8_new_reg(new_table_name.to_string());
    program.mark_last_insn_constant();

    let affinity_str = sqlite_sequence
        .columns()
        .iter()
        .map(|col| col.affinity().aff_mask())
        .collect::<CompactString>();

    program.emit_insn(Insn::OpenWrite {
        cursor_id: seq_cursor_id,
        root_page: RegisterOrLiteral::Literal(sqlite_sequence.root_page),
        db: database_id,
    });

    program.cursor_loop(seq_cursor_id, |program, rowid| {
        program.emit_column_or_rowid(seq_cursor_id, 0, sequence_name_reg);

        let continue_loop_label = program.allocate_label();
        let rename_label = program.allocate_label();
        crate::translate::emitter::emit_jump_if_other_spelling(
            program,
            sequence_name_reg,
            written_old_table_name,
            old_table_name_norm,
            rename_label,
        );
        program.emit_insn(Insn::Ne {
            lhs: sequence_name_reg,
            rhs: row_name_to_replace_reg,
            target_pc: continue_loop_label,
            flags: CmpInsFlags::default().jump_if_null(),
            collation: CollationSeq::for_internal_values(),
        });
        program.preassign_label_to_next_insn(rename_label);

        program.emit_column_or_rowid(seq_cursor_id, 1, sequence_value_reg);

        let record_start_reg = program.alloc_registers(2);
        let record_reg = program.alloc_register();

        program.emit_insn(Insn::Copy {
            src_reg: replacement_row_name_reg,
            dst_reg: record_start_reg,
            extra_amount: 0,
        });
        program.emit_insn(Insn::Copy {
            src_reg: sequence_value_reg,
            dst_reg: record_start_reg + 1,
            extra_amount: 0,
        });
        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(record_start_reg),
            count: to_u32(2),
            dest_reg: to_u32(record_reg),
            index_name: None,
            affinity_str: Some(affinity_str.clone()),
        });

        // In MVCC mode, we need to delete before insert to properly
        // end the old version (Hekaton-style UPDATE = DELETE + INSERT)
        if database_uses_mvcc(connection, database_id) {
            program.emit_insn(Insn::Delete {
                cursor_id: seq_cursor_id,
                table_name: crate::schema::SQLITE_SEQUENCE_TABLE_NAME.into(),
                is_part_of_update: true,
            });
        }

        program.emit_insn(Insn::Insert {
            cursor: seq_cursor_id,
            key_reg: rowid,
            record_reg,
            flag: crate::translate::insert::autoincrement_bookkeeping_insert_flags(),
            table_name: crate::schema::SQLITE_SEQUENCE_TABLE_NAME.into(),
        });

        program.preassign_label_to_next_insn(continue_loop_label);
    });
}

/// Stores the `CREATE TABLE` text of `table`, which `ALTER TABLE` has
/// changed the columns of, in the row of the table `name`.
pub(super) fn emit_update_of_table_sql(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    namespace: NamespaceId,
    name: &str,
    table: &BTreeTable,
    statement: &str,
) -> Result<()> {
    let resolver = ctx.resolver;
    let namespace = NamespaceRef {
        database_id: ctx.database_id,
        id: namespace,
    };
    let stored_name = resolver.mangle_name(namespace, name);
    let sql = table.stored_sql_as(&resolver.mangle_name(namespace, table.name.as_str()));
    emit_update_of_stored_sql(
        program,
        ctx,
        &StoredSqlUpdate {
            database_id: ctx.database_id,
            object_type: "table",
            name_for_errors: name,
            name: &stored_name,
            sql: &sql,
            new_tbl_name: None,
            statement,
        },
    )
}

/// Emits `UPDATE sqlite_schema SET sql = ...` for the row of one object.
fn emit_update_of_stored_sql(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    update: &StoredSqlUpdate<'_>,
) -> Result<()> {
    let StoredSqlUpdate {
        object_type,
        name_for_errors,
        ..
    } = update;
    let escaped_name = escape_sql_string_literal(update.name);
    let schema_table = schema_table_name_for_db(ctx.resolver, update.database_id);
    let escaped_sql = escape_sql_string_literal(update.sql);
    let tbl_name_update = match update.new_tbl_name {
        Some(tbl_name) => format!(", tbl_name = '{}'", escape_sql_string_literal(tbl_name)),
        None => String::new(),
    };
    let name_collation = ctx.resolver.schema().ident_rules().collation().name();
    let update_stmt = format!(
        r#"
            UPDATE {schema_table}
            SET sql = '{escaped_sql}'{tbl_name_update}
            WHERE name = '{escaped_name}' COLLATE {name_collation} AND type = '{object_type}'
        "#,
    );

    let cmd = crate::dialect::parse_statement(ctx.connection.dialect().as_ref(), &update_stmt)
        .map_err(|e| {
            LimboError::ParseError(format!(
                "failed to parse {object_type} update SQL for {name_for_errors}: {e}"
            ))
        })?;
    let Some(ast::Cmd::Stmt(ast::Stmt::Update(update_ast))) = cmd else {
        return Err(LimboError::ParseError(format!(
            "failed to parse {object_type} update SQL for {name_for_errors}",
        )));
    };

    translate_update_for_schema_change(
        update_ast,
        &ctx.resolver.fork_for_internal_statement(),
        program,
        ctx.connection,
        update.statement,
    )
}

/// The row of `sqlite_schema` that gets new SQL text.
struct StoredSqlUpdate<'a> {
    /// The database of the row.
    database_id: usize,
    /// The `type` column of the row.
    object_type: &'a str,
    name_for_errors: &'a str,
    /// The `name` column of the row.
    name: &'a str,
    /// The new `sql` column.
    sql: &'a str,
    /// The new `tbl_name` column, if it changes.
    new_tbl_name: Option<&'a str>,
    /// The text of the `ALTER TABLE` statement, for change data capture.
    statement: &'a str,
}

/// The name of `sqlite_schema` in SQL text, qualified with the database
/// name for the temp database and for an attached one. The name is quoted,
/// because the alias of ATTACH can be any name, such as "my db".
fn schema_table_name_for_db(resolver: &Resolver, database_id: usize) -> String {
    if database_id == crate::MAIN_DB_ID {
        SQLITE_TABLEID.to_string()
    } else if database_id == crate::TEMP_DB_ID {
        format!("temp.{SQLITE_TABLEID}")
    } else {
        let db_name = resolver
            .namespace_name(database_id)
            .unwrap_or_else(|| "main".to_string());
        format!("{}.{SQLITE_TABLEID}", quote_identifier(&db_name))
    }
}
