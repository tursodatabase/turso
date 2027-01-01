//! Bytecode that writes rows of `sqlite_schema`, and the schema that its rows describe.

use crate::ast;
use crate::dialect::catalog::{SchemaExpression, StateRows, StoredSchema, StoredSchemaRow};
use crate::dialect::{
    AutomaticIndex, Catalog, CatalogCmd, CatalogEffect, CmdContext, ConstraintIndexName,
    CreateIndex, CreateMaterializedView, CreateSequence, CreateTable, CreateTrigger, CreateView,
    CreateVirtualTable, Dialect, DropIndex, DropSequence, DropTable, DropTrigger, DropView,
    SchemaStateRow, TableChange, TableText,
};
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::schema::{BTreeTable, Schema, StoredBindFailure, UnbuiltViewsAndIndexes};
use crate::sync::Arc;
use crate::translate::collate::CollationSeq;
use crate::translate::emitter::{
    emit_cdc_autocommit_commit, emit_cdc_delete, emit_cdc_insns, prepare_cdc_if_necessary,
    OperationMode, Resolver,
};
use crate::translate::index::canonical_create_index_sql;
use crate::translate::schema::sqlite_schema_alter_rows::{
    emit_add_column_rows, emit_add_constraint_rows, emit_alter_column_rows, emit_drop_column_rows,
    emit_rename_column_rows, emit_rename_table_rows, emit_update_of_table_sql,
};
use crate::translate::schema::SQLITE_TABLEID;
use crate::translate::sequence::{sequence_backing_table_name, sequence_backing_table_sql};
use crate::translate::ProgramBuilder;
use crate::util::renamed_automatic_index_name;
use crate::vdbe::builder::CursorType;
use crate::vdbe::insn::{to_u32, CmpInsFlags, Cookie, InsertFlags, Insn, RegisterOrLiteral};
use crate::{turso_assert, CaptureDataChangesExt, Connection, Result, SymbolTable};

/// The catalog of a SQLite database: a row of `sqlite_schema` per object,
/// with the SQL text that creates it.
#[derive(Debug)]
pub struct SqliteCatalog;

impl Catalog for SqliteCatalog {
    fn emit(
        &self,
        program: &mut ProgramBuilder,
        ctx: &CmdContext<'_>,
        cmd: &CatalogCmd<'_>,
    ) -> Result<()> {
        match cmd {
            CatalogCmd::CreateTable(table) => emit_create_table_rows(program, ctx, table),
            CatalogCmd::CreateIndex(index) => emit_create_index_row(program, ctx, index),
            CatalogCmd::DropIndex(index) => emit_delete_index_row(program, ctx, index),
            CatalogCmd::CreateSequence(sequence) => {
                emit_create_sequence_row(program, ctx, sequence)
            }
            CatalogCmd::DropSequence(sequence) => emit_delete_sequence_row(program, ctx, sequence),
            CatalogCmd::DropTable(table) => emit_drop_table_rows(program, ctx, table),
            CatalogCmd::CreateView(view) => emit_create_view_row(program, ctx, view),
            CatalogCmd::CreateMaterializedView(view) => {
                emit_create_materialized_view_row(program, ctx, view)
            }
            CatalogCmd::DropView(view) => emit_drop_view_row(program, ctx, view),
            CatalogCmd::RenameTable(table) => emit_rename_table_rows(program, ctx, table),
            CatalogCmd::RenameColumn(column) => emit_rename_column_rows(program, ctx, column),
            CatalogCmd::AlterColumn(column) => emit_alter_column_rows(program, ctx, column),
            CatalogCmd::ChangeColumn(c) => {
                emit_update_of_table_sql(program, ctx, c.namespace, c.name, c.table, c.statement)
            }
            CatalogCmd::AddColumn(column) => emit_add_column_rows(program, ctx, column),
            CatalogCmd::DropColumn(column) => emit_drop_column_rows(program, ctx, column),
            CatalogCmd::AddConstraint(constraint) => {
                emit_add_constraint_rows(program, ctx, constraint)
            }
            CatalogCmd::CreateTrigger(trigger) => emit_create_trigger_row(program, ctx, trigger),
            CatalogCmd::DropTrigger(trigger) => {
                emit_delete_trigger_row(program, ctx, trigger);
                Ok(())
            }
            CatalogCmd::CreateVirtualTable(table) => {
                emit_create_virtual_table_row(program, ctx, table)
            }
            CatalogCmd::CreateSchema(_) | CatalogCmd::DropSchema(_) => {
                Err(crate::LimboError::InternalError(
                    "this catalog does not store namespaces".to_string(),
                ))
            }
        }
    }

    fn emit_dialect_statement(
        &self,
        _program: &mut ProgramBuilder,
        _ctx: &CmdContext<'_>,
        statement: &ast::DialectStatement,
    ) -> Result<CatalogEffect> {
        unreachable!(
            "SQLite writes no statement that only a dialect knows: {}",
            statement.sql()
        )
    }

    fn state_tables(&self) -> &'static [&'static str] {
        &[]
    }

    fn apply_state_rows(&self, _schema: &mut Schema, rows: &[SchemaStateRow]) -> Result<()> {
        assert!(rows.is_empty(), "the catalog of SQLite has no state table");
        Ok(())
    }

    /// Builds the object from the text of `row`, which `dialect` reads.
    fn add_stored_row(
        &self,
        schema: &mut Schema,
        row: &StoredSchemaRow<'_>,
        syms: &SymbolTable,
        unbuilt: &mut UnbuiltViewsAndIndexes,
        resolve_attached_db: &dyn Fn(&str) -> Option<usize>,
        dialect: &dyn Dialect,
    ) -> Result<()> {
        match row.kind {
            // In the SQLite file format a `type='table'` row is a virtual table iff its
            // root page is 0. Every other table row has a B-tree (MVCC uses negative
            // logical ids, which are still B-tree tables), and its text is the
            // definition of the table.
            "table" => {
                let sql = row.definition.expect("sql should be present for table");
                if row.root_page == 0 {
                    return schema.add_stored_virtual_table(row.name, sql, syms, dialect);
                }
                let table = dialect
                    .stored_sql()
                    .parse_table_sql(schema, sql, row.root_page)?;
                schema.add_stored_table(table, row.name, row.root_page, unbuilt)
            }
            "index" => {
                unbuilt.add_stored_index(row.name, row.table_name, row.root_page, row.definition);
                Ok(())
            }
            "trigger" => {
                let sql = row.definition.expect("sql should be present for trigger");
                // The schema refuses a row whose text gives no CREATE TRIGGER statement.
                let statement = match crate::dialect::parse_statement(dialect, sql) {
                    Ok(Some(ast::Cmd::Stmt(statement))) => Some(statement),
                    _ => None,
                };
                schema.add_stored_trigger(row.name, sql, statement, resolve_attached_db)
            }
            "view" => {
                let sql = row.definition.expect("sql should be present for view");
                // A view whose text gives no statement stays in the schema as a broken
                // view, so the parse error is not an error of the load.
                let statement = match crate::dialect::parse_statement(dialect, sql) {
                    Ok(Some(ast::Cmd::Stmt(statement))) => Some(statement),
                    _ => None,
                };
                schema.add_stored_view(row.name, row.root_page, sql, statement, unbuilt)
            }
            // The schema has no object for any other kind of row.
            _ => Ok(()),
        }
    }

    /// Builds each index from the text of its row, which `dialect` reads.
    fn build_views_and_indexes(
        &self,
        schema: &mut Schema,
        dialect: &Arc<dyn Dialect>,
        syms: &SymbolTable,
        unbuilt: UnbuiltViewsAndIndexes,
        mvcc_enabled: bool,
        bind: Option<StoredBindFailure>,
    ) -> Result<()> {
        schema.populate_views_then_indices(
            dialect,
            syms,
            unbuilt,
            &|sql| dialect.stored_sql().parse_index_sql(sql),
            mvcc_enabled,
            bind,
        )
    }

    /// SQLite saves only the SQL text of an expression, and never a tree. So the answer
    /// is always None.
    fn stored_analysis(
        &self,
        _schema: &Schema,
        _namespace: NamespaceId,
        _table: &BTreeTable,
        _expression: SchemaExpression<'_>,
    ) -> Option<ast::Expr> {
        None
    }

    /// The definition is the text that `dialect` wrote, and `dialect` changes it.
    fn change_table_definition(
        &self,
        dialect: &dyn Dialect,
        table: &mut BTreeTable,
        change: &TableChange<'_>,
    ) -> Result<()> {
        table.rewrite_dialect_sql(dialect, change)
    }

    /// Parses the text that `dialect` wrote for the table.
    fn own_definition_as_loaded(
        &self,
        dialect: &dyn Dialect,
        schema: &Schema,
        table: &BTreeTable,
    ) -> Result<Option<BTreeTable>> {
        table.read_dialect_sql(dialect, schema)
    }

    /// Parses the text of the row of the table.
    fn table_as_loaded(
        &self,
        dialect: &dyn Dialect,
        schema: &Schema,
        table: &BTreeTable,
        stored_name: &str,
    ) -> Result<BTreeTable> {
        dialect.stored_sql().parse_table_sql(
            schema,
            &table.stored_sql_as(stored_name),
            table.root_page,
        )
    }

    /// Builds each object from the text of its row, which the dialect of `connection`
    /// reads.
    fn build_schema(
        &self,
        connection: &Arc<Connection>,
        stored: &StoredSchema<'_>,
    ) -> Result<Arc<Schema>> {
        let mut fresh = connection.db.new_schema()?;
        fresh.schema_version = stored.schema_cookie;
        fresh.add_table_valued_functions(stored.table_valued_functions);
        // The dialect state comes before the tables, because a table can have a column of
        // a type that only the dialect state has.
        let dialect = connection.dialect();
        // The catalog of the dialect has the state. It is not `self` when another catalog
        // calls this function to build its tables from their text.
        let catalog = dialect.catalog();
        match stored.state_rows {
            StateRows::Applied(dialect_schema) => fresh.dialect_schema = dialect_schema.cloned(),
            // A dialect without state tables has no state that rows give.
            StateRows::All(rows) if catalog.state_tables().is_empty() => {
                turso_assert!(
                    rows.is_empty(),
                    "a dialect without state tables has no state rows"
                );
                fresh
                    .dialect_schema
                    .clone_from(&connection.schema.read().dialect_schema);
            }
            StateRows::All(rows) => catalog.apply_state_rows(&mut fresh, rows)?,
        }
        let mut unbuilt = UnbuiltViewsAndIndexes::default();
        let syms = connection.syms.read();
        let mv_store = connection.db.get_mv_store().clone();
        let attached_resolver = |alias: &str| -> Option<usize> {
            connection
                .current_qualifiers()
                .database_id(&crate::util::normalize_ident(
                    connection.ident_rules(),
                    alias,
                ))
        };
        for row in stored.rows {
            catalog.add_stored_row(
                &mut fresh,
                row,
                &syms,
                &mut unbuilt,
                &attached_resolver,
                dialect.as_ref(),
            )?;
        }
        catalog.build_views_and_indexes(
            &mut fresh,
            &dialect,
            &syms,
            unbuilt,
            mv_store.is_some(),
            // Recovery is part of an open, and the open's load steps run after it.
            StoredBindFailure::of_load(dialect.as_ref()),
        )?;

        Ok(Arc::new(fresh))
    }
}

/// Writes the row of a new table and a row for each of its automatic
/// indexes.
fn emit_create_table_rows(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    table: &CreateTable<'_>,
) -> Result<()> {
    let resolver = ctx.resolver;
    let namespace = NamespaceRef {
        database_id: ctx.database_id,
        id: table.namespace,
    };
    // SQLite stores the name with the case that the statement gave it.
    let stored_name = resolver.mangle_name(namespace, table.written_name.as_str());
    let sql = table_sql(resolver, namespace, table)?;

    let sqlite_schema_cursor_id = ctx.sqlite_schema_cursor(program);
    let cdc_table = prepare_cdc_if_necessary(
        program,
        resolver.schema(),
        ctx.database_id,
        Some(SQLITE_TABLEID),
    )?;
    emit_schema_entry(
        program,
        resolver,
        sqlite_schema_cursor_id,
        cdc_table.as_ref().map(|x| x.0),
        SchemaEntryType::Table,
        &stored_name,
        &stored_name,
        table.root_reg,
        Some(sql),
    )?;
    emit_automatic_index_rows(
        program,
        resolver,
        namespace,
        sqlite_schema_cursor_id,
        &stored_name,
        &resolver.mangle_name(namespace, table.name),
        table.table.constraint_index_name,
        table.automatic_indexes,
    )
}

/// Writes the sqlite_schema row of each automatic index in `indexes`. Each row
/// names the table `stored_name`, with the letter case of its CREATE statement.
/// `naming` says how the table names these indexes. When their names follow
/// the table, the index names in `indexes` contain `normalized_stored_name`,
/// and the rows have `stored_name` in its place. When they have the names of
/// their constraints, the rows have the names with the id of `namespace`, as
/// the row of each object of a namespace has.
#[expect(clippy::too_many_arguments)]
pub(super) fn emit_automatic_index_rows(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    namespace: NamespaceRef,
    sqlite_schema_cursor_id: usize,
    stored_name: &str,
    normalized_stored_name: &str,
    naming: ConstraintIndexName,
    indexes: &[AutomaticIndex],
) -> Result<()> {
    for index in indexes {
        let index_name = match naming {
            ConstraintIndexName::TableAndNumber => {
                renamed_automatic_index_name(&index.name, normalized_stored_name, stored_name)
                    .expect("an automatic index name starts with the name of its table")
            }
            ConstraintIndexName::OfConstraint => resolver.mangle_name(namespace, &index.name),
        };
        emit_schema_entry(
            program,
            resolver,
            sqlite_schema_cursor_id,
            None,
            SchemaEntryType::Index,
            &index_name,
            stored_name,
            index.root_reg,
            None,
        )?;
    }
    Ok(())
}

/// The SQL text to store for a new table. The resolver's dialect is the
/// one the statement was parsed with: the engine's own for an engine schema
/// statement, which stores plain SQLite text, the connection's otherwise.
/// The SQLite dialect renders canonical text from the AST; a frontend
/// dialect keeps its own input text.
fn table_sql(
    resolver: &Resolver,
    namespace: NamespaceRef,
    table: &CreateTable<'_>,
) -> Result<String> {
    let dialect = &resolver.catalog.dialect;
    let name_in_sql = ast::QualifiedName {
        namespace: None,
        name: resolver.name_in_sql(namespace, table.written_name),
        alias: None,
    };
    match table.text {
        TableText::FromSelect(sql) => Ok(sql.to_string()),
        TableText::Rewritten => {
            dialect
                .stored_sql()
                .format_rewritten_table_sql(&ast::Stmt::CreateTable {
                    temporary: table.temporary,
                    if_not_exists: table.if_not_exists,
                    tbl_name: name_in_sql,
                    body: table.body.clone(),
                })
        }
        TableText::Statement(input) => {
            dialect
                .stored_sql()
                .format_table_sql(input, &name_in_sql, table.body)
        }
    }
}

/// Writes the row of a new index.
fn emit_create_index_row(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    index: &CreateIndex<'_>,
) -> Result<()> {
    let resolver = ctx.resolver;
    let namespace = NamespaceRef {
        database_id: ctx.database_id,
        id: index.namespace,
    };
    // SQLite stores the index name as the statement wrote it, and the
    // table name as the CREATE statement of the table wrote it.
    let stored_name = resolver.mangle_name(namespace, index.written_name.as_str());
    let idx_name = resolver.name_in_sql(namespace, index.written_name);
    let tbl_name = resolver.name_in_sql(namespace, index.written_table);
    let sql = canonical_create_index_sql(index.statement, idx_name.clone(), tbl_name.clone());
    // The resolver's dialect parsed the statement, as for a table ([table_sql]).
    let sql = resolver
        .catalog
        .dialect
        .stored_sql()
        .format_index_sql(index, sql, &idx_name, &tbl_name)?;

    let sqlite_schema_cursor_id = ctx.sqlite_schema_cursor(program);
    let cdc_table = prepare_cdc_if_necessary(
        program,
        resolver.schema(),
        ctx.database_id,
        Some(SQLITE_TABLEID),
    )?;
    emit_schema_entry(
        program,
        resolver,
        sqlite_schema_cursor_id,
        cdc_table.map(|x| x.0),
        SchemaEntryType::Index,
        &stored_name,
        &resolver.mangle_name(namespace, index.declared_table),
        index.root_reg,
        Some(sql),
    )?;

    Ok(())
}

/// Writes the row of a new sequence. The schema reads a sequence from the
/// row of its backing table, so that row is the one written.
fn emit_create_sequence_row(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    sequence: &CreateSequence<'_>,
) -> Result<()> {
    let namespace = NamespaceRef {
        database_id: ctx.database_id,
        id: sequence.namespace,
    };
    let stored_name = ctx.resolver.mangle_name(namespace, sequence.name);
    let backing_table_name = sequence_backing_table_name(&stored_name);
    let sqlite_schema_cursor_id = ctx.sqlite_schema_cursor(program);
    emit_schema_entry(
        program,
        ctx.resolver,
        sqlite_schema_cursor_id,
        None,
        SchemaEntryType::Table,
        &backing_table_name,
        &backing_table_name,
        sequence.root_reg,
        Some(sequence_backing_table_sql(&stored_name)),
    )
}

/// Deletes the row of a sequence that is dropped, which is the row of its
/// backing table.
fn emit_delete_sequence_row(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    sequence: &DropSequence<'_>,
) -> Result<()> {
    let namespace = NamespaceRef {
        database_id: ctx.database_id,
        id: sequence.namespace,
    };
    let stored_name = ctx.resolver.mangle_name(namespace, sequence.name);
    let sqlite_schema_cursor_id = ctx.sqlite_schema_cursor(program);
    emit_delete_sequence_backing_table_row(
        program,
        sqlite_schema_cursor_id,
        sequence_backing_table_name(&stored_name),
    );
    Ok(())
}

/// Deletes the `sqlite_schema` row of the table `backing_table_name` of a
/// sequence, with a scan of the open cursor `sqlite_schema_cursor_id`.
pub(crate) fn emit_delete_sequence_backing_table_row(
    program: &mut ProgramBuilder,
    sqlite_schema_cursor_id: usize,
    backing_table_name: String,
) {
    let seq_name_reg = program.alloc_register();
    let type_str_reg = program.alloc_register();
    program.emit_insn(Insn::String8 {
        dest: seq_name_reg,
        value: backing_table_name,
    });
    program.emit_insn(Insn::String8 {
        dest: type_str_reg,
        value: "table".to_string(),
    });

    // Scan sqlite_schema for (type='table' AND name=backing_table_name) and delete the row.
    let end_loop_label = program.allocate_label();
    let loop_start_label = program.allocate_label();
    program.emit_insn(Insn::Rewind {
        cursor_id: sqlite_schema_cursor_id,
        pc_if_empty: end_loop_label,
    });
    program.preassign_label_to_next_insn(loop_start_label);
    let col0_reg = program.alloc_register();
    let col1_reg = program.alloc_register();
    program.emit_column_or_rowid(sqlite_schema_cursor_id, 0, col0_reg);
    program.emit_column_or_rowid(sqlite_schema_cursor_id, 1, col1_reg);
    let skip_delete_label = program.allocate_label();
    program.emit_insn(Insn::Ne {
        lhs: col0_reg,
        rhs: type_str_reg,
        target_pc: skip_delete_label,
        flags: CmpInsFlags::default(),
        collation: CollationSeq::for_internal_values(),
    });
    program.emit_insn(Insn::Ne {
        lhs: col1_reg,
        rhs: seq_name_reg,
        target_pc: skip_delete_label,
        flags: CmpInsFlags::default(),
        collation: CollationSeq::for_internal_values(),
    });
    program.emit_insn(Insn::Delete {
        cursor_id: sqlite_schema_cursor_id,
        table_name: "sqlite_schema".into(),
        is_part_of_update: false,
    });
    program.preassign_label_to_next_insn(skip_delete_label);
    program.emit_insn(Insn::Next {
        cursor_id: sqlite_schema_cursor_id,
        pc_if_next: loop_start_label,
        fullscan: false,
        is_index: false,
    });
    program.preassign_label_to_next_insn(end_loop_label);
}

/// The collation that compares the names in the rows of the schema table.
fn name_collation(ctx: &CmdContext<'_>) -> CollationSeq {
    ctx.resolver.schema().ident_rules().collation()
}

/// Deletes the row of an index.
fn emit_delete_index_row(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    index: &DropIndex<'_>,
) -> Result<()> {
    let resolver = ctx.resolver;
    let namespace = NamespaceRef {
        database_id: ctx.database_id,
        id: index.namespace,
    };

    let cdc_table = prepare_cdc_if_necessary(
        program,
        resolver.schema(),
        ctx.database_id,
        Some(SQLITE_TABLEID),
    )?;

    // According to sqlite should emit Null instruction
    // but why?
    let null_reg = program.alloc_register();
    program.emit_null(null_reg, None);

    // String8; r[3] = 'some idx name'
    let index_name_reg = program.emit_string8_new_reg(resolver.mangle_name(namespace, index.name));
    // String8; r[4] = 'index'
    let index_str_reg = program.emit_string8_new_reg("index".to_string());

    // for r[5]=rowid
    let row_id_reg = program.alloc_register();

    // We're going to use this cursor to search through sqlite_schema
    let sqlite_table = resolver
        .schema()
        .get_btree_table(NamespaceId::ROOT, SQLITE_TABLEID)
        .unwrap();
    let sqlite_schema_cursor_id = ctx.sqlite_schema_cursor(program);

    let loop_start_label = program.allocate_label();
    let loop_end_label = program.allocate_label();
    program.emit_insn(Insn::Rewind {
        cursor_id: sqlite_schema_cursor_id,
        pc_if_empty: loop_end_label,
    });
    program.preassign_label_to_next_insn(loop_start_label);

    // Read sqlite_schema.name into dest_reg
    let dest_reg = program.alloc_register();
    program.emit_column_or_rowid(sqlite_schema_cursor_id, 1, dest_reg);

    // if current column is not index_name then jump to Next
    // skip if sqlite_schema.name != index_name_reg
    let next_label = program.allocate_label();
    program.emit_insn(Insn::Ne {
        lhs: index_name_reg,
        rhs: dest_reg,
        target_pc: next_label,
        flags: CmpInsFlags::default(),
        collation: name_collation(ctx),
    });

    // read type of table
    // skip if sqlite_schema.type != 'index' (index_str_reg)
    program.emit_column_or_rowid(sqlite_schema_cursor_id, 0, dest_reg);
    // if current column is not index then jump to Next
    program.emit_insn(Insn::Ne {
        lhs: index_str_reg,
        rhs: dest_reg,
        target_pc: next_label,
        flags: CmpInsFlags::default(),
        collation: CollationSeq::for_internal_values(),
    });

    program.emit_insn(Insn::RowId {
        cursor_id: sqlite_schema_cursor_id,
        dest: row_id_reg,
    });

    let label_once_end = program.allocate_label();
    program.emit_insn(Insn::Once {
        target_pc_when_reentered: label_once_end,
    });
    program.preassign_label_to_next_insn(label_once_end);

    if let Some((cdc_cursor_id, _)) = cdc_table {
        emit_cdc_delete(
            program,
            resolver,
            cdc_cursor_id,
            sqlite_table.columns(),
            sqlite_schema_cursor_id,
            row_id_reg,
            SQLITE_TABLEID,
        )?;
    }

    program.emit_insn(Insn::Delete {
        cursor_id: sqlite_schema_cursor_id,
        table_name: "sqlite_schema".into(),
        is_part_of_update: false,
    });

    program.preassign_label_to_next_insn(next_label);
    program.emit_insn(Insn::Next {
        cursor_id: sqlite_schema_cursor_id,
        pc_if_next: loop_start_label,
        fullscan: false,
        is_index: false,
    });

    program.preassign_label_to_next_insn(loop_end_label);
    if let Some((cdc_cursor_id, _)) = cdc_table {
        emit_cdc_autocommit_commit(program, resolver, Some(cdc_cursor_id))?;
    }

    Ok(())
}

/// Deletes the rows of a dropped table and of its indexes and triggers.
fn emit_drop_table_rows(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    table: &DropTable<'_>,
) -> Result<()> {
    emit_delete_rows_of_table(program, ctx, table)?;
    emit_delete_temp_triggers_on_table(program, ctx, table)?;
    Ok(())
}

/// Deletes every row whose `tbl_name` is the table: its own row and the
/// rows of its indexes and triggers.
fn emit_delete_rows_of_table(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    table: &DropTable<'_>,
) -> Result<()> {
    let resolver = ctx.resolver;
    let database_id = ctx.database_id;
    let stored_name = resolver.mangle_name(
        NamespaceRef {
            database_id,
            id: table.namespace,
        },
        table.name,
    );
    let cdc_table = prepare_cdc_if_necessary(
        program,
        resolver.schema(),
        database_id,
        Some(SQLITE_TABLEID),
    )?;

    let [null_reg, tbl_name_reg] = table.scratch_regs;
    program.emit_null(null_reg, None);
    let table_reg = program.emit_string8_new_reg(stored_name);
    program.mark_last_insn_constant();
    let _table_type = program.emit_string8_new_reg("trigger".to_string());
    program.mark_last_insn_constant();
    let row_id_reg = program.alloc_register();

    let schema_table = resolver
        .schema()
        .get_btree_table(NamespaceId::ROOT, SQLITE_TABLEID)
        .unwrap();
    let sqlite_schema_cursor_id_0 = ctx.sqlite_schema_cursor(program);

    //  1. Remove all entries from the schema table related to the table we are dropping (including triggers)
    //  loop to beginning of schema table
    let end_metadata_label = program.allocate_label();
    let metadata_loop = program.allocate_label();
    program.emit_insn(Insn::Rewind {
        cursor_id: sqlite_schema_cursor_id_0,
        pc_if_empty: end_metadata_label,
    });
    program.preassign_label_to_next_insn(metadata_loop);

    // start loop on schema table
    program.emit_column_or_rowid(sqlite_schema_cursor_id_0, 2, tbl_name_reg);
    let next_label = program.allocate_label();
    program.emit_insn(Insn::Ne {
        lhs: tbl_name_reg,
        rhs: table_reg,
        target_pc: next_label,
        flags: crate::vdbe::insn::CmpInsFlags::default(),
        collation: name_collation(ctx),
    });
    program.emit_insn(Insn::RowId {
        cursor_id: sqlite_schema_cursor_id_0,
        dest: row_id_reg,
    });
    if let Some((cdc_cursor_id, _)) = cdc_table {
        let table_type = program.emit_string8_new_reg("table".to_string()); // r4
        program.mark_last_insn_constant();

        let skip_cdc_label = program.allocate_label();

        let entry_type_reg = program.alloc_register();
        program.emit_column_or_rowid(sqlite_schema_cursor_id_0, 0, entry_type_reg);
        program.emit_insn(Insn::Ne {
            lhs: entry_type_reg,
            rhs: table_type,
            target_pc: skip_cdc_label,
            flags: crate::vdbe::insn::CmpInsFlags::default(),
            collation: crate::translate::collate::CollationSeq::for_internal_values(),
        });
        emit_cdc_delete(
            program,
            resolver,
            cdc_cursor_id,
            schema_table.columns(),
            sqlite_schema_cursor_id_0,
            row_id_reg,
            SQLITE_TABLEID,
        )?;
        program.preassign_label_to_next_insn(skip_cdc_label);
    }
    program.emit_insn(Insn::Delete {
        cursor_id: sqlite_schema_cursor_id_0,
        table_name: SQLITE_TABLEID.into(),
        is_part_of_update: false,
    });

    program.preassign_label_to_next_insn(next_label);
    program.emit_insn(Insn::Next {
        cursor_id: sqlite_schema_cursor_id_0,
        pc_if_next: metadata_loop,
        fullscan: false,
        is_index: false,
    });
    program.preassign_label_to_next_insn(end_metadata_label);
    // end of loop on schema table
    if let Some((cdc_cursor_id, _)) = cdc_table {
        emit_cdc_autocommit_commit(program, resolver, Some(cdc_cursor_id))?;
    }
    Ok(())
}

/// Deletes the rows of the triggers in the temp database that are on the
/// table, when the table is in another database.
fn emit_delete_temp_triggers_on_table(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    table: &DropTable<'_>,
) -> Result<()> {
    // SQLite removes temp triggers targeting the dropped table.
    // Enumerate the temp schema triggers at translate time (which is
    // safe because a concurrent DDL would bump the schema cookie and
    // force a reprepare) and emit per-trigger bytecode to delete only
    // the rows that should be removed. Filtering in the bytecode by
    // `tbl_name` alone is not enough: two triggers with the same
    // unqualified table name can live in the temp schema but point to
    // different databases (e.g. one on `main.t`, one on `temp.t` when a
    // shadow table exists). We must key on trigger name.
    let resolver = ctx.resolver;
    let database_id = ctx.database_id;
    if database_id != crate::TEMP_DB_ID && resolver.has_temp_database() {
        // A temp schema trigger targets the dropped db iff:
        //   - it explicitly qualifies with the dropped db, or
        //   - it is unqualified AND dropping from main AND temp has no
        //     shadow table of the same name (in which case the
        //     unqualified reference resolves to main).
        let temp_has_shadow = resolver.with_schema(crate::TEMP_DB_ID, |s| {
            s.get_table(NamespaceId::ROOT, table.name).is_some()
        });
        let trigger_names_to_drop: Vec<String> = resolver.with_schema(crate::TEMP_DB_ID, |s| {
            s.get_triggers_for_table(NamespaceId::ROOT, table.name)
                .filter(|trigger| match trigger.target_database_id {
                    Some(db_id) => db_id == database_id,
                    None => !temp_has_shadow && database_id == crate::MAIN_DB_ID,
                })
                .map(|trigger| trigger.name.clone())
                .collect()
        });

        if !trigger_names_to_drop.is_empty() {
            let temp_schema_cookie =
                program.begin_write_on_database(crate::TEMP_DB_ID, resolver)?;
            let temp_cursor = open_sqlite_schema_for_write(program, resolver, crate::TEMP_DB_ID);
            // Hoist the literal trigger names + `"trigger"` type
            // string into constant registers before the loop.
            let trigger_type_reg = program.emit_string8_new_reg("trigger".to_string());
            program.mark_last_insn_constant();
            let name_regs: Vec<usize> = trigger_names_to_drop
                .iter()
                .map(|name| {
                    let reg = program.emit_string8_new_reg(name.clone());
                    program.mark_last_insn_constant();
                    reg
                })
                .collect();

            let temp_end_label = program.allocate_label();
            let temp_loop_label = program.allocate_label();
            program.emit_insn(Insn::Rewind {
                cursor_id: temp_cursor,
                pc_if_empty: temp_end_label,
            });
            program.preassign_label_to_next_insn(temp_loop_label);
            let temp_next_label = program.allocate_label();
            let temp_delete_label = program.allocate_label();

            // Skip non-trigger rows (column 0 = type).
            let temp_type_reg = program.alloc_register();
            program.emit_column_or_rowid(temp_cursor, 0, temp_type_reg);
            program.emit_insn(Insn::Ne {
                lhs: temp_type_reg,
                rhs: trigger_type_reg,
                target_pc: temp_next_label,
                flags: crate::vdbe::insn::CmpInsFlags::default(),
                collation: crate::translate::collate::CollationSeq::for_internal_values(),
            });

            // Cascade-check name (column 1) against each trigger we
            // want to drop. First match jumps to the delete label. The
            // name column keeps the case that CREATE TRIGGER gave the name.
            let temp_name_reg = program.alloc_register();
            program.emit_column_or_rowid(temp_cursor, 1, temp_name_reg);
            for name_reg in &name_regs {
                program.emit_insn(Insn::Eq {
                    lhs: temp_name_reg,
                    rhs: *name_reg,
                    target_pc: temp_delete_label,
                    flags: crate::vdbe::insn::CmpInsFlags::default(),
                    collation: name_collation(ctx),
                });
            }
            // No name matched — skip the delete.
            program.emit_insn(Insn::Goto {
                target_pc: temp_next_label,
            });
            program.preassign_label_to_next_insn(temp_delete_label);
            program.emit_insn(Insn::Delete {
                cursor_id: temp_cursor,
                table_name: SQLITE_TABLEID.into(),
                is_part_of_update: false,
            });
            program.preassign_label_to_next_insn(temp_next_label);
            program.emit_insn(Insn::Next {
                cursor_id: temp_cursor,
                pc_if_next: temp_loop_label,
                fullscan: false,
                is_index: false,
            });
            program.preassign_label_to_next_insn(temp_end_label);
            // As in SQLite's `sqlite3DropTriggerPtr`. This also tells
            // ROLLBACK to restore the temp triggers that `DropTable`
            // removes from the in-memory temp schema.
            program.emit_insn(Insn::SetCookie {
                db: crate::TEMP_DB_ID,
                cookie: Cookie::SchemaVersion,
                value: (temp_schema_cookie + 1) as i32,
                p5: 0,
            });
        }
    }
    Ok(())
}

/// Writes the row of a new view.
fn emit_create_view_row(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    view: &CreateView<'_>,
) -> Result<()> {
    let resolver = ctx.resolver;
    let namespace = NamespaceRef {
        database_id: ctx.database_id,
        id: view.namespace,
    };
    let stored_name = resolver.mangle_name(namespace, view.written_name.as_str());
    let sql = create_view_sql(
        "VIEW",
        &resolver
            .name_in_sql(namespace, view.written_name)
            .as_ident(),
        view.columns,
        view.select,
    );

    let sqlite_schema_cursor_id = ctx.sqlite_schema_cursor(program);
    emit_schema_entry(
        program,
        resolver,
        sqlite_schema_cursor_id,
        None,
        SchemaEntryType::View,
        &stored_name,
        &stored_name,
        // A view has no B-tree.
        0,
        Some(sql),
    )?;

    Ok(())
}

/// Writes the row of a new materialized view.
fn emit_create_materialized_view_row(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    view: &CreateMaterializedView<'_>,
) -> Result<()> {
    let resolver = ctx.resolver;
    let namespace = NamespaceRef {
        database_id: ctx.database_id,
        id: view.namespace,
    };
    let stored_name = resolver.mangle_name(namespace, view.written_name.as_str());
    let sql = create_view_sql(
        "MATERIALIZED VIEW",
        &view.written_name.as_ident(),
        view.columns,
        view.select,
    );

    let sqlite_schema_cursor_id = ctx.sqlite_schema_cursor(program);
    emit_schema_entry(
        program,
        resolver,
        sqlite_schema_cursor_id,
        None,
        SchemaEntryType::View,
        &stored_name,
        &stored_name,
        view.root_reg,
        Some(sql),
    )?;

    Ok(())
}

/// Deletes the row of a view or materialized view.
fn emit_drop_view_row(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    view: &DropView<'_>,
) -> Result<()> {
    let namespace = NamespaceRef {
        database_id: ctx.database_id,
        id: view.namespace,
    };
    let sqlite_schema_cursor_id = ctx.sqlite_schema_cursor(program);

    let view_name_reg = program.alloc_register();
    let type_reg = program.alloc_register();
    let rowid_reg = ctx.sqlite_schema_rowid_reg(program);

    program.emit_insn(Insn::String8 {
        dest: view_name_reg,
        value: ctx.resolver.mangle_name(namespace, view.name),
    });
    program.emit_insn(Insn::String8 {
        dest: type_reg,
        value: "view".to_string(),
    });

    let end_loop_label = program.allocate_label();
    let loop_start_label = program.allocate_label();

    program.emit_insn(Insn::Rewind {
        cursor_id: sqlite_schema_cursor_id,
        pc_if_empty: end_loop_label,
    });
    program.preassign_label_to_next_insn(loop_start_label);

    // Column 0 is type, column 1 is name. The name column keeps the case
    // that CREATE VIEW gave the name, so compare it without case, as the
    // deletes of the rows of tables and indexes do.
    let col0_reg = program.alloc_register();
    let col1_reg = program.alloc_register();

    program.emit_column_or_rowid(sqlite_schema_cursor_id, 0, col0_reg);
    program.emit_column_or_rowid(sqlite_schema_cursor_id, 1, col1_reg);

    let skip_delete_label = program.allocate_label();

    program.emit_insn(Insn::Ne {
        lhs: col0_reg,
        rhs: type_reg,
        target_pc: skip_delete_label,
        flags: CmpInsFlags::default(),
        collation: CollationSeq::for_internal_values(),
    });
    program.emit_insn(Insn::Ne {
        lhs: col1_reg,
        rhs: view_name_reg,
        target_pc: skip_delete_label,
        flags: CmpInsFlags::default(),
        collation: name_collation(ctx),
    });
    program.emit_insn(Insn::RowId {
        cursor_id: sqlite_schema_cursor_id,
        dest: rowid_reg,
    });
    program.emit_insn(Insn::Delete {
        cursor_id: sqlite_schema_cursor_id,
        table_name: "sqlite_schema".into(),
        is_part_of_update: false,
    });

    program.preassign_label_to_next_insn(skip_delete_label);

    program.emit_insn(Insn::Next {
        cursor_id: sqlite_schema_cursor_id,
        pc_if_next: loop_start_label,
        fullscan: false,
        is_index: false,
    });

    program.preassign_label_to_next_insn(end_loop_label);

    Ok(())
}

/// The SQL text to store for a new view or materialized view.
fn create_view_sql(
    view_kind: &str,
    view_name: &str,
    columns: &[ast::IndexedColumn],
    select_stmt: &ast::Select,
) -> String {
    let columns_str = columns
        .iter()
        .map(|col| col.col_name.as_ident())
        .collect::<Vec<String>>()
        .join(", ");
    if !columns_str.is_empty() {
        return format!("CREATE {view_kind} {view_name} ({columns_str}) AS {select_stmt}");
    }
    format!("CREATE {view_kind} {view_name} AS {select_stmt}")
}

/// Writes the row of a new trigger.
fn emit_create_trigger_row(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    trigger: &CreateTrigger<'_>,
) -> Result<()> {
    let resolver = ctx.resolver;
    let namespace = NamespaceRef {
        database_id: ctx.database_id,
        id: trigger.namespace,
    };
    let sqlite_schema_cursor_id = ctx.sqlite_schema_cursor(program);
    emit_schema_entry(
        program,
        resolver,
        sqlite_schema_cursor_id,
        // Changes of triggers are not captured.
        None,
        SchemaEntryType::Trigger,
        // SQLite stores both names as the statement wrote them.
        &resolver.mangle_name(namespace, trigger.name),
        &resolver.mangle_name(trigger.table_namespace, trigger.table),
        // A trigger has no B-tree.
        0,
        Some(trigger.sql.to_string()),
    )
}

/// Deletes the row of a trigger.
fn emit_delete_trigger_row(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    trigger: &DropTrigger<'_>,
) {
    let namespace = NamespaceRef {
        database_id: ctx.database_id,
        id: trigger.namespace,
    };
    let sqlite_schema_cursor_id = ctx.sqlite_schema_cursor(program);

    let search_loop_label = program.allocate_label();
    let skip_non_trigger_label = program.allocate_label();
    let done_label = program.allocate_label();
    let rewind_done_label = program.allocate_label();

    program.emit_insn(Insn::Rewind {
        cursor_id: sqlite_schema_cursor_id,
        pc_if_empty: rewind_done_label,
    });

    program.preassign_label_to_next_insn(search_loop_label);

    let type_reg = program.alloc_register();
    let name_reg = program.alloc_register();
    program.emit_insn(Insn::Column {
        cursor_id: sqlite_schema_cursor_id,
        column: 0,
        dest: type_reg,
        default: None,
    });
    program.emit_insn(Insn::Column {
        cursor_id: sqlite_schema_cursor_id,
        column: 1,
        dest: name_reg,
        default: None,
    });

    let type_str_reg = program.emit_string8_new_reg("trigger".to_string());
    program.emit_insn(Insn::Ne {
        lhs: type_reg,
        rhs: type_str_reg,
        target_pc: skip_non_trigger_label,
        flags: CmpInsFlags::default(),
        collation: CollationSeq::for_internal_values(),
    });

    // The name column keeps the case that CREATE TRIGGER gave the name.
    let trigger_name_str_reg =
        program.emit_string8_new_reg(ctx.resolver.mangle_name(namespace, trigger.name));
    program.emit_insn(Insn::Ne {
        lhs: name_reg,
        rhs: trigger_name_str_reg,
        target_pc: skip_non_trigger_label,
        flags: CmpInsFlags::default(),
        collation: name_collation(ctx),
    });

    program.emit_insn(Insn::Delete {
        cursor_id: sqlite_schema_cursor_id,
        table_name: SQLITE_TABLEID.into(),
        is_part_of_update: false,
    });
    program.emit_insn(Insn::Goto {
        target_pc: done_label,
    });

    program.preassign_label_to_next_insn(skip_non_trigger_label);
    program.emit_insn(Insn::Next {
        cursor_id: sqlite_schema_cursor_id,
        pc_if_next: search_loop_label,
        fullscan: false,
        is_index: false,
    });

    program.preassign_label_to_next_insn(done_label);
    program.preassign_label_to_next_insn(rewind_done_label);
}

/// Writes the row of a new virtual table.
fn emit_create_virtual_table_row(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    table: &CreateVirtualTable<'_>,
) -> Result<()> {
    let resolver = ctx.resolver;
    let sqlite_schema_cursor_id = ctx.sqlite_schema_cursor(program);
    let cdc_table = prepare_cdc_if_necessary(
        program,
        resolver.schema(),
        ctx.database_id,
        Some(SQLITE_TABLEID),
    )?;
    emit_schema_entry(
        program,
        resolver,
        sqlite_schema_cursor_id,
        cdc_table.map(|x| x.0),
        SchemaEntryType::Table,
        table.name,
        table.name,
        // A virtual table has no B-tree.
        0,
        Some(table.sql.to_string()),
    )
}

/// A table in which ANALYZE stores statistics.
#[derive(Clone, Copy)]
pub(crate) enum StatsTable {
    /// `sqlite_stat1`, a table of SQLite in a database of each dialect. sqlite3 reads its
    /// row, so the row has the text that SQLite writes for it.
    SqliteStat1,
    /// The table of the column statistics. Only ANALYZE of the SQLite frontend makes it.
    ColumnStats,
}

impl StatsTable {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::SqliteStat1 => crate::stats::STATS_TABLE,
            Self::ColumnStats => crate::column_stats::COLUMN_STATS_TABLE,
        }
    }

    /// The text of the row of `sqlite_schema` for the table.
    fn sql(self) -> &'static str {
        match self {
            Self::SqliteStat1 => "CREATE TABLE sqlite_stat1(tbl,idx,stat)",
            Self::ColumnStats => {
                "CREATE TABLE __turso_internal_stats(tbl TEXT,kind TEXT,name TEXT,format INTEGER,stat BLOB)"
            }
        }
    }
}

/// Writes the row of the new statistics table `stats_table`, whose root page is in
/// `root_reg`. Returns the table for a cursor that the statement opens on `root_reg`: the
/// root page of the returned table is 0, because no page has a number at this time.
pub(crate) fn emit_create_stats_table_row(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    database_id: usize,
    root_reg: usize,
    stats_table: StatsTable,
) -> Result<BTreeTable> {
    let sql = stats_table.sql();
    let table = engine_table_before_load(resolver, database_id, sql)?;
    let sqlite_schema_cursor_id = open_sqlite_schema_for_write(program, resolver, database_id);
    emit_schema_entry(
        program,
        resolver,
        sqlite_schema_cursor_id,
        None,
        SchemaEntryType::Table,
        stats_table.name(),
        stats_table.name(),
        root_reg,
        Some(sql.to_string()),
    )?;
    Ok(table)
}

/// A table that the engine makes for itself, built from the text `sql` of the row that
/// the same statement writes for it. The statement needs the table for a cursor before
/// a load reads the row. The root page of the table is 0.
fn engine_table_before_load(
    resolver: &Resolver,
    database_id: usize,
    sql: &str,
) -> Result<BTreeTable> {
    resolver.with_schema(database_id, |schema| {
        resolver
            .catalog
            .dialect
            .stored_sql()
            .parse_table_sql(schema, sql, 0)
    })
}

/// Opens `sqlite_schema` of the given database for writing and returns the
/// cursor.
pub(crate) fn open_sqlite_schema_for_write(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    database_id: usize,
) -> usize {
    let cursor_id = alloc_sqlite_schema_cursor(program, resolver, database_id);
    emit_open_sqlite_schema_cursor(program, cursor_id, database_id);
    cursor_id
}

/// Gives a cursor for writing `sqlite_schema` of the given database its
/// number, without opening it.
pub(crate) fn alloc_sqlite_schema_cursor(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    database_id: usize,
) -> usize {
    let sqlite_schema = resolver.with_schema(database_id, |s| {
        s.get_btree_table(NamespaceId::ROOT, SQLITE_TABLEID)
            .expect("every database has sqlite_schema")
    });
    program.alloc_cursor_id(CursorType::BTreeTable(sqlite_schema))
}

/// Opens a cursor that [`alloc_sqlite_schema_cursor`] gave a number.
pub(crate) fn emit_open_sqlite_schema_cursor(
    program: &mut ProgramBuilder,
    cursor_id: usize,
    database_id: usize,
) {
    program.emit_insn(Insn::OpenWrite {
        cursor_id,
        root_page: RegisterOrLiteral::Literal(SQLITE_SCHEMA_ROOT_PAGE),
        db: database_id,
    });
}

/// `sqlite_schema` is at the first page of every database.
const SQLITE_SCHEMA_ROOT_PAGE: i64 = 1;

#[expect(clippy::too_many_arguments)]
pub(crate) fn emit_schema_entry(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    sqlite_schema_cursor_id: usize,
    cdc_table_cursor_id: Option<usize>,
    entry_type: SchemaEntryType,
    name: &str,
    tbl_name: &str,
    root_page_reg: usize,
    sql: Option<String>,
) -> Result<()> {
    let rowid_reg = program.alloc_register();
    program.emit_insn(Insn::NewRowid {
        cursor: sqlite_schema_cursor_id,
        rowid_reg,
        prev_largest_reg: 0,
    });

    let type_reg = program.emit_string8_new_reg(entry_type.as_str().to_string());
    program.emit_string8_new_reg(name.to_string());
    program.emit_string8_new_reg(tbl_name.to_string());

    let table_root_reg = program.alloc_register();
    if root_page_reg == 0 {
        program.emit_insn(Insn::Integer {
            dest: table_root_reg,
            value: 0, // virtual tables in sqlite always have rootpage=0
        });
    } else {
        program.emit_insn(Insn::Copy {
            src_reg: root_page_reg,
            dst_reg: table_root_reg,
            extra_amount: 0,
        });
    }

    let sql_reg = program.alloc_register();
    if let Some(sql) = sql {
        program.emit_string8(sql, sql_reg);
    } else {
        program.emit_null(sql_reg, None);
    }

    let record_reg = program.alloc_register();
    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(type_reg),
        count: to_u32(5),
        dest_reg: to_u32(record_reg),
        index_name: None,
        affinity_str: None,
    });

    program.emit_insn(Insn::Insert {
        cursor: sqlite_schema_cursor_id,
        key_reg: rowid_reg,
        record_reg,
        flag: InsertFlags::new(),
        table_name: tbl_name.into(),
    });

    if let Some(cdc_table_cursor_id) = cdc_table_cursor_id {
        let after_record_reg = if program.capture_data_changes_info().has_after() {
            Some(record_reg)
        } else {
            None
        };
        emit_cdc_insns(
            program,
            resolver,
            OperationMode::INSERT,
            cdc_table_cursor_id,
            rowid_reg,
            None,
            after_record_reg,
            None,
            SQLITE_TABLEID,
        )?;
        emit_cdc_autocommit_commit(program, resolver, Some(cdc_table_cursor_id))?;
    }
    Ok(())
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum SchemaEntryType {
    Table,
    Index,
    View,
    Trigger,
}

impl SchemaEntryType {
    fn as_str(&self) -> &'static str {
        match self {
            SchemaEntryType::Table => "table",
            SchemaEntryType::Index => "index",
            SchemaEntryType::View => "view",
            SchemaEntryType::Trigger => "trigger",
        }
    }
}
