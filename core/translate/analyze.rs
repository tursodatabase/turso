use crate::cdc::{
    CaptureDataChangesExt, TURSO_CDC_DEFAULT_TABLE_NAME, TURSO_CDC_VERSION_TABLE_NAME,
};
use crate::column_stats::{
    self, ColumnSpec, ColumnStatsScanSpec, COLUMN_STATS_FORMAT, COLUMN_STATS_TABLE, KIND_COLUMN,
    KIND_ROW_SAMPLE, ROW_SAMPLE_FORMAT,
};
use crate::namespace::{NamespaceId, NamespaceRef};
use crate::sync::Arc;
use crate::translate::collate::{CollationSeq, TextCollation};
use crate::translate::emitter::emit_jump_if_other_spelling;
use crate::translate::expr::{emit_stored_column, maybe_apply_affinity};

use crate::ast;
use crate::connection::{CompiledSetting, ListedOption};
use crate::{
    bail_error, bail_parse_error,
    function::{Func, FuncCtx, ScalarFunc},
    schema::{BTreeTable, Column, Index, RESERVED_TABLE_PREFIXES, SYNC_TABLE_PREFIX},
    storage::pager::CreateBTreeFlags,
    translate::{
        catalog::CatalogContext,
        emitter::Resolver,
        schema::{emit_create_stats_table_row, StatsTable},
    },
    util::normalize_ident,
    vdbe::{
        affinity::Affinity,
        builder::{CursorType, ProgramBuilder},
        insn::{to_u32, CmpInsFlags, Cookie, InsertFlags, Insn, RegisterOrLiteral},
        CursorID,
    },
    Connection, Result,
};

/// One option of `PRAGMA analyze_options`. The pragma holds a list of these
/// names, so a new behavior of ANALYZE needs a new name here and not a new
/// pragma. The name of an option in SQL is the name of its variant in
/// snake case.
///
/// A name says what ANALYZE collects and how it reads the data, and a name
/// keeps its meaning in later versions. A different way to collect the same
/// statistics, for example from a sample of the pages, gets a new name with
/// the same first words. A change that applies to each scan of ANALYZE, for
/// example a scan that does not hold the write lock, gets a name of its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq, strum::EnumIter, strum::EnumString, strum::Display)]
#[strum(serialize_all = "snake_case", ascii_case_insensitive)]
pub(super) enum AnalyzeOption {
    /// ANALYZE also collects the statistics of each column of each table.
    /// It reads each row of each table.
    ColumnStatsFullScan,
    /// ANALYZE also stores the row sample of each table that gets one
    /// ([column_stats::RowSample]). It reads each row of each table.
    RowSampleFullScan,
}

impl ListedOption for AnalyzeOption {
    const SUBJECT: &'static str = "ANALYZE";

    fn setting(self) -> CompiledSetting {
        match self {
            Self::ColumnStatsFullScan => CompiledSetting::AnalyzeColumnStatsFullScan,
            Self::RowSampleFullScan => CompiledSetting::AnalyzeRowSampleFullScan,
        }
    }
}

/// A table paired with an optional specific index to analyze.
type AnalyzeTarget = (Arc<BTreeTable>, Option<Arc<Index>>);

/// Resolve the target database_id and collect analyze targets from the QualifiedName.
///
/// ANALYZE can target:
/// - Nothing (None): analyze all tables in main (database_id = 0)
/// - A database name ("main", "temp", "aux"): analyze all tables in that database
/// - A table name: analyze all indexes on that table
/// - A qualified table name (db.table): analyze in the specified database
/// - An index name: analyze just that index
fn resolve_analyze_targets(
    target_opt: &Option<ast::QualifiedName>,
    resolver: &CatalogContext,
) -> Result<(NamespaceRef, Vec<AnalyzeTarget>)> {
    match target_opt {
        Some(target) => {
            let normalized = normalize_ident(resolver.schema().ident_rules(), target.name.as_str());

            // If db_name is specified, resolve to that database
            if let Some(db_name) = &target.namespace {
                let namespace = resolver.resolve_namespace(target)?;
                let db_normalized =
                    normalize_ident(resolver.schema().ident_rules(), db_name.as_str());

                // "ANALYZE db.table" — the name part is the table/index
                // But first check if the name is actually a database name too (shouldn't be with db_name set)
                let targets = resolve_targets_in_db(&normalized, namespace, resolver)?;
                if targets.is_empty() {
                    bail_error!(
                        UndefinedTable,
                        "no such table or index: {}.{}",
                        db_normalized,
                        normalized
                    );
                }
                return Ok((namespace, targets));
            }

            // No db_name — check if the name is a database name first
            if normalized.eq_ignore_ascii_case("main") {
                let namespace = NamespaceRef::root_of(crate::MAIN_DB_ID);
                let targets = collect_all_tables_in_db(namespace, resolver);
                return Ok((namespace, targets));
            }

            // Check if it's the temp or an attached database name
            if let Some(db_id) = resolver
                .namespace_database_id(&normalized)
                .filter(|&db_id| db_id != crate::MAIN_DB_ID)
            {
                let namespace = NamespaceRef::root_of(db_id);
                let targets = collect_all_tables_in_db(namespace, resolver);
                return Ok((namespace, targets));
            }

            // Like SQLite, look the name up as an index before a table, in the
            // same database order as other unqualified names (temp first).
            let index_namespace = resolver
                .find_existing_index(target)?
                .unwrap_or(NamespaceRef::root_of(crate::MAIN_DB_ID));
            if let Some(target) = find_index_target(&normalized, index_namespace, resolver) {
                return Ok((index_namespace, vec![target]));
            }
            let table_namespace = resolver
                .find_existing_table(target)?
                .unwrap_or(NamespaceRef::root_of(crate::MAIN_DB_ID));
            let targets = resolve_targets_in_db(&normalized, table_namespace, resolver)?;
            if targets.is_empty() {
                bail_error!(UndefinedTable, "no such table or index: {}", target.name);
            }
            Ok((table_namespace, targets))
        }
        None => {
            // ANALYZE with no target — analyze all tables in main
            let namespace = NamespaceRef::root_of(crate::MAIN_DB_ID);
            let targets = collect_all_tables_in_db(namespace, resolver);
            Ok((namespace, targets))
        }
    }
}

/// Collect all user tables in the given database.
fn collect_all_tables_in_db(
    namespace: NamespaceRef,
    resolver: &CatalogContext,
) -> Vec<AnalyzeTarget> {
    resolver.with_schema(namespace.database_id, |schema| {
        schema
            .tables(namespace.id)
            .filter_map(|table| {
                let name = table.name();
                if RESERVED_TABLE_PREFIXES.iter().any(|prefix| {
                    name.get(..prefix.len())
                        .is_some_and(|start| start.eq_ignore_ascii_case(prefix))
                }) {
                    return None;
                }
                table.btree().map(|bt| (bt, None))
            })
            .collect()
    })
}

/// Resolve a name as a table or index within a specific database.
fn resolve_targets_in_db(
    name: &str,
    namespace: NamespaceRef,
    resolver: &CatalogContext,
) -> Result<Vec<AnalyzeTarget>> {
    // Try as a table first
    let table_opt: Option<Arc<BTreeTable>> = resolver.with_schema(namespace.database_id, |s| {
        s.get_btree_table(namespace.id, name)
    });
    if let Some(table) = table_opt {
        return Ok(vec![(table, None)]);
    }

    if let Some(target) = find_index_target(name, namespace, resolver) {
        return Ok(vec![target]);
    }

    Ok(vec![])
}

fn find_index_target(
    name: &str,
    namespace: NamespaceRef,
    resolver: &CatalogContext,
) -> Option<AnalyzeTarget> {
    resolver.with_schema(namespace.database_id, |schema| {
        let index = schema.get_index_by_name(namespace.id, name)?;
        let table = schema.get_btree_table(namespace.id, &index.table_name)?;
        Some((table, Some(index.clone())))
    })
}

pub(super) fn translate_analyze(
    target_opt: Option<ast::QualifiedName>,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    connection: &Connection,
) -> Result<()> {
    // Resolve the target database and collect analyze targets.
    let (namespace, analyze_targets) = resolve_analyze_targets(&target_opt, &resolver.catalog)?;
    let database_id = namespace.database_id;

    // The column statistics are for the tables of the main database only: a
    // row of the statistics has the name of its table, and no database.
    // ANALYZE of one index does today's work only.
    let stores_column_stats = connection.listed_option(AnalyzeOption::ColumnStatsFullScan);
    let stores_row_samples = connection.listed_option(AnalyzeOption::RowSampleFullScan);
    // One scan of a table gives the statistics of its columns and its row
    // sample.
    let collects_column_stats = (stores_column_stats || stores_row_samples)
        && namespace == NamespaceRef::root_of(crate::MAIN_DB_ID)
        && analyze_targets.iter().any(|(_, index)| index.is_none());
    if collects_column_stats {
        let has_other_shape = resolver.with_schema(database_id, |schema| {
            schema
                .get_btree_table(NamespaceId::ROOT, COLUMN_STATS_TABLE)
                .is_some_and(|table| !column_stats::has_known_shape(&table))
        });
        if has_other_shape {
            // The statement does not drop the table: a later version of
            // Turso can have statistics in it.
            bail_parse_error!(
                "the table {COLUMN_STATS_TABLE} does not have the columns of this version of Turso. Drop the table, and then run ANALYZE again"
            );
        }
    }

    // Register a write transaction for the target database so that the
    // epilogue emits a Transaction instruction (which starts the MVCC
    // exclusive transaction required by OpenWrite on sqlite_schema).
    program.begin_write_on_database(database_id, resolver)?;
    program.begin_write_operation()?;

    // This is emitted early because SQLite does, and thus generated VDBE matches a bit closer.
    let null_reg = program.alloc_register();
    program.emit_insn(Insn::Null {
        dest: null_reg,
        dest_end: None,
    });

    // Count the number of rows in the target table(s), and insert into sqlite_stat1.
    let stat_cursor =
        emit_open_stats_table(program, resolver, database_id, StatsTable::SqliteStat1)?;
    let column_stats_cursor = if collects_column_stats {
        // A connection takes the column statistics from the schema of the
        // database, and reads their table only for a schema that it reads
        // from the database file. So the statement changes the schema version
        // as a DDL statement does: its commit gives the schema of this
        // connection, with the new statistics, to each other connection, and
        // a different process reads the schema and the table again.
        let schema_version = resolver.with_schema(database_id, |s| s.schema_version);
        program.emit_insn(Insn::SetCookie {
            db: database_id,
            cookie: Cookie::SchemaVersion,
            value: schema_version as i32 + 1,
            p5: 0,
        });
        Some(emit_open_stats_table(
            program,
            resolver,
            database_id,
            StatsTable::ColumnStats,
        )?)
    } else {
        None
    };

    for (target_table, target_index) in analyze_targets {
        if !target_table.has_rowid {
            bail_parse_error!("ANALYZE on tables without rowid is not supported");
        }

        // Remove existing stat rows for this target before inserting fresh ones.
        let rewind_done = program.allocate_label();
        program.emit_insn(Insn::Rewind {
            cursor_id: stat_cursor,
            pc_if_empty: rewind_done,
        });
        let loop_start = program.allocate_label();
        program.preassign_label_to_next_insn(loop_start);

        let tbl_col_reg = program.alloc_register();
        program.emit_insn(Insn::Column {
            cursor_id: stat_cursor,
            column: 0,
            dest: tbl_col_reg,
            default: None,
        });
        // The rows of sqlite_stat1 have the names of tables and indexes as
        // the CREATE statements wrote them, as in SQLite. A row that an
        // older Turso version wrote has the normalized names, so the deletes
        // find the rows of both spellings.
        let mangled_table_name = resolver.mangle_name(namespace, target_table.name.as_str());
        let normalized_table_name = resolver.mangle_name(namespace, &target_table.name.key());
        let target_tbl_reg = program.alloc_register();
        program.emit_insn(Insn::String8 {
            value: normalized_table_name.clone(),
            dest: target_tbl_reg,
        });
        program.mark_last_insn_constant();

        let skip_label = program.allocate_label();
        let table_matches_label = program.allocate_label();
        emit_jump_if_other_spelling(
            program,
            tbl_col_reg,
            &mangled_table_name,
            &normalized_table_name,
            table_matches_label,
        );
        program.emit_insn(Insn::Ne {
            lhs: tbl_col_reg,
            rhs: target_tbl_reg,
            target_pc: skip_label,
            flags: Default::default(),
            collation: CollationSeq::for_internal_values(),
        });
        program.preassign_label_to_next_insn(table_matches_label);

        if let Some(idx) = target_index.clone() {
            let idx_col_reg = program.alloc_register();
            program.emit_insn(Insn::Column {
                cursor_id: stat_cursor,
                column: 1,
                dest: idx_col_reg,
                default: None,
            });
            let normalized_index_name = idx.name.key();
            let target_idx_reg = program.alloc_register();
            program.emit_insn(Insn::String8 {
                value: normalized_index_name.clone(),
                dest: target_idx_reg,
            });
            program.mark_last_insn_constant();
            let index_matches_label = program.allocate_label();
            emit_jump_if_other_spelling(
                program,
                idx_col_reg,
                idx.name.as_str(),
                &normalized_index_name,
                index_matches_label,
            );
            program.emit_insn(Insn::Ne {
                lhs: idx_col_reg,
                rhs: target_idx_reg,
                target_pc: skip_label,
                flags: Default::default(),
                collation: CollationSeq::for_internal_values(),
            });
            program.preassign_label_to_next_insn(index_matches_label);
            let rowid_reg = program.alloc_register();
            program.emit_insn(Insn::RowId {
                cursor_id: stat_cursor,
                dest: rowid_reg,
            });
            program.emit_insn(Insn::Delete {
                cursor_id: stat_cursor,
                table_name: "sqlite_stat1".into(),
                is_part_of_update: false,
            });
            program.emit_insn(Insn::Next {
                cursor_id: stat_cursor,
                pc_if_next: loop_start,
                fullscan: false,
                is_index: false,
            });
        } else {
            let rowid_reg = program.alloc_register();
            program.emit_insn(Insn::RowId {
                cursor_id: stat_cursor,
                dest: rowid_reg,
            });
            program.emit_insn(Insn::Delete {
                cursor_id: stat_cursor,
                table_name: "sqlite_stat1".into(),
                is_part_of_update: false,
            });
            program.emit_insn(Insn::Next {
                cursor_id: stat_cursor,
                pc_if_next: loop_start,
                fullscan: false,
                is_index: false,
            });
        }

        program.preassign_label_to_next_insn(skip_label);
        program.emit_insn(Insn::Next {
            cursor_id: stat_cursor,
            pc_if_next: loop_start,
            fullscan: false,
            is_index: false,
        });
        program.preassign_label_to_next_insn(rewind_done);

        let target_cursor = program.alloc_cursor_id(CursorType::BTreeTable(target_table.clone()));
        program.emit_insn(Insn::OpenRead {
            cursor_id: target_cursor,
            root_page: target_table.root_page,
            db: database_id,
        });
        let tablename_reg = program.alloc_register();
        program.emit_insn(Insn::String8 {
            value: mangled_table_name.clone(),
            dest: tablename_reg,
        });
        program.mark_last_insn_constant();
        // Emit index stats for this table (or for a single index target).
        let is_specific_index_target = target_index.is_some();
        let indexes: Vec<Arc<Index>> = match target_index {
            Some(idx) => vec![idx],
            None => resolver.with_schema(database_id, |s| {
                s.get_indices(namespace.id, target_table.name.as_str())
                    .filter(|idx| idx.index_method.is_none()) // skip custom for now
                    .cloned()
                    .collect()
            }),
        };
        // Match SQLite: emit the table-level sqlite_stat1 row only when ANALYZE
        // targets a table and there are no non-partial indexes contributing stats.
        let emit_table_stat =
            !is_specific_index_target && !indexes.iter().any(|index| index.where_clause.is_none());
        if emit_table_stat {
            let indexname_reg = program.alloc_register();
            let stat_text_reg = program.alloc_register();
            let record_reg = program.alloc_register();
            let count_reg = program.alloc_register();
            program.emit_insn(Insn::Count {
                cursor_id: target_cursor,
                target_reg: count_reg,
                exact: true,
            });
            let after_insert = program.allocate_label();
            program.emit_insn(Insn::IfNot {
                reg: count_reg,
                target_pc: after_insert,
                jump_if_null: false,
            });
            program.emit_insn(Insn::Null {
                dest: indexname_reg,
                dest_end: None,
            });
            // stat = CAST(count AS TEXT)
            program.emit_insn(Insn::Copy {
                src_reg: count_reg,
                dst_reg: stat_text_reg,
                extra_amount: 0,
            });
            program.emit_insn(Insn::Cast {
                reg: stat_text_reg,
                affinity: Affinity::Text,
            });
            program.emit_insn(Insn::MakeRecord {
                start_reg: to_u32(tablename_reg),
                count: to_u32(3),
                dest_reg: to_u32(record_reg),
                index_name: None,
                affinity_str: None,
            });
            let rowid_reg = program.alloc_register();
            program.emit_insn(Insn::NewRowid {
                cursor: stat_cursor,
                rowid_reg,
                prev_largest_reg: 0,
            });
            // FIXME: SQLite sets OPFLAG_APPEND on the insert, but that's not supported in turso right now.
            // SQLite doesn't emit the table name, but like... why not?
            program.emit_insn(Insn::Insert {
                cursor: stat_cursor,
                key_reg: rowid_reg,
                record_reg,
                flag: Default::default(),
                table_name: "sqlite_stat1".into(),
            });
            program.preassign_label_to_next_insn(after_insert);
        }
        for index in indexes {
            emit_index_stats(
                program,
                stat_cursor,
                &mangled_table_name,
                &index,
                database_id,
            );
        }
        // After the work of plain ANALYZE, which has registers that must
        // stay side by side.
        if let (Some(column_stats_cursor), false) = (column_stats_cursor, is_specific_index_target)
        {
            emit_column_stats(
                program,
                column_stats_cursor,
                target_cursor,
                &target_table,
                connection.mv_store_for_db(database_id).is_some(),
                stores_column_stats,
                stores_row_samples,
            );
        }
    }

    // FIXME: Emit LoadAnalysis
    // FIXME: Emit Expire
    Ok(())
}

/// Opens the statistics table `stats_table` of the database for writing, and
/// returns its cursor. If the database does not have the table, the statement
/// makes it first.
fn emit_open_stats_table(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    database_id: usize,
    stats_table: StatsTable,
) -> Result<CursorID> {
    // How the statement gets the BTreeTable for the cursor and the root page
    // for the instruction depends on whether the table exists.
    let existing: Option<Arc<BTreeTable>> = resolver.with_schema(database_id, |s| {
        s.get_btree_table(NamespaceId::ROOT, stats_table.name())
    });
    let (table, root_page) = if let Some(table) = existing {
        let root_page = RegisterOrLiteral::Literal(table.root_page);
        (table, root_page)
    } else {
        // FIXME: Emit ReadCookie 0 3 2
        // FIXME: Emit If 3 +2 0
        // FIXME: Emit SetCookie 0 2 4
        // FIXME: Emit SetCookie 0 5 1

        // See the large comment in schema.rs:translate_create_table about
        // deviating from SQLite codegen, as the same deviation is being done
        // here.

        // TODO: this code half-copies translate_create_table, because there's
        // no way to get the table_root_reg back out, and it's needed for later
        // codegen to open the table we just created.  It's worth a future
        // refactoring to remove the duplication one the rest of ANALYZE is
        // implemented.
        let table_root_reg = program.alloc_register();
        program.emit_insn(Insn::CreateBtree {
            db: database_id,
            root: table_root_reg,
            flags: CreateBTreeFlags::new_table(),
        });
        // The root page of this table is 0. That is not its root page, but the cursor
        // gets the root page from the register.
        let table = Arc::new(emit_create_stats_table_row(
            program,
            resolver,
            database_id,
            table_root_reg,
            stats_table,
        )?);

        program.emit_insn(Insn::ParseSchema {
            db: database_id,
            where_clause: Some(format!(
                "tbl_name = '{}' AND type != 'trigger'",
                stats_table.name()
            )),
            trigger_target_database_id: None,
        });

        // Bump schema cookie so subsequent statements reparse schema.
        let schema_version = resolver.with_schema(database_id, |s| s.schema_version);
        program.emit_insn(Insn::SetCookie {
            db: database_id,
            cookie: Cookie::SchemaVersion,
            value: schema_version as i32 + 1,
            p5: 0,
        });
        (table, RegisterOrLiteral::Register(table_root_reg))
    };

    let cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(table));
    program.emit_insn(Insn::OpenWrite {
        cursor_id,
        root_page,
        db: database_id,
    });
    Ok(cursor_id)
}

/// Emit the code that replaces the column statistics and the row sample of
/// `table`: delete the rows of the table from the statistics table, read
/// each row of the table through `table_cursor`, and write one row for each
/// column that gets statistics (with `stores_column_stats`) and one row for
/// the row sample if the table gets one (with `stores_row_sample`). An empty
/// table gets no rows.
fn emit_column_stats(
    program: &mut ProgramBuilder,
    stats_cursor: CursorID,
    table_cursor: CursorID,
    table: &BTreeTable,
    uses_mvcc: bool,
    stores_column_stats: bool,
    stores_row_sample: bool,
) {
    // Delete each row of the table, of each kind: the rows are older than
    // the statistics that this statement writes.
    emit_column_stats_rows_change(
        program,
        stats_cursor,
        table.name.as_str(),
        ColumnStatsChange::DeleteTable,
        uses_mvcc,
    );

    // A table of the engine, of CDC or of sync gets no statistics: the engine
    // writes it, and its statistics are out of date after each statement.
    // The CDC table of the connection can have a name that the user selected.
    let name = table.name.as_str();
    let is_engine_table = crate::schema::is_system_table(name)
        || name.starts_with(SYNC_TABLE_PREFIX)
        || [TURSO_CDC_DEFAULT_TABLE_NAME, TURSO_CDC_VERSION_TABLE_NAME].contains(&name)
        || program
            .capture_data_changes_info()
            .table()
            .is_some_and(|cdc_table| name.eq_ignore_ascii_case(cdc_table));
    if is_engine_table {
        return;
    }
    let columns: Vec<(usize, &Column, ColumnSpec)> = table
        .columns()
        .iter()
        .enumerate()
        .filter_map(|(position, column)| Some((position, column, ColumnSpec::of(column)?)))
        .collect();
    if columns.is_empty() {
        return;
    }

    program.emit_insn(Insn::ColumnStatsInit {
        scan: Box::new(ColumnStatsScanSpec {
            table: name.to_string(),
            columns: columns
                .iter()
                .map(|(_, column, spec)| (column.name.clone(), *spec))
                .collect(),
        }),
    });
    let values_reg = program.alloc_registers(columns.len());
    let scan_done = program.allocate_label();
    program.emit_insn(Insn::Rewind {
        cursor_id: table_cursor,
        pc_if_empty: scan_done,
    });
    let scan_loop = program.allocate_label();
    program.preassign_label_to_next_insn(scan_loop);
    for (i, (position, column, _)) in columns.iter().enumerate() {
        // The value as a statement reads it: the rowid for its alias, the
        // DEFAULT for a row that is older than its column, and a REAL for an
        // integer that a REAL column stores.
        emit_stored_column(program, table_cursor, *position, values_reg + i);
        maybe_apply_affinity(column, values_reg + i, program);
    }
    program.emit_insn(Insn::ColumnStatsStep {
        start_reg: values_reg,
    });
    program.emit_insn(Insn::Next {
        cursor_id: table_cursor,
        pc_if_next: scan_loop,
        fullscan: true,
        is_index: false,
    });
    program.preassign_label_to_next_insn(scan_done);

    // The registers of a row of the statistics table: tbl, kind, name,
    // format, stat.
    let row_reg = program.alloc_registers(5);
    let record_reg = program.alloc_register();
    let rowid_reg = program.alloc_register();
    program.emit_string8(table.name.as_str().to_string(), row_reg);
    program.emit_string8(KIND_COLUMN.to_string(), row_reg + 1);
    program.emit_int(COLUMN_STATS_FORMAT, row_reg + 3);
    let inserts_done = program.allocate_label();
    let stored_columns = if stores_column_stats {
        columns.as_slice()
    } else {
        &[]
    };
    for (i, (_, column, _)) in stored_columns.iter().enumerate() {
        program.emit_insn(Insn::ColumnStatsGet {
            column: i,
            dest: row_reg + 4,
        });
        // The scan got no row.
        program.emit_insn(Insn::IsNull {
            reg: row_reg + 4,
            target_pc: inserts_done,
        });
        program.emit_insn(Insn::String8 {
            value: column.name.clone(),
            dest: row_reg + 2,
        });
        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(row_reg),
            count: to_u32(5),
            dest_reg: to_u32(record_reg),
            index_name: None,
            affinity_str: None,
        });
        program.emit_insn(Insn::NewRowid {
            cursor: stats_cursor,
            rowid_reg,
            prev_largest_reg: 0,
        });
        program.emit_insn(Insn::Insert {
            cursor: stats_cursor,
            key_reg: rowid_reg,
            record_reg,
            flag: Default::default(),
            table_name: COLUMN_STATS_TABLE.into(),
        });
    }
    program.preassign_label_to_next_insn(inserts_done);
    if !stores_row_sample {
        return;
    }

    // The row of the row sample: the name of the table, the kind, an empty
    // name, the format, and the sample.
    let no_row_sample = program.allocate_label();
    program.emit_insn(Insn::RowSampleGet { dest: row_reg + 4 });
    // The table gets no row sample.
    program.emit_insn(Insn::IsNull {
        reg: row_reg + 4,
        target_pc: no_row_sample,
    });
    program.emit_string8(KIND_ROW_SAMPLE.to_string(), row_reg + 1);
    program.emit_string8(String::new(), row_reg + 2);
    program.emit_int(ROW_SAMPLE_FORMAT, row_reg + 3);
    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(row_reg),
        count: to_u32(5),
        dest_reg: to_u32(record_reg),
        index_name: None,
        affinity_str: None,
    });
    program.emit_insn(Insn::NewRowid {
        cursor: stats_cursor,
        rowid_reg,
        prev_largest_reg: 0,
    });
    program.emit_insn(Insn::Insert {
        cursor: stats_cursor,
        key_reg: rowid_reg,
        record_reg,
        flag: Default::default(),
        table_name: COLUMN_STATS_TABLE.into(),
    });
    program.preassign_label_to_next_insn(no_row_sample);
}

/// Emit VDBE code to gather and insert statistics for a single index.
///
/// This uses the stat_init/stat_push/stat_get functions to collect statistics.
/// The bytecode scans the index in sorted order, comparing columns to detect
/// when prefixes change, and calls stat_push with the change index.
///
/// The stat string format is: "total avg1 avg2 avg3"
/// where avgN = ceil(total / distinctN) = average rows per distinct prefix
fn emit_index_stats(
    program: &mut ProgramBuilder,
    stat_cursor: usize,
    mangled_table_name: &str,
    index: &Arc<Index>,
    database_id: usize,
) {
    let n_cols = index.columns.len();
    if n_cols == 0 {
        return;
    }

    // Open the index cursor
    let idx_cursor = program.alloc_cursor_id(CursorType::BTreeIndex(index.clone()));
    program.emit_insn(Insn::OpenRead {
        cursor_id: idx_cursor,
        root_page: index.root_page,
        db: database_id,
    });

    // Allocate registers contiguously for stat_push(accum, chng):
    let reg_accum = program.alloc_register();
    let reg_chng = program.alloc_register();

    // Registers for previous row values and comparison temp
    let reg_prev_base = program.alloc_registers(n_cols);
    let reg_temp = program.alloc_register();

    // Initialize the accumulator with stat_init(n_cols)
    // Reuse reg_chng temporarily for the n_cols argument
    program.emit_insn(Insn::Integer {
        value: n_cols as i64,
        dest: reg_chng,
    });
    program.emit_insn(Insn::Function {
        constant_mask: 0,
        start_reg: crate::vdbe::insn::to_u32(reg_chng),
        dest: crate::vdbe::insn::to_u32(reg_accum),
        func: FuncCtx::new(Func::Scalar(ScalarFunc::StatInit), 1),
    });

    // Labels for control flow
    let lbl_empty = program.allocate_label();
    let lbl_loop = program.allocate_label();
    let lbl_stat_push = program.allocate_label();

    // We need one label per column for the update_prev jump targets
    let lbl_update_prev: Vec<_> = (0..n_cols).map(|_| program.allocate_label()).collect();

    // Rewind the index cursor; if empty, skip to end
    program.emit_insn(Insn::Rewind {
        cursor_id: idx_cursor,
        pc_if_empty: lbl_empty,
    });

    // First row: set chng=0 and jump to update all prev columns
    program.emit_insn(Insn::Integer {
        value: 0,
        dest: reg_chng,
    });
    program.emit_insn(Insn::Goto {
        target_pc: lbl_update_prev[0],
    });

    // Main loop: compare columns to find change point
    program.preassign_label_to_next_insn(lbl_loop);

    // Set reg_chng = 0, then check each column
    program.emit_insn(Insn::Integer {
        value: 0,
        dest: reg_chng,
    });

    for (i, lbl) in lbl_update_prev.iter().enumerate().take(n_cols) {
        program.emit_insn(Insn::Column {
            cursor_id: idx_cursor,
            column: i,
            dest: reg_temp,
            default: None,
        });
        program.emit_insn(Insn::Ne {
            lhs: reg_temp,
            rhs: reg_prev_base + i,
            target_pc: *lbl,
            flags: CmpInsFlags::default().null_eq(),
            collation: index.columns[i].collation.clone(),
        });
        // If columns match, increment chng and continue to next column
        if i < n_cols - 1 {
            program.emit_insn(Insn::Integer {
                value: (i + 1) as i64,
                dest: reg_chng,
            });
        }
    }

    // All columns equal - chng = n_cols (duplicate row), jump over update section to stat_push
    program.emit_insn(Insn::Integer {
        value: n_cols as i64,
        dest: reg_chng,
    });
    program.emit_insn(Insn::Goto {
        target_pc: lbl_stat_push,
    });

    // Update prev section: emit n_cols consecutive Column instructions that cascade
    // When col i differs from prev, jump here to update prev[i], prev[i+1], ..., prev[n_cols-1]
    for (i, lbl) in lbl_update_prev.iter().enumerate().take(n_cols) {
        program.preassign_label_to_next_insn(*lbl);
        program.emit_insn(Insn::Column {
            cursor_id: idx_cursor,
            column: i,
            dest: reg_prev_base + i,
            default: None,
        });
        // Fall through to next column update, then to stat_push
    }

    program.preassign_label_to_next_insn(lbl_stat_push);
    program.emit_insn(Insn::Function {
        constant_mask: 0,
        start_reg: crate::vdbe::insn::to_u32(reg_accum),
        dest: crate::vdbe::insn::to_u32(reg_accum),
        func: FuncCtx::new(Func::Scalar(ScalarFunc::StatPush), 2),
    });

    // Next iteration
    program.emit_insn(Insn::Next {
        cursor_id: idx_cursor,
        pc_if_next: lbl_loop,
        fullscan: false,
        is_index: false,
    });

    // stat_get(accum) to get the final stat string
    let reg_stat = program.alloc_register();
    program.emit_insn(Insn::Function {
        constant_mask: 0,
        start_reg: crate::vdbe::insn::to_u32(reg_accum),
        dest: crate::vdbe::insn::to_u32(reg_stat),
        func: FuncCtx::new(Func::Scalar(ScalarFunc::StatGet), 1),
    });

    // Skip insert if stat is NULL (empty index)
    program.emit_insn(Insn::IsNull {
        reg: reg_stat,
        target_pc: lbl_empty,
    });

    // Insert record into sqlite_stat1
    // Allocate contiguous registers for MakeRecord: tablename, indexname, stat
    let record_start = program.alloc_registers(3);
    program.emit_insn(Insn::String8 {
        value: mangled_table_name.to_string(),
        dest: record_start,
    });
    program.mark_last_insn_constant();
    program.emit_insn(Insn::String8 {
        value: index.name.as_str().to_string(),
        dest: record_start + 1,
    });
    program.mark_last_insn_constant();
    program.emit_insn(Insn::Copy {
        src_reg: reg_stat,
        dst_reg: record_start + 2,
        extra_amount: 0,
    });

    let idx_record_reg = program.alloc_register();
    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(record_start),
        count: to_u32(3),
        dest_reg: to_u32(idx_record_reg),
        index_name: None,
        affinity_str: None,
    });

    let idx_rowid_reg = program.alloc_register();
    program.emit_insn(Insn::NewRowid {
        cursor: stat_cursor,
        rowid_reg: idx_rowid_reg,
        prev_largest_reg: 0,
    });
    program.emit_insn(Insn::Insert {
        cursor: stat_cursor,
        key_reg: idx_rowid_reg,
        record_reg: idx_record_reg,
        flag: Default::default(),
        table_name: "sqlite_stat1".into(),
    });

    // Label for empty index case, just skip the insert
    program.preassign_label_to_next_insn(lbl_empty);
}

/// What a statement does to the stored column statistics of one table.
#[derive(Clone, Copy)]
pub(super) enum ColumnStatsChange<'a> {
    /// Delete the rows of the table: the statistics do not apply to the table
    /// that has the name after the statement.
    DeleteTable,
    /// Delete the row of one column, and the row sample of the table: the
    /// sample has the columns of the table before the statement.
    DeleteColumn(&'a str),
    /// Write the new name of the table into its rows.
    RenameTable(&'a str),
    /// Write the new name of a column into its row, and delete the row
    /// sample of the table.
    RenameColumn { from: &'a str, to: &'a str },
}

/// Emit the code of a DDL statement that applies `change` to the stored
/// column statistics of the table `table_name`. The statement must have a
/// write transaction on the database of the table.
///
/// Emits no code for a table that is not in the main database, and when the
/// database has no table of column statistics that this version can read.
/// A different tool does not run this code, so the load of the statistics
/// has its own checks.
pub(super) fn emit_column_stats_change(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    connection: &Connection,
    namespace: NamespaceRef,
    table_name: &str,
    change: ColumnStatsChange<'_>,
) {
    if namespace != NamespaceRef::root_of(crate::MAIN_DB_ID) {
        return;
    }
    let Some(stats_table) = resolver.with_schema(crate::MAIN_DB_ID, |schema| {
        schema
            .get_btree_table(NamespaceId::ROOT, COLUMN_STATS_TABLE)
            .filter(|table| column_stats::has_known_shape(table))
    }) else {
        return;
    };
    let root_page = stats_table.root_page;
    let stats_cursor = program.alloc_cursor_id(CursorType::BTreeTable(stats_table));
    program.emit_insn(Insn::OpenWrite {
        cursor_id: stats_cursor,
        root_page: RegisterOrLiteral::Literal(root_page),
        db: crate::MAIN_DB_ID,
    });
    emit_column_stats_rows_change(
        program,
        stats_cursor,
        table_name,
        change,
        connection.mv_store_for_db(crate::MAIN_DB_ID).is_some(),
    );
    program.emit_insn(Insn::Close {
        cursor_id: stats_cursor,
    });
}

/// Emit a loop on the open table of column statistics that applies `change`
/// to the rows of the table `table_name`.
fn emit_column_stats_rows_change(
    program: &mut ProgramBuilder,
    stats_cursor: CursorID,
    table_name: &str,
    change: ColumnStatsChange<'_>,
    uses_mvcc: bool,
) {
    // The positions of the columns `tbl`, `kind` and `name` in a row.
    const TABLE: usize = 0;
    const KIND: usize = 1;
    const NAME: usize = 2;
    const COLUMNS: usize = 5;

    let (column, renamed) = match change {
        ColumnStatsChange::DeleteTable => (None, None),
        ColumnStatsChange::DeleteColumn(column) => (Some(column), None),
        ColumnStatsChange::RenameTable(to) => (None, Some((TABLE, to))),
        ColumnStatsChange::RenameColumn { from, to } => (Some(from), Some((NAME, to))),
    };
    let table_name_reg = program.emit_string8_new_reg(table_name.to_string());
    program.mark_last_insn_constant();
    let column_name_reg = column.map(|column| {
        let reg = program.emit_string8_new_reg(column.to_string());
        program.mark_last_insn_constant();
        reg
    });
    if column.is_some() {
        // A change of a column: delete the row sample of the table.
        let kind_reg = program.emit_string8_new_reg(KIND_ROW_SAMPLE.to_string());
        program.mark_last_insn_constant();
        program.cursor_loop(stats_cursor, |program, _rowid| {
            let row_reg = program.alloc_registers(COLUMNS);
            let next_row = program.allocate_label();
            for (position, name_reg) in [(TABLE, table_name_reg), (KIND, kind_reg)] {
                program.emit_insn(Insn::Column {
                    cursor_id: stats_cursor,
                    column: position,
                    dest: row_reg + position,
                    default: None,
                });
                program.emit_insn(Insn::Ne {
                    lhs: row_reg + position,
                    rhs: name_reg,
                    target_pc: next_row,
                    flags: CmpInsFlags::default().jump_if_null(),
                    collation: CollationSeq::Text(TextCollation::NoCase),
                });
            }
            program.emit_insn(Insn::Delete {
                cursor_id: stats_cursor,
                table_name: COLUMN_STATS_TABLE.into(),
                is_part_of_update: false,
            });
            program.preassign_label_to_next_insn(next_row);
        });
    }

    program.cursor_loop(stats_cursor, |program, rowid| {
        let row_reg = program.alloc_registers(COLUMNS);
        let next_row = program.allocate_label();
        // The names compare as SQL compares the names of tables and of
        // columns. A row with NULL in a name is not a row of the table.
        for (position, name_reg) in [(TABLE, Some(table_name_reg)), (NAME, column_name_reg)] {
            let Some(name_reg) = name_reg else {
                continue;
            };
            program.emit_insn(Insn::Column {
                cursor_id: stats_cursor,
                column: position,
                dest: row_reg + position,
                default: None,
            });
            program.emit_insn(Insn::Ne {
                lhs: row_reg + position,
                rhs: name_reg,
                target_pc: next_row,
                flags: CmpInsFlags::default().jump_if_null(),
                collation: CollationSeq::Text(TextCollation::NoCase),
            });
        }
        let Some((renamed_position, new_name)) = renamed else {
            program.emit_insn(Insn::Delete {
                cursor_id: stats_cursor,
                table_name: COLUMN_STATS_TABLE.into(),
                is_part_of_update: false,
            });
            program.preassign_label_to_next_insn(next_row);
            return;
        };
        // Write the row again with the new name.
        for position in (0..COLUMNS).filter(|position| *position != renamed_position) {
            program.emit_insn(Insn::Column {
                cursor_id: stats_cursor,
                column: position,
                dest: row_reg + position,
                default: None,
            });
        }
        program.emit_string8(new_name.to_string(), row_reg + renamed_position);
        let record_reg = program.alloc_register();
        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(row_reg),
            count: to_u32(COLUMNS),
            dest_reg: to_u32(record_reg),
            index_name: None,
            affinity_str: None,
        });
        // In MVCC mode, a change of a row is a delete of the old version and
        // an insert of the new version, as in the rows of sqlite_schema that
        // ALTER TABLE changes.
        if uses_mvcc {
            program.emit_insn(Insn::Delete {
                cursor_id: stats_cursor,
                table_name: COLUMN_STATS_TABLE.into(),
                is_part_of_update: true,
            });
        }
        program.emit_insn(Insn::Insert {
            cursor: stats_cursor,
            key_reg: rowid,
            record_reg,
            flag: InsertFlags::new().skip_statement_change_count(),
            table_name: COLUMN_STATS_TABLE.into(),
        });
        program.preassign_label_to_next_insn(next_row);
    });
}
