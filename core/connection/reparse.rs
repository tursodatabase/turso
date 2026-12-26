use super::{Connection, SchemaReparseGuard};
use crate::alloc::TryClone;
use crate::namespace::NamespaceId;
use crate::schema::load::{load_steps, SchemaInstall, SchemaLoader, StepsFor};
use crate::schema::SequencesByNamespace;
use crate::sync::Arc;
use crate::util::IOExt;
use crate::{Result, Schema};

/// Re-entrant state for [`Connection::reparse_schema_nonblock`] and the
/// VACUUM-only [`Connection::reparse_schema_with_cookie_keeping_sequences`].
/// `Start` is the fresh state (cookie not yet read / schema build not yet
/// begun); `Building` carries the schema loader with the half-built schema,
/// the held reparse guard, and the current phase across IO yields.
#[derive(Default)]
pub enum ReparseSchemaState {
    #[default]
    Start,
    Building(Box<ReparseSchemaInner>),
}

pub struct ReparseSchemaInner {
    /// Held for the whole reparse so a concurrent reparse on this connection
    /// trips the recursion assert. Dropped when the schema is finalized.
    _guard: SchemaReparseGuard,
    phase: ReparsePhase,
}

enum ReparsePhase {
    /// Running the steps of the schema loader.
    RunLoadSteps { loader: SchemaLoader },
    /// Best-effort ANALYZE-stats refresh after installing the rebuilt schema.
    RefreshStats {
        stats: crate::stats::RefreshAnalyzeStatsState,
    },
}

impl Connection {
    /// Blocking shim: drives [`Self::reparse_schema_nonblock`] to completion.
    /// Retained for the many synchronous callers (statement reprepare, attach,
    /// extension load, vacuum). The genuinely non-blocking callers (MVCC
    /// bootstrap, the open-db state machine) drive `*_nonblock` directly.
    pub(super) fn reparse_schema(self: &Arc<Connection>) -> Result<()> {
        let io = self.pager.load().io.clone();
        let mut state = ReparseSchemaState::default();
        io.block(|| self.reparse_schema_nonblock(&mut state))
    }

    /// Loads the schemas that a statement changed in memory again from their
    /// pages, after the rollback of the statement inside an explicit
    /// transaction. `at_start` holds the schema changes of the connection when
    /// the statement began. The rollback put back the pages and their schema
    /// cookies, but not the schemas in memory. Only a failed statement pays
    /// for the load: a copy of the schemas from before each statement would
    /// make each DDL statement copy the whole schema.
    ///
    /// If a load fails, the whole transaction rolls back, and the connection
    /// gets the committed schemas again.
    pub(crate) fn reload_schemas_after_statement_rollback(
        self: &Arc<Connection>,
        main_pager: &Arc<crate::Pager>,
        at_start: super::SchemaChanges,
    ) -> Result<()> {
        let now = self.schema_changes();
        // A statement can fail before it changes a schema, as CREATE UNIQUE
        // INDEX does on duplicate rows. Then each schema matches its pages.
        if now == at_start {
            return Ok(());
        }
        // A load of a schema connects each of its virtual tables again, so
        // only the schemas that the statement changed load again.
        let reload_main = now.main != at_start.main;
        let changed_others: Vec<usize> = self
            .schema_changes
            .last_changes
            .lock()
            .iter()
            .filter(|(_, change)| **change > at_start.others)
            .map(|(database_id, _)| *database_id)
            .collect();
        // The loads are part of the statement that failed, which can still
        // hold the table locks of a DROP. As nested statements, the loads
        // skip those locks, as the nested scan of ParseSchema does.
        self.start_nested();
        let result = self.reload_schemas(main_pager, reload_main, changed_others);
        self.end_nested();
        if result.is_err() {
            // A load that fails can leave a schema with only a part of the
            // objects, such as tables without their indexes, and the schema
            // from before the load does not match the pages. A statement that
            // used either one could write a table and not its indexes. So, as
            // SQLite's sqlite3VdbeHalt does when it cannot roll back a
            // statement, the whole transaction rolls back. The rollback gives
            // back the committed temp schema only when the temp schema is
            // marked as changed. A statement can stop before it marks it, and
            // the load can change the temp schema too, so it is marked here.
            if self.has_temp_database() {
                self.mark_temp_schema_did_change();
            }
            self.rollback_current_txn_state(main_pager, true);
            self.set_cdc_transaction_id(-1);
            self.clear_deferred_fk_violations();
            // The rollback gives back the committed schema only when the
            // transaction changed it, but the load replaced the schema anyway.
            self.install_committed_schema();
        }
        result
    }

    /// The loads of [`Self::reload_schemas_after_statement_rollback`]: of the
    /// main schema if `reload_main`, and of the schemas of the temp and
    /// attached databases in `others`. As SQLite's sqlite3ResetOneSchema
    /// resets temp with any other schema, temp loads again with main.
    fn reload_schemas(
        self: &Arc<Connection>,
        main_pager: &crate::Pager,
        reload_main: bool,
        mut others: Vec<usize>,
    ) -> Result<()> {
        self.forget_cached_schema_cookies(main_pager);
        if reload_main {
            // SQLite connects each virtual table again when it loads the schema.
            let dropped_root_pages = {
                let schema = self.schema.read();
                schema.disconnect_virtual_tables(self.vtab_owner_id);
                schema.dropped_root_pages.try_clone()?
            };
            self.reparse_schema()?;
            self.with_schema_mut(|schema| {
                schema.dropped_root_pages = dropped_root_pages;
                schema.forget_dropped_root_pages_in_use();
            })?;
        }
        if reload_main
            && !others.contains(&crate::TEMP_DB_ID)
            && self.temp.database.read().is_some()
        {
            others.push(crate::TEMP_DB_ID);
        }
        others.sort_unstable();
        for database_id in others {
            crate::vdbe::execute::reload_schema_from_rows(self, database_id)?;
            // The load of the rows keeps the sequences of the schema, and the
            // failed statement can have created or dropped one. So, as the
            // load of main does, each sequence is read again from its
            // backing table.
            self.with_database_schema_mut(database_id, Schema::clear_sequences)?;
            let mut sequences = super::LoadSequenceDescriptorsState::default();
            main_pager.io.block(|| {
                self.load_sequence_descriptors_via_sql_nonblock(database_id, &mut sequences)
            })?;
            self.with_database_schema_mut(database_id, Schema::forget_dropped_root_pages_in_use)?;
        }
        Ok(())
    }

    /// VACUUM-only reparse that grafts a caller-supplied sequence-
    /// descriptor map onto the freshly parsed schema rather than re-
    /// reading the backing tables from disk. VACUUM preserves every
    /// sequence's definition (start/inc/min/max/cycle) — only physical
    /// page locations change — so the source connection's pre-VACUUM
    /// sequences map is still valid for the post-VACUUM image.
    ///
    /// Blocking shim: VACUUM runs through the VDBE stepping layer (which
    /// does not thread IO out), so it drives the non-blocking reparse to
    /// completion here, passing the preserved map to the sequences step so
    /// it grafts rather than re-reading each backing table.
    pub(crate) fn reparse_schema_with_cookie_keeping_sequences(
        self: &Arc<Connection>,
        cookie: u32,
        sequences: SequencesByNamespace,
    ) -> Result<()> {
        let io = self.pager.load().io.clone();
        let mut state = ReparseSchemaState::default();
        // `init_reparse_building` consumes the preserved map exactly once, on
        // the first (Start) invocation; `io.block` re-invokes the closure on
        // every IO completion, so `take()` yields `Some` only that first time.
        let mut preserved = Some(sequences);
        io.block(|| {
            if matches!(state, ReparseSchemaState::Start) {
                state = ReparseSchemaState::Building(Box::new(
                    self.init_reparse_building(cookie, preserved.take())?,
                ));
            }
            self.drive_reparse_building(&mut state)
        })
    }

    /// Rebuilds this connection's schema, including dialect metadata, without
    /// blocking. Preserve `state` across I/O yields and resume on this connection.
    /// An active schema transaction publishes the rebuilt schema when it commits.
    pub fn reparse_schema_nonblock(
        self: &Arc<Connection>,
        state: &mut ReparseSchemaState,
    ) -> crate::types::IOResultOr<()> {
        use crate::types::IOResult;
        if matches!(state, ReparseSchemaState::Start) {
            // read cookie before consuming statement program - otherwise we can
            // end up reading cookie with closed transaction state
            let cookie = crate::return_if_io!(self.read_current_schema_cookie_nonblock());
            *state =
                ReparseSchemaState::Building(Box::new(self.init_reparse_building(cookie, None)?));
        }
        self.drive_reparse_building(state)
    }

    /// Synchronous setup shared by the reparse entry points: install the cookie,
    /// build a fresh schema, capture table-valued functions, install the empty
    /// schema (the reprepare hack), and prepare the sqlite_schema scan.
    /// `preserved_sequences` is `Some` only for VACUUM, which grafts the map in
    /// the sequences step instead of re-reading the backing tables.
    fn init_reparse_building(
        self: &Arc<Connection>,
        cookie: u32,
        preserved_sequences: Option<SequencesByNamespace>,
    ) -> Result<ReparseSchemaInner> {
        let guard = self.schema_reparse_guard();
        self.pager.load().set_schema_cookie(Some(cookie));
        // create fresh schema as some objects can be deleted
        let mut fresh = self.db.new_schema()?;
        fresh.schema_version = cookie;

        fresh.copy_table_valued_functions(&self.schema.read());

        // TODO: this is hack to avoid a cyclical problem with schema reprepare
        // The problem here is that we prepare a statement here, but when the statement tries
        // to execute it, it first checks the schema cookie to see if it needs to reprepare the statement.
        // But in this occasion it will always reprepare, and we get an error. So we trick the statement:
        // the loader swaps our schema with a new clean schema that has the same header cookie
        // before it prepares its first statement.
        let mut loader = SchemaLoader::new(
            Arc::new(fresh),
            load_steps(
                self,
                StepsFor::Reload {
                    preserved_sequences,
                },
            ),
            SchemaInstall::ConnectionCopy,
        );
        loader.prepare_next_statement(self)?;

        // MVCC bootstrap connection gets the "baseline" from the DB file and ignores anything in MV store
        if self.is_mvcc_bootstrap_connection() {
            self.set_mv_tx(None);
        }
        Ok(ReparseSchemaInner {
            _guard: guard,
            phase: ReparsePhase::RunLoadSteps { loader },
        })
    }

    /// Drive the schema-rebuild phases held in `state` (must be `Building`).
    /// Yields IO; on completion installs the finished schema (including any
    /// ANALYZE statistics loaded from `sqlite_stat1`) and resets `state`.
    #[turso_macros::spec(
        requires: matches!(state, ReparseSchemaState::Building(_)),
        ensures: |out| !matches!(out, Ok(crate::types::IOResult::Done(_)))
            || matches!(state, ReparseSchemaState::Start),
    )]
    fn drive_reparse_building(
        self: &Arc<Connection>,
        state: &mut ReparseSchemaState,
    ) -> crate::types::IOResultOr<()> {
        use crate::types::IOResult;
        loop {
            let ReparseSchemaState::Building(inner) = state else {
                unreachable!("drive_reparse_building requires Building state");
            };
            match &mut inner.phase {
                ReparsePhase::RunLoadSteps { loader } => {
                    crate::return_if_io!(loader.run(self));
                    // Install the rebuilt schema before refreshing stats so the
                    // `sqlite_stat1` scan sees the freshly loaded tables and
                    // the refresh updates this schema instead of being
                    // overwritten afterward. `_guard` stays held until
                    // `RefreshStats` finishes.
                    let ReparsePhase::RunLoadSteps { loader } = std::mem::replace(
                        &mut inner.phase,
                        ReparsePhase::RefreshStats {
                            stats: Default::default(),
                        },
                    ) else {
                        unreachable!("phase is RunLoadSteps");
                    };
                    let fresh = loader.into_schema();
                    tracing::debug!(
                        "reparse_schema: schema_version={}, tables={:?}",
                        fresh.schema_version,
                        fresh.table_names(NamespaceId::ROOT).collect::<Vec<_>>()
                    );
                    *self.schema.write() = fresh;
                }
                ReparsePhase::RefreshStats { stats } => {
                    // Best-effort load stats if sqlite_stat1 is present.
                    crate::return_if_io!(
                        crate::stats::refresh_analyze_stats_connection_only_nonblock(self, stats)
                    );

                    // Finalize: drop the reparse guard and reset `state` so it
                    // is reusable.
                    let _ = std::mem::take(state);
                    return Ok(IOResult::Done(()));
                }
            }
        }
    }

    /// Installs a copy of `fresh` as the connection's schema while the schema
    /// is still being read, keeping the dialect's schema state loaded before.
    /// It is empty in `fresh` until the dialect's tables are read, and a
    /// statement compiled in between must not see it empty: without it, no
    /// role exists and no table has an owner, privileges or row-level
    /// security.
    pub(crate) fn install_schema_keeping_dialect_schema(&self, fresh: &Schema) -> Result<()> {
        self.with_schema_mut(|schema| {
            let mut installed = fresh.try_clone()?;
            installed.dialect_schema.clone_from(&schema.dialect_schema);
            *schema = installed;
            Ok::<_, crate::alloc::TryReserveError>(())
        })??;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dialect::cannot_parse::DialectThatCannotParse;
    use crate::security::roles::SessionRole;
    use crate::{ConnectOpts, Database};

    #[test]
    fn reparsing_an_empty_schema_parses_no_sql() {
        let db = Database::open_file(
            Arc::new(crate::MemoryIO::new()),
            ":memory:",
            Arc::new(DialectThatCannotParse),
        )
        .unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.reparse_schema().unwrap();
    }

    /// The reparse of the schema installs a fresh schema before the
    /// dialect's schema state is read, and a statement compiled meanwhile
    /// must not see it empty.
    #[test]
    fn schema_installed_while_being_read_keeps_the_loaded_dialect_schema() {
        let db = Database::open_file(
            Arc::new(crate::MemoryIO::new()),
            ":memory:",
            Arc::new(DialectThatCannotParse),
        )
        .unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.with_schema_mut(|schema| {
            schema.dialect_schema = Some(Arc::new(()));
        })
        .unwrap();
        let fresh =
            crate::schema::builtin::schema_builder(crate::schema::ident::SqliteIdentRules::get())
                .unwrap()
                .build();
        assert!(fresh.dialect_schema.is_none());

        conn.install_schema_keeping_dialect_schema(&fresh).unwrap();

        assert!(conn.schema.read().dialect_schema.is_some());
    }
}
