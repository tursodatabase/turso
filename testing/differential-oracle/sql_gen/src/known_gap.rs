//! Known engine bugs and gaps that the fuzzer avoids.
//!
//! A run that stops on a known bug finds nothing new, so the generator
//! does not write the SQL that each gap in this list needs, and the
//! comparison accepts the known difference. Each entry names its issue
//! when there is one, so the change that fixes the issue can find and
//! delete the entry; the compiler then shows every place that used it. A
//! CI job runs with each gap not avoided, to report which gaps still
//! reproduce.

use std::collections::BTreeSet;

use strum::IntoEnumIterator;

use crate::policy::Dialect;

/// A known difference between the engines: a bug or gap in Turso or
/// tursopg, or a SQLite behavior that Turso does not copy. The name of a
/// variant parses into it, so that a command line can name a gap.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, strum::EnumIter, strum::EnumString,
)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub enum KnownGap {
    /// #13043: a statement that fails on an immediate foreign key keeps the
    /// deferred violations it counted, so a later COMMIT fails where SQLite
    /// commits. The statement must write to a table that has both a deferred
    /// and an immediate foreign key, so the generator gives all foreign keys
    /// of one table the same deferral mode.
    FailedStatementKeepsDeferredViolations,
    /// No issue yet: tursopg refuses `ALTER TABLE ... ADD COLUMN ... NOT
    /// NULL` without a default even on an empty table, where PostgreSQL
    /// fails only when the table has rows. Avoided by adding nullable
    /// columns only.
    TursopgRefusesAddColumnNotNull,
    /// No issue yet: tursopg refuses, as SQLite does, to drop a column that
    /// a UNIQUE constraint, an index or a foreign key uses, where PostgreSQL
    /// drops the index or constraint with the column. Avoided by not
    /// dropping such columns.
    TursopgRefusesDropConstrainedColumn,
    /// No issue yet: PostgreSQL cuts identifiers at 63 bytes and tursopg
    /// does not. Avoided by keeping generated index names short, and by
    /// matching the catalogs' constraint indexes and foreign keys, whose
    /// names PostgreSQL makes up, by their columns instead of by name.
    TursopgKeepsLongIdentifiers,
    /// No issue yet: `pg_get_expr` prints a column default in another form
    /// on tursopg, such as `NULL` where PostgreSQL prints `NULL::numeric`.
    /// Avoided by leaving defaults out of the catalog comparison; the rows
    /// that a default writes are still compared.
    TursopgPrintsDefaultsDifferently,
    /// No issue yet: for `REFERENCES parent` without a column list, tursopg
    /// leaves `pg_constraint.confkey` empty, where PostgreSQL stores the
    /// parent's primary key columns. Avoided by reading the parent's
    /// primary key when `confkey` is empty.
    TursopgLeavesConfkeyEmpty,
    /// Gaps D-53 and D-54 of the PostgreSQL frontend (see
    /// `postgres/tests/integration/postgres/cross_schema_foreign_keys/`),
    /// documented in PR #13021 and not fixed by it: tursopg checks an ON
    /// DELETE or ON UPDATE RESTRICT key before it deletes or updates the
    /// parent row. PostgreSQL checks it after the statement's own changes to
    /// the parent table and after the actions of the keys created before it,
    /// in the order of the CREATE TABLE text. So PostgreSQL passes and
    /// tursopg fails with 23001 when an earlier CASCADE, SET NULL or SET
    /// DEFAULT key of the same child and parent tables removes the child row
    /// from the key. This also happens with a separate parent table, and for
    /// ON UPDATE. Example: `CREATE TABLE t (id bigint PRIMARY KEY, a bigint
    /// REFERENCES t(id) ON DELETE CASCADE, b bigint REFERENCES t(id) ON
    /// DELETE RESTRICT); INSERT INTO t VALUES (7,NULL,NULL),(8,7,7); DELETE
    /// FROM t WHERE id=7;`. The same holds when one statement changes both
    /// rows of a table that references itself: `CREATE TABLE t (id bigint
    /// PRIMARY KEY, b bigint REFERENCES t(id) ON DELETE RESTRICT); INSERT
    /// INTO t VALUES (7,NULL),(8,7); DELETE FROM t WHERE id IN (7,8);`. Keys
    /// of other child tables do not matter: the actions they cascade to run
    /// after the RESTRICT check in PostgreSQL too. Avoided by declaring no
    /// RESTRICT key after a key of the same child and parent tables with an
    /// action for the same event (DELETE or UPDATE), and no RESTRICT key
    /// that references its own table.
    TursopgChecksRestrictFirst,
    /// No issue yet: tursopg does not have the functions `initcap`, `md5`,
    /// `left` and `right`, nor the aggregates `bool_and` and `bool_or`, so a
    /// call fails with 42883 (undefined_function) on tursopg only. Avoided
    /// by not generating them.
    TursopgMissingFunctions,
    /// No issue yet: tursopg converts a value to the type of the column it
    /// is written to only when it writes a row. PostgreSQL converts a
    /// constant when it plans the statement. So a value out of the range or
    /// length of the column (smallint, integer, varchar(n), numeric(p,s))
    /// fails with 22003 (numeric_value_out_of_range) or 22001
    /// (string_data_right_truncation) even when the statement writes no
    /// row. It also fails before a unique or ON CONFLICT check that tursopg
    /// reports first. In foreign key runs such values come from parents: a
    /// child column narrower than its parent gets parent values. Avoided by
    /// declaring every child column at least as wide as its parent column.
    TursopgChecksValuesOnlyWhenWriting,
    /// No issue yet (see `FIXME(pg-collation)` in
    /// `postgres/parser/translator.rs`): tursopg reports the collation
    /// en_US.UTF-8 but compares text byte by byte, so `'SEhsj' >= 'ow18'` is
    /// false on tursopg and true on PostgreSQL. Avoided by creating the
    /// PostgreSQL database with the C collation.
    TursopgComparesTextAsBytes,
    /// No issue yet, found by this fuzzer: DROP INDEX of an index that does
    /// not exist fails with 22000 (data_exception) on tursopg, where
    /// PostgreSQL reports 42704 (undefined_object). The generator names a
    /// made-up index when the schema has no index, or when the avoidance of
    /// [`KnownGap::TursopgRefusesDropOfLastKeyOrderIndex`] leaves no index
    /// to drop. Accepted as a SQLSTATE pair.
    TursopgReportsMissingIndexAs22000,
    /// No issue yet: tursopg checks a foreign key only with a unique index
    /// that has the referenced columns in the order of the key. So it
    /// refuses with 0A000 (feature_not_supported) a DROP INDEX of the last
    /// such index, where PostgreSQL drops it when the key depends on a unique
    /// index with the same columns in another order. The gap test
    /// `fk-drop-last-unique-index-on-key-columns-in-key-order` in
    /// `postgres/conformance/pg-sqltests/gaps/foreign-keys.sqltest` records
    /// this. Avoided by not dropping an index when only keys in another
    /// column order would remain for a foreign key.
    TursopgRefusesDropOfLastKeyOrderIndex,
    /// No issue yet, found by this fuzzer: a join of two tables of the same
    /// name in different schemas fails with XX000 (internal_error) "index
    /// column N is not a column of table" when the joined table has an
    /// index: `CREATE TABLE auth.k (a integer, l numeric UNIQUE); CREATE
    /// TABLE billing.k (x numeric); SELECT count(*) FROM billing.k c LEFT
    /// JOIN auth.k p ON c.x = p.l;`. The fuzzer's orphan check joins every
    /// child with its parent, so this is avoided by not generating foreign
    /// keys whose parent has the child's name.
    TursopgConfusesSameNameTablesInJoin,
    /// No issue yet, found by this fuzzer; SQLite's behavior, which Turso
    /// does not copy: SQLite (3.50 and 3.54) can store an orphan that INSERT
    /// OR REPLACE, UPDATE OR REPLACE or an upsert's DO UPDATE writes, which
    /// `PRAGMA foreign_key_check` then reports. Turso checks the row and
    /// fails. It happens in two ways.
    ///
    /// SQLite does not check a foreign key with an ON DELETE or ON UPDATE
    /// SET NULL action when the bytecode of the statement has that action
    /// before the check, even if the action never runs. This happens in
    /// these cases:
    ///
    /// - REPLACE deletes rows of the key's parent table, directly or
    ///   through a CASCADE: `CREATE TABLE t (id INTEGER PRIMARY KEY, c
    ///   INTEGER REFERENCES t(id) ON DELETE SET NULL); REPLACE INTO t VALUES
    ///   (1, 5);`.
    /// - DO UPDATE sets the parent key: `CREATE TABLE w (id INTEGER PRIMARY
    ///   KEY, a INTEGER REFERENCES w(id) ON UPDATE SET NULL); INSERT INTO w
    ///   VALUES (6, 1) ON CONFLICT (id) DO UPDATE SET id = 9;`.
    /// - An UPDATE trigger of the table, which the bytecode of DO UPDATE
    ///   includes, writes the parent table: the same `w` with a column `j`
    ///   and `CREATE TRIGGER tr AFTER UPDATE ON w BEGIN UPDATE w SET id = 4
    ///   WHERE 0; END; INSERT INTO w (id, a) VALUES (6, 1) ON CONFLICT (id)
    ///   DO UPDATE SET j = 4;`. A BEFORE INSERT trigger that writes the
    ///   parent table does the same.
    ///
    /// And in a table that references itself, a DO UPDATE that sets the
    /// parent key of a row that references itself cancels the count of an
    /// orphan that an earlier row of the statement inserted: `CREATE TABLE s
    /// (id INTEGER PRIMARY KEY, th TEXT UNIQUE, pe TEXT REFERENCES s(th));
    /// INSERT INTO s VALUES (9, '2', '2'); INSERT INTO s VALUES (1, '1',
    /// 'x'), (5, '2', NULL) ON CONFLICT (th) DO UPDATE SET th =
    /// excluded.th;`.
    ///
    /// Avoided by writing neither OR REPLACE nor DO UPDATE to a table in
    /// two cases: the table has a foreign key whose parent table the write
    /// can change through foreign key actions (the table itself counts as
    /// such a parent), or the table has a SET NULL key and a table that the
    /// write can change has a trigger. A plain INSERT whose BEFORE INSERT
    /// trigger writes the parent table of a SET NULL key is not avoided.
    ReplaceOrUpsertSkipsCheckInSqlite,
    /// No issue yet, found by this fuzzer; SQLite's behavior, which Turso
    /// does not copy: when the parent key of a foreign key lists a column
    /// more than once, which a unique index such as `(c, c)` allows, SQLite
    /// (3.54) compares only the first of the matching child columns. Turso
    /// compares every column. So SQLite accepts the last INSERT of this
    /// script, and Turso refuses it: `CREATE TABLE p (c INTEGER); CREATE
    /// UNIQUE INDEX pi ON p (c, c); CREATE TABLE b (x, y, FOREIGN KEY (x, y)
    /// REFERENCES p (c, c)); INSERT INTO p VALUES (1); INSERT INTO b VALUES
    /// (1, 2);`. SQLite also matches such an index to a key that names the
    /// column once: after `CREATE UNIQUE INDEX pcc ON p (c, c)` on `p (c, d,
    /// UNIQUE (c, d))`, SQLite checks a foreign key to `p (c, d)` through
    /// `pcc` and never compares `d`. Avoided by not referencing a key that
    /// lists a column twice, and by making a new index that lists a column
    /// twice non-unique when it would match the parent key of a foreign key.
    RepeatedParentColumnChecksOneChildColumnInSqlite,
    /// No issue yet, found by this fuzzer; SQLite's behavior, which Turso
    /// does not copy because Turso's behavior is the correct one. Both
    /// engines count open foreign key violations: the statement has a
    /// counter for immediate keys, checked at the end of the statement, and
    /// the transaction has a counter for deferred keys, checked at COMMIT.
    /// In the DELETE that DROP TABLE runs, SQLite (3.54) subtracts one from
    /// the counter for each row whose key to a missing parent table is not
    /// NULL, even when the counter is zero (`pTo==0` in `sqlite3FkCheck`).
    /// Turso subtracts only while the counter is above zero. The engines
    /// differ only when SQLite subtracts more than the statements counted,
    /// which needs orphan rows that no statement counted, such as rows
    /// written while foreign keys were off.
    ///
    /// For an immediate key, the counter of the statement goes below zero,
    /// and the check after the DELETE fails with "FOREIGN KEY constraint
    /// failed". In this script, the self-reference `r` makes SQLite run the
    /// DELETE, and the only row of `t` is an orphan of `gone`, so the DELETE
    /// removes a violation and causes none. SQLite fails the drop and Turso
    /// drops the table: `CREATE TABLE t (id INTEGER PRIMARY KEY, r INTEGER
    /// REFERENCES t(id), m INTEGER REFERENCES gone(x)); PRAGMA
    /// foreign_keys=OFF; INSERT INTO t VALUES (1, NULL, 5); PRAGMA
    /// foreign_keys=ON; DROP TABLE t;`.
    ///
    /// For a deferred key, the counter of the transaction goes below the
    /// number of open violations, so a later violation cancels out and
    /// SQLite commits orphan rows. After `CREATE TABLE q (id INTEGER PRIMARY
    /// KEY); CREATE TABLE d (x REFERENCES q(id) DEFERRABLE INITIALLY
    /// DEFERRED); CREATE TABLE c (x REFERENCES gone(id) DEFERRABLE INITIALLY
    /// DEFERRED); PRAGMA foreign_keys=OFF; INSERT INTO c VALUES (1), (2);
    /// PRAGMA foreign_keys=ON;`, the script `BEGIN; INSERT INTO d VALUES (7);
    /// DROP TABLE c; INSERT INTO d VALUES (8); COMMIT;` commits on SQLite and
    /// fails on Turso. Then `PRAGMA foreign_key_check` reports the two rows
    /// of `d` on both engines. The script needs two rows in `c`: with one,
    /// the SQLite counter is 1 at COMMIT, and both engines fail.
    ///
    /// Do not remove this gap by copying SQLite. SQLite runs the DELETE when
    /// a foreign key references the table, or when the table has a deferred
    /// key (or `PRAGMA defer_foreign_keys` is on) and deferred violations
    /// are open. Avoided by not dropping a table that has a foreign key
    /// whose parent table does not exist when a foreign key references the
    /// table, or when a transaction is open: the generator does not track
    /// deferred violations, and they can be open only in a transaction.
    DropTableUndercountsMissingParentInSqlite,
    /// No issue yet, found by this fuzzer; SQLite's behavior, which Turso
    /// does not copy because Turso's behavior is the correct one. SQLite
    /// (3.54) counts the violations of immediate keys that statements cause
    /// while `PRAGMA defer_foreign_keys` is ON in a separate counter of the
    /// connection, `nDeferredImmCons`. Turning the pragma OFF sets the
    /// counter to zero, but ROLLBACK TO a savepoint that started while the
    /// pragma was ON gives it back its value from that time, and the pragma
    /// stays OFF. Turso restores its count of deferred violations in the
    /// same way, and COMMIT fails on both engines.
    ///
    /// Before COMMIT, the engines differ. With the pragma OFF, SQLite's
    /// check of immediate keys (`OP_FkIfZero` with P1=0) passes only when
    /// both the counter of the statement and `nDeferredImmCons` are zero,
    /// and Turso's check reads only the counter of the statement. So in
    /// SQLite:
    ///
    /// - The check after the DELETE that DROP TABLE runs fails, though the
    ///   DELETE causes no violation.
    /// - A statement can take its counter below zero, and then a new
    ///   violation of an immediate key passes the check at the end of the
    ///   statement.
    ///
    /// After `PRAGMA foreign_keys=ON; CREATE TABLE p (id PRIMARY KEY);
    /// CREATE TABLE c (x REFERENCES p); BEGIN; PRAGMA defer_foreign_keys=ON;
    /// INSERT INTO c VALUES (1); SAVEPOINT s; PRAGMA defer_foreign_keys=OFF;
    /// ROLLBACK TO s;`, `UPDATE c SET x = 2` passes in SQLite and fails in
    /// Turso. In the same state, `CREATE TABLE q (id PRIMARY KEY); CREATE
    /// TABLE r (y REFERENCES q); DROP TABLE q;` fails in SQLite and drops
    /// `q` in Turso.
    ///
    /// Avoided by not writing ROLLBACK TO a savepoint that started while the
    /// pragma could be ON when the pragma is OFF: the generator does not
    /// track violations, so it cannot tell whether the counter is zero.
    RollbackToRestoresPragmaDeferredViolationsInSqlite,
    /// No issue yet, found by this fuzzer; SQLite's behavior, which Turso
    /// does not copy because Turso's behavior is the correct one. `PRAGMA
    /// defer_foreign_keys=OFF` sets the counters of deferred violations to
    /// zero in both engines, also when the pragma is already OFF. The orphan
    /// rows stay, and no counter counts them. When a later statement removes
    /// such a row, SQLite (3.50 and 3.54) subtracts one from a counter that
    /// is not zero, so the counter can go below the number of open
    /// violations, and COMMIT accepts orphans. Turso does not take a counter
    /// below zero. After `PRAGMA foreign_keys=ON; CREATE TABLE p (id INTEGER
    /// PRIMARY KEY); CREATE TABLE k (id INTEGER PRIMARY KEY, x REFERENCES p
    /// DEFERRABLE INITIALLY DEFERRED); CREATE TABLE r (y REFERENCES k(id));
    /// CREATE TABLE c (z REFERENCES p);`, the script `BEGIN; INSERT INTO k
    /// VALUES (1, 5), (2, 6); PRAGMA defer_foreign_keys=OFF; PRAGMA
    /// defer_foreign_keys=ON; INSERT INTO c VALUES (7); DROP TABLE k; INSERT
    /// INTO c VALUES (8); COMMIT;` commits on SQLite and fails on Turso. Then
    /// `PRAGMA foreign_key_check` reports the two rows of `c` on SQLite.
    ///
    /// Avoided by not writing `PRAGMA defer_foreign_keys=OFF` while a
    /// transaction is open: outside a transaction no violation is counted,
    /// so the pragma forgets none. The generator writes a read of the pragma
    /// instead. This also keeps out the state that
    /// [`KnownGap::RollbackToRestoresPragmaDeferredViolationsInSqlite`]
    /// needs, so that gap shows only when this one is not avoided. It also
    /// keeps out a Turso bug of the same state: before the fix, with the
    /// pragma ON, the DELETE of a forgotten orphan of an immediate key took
    /// back the count of a deferred key, and COMMIT accepted orphans. The
    /// `fk-defer-pragma-*-forgotten-*` and `fk-defer-pragma-*-uncounted-*`
    /// tests in `foreign_keys.sqltest` cover that fix.
    RemovedForgottenOrphanUndercountsInSqlite,
    /// No issue needed: a bug of the SQLite that rusqlite bundles in this
    /// workspace (3.50.2), also in 3.50.4 and fixed by 3.54; SQLite 3.54 and
    /// Turso agree. With foreign keys on, when the table that UPDATE OR
    /// REPLACE writes is on either end of a foreign key, and REPLACE deletes
    /// a row for a conflict on one UNIQUE index, SQLite 3.50.2 can then fail
    /// on a UNIQUE index that comes after it, though no row conflicts there:
    /// `PRAGMA foreign_keys=ON; CREATE TABLE c (x REFERENCES t(d) ON UPDATE
    /// CASCADE); CREATE TABLE t (a INTEGER PRIMARY KEY, d INTEGER UNIQUE, b
    /// INTEGER, UNIQUE (a, b)); INSERT INTO t VALUES (1, 1, 1), (7, 4, 6);
    /// UPDATE OR REPLACE t SET d = 2;` fails with "UNIQUE constraint failed:
    /// t.a, t.b". A key without an action can show it too: `PRAGMA
    /// foreign_keys=ON; CREATE TABLE t (a INTEGER PRIMARY KEY, w UNIQUE, m
    /// UNIQUE, r REAL, UNIQUE (a, r)); CREATE TABLE c (x REFERENCES t(m));
    /// INSERT INTO t VALUES (2, NULL, 'x', 1.0), (3, 'y', NULL, 4.0); UPDATE
    /// OR REPLACE t SET r = 4.0, w = 1;` fails with "UNIQUE constraint
    /// failed: t.a, t.r". So can a key of the table itself, when no key
    /// references it: `PRAGMA foreign_keys=ON; CREATE TABLE p (id INTEGER
    /// PRIMARY KEY); CREATE TABLE t (a INTEGER PRIMARY KEY, w UNIQUE, r
    /// REAL, x REFERENCES p, UNIQUE (a, r)); INSERT INTO t VALUES (2, NULL,
    /// 1.0, NULL), (3, 'y', 4.0, NULL); UPDATE OR REPLACE t SET r = 4.0, w =
    /// 1;` fails with "UNIQUE constraint failed: t.a, t.r". None of these
    /// scripts fails without the key or with foreign keys off. An UPDATE in
    /// the body of a trigger uses the conflict clause of the outer
    /// statement, so an INSERT OR REPLACE that fires such an UPDATE fails
    /// too.
    ///
    /// Avoided, more broadly than the cases above need, by not writing
    /// UPDATE OR REPLACE to a table that has two or more UNIQUE indexes when
    /// the table has a foreign key or any foreign key references it, by not
    /// writing OR REPLACE when a table that the write can change has a
    /// trigger and some table could show the gap, and by writing no OR
    /// REPLACE in trigger bodies: a body runs after later statements can add
    /// such a key or index. Delete the gap when the bundled SQLite is 3.54
    /// or later.
    UpdateOrReplaceFailsOnLaterUniqueIndexInBundledSqlite,
    /// #12120: Turso matches the parent columns of a foreign key to a
    /// UNIQUE index or PRIMARY KEY only in the order of the index, where
    /// SQLite accepts any order. For example, after `CREATE TABLE p (a, b,
    /// UNIQUE (a, b)); CREATE TABLE c (x, y, FOREIGN KEY (x, y) REFERENCES p
    /// (b, a));`, writes to `c` and `PRAGMA foreign_key_check` fail in Turso
    /// with "foreign key mismatch". The generator references a key in its own
    /// order, so the gap shows only when a later index change leaves a key
    /// of the same columns in another order and none in the order of the
    /// foreign key: DROP INDEX of the index in that order, or CREATE UNIQUE
    /// INDEX in another order after that index is gone. Avoided by not
    /// dropping such an index and by making such a new index non-unique.
    PermutedParentKeyIsMismatch,
    /// #10744: in a STRICT table, Turso checks the column types of a row
    /// before its INTEGER PRIMARY KEY conflict, so INSERT OR IGNORE of a
    /// row whose key exists and whose other value has the wrong type fails
    /// where SQLite skips the row. With OR ROLLBACK, SQLite ends the
    /// transaction where Turso fails only the statement. Avoided by not
    /// writing INSERT OR IGNORE into STRICT tables, by writing no OR IGNORE
    /// or OR REPLACE into a STRICT table in a trigger body, and by writing
    /// no conflict clause but OR ABORT on a write of a view whose triggers
    /// can write a STRICT table.
    StrictTypeCheckBeforeRowidConflict,
    /// #9029 (and #7474 after a rollback): in MVCC mode, when Turso chooses
    /// the rowid of a new row, it chooses another rowid than SQLite. Turso
    /// continues from the largest rowid that the table ever had, also after
    /// the rows that held it were deleted or rolled back. Avoided for an
    /// INTEGER PRIMARY KEY by always writing it with a value, and by not
    /// creating a dropped parent table again while a trigger exists and a
    /// generated trigger body inserts into a table of that name: the body,
    /// written for the dropped table, can insert into the new table without
    /// its new INTEGER PRIMARY KEY. For the hidden rowid of a
    /// table without one, the oracle leaves the rowids out of the table
    /// snapshots and of `PRAGMA foreign_key_check`, and compares the rows as
    /// a multiset.
    MvccAssignsOtherRowids,
    /// Skipped test `table-info-of-view-whose-table-is-dropped` in
    /// `sqlite/conformance/sqlite-sqltests/pragma/table_info_view.sqltest`,
    /// found by this fuzzer: after a DROP TABLE of a table that a view
    /// reads, `PRAGMA table_info` of the view gives the columns
    /// that the view had on Turso, where SQLite fails with "no such table:
    /// main.t". A query of the view fails on both. Accepted by the schema
    /// comparison: a view whose columns SQLite cannot read has no columns on
    /// both engines, so the generator does not use it.
    BrokenViewKeepsColumnsInTableInfo,
    /// Skipped test `temp-trigger-on-attached-table-writes-main-table` in
    /// `sqlite/conformance/sqlite-sqltests/temp-trigger-on-attached-table.sqltest`,
    /// found by this fuzzer: the body of a TEMP trigger on a table of an
    /// attached database finds its tables in that database
    /// only, so a table of the main database fails with "no such table:
    /// aux.m". SQLite looks for the table in the temp database, then in the
    /// main database, then in the attached databases. Example: `ATTACH
    /// ':memory:' AS aux; CREATE TABLE m(x); CREATE TABLE aux.a(y); CREATE
    /// TEMP TRIGGER tt BEFORE INSERT ON a BEGIN DELETE FROM m; END; INSERT
    /// INTO aux.a VALUES (2);`. Avoided by making no TEMP trigger on a
    /// table of an attached database whose WHEN clause or body names a
    /// table or view of the temp or the main database.
    TempTriggerBodyResolvedInOtherDatabase,
    /// Skipped test `temp-triggers-on-main-view-fire-in-hash-order` in
    /// `sqlite/conformance/sqlite-sqltests/temp-trigger-fire-order.sqltest`,
    /// found by this fuzzer: SQLite fires the TEMP triggers on a table or
    /// view of another database in the order of the hash table of the temp
    /// schema. Turso fires them oldest first, which is that
    /// order while the hash table is a plain list. When the temp schema
    /// holds five triggers, for example four TEMP triggers and the one that
    /// a RETURNING clause adds for the time of its statement, SQLite puts
    /// the hash table in buckets, and the order changes. Example: `CREATE
    /// TABLE h(a); CREATE TEMP TRIGGER h1 AFTER INSERT ON h BEGIN SELECT 1;
    /// END; CREATE TEMP TRIGGER h2 AFTER UPDATE ON h BEGIN SELECT 1; END;`,
    /// two TEMP INSTEAD OF INSERT triggers on a view `v` of the main
    /// database, `DELETE FROM h RETURNING a;`, then an INSERT into `v`: the
    /// triggers of `v` fire in the opposite order in SQLite. Avoided by not
    /// creating a TEMP trigger on a table or view of another database that
    /// has a TEMP trigger for the same timing and event.
    TempTriggersFireInHashOrderInSqlite,
    /// Skipped test `journal-mode-switch-to-mvcc-changes-no-row` in
    /// `sqlite/conformance/turso-sqltests/mvcc_journal_mode_switch_changes.sqltest`,
    /// found by this fuzzer: on a database file, `PRAGMA journal_mode =
    /// 'mvcc'` adds 1 to `changes()` and `total_changes()` on Turso. A
    /// switch of the journal mode changes no row, and SQLite keeps the
    /// counters, for example after `PRAGMA journal_mode = 'wal'`. The fuzzer
    /// switches its Turso database to MVCC with this pragma, so in MVCC runs
    /// `total_changes()` is 1 more on Turso, and `changes()` is 1 until the
    /// first write. Avoided by not reading the change counters in MVCC runs.
    MvccSwitchCountsAsChange,
    /// Skipped tests in
    /// `sqlite/conformance/sqlite-sqltests/trigger-select-order-by-distinct.sqltest`,
    /// found by this fuzzer: SQLite drops the ORDER BY and the DISTINCT of
    /// a SELECT statement in a trigger body before it finds the tables of
    /// the statement, because the trigger does not use the rows
    /// (`IgnorableOrderby` and `IgnorableDistinct` in `sqlite3Select`).
    /// Turso keeps them. So a table that only the ORDER BY names must exist
    /// on Turso, and with LIMIT, Turso can compute other rows than SQLite.
    /// Example: `CREATE TABLE t(a); CREATE TABLE m(x); CREATE TRIGGER tr
    /// AFTER INSERT ON t BEGIN SELECT a FROM t ORDER BY (SELECT x FROM m);
    /// END; DROP TABLE m; INSERT INTO t VALUES (1);` fails with "no such
    /// table: m" on Turso only. Avoided by writing no ORDER BY in the
    /// SELECT statements of trigger bodies, and no DISTINCT in their last
    /// SELECT core.
    TriggerSelectKeepsOrderByAndDistinct,
}

impl KnownGap {
    /// Whether the gap can show in a run of `dialect`, with Turso in MVCC
    /// mode when `mvcc` is set.
    pub fn can_show(self, dialect: Dialect, mvcc: bool) -> bool {
        self.applies_to(dialect) && (mvcc || !self.needs_mvcc())
    }

    /// Whether the gap can show in `dialect`.
    pub fn applies_to(self, dialect: Dialect) -> bool {
        match self {
            KnownGap::FailedStatementKeepsDeferredViolations
            | KnownGap::ReplaceOrUpsertSkipsCheckInSqlite
            | KnownGap::RepeatedParentColumnChecksOneChildColumnInSqlite
            | KnownGap::DropTableUndercountsMissingParentInSqlite
            | KnownGap::RollbackToRestoresPragmaDeferredViolationsInSqlite
            | KnownGap::RemovedForgottenOrphanUndercountsInSqlite
            | KnownGap::UpdateOrReplaceFailsOnLaterUniqueIndexInBundledSqlite
            | KnownGap::PermutedParentKeyIsMismatch
            | KnownGap::StrictTypeCheckBeforeRowidConflict
            | KnownGap::MvccAssignsOtherRowids
            | KnownGap::BrokenViewKeepsColumnsInTableInfo
            | KnownGap::TempTriggerBodyResolvedInOtherDatabase
            | KnownGap::TempTriggersFireInHashOrderInSqlite
            | KnownGap::MvccSwitchCountsAsChange
            | KnownGap::TriggerSelectKeepsOrderByAndDistinct => dialect == Dialect::Sqlite,
            KnownGap::TursopgRefusesAddColumnNotNull
            | KnownGap::TursopgRefusesDropConstrainedColumn
            | KnownGap::TursopgKeepsLongIdentifiers
            | KnownGap::TursopgPrintsDefaultsDifferently
            | KnownGap::TursopgLeavesConfkeyEmpty
            | KnownGap::TursopgChecksRestrictFirst
            | KnownGap::TursopgMissingFunctions
            | KnownGap::TursopgChecksValuesOnlyWhenWriting
            | KnownGap::TursopgComparesTextAsBytes
            | KnownGap::TursopgReportsMissingIndexAs22000
            | KnownGap::TursopgRefusesDropOfLastKeyOrderIndex
            | KnownGap::TursopgConfusesSameNameTablesInJoin => dialect == Dialect::Postgres,
        }
    }

    /// Whether the gap shows only when Turso runs in MVCC mode.
    fn needs_mvcc(self) -> bool {
        match self {
            KnownGap::MvccAssignsOtherRowids | KnownGap::MvccSwitchCountsAsChange => true,
            KnownGap::FailedStatementKeepsDeferredViolations
            | KnownGap::TursopgRefusesAddColumnNotNull
            | KnownGap::TursopgRefusesDropConstrainedColumn
            | KnownGap::TursopgKeepsLongIdentifiers
            | KnownGap::TursopgPrintsDefaultsDifferently
            | KnownGap::TursopgLeavesConfkeyEmpty
            | KnownGap::TursopgChecksRestrictFirst
            | KnownGap::TursopgMissingFunctions
            | KnownGap::TursopgChecksValuesOnlyWhenWriting
            | KnownGap::TursopgComparesTextAsBytes
            | KnownGap::TursopgReportsMissingIndexAs22000
            | KnownGap::TursopgRefusesDropOfLastKeyOrderIndex
            | KnownGap::TursopgConfusesSameNameTablesInJoin
            | KnownGap::ReplaceOrUpsertSkipsCheckInSqlite
            | KnownGap::RepeatedParentColumnChecksOneChildColumnInSqlite
            | KnownGap::DropTableUndercountsMissingParentInSqlite
            | KnownGap::RollbackToRestoresPragmaDeferredViolationsInSqlite
            | KnownGap::RemovedForgottenOrphanUndercountsInSqlite
            | KnownGap::UpdateOrReplaceFailsOnLaterUniqueIndexInBundledSqlite
            | KnownGap::PermutedParentKeyIsMismatch
            | KnownGap::StrictTypeCheckBeforeRowidConflict
            | KnownGap::BrokenViewKeepsColumnsInTableInfo
            | KnownGap::TempTriggerBodyResolvedInOtherDatabase
            | KnownGap::TempTriggersFireInHashOrderInSqlite
            | KnownGap::TriggerSelectKeepsOrderByAndDistinct => false,
        }
    }
}

/// The set of known gaps that a run avoids.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AvoidedGaps(BTreeSet<KnownGap>);

impl AvoidedGaps {
    /// Avoid every known gap. This is the default, so that a run reports
    /// only new differences.
    pub fn all() -> Self {
        Self(KnownGap::iter().collect())
    }

    /// Avoid nothing, to see which gaps still reproduce.
    pub fn none() -> Self {
        Self(BTreeSet::new())
    }

    pub fn contains(&self, gap: KnownGap) -> bool {
        self.0.contains(&gap)
    }

    /// The avoided gaps, in declaration order.
    pub fn iter(&self) -> impl Iterator<Item = KnownGap> + '_ {
        self.0.iter().copied()
    }

    /// Stop avoiding `gap`.
    pub fn remove(&mut self, gap: KnownGap) {
        self.0.remove(&gap);
    }
}

impl Default for AvoidedGaps {
    fn default() -> Self {
        Self::all()
    }
}
