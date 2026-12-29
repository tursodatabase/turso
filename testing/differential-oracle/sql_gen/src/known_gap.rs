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
    /// DELETE or ON UPDATE RESTRICT key of a parent row before it deletes or
    /// updates the row, and runs the actions of the row, with all that they
    /// cascade to, before it goes to the next row. PostgreSQL first deletes
    /// or updates all rows of the statement. Then it runs the RI triggers of
    /// each row in the order in which the statement's plan visits the rows
    /// (the stored order for a sequential scan), and the triggers of one row
    /// in the order in which the keys were created. The triggers of the rows
    /// that an action changes go to the end of that queue. So the engines
    /// differ when another key with an action for the same event removes
    /// the child row from the RESTRICT key:
    ///
    /// - The action key comes first: `CREATE TABLE t (id bigint PRIMARY
    ///   KEY, a bigint REFERENCES t(id) ON DELETE CASCADE, b bigint
    ///   REFERENCES t(id) ON DELETE RESTRICT); INSERT INTO t VALUES
    ///   (7,NULL,NULL),(8,7,7); DELETE FROM t WHERE id=7;` passes in
    ///   PostgreSQL and fails with 23001 in tursopg.
    /// - The RESTRICT key comes first, and the DELETE has more than one
    ///   row: `CREATE TABLE p (id bigint PRIMARY KEY); CREATE TABLE c (id
    ///   int PRIMARY KEY, r bigint REFERENCES p(id) ON DELETE RESTRICT, k
    ///   bigint REFERENCES p(id) ON DELETE CASCADE); INSERT INTO p VALUES
    ///   (6), (5); INSERT INTO c VALUES (1, 5, 6); DELETE FROM p;` passes in
    ///   PostgreSQL (seed 3845342127523504269), and fails with 23001 in
    ///   tursopg, which deletes 5 first. With `c VALUES (1, 6, 5)`,
    ///   PostgreSQL fails and tursopg passes.
    /// - A CASCADE key of the child to another table that a DELETE of the
    ///   parent cascades to: `CREATE TABLE p (id bigint PRIMARY KEY); CREATE
    ///   TABLE b (id bigint PRIMARY KEY, pid bigint REFERENCES p ON DELETE
    ///   CASCADE); CREATE TABLE a (id bigint PRIMARY KEY, pid bigint
    ///   REFERENCES p ON DELETE RESTRICT, bid bigint REFERENCES b ON DELETE
    ///   CASCADE); INSERT INTO p VALUES (1), (2); INSERT INTO b VALUES (10,
    ///   1); INSERT INTO a VALUES (100, 2, 10); DELETE FROM p;` fails with
    ///   23001 in PostgreSQL. tursopg deletes the row of `a` through `b`
    ///   before it checks the second row of `p`, and passes.
    /// - One statement changes both rows of a table that references itself:
    ///   `CREATE TABLE t (id bigint PRIMARY KEY, b bigint REFERENCES t(id)
    ///   ON DELETE RESTRICT); INSERT INTO t VALUES (7,NULL),(8,7); DELETE
    ///   FROM t WHERE id IN (7,8);` passes in PostgreSQL, which deletes both
    ///   rows before it checks, and fails with 23001 in tursopg.
    ///
    /// When the order in which the plan visits the rows decides, Turso
    /// cannot copy PostgreSQL. Avoided by giving NO ACTION to one key of
    /// each such pair: no RESTRICT key shares its child table, parent table
    /// and event with a CASCADE, SET NULL or SET DEFAULT key, no RESTRICT key
    /// references its own table, and no ON DELETE RESTRICT key goes to a
    /// table whose DELETE can also delete rows of the child through CASCADE
    /// keys.
    /// An ON DELETE NO ACTION key that this gives can become ON DELETE SET
    /// NULL when the policy also avoids
    /// [`KnownGap::TursopgChecksNoActionAtStatementEnd`].
    TursopgChecksRestrictFirst,
    /// No issue yet, found by this fuzzer (see `FIXME(pg-triggers)` at
    /// `checks_restrict_before_actions` in `postgres/frontend/facts.rs`):
    /// PostgreSQL checks an ON DELETE NO ACTION key of a deleted parent row
    /// when the RI trigger of the key runs. It runs the triggers after it
    /// deletes all rows of the statement, row by row in the order in which
    /// the statement's plan visits the rows (the stored order for a
    /// sequential scan), and the triggers of one row in the order in which
    /// the keys were created. The triggers of the rows that a CASCADE
    /// deletes run after those. ON DELETE SET DEFAULT checks the key in the
    /// same way after it writes the default. tursopg counts the violations
    /// and checks the count at the end of the statement. So when a CASCADE
    /// deletes the child row after the check, PostgreSQL fails with 23503
    /// and tursopg passes:
    ///
    /// - The NO ACTION key comes first: `CREATE TABLE p (id bigint PRIMARY
    ///   KEY); CREATE TABLE c (id bigint PRIMARY KEY, a bigint REFERENCES p
    ///   ON DELETE NO ACTION, b bigint REFERENCES p ON DELETE CASCADE);
    ///   INSERT INTO p VALUES (1); INSERT INTO c VALUES (6, 1, 1); DELETE
    ///   FROM p;`. With the keys in the other order, both engines pass.
    /// - The CASCADE key comes first, and it deletes the child row for a
    ///   later parent row: the same tables with `b` before `a`, and `INSERT
    ///   INTO p VALUES (1), (2); INSERT INTO c VALUES (6, 2, 1); DELETE FROM
    ///   p;`.
    /// - The CASCADE key goes to another table that the DELETE cascades to:
    ///   `CREATE TABLE p (id bigint PRIMARY KEY); CREATE TABLE b (id bigint
    ///   PRIMARY KEY, pid bigint REFERENCES p ON DELETE CASCADE); CREATE
    ///   TABLE a (id bigint PRIMARY KEY, bid bigint REFERENCES b ON DELETE
    ///   CASCADE, pid bigint REFERENCES p ON DELETE NO ACTION); INSERT INTO
    ///   p VALUES (1); INSERT INTO b VALUES (10, 1); INSERT INTO a VALUES
    ///   (100, 10, 1); DELETE FROM p;`.
    ///
    /// With SET DEFAULT, the result can depend on the order in which the
    /// plan visits the rows (seed 2035710884855204315), which Turso cannot
    /// copy. Avoided by giving ON DELETE SET NULL to one key of each such
    /// pair: no key whose ON DELETE is NO ACTION (written or left out) or
    /// SET DEFAULT goes to a table whose DELETE can also delete rows of the
    /// child through CASCADE keys.
    TursopgChecksNoActionAtStatementEnd,
    /// No issue yet, found by this fuzzer (see `FIXME(pg-triggers)` in
    /// `op_program` in `core/vdbe/execute.rs`):
    /// tursopg runs the action of a foreign key when it writes each parent
    /// row, so the action can change a later row of the same statement
    /// before the statement reads or writes that row. PostgreSQL first
    /// writes all rows of the statement, and then runs the actions and the
    /// checks as RI triggers, row by row. So the engines differ for a key
    /// to the table itself with ON UPDATE CASCADE, SET NULL or SET DEFAULT,
    /// when one UPDATE changes the parent key of some rows and reads or
    /// writes the child columns of other rows:
    ///
    /// - `CREATE TABLE t (id int PRIMARY KEY, p int REFERENCES t ON UPDATE
    ///   SET NULL); INSERT INTO t VALUES (1, NULL), (2, 1); UPDATE t SET id
    ///   = id + 10, p = p + 5;` fails with 23503 in PostgreSQL (seed
    ///   18230411219035848534). tursopg computes `p + 5` from the NULL that
    ///   the action of the first row wrote, and passes.
    /// - In PostgreSQL, the check of a row can come before the action of a
    ///   later row that repairs it, so the result depends on the order in
    ///   which the plan visits the rows (seed 13700109510681127414).
    /// - The same table with ON UPDATE CASCADE: `UPDATE t SET id = id + 10
    ///   RETURNING *` returns `12 | 1` for the second row in PostgreSQL, and
    ///   `12 | 11` in tursopg.
    ///
    /// DELETE ... RETURNING shows the same difference with ON DELETE
    /// actions, but the generator does not write it: with `ON DELETE SET
    /// NULL` in place of the ON UPDATE action, `DELETE FROM t RETURNING id,
    /// p` returns `1|` and `2|1` in PostgreSQL, and `1|` and `2|` in
    /// tursopg; with `ON DELETE CASCADE`, tursopg returns only `1|`. Avoided
    /// by giving ON UPDATE NO ACTION to every key to the table itself. To
    /// avoid it in the UPDATE statements instead, the generator would have
    /// to keep out every read of the child columns, also in RETURNING,
    /// upserts and UPDATE ... FROM, whenever the parent key changes.
    TursopgRunsKeyActionsPerRow,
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
    /// No issue yet, found by this fuzzer; SQLite's behavior, which Turso
    /// does not copy: SQLite (3.50 and 3.54) can store an orphan that INSERT
    /// OR REPLACE, UPDATE OR REPLACE or an upsert's DO UPDATE writes, and,
    /// when a trigger writes the parent table, also an orphan that another
    /// write or a foreign key action writes. `PRAGMA foreign_key_check` then
    /// reports the orphan. Turso checks the row and fails. It happens in two
    /// ways.
    ///
    /// SQLite does not check a foreign key with an ON DELETE or ON UPDATE
    /// SET NULL action when the bytecode of the statement has that action
    /// before the check, even if the action never runs. `isSetNullAction`
    /// reads the trigger program that the statement started to compile
    /// last, not the one that it compiles now. Without triggers, only the
    /// conflict handling of REPLACE and DO UPDATE compiles the action of a
    /// parent table before a check:
    ///
    /// - REPLACE deletes rows of the key's parent table, directly or
    ///   through a CASCADE: `CREATE TABLE t (id INTEGER PRIMARY KEY, c
    ///   INTEGER REFERENCES t(id) ON DELETE SET NULL); REPLACE INTO t VALUES
    ///   (1, 5);`.
    /// - DO UPDATE sets the parent key: `CREATE TABLE w (id INTEGER PRIMARY
    ///   KEY, a INTEGER REFERENCES w(id) ON UPDATE SET NULL); INSERT INTO w
    ///   VALUES (6, 1) ON CONFLICT (id) DO UPDATE SET id = 9;`.
    ///
    /// A trigger body that changes the rows of the parent table, directly
    /// or through foreign key actions, compiles the action when SQLite
    /// compiles the trigger. Then SQLite can skip every later check of the
    /// key in the statement. SQLite compiles the triggers of an UPDATE, the
    /// BEFORE triggers of an INSERT and the triggers that DO UPDATE fires
    /// before their checks, and a body compiles its statements in order.
    /// For example, with `CREATE TABLE p (id INTEGER PRIMARY
    /// KEY); CREATE TABLE c (id INTEGER PRIMARY KEY, n INT REFERENCES p(id)
    /// ON UPDATE SET NULL); CREATE TRIGGER tr AFTER UPDATE ON c BEGIN UPDATE
    /// p SET id = 5 WHERE 0; END; INSERT INTO c VALUES (1, NULL);`, the
    /// statement `UPDATE OR ABORT c SET n = 7;` stores an orphan. So does
    /// the UPDATE that an ON DELETE SET DEFAULT action of the same key runs:
    /// `CREATE TABLE c (id INTEGER PRIMARY KEY, x INTEGER DEFAULT (99)
    /// REFERENCES p(id) ON DELETE SET DEFAULT ON UPDATE SET NULL); CREATE
    /// TRIGGER tr AFTER UPDATE ON c FOR EACH ROW WHEN NEW.x IS NOT NULL
    /// BEGIN UPDATE p SET id = 7 WHERE id = NEW.x; END; INSERT INTO p VALUES
    /// (5), (6); INSERT INTO c VALUES (3, 6); DELETE FROM p WHERE id = 6;`.
    ///
    /// And in a table that references itself, a DO UPDATE that sets the
    /// parent key of a row that references itself cancels the count of an
    /// orphan that an earlier row of the statement inserted: `CREATE TABLE s
    /// (id INTEGER PRIMARY KEY, th TEXT UNIQUE, pe TEXT REFERENCES s(th));
    /// INSERT INTO s VALUES (9, '2', '2'); INSERT INTO s VALUES (1, '1',
    /// 'x'), (5, '2', NULL) ON CONFLICT (th) DO UPDATE SET th =
    /// excluded.th;`.
    ///
    /// Avoided in two parts. No OR REPLACE and no DO UPDATE is written to a
    /// table that has a foreign key whose parent table the write can change
    /// through foreign key actions (the table itself counts as such a
    /// parent). And no trigger body changes the rows of the parent table of
    /// a SET NULL key: a body statement does not write a table whose write
    /// would change them (it is a SELECT when every table is such a table),
    /// a trigger on a key table does not get a body that would, a new SET
    /// NULL key does not reference a table that a body changes, a new key
    /// does not make a body change such a parent, and a new or renamed
    /// table does not take the name of a table that a body writes. The
    /// fuzzer reads the tables that each body writes from the stored
    /// CREATE TRIGGER statement.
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
    /// lists a column twice or that such a unique index matches, and by
    /// making a new index that lists a column twice non-unique when it would
    /// match the parent key of a foreign key.
    RepeatedParentColumnChecksOneChildColumnInSqlite,
    /// No issue yet, found by this fuzzer; SQLite's behavior (3.50 and
    /// 3.54), which Turso copies for INSERT but not for UPDATE. An UPDATE or
    /// an upsert's DO UPDATE writes a row whose key to its own table, through
    /// a UNIQUE index, equals the row's own parent key only after the
    /// affinity of the parent column, or only under its collation. SQLite
    /// counts a violation, and Turso does not. `PRAGMA foreign_keys=ON;
    /// CREATE TABLE t (b INTEGER UNIQUE, d TEXT REFERENCES t(b)); INSERT
    /// INTO t VALUES (5, NULL); UPDATE t SET d = 5;` fails in SQLite and
    /// passes in Turso. With a deferred key the difference shows at COMMIT:
    /// `CREATE TABLE t (u INTEGER UNIQUE, r TEXT REFERENCES t(u) DEFERRABLE
    /// INITIALLY DEFERRED); BEGIN; INSERT INTO t VALUES (4, NULL); UPDATE t
    /// SET r = 4; COMMIT;` fails in SQLite and commits in Turso. An INTEGER
    /// child of a REAL parent shows it above 2^53: `CREATE TABLE r (b REAL
    /// UNIQUE, d INTEGER REFERENCES r(b)); INSERT INTO r VALUES
    /// (9007199254740992.0, NULL); UPDATE r SET d = 9007199254740993;`. A
    /// parent key that is the rowid (INTEGER PRIMARY KEY) does not show it.
    ///
    /// `sqlite3Update` deletes the old index entries of the row before it
    /// checks the new key. The check first compares the new key with the
    /// row's own parent key (`fkLookupParent`), with `OP_Ne`, which applies
    /// no affinity and no collation. Then it looks for the key in the index
    /// with the affinity applied, but the row's own entry is gone. Turso
    /// checks before it changes the index, so it finds the row's entry, as
    /// the documented rule and `PRAGMA foreign_key_check` of both engines
    /// say. For INSERT, Turso copies SQLite on purpose: see the test
    /// `fk-self-unique-parent-affinity-does-not-coerce-same-row-child` in
    /// `foreign_keys.sqltest`.
    ///
    /// Avoided by giving each child column of a key to its own table the
    /// type of its parent column, when the parent key is not the rowid. So
    /// `FkShape::CrossType` uses another parent table or the rowid. The
    /// generator writes no COLLATE, so the collation case does not show. A
    /// table that RENAME TO gives the name of the missing parent of its own
    /// key gets a key to itself; that is not avoided.
    SelfReferenceUpdateComparesOwnKeyWithoutAffinityInSqlite,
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
    /// #13926: in the bundled SQLite (3.50.2), a multi-row INSERT with an
    /// ON CONFLICT DO UPDATE arm opens no statement journal when no
    /// constraint check of the statement can abort. When a later row then
    /// fails with an error that no such check raises, such as a STRICT type
    /// error or "datatype mismatch" for an INTEGER PRIMARY KEY, the rows
    /// that the statement inserted or updated before stay in the open
    /// transaction. SQLite 3.54 and Turso undo them. For example, after
    /// `CREATE TABLE t (a INTEGER PRIMARY KEY, b INTEGER) STRICT; INSERT
    /// INTO t VALUES (4, 1); BEGIN; INSERT INTO t VALUES (4, 8), (5, 1.5) ON
    /// CONFLICT (a) DO UPDATE SET b = excluded.b;`, the bundled SQLite has
    /// the row (4, 8). An upsert in a trigger body shows the gap too, with
    /// DO NOTHING or DO UPDATE, when a multi-row statement fires the trigger
    /// and a later row fails: then the bundled SQLite keeps the rows that
    /// the statement and the trigger wrote before. Avoided by writing no ON
    /// CONFLICT DO UPDATE on an INSERT of two or more rows while a
    /// transaction is open, and no ON CONFLICT clause in a trigger body.
    /// Delete the gap when the bundled SQLite is 3.54 or later.
    UpsertKeepsEarlierRowsAfterErrorInBundledSqlite,
    /// No issue needed: a bug of the SQLite that rusqlite bundles in this
    /// workspace (3.50.2), fixed by SQLite check-in 5d9e5cddec (Git mirror
    /// 61974281e434) and in 3.54; SQLite 3.54 and Turso agree. When a
    /// statement writes a new parent key while a counter of foreign key
    /// violations is not zero, SQLite looks for the child rows of the new
    /// key (`fkScanChildren`) with an index on the child column. With one
    /// column in the index, `codeAllEqualityTerms` uses the register of the
    /// new value itself and converts it in place to the affinity of the
    /// child column. RETURNING and AFTER triggers then read the converted
    /// value. The stored value does not change. `PRAGMA foreign_keys=ON;
    /// CREATE TABLE p (a INTEGER PRIMARY KEY, b TEXT UNIQUE); CREATE TABLE c
    /// (x INTEGER REFERENCES p(b) DEFERRABLE INITIALLY DEFERRED); CREATE
    /// INDEX cx ON c(x); BEGIN; INSERT INTO c VALUES (99); INSERT INTO p
    /// VALUES (4, '5'); UPDATE p SET b = 1 RETURNING b, typeof(b);` returns
    /// `1|integer` in SQLite 3.50.2, and `1|text` in Turso and SQLite 3.54.
    /// An INSERT of a parent row (`INSERT INTO p VALUES (4, 1) RETURNING b,
    /// typeof(b)` in place of the last two statements), the DO UPDATE of an
    /// upsert, and an AFTER INSERT or AFTER UPDATE trigger on `p` that reads
    /// `NEW.b` show the same difference. It shows when the child column is
    /// INTEGER, REAL or NUMERIC and the parent column is neither INTEGER nor
    /// NUMERIC.
    ///
    /// Avoided by not returning, from an UPDATE, a parent key column whose
    /// child column has such an affinity. The generator does not track the
    /// counters or the indexes, so it does this for every such key. The
    /// generator writes no RETURNING clause for an INSERT or an upsert now;
    /// a generator for one must leave out the same columns. AFTER triggers
    /// are not avoided. Delete the gap when the bundled SQLite is 3.54 or
    /// later.
    ChildScanConvertsNewParentKeyInBundledSqlite,
    /// No issue needed: a bug of the SQLite that rusqlite bundles in this
    /// workspace (3.50.2), which SQLite 3.55 removes; SQLite 3.54 removes
    /// only the INTEGER PRIMARY KEY case. In an open transaction, SQLite
    /// undoes the writes of a failed statement only with a statement
    /// journal, a record of the pages that the statement changed. It opens
    /// one only when the statement can write more than one row in any table
    /// (a trigger or a foreign key action counts) and has a check that ends
    /// it with ABORT.
    /// A check with OR IGNORE, FAIL, ROLLBACK or REPLACE does not count, and
    /// a statement of a trigger body takes the conflict clause of the
    /// statement that fired it. SQLite 3.50.2 does not count the type check
    /// of a STRICT column (`OP_TypeCheck`) or the conversion of a new INTEGER
    /// PRIMARY KEY value (`OP_MustBeInt`) either. So when one of them fails
    /// after the statement wrote a row, SQLite keeps that row. The check of
    /// an immediate foreign key counts and hides the gap, except for the
    /// CASCADE and SET NULL actions of a key (see
    /// [`KnownGap::KeyActionMissesCountedChildInSqlite`]), so the
    /// scripts below use deferred keys. Turso opens a statement journal for
    /// foreign keys, RETURNING and DO UPDATE, and undoes the row. With
    /// `PRAGMA foreign_keys=ON; CREATE TABLE p (id INTEGER PRIMARY KEY);`:
    ///
    /// - A later row: `CREATE TABLE t (b INTEGER, c INTEGER REFERENCES p
    ///   DEFERRABLE INITIALLY DEFERRED) STRICT; BEGIN; INSERT INTO t VALUES
    ///   (1, NULL), ('x', NULL);` fails with "cannot store TEXT value in
    ///   INTEGER column t.b" in both engines, and then SQLite 3.50.2 and 3.54
    ///   keep `1|`, and Turso keeps no row. A later row of an UPDATE shows it
    ///   too.
    /// - A trigger body, after a statement of one row: `CREATE TABLE s (v
    ///   INTEGER) STRICT; CREATE TABLE c (x, k INTEGER REFERENCES p
    ///   DEFERRABLE INITIALLY DEFERRED); CREATE TRIGGER tr AFTER INSERT ON c
    ///   BEGIN INSERT INTO s VALUES (NEW.x); END; BEGIN; INSERT INTO c VALUES
    ///   ('a', NULL);` fails, and SQLite keeps the row of `c`.
    /// - An ON DELETE SET DEFAULT action: `CREATE TABLE c (v INTEGER DEFAULT
    ///   ('x') REFERENCES p ON DELETE SET DEFAULT DEFERRABLE INITIALLY
    ///   DEFERRED) STRICT; INSERT INTO p VALUES (1); INSERT INTO c VALUES
    ///   (1); BEGIN; DELETE FROM p;` fails, and SQLite keeps the DELETE. An
    ///   ON UPDATE CASCADE action shows it when the parent UPDATE has OR
    ///   IGNORE, FAIL or ROLLBACK.
    /// - One row: INSERT OR REPLACE deletes the conflicting row before the
    ///   type check of the new row, and a BEFORE INSERT trigger writes before
    ///   the type check of a DO UPDATE.
    /// - A new INTEGER PRIMARY KEY value that is not an integer, also in a
    ///   table that is not STRICT: `CREATE TABLE t (a INTEGER PRIMARY KEY, c
    ///   INTEGER REFERENCES t DEFERRABLE INITIALLY DEFERRED); INSERT INTO t
    ///   VALUES (1, NULL), (2, NULL); BEGIN; UPDATE OR IGNORE t SET a = iif(a
    ///   = 1, 10, 'x');` fails with "datatype mismatch" and keeps the row 10
    ///   in SQLite 3.50.2.
    ///
    /// A NOT NULL error does not show it, because SQLite counts NOT NULL
    /// with ABORT as a check that ends the statement. SQLite check-in
    /// 028f3f96a0 (Git mirror 8532bf12f45b, in 3.54) fixes the INTEGER
    /// PRIMARY KEY case, and f87579f05f (Git mirror 52acf77f59ba, in 3.55)
    /// fixes the STRICT case.
    ///
    /// Avoided by writing only accepted literals to a column with a checked
    /// type (a column of a STRICT table that is not ANY, or an INTEGER
    /// PRIMARY KEY) in every INSERT, upsert DO UPDATE and UPDATE while a
    /// transaction is open, and in every write of a trigger body. The
    /// generator counts as accepted: for INTEGER, integers, and reals and
    /// decimal text that are whole numbers below 2^53; for REAL, finite
    /// numbers and numeric text; for TEXT, all values but blobs; for BLOB,
    /// only blobs. A new STRICT table gets such a literal as the DEFAULT of
    /// such a column. For a deferred key, a key-table trigger does not copy
    /// a child value to a parent column with a checked type, the rowid
    /// included, unless the child column has a checked type whose values
    /// the parent column accepts; an ON UPDATE CASCADE from such a child
    /// column becomes NO ACTION under the same condition; and a dropped
    /// parent of such a CASCADE key is not created again. While the policy
    /// avoids [`KnownGap::ReplaceOrUpsertSkipsCheckInSqlite`], no new table
    /// takes the name of a table that a trigger body writes, so the body
    /// keeps the types it was written for. The generator writes no INSERT
    /// ... SELECT now; a generator for one must keep the same rule. Delete
    /// the gap when the bundled SQLite is 3.55 or later.
    DatatypeErrorKeepsEarlierRowsInBundledSqlite,
    /// #14053: SQLite up to 3.54, and Turso, which copies 3.54. A CASCADE or
    /// SET NULL action, ON DELETE or ON UPDATE, finds the child rows with
    /// `child_col = OLD.parent_col`, where OLD has no affinity. The count of
    /// violations at the end of the statement compares `parent_col =
    /// child_col` with the affinities of both columns combined, which is
    /// numeric when either column has a numeric affinity (INTEGER, REAL or
    /// NUMERIC). When the parent column has a numeric affinity and the
    /// child column does not, the action can leave a child row that the
    /// count finds, so the statement fails in both engines. SQLite opens no
    /// statement journal for these actions, so in an open transaction it
    /// keeps the writes of the failed statement, and Turso undoes them.
    /// `CREATE TABLE p (a INTEGER UNIQUE); CREATE TABLE c (x TEXT REFERENCES
    /// p(a) ON DELETE CASCADE); INSERT INTO p VALUES (2); INSERT INTO c
    /// VALUES (' 2'); PRAGMA foreign_keys=ON; BEGIN; DELETE FROM p;` fails
    /// in both engines, and then `p` has no row in SQLite 3.50.2 and 3.54,
    /// and keeps `2` in Turso. A parent key that is the rowid does not show
    /// it, because `OLD.rowid` has INTEGER affinity. SQLite 3.55 (check-in
    /// feb6d3a3016d) compares with the affinity of the parent column in the
    /// count and in every action, so the action deletes the child row and
    /// the DELETE passes; #14053 is to copy that rule in Turso.
    ///
    /// Avoided by giving each child column of a key with a CASCADE or SET
    /// NULL action the type of its parent column, when the parent key is not
    /// the rowid, the parent column has a numeric affinity and the child
    /// column does not. A key of `FkShape::CrossType` keeps its child types,
    /// and its CASCADE and SET NULL actions become NO ACTION instead. Delete
    /// the gap when #14053 is fixed and the fuzzer's SQLite is 3.55 or later.
    KeyActionMissesCountedChildInSqlite,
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
    /// where SQLite skips the row. Avoided by not writing INSERT OR IGNORE
    /// into STRICT tables.
    StrictTypeCheckBeforeRowidConflict,
    /// #9851: Turso runs a subquery expression where SQLite does not run it.
    /// Turso runs an uncorrelated subquery one time before the loops of the
    /// outer query. SQLite runs it the first time that an expression reads
    /// its result. So Turso also runs it when the outer query reads no row,
    /// and when the subquery is in a CASE branch or in an operand that SQLite
    /// does not evaluate. If the subquery raises an error, Turso fails where
    /// SQLite succeeds: `CREATE TABLE t (a); CREATE TABLE s (x); INSERT INTO s
    /// VALUES (-9223372036854775808); SELECT * FROM t WHERE 1 IN (SELECT 1
    /// FROM s WHERE abs(x));`. The errors that generated statements reach
    /// are "integer overflow" from abs() of the smallest integer and from
    /// sum(). The edge values leave out the integer limits, but conversions
    /// make them: `~` of a value at or above 2^63 - 1, a CAST to INTEGER of
    /// a value at or below -2^63, a shift, or a NUMERIC column that stores
    /// '9223372036854775807'.
    /// Accepted: when Turso fails with "integer overflow" on a statement
    /// that contains a subquery expression, the oracle does not run the
    /// statement on SQLite, so that a write that SQLite does is not missing
    /// in Turso. A subquery in the body of a trigger that the statement fires
    /// is not accepted.
    SubqueryRunsWhereSqliteSkipsIt,
    /// #13006: Turso stores the parent columns of a foreign key in lower
    /// case, so `PRAGMA foreign_key_list` does not report them as the
    /// statement writes them: after `CREATE TABLE p (Id INTEGER PRIMARY KEY);
    /// CREATE TABLE c (x REFERENCES p (Id));` it reports `id` for `c`.
    /// Avoided by running the PRAGMA only on tables whose foreign keys name
    /// lower-case parent columns. Accepted: the schema comparison takes the
    /// case from SQLite when the names differ only in this way. The test
    /// `known-bug-foreign-key-list-loses-parent-column-case` in
    /// `pragma/foreign_key_list.sqltest` fails when the bug is fixed.
    ForeignKeyLosesParentColumnCase,
    /// #6483: a CAST of a BLOB to TEXT in Turso replaces bytes that
    /// are not valid UTF-8, and SQLite keeps them. So the text has another
    /// length and another sort position: `SELECT LENGTH(CAST(X'FF80' AS
    /// TEXT));` returns 2 in Turso and 1 in SQLite. Avoided by giving a
    /// DISTINCT aggregate, which casts its argument to TEXT, the HEX() of a
    /// BLOB value. The test `known-bug-cast-invalid-utf8-blob-to-text` in
    /// `scalar-functions.sqltest` fails when the bug is fixed.
    CastToTextReplacesInvalidUtf8,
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
            | KnownGap::SelfReferenceUpdateComparesOwnKeyWithoutAffinityInSqlite
            | KnownGap::DropTableUndercountsMissingParentInSqlite
            | KnownGap::RollbackToRestoresPragmaDeferredViolationsInSqlite
            | KnownGap::RemovedForgottenOrphanUndercountsInSqlite
            | KnownGap::UpdateOrReplaceFailsOnLaterUniqueIndexInBundledSqlite
            | KnownGap::UpsertKeepsEarlierRowsAfterErrorInBundledSqlite
            | KnownGap::ChildScanConvertsNewParentKeyInBundledSqlite
            | KnownGap::DatatypeErrorKeepsEarlierRowsInBundledSqlite
            | KnownGap::KeyActionMissesCountedChildInSqlite
            | KnownGap::PermutedParentKeyIsMismatch
            | KnownGap::StrictTypeCheckBeforeRowidConflict
            | KnownGap::SubqueryRunsWhereSqliteSkipsIt
            | KnownGap::ForeignKeyLosesParentColumnCase
            | KnownGap::CastToTextReplacesInvalidUtf8
            | KnownGap::MvccAssignsOtherRowids => dialect == Dialect::Sqlite,
            KnownGap::TursopgRefusesAddColumnNotNull
            | KnownGap::TursopgRefusesDropConstrainedColumn
            | KnownGap::TursopgKeepsLongIdentifiers
            | KnownGap::TursopgPrintsDefaultsDifferently
            | KnownGap::TursopgLeavesConfkeyEmpty
            | KnownGap::TursopgChecksRestrictFirst
            | KnownGap::TursopgChecksNoActionAtStatementEnd
            | KnownGap::TursopgRunsKeyActionsPerRow
            | KnownGap::TursopgMissingFunctions
            | KnownGap::TursopgChecksValuesOnlyWhenWriting
            | KnownGap::TursopgComparesTextAsBytes
            | KnownGap::TursopgReportsMissingIndexAs22000
            | KnownGap::TursopgRefusesDropOfLastKeyOrderIndex => dialect == Dialect::Postgres,
        }
    }

    /// Whether the gap shows only when Turso runs in MVCC mode.
    fn needs_mvcc(self) -> bool {
        match self {
            KnownGap::MvccAssignsOtherRowids => true,
            KnownGap::FailedStatementKeepsDeferredViolations
            | KnownGap::TursopgRefusesAddColumnNotNull
            | KnownGap::TursopgRefusesDropConstrainedColumn
            | KnownGap::TursopgKeepsLongIdentifiers
            | KnownGap::TursopgPrintsDefaultsDifferently
            | KnownGap::TursopgLeavesConfkeyEmpty
            | KnownGap::TursopgChecksRestrictFirst
            | KnownGap::TursopgChecksNoActionAtStatementEnd
            | KnownGap::TursopgRunsKeyActionsPerRow
            | KnownGap::TursopgMissingFunctions
            | KnownGap::TursopgChecksValuesOnlyWhenWriting
            | KnownGap::TursopgComparesTextAsBytes
            | KnownGap::TursopgReportsMissingIndexAs22000
            | KnownGap::TursopgRefusesDropOfLastKeyOrderIndex
            | KnownGap::ReplaceOrUpsertSkipsCheckInSqlite
            | KnownGap::RepeatedParentColumnChecksOneChildColumnInSqlite
            | KnownGap::SelfReferenceUpdateComparesOwnKeyWithoutAffinityInSqlite
            | KnownGap::DropTableUndercountsMissingParentInSqlite
            | KnownGap::RollbackToRestoresPragmaDeferredViolationsInSqlite
            | KnownGap::RemovedForgottenOrphanUndercountsInSqlite
            | KnownGap::UpdateOrReplaceFailsOnLaterUniqueIndexInBundledSqlite
            | KnownGap::UpsertKeepsEarlierRowsAfterErrorInBundledSqlite
            | KnownGap::ChildScanConvertsNewParentKeyInBundledSqlite
            | KnownGap::DatatypeErrorKeepsEarlierRowsInBundledSqlite
            | KnownGap::KeyActionMissesCountedChildInSqlite
            | KnownGap::PermutedParentKeyIsMismatch
            | KnownGap::StrictTypeCheckBeforeRowidConflict
            | KnownGap::SubqueryRunsWhereSqliteSkipsIt
            | KnownGap::ForeignKeyLosesParentColumnCase
            | KnownGap::CastToTextReplacesInvalidUtf8 => false,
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
