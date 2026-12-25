//! Tests for how `PRAGMA journal_mode` reads and writes page 1 when an I/O
//! request fails, when the statement is dropped, and when another connection
//! changes page 1.

use std::sync::Arc;

use asserting::prelude::*;
use turso_core::storage::database::DatabaseFile;
use turso_core::{
    CipherMode, ConnectOpts, Connection, Database, DatabaseOpts, EncryptionKey, EncryptionOpts,
    IOResult, LimboError, OpenDbAsyncState, OpenFlags, OpenOptions, SessionRole, Statement,
    StepResult, IO,
};
use turso_sqlite::SqliteDialect;

use crate::common::limbo_exec_rows;
use crate::queued_io::{QueuedIo, QueuedIoOpKind};
use crate::row;

const NEW_DATABASE: &[&str] = &[];
const WAL_DATABASE: &[&str] = &["CREATE TABLE t(a)", "INSERT INTO t VALUES (1)"];
const MVCC_DATABASE: &[&str] = &[
    "PRAGMA journal_mode = 'mvcc'",
    "CREATE TABLE t(a)",
    "INSERT INTO t VALUES (1)",
];

#[test]
fn failed_page1_write_keeps_the_journal_mode() {
    for (name, encrypted, setup, old_mode, new_mode) in [
        ("fail-new", false, NEW_DATABASE, "wal", "mvcc"),
        ("fail-new-encrypted", true, NEW_DATABASE, "wal", "mvcc"),
        ("fail-wal", false, WAL_DATABASE, "wal", "mvcc"),
        ("fail-mvcc", false, MVCC_DATABASE, "mvcc", "wal"),
    ] {
        for successful_writes in 0..page1_writes_of_switch(encrypted) {
            let file = TestFile::new(format!("{name}-{successful_writes}"), encrypted);
            let db = file.open();
            let conn = file.connect(&db);
            let other = file.connect(&db);
            for sql in setup {
                conn.execute(*sql).unwrap();
            }

            file.io
                .fault_after(&file.path, QueuedIoOpKind::Pwrite, successful_writes);
            let error = conn
                .execute(format!("PRAGMA journal_mode = '{new_mode}'"))
                .unwrap_err()
                .to_string();
            assert!(
                error.contains("I/O error (queued_io)"),
                "{}: {error}",
                file.path
            );
            file.io.clear_fault();
            assert_eq!(journal_mode(&conn), old_mode, "{}", file.path);
            assert_eq!(journal_mode(&other), old_mode, "{}", file.path);

            assert_switch_works(&file, db, conn, other, new_mode);
        }
    }
}

/// Drops the statement at each I/O request up to the sync of the new version.
/// The switch then runs in the same open database and after a new open.
#[test]
fn dropped_switch_can_run_again() {
    for (name, encrypted, setup, new_mode, write_after_drop) in [
        ("new", false, NEW_DATABASE, "mvcc", false),
        ("new-write", false, NEW_DATABASE, "mvcc", true),
        ("new-encrypted", true, NEW_DATABASE, "mvcc", false),
        ("new-encrypted-write", true, NEW_DATABASE, "mvcc", true),
        ("wal", false, WAL_DATABASE, "mvcc", false),
        ("wal-write", false, WAL_DATABASE, "mvcc", true),
        ("mvcc", false, MVCC_DATABASE, "wal", false),
        ("mvcc-write", false, MVCC_DATABASE, "wal", true),
    ] {
        let file = TestFile::new(format!("drop-{name}"), encrypted);
        let conn = file.connect(&file.open());
        for sql in setup {
            conn.execute(*sql).unwrap();
        }
        for target in 0..=file.requests_before_last_sync(&conn, new_mode) {
            let file = TestFile::new(format!("drop-{name}-{target}"), encrypted);
            let mut db = file.open();
            let mut conn = file.connect(&db);
            let mut other = file.connect(&db);
            for sql in setup {
                conn.execute(*sql).unwrap();
            }

            let mut stmt = conn
                .prepare(format!("PRAGMA journal_mode = '{new_mode}'"))
                .unwrap();
            file.step_to_request(&mut stmt, target);
            drop(stmt);

            if write_after_drop {
                conn.execute("CREATE TABLE IF NOT EXISTS t(a)").unwrap();
                conn.execute("INSERT INTO t VALUES (2)").unwrap();
                other.execute("INSERT INTO t VALUES (3)").unwrap();
                let mut rows = vec![row![2], row![3]];
                if !setup.is_empty() {
                    rows.insert(0, row![1]);
                }
                assert_healthy(&conn, rows.clone());
                drop((conn, other, db));

                db = file.open();
                conn = file.connect(&db);
                other = file.connect(&db);
                assert_healthy(&conn, rows);
            }
            assert_switch_works(&file, db, conn, other, new_mode);

            // Open the database again directly after the drop.
            let file = TestFile::new(format!("drop-{name}-{target}-open"), encrypted);
            let conn = file.connect(&file.open());
            for sql in setup {
                conn.execute(*sql).unwrap();
            }
            let mut stmt = conn
                .prepare(format!("PRAGMA journal_mode = '{new_mode}'"))
                .unwrap();
            file.step_to_request(&mut stmt, target);
            drop((stmt, conn));
            let db = file.open();
            let conn = file.connect(&db);
            if !setup.is_empty() {
                assert_healthy(&conn, vec![row![1]]);
            }
            assert_switch_works(&file, db.clone(), conn, file.connect(&db), new_mode);
        }
    }
}

/// Stops the switch to MVCC at each I/O request after the sync of the new
/// version, while it sets up the MV store: the statement is dropped, or the
/// request fails. The connections then use WAL mode, and keep their commits in
/// the same open database and after a new open.
#[test]
fn switch_stopped_during_the_mvcc_setup_can_run_again() {
    for (name, encrypted, setup) in [
        ("new", false, NEW_DATABASE),
        ("new-encrypted", true, NEW_DATABASE),
        ("wal", false, WAL_DATABASE),
    ] {
        let file = TestFile::new(format!("stop-setup-{name}"), encrypted);
        let conn = file.connect(&file.open());
        for sql in setup {
            conn.execute(*sql).unwrap();
        }
        let start = file.io.records().len();
        let last_sync = file.requests_before_last_sync(&conn, "mvcc");
        let requests = file.io.records().len() - start;
        for target in last_sync + 1..requests {
            for (fail, open_again) in [(false, false), (false, true), (true, false), (true, true)] {
                let file = TestFile::new(
                    format!("stop-setup-{name}-{target}-{fail}-{open_again}"),
                    encrypted,
                );
                let mut db = file.open();
                let mut conn = file.connect(&db);
                let mut other = file.connect(&db);
                for sql in setup {
                    conn.execute(*sql).unwrap();
                }

                // Without this, a failed sync of the WAL panics.
                conn.execute("PRAGMA data_sync_retry = 1").unwrap();
                let mut stmt = conn.prepare("PRAGMA journal_mode = 'mvcc'").unwrap();
                file.step_to_request(&mut stmt, target);
                if fail {
                    let request = &file.io.pending_events()[0].id;
                    file.io.step_request(request, true).unwrap();
                    let error = stmt.run_collect_rows().unwrap_err().to_string();
                    assert!(
                        error.contains("I/O error (queued_io)"),
                        "{}: {error}",
                        file.path
                    );
                }
                drop(stmt);

                // The connections use WAL mode, and no lock is left.
                assert!(conn.get_auto_commit(), "{}", file.path);
                conn.execute("CREATE TABLE IF NOT EXISTS t(a)").unwrap();
                other.execute("INSERT INTO t VALUES (2)").unwrap();
                conn.execute("INSERT INTO t VALUES (3)").unwrap();
                let mut rows = vec![row![2], row![3]];
                if !setup.is_empty() {
                    rows.insert(0, row![1]);
                }
                assert_healthy(&other, rows.clone());

                if open_again {
                    drop((conn, other, db));
                    db = file.open();
                    conn = file.connect(&db);
                    other = file.connect(&db);
                    assert_healthy(&conn, rows);
                }
                assert_switch_works(&file, db, conn, other, "mvcc");
            }
        }
    }
}

/// The process stops after the switch wrote the new version, so the next open
/// sets up the MV store. That open is dropped at each of its I/O requests, and
/// the open after it must finish the setup.
#[test]
fn open_dropped_during_the_mvcc_setup_can_run_again() {
    let probe = TestFile::new("drop-open-probe", false);
    let conn = probe.connect(&probe.open());
    for sql in WAL_DATABASE {
        conn.execute(*sql).unwrap();
    }
    let last_sync = probe.requests_before_last_sync(&conn, "mvcc");

    let mut target = 0;
    loop {
        let file = TestFile::new(format!("drop-open-{target}"), false);
        let conn = file.connect(&file.open());
        for sql in WAL_DATABASE {
            conn.execute(*sql).unwrap();
        }
        let mut stmt = conn.prepare("PRAGMA journal_mode = 'mvcc'").unwrap();
        file.step_to_request(&mut stmt, last_sync + 1);
        drop((stmt, conn));

        let finished = file.open_for_requests(target);
        let conn = file.connect(&file.open());
        assert_eq!(journal_mode(&conn), "mvcc", "{}", file.path);
        conn.execute("INSERT INTO t VALUES (2)").unwrap();
        assert_healthy(&conn, vec![row![1], row![2]]);
        drop(conn);
        assert_healthy(&file.connect(&file.open()), vec![row![1], row![2]]);
        if finished {
            break;
        }
        target += 1;
    }
}

/// Another connection changes the mode at each I/O request of the MVCC setup.
/// It must wait until the setup is done, and must not remove the unfinished
/// MV store.
#[test]
fn switch_is_busy_while_another_connection_sets_up_mvcc() {
    for (name, encrypted, setup) in [
        ("new", false, NEW_DATABASE),
        ("new-encrypted", true, NEW_DATABASE),
        ("wal", false, WAL_DATABASE),
    ] {
        let file = TestFile::new(format!("setup-{name}"), encrypted);
        let conn = file.connect(&file.open());
        for sql in setup {
            conn.execute(*sql).unwrap();
        }
        let start = file.io.records().len();
        let last_sync = file.requests_before_last_sync(&conn, "mvcc");
        let requests = file.io.records().len() - start;
        for target in last_sync + 1..requests {
            for other_mode in ["wal", "mvcc"] {
                let file = TestFile::new(format!("setup-{name}-{target}-{other_mode}"), encrypted);
                let db = file.open();
                let conn = file.connect(&db);
                let other = file.connect(&db);
                for sql in setup {
                    conn.execute(*sql).unwrap();
                    limbo_exec_rows(&other, "SELECT * FROM sqlite_schema");
                }

                let mut switch = conn.prepare("PRAGMA journal_mode = 'mvcc'").unwrap();
                file.step_to_request(&mut switch, target);
                match other.execute(format!("PRAGMA journal_mode = '{other_mode}'")) {
                    Err(LimboError::Busy) => {}
                    result => panic!("{}: {result:?}", file.path),
                }
                assert_eq!(
                    switch.run_collect_rows().unwrap()[0][0].to_string(),
                    "mvcc",
                    "{}",
                    file.path
                );
                drop(switch);

                if !setup.is_empty() {
                    assert_healthy(&conn, vec![row![1]]);
                }
                assert_switch_works(&file, db, other, conn, "wal");
            }
        }
    }
}

/// The MV store is installed but not ready at each I/O request of the MVCC setup.
/// Other statements must be refused, and the setup must still succeed. The other
/// connection that is new has not prepared a statement before the setup.
#[test]
fn statements_are_refused_during_the_mvcc_setup() {
    let probe = TestFile::new("refused-probe", false);
    let conn = probe.connect(&probe.open());
    for sql in WAL_DATABASE {
        conn.execute(*sql).unwrap();
    }
    let start = probe.io.records().len();
    let last_sync = probe.requests_before_last_sync(&conn, "mvcc");
    let requests = probe.io.records().len() - start;

    for target in last_sync + 1..requests {
        for (index, sql) in [
            "SELECT a FROM t",
            "INSERT INTO t VALUES (2)",
            "CREATE TABLE u(a)",
            "BEGIN IMMEDIATE",
            "PRAGMA user_version = 5",
            "PRAGMA wal_checkpoint(TRUNCATE)",
            "VACUUM",
        ]
        .into_iter()
        .enumerate()
        {
            let file = TestFile::new(format!("refused-{target}-{index}"), false);
            let db = file.open();
            let conn = file.connect(&db);
            let other = file.connect(&db);
            for sql in WAL_DATABASE {
                conn.execute(*sql).unwrap();
            }
            limbo_exec_rows(&other, "SELECT a FROM t");
            let attached = TestFile {
                io: file.io.clone(),
                path: format!("{}-attached", file.path),
                encrypted: false,
            };
            let attached = attached.connect(&attached.open());
            attached
                .execute(format!("ATTACH '{}' AS x", file.path))
                .unwrap();
            limbo_exec_rows(&attached, "SELECT a FROM x.t");

            let mut switch = conn.prepare("PRAGMA journal_mode = 'mvcc'").unwrap();
            file.step_to_request(&mut switch, target);
            let new = file.connect(&db);
            for conn in [&other, &new] {
                let result = conn.execute(sql);
                assert!(
                    matches!(result, Err(LimboError::Busy)),
                    "{} {sql}: {result:?}",
                    file.path
                );
            }
            let result = attached.execute("INSERT INTO x.t VALUES (2)");
            assert!(
                matches!(result, Err(LimboError::Busy)),
                "{} attached: {result:?}",
                file.path
            );
            let result = conn.execute(sql);
            assert!(
                matches!(result, Err(LimboError::StatementsInProgress(_))),
                "{} {sql}: {result:?}",
                file.path
            );
            assert_eq!(switch.run_collect_rows().unwrap()[0][0].to_string(), "mvcc");
            drop(switch);

            conn.execute("INSERT INTO t VALUES (2)").unwrap();
            other.execute("INSERT INTO t VALUES (3)").unwrap();
            new.execute("INSERT INTO t VALUES (4)").unwrap();
            let rows = vec![row![1], row![2], row![3], row![4]];
            assert_healthy(&other, rows.clone());
            drop((conn, other, new, attached, db));
            assert_healthy(&file.connect(&file.open()), rows);
        }
    }
}

/// A switch to WAL waits for an I/O request while another connection switches to
/// WAL and starts to switch back. The first switch must not remove the new MV
/// store, which is not the one that it checkpointed.
#[test]
fn paused_switch_does_not_remove_a_newer_mv_store() {
    let file = TestFile::new("newer-store", false);
    let db = file.open();
    let conn = file.connect(&db);
    let other = file.connect(&db);
    for sql in MVCC_DATABASE {
        conn.execute(*sql).unwrap();
    }
    let last = file.requests_before_last_sync(&conn, "wal");
    let start = file.io.records().len();
    let first_setup = file.requests_before_last_sync(&other, "mvcc") + 1;
    let requests = file.io.records().len() - start;

    let mut interleaved = 0;
    for target in 0..=last {
        for setup_target in first_setup..requests {
            let file = TestFile::new(format!("newer-store-{target}-{setup_target}"), false);
            let db = file.open();
            let conn = file.connect(&db);
            let other = file.connect(&db);
            for sql in MVCC_DATABASE {
                conn.execute(*sql).unwrap();
            }

            let mut paused = conn.prepare("PRAGMA journal_mode = 'wal'").unwrap();
            file.step_to_request(&mut paused, target);
            if journal_mode(&other) == "wal" {
                break;
            }
            match other.execute("PRAGMA journal_mode = 'wal'") {
                Ok(()) => {}
                Err(LimboError::Busy) => break,
                Err(error) => panic!("{}: {error}", file.path),
            }
            interleaved += 1;
            let mut newer = other.prepare("PRAGMA journal_mode = 'mvcc'").unwrap();
            file.step_to_request(&mut newer, setup_target);

            let result = paused.run_collect_rows();
            assert!(
                matches!(result, Err(LimboError::Busy)),
                "{}: {result:?}",
                file.path
            );
            drop(paused);
            assert_eq!(newer.run_collect_rows().unwrap()[0][0].to_string(), "mvcc");
            drop(newer);

            assert_healthy(&other, vec![row![1]]);
            assert_switch_works(&file, db, conn, other, "wal");
        }
    }
    assert!(interleaved > 0);
}

/// Page 1 already has the new version when its sync fails. The commits after the
/// error must be there when the database is opened again.
#[test]
fn failed_sync_of_page1_keeps_later_commits() {
    for (name, setup, new_mode) in [
        ("wal", WAL_DATABASE, "mvcc"),
        ("mvcc", MVCC_DATABASE, "wal"),
    ] {
        let file = TestFile::new(format!("fail-sync-{name}-probe"), false);
        let conn = file.connect(&file.open());
        for sql in setup {
            conn.execute(*sql).unwrap();
        }
        let write_of_page1 = file.requests_before_last_sync(&conn, new_mode) - 1;

        let file = TestFile::new(format!("fail-sync-{name}"), false);
        let db = file.open();
        let conn = file.connect(&db);
        let other = file.connect(&db);
        for sql in setup {
            conn.execute(*sql).unwrap();
        }

        let mut stmt = conn
            .prepare(format!("PRAGMA journal_mode = '{new_mode}'"))
            .unwrap();
        file.step_to_request(&mut stmt, write_of_page1);
        file.io.fail_next_request(QueuedIoOpKind::Sync);
        let error = stmt.run_collect_rows().unwrap_err().to_string();
        assert!(error.contains("I/O error (queued_io)"), "{name}: {error}");
        drop(stmt);

        assert_eq!(journal_mode(&conn), "wal", "{name}");
        conn.execute("INSERT INTO t VALUES (2)").unwrap();
        other.execute("INSERT INTO t VALUES (3)").unwrap();
        assert_healthy(&conn, vec![row![1], row![2], row![3]]);
        drop((conn, other, db));

        let conn = file.connect(&file.open());
        assert_eq!(journal_mode(&conn), new_mode, "{name}");
        assert_healthy(&conn, vec![row![1], row![2], row![3]]);
    }
}

#[test]
fn switch_does_not_sync_page1_when_synchronous_is_off() {
    for (name, setup, new_mode) in [
        ("wal", WAL_DATABASE, "mvcc"),
        ("mvcc", MVCC_DATABASE, "wal"),
    ] {
        let file = TestFile::new(format!("sync-off-{name}"), false);
        let db = file.open();
        let conn = file.connect(&db);
        for sql in setup {
            conn.execute(*sql).unwrap();
        }
        conn.execute("PRAGMA synchronous = OFF").unwrap();

        let start = file.io.records().len();
        conn.execute(format!("PRAGMA journal_mode = '{new_mode}'"))
            .unwrap();
        let synced = file.io.records()[start..].iter().any(|record| {
            record.event.path == file.path && record.event.kind == QueuedIoOpKind::Sync
        });
        assert!(!synced, "{name}");
    }
}

/// A switch that is busy must not change the mode of the next checkpoint. The
/// passive checkpoint succeeds while there is a reader, but the `TRUNCATE`
/// checkpoint of the switch does not.
#[test]
fn checkpoint_after_a_busy_switch_uses_its_own_mode() {
    let file = TestFile::new("busy-checkpoint", false);
    let db = file.open();
    let conn = file.connect(&db);
    let other = file.connect(&db);
    for sql in WAL_DATABASE {
        conn.execute(*sql).unwrap();
    }
    other.execute("BEGIN").unwrap();
    assert_that!(limbo_exec_rows(&other, "SELECT a FROM t")).is_equal_to(vec![row![1]]);

    let error = conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap_err();
    assert!(matches!(error, LimboError::Busy), "{error}");
    let mut stmt = conn.prepare("PRAGMA wal_checkpoint(PASSIVE)").unwrap();
    assert_eq!(stmt.run_collect_rows().unwrap()[0][0].to_string(), "0");
}

/// Page 1 of a new database is only in memory. `PRAGMA page_size` on another
/// connection replaces it while the switch waits for its write.
#[test]
fn page_size_set_during_a_switch_is_kept() {
    let file = TestFile::new("page-size", false);
    let db = file.open();
    let conn = file.connect(&db);
    let other = file.connect(&db);

    let mut stmt = conn.prepare("PRAGMA journal_mode = 'mvcc'").unwrap();
    file.step_until_pwrite(&mut stmt);
    other.execute("PRAGMA page_size = 8192").unwrap();
    assert_eq!(stmt.run_collect_rows().unwrap()[0][0].to_string(), "mvcc");
    drop(stmt);

    assert_switch_works(&file, db, conn, other, "mvcc");
    let conn = file.connect(&file.open());
    assert_that!(limbo_exec_rows(&conn, "PRAGMA page_size")).is_equal_to(vec![row![8192]]);
}

/// Another connection runs statements at each I/O request of the switch, up to
/// the sync of the new version. After the database is opened again, it has
/// all commits that succeeded, and the mode that the switch returned.
#[test]
fn switch_keeps_the_commits_of_other_connections() {
    const COMMIT: &[&str] = &[
        "CREATE TABLE IF NOT EXISTS t(a)",
        "INSERT INTO t VALUES (2)",
    ];
    const COMMIT_AND_CHECKPOINT: &[&str] = &[
        "CREATE TABLE IF NOT EXISTS t(a)",
        "INSERT INTO t VALUES (2)",
        "PRAGMA wal_checkpoint(TRUNCATE)",
    ];
    const OPEN_TRANSACTION: &[&str] = &[
        "BEGIN IMMEDIATE",
        "CREATE TABLE IF NOT EXISTS t(a)",
        "INSERT INTO t VALUES (2)",
    ];
    for (database, encrypted, setup, old_mode, new_mode) in [
        ("new", false, NEW_DATABASE, "wal", "mvcc"),
        ("new-encrypted", true, NEW_DATABASE, "wal", "mvcc"),
        ("wal", false, WAL_DATABASE, "wal", "mvcc"),
        ("mvcc", false, MVCC_DATABASE, "mvcc", "wal"),
    ] {
        for (name, statements) in [
            ("commit", COMMIT),
            ("checkpoint", COMMIT_AND_CHECKPOINT),
            ("open", OPEN_TRANSACTION),
        ] {
            let file = TestFile::new(format!("race-{database}-{name}"), encrypted);
            let db = file.open();
            let conn = file.connect(&db);
            for sql in setup {
                conn.execute(*sql).unwrap();
            }
            let last = file.requests_before_last_sync(&conn, new_mode);
            for target in 0..=last {
                let file = TestFile::new(format!("race-{database}-{name}-{target}"), encrypted);
                let db = file.open();
                let conn = file.connect(&db);
                let other = file.connect(&db);
                for sql in setup {
                    conn.execute(*sql).unwrap();
                }

                let mut stmt = conn
                    .prepare(format!("PRAGMA journal_mode = '{new_mode}'"))
                    .unwrap();
                file.step_to_request(&mut stmt, target);
                let mut committed = !setup.is_empty() as usize;
                let mut open = false;
                for sql in statements {
                    match other.execute(*sql) {
                        Ok(_) => {
                            open |= *sql == "BEGIN IMMEDIATE";
                            committed += sql.starts_with("INSERT") as usize;
                        }
                        Err(LimboError::Busy) => break,
                        Err(error) => panic!("{}: {sql}: {error}", file.path),
                    }
                }
                let mode = match stmt.run_collect_rows() {
                    Ok(rows) => rows[0][0].to_string(),
                    Err(LimboError::Busy) => old_mode.to_string(),
                    Err(error) => panic!("{}: {error}", file.path),
                };
                drop(stmt);
                if open {
                    other.execute("COMMIT").unwrap();
                }
                assert_eq!(journal_mode(&other), mode, "{}", file.path);
                conn.execute("CREATE TABLE IF NOT EXISTS t(a)").unwrap();
                conn.execute("INSERT INTO t VALUES (3)").unwrap();
                other.execute("INSERT INTO t VALUES (4)").unwrap();
                drop((conn, other, db));

                let conn = file.connect(&file.open());
                assert_eq!(journal_mode(&conn), mode, "{}", file.path);
                assert_that!(limbo_exec_rows(&conn, "SELECT count(*) FROM t"))
                    .is_equal_to(vec![row![committed as i64 + 2]]);
                assert_that!(limbo_exec_rows(&conn, "PRAGMA integrity_check"))
                    .is_equal_to(vec![row!["ok"]]);
            }
        }
    }
}

/// The switch and an `INSERT` of another connection, which also runs an automatic
/// checkpoint, pause at each pair of their I/O requests. The switch then
/// continues first. A checkpoint must block the switch, because it holds WAL
/// locks without a transaction. A switch to MVCC has no such pause between its
/// own checkpoint and its lock.
#[test]
fn switch_to_wal_and_automatic_checkpoint_of_another_connection_can_interleave() {
    let file = TestFile::new("interleave", false);
    let conn = file.connect(&file.open());
    for sql in MVCC_DATABASE {
        conn.execute(*sql).unwrap();
    }
    let last = file.requests_before_last_sync(&conn, "wal");
    let mut busy_in_checkpoint = 0;
    for switch_requests in 0..=last {
        for insert_requests in 0.. {
            let file = TestFile::new(
                format!("interleave-{switch_requests}-{insert_requests}"),
                false,
            );
            let db = file.open();
            let conn = file.connect(&db);
            let other = file.connect(&db);
            for sql in MVCC_DATABASE {
                conn.execute(*sql).unwrap();
            }
            other
                .execute("PRAGMA mvcc_checkpoint_threshold = 1")
                .unwrap();

            let mut switch = conn.prepare("PRAGMA journal_mode = 'wal'").unwrap();
            file.step_to_request(&mut switch, switch_requests);
            let mut insert = other.prepare("INSERT INTO t VALUES (2)").unwrap();
            let first_record = file.io.records().len();
            let paused = file.step_insert(&mut insert, insert_requests);
            // Only the checkpoint writes to the database file.
            let in_checkpoint = file.io.records()[first_record..].iter().any(|record| {
                record.event.path == file.path
                    && matches!(
                        record.event.kind,
                        QueuedIoOpKind::Pwrite | QueuedIoOpKind::Pwritev
                    )
            });

            let mode = match switch.run_collect_rows() {
                Ok(rows) => rows[0][0].to_string(),
                Err(LimboError::Busy) => {
                    busy_in_checkpoint += (paused == Ok(true) && in_checkpoint) as usize;
                    "mvcc".to_string()
                }
                Err(error) => panic!("{}: {error}", file.path),
            };
            drop(switch);
            let inserted = match paused {
                Ok(true) => match insert.run_collect_rows() {
                    Ok(_) => true,
                    Err(LimboError::Busy) => false,
                    Err(error) => panic!("{}: {error}", file.path),
                },
                Ok(false) => true,
                Err(Busy) => false,
            };
            drop(insert);

            let mut rows = vec![row![1]];
            if inserted {
                rows.push(row![2]);
            }
            assert_eq!(journal_mode(&other), mode, "{}", file.path);
            assert_healthy(&other, rows.clone());
            conn.execute("INSERT INTO t VALUES (3)").unwrap();
            rows.push(row![3]);
            drop((conn, other, db));
            let conn = file.connect(&file.open());
            assert_eq!(journal_mode(&conn), mode, "{}", file.path);
            assert_healthy(&conn, rows);

            if paused != Ok(true) {
                break;
            }
        }
    }
    assert!(busy_in_checkpoint > 0);
}

/// SQLite also refuses the switch while another statement is active.
#[test]
fn switch_is_refused_while_another_statement_of_the_connection_is_active() {
    for (name, setup, new_mode) in [
        ("wal", WAL_DATABASE, "mvcc"),
        ("mvcc", MVCC_DATABASE, "wal"),
    ] {
        for in_checkpoint in [false, true] {
            let file = TestFile::new(format!("active-{name}-{in_checkpoint}"), false);
            let db = file.open();
            let conn = file.connect(&db);
            for sql in setup {
                conn.execute(*sql).unwrap();
            }
            if name == "mvcc" {
                conn.execute("PRAGMA mvcc_checkpoint_threshold = 1")
                    .unwrap();
            }

            let sql = if in_checkpoint {
                "INSERT INTO t VALUES (zeroblob(6000000))"
            } else {
                "INSERT INTO t VALUES (2)"
            };
            let mut insert = conn.prepare(sql).unwrap();
            assert!(matches!(insert.step().unwrap(), StepResult::IO));
            // Only the checkpoint writes to the database file.
            while in_checkpoint
                && !file.io.pending_events().iter().any(|event| {
                    event.path == file.path
                        && matches!(event.kind, QueuedIoOpKind::Pwrite | QueuedIoOpKind::Pwritev)
                })
            {
                file.io.step_one().unwrap();
                assert!(matches!(insert.step().unwrap(), StepResult::IO));
            }

            let mut switch = conn
                .prepare(format!("PRAGMA journal_mode = '{new_mode}'"))
                .unwrap();
            let result = switch.step();
            drop(switch);
            insert.run_collect_rows().unwrap();
            drop(insert);
            assert!(
                matches!(result, Err(LimboError::StatementsInProgress(_))),
                "{}: {result:?}",
                file.path
            );

            assert_switch_works(&file, db, conn.clone(), conn, new_mode);
        }
    }
}

/// A connection reads page 1 into its cache, and another connection then
/// changes the page. A switch on the first connection must not write the old
/// page over the new one.
#[test]
fn switch_does_not_write_an_old_page1() {
    let file = TestFile::new("old-page1", false);
    let db = file.open();
    let conn = file.connect(&db);
    let other = file.connect(&db);
    conn.execute("CREATE TABLE t(a)").unwrap();
    conn.execute("INSERT INTO t VALUES (1)").unwrap();

    other.execute("INSERT INTO t VALUES (2)").unwrap();
    other.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
    conn.execute("PRAGMA journal_mode = 'wal'").unwrap();

    for conn in [&conn, &other, &file.connect(&db)] {
        assert_healthy(conn, vec![row![1], row![2]]);
    }
}

#[test]
fn switch_is_refused_while_a_blob_of_the_connection_is_open() {
    let file = TestFile::new("open-blob", false);
    let db = file.open();
    let conn = file.connect(&db);
    conn.execute("CREATE TABLE t(a)").unwrap();
    conn.execute("INSERT INTO t VALUES (x'0102')").unwrap();

    let blob = conn.blob_open("t", "a", 1, false).unwrap();
    let error = conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap_err();
    assert!(
        matches!(error, LimboError::StatementsInProgress(_)),
        "{error}"
    );
    drop(blob);

    assert_switch_works(&file, db, conn.clone(), conn, "mvcc");
}

#[test]
fn journal_mode_is_not_read_from_an_old_page1() {
    let file = TestFile::new("old-mode", false);
    let db = file.open();
    let conn = file.connect(&db);
    let other = file.connect(&db);
    conn.execute("CREATE TABLE t(a)").unwrap();
    conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
    other.execute("PRAGMA journal_mode = 'wal'").unwrap();

    assert_eq!(journal_mode(&conn), "wal");
    conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
    assert_eq!(journal_mode(&other), "mvcc");
}

#[test]
fn create_table_writes_page1_again_after_a_failed_write() {
    for encrypted in [false, true] {
        let file = TestFile::new(format!("create-table-{encrypted}"), encrypted);
        let db = file.open();
        let conn = file.connect(&db);

        file.io.fail_next_request(QueuedIoOpKind::Pwrite);
        assert!(conn.execute("CREATE TABLE t(a)").is_err());
        conn.execute("CREATE TABLE t(a)").unwrap();

        let stored = file
            .io
            .open_file(&file.path, OpenFlags::None, false)
            .unwrap();
        assert_eq!(stored.size().unwrap(), 4096);
        assert_healthy(&file.connect(&db), vec![]);
    }
}

/// The checkpoint of the switch gives the table its root page. A connection that
/// used the table in MVCC mode must load it.
#[test]
fn other_connection_can_write_after_a_switch_to_wal() {
    let file = TestFile::new("other-after-switch", false);
    let db = file.open();
    let conn = file.connect(&db);
    let other = file.connect(&db);
    for sql in MVCC_DATABASE {
        conn.execute(*sql).unwrap();
    }
    let mut insert = other.prepare("INSERT INTO t VALUES (2)").unwrap();
    insert.run_collect_rows().unwrap();
    insert.reset().unwrap();

    conn.execute("PRAGMA journal_mode = 'wal'").unwrap();
    insert.run_collect_rows().unwrap();
    other.execute("INSERT INTO t VALUES (3)").unwrap();
    assert_healthy(&conn, vec![row![1], row![2], row![2], row![3]]);
}

/// Another connection reads page 1 at each I/O request of the switch. It must
/// load the new page 1 after the switch, and must not write its old page 1.
#[test]
fn switch_replaces_a_page1_that_another_connection_read() {
    for (name, setup, new_mode) in [
        ("wal", WAL_DATABASE, "mvcc"),
        ("mvcc", MVCC_DATABASE, "wal"),
    ] {
        let file = TestFile::new(format!("read-{name}"), false);
        let conn = file.connect(&file.open());
        for sql in setup {
            conn.execute(*sql).unwrap();
        }
        for target in 0..=file.requests_before_last_sync(&conn, new_mode) {
            let file = TestFile::new(format!("read-{name}-{target}"), false);
            let db = file.open();
            let conn = file.connect(&db);
            let other = file.connect(&db);
            for sql in setup {
                conn.execute(*sql).unwrap();
            }

            let mut switch = conn
                .prepare(format!("PRAGMA journal_mode = '{new_mode}'"))
                .unwrap();
            file.step_to_request(&mut switch, target);
            match other.execute("SELECT * FROM t") {
                Ok(_) | Err(LimboError::Busy) => {}
                Err(error) => panic!("{}: {error}", file.path),
            }
            assert_eq!(
                switch.run_collect_rows().unwrap()[0][0].to_string(),
                new_mode
            );
            drop(switch);

            other.execute("CREATE TABLE u(a)").unwrap();
            assert_healthy(&other, vec![row![1]]);
            drop((conn, other, db));
            let conn = file.connect(&file.open());
            assert_eq!(journal_mode(&conn), new_mode, "{}", file.path);
            assert_healthy(&conn, vec![row![1]]);
        }
    }
}

/// Two statements of one connection need page 1 of a new database. The second
/// one must not continue while the write that the first one started can fail.
#[test]
fn statements_of_one_connection_wait_for_the_same_write_of_page1() {
    let file = TestFile::new("shared-write", false);
    let db = file.open();
    let conn = file.connect(&db);

    let mut stmt = conn.prepare("CREATE TABLE t(a)").unwrap();
    file.io.fail_next_request(QueuedIoOpKind::Pwrite);
    file.step_until_pwrite(&mut stmt);
    let error = conn.execute("CREATE TABLE u(a)").unwrap_err().to_string();
    assert!(error.contains("I/O error (queued_io)"), "{error}");
    drop(stmt);

    conn.execute("CREATE TABLE t(a)").unwrap();
    assert_healthy(&file.connect(&db), vec![]);
    drop((conn, db));
    assert_healthy(&file.connect(&file.open()), vec![]);
}

/// The number of `Pwrite` requests for page 1 until the switch has written the
/// new version. The first switch of an encrypted database also allocates page 1.
fn page1_writes_of_switch(encrypted: bool) -> usize {
    if encrypted {
        2
    } else {
        1
    }
}

/// Runs the switch, then uses and opens the database again.
fn assert_switch_works(
    file: &TestFile,
    db: Arc<Database>,
    conn: Arc<Connection>,
    other: Arc<Connection>,
    new_mode: &str,
) {
    conn.execute(format!("PRAGMA journal_mode = '{new_mode}'"))
        .unwrap();
    assert_eq!(journal_mode(&conn), new_mode, "{}", file.path);
    conn.execute("CREATE TABLE IF NOT EXISTS t(a)").unwrap();
    conn.execute("DELETE FROM t").unwrap();
    conn.execute("INSERT INTO t VALUES (2)").unwrap();
    assert_eq!(journal_mode(&other), new_mode, "{}", file.path);
    assert_healthy(&other, vec![row![2]]);
    drop((conn, other, db));

    let conn = file.connect(&file.open());
    assert_eq!(journal_mode(&conn), new_mode, "{}", file.path);
    assert_healthy(&conn, vec![row![2]]);
}

fn assert_healthy(conn: &Arc<Connection>, rows: Vec<Vec<crate::assertions::Cell>>) {
    assert_that!(limbo_exec_rows(conn, "SELECT a FROM t ORDER BY a")).is_equal_to(rows);
    assert_that!(limbo_exec_rows(conn, "PRAGMA integrity_check")).is_equal_to(vec![row!["ok"]]);
}

fn journal_mode(conn: &Arc<Connection>) -> String {
    let mut stmt = conn.prepare("PRAGMA journal_mode").unwrap();
    stmt.run_collect_rows().unwrap()[0][0].to_string()
}

#[derive(Debug, PartialEq)]
struct Busy;

struct TestFile {
    io: Arc<QueuedIo>,
    path: String,
    encrypted: bool,
}

impl TestFile {
    fn new(name: impl std::fmt::Display, encrypted: bool) -> Self {
        Self {
            io: Arc::new(QueuedIo::new()),
            path: format!("journal-mode-{name}.db"),
            encrypted,
        }
    }

    fn open(&self) -> Arc<Database> {
        let db_opts = DatabaseOpts::new().with_vacuum(true).with_attach(true);
        let mut options = OpenOptions::new(Arc::new(SqliteDialect)).db_opts(db_opts);
        if self.encrypted {
            options = options
                .db_opts(db_opts.with_encryption(true))
                .encryption(EncryptionOpts {
                    cipher: CipherMode::Aegis256.to_string(),
                    hexkey: "01".repeat(32),
                });
        }
        Database::open(self.io.clone(), &self.path, options).unwrap()
    }

    /// Completes `count` requests of an open of the file and drops it at the next
    /// one. Returns whether the open finished before that.
    fn open_for_requests(&self, count: usize) -> bool {
        let storage = self.io.open_file(&self.path, OpenFlags::Create, true);
        let options = OpenOptions::new(Arc::new(SqliteDialect))
            .storage(Arc::new(DatabaseFile::new(storage.unwrap())));
        let mut state = OpenDbAsyncState::new();
        let start = self.io.records().len();
        loop {
            let opened = Database::open_async(&mut state, self.io.clone(), &self.path, &options);
            let IOResult::IO(io) = opened.unwrap() else {
                return true;
            };
            while !io.finished() {
                // A part of the open can wait for its own requests, so `count` can be passed.
                if self.io.records().len() - start >= count {
                    return false;
                }
                self.io.step_one().unwrap();
            }
        }
    }

    /// Completes `count` requests of the statement and stops at the next one.
    fn step_to_request(&self, stmt: &mut Statement, count: usize) {
        for request in 0..=count {
            while self.io.pending_events().is_empty() {
                assert!(matches!(stmt.step().unwrap(), StepResult::IO));
            }
            if request < count {
                self.io.step_one().unwrap();
            }
        }
    }

    /// Completes up to `count` requests of the `INSERT` and those that are
    /// pending before them. Returns whether the statement still runs.
    fn step_insert(&self, insert: &mut Statement, count: usize) -> Result<bool, Busy> {
        for request in 0..=count {
            loop {
                match insert.step() {
                    Ok(StepResult::IO) if self.io.pending_events().is_empty() => {}
                    Ok(StepResult::IO) => break,
                    Ok(StepResult::Done) => return Ok(false),
                    Ok(StepResult::Busy) | Err(LimboError::Busy) => return Err(Busy),
                    result => panic!("{}: {result:?}", self.path),
                }
            }
            if request < count {
                self.io.step_one().unwrap();
            }
        }
        Ok(true)
    }

    /// Runs the switch and returns how many requests it completes before the
    /// sync of the new version. That is its last sync of the database file before
    /// it sets up the MV store, which starts with the logical log.
    fn requests_before_last_sync(&self, conn: &Arc<Connection>, new_mode: &str) -> usize {
        let start = self.io.records().len();
        conn.execute(format!("PRAGMA journal_mode = '{new_mode}'"))
            .unwrap();
        let records = &self.io.records()[start..];
        let setup = records
            .iter()
            .position(|record| new_mode == "mvcc" && record.event.path.ends_with("-log"))
            .unwrap_or(records.len());
        let last_sync = records[..setup]
            .iter()
            .rposition(|record| {
                record.event.path == self.path && record.event.kind == QueuedIoOpKind::Sync
            })
            .unwrap();
        let write = &records[last_sync - 1].event;
        assert_eq!(
            (&write.path, write.kind, write.offset),
            (&self.path, QueuedIoOpKind::Pwrite, 0),
            "the switch must sync its write of page 1"
        );
        last_sync
    }

    /// Steps the statement until its next I/O request is a `Pwrite`, which stays pending.
    fn step_until_pwrite(&self, stmt: &mut Statement) {
        loop {
            while self.io.pending_events().is_empty() {
                assert!(matches!(stmt.step().unwrap(), StepResult::IO));
            }
            if self.io.pending_events()[0].kind == QueuedIoOpKind::Pwrite {
                return;
            }
            self.io.step_one().unwrap();
        }
    }

    fn connect(&self, db: &Arc<Database>) -> Arc<Connection> {
        let key = self.encrypted.then(|| EncryptionKey::new_256([1; 32]));
        db.connect(ConnectOpts::new(SessionRole::Superuser).with_encryption_key(key))
            .unwrap()
    }
}
