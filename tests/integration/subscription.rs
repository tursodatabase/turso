use std::collections::{BTreeMap, BTreeSet};

use crate::common::TempDatabase;
use turso_core::{ChangeBatch, ChangeFilter, ChangedKeys, TableId, Value};

fn batch(table: &str, keys: impl IntoIterator<Item = Vec<Value>>) -> ChangeBatch {
    ChangeBatch::Tables(BTreeMap::from([(
        TableId::from(table),
        ChangedKeys::Keys(keys.into_iter().collect()),
    )]))
}

fn membership(user: &'static str) -> Vec<Value> {
    vec![Value::from_i64(7), Value::build_text(user)]
}

#[turso_macros::test(mvcc)]
fn composite_key_changes(db: TempDatabase) {
    let writer = db.connect_limbo();
    writer
        .execute("CREATE TABLE members(user TEXT, role TEXT, org INTEGER, PRIMARY KEY(org,user))")
        .unwrap();
    let mut insert = writer
        .prepare("INSERT INTO members VALUES ('sam','reader',7)")
        .unwrap();
    let reader = db.connect_limbo();
    let sub = reader
        .db
        .subscribe_changes(ChangeFilter::Table {
            table: "MEMBERS".into(),
        })
        .unwrap();
    let watch = |name| {
        db.db
            .subscribe_changes(ChangeFilter::Row {
                table: "members".into(),
                primary_key: membership(name),
            })
            .unwrap()
    };
    let old = watch("sam");
    let new = watch("lee");
    let unrelated = watch("other");
    insert.run_ignore_rows().unwrap();
    assert_eq!(sub.try_recv(), Some(batch("members", [membership("sam")])));
    assert_eq!(old.try_recv(), Some(batch("members", [membership("sam")])));
    writer.execute("BEGIN").unwrap();
    writer
        .execute("UPDATE members SET user='lee' WHERE org=7 AND user='sam'")
        .unwrap();
    writer.execute("UPDATE members SET role='writer'").unwrap();
    assert_eq!(sub.try_recv(), None);
    writer.execute("COMMIT").unwrap();
    assert_eq!(
        sub.try_recv(),
        Some(batch("members", [membership("sam"), membership("lee")]))
    );
    assert_eq!(old.try_recv(), Some(batch("members", [membership("sam")])));
    assert_eq!(new.try_recv(), Some(batch("members", [membership("lee")])));
    assert_eq!(unrelated.try_recv(), None);
    writer
        .execute("DELETE FROM members WHERE user='lee'")
        .unwrap();
    assert_eq!(sub.try_recv(), Some(batch("members", [membership("lee")])));
}

#[turso_macros::test(mvcc)]
fn untracked_main_write_refreshes_only_after_commit(db: TempDatabase) {
    let writer = db.connect_limbo();
    let reader = db.connect_limbo();
    writer
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    let sub = reader
        .db
        .subscribe_changes(ChangeFilter::Table { table: "t".into() })
        .unwrap();

    writer.execute("BEGIN IMMEDIATE; COMMIT").unwrap();
    writer
        .execute("BEGIN; PRAGMA user_version = 1; ROLLBACK")
        .unwrap();
    assert_eq!(sub.try_recv(), None);

    // This writes the database header without going through a table write opcode.
    writer.execute("BEGIN; PRAGMA user_version = 2").unwrap();
    assert_eq!(sub.try_recv(), None);
    writer.execute("COMMIT").unwrap();
    let version = reader
        .prepare("PRAGMA user_version")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(version, vec![vec![Value::from_i64(2)]]);
    assert_eq!(sub.try_recv(), Some(ChangeBatch::Refresh));
    assert_eq!(sub.try_recv(), None);

    writer
        .execute("BEGIN; PRAGMA user_version = 3; INSERT INTO t VALUES(3); COMMIT")
        .unwrap();
    assert_eq!(sub.try_recv(), Some(batch("t", [vec![Value::from_i64(3)]])));
    assert_eq!(sub.try_recv(), None);
}

#[cfg(all(feature = "fs", feature = "conn_raw_api"))]
#[turso_macros::test]
fn untracked_main_write_in_wal_session(db: TempDatabase) {
    let writer = db.connect_limbo();
    writer
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    let sub = db.db.subscribe_changes(ChangeFilter::All).unwrap();
    for force_commit in [false, true] {
        writer.wal_insert_begin().unwrap();
        writer.execute("PRAGMA user_version = 1").unwrap();
        assert_eq!(sub.try_recv(), None);
        writer.wal_insert_end(force_commit).unwrap();
        assert_eq!(sub.try_recv(), force_commit.then_some(ChangeBatch::Refresh));
        assert_eq!(sub.try_recv(), None);
    }
}

#[turso_macros::test(mvcc)]
fn publish_only_kept_rows(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    let sub = db.db.subscribe_changes(ChangeFilter::All).unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO t VALUES(1)").unwrap();
    conn.execute("SAVEPOINT s").unwrap();
    conn.execute("INSERT INTO t VALUES(2)").unwrap();
    conn.execute("ROLLBACK TO s").unwrap();
    conn.execute("RELEASE s").unwrap();
    conn.execute("INSERT INTO t VALUES(3),(1)").unwrap_err();
    conn.execute("INSERT OR FAIL INTO t VALUES(4),(1)")
        .unwrap_err();
    assert_eq!(sub.try_recv(), None);
    conn.execute("COMMIT").unwrap();
    assert_eq!(
        sub.try_recv(),
        Some(batch(
            "t",
            [vec![Value::from_i64(1)], vec![Value::from_i64(4)]]
        ))
    );
    conn.execute("BEGIN").unwrap();
    conn.execute("DELETE FROM t").unwrap();
    conn.execute("ROLLBACK").unwrap();
    conn.execute("SELECT * FROM t").unwrap();
    assert_eq!(sub.try_recv(), None);
}

#[turso_macros::test(mvcc)]
fn mid_transaction_registration_and_trigger(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(x)").unwrap();
    conn.execute("CREATE TABLE audit(id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute(
        "CREATE TRIGGER log AFTER INSERT ON t BEGIN INSERT INTO audit VALUES(new.rowid); END",
    )
    .unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO t VALUES('first')").unwrap();
    let sub = db.db.subscribe_changes(ChangeFilter::All).unwrap();
    conn.execute("COMMIT").unwrap();
    assert_eq!(sub.try_recv(), Some(ChangeBatch::Refresh));
    conn.execute("INSERT INTO t VALUES('second')").unwrap();
    let Some(ChangeBatch::Tables(tables)) = sub.try_recv() else {
        panic!("missed trigger")
    };
    let audit = &tables[&TableId::from("audit")];
    assert_eq!(
        *audit,
        ChangedKeys::Keys(BTreeSet::from([vec![Value::from_i64(2)]]))
    );
    assert_eq!(&tables[&TableId::from("t")], audit);
}

#[turso_macros::test]
fn conservative_invalidations(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(a,b,PRIMARY KEY(a,b))")
        .unwrap();
    let sub = db.db.subscribe_changes(ChangeFilter::All).unwrap();
    conn.execute("INSERT INTO t VALUES (NULL,1)").unwrap();
    let all = || {
        Some(ChangeBatch::Tables(BTreeMap::from([(
            "t".into(),
            ChangedKeys::All,
        )])))
    };
    assert_eq!(sub.try_recv(), all());
    conn.execute("DELETE FROM t").unwrap();
    assert_eq!(sub.try_recv(), all());
    conn.execute("ALTER TABLE t RENAME TO other").unwrap();
    assert_eq!(sub.try_recv(), Some(ChangeBatch::Refresh));
}

#[turso_macros::test]
fn bounded_changes_and_slow_receiver(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    let sub = db.db.subscribe_changes(ChangeFilter::All).unwrap();
    conn.execute("BEGIN").unwrap();
    for id in 1..=256 {
        conn.execute(format!("INSERT INTO t VALUES({id})")).unwrap();
    }
    conn.execute("COMMIT").unwrap();
    assert_eq!(
        sub.try_recv(),
        Some(ChangeBatch::Tables(BTreeMap::from([(
            "t".into(),
            ChangedKeys::All
        )])))
    );
    for _ in 0..16 {
        conn.execute("INSERT INTO t DEFAULT VALUES").unwrap();
    }
    assert_eq!(sub.try_recv(), Some(ChangeBatch::Refresh));
}

#[turso_macros::test]
fn without_rowid_composite(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE m(user BLOB NOT NULL, role BLOB, org BLOB NOT NULL, PRIMARY KEY(org,user)) WITHOUT ROWID").unwrap();
    let all = db.db.subscribe_changes(ChangeFilter::All).unwrap();
    let sub = db
        .db
        .subscribe_changes(ChangeFilter::Row {
            table: "m".into(),
            primary_key: membership("sam"),
        })
        .unwrap();
    conn.execute("INSERT INTO m VALUES('sam','reader',7)")
        .unwrap();
    assert_eq!(all.try_recv(), Some(batch("m", [membership("sam")])));
    assert_eq!(sub.try_recv(), Some(batch("m", [membership("sam")])));
    conn.execute("INSERT INTO m VALUES('other','reader',7)")
        .unwrap();
    assert_eq!(sub.try_recv(), None);
}

#[turso_macros::test(mvcc)]
fn replace_and_cascade(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("PRAGMA foreign_keys=ON").unwrap();
    conn.execute("CREATE TABLE parent(id INTEGER PRIMARY KEY, label TEXT UNIQUE)")
        .unwrap();
    conn.execute("CREATE TABLE child(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parent(id) ON DELETE CASCADE)").unwrap();
    conn.execute("INSERT INTO parent VALUES (1,'label')")
        .unwrap();
    conn.execute("INSERT INTO child VALUES (9,1)").unwrap();
    let sub = db.db.subscribe_changes(ChangeFilter::All).unwrap();
    conn.execute("INSERT OR REPLACE INTO parent VALUES(2,'label')")
        .unwrap();
    let Some(ChangeBatch::Tables(tables)) = sub.try_recv() else {
        panic!("missing replace")
    };
    assert_eq!(
        tables[&TableId::from("parent")],
        ChangedKeys::Keys(BTreeSet::from([
            vec![Value::from_i64(1)],
            vec![Value::from_i64(2)]
        ]))
    );
    assert_eq!(
        tables[&TableId::from("child")],
        ChangedKeys::Keys(BTreeSet::from([vec![Value::from_i64(9)]]))
    );
    assert_eq!(sub.try_recv(), None);
}

#[turso_macros::test(mvcc)]
fn upsert_changes_key(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE m(user TEXT, org INT, handle INT UNIQUE, PRIMARY KEY(org,user))")
        .unwrap();
    conn.execute("INSERT INTO m VALUES ('sam',7,99)").unwrap();
    let sub = db.db.subscribe_changes(ChangeFilter::All).unwrap();
    conn.execute(
        "INSERT INTO m VALUES('lee',7,99) ON CONFLICT(handle) DO UPDATE SET user=excluded.user",
    )
    .unwrap();
    assert_eq!(
        sub.try_recv(),
        Some(batch("m", [membership("sam"), membership("lee")]))
    );
}

#[turso_macros::test]
fn blob_and_temp_tables(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(data BLOB)").unwrap();
    conn.execute("INSERT INTO t VALUES(zeroblob(8))").unwrap();
    let sub = db
        .db
        .subscribe_changes(ChangeFilter::Table { table: "t".into() })
        .unwrap();
    let mut blob = conn.blob_open("t", "data", 1, true).unwrap();
    blob.write(0, &[1, 2]).unwrap();
    assert_eq!(sub.try_recv(), None);
    blob.close().unwrap();
    assert_eq!(
        sub.try_recv(),
        Some(ChangeBatch::Tables(BTreeMap::from([(
            "t".into(),
            ChangedKeys::All
        )])))
    );
    conn.execute("CREATE TEMP TABLE t(data BLOB)").unwrap();
    conn.execute("INSERT INTO temp.t VALUES (zeroblob(8))")
        .unwrap();
    assert_eq!(sub.try_recv(), None);
}

#[turso_macros::test]
fn uncertain_key_wakes_row_watcher(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE m(user TEXT NOT NULL, role TEXT, org INT NOT NULL, PRIMARY KEY(org,user)) WITHOUT ROWID").unwrap();
    let sub = db
        .db
        .subscribe_changes(ChangeFilter::Row {
            table: "m".into(),
            primary_key: membership("sam"),
        })
        .unwrap();
    conn.execute("INSERT INTO m VALUES('sam','reader',7)")
        .unwrap();
    // The stored record cannot prove the key exactly, so the table-wide
    // invalidation is deterministic and wakes the row filter.
    assert_eq!(
        sub.try_recv(),
        Some(ChangeBatch::Tables(BTreeMap::from([(
            "m".into(),
            ChangedKeys::All
        )])))
    );
    assert_eq!(sub.try_recv(), None);
}

#[test]
fn mvcc_concurrent_writers_publish_their_own_keys() {
    let db = TempDatabase::builder().with_mvcc(true).build();
    let conn_a = db.connect_limbo();
    let conn_b = db.connect_limbo();
    conn_a
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    let sub = db.db.subscribe_changes(ChangeFilter::All).unwrap();
    conn_a.execute("BEGIN CONCURRENT").unwrap();
    conn_b.execute("BEGIN CONCURRENT").unwrap();
    conn_a.execute("INSERT INTO t VALUES(1)").unwrap();
    conn_b.execute("INSERT INTO t VALUES(2)").unwrap();
    assert_eq!(sub.try_recv(), None);
    conn_a.execute("COMMIT").unwrap();
    assert_eq!(sub.try_recv(), Some(batch("t", [vec![Value::from_i64(1)]])));
    assert_eq!(sub.try_recv(), None);
    conn_b.execute("COMMIT").unwrap();
    assert_eq!(sub.try_recv(), Some(batch("t", [vec![Value::from_i64(2)]])));
    assert_eq!(sub.try_recv(), None);
}

#[turso_macros::test(mvcc)]
fn returning_waits_for_commit(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(x)").unwrap();
    let sub = db.db.subscribe_changes(ChangeFilter::All).unwrap();
    let mut stmt = conn
        .prepare("INSERT INTO t VALUES (1) RETURNING rowid")
        .unwrap();
    assert!(stmt
        .run_one_step_blocking(|| Ok(()), || Ok(()))
        .unwrap()
        .is_some());
    assert_eq!(sub.try_recv(), None);
    stmt.run_ignore_rows().unwrap();
    assert_eq!(sub.try_recv(), Some(batch("t", [vec![Value::from_i64(1)]])));
}

#[turso_macros::test(mvcc)]
fn strict_update_keeps_changes_before_error(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(x INTEGER) STRICT").unwrap();
    conn.execute("INSERT INTO t VALUES(1),(2)").unwrap();
    let sub = db.db.subscribe_changes(ChangeFilter::All).unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("UPDATE t SET x=CASE x WHEN 1 THEN 3 ELSE 'invalid' END")
        .unwrap_err();
    assert_eq!(sub.try_recv(), None);
    conn.execute("COMMIT").unwrap();
    let rows = conn
        .prepare("SELECT x FROM t ORDER BY rowid")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(
        rows,
        vec![vec![Value::from_i64(3)], vec![Value::from_i64(2)]]
    );
    assert_eq!(sub.try_recv(), Some(batch("t", [vec![Value::from_i64(1)]])));
}

#[cfg(all(feature = "fs", feature = "conn_raw_api"))]
#[turso_macros::test]
fn wal_session_sql_changes(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    let sub = db.db.subscribe_changes(ChangeFilter::All).unwrap();
    conn.wal_insert_begin().unwrap();
    conn.execute("INSERT INTO t VALUES(1)").unwrap();
    conn.wal_insert_end(true).unwrap();
    assert_eq!(sub.try_recv(), Some(batch("t", [vec![Value::from_i64(1)]])));
    conn.wal_insert_begin().unwrap();
    conn.execute("INSERT INTO t VALUES(2)").unwrap();
    conn.wal_insert_end(false).unwrap();
    assert_eq!(sub.try_recv(), None);
    conn.execute("INSERT INTO t VALUES(3)").unwrap();
    assert_eq!(sub.try_recv(), Some(batch("t", [vec![Value::from_i64(3)]])));
    let rows = conn
        .prepare("SELECT id FROM t ORDER BY id")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(
        rows,
        vec![vec![Value::from_i64(1)], vec![Value::from_i64(3)]]
    );
}

#[turso_macros::test(mvcc)]
fn bulk_delete_of_internal_table_is_silent(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY AUTOINCREMENT)")
        .unwrap();
    conn.execute("INSERT INTO t DEFAULT VALUES").unwrap();
    let sub = db.db.subscribe_changes(ChangeFilter::All).unwrap();
    conn.execute("BEGIN; DELETE FROM sqlite_sequence").unwrap();
    let late = db.db.subscribe_changes(ChangeFilter::All).unwrap();
    conn.execute("COMMIT").unwrap();
    assert_eq!(sub.try_recv(), None);
    assert_eq!(late.try_recv(), None);
}

#[turso_macros::test(mvcc)]
fn in_place_vacuum_invalidates_hidden_rowids(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(rowid TEXT, oid TEXT, _rowid_ TEXT, payload INT)")
        .unwrap();
    conn.execute("INSERT INTO t(payload) VALUES(1),(2)")
        .unwrap();
    conn.execute("DELETE FROM t WHERE payload=1").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    let sub = db
        .db
        .subscribe_changes(ChangeFilter::Row {
            table: "t".into(),
            primary_key: vec![Value::from_i64(2)],
        })
        .unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("VACUUM").unwrap_err();
    conn.execute("ROLLBACK").unwrap();
    assert_eq!(sub.try_recv(), None);
    conn.execute("VACUUM").unwrap();
    assert_eq!(sub.try_recv(), Some(ChangeBatch::Refresh));
    assert_eq!(sub.try_recv(), None);
}

#[turso_macros::test(mvcc)]
fn unrelated_tables_do_not_overflow_a_filter(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE watched(id INTEGER PRIMARY KEY)")
        .unwrap();
    for i in 0..40 {
        conn.execute(format!("CREATE TABLE t{i}(id INTEGER PRIMARY KEY)"))
            .unwrap();
    }
    let existing = db
        .db
        .subscribe_changes(ChangeFilter::Table {
            table: "watched".into(),
        })
        .unwrap();
    conn.execute("BEGIN").unwrap();
    for i in 0..40 {
        conn.execute(format!("INSERT INTO t{i} VALUES(1)")).unwrap();
    }
    let late = db
        .db
        .subscribe_changes(ChangeFilter::Table { table: "t0".into() })
        .unwrap();
    conn.execute("COMMIT").unwrap();
    assert_eq!(existing.try_recv(), None);
    assert_eq!(late.try_recv(), Some(ChangeBatch::Refresh));
}

#[test]
fn async_receive_wakes_on_commit_and_close() {
    use std::future::Future;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::task::{Context, Poll, Wake, Waker};

    #[derive(Default)]
    struct Flag(AtomicBool);
    impl Wake for Flag {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Release);
        }
    }
    let db = TempDatabase::new_empty();
    let writer = db.connect_limbo();
    writer
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    let mut sub = db.db.subscribe_changes(ChangeFilter::All).unwrap();
    let flag = Arc::new(Flag::default());
    let waker = Waker::from(flag.clone());
    let mut cx = Context::from_waker(&waker);
    let mut read = Box::pin(sub.recv_async());
    assert!(read.as_mut().poll(&mut cx).is_pending());
    writer.execute("BEGIN").unwrap();
    writer.execute("INSERT INTO t VALUES(9)").unwrap();
    assert!(!flag.0.load(Ordering::Acquire));
    writer.execute("COMMIT").unwrap();
    assert!(flag.0.swap(false, Ordering::AcqRel));
    assert_eq!(
        read.as_mut().poll(&mut cx),
        Poll::Ready(Some(batch("t", [vec![Value::from_i64(9)]])))
    );
    drop(read);
    let mut cancelled = Box::pin(sub.recv_async());
    assert!(cancelled.as_mut().poll(&mut cx).is_pending());
    drop(cancelled);
    writer.execute("INSERT INTO t VALUES(10)").unwrap();
    assert!(!flag.0.load(Ordering::Acquire));
    assert_eq!(
        sub.try_recv(),
        Some(batch("t", [vec![Value::from_i64(10)]]))
    );
    let mut read = Box::pin(sub.recv_async());
    assert!(read.as_mut().poll(&mut cx).is_pending());
    drop(writer);
    drop(db);
    assert!(flag.0.load(Ordering::Acquire));
    assert_eq!(read.as_mut().poll(&mut cx), Poll::Ready(None));
}

#[cfg(all(feature = "fs", feature = "conn_raw_api"))]
#[test]
fn mixed_wal_commit_refreshes_the_imported_table() {
    let db = TempDatabase::new_empty();
    let writer = db.connect_limbo();
    let reader = db.connect_limbo();
    writer.execute("CREATE TABLE a(x)").unwrap();
    writer.execute("CREATE TABLE b(x)").unwrap();

    // Save the populated page so we can import it without a commit marker.
    writer.execute("INSERT INTO a VALUES(1)").unwrap();
    let mut frame = [0; 24 + 4096];
    let mut info = writer
        .wal_get_frame(writer.wal_state().unwrap().max_frame, &mut frame)
        .unwrap();
    info.db_size = 0;
    info.put_to_frame_header(&mut frame);
    writer.execute("DELETE FROM a").unwrap();

    let sub = reader
        .db
        .subscribe_changes(ChangeFilter::Table { table: "a".into() })
        .unwrap();
    writer.wal_insert_begin().unwrap();
    let next_frame = writer.wal_state().unwrap().max_frame + 1;
    writer.wal_insert_frame(next_frame, &frame).unwrap();
    writer.execute("INSERT INTO b VALUES(2)").unwrap();
    assert_eq!(sub.try_recv(), None);
    writer.wal_insert_end(true).unwrap();

    let rows = reader
        .prepare("SELECT a.x, b.x FROM a CROSS JOIN b")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(rows, vec![vec![Value::from_i64(1), Value::from_i64(2)]]);
    assert_eq!(sub.try_recv(), Some(ChangeBatch::Refresh));
    assert_eq!(sub.try_recv(), None);
}

#[cfg(all(feature = "fs", feature = "conn_raw_api"))]
#[test]
fn local_wal_import_refreshes_at_each_new_commit_frame() {
    let source = TempDatabase::new_empty();
    let src = source.connect_limbo();
    src.execute("CREATE TABLE imported(x)").unwrap();
    src.execute("INSERT INTO imported VALUES(1)").unwrap();
    let target = TempDatabase::new_empty();
    let dst = target.connect_limbo();
    let sub = target.db.subscribe_changes(ChangeFilter::All).unwrap();
    let mut frame = [0; 24 + 4096];
    dst.wal_insert_begin().unwrap();
    for n in 1..=src.wal_state().unwrap().max_frame {
        let info = src.wal_get_frame(n, &mut frame).unwrap();
        dst.wal_insert_frame(n, &frame).unwrap();
        assert_eq!(
            sub.try_recv(),
            info.is_commit_frame().then_some(ChangeBatch::Refresh)
        );
        dst.wal_insert_frame(n, &frame).unwrap();
        assert_eq!(sub.try_recv(), None);
    }
    dst.wal_insert_end(false).unwrap();
    assert_eq!(sub.try_recv(), None);

    // Without dirty SQL pages, forcing the session to end only syncs the WAL.
    src.execute("INSERT INTO imported VALUES(2)").unwrap();
    let n = src.wal_state().unwrap().max_frame;
    let mut info = src.wal_get_frame(n, &mut frame).unwrap();
    info.db_size = 0;
    info.put_to_frame_header(&mut frame);
    dst.wal_insert_begin().unwrap();
    dst.wal_insert_frame(n, &frame).unwrap();
    dst.wal_insert_end(true).unwrap();
    assert_eq!(sub.try_recv(), None);
    let rows = target
        .connect_limbo()
        .prepare("SELECT x FROM imported")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(rows, vec![vec![Value::from_i64(1)]]);
}

#[test]
fn mvcc_busy_schema_writer_can_retry_with_a_subscription() {
    let db = TempDatabase::builder().with_mvcc(true).build();
    let holder = db.connect_limbo();
    let contender = db.connect_limbo();
    holder
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    let sub = db.db.subscribe_changes(ChangeFilter::All).unwrap();
    holder.execute("BEGIN CONCURRENT").unwrap();
    holder
        .execute("ALTER TABLE t ADD COLUMN held INTEGER")
        .unwrap();
    contender.execute("BEGIN CONCURRENT").unwrap();
    assert!(contender
        .execute("ALTER TABLE t ADD COLUMN retried INTEGER")
        .is_err());
    holder.execute("ROLLBACK").unwrap();
    assert_eq!(sub.try_recv(), None);
    contender
        .execute("ALTER TABLE t ADD COLUMN retried INTEGER")
        .unwrap();
    contender.execute("COMMIT").unwrap();
    assert_eq!(sub.try_recv(), Some(ChangeBatch::Refresh));
    contender.execute("INSERT INTO t(id) VALUES(7)").unwrap();
    assert_eq!(sub.try_recv(), Some(batch("t", [vec![Value::from_i64(7)]])));
}

#[test]
fn sequence_inner_tx_does_not_leak_rolled_back_statement_changes() {
    let db = TempDatabase::builder().with_mvcc(true).build();
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)")
        .unwrap();
    conn.execute("CREATE SEQUENCE s").unwrap();
    let sub = db.db.subscribe_changes(ChangeFilter::All).unwrap();
    conn.execute("BEGIN CONCURRENT").unwrap();
    conn.execute("INSERT INTO t(id, v) SELECT nextval('s'), column1 FROM (VALUES(1),(NULL))")
        .unwrap_err();
    assert_eq!(sub.try_recv(), None, "statement rollback must not publish");
    conn.execute("COMMIT").unwrap();
    assert_eq!(
        sub.try_recv(),
        None,
        "the outer commit must not publish the rolled-back row"
    );
    let rows = conn
        .prepare("SELECT id FROM t")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert!(rows.is_empty());
}

#[test]
fn nextval_statement_waits_for_the_outer_commit() {
    let db = TempDatabase::builder().with_mvcc(true).build();
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("CREATE SEQUENCE s").unwrap();
    let sub = db.db.subscribe_changes(ChangeFilter::All).unwrap();
    conn.execute("BEGIN CONCURRENT").unwrap();
    let mut insert = conn
        .prepare("INSERT INTO t VALUES(nextval('s')) RETURNING id")
        .unwrap();
    assert!(insert
        .run_one_step_blocking(|| Ok(()), || Ok(()))
        .unwrap()
        .is_some());
    assert_eq!(sub.try_recv(), None, "the inner tx must stay silent");
    insert.run_ignore_rows().unwrap();
    assert_eq!(sub.try_recv(), None, "the statement must not publish");
    conn.execute("COMMIT").unwrap();
    assert_eq!(sub.try_recv(), Some(batch("t", [vec![Value::from_i64(1)]])));
}

#[test]
fn repeated_nextval_on_one_cursor_stays_silent() {
    let db = TempDatabase::builder().with_mvcc(true).build();
    let conn = db.connect_limbo();
    conn.execute("CREATE SEQUENCE s").unwrap();
    let sub = db.db.subscribe_changes(ChangeFilter::All).unwrap();
    conn.execute("BEGIN CONCURRENT").unwrap();
    let mut nextvals = conn
        .prepare("SELECT nextval('s') FROM (VALUES(1),(2))")
        .unwrap();
    assert!(nextvals
        .run_one_step_blocking(|| Ok(()), || Ok(()))
        .unwrap()
        .is_some());
    assert_eq!(
        sub.try_recv(),
        None,
        "each inner transaction must account for its internal write"
    );
    nextvals.run_ignore_rows().unwrap();
    assert_eq!(sub.try_recv(), None);
    conn.execute("COMMIT").unwrap();
    assert_eq!(sub.try_recv(), None);
}

#[test]
fn trigger_sequence_exhaustion_discards_outer_statement_captures() {
    let db = TempDatabase::builder().with_mvcc(true).build();
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE src(x)").unwrap();
    conn.execute("CREATE TABLE dst(x)").unwrap();
    conn.execute("CREATE SEQUENCE s MINVALUE 0 MAXVALUE 1 START 1")
        .unwrap();
    conn.execute(
        "CREATE TRIGGER tr AFTER INSERT ON src BEGIN \
         INSERT INTO dst VALUES(nextval('s')); END",
    )
    .unwrap();
    let sub = db.db.subscribe_changes(ChangeFilter::All).unwrap();
    conn.execute("BEGIN CONCURRENT").unwrap();
    let result = conn.execute("INSERT INTO src VALUES(1),(2)");
    assert!(
        matches!(
            result,
            Err(turso_core::LimboError::SequenceExhausted { .. })
        ),
        "expected SequenceExhausted from the trigger sequence, got {result:?}"
    );
    assert_eq!(
        sub.try_recv(),
        None,
        "the failed statement must not publish"
    );
    conn.execute("COMMIT").unwrap();
    assert_eq!(
        sub.try_recv(),
        None,
        "the outer commit must not publish rolled-back trigger captures"
    );
    for table in ["src", "dst"] {
        let rows = conn
            .prepare(format!("SELECT count(*) FROM {table}"))
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(rows, vec![vec![Value::from_i64(0)]]);
    }
}

#[turso_macros::test]
fn recreated_table_name_case_keeps_listener_and_stored_batch_name(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(k TEXT PRIMARY KEY, v INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES(5, 0)").unwrap();
    let row = db
        .db
        .subscribe_changes(ChangeFilter::Row {
            table: "t".into(),
            primary_key: vec![Value::from_i64(5)],
        })
        .unwrap();
    let table = db
        .db
        .subscribe_changes(ChangeFilter::Table { table: "t".into() })
        .unwrap();
    conn.execute("DROP TABLE t").unwrap();
    conn.execute("CREATE TABLE T(k INTEGER PRIMARY KEY, v INTEGER)")
        .unwrap();
    while row.try_recv().is_some() {}
    while table.try_recv().is_some() {}
    conn.execute("INSERT INTO T VALUES(5, 1)").unwrap();
    assert_eq!(
        row.try_recv(),
        Some(ChangeBatch::Refresh),
        "a recreated table with different name case must invalidate a stale row filter"
    );
    assert_eq!(
        table.try_recv(),
        Some(batch("T", [vec![Value::from_i64(5)]])),
        "a table batch keeps the stored table name the writer saw"
    );
    assert_eq!(row.try_recv(), None);
    assert_eq!(table.try_recv(), None);
}

#[test]
fn attached_schema_change_invalidates_row_filter() {
    let opts = || turso_core::DatabaseOpts::new().with_attach(true);
    let target = TempDatabase::builder().with_opts(opts()).build();
    let target_conn = target.connect_limbo();
    target_conn
        .execute("CREATE TABLE t(k TEXT PRIMARY KEY, v INTEGER)")
        .unwrap();
    target_conn.execute("INSERT INTO t VALUES(5, 0)").unwrap();
    let sub = target
        .db
        .subscribe_changes(ChangeFilter::Row {
            table: "t".into(),
            primary_key: vec![Value::from_i64(5)],
        })
        .unwrap();

    let other = TempDatabase::builder().with_opts(opts()).build();
    let other_conn = other.connect_limbo();
    other_conn
        .execute(format!("ATTACH '{}' AS aux", target.path.display()))
        .unwrap();
    other_conn.execute("DROP TABLE aux.t").unwrap();
    other_conn
        .execute("CREATE TABLE aux.t(k INTEGER PRIMARY KEY, v INTEGER)")
        .unwrap();
    assert_eq!(sub.try_recv(), None);

    target_conn.execute("INSERT INTO t VALUES(5, 1)").unwrap();
    assert_eq!(
        sub.try_recv(),
        Some(ChangeBatch::Refresh),
        "attached schema publication must invalidate main row filters"
    );
    assert_eq!(sub.try_recv(), None);
}

#[test]
fn attached_auto_checkpoint_keeps_row_filter_exact() {
    let opts = || turso_core::DatabaseOpts::new().with_attach(true);
    let target = TempDatabase::builder()
        .with_opts(opts())
        .with_mvcc(true)
        .build();
    let target_conn = target.connect_limbo();
    target_conn
        .execute("PRAGMA mvcc_checkpoint_threshold = -1")
        .unwrap();
    target_conn
        .execute("CREATE TABLE t(k INTEGER PRIMARY KEY, v INTEGER)")
        .unwrap();
    let sub = target
        .db
        .subscribe_changes(ChangeFilter::Row {
            table: "t".into(),
            primary_key: vec![Value::from_i64(2)],
        })
        .unwrap();
    let root_page = || {
        target
            .db
            .clone_schema()
            .get_btree_table(turso_core::NamespaceId::ROOT, "t")
            .expect("table t in target schema")
            .root_page
    };
    assert!(
        root_page() < 0,
        "MVCC table starts with a negative root placeholder"
    );

    let other = TempDatabase::builder()
        .with_opts(opts())
        .with_mvcc(true)
        .build();
    let other_conn = other.connect_limbo();
    other_conn
        .execute(format!("ATTACH '{}' AS aux", target.path.display()))
        .unwrap();
    target
        .db
        .get_mv_store()
        .as_ref()
        .expect("target uses MVCC")
        .set_checkpoint_threshold(0);
    other_conn
        .execute("INSERT INTO aux.t VALUES(1, 0)")
        .unwrap();
    assert!(
        root_page() > 0,
        "the attached auto-checkpoint must publish the materialized root"
    );
    assert_eq!(sub.try_recv(), None);

    target_conn.execute("INSERT INTO t VALUES(2, 1)").unwrap();
    assert_eq!(
        sub.try_recv(),
        Some(batch("t", [vec![Value::from_i64(2)]])),
        "an attached physical checkpoint must not make row filters stale"
    );
    assert_eq!(sub.try_recv(), None);
}

#[turso_macros::test(mvcc)]
fn checkpoint_keeps_row_filters_exact(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(k INTEGER PRIMARY KEY, v INTEGER)")
        .unwrap();
    let sub = db
        .db
        .subscribe_changes(ChangeFilter::Row {
            table: "t".into(),
            primary_key: vec![Value::from_i64(1)],
        })
        .unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    while sub.try_recv().is_some() {}
    conn.execute("INSERT INTO t VALUES(1, 0)").unwrap();
    assert_eq!(
        sub.try_recv(),
        Some(batch("t", [vec![Value::from_i64(1)]])),
        "publishing physical roots must not make row filters stale"
    );
    assert_eq!(sub.try_recv(), None);
}

#[turso_macros::test]
fn stale_row_filter_ignores_unrelated_table_batches(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("CREATE TABLE u(id INTEGER PRIMARY KEY)")
        .unwrap();
    let stale = db
        .db
        .subscribe_changes(ChangeFilter::Row {
            table: "t".into(),
            primary_key: vec![Value::from_i64(1)],
        })
        .unwrap();
    conn.execute("CREATE INDEX i ON t(id)").unwrap();
    while stale.try_recv().is_some() {}
    let u_sub = db
        .db
        .subscribe_changes(ChangeFilter::Table { table: "u".into() })
        .unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO u VALUES(1)").unwrap();
    let late = db.db.subscribe_changes(ChangeFilter::All).unwrap();
    conn.execute("COMMIT").unwrap();
    assert_eq!(
        stale.try_recv(),
        None,
        "a stale row filter must not receive Refresh for an unrelated table"
    );
    assert_eq!(
        u_sub.try_recv(),
        Some(batch("u", [vec![Value::from_i64(1)]]))
    );
    assert_eq!(late.try_recv(), Some(ChangeBatch::Refresh));
    assert_eq!(u_sub.try_recv(), None);
    assert_eq!(late.try_recv(), None);
}

#[turso_macros::test]
fn row_filter_becomes_conservative_after_a_schema_change(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(k TEXT PRIMARY KEY, v INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES(5, 0)").unwrap();
    let sub = db
        .db
        .subscribe_changes(ChangeFilter::Row {
            table: "t".into(),
            primary_key: vec![Value::from_i64(5)],
        })
        .unwrap();
    conn.execute("UPDATE t SET v=1 WHERE k='5'").unwrap();
    assert_eq!(
        sub.try_recv(),
        Some(batch("t", [vec![Value::build_text("5")]]))
    );
    conn.execute("DROP TABLE t").unwrap();
    conn.execute("CREATE TABLE t(k INTEGER PRIMARY KEY, v INTEGER)")
        .unwrap();
    while sub.try_recv().is_some() {}
    conn.execute("INSERT INTO t VALUES(5, 1)").unwrap();
    assert_eq!(
        sub.try_recv(),
        Some(ChangeBatch::Refresh),
        "a row filter with a stale normalized key must receive Refresh"
    );
    assert_eq!(sub.try_recv(), None);
}

#[turso_macros::test(mvcc)]
fn empty_log_commit_publishes_recorded_keys(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    let sub = db.db.subscribe_changes(ChangeFilter::All).unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO t VALUES(1)").unwrap();
    conn.execute("DELETE FROM t WHERE id=1").unwrap();
    assert_eq!(sub.try_recv(), None);
    conn.execute("COMMIT").unwrap();
    assert_eq!(sub.try_recv(), Some(batch("t", [vec![Value::from_i64(1)]])));
    assert_eq!(sub.try_recv(), None);
}

#[turso_macros::test]
fn subscription_filters_validate_tables_and_keys(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE texts(k TEXT PRIMARY KEY, v INTEGER)")
        .unwrap();
    conn.execute("CREATE TABLE ci(k TEXT PRIMARY KEY COLLATE NOCASE, v INTEGER)")
        .unwrap();
    conn.execute("CREATE TABLE nopk(v INTEGER)").unwrap();
    conn.execute("CREATE TABLE pair(a INTEGER, b INTEGER, PRIMARY KEY(a,b))")
        .unwrap();
    conn.execute("CREATE TABLE ai(id INTEGER PRIMARY KEY AUTOINCREMENT)")
        .unwrap();
    conn.execute("INSERT INTO ai DEFAULT VALUES").unwrap();

    assert!(db
        .db
        .subscribe_changes(ChangeFilter::Table {
            table: "missing".into()
        })
        .is_err());
    assert!(db
        .db
        .subscribe_changes(ChangeFilter::Table {
            table: "sqlite_sequence".into()
        })
        .is_err());
    assert!(db
        .db
        .subscribe_changes(ChangeFilter::Table {
            table: TableId::new(Some("missing"), "texts")
        })
        .is_err());
    assert!(db
        .db
        .subscribe_changes(ChangeFilter::Row {
            table: "texts".into(),
            primary_key: vec![Value::from_i64(1), Value::from_i64(2)],
        })
        .is_err());
    assert!(db
        .db
        .subscribe_changes(ChangeFilter::Row {
            table: "pair".into(),
            primary_key: vec![Value::from_i64(1)],
        })
        .is_err());
    assert!(db
        .db
        .subscribe_changes(ChangeFilter::Row {
            table: "ci".into(),
            primary_key: vec![Value::build_text("x")],
        })
        .is_err());
    assert!(db
        .db
        .subscribe_changes(ChangeFilter::Row {
            table: "nopk".into(),
            primary_key: vec![Value::build_text("x")],
        })
        .is_err());

    let main = db
        .db
        .subscribe_changes(ChangeFilter::Table {
            table: "main.texts".into(),
        })
        .unwrap();
    let text_row = db
        .db
        .subscribe_changes(ChangeFilter::Row {
            table: "texts".into(),
            primary_key: vec![Value::from_i64(5)],
        })
        .unwrap();
    let rowid = db
        .db
        .subscribe_changes(ChangeFilter::Row {
            table: "nopk".into(),
            primary_key: vec![Value::from_i64(1)],
        })
        .unwrap();
    conn.execute("INSERT INTO texts VALUES(5, 0)").unwrap();
    assert_eq!(
        main.try_recv(),
        Some(batch("texts", [vec![Value::build_text("5")]]))
    );
    assert_eq!(
        text_row.try_recv(),
        Some(batch("texts", [vec![Value::build_text("5")]]))
    );
    conn.execute("INSERT INTO nopk VALUES(9)").unwrap();
    assert_eq!(
        rowid.try_recv(),
        Some(batch("nopk", [vec![Value::from_i64(1)]]))
    );
}

#[turso_macros::test]
fn text_affinity_row_filter_matches_numeric_lookup(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(k TEXT PRIMARY KEY, v INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES(5, 0)").unwrap();
    let sub = db
        .db
        .subscribe_changes(ChangeFilter::Row {
            table: "t".into(),
            primary_key: vec![Value::from_i64(5)],
        })
        .unwrap();
    conn.execute("UPDATE t SET v=1 WHERE k='5'").unwrap();
    assert_eq!(
        sub.try_recv(),
        Some(batch("t", [vec![Value::build_text("5")]]))
    );
    let nc = db
        .db
        .subscribe_changes(ChangeFilter::Row {
            table: "t".into(),
            primary_key: vec![Value::build_text("5")],
        })
        .unwrap();
    conn.execute("UPDATE t SET v=2 WHERE k='5'").unwrap();
    assert_eq!(
        nc.try_recv(),
        Some(batch("t", [vec![Value::build_text("5")]]))
    );
}

#[cfg(feature = "io_memory_yield")]
#[test]
fn vacuum_publishes_refresh_after_cleanup() {
    use std::sync::Arc;
    use turso_core::{
        ConnectOpts, Database, DatabaseOpts, MemoryYieldIO, OpenFlags, SessionRole, StepResult, IO,
    };

    let setup = |io: &Arc<MemoryYieldIO>| {
        let db = Database::open_file_with_flags(
            io.clone(),
            &format!("vacuum-refresh-{}.db", rand::random::<u64>()),
            OpenFlags::Create,
            DatabaseOpts::new().with_vacuum(true),
            None,
            Arc::new(turso_sqlite::SqliteDialect),
        )
        .unwrap();
        let writer = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        writer
            .execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
            .unwrap();
        writer.execute("INSERT INTO t VALUES (1)").unwrap();
        let sub = db.subscribe_changes(ChangeFilter::All).unwrap();
        (db, writer, sub)
    };

    let io = Arc::new(MemoryYieldIO::new());
    let (_db, writer, sub) = setup(&io);
    let mut vacuum = writer.prepare("VACUUM").unwrap();
    let mut saw_post_commit_yield = false;
    loop {
        match vacuum.step().unwrap() {
            StepResult::IO | StepResult::Yield => {
                if writer.get_auto_commit() {
                    saw_post_commit_yield = true;
                    assert_eq!(
                        sub.try_recv(),
                        None,
                        "VACUUM must stage its refresh until cleanup completes"
                    );
                }
                io.step().unwrap();
            }
            StepResult::Row => {}
            StepResult::Done => break,
            other => panic!("unexpected VACUUM step: {other:?}"),
        }
    }
    assert!(saw_post_commit_yield);
    assert_eq!(sub.try_recv(), Some(ChangeBatch::Refresh));
    assert_eq!(sub.try_recv(), None);

    let io = Arc::new(MemoryYieldIO::new());
    let (_db, writer, sub) = setup(&io);
    let mut vacuum = writer.prepare("VACUUM").unwrap();
    loop {
        match vacuum.step().unwrap() {
            StepResult::IO | StepResult::Yield => {
                if writer.get_auto_commit() {
                    break;
                }
                io.step().unwrap();
            }
            StepResult::Row => {}
            StepResult::Done => panic!("VACUUM ended before the post-commit yield"),
            other => panic!("unexpected VACUUM step: {other:?}"),
        }
    }
    assert_eq!(sub.try_recv(), None);
    drop(vacuum);
    assert_eq!(
        sub.try_recv(),
        Some(ChangeBatch::Refresh),
        "an abandoned VACUUM must publish its staged refresh after cleanup"
    );
    assert_eq!(sub.try_recv(), None);
}

#[turso_macros::test(mvcc)]
fn nested_named_savepoints_bound_the_commit_batch(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    let sub = db.db.subscribe_changes(ChangeFilter::All).unwrap();
    for end in ["COMMIT", "RELEASE outermost"] {
        for sql in [
            "SAVEPOINT outermost",
            "INSERT INTO t VALUES(1)",
            "SAVEPOINT s",
            "INSERT INTO t VALUES(2)",
            "SAVEPOINT s",
            "INSERT INTO t VALUES(3)",
            "RELEASE s",
            "ROLLBACK TO s",
            "INSERT INTO t VALUES(4)",
            "SAVEPOINT final",
            "INSERT INTO t VALUES(5)",
        ] {
            conn.execute(sql).unwrap();
        }
        assert_eq!(sub.try_recv(), None);
        conn.execute(end).unwrap();
        assert_eq!(
            sub.try_recv(),
            Some(batch("t", [1, 4, 5].map(|k| vec![Value::from_i64(k)])))
        );
        conn.execute("DELETE FROM t").unwrap();
        assert!(sub.try_recv().is_some());
    }
}
