//! Checkpoint with a WAL read that fails.
//!
//! [`UnreliableIo::fail_next_read`] fails one read of the WAL file when the
//! read is issued. A checkpoint that fails must not keep the pages that it
//! collected for its next write batch: a later checkpoint of the same
//! connection would write those old pages over newer data in the database
//! file.

use std::sync::Arc;

use turso_core::{ConnectOpts, Connection, Database, DatabaseOpts, OpenFlags, SessionRole};
use turso_sqlite::SqliteDialect;

use crate::unreliable_io::UnreliableIo;

fn query_text(conn: &Arc<Connection>, sql: &str) -> anyhow::Result<Vec<String>> {
    let mut stmt = conn.prepare(sql)?;
    let mut out = Vec::new();
    stmt.run_with_row_callback(|row| {
        out.push(row.get::<String>(0)?);
        Ok(())
    })?;
    Ok(out)
}

/// Runs `PRAGMA wal_checkpoint(<mode>)` and returns its busy column.
fn wal_checkpoint(conn: &Arc<Connection>, mode: &str) -> anyhow::Result<i64> {
    let mut stmt = conn.prepare(format!("PRAGMA wal_checkpoint({mode})"))?;
    let mut busy = None;
    stmt.run_with_row_callback(|row| {
        busy = Some(row.get::<i64>(0)?);
        Ok(())
    })?;
    Ok(busy.expect("PRAGMA wal_checkpoint returns a row"))
}

#[test]
fn failed_checkpoint_read_does_not_leave_stale_pages_for_next_checkpoint() -> anyhow::Result<()> {
    let db_path = "checkpoint-read-failure.db".to_string();
    let io = Arc::new(UnreliableIo::new());
    let db = Database::open_file_with_flags(
        io.clone(),
        &db_path,
        OpenFlags::default(),
        DatabaseOpts::new(),
        None,
        Arc::new(SqliteDialect),
    )?;
    let writer = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    // Each table has one row, so each table is one page.
    writer.execute("CREATE TABLE a(v TEXT)")?;
    writer.execute("CREATE TABLE b(v TEXT)")?;
    writer.execute("CREATE TABLE c(v TEXT)")?;
    writer.execute("INSERT INTO a VALUES('a0')")?;
    writer.execute("INSERT INTO b VALUES('b0')")?;
    writer.execute("INSERT INTO c VALUES('c0')")?;
    assert_eq!(wal_checkpoint(&writer, "TRUNCATE")?, 0);

    // The checkpointer has read no table page yet, so its page cache holds no
    // page of a, b or c.
    let checkpointer = db.connect(ConnectOpts::new(SessionRole::Superuser))?;

    writer.execute("BEGIN")?;
    writer.execute("UPDATE a SET v = 'a1'")?;
    writer.execute("UPDATE b SET v = 'b1'")?;
    writer.execute("COMMIT")?;
    // The checkpointer reads the page of a from the WAL into its page cache.
    // Its checkpoint then takes that page from the cache, and the read of the
    // page of b from the WAL fails.
    assert_eq!(
        query_text(&checkpointer, "SELECT v FROM a")?,
        vec!["a1".to_string()]
    );

    io.fail_next_read(&format!("{db_path}-wal"));
    let busy = wal_checkpoint(&checkpointer, "TRUNCATE")?;
    assert!(
        !io.read_failure_pending(),
        "the injected WAL read failure did not happen"
    );
    assert_eq!(busy, 1, "the checkpoint must fail when a WAL read fails");

    // Another connection writes a newer version of the page of a and copies
    // it into the database file.
    writer.execute("UPDATE a SET v = 'a2'")?;
    assert_eq!(wal_checkpoint(&writer, "TRUNCATE")?, 0);

    // The checkpointer copies a WAL that has only the page of c.
    writer.execute("UPDATE c SET v = 'c1'")?;
    assert_eq!(wal_checkpoint(&checkpointer, "TRUNCATE")?, 0);

    // The WAL is empty, so a new connection reads the database file.
    let reader = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    assert_eq!(
        query_text(&reader, "SELECT v FROM a")?,
        vec!["a2".to_string()]
    );
    assert_eq!(
        query_text(&reader, "SELECT v FROM c")?,
        vec!["c1".to_string()]
    );
    assert_eq!(
        query_text(&reader, "PRAGMA integrity_check")?,
        vec!["ok".to_string()]
    );
    Ok(())
}
