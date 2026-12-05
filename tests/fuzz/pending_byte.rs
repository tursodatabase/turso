pub mod helpers;

#[cfg(feature = "test_helper")]
use core_tester::common::TempDatabase;

#[turso_macros::test(mvcc)]
#[cfg(feature = "test_helper")]
#[serial_test::file_serial]
pub fn fuzz_pending_byte_database(db: TempDatabase) -> anyhow::Result<()> {
    use core_tester::common::rusqlite_integrity_check;
    use rand::Rng;

    let (mut rng, _seed) = helpers::init_fuzz_test_tracing("fuzz_pending_byte_database");

    // TODO: currently assume that page size is 4096 bytes (4 Kib)
    const PAGE_SIZE: u32 = 4 * 2u32.pow(10);

    /// 100 Mib
    const MAX_DB_SIZE_BYTES: u32 = 100 * 2u32.pow(20);

    const MAX_PAGENO: u32 = MAX_DB_SIZE_BYTES / PAGE_SIZE;

    let builder = helpers::builder_from_db(&db);

    for _ in 0..helpers::fuzz_iterations(10) {
        // generate a random pending page that is smaller than the 100 MB mark

        let pending_byte_pgno = rng.random_range(2..MAX_PAGENO);
        let pending_byte = pending_byte_pgno * PAGE_SIZE;

        tracing::debug!(pending_byte_pgno, pending_byte);

        let temp_dir = tempfile::tempdir()?;
        let db_path = temp_dir.path().join("test.db");

        {
            let db = builder.clone().with_db_path(&db_path).build();

            let prev_pending_byte = TempDatabase::get_pending_byte();
            tracing::debug!(prev_pending_byte);

            TempDatabase::set_pending_byte(pending_byte);

            let new_pending_byte = TempDatabase::get_pending_byte();
            tracing::debug!(new_pending_byte);

            // Insert more than enough to pass the PENDING_BYTE
            let query = format!(
                "insert into t select replace(zeroblob({PAGE_SIZE}), x'00', 'A') from generate_series(1, {});",
                MAX_PAGENO * 2
            );

            let conn = db.connect_limbo();
            conn.execute("create table t(x);")?;
            conn.execute(&query)?;
            // SQLite cannot open a file in MVCC mode. Switching back to WAL
            // writes all rows into the database file, so the integrity
            // check below still covers them.
            if db.enable_mvcc {
                conn.execute("PRAGMA journal_mode = 'wal'")?;
            }
            conn.close()?;
        }

        rusqlite_integrity_check(&db_path)?;

        TempDatabase::reset_pending_byte();
    }

    Ok(())
}

/// In an auto-vacuum file, the pointer map page whose position is the pending-byte page
/// moves to the next page, as in SQLite's ptrmapPageno.
#[test]
#[cfg(feature = "test_helper")]
#[serial_test::file_serial]
pub fn autovacuum_ptrmap_page_after_pending_byte_page() -> anyhow::Result<()> {
    // With 1024-byte pages, a pointer map page maps 1024/5 = 204 pages. Page 207 is the
    // position of the second pointer map page (2 + 205), so with the pending-byte page
    // there, that pointer map page is 208.
    check_ptrmap_page_after_pending_byte_page(0, 207)
}

/// As `autovacuum_ptrmap_page_after_pending_byte_page`, in a file with reserved bytes.
/// As in SQLite, the number of entries in a pointer map page comes from the usable size.
#[test]
#[cfg(feature = "test_helper")]
#[serial_test::file_serial]
pub fn autovacuum_ptrmap_page_after_pending_byte_page_with_reserved_bytes() -> anyhow::Result<()> {
    // (1024 - 32) / 5 = 198 entries, so the second pointer map page is at 2 + 199 = 201.
    check_ptrmap_page_after_pending_byte_page(32, 201)
}

/// Makes a FULL and an INCREMENTAL auto-vacuum file with 1024-byte pages whose last page
/// is the page before `pending_byte_page`, which is also the position of a pointer map
/// page. Then checks that Turso puts the pointer map page after the pending-byte page.
#[cfg(feature = "test_helper")]
fn check_ptrmap_page_after_pending_byte_page(
    reserved_bytes: u8,
    pending_byte_page: i64,
) -> anyhow::Result<()> {
    use core_tester::common::{limbo_exec_rows, rusqlite_integrity_check};
    use rusqlite::types::Value;

    const PAGE_SIZE: u32 = 1024;
    TempDatabase::set_pending_byte(PAGE_SIZE * (pending_byte_page as u32 - 1));

    let page_count = |conn: &rusqlite::Connection| -> i64 {
        conn.query_row("PRAGMA page_count", (), |row| row.get(0))
            .unwrap()
    };
    let open_turso = |path: &std::path::Path| {
        TempDatabase::builder()
            .with_db_path(path)
            .with_opts(turso_core::DatabaseOpts::new().with_autovacuum(true))
            .build()
    };

    let temp_dir = tempfile::tempdir()?;
    let full_path = temp_dir.path().join("full.db");
    {
        let db = open_turso(&full_path);
        let conn = db.connect_limbo();
        conn.set_reserved_bytes(reserved_bytes)?;
        conn.execute("PRAGMA page_size = 1024")?;
        conn.execute("PRAGMA auto_vacuum = FULL")?;
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")?;
        conn.close()?;
    }
    {
        // SQLite fills the file up to the page before the pending-byte page, so that
        // every page has its pointer map entry.
        let conn = rusqlite::Connection::open(&full_path)?;
        for _ in 0..1000 {
            match page_count(&conn) {
                n if n < pending_byte_page - 1 => {
                    conn.execute("INSERT INTO t(v) VALUES (randomblob(800))", ())?
                }
                n if n > pending_byte_page - 1 => {
                    conn.execute("DELETE FROM t WHERE id = (SELECT max(id) FROM t)", ())?
                }
                _ => break,
            };
        }
        assert_eq!(page_count(&conn), pending_byte_page - 1);
    }
    // Byte 20 of the database header is the number of reserved bytes.
    assert_eq!(std::fs::read(&full_path)?[20], reserved_bytes);
    rusqlite_integrity_check(&full_path)?;
    let incremental_path = temp_dir.path().join("incremental.db");
    std::fs::copy(&full_path, &incremental_path)?;
    rusqlite::Connection::open(&incremental_path)?
        .execute_batch("PRAGMA auto_vacuum = INCREMENTAL")?;

    // FULL: the root page of a new table goes after the pointer map page that follows
    // the pending-byte page, and its pointer map entry is written into that page.
    {
        let db = open_turso(&full_path);
        let conn = db.connect_limbo();
        conn.execute("CREATE TABLE t2(x)")?;
        let rows = limbo_exec_rows(
            &conn,
            "SELECT rootpage FROM sqlite_schema WHERE name = 't2'",
        );
        assert_eq!(rows, vec![vec![Value::Integer(pending_byte_page + 2)]]);
        conn.close()?;
    }
    assert_eq!(
        page_count(&rusqlite::Connection::open(&full_path)?),
        pending_byte_page + 2
    );
    rusqlite_integrity_check(&full_path)?;

    // INCREMENTAL: a new b-tree page also goes after that pointer map page. Turso writes
    // no pointer map entries for pages that are not root pages, so check only that no
    // b-tree page is on a pointer map page.
    {
        let db = open_turso(&incremental_path);
        let conn = db.connect_limbo();
        conn.execute("INSERT INTO t(v) VALUES (randomblob(800))")?;
        conn.close()?;
    }
    let conn = rusqlite::Connection::open(&incremental_path)?;
    assert_eq!(page_count(&conn), pending_byte_page + 2);
    let mut stmt = conn.prepare("PRAGMA integrity_check")?;
    let problems = stmt
        .query_map((), |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    assert!(
        !problems
            .iter()
            .any(|problem| problem.contains("pointer map referenced")),
        "{problems:?}"
    );

    TempDatabase::reset_pending_byte();
    Ok(())
}
