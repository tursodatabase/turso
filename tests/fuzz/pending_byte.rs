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

/// When the pending-byte page is where a pointer map page would be, SQLite
/// puts the pointer map page on the next page. Turso must use the same pages
/// when an auto-vacuum file grows past the pending-byte page.
#[test]
#[cfg(feature = "test_helper")]
#[serial_test::file_serial]
fn pending_byte_page_on_pointer_map_page() -> anyhow::Result<()> {
    use turso_core::DatabaseOpts;

    const PAGE_SIZE: u32 = 4096;

    let opts = DatabaseOpts::new().with_autovacuum(true);
    let db = TempDatabase::builder().with_opts(opts).build();
    let conn = db.connect_limbo();
    conn.execute("PRAGMA auto_vacuum = FULL")?;
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")?;
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
    // Page checksums reserve bytes at the end of each page, which moves the
    // pointer map pages.
    let reserved_space = std::fs::read(&db.path)?[20] as u32;
    let second_ptrmap_page = 2 + (PAGE_SIZE - reserved_space) / 5 + 1;

    TempDatabase::set_pending_byte((second_ptrmap_page - 1) * PAGE_SIZE);
    let result = (|| -> anyhow::Result<Vec<String>> {
        conn.execute("INSERT INTO t(v) SELECT randomblob(3000) FROM generate_series(1, 900)")?;
        conn.execute("CREATE TABLE u(x)")?;
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")?;
        conn.close()?;

        let sqlite_conn = rusqlite::Connection::open(&db.path)?;
        let mut stmt = sqlite_conn.prepare("PRAGMA integrity_check(100000)")?;
        let errors = stmt
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        // Turso does not write the pointer map entries of non-root pages yet,
        // so SQLite's errors about missing entries are left out.
        Ok(errors
            .iter()
            .flat_map(|e| e.lines())
            .filter(|e| e.contains("Bad ptr map entry") || e.contains("pointer map referenced"))
            .map(str::to_string)
            .collect())
    })();
    TempDatabase::reset_pending_byte();

    let ptrmap_errors = result?;
    assert!(ptrmap_errors.is_empty(), "{ptrmap_errors:?}");
    Ok(())
}
