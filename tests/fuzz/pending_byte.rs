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

/// Sets the pending byte so that the pending byte page is page 822, where the second
/// pointer map page of an auto-vacuum database with 4096-byte pages and no reserved
/// bytes falls. As in SQLite, that pointer map page then moves to page 823.
#[cfg(all(feature = "test_helper", not(feature = "checksum")))]
const PENDING_BYTE_AT_SECOND_PTRMAP_PAGE: u32 = 821 * 4096;

#[cfg(all(feature = "test_helper", not(feature = "checksum")))]
const INSERT_900_PAGES: &str =
    "WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i<900) \
     INSERT INTO t SELECT zeroblob(3900) FROM c";

/// Turso finds the pointer map page that SQLite wrote after the pending byte page.
#[test]
#[cfg(all(feature = "test_helper", not(feature = "checksum")))]
#[serial_test::file_serial]
pub fn pointer_map_page_after_pending_byte_page_in_sqlite_file() {
    use core_tester::common::page_usage_errors;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db");
    TempDatabase::set_pending_byte(PENDING_BYTE_AT_SECOND_PTRMAP_PAGE);
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch("PRAGMA auto_vacuum=FULL; CREATE TABLE t(x);")
        .unwrap();
    conn.execute_batch(INSERT_900_PAGES).unwrap();
    drop(conn);

    let (sqlite, turso) = page_usage_errors(&path);
    TempDatabase::reset_pending_byte();
    assert_eq!(sqlite, Vec::<String>::new());
    assert_eq!(turso, sqlite);
}

/// When Turso grows an auto-vacuum file past the pending byte page, it skips the pointer
/// map page after it, as SQLite does.
#[test]
#[cfg(all(feature = "test_helper", not(feature = "checksum")))]
#[serial_test::file_serial]
pub fn pointer_map_page_after_pending_byte_page_in_turso_file() {
    use core_tester::common::page_usage_errors;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db");
    TempDatabase::set_pending_byte(PENDING_BYTE_AT_SECOND_PTRMAP_PAGE);
    {
        let opts = turso_core::DatabaseOpts::new().with_autovacuum(true);
        let db = TempDatabase::builder()
            .with_db_path(&path)
            .with_opts(opts)
            .build();
        let conn = db.connect_limbo();
        conn.execute("PRAGMA auto_vacuum = FULL").unwrap();
        conn.execute("CREATE TABLE t(x)").unwrap();
        conn.execute(INSERT_900_PAGES).unwrap();
        conn.close().unwrap();
    }

    let (sqlite, turso) = page_usage_errors(&path);
    TempDatabase::reset_pending_byte();
    assert_eq!(sqlite, Vec::<String>::new());
    assert_eq!(turso, sqlite);
}
