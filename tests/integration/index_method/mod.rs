#[cfg(all(feature = "fts", not(target_family = "wasm")))]
mod fts;
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
mod json;

use crate::assertions::{AssertColumn, AssertQueryPlan, Cell, NULL};
use turso_core::ConnectOpts;
use turso_core::NamespaceId;

fn is_fts_lookup(detail: &rusqlite::types::Value) -> bool {
    matches!(detail, rusqlite::types::Value::Text(d)
        if d.contains("INDEX METHOD") || d.contains("fts_articles"))
}
use asserting::prelude::*;
use std::collections::HashMap;
use std::sync::Arc;

use core_tester::common::rng_from_time_or_env;
use rand::{RngCore, SeedableRng};
use rand_chacha::ChaCha8Rng;
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
use turso_core::index_method::fts::FtsIndexMethod;
use turso_core::{
    index_method::{
        toy_vector_sparse_ivf::VectorSparseInvertedIndexMethod, IndexMethod, IndexMethodAttachment,
        IndexMethodConfiguration, IndexMethodContext,
    },
    schema::IndexColumn,
    types::IOResult,
    vdbe::CollationSeq,
    vector::{self, vector_types::VectorType},
    Numeric, Register, Result, Value, MAIN_DB_ID,
};

use crate::common::{limbo_exec_rows, limbo_exec_rows_fallible, ExecRows, TempDatabase};
use turso_core::SessionRole;
use turso_sqlite::SqliteDialect;

fn run<T>(db: &TempDatabase, mut f: impl FnMut() -> turso_core::types::IOResultOr<T>) -> Result<T> {
    loop {
        match f()? {
            IOResult::Done(value) => return Ok(value),
            IOResult::IO(iocompletions) => {
                while !iocompletions.finished() {
                    db.io.step().unwrap();
                }
            }
        }
    }
}

fn index_method_context(
    connection: &Arc<turso_core::Connection>,
    attachment: &dyn IndexMethodAttachment,
) -> IndexMethodContext {
    IndexMethodContext::for_test(connection, MAIN_DB_ID, attachment).unwrap()
}

#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
fn fts_test_stats(
    db: &TempDatabase,
    conn: &Arc<turso_core::Connection>,
    table_name: &str,
    index_name: &str,
    columns: &[(&str, usize)],
) -> turso_core::index_method::IndexMethodTestStats {
    let attachment = FtsIndexMethod
        .attach(
            &turso_sqlite::SqliteDialect,
            &IndexMethodConfiguration {
                table_name: table_name.to_string(),
                index_name: index_name.to_string(),
                columns: columns
                    .iter()
                    .map(|&(name, index)| IndexColumn::new(name, index, CollationSeq::BINARY))
                    .collect(),
                parameters: HashMap::default(),
            },
        )
        .unwrap();
    let mut cursor = attachment.init().unwrap();
    run(db, || {
        cursor.open_read(&index_method_context(conn, attachment.as_ref()))
    })
    .unwrap();
    cursor.test_stats().unwrap().unwrap()
}

#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
fn fts_attachment_test_stats(
    db: &TempDatabase,
    conn: &Arc<turso_core::Connection>,
    table_name: &str,
    index_name: &str,
) -> turso_core::index_method::IndexMethodTestStats {
    let attachment = conn
        .with_schema_mut(|schema| {
            schema
                .get_index(NamespaceId::ROOT, table_name, index_name)
                .and_then(|index| index.index_method.clone())
        })
        .unwrap()
        .expect("FTS attachment must exist in the connection schema");
    let mut cursor = attachment.init().unwrap();
    run(db, || {
        cursor.open_read(&index_method_context(conn, attachment.as_ref()))
    })
    .unwrap();
    cursor.test_stats().unwrap().unwrap()
}

/// Under MVCC the stats probe needs a live transaction; the touching SELECT
/// starts one. Works identically in WAL mode.
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
fn fts_stats_in_txn(
    db: &TempDatabase,
    conn: &Arc<turso_core::Connection>,
    table_name: &str,
    index_name: &str,
) -> turso_core::index_method::IndexMethodTestStats {
    conn.execute("BEGIN").unwrap();
    limbo_exec_rows(
        conn,
        &format!("SELECT count(*) FROM {table_name} WHERE fts_match(body, 'probe')"),
    );
    let stats = fts_test_stats(db, conn, table_name, index_name, &[("body", 1)]);
    conn.execute("COMMIT").unwrap();
    stats
}

/// The ids whose `body` matches `term`, in id order. There is one row per
/// hit, so a document that matches twice (two live postings) shows up twice.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
fn fts_ids(conn: &Arc<turso_core::Connection>, term: &str) -> Vec<i64> {
    limbo_exec_rows(
        conn,
        &format!("SELECT id FROM docs WHERE fts_match(body, '{term}') ORDER BY id"),
    )
    .into_iter()
    .map(|row| match row.as_slice() {
        [rusqlite::types::Value::Integer(id)] => *id,
        other => panic!("expected one integer id, got {other:?}"),
    })
    .collect()
}

/// The paths of every tombstone row in an FTS index's backing store, read
/// at a fresh snapshot of `conn`.
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
fn fts_tombstone_paths(
    db: &TempDatabase,
    conn: &Arc<turso_core::Connection>,
    table_name: &str,
    index_name: &str,
) -> Vec<String> {
    conn.execute("BEGIN").unwrap();
    let _ = limbo_exec_rows(conn, &format!("SELECT count(*) FROM {table_name}"));
    let mut dumper =
        turso_core::index_method::fts::FtsBackingRowDumper::new(conn, MAIN_DB_ID, index_name)
            .unwrap();
    run(db, || dumper.step()).unwrap();
    let rows = std::mem::take(&mut dumper.rows);
    drop(dumper);
    conn.execute("ROLLBACK").unwrap();
    rows.into_iter()
        .map(|(path, _, _, _)| path)
        .filter(|path| path.starts_with("fts2/tomb/"))
        .collect()
}

fn sparse_vector(v: &str) -> Value {
    let vector = vector::operations::text::vector_from_text(VectorType::Float32Sparse, v).unwrap();
    vector::operations::serialize::vector_serialize(vector).expect(turso_core::alloc::ALLOC_ERR_MSG)
}

// This raw-cursor test manually opens pager write transactions.
#[turso_macros::test(init_sql = "CREATE TABLE t(name, embedding)")]
fn test_vector_sparse_ivf_create_destroy(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    let schema_rows = || {
        limbo_exec_rows(&conn, "SELECT * FROM sqlite_master")
            .into_iter()
            .map(|x| match &x[1] {
                rusqlite::types::Value::Text(t) => t.clone(),
                _ => unreachable!(),
            })
            .collect::<Vec<String>>()
    };

    assert_eq!(schema_rows(), vec!["t"]);

    let index = VectorSparseInvertedIndexMethod;
    let attached = index
        .attach(
            &turso_sqlite::SqliteDialect,
            &IndexMethodConfiguration {
                table_name: "t".to_string(),
                index_name: "t_idx".to_string(),
                columns: vec![IndexColumn::new("embedding", 1, CollationSeq::BINARY)],
                parameters: HashMap::default(),
            },
        )
        .unwrap();

    conn.wal_insert_begin().unwrap();
    {
        let mut cursor = attached.init().unwrap();
        run(&tmp_db, || {
            cursor.create(&index_method_context(&conn, attached.as_ref()))
        })
        .unwrap();
    }
    conn.wal_insert_end(true).unwrap();
    assert_eq!(
        schema_rows(),
        vec!["t", "t_idx_inverted_index", "t_idx_stats"]
    );

    conn.wal_insert_begin().unwrap();
    {
        let mut cursor = attached.init().unwrap();
        run(&tmp_db, || {
            cursor.destroy(&index_method_context(&conn, attached.as_ref()))
        })
        .unwrap();
    }
    conn.wal_insert_end(true).unwrap();
    assert_eq!(schema_rows(), vec!["t"]);
}

#[turso_macros::test]
fn drop_table_frees_pages_of_backing_btree_index(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE example (name TEXT)").unwrap();
    conn.execute("CREATE INDEX example_idx ON example USING backing_btree (name)")
        .unwrap();
    conn.execute("DROP TABLE example").unwrap();

    let rows: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
    assert_eq!(rows, vec![("ok".to_string(),)]);
}

#[turso_macros::test]
fn create_backing_btree_index_stores_equal_values_once(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE example (name TEXT)").unwrap();
    conn.execute("INSERT INTO example VALUES ('b'), ('a'), ('b'), ('b')")
        .unwrap();
    conn.execute("CREATE INDEX example_idx ON example USING backing_btree (name)")
        .unwrap();

    let rows: Vec<(i64,)> =
        conn.exec_rows("SELECT rootpage FROM sqlite_schema WHERE name = 'example_idx'");
    let mut page = vec![0; 4096];
    assert!(conn
        .try_wal_watermark_read_page(rows[0].0 as u32, &mut page, None)
        .unwrap());
    let cell_count = u16::from_be_bytes([page[3], page[4]]);
    assert_eq!(cell_count, 2);
}

#[turso_macros::test]
fn drop_table_frees_pages_of_index_method_with_backing_btrees_on_the_same_table(
    tmp_db: TempDatabase,
) {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE vectors (id INTEGER PRIMARY KEY, embedding)")
        .unwrap();
    conn.execute("CREATE INDEX vectors_idx ON vectors USING toy_vector_sparse_ivf (embedding)")
        .unwrap();
    conn.execute("INSERT INTO vectors VALUES (1, vector32_sparse('[1,0,0]'))")
        .unwrap();
    conn.execute("DROP TABLE vectors").unwrap();

    let rows: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
    assert_eq!(rows, vec![("ok".to_string(),)]);
    let rows: Vec<(String,)> = conn.exec_rows("SELECT name FROM sqlite_schema");
    assert_eq!(rows, Vec::<(String,)>::new());
}

#[turso_macros::test]
fn drop_table_with_foreign_keys_on_destroys_fts_index_of_referenced_table(tmp_db: TempDatabase) {
    // GIVEN a table with an FTS index that a CASCADE key references
    let conn = tmp_db.connect_limbo();
    conn.execute("PRAGMA foreign_keys = ON").unwrap();
    conn.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts (body)")
        .unwrap();
    conn.execute("CREATE TABLE notes (doc_id REFERENCES docs(id) ON DELETE CASCADE)")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES (1, 'hello world'), (2, 'foo bar')")
        .unwrap();
    conn.execute("INSERT INTO notes VALUES (1), (2)").unwrap();

    // WHEN DROP TABLE deletes its rows, then destroys the FTS index
    conn.execute("DROP TABLE docs").unwrap();

    // THEN the drop and the CASCADE succeed, and the database is consistent
    let rows: Vec<(String,)> = conn.exec_rows("SELECT name FROM sqlite_schema");
    assert_eq!(rows, vec![("notes".to_string(),)]);
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT count(*) FROM notes");
    assert_eq!(rows, vec![(0,)]);
    let rows: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
    assert_eq!(rows, vec![("ok".to_string(),)]);
}

#[turso_macros::test]
fn failed_drop_table_with_self_referencing_cascade_keeps_fts_index(tmp_db: TempDatabase) {
    // GIVEN an FTS-indexed table with a self-referencing CASCADE key, and a RESTRICT child of row 3
    let conn = tmp_db.connect_limbo();
    conn.execute("PRAGMA foreign_keys = ON").unwrap();
    conn.execute(
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT, par REFERENCES docs(id) ON DELETE CASCADE)",
    )
    .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts (body)")
        .unwrap();
    conn.execute("CREATE TABLE pins (doc_id REFERENCES docs(id) ON DELETE RESTRICT)")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES (1, 'alpha', NULL), (2, 'beta', 1), (3, 'gamma', NULL)")
        .unwrap();
    conn.execute("INSERT INTO pins VALUES (3)").unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO docs VALUES (4, 'delta', NULL)")
        .unwrap();

    // WHEN DROP TABLE in the transaction deletes row 1, the CASCADE deletes row 2, and row 3 fails
    let err = conn
        .execute("DROP TABLE docs")
        .expect_err("DROP TABLE must fail on the row that `pins` references");
    assert!(
        err.to_string().contains("FOREIGN KEY constraint failed"),
        "unexpected error: {err}"
    );

    // THEN the statement rollback restores rows 1 and 2 and their FTS entries, and keeps row 4
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT id FROM docs ORDER BY id");
    assert_eq!(rows, vec![(1,), (2,), (3,), (4,)]);
    for (word, id) in [("alpha", 1), ("beta", 2), ("delta", 4)] {
        let rows: Vec<(i64,)> = conn.exec_rows(&format!(
            "SELECT id FROM docs WHERE fts_match(body, '{word}')"
        ));
        assert_eq!(rows, vec![(id,)], "FTS entries for '{word}' before COMMIT");
    }
    conn.execute("COMMIT").unwrap();
    let rows: Vec<(i64,)> = conn.exec_rows("SELECT id FROM docs WHERE fts_match(body, 'beta')");
    assert_eq!(rows, vec![(2,)]);
    let rows: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
    assert_eq!(rows, vec![("ok".to_string(),)]);
}

#[turso_macros::test]
fn drop_table_frees_pages_of_index_method_with_backing_btrees_after_table_rename(
    tmp_db: TempDatabase,
) {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE vectors (id INTEGER PRIMARY KEY, embedding)")
        .unwrap();
    conn.execute("CREATE INDEX vectors_idx ON vectors USING toy_vector_sparse_ivf (embedding)")
        .unwrap();
    conn.execute("ALTER TABLE vectors RENAME TO renamed")
        .unwrap();
    conn.execute("DROP TABLE renamed").unwrap();

    let rows: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
    assert_eq!(rows, vec![("ok".to_string(),)]);
    let rows: Vec<(String,)> = conn.exec_rows("SELECT name FROM sqlite_schema");
    assert_eq!(rows, Vec::<(String,)>::new());
}

// This raw-cursor test manually opens pager write transactions.
#[turso_macros::test(init_sql = "CREATE TABLE t(name, embedding)")]
fn test_vector_sparse_ivf_insert_query(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    let index = VectorSparseInvertedIndexMethod;
    let attached = index
        .attach(
            &turso_sqlite::SqliteDialect,
            &IndexMethodConfiguration {
                table_name: "t".to_string(),
                index_name: "t_idx".to_string(),
                columns: vec![IndexColumn::new("embedding", 1, CollationSeq::BINARY)],
                parameters: HashMap::default(),
            },
        )
        .unwrap();

    conn.wal_insert_begin().unwrap();
    {
        let mut cursor = attached.init().unwrap();
        run(&tmp_db, || {
            cursor.create(&index_method_context(&conn, attached.as_ref()))
        })
        .unwrap();
    }
    conn.wal_insert_end(true).unwrap();

    for (i, vector_str) in [
        "[0, 0, 0, 1]",
        "[0, 0, 1, 0]",
        "[0, 1, 0, 0]",
        "[1, 0, 0, 0]",
    ]
    .iter()
    .enumerate()
    {
        let mut cursor = attached.init().unwrap();
        run(&tmp_db, || {
            cursor.open_write(&index_method_context(&conn, attached.as_ref()))
        })
        .unwrap();

        let values = [
            Register::Value(sparse_vector(vector_str)),
            Register::Value(Value::from_i64((i + 1) as i64)),
        ];
        run(&tmp_db, || cursor.insert(&values)).unwrap();
        conn.execute(format!(
            "INSERT INTO t VALUES ('{i}', vector32_sparse('{vector_str}'))"
        ))
        .unwrap();
    }
    for (vector, results) in [
        ("[0, 0, 0, 1]", &[(1, 0.0)][..]),
        ("[0, 0, 1, 0]", &[(2, 0.0)][..]),
        ("[0, 1, 0, 0]", &[(3, 0.0)][..]),
        ("[1, 0, 0, 0]", &[(4, 0.0)][..]),
        ("[1, 0, 0, 1]", &[(1, 0.5), (4, 0.5)][..]),
        (
            "[1, 1, 1, 1]",
            &[(1, 0.75), (2, 0.75), (3, 0.75), (4, 0.75)][..],
        ),
    ] {
        let mut cursor = attached.init().unwrap();
        run(&tmp_db, || {
            cursor.open_read(&index_method_context(&conn, attached.as_ref()))
        })
        .unwrap();

        let values = [
            Register::Value(Value::from_i64(0)),
            Register::Value(sparse_vector(vector)),
            Register::Value(Value::from_i64(5)),
        ];
        assert!(run(&tmp_db, || cursor.query_start(&values)).unwrap());

        for (i, (rowid, dist)) in results.iter().enumerate() {
            assert_eq!(
                *rowid,
                run(&tmp_db, || cursor.query_rowid()).unwrap().unwrap()
            );
            assert_eq!(
                *dist,
                run(&tmp_db, || cursor.query_column(0)).unwrap().as_float()
            );
            assert_eq!(
                i + 1 < results.len(),
                run(&tmp_db, || cursor.query_next()).unwrap()
            );
        }
    }
}

// This raw-cursor test manually opens pager write transactions.
#[turso_macros::test(init_sql = "CREATE TABLE t(name, embedding)")]
fn test_vector_sparse_ivf_update(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    let index = VectorSparseInvertedIndexMethod;
    let attached = index
        .attach(
            &turso_sqlite::SqliteDialect,
            &IndexMethodConfiguration {
                table_name: "t".to_string(),
                index_name: "t_idx".to_string(),
                columns: vec![IndexColumn::new("embedding", 1, CollationSeq::BINARY)],
                parameters: HashMap::default(),
            },
        )
        .unwrap();

    conn.wal_insert_begin().unwrap();
    {
        let mut cursor = attached.init().unwrap();
        run(&tmp_db, || {
            cursor.create(&index_method_context(&conn, attached.as_ref()))
        })
        .unwrap();
    }
    conn.wal_insert_end(true).unwrap();

    let mut writer = attached.init().unwrap();
    run(&tmp_db, || {
        writer.open_write(&index_method_context(&conn, attached.as_ref()))
    })
    .unwrap();

    let v0_str = "[0, 1, 0, 0]";
    let v1_str = "[1, 0, 0, 1]";
    let q = sparse_vector("[1, 0, 0, 1]");
    let v0 = sparse_vector(v0_str);
    let v1 = sparse_vector(v1_str);
    let insert0_values = [
        Register::Value(v0.clone()),
        Register::Value(Value::from_i64(1)),
    ];
    let insert1_values = [
        Register::Value(v1.clone()),
        Register::Value(Value::from_i64(1)),
    ];
    let query_values = [
        Register::Value(Value::from_i64(0)),
        Register::Value(q.clone()),
        Register::Value(Value::from_i64(1)),
    ];
    run(&tmp_db, || writer.insert(&insert0_values)).unwrap();
    conn.execute(format!(
        "INSERT INTO t VALUES ('test', vector32_sparse('{v0_str}'))"
    ))
    .unwrap();

    let mut reader = attached.init().unwrap();
    run(&tmp_db, || {
        reader.open_read(&index_method_context(&conn, attached.as_ref()))
    })
    .unwrap();
    assert!(!run(&tmp_db, || reader.query_start(&query_values)).unwrap());

    conn.execute(format!(
        "UPDATE t SET embedding = vector32_sparse('{v1_str}') WHERE rowid = 1"
    ))
    .unwrap();
    run(&tmp_db, || writer.delete(&insert0_values)).unwrap();
    run(&tmp_db, || writer.insert(&insert1_values)).unwrap();

    let mut reader = attached.init().unwrap();
    run(&tmp_db, || {
        reader.open_read(&index_method_context(&conn, attached.as_ref()))
    })
    .unwrap();
    assert!(run(&tmp_db, || reader.query_start(&query_values)).unwrap());
    assert_eq!(1, run(&tmp_db, || reader.query_rowid()).unwrap().unwrap());
    assert_eq!(
        0.0,
        run(&tmp_db, || reader.query_column(0)).unwrap().as_float()
    );
    assert!(!run(&tmp_db, || reader.query_next()).unwrap());
}

#[turso_macros::test(mvcc)]
fn test_vector_sparse_ivf_mvcc_sql(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE vectors(id INTEGER PRIMARY KEY, embedding)")
        .unwrap();
    conn.execute("CREATE INDEX vectors_idx ON vectors USING toy_vector_sparse_ivf (embedding)")
        .unwrap();
    conn.execute(
        "INSERT INTO vectors VALUES \
         (1, vector32_sparse('[1, 0, 0]')), \
         (2, vector32_sparse('[0, 1, 0]'))",
    )
    .unwrap();

    let nearest = |vector: &str| {
        limbo_exec_rows(
            &conn,
            &format!(
                "SELECT id FROM vectors \
                 ORDER BY vector_distance_jaccard(embedding, vector32_sparse('{vector}')) \
                 LIMIT 1"
            ),
        )
    };
    assert_eq!(
        nearest("[1, 0, 0]"),
        vec![vec![rusqlite::types::Value::Integer(1)]]
    );

    conn.execute("BEGIN").unwrap();
    conn.execute("UPDATE vectors SET embedding = vector32_sparse('[0, 0, 1]') WHERE id = 1")
        .unwrap();
    assert_eq!(
        nearest("[0, 0, 1]"),
        vec![vec![rusqlite::types::Value::Integer(1)]]
    );
    conn.execute("ROLLBACK").unwrap();
    assert_eq!(
        nearest("[1, 0, 0]"),
        vec![vec![rusqlite::types::Value::Integer(1)]]
    );

    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    assert_eq!(
        nearest("[0, 1, 0]"),
        vec![vec![rusqlite::types::Value::Integer(2)]]
    );
}

#[turso_macros::test]
fn vector_index_rejected_update_rollback(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE v(id INTEGER PRIMARY KEY, e)")
        .unwrap();
    conn.execute("CREATE INDEX vi ON v USING toy_vector_sparse_ivf (e)")
        .unwrap();
    conn.execute("INSERT INTO v VALUES(1, vector32_sparse('[1,0,0]'))")
        .unwrap();

    let mut integrity_results = Vec::new();
    for explicit_transaction in [false, true] {
        if explicit_transaction {
            conn.execute("BEGIN").unwrap();
        }
        let error = conn.execute("UPDATE v SET e='zz' WHERE id=1").unwrap_err();
        assert!(error
            .to_string()
            .contains("first value must be sparse vector"));
        assert_eq!(conn.get_auto_commit(), !explicit_transaction);
        assert_eq!(
            limbo_exec_rows(&conn, "SELECT id, vector_extract(e) FROM v"),
            vec![row![1, "[1,0,0]"]]
        );
        integrity_results.push(limbo_exec_rows(&conn, "PRAGMA integrity_check"));
        assert_eq!(
            limbo_exec_rows(
                &conn,
                "SELECT id FROM v ORDER BY vector_distance_jaccard(e, vector32_sparse('[1,0,0]')) LIMIT 1"
            ),
            vec![row![1]]
        );
        if explicit_transaction {
            conn.execute("COMMIT").unwrap();
        }
    }
    assert_eq!(integrity_results, vec![vec![row!["ok"]]; 2]);
}

#[turso_macros::test]
fn vector_index_refuses_a_vector_whose_components_sum_to_nan(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE v(id INTEGER PRIMARY KEY, e)")
        .unwrap();
    conn.execute("CREATE INDEX vi ON v USING toy_vector_sparse_ivf (e)")
        .unwrap();
    let rows = limbo_exec_rows(&conn, "SELECT hex(vector32_sparse('[1,2,0]'))");
    let rusqlite::types::Value::Text(finite) = &rows[0][0] else {
        panic!("hex() returns text");
    };
    let insert = |id: i64, components: [f32; 2]| {
        let bits: String = components
            .iter()
            .flat_map(|component| component.to_le_bytes())
            .map(|byte| format!("{byte:02X}"))
            .collect();
        conn.execute(format!(
            "INSERT INTO v VALUES({id}, x'{bits}{}')",
            &finite[16..]
        ))
    };
    for components in [[f32::NAN, 2.0], [f32::INFINITY, f32::NEG_INFINITY]] {
        let error = insert(1, components).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("the sum of the components is NaN"),
            "{error}"
        );
    }
    insert(1, [f32::INFINITY, 2.0]).unwrap();
    insert(2, [1.0, 2.0]).unwrap();
    assert_eq!(
        limbo_exec_rows(&conn, "PRAGMA integrity_check"),
        vec![row!["ok"]]
    );
}

#[turso_macros::test]
fn vector_argument_dependencies_own_row(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    for sql in [
        "CREATE TABLE vectors(id INTEGER PRIMARY KEY, embedding, query)",
        "CREATE INDEX vx ON vectors USING toy_vector_sparse_ivf(embedding)",
        "INSERT INTO vectors VALUES
         (1, vector32_sparse('[1,0,0]'), vector32_sparse('[0,1,0]')),
         (2, vector32_sparse('[0,1,0]'), vector32_sparse('[0,1,0]')),
         (3, vector32_sparse('[1,1,0]'), vector32_sparse('[1,0,0]'))",
    ] {
        conn.execute(sql).unwrap();
    }
    let query = "SELECT id FROM vectors ORDER BY vector_distance_jaccard(embedding, query) LIMIT 2";
    assert_eq!(limbo_exec_rows(&conn, query), vec![row![2], row![3]]);
    let plan = limbo_exec_rows(&conn, &format!("EXPLAIN QUERY PLAN {query}"));
    assert_that!(plan).has_no_step_containing("INDEX METHOD");
}

// This differential harness disables automatic WAL actions on both databases.
#[turso_macros::test]
fn test_vector_sparse_ivf_fuzz(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();

    let opts = tmp_db.db_opts;
    let flags = tmp_db.db_flags;

    const DIMS: usize = 40;
    const MOD: u32 = 5;

    let (mut rng, _) = rng_from_time_or_env();
    let mut operation = 0;
    for delta in [0.0, 0.01, 0.05, 0.1, 0.5] {
        let seed = rng.next_u64();
        tracing::info!("======== seed: {} ========", seed);

        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let builder = TempDatabase::builder()
            .with_opts(opts)
            .with_flags(flags)
            .with_init_sql("CREATE TABLE t(key TEXT PRIMARY KEY, embedding)");
        let simple_db = builder.clone().build();
        let index_db = builder.build();
        tracing::info!(
            "simple_db: {:?}, index_db: {:?}",
            simple_db.path,
            index_db.path,
        );
        let simple_conn = simple_db.connect_limbo();
        let index_conn = index_db.connect_limbo();
        simple_conn.wal_auto_actions_disable();
        index_conn.wal_auto_actions_disable();
        index_conn
            .execute(format!("CREATE INDEX t_idx ON t USING toy_vector_sparse_ivf (embedding) WITH (delta = {delta})"))
            .unwrap();

        let vector = |rng: &mut ChaCha8Rng| {
            let mut values = Vec::with_capacity(DIMS);
            for _ in 0..DIMS {
                if rng.next_u32() % MOD == 0 {
                    values.push((rng.next_u32() as f32 / (u32::MAX as f32)).to_string());
                } else {
                    values.push("0".to_string())
                }
            }
            format!("[{}]", values.join(", "))
        };

        let mut keys = Vec::new();
        for _ in 0..200 {
            let choice = rng.next_u32() % 4;
            operation += 1;
            if choice == 0 {
                let key = rng.next_u64().to_string();
                let v = vector(&mut rng);
                let sql = format!("INSERT INTO t VALUES ('{key}', vector32_sparse('{v}'))");
                tracing::info!("({}) {}", operation, sql);
                simple_conn.execute(&sql).unwrap();
                index_conn.execute(sql).unwrap();
                keys.push(key);
            } else if choice == 1 && !keys.is_empty() {
                let idx = rng.next_u32() as usize % keys.len();
                let key = &keys[idx];
                let v = vector(&mut rng);
                let sql =
                    format!("UPDATE t SET embedding = vector32_sparse('{v}') WHERE key = '{key}'",);
                tracing::info!("({}) {}", operation, sql);
                simple_conn.execute(&sql).unwrap();
                index_conn.execute(&sql).unwrap();
            } else if choice == 2 && !keys.is_empty() {
                let idx = rng.next_u32() as usize % keys.len();
                let key = &keys[idx];
                let sql = format!("DELETE FROM t WHERE key = '{key}'");
                tracing::info!("({}) {}", operation, sql);
                simple_conn.execute(&sql).unwrap();
                index_conn.execute(&sql).unwrap();
                keys.remove(idx);
            } else {
                let v = vector(&mut rng);
                let k = rng.next_u32() % 20 + 1;
                let sql = format!(
                    "SELECT key, vector_distance_jaccard(embedding, vector32_sparse('{v}')) as d FROM t ORDER BY d LIMIT {k}"
                );
                tracing::info!("({}) {}", operation, sql);
                let simple_rows = limbo_exec_rows(&simple_conn, &sql);
                let index_rows = limbo_exec_rows(&index_conn, &sql);
                tracing::info!("simple: {:?}, index_rows: {:?}", simple_rows, index_rows);
                assert!(index_rows.len() <= simple_rows.len());
                for (a, b) in index_rows.iter().zip(simple_rows.iter()) {
                    if delta == 0.0 {
                        assert_eq!(a, b);
                    } else {
                        match (&a[1], &b[1]) {
                            (rusqlite::types::Value::Real(a), rusqlite::types::Value::Real(b)) => {
                                assert!(
                                    *a >= *b || (*a - *b).abs() < 1e-5,
                                    "a={}, b={}, delta={}",
                                    *a,
                                    *b,
                                    delta
                                );
                                assert!(
                                    *a - delta <= *b || (*a - delta - *b).abs() < 1e-5,
                                    "a={}, b={}, delta={}",
                                    *a,
                                    *b,
                                    delta
                                );
                            }
                            _ => panic!("unexpected column values"),
                        }
                    }
                }
                for row in simple_rows.iter().skip(index_rows.len()) {
                    match row[1] {
                        rusqlite::types::Value::Real(r) => assert!((1.0 - r) < 1e-5),
                        _ => panic!("unexpected simple row value"),
                    }
                }
            }
        }
    }
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test(init_sql = "CREATE TABLE docs(id INTEGER PRIMARY KEY, title TEXT, body TEXT)")]
fn test_fts_create_destroy(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    let schema_rows = || {
        limbo_exec_rows(
            &conn,
            "SELECT name FROM sqlite_master WHERE type='table' OR type='index'",
        )
        .into_iter()
        .map(|x| match &x[0] {
            rusqlite::types::Value::Text(t) => t.clone(),
            _ => unreachable!(),
        })
        .collect::<Vec<String>>()
    };

    // Initially just the docs table
    assert_eq!(schema_rows(), vec!["docs"]);

    let index = FtsIndexMethod;
    let attached = index
        .attach(
            &turso_sqlite::SqliteDialect,
            &IndexMethodConfiguration {
                table_name: "docs".to_string(),
                index_name: "fts_docs".to_string(),
                columns: vec![
                    IndexColumn::new("title", 1, CollationSeq::BINARY),
                    IndexColumn::new("body", 2, CollationSeq::BINARY),
                ],
                parameters: HashMap::default(),
            },
        )
        .unwrap();

    conn.wal_insert_begin().unwrap();
    {
        let mut cursor = attached.init().unwrap();
        run(&tmp_db, || {
            cursor.create(&index_method_context(&conn, attached.as_ref()))
        })
        .unwrap();
    }
    conn.wal_insert_end(true).unwrap();

    // After create, should have docs table plus FTS internal tables
    let tables = schema_rows();
    assert!(tables.contains(&"docs".to_string()));
    // FTS creates internal directory table for Tantivy storage
    assert!(tables.iter().any(|t| t.contains("fts_dir")));

    conn.wal_insert_begin().unwrap();
    {
        let mut cursor = attached.init().unwrap();
        run(&tmp_db, || {
            cursor.destroy(&index_method_context(&conn, attached.as_ref()))
        })
        .unwrap();
    }
    conn.wal_insert_end(true).unwrap();

    // After destroy, internal FTS directory tables should be removed
    let tables_after = schema_rows();
    assert!(tables_after.contains(&"docs".to_string()));
    assert!(!tables_after.iter().any(|t| t.contains("fts_dir")));
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test(init_sql = "CREATE TABLE docs(id INTEGER PRIMARY KEY, title TEXT, body TEXT)")]
fn test_fts_insert_query(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    let index = FtsIndexMethod;
    let attached = index
        .attach(
            &turso_sqlite::SqliteDialect,
            &IndexMethodConfiguration {
                table_name: "docs".to_string(),
                index_name: "fts_docs".to_string(),
                columns: vec![
                    IndexColumn::new("title", 1, CollationSeq::BINARY),
                    IndexColumn::new("body", 2, CollationSeq::BINARY),
                ],
                parameters: HashMap::default(),
            },
        )
        .unwrap();

    conn.wal_insert_begin().unwrap();
    {
        let mut cursor = attached.init().unwrap();
        run(&tmp_db, || {
            cursor.create(&index_method_context(&conn, attached.as_ref()))
        })
        .unwrap();
    }
    conn.wal_insert_end(true).unwrap();

    // Insert test documents
    let docs = [
        (
            1,
            "Introduction to Rust",
            "Rust is a systems programming language",
        ),
        (2, "Python Basics", "Python is great for beginners"),
        (
            3,
            "Advanced Rust",
            "Rust has powerful features like ownership",
        ),
        (
            4,
            "Database Systems",
            "Databases store and retrieve data efficiently",
        ),
    ];

    for (id, title, body) in docs {
        let mut cursor = attached.init().unwrap();
        run(&tmp_db, || {
            cursor.open_write(&index_method_context(&conn, attached.as_ref()))
        })
        .unwrap();

        let values = [
            Register::Value(Value::Text(turso_core::types::Text::from(title))),
            Register::Value(Value::Text(turso_core::types::Text::from(body))),
            Register::Value(Value::from_i64(id)),
        ];
        run(&tmp_db, || cursor.insert(&values)).unwrap();
        // Flush FTS data before executing SQL (which auto-commits the transaction)
        // This mimics the VDBE's explicit statement-finalization phase.
        run(&tmp_db, || {
            cursor.stage_statement_commit(&index_method_context(&conn, attached.as_ref()))
        })
        .unwrap();
        conn.execute(format!(
            "INSERT INTO docs VALUES ({id}, '{title}', '{body}')"
        ))
        .unwrap();
    }

    // Query for "Rust" - should match docs 1 and 3
    {
        let mut cursor = attached.init().unwrap();
        run(&tmp_db, || {
            cursor.open_read(&index_method_context(&conn, attached.as_ref()))
        })
        .unwrap();

        // Pattern 0 = fts_score pattern with ORDER BY DESC LIMIT
        let values = [
            Register::Value(Value::from_i64(0)), // pattern index
            Register::Value(Value::Text(turso_core::types::Text::from("Rust"))),
            Register::Value(Value::from_i64(10)), // limit
            Register::Value(Value::Text(turso_core::types::Text::from("0,1"))),
        ];
        assert!(run(&tmp_db, || cursor.query_start(&values)).unwrap());

        // Collect results
        let mut results = Vec::new();
        loop {
            let rowid = run(&tmp_db, || cursor.query_rowid()).unwrap().unwrap();
            let score = run(&tmp_db, || cursor.query_column(0)).unwrap();
            if let Value::Numeric(Numeric::Float(s)) = score {
                results.push((rowid, f64::from(s)));
            }
            if !run(&tmp_db, || cursor.query_next()).unwrap() {
                break;
            }
        }

        // Should have 2 results for "Rust" (docs 1 and 3)
        assert_eq!(results.len(), 2);
        // Both rowids should be 1 or 3
        assert!(results.iter().all(|(r, _)| *r == 1 || *r == 3));
        // Scores should be positive
        assert!(results.iter().all(|(_, s)| *s > 0.0));
    }

    // Query for "Python" - should match doc 2
    {
        let mut cursor = attached.init().unwrap();
        run(&tmp_db, || {
            cursor.open_read(&index_method_context(&conn, attached.as_ref()))
        })
        .unwrap();

        let values = [
            Register::Value(Value::from_i64(0)),
            Register::Value(Value::Text(turso_core::types::Text::from("Python"))),
            Register::Value(Value::from_i64(10)),
            Register::Value(Value::Text(turso_core::types::Text::from("0,1"))),
        ];
        assert!(run(&tmp_db, || cursor.query_start(&values)).unwrap());

        let rowid = run(&tmp_db, || cursor.query_rowid()).unwrap().unwrap();
        assert_eq!(rowid, 2);
        assert!(!run(&tmp_db, || cursor.query_next()).unwrap());
    }
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_query_input_types(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE d(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX fx ON d USING fts(body)")
        .unwrap();
    conn.execute("INSERT INTO d VALUES (1, '42'), (2, NULL), (3, '7.5')")
        .unwrap();

    for (query, expected) in [("NULL", vec![]), ("42", vec![1]), ("7.5", vec![3])] {
        for suffix in ["", " LIMIT 10"] {
            let sql = format!("SELECT id FROM d WHERE fts_match(body, {query}){suffix}");
            let rows = limbo_exec_rows(&conn, &sql);
            assert_that!(rows)
                .named(&sql)
                .column(0)
                .contains_exactly(expected.iter().copied().map(Cell::from).collect::<Vec<_>>());
        }
    }
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_bound_query_input_types(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE d(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX fx ON d USING fts(body)")
        .unwrap();
    conn.execute("INSERT INTO d VALUES (1, '42'), (2, NULL), (3, '7.5')")
        .unwrap();

    for sql in [
        "SELECT id FROM d WHERE fts_match(body, ?1)",
        "SELECT id FROM d WHERE fts_match(body, ?1) LIMIT 10",
        "SELECT id, fts_score(body, ?1) AS score FROM d WHERE fts_match(body, ?1)",
        "SELECT id, fts_score(body, ?1) AS score FROM d WHERE fts_match(body, ?1) LIMIT 10",
        "SELECT id, fts_score(body, ?1) AS score FROM d WHERE fts_match(body, ?1) ORDER BY score DESC",
        "SELECT id, fts_score(body, ?1) AS score FROM d WHERE fts_match(body, ?1) ORDER BY score DESC LIMIT 10",
        "SELECT id, fts_score(body, ?1) AS score FROM d ORDER BY score DESC LIMIT 10",
    ] {
        let mut stmt = conn.prepare(sql).unwrap();
        for (query, expected) in [
            (Value::build_text("42"), vec![Value::from_i64(1)]),
            (Value::Null, vec![]),
            (Value::from_i64(42), vec![Value::from_i64(1)]),
            (Value::from_f64(7.5), vec![Value::from_i64(3)]),
            (Value::from_blob(b"42".to_vec()), vec![Value::from_i64(1)]),
            (Value::Null, vec![]),
        ] {
            stmt.reset().unwrap();
            stmt.bind_at(1.try_into().unwrap(), query.clone()).unwrap();
            let mut ids = Vec::new();
            stmt.run_with_row_callback(|row| {
                ids.push(row.get_value(0).clone());
                if row.len() > 1 {
                    assert!(row.get_value(1).as_float() > 0.0);
                }
                Ok(())
            })
            .unwrap();
            assert_eq!(ids, expected, "{sql}, query={query:?}");
        }
    }
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_sql_queries(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    // Create table and FTS index via SQL
    conn.execute("CREATE TABLE articles(id INTEGER PRIMARY KEY, title TEXT, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX fts_articles ON articles USING fts (title, body)")
        .unwrap();

    // Insert test data
    conn.execute("INSERT INTO articles VALUES (1, 'Database Performance', 'Optimizing database queries is important for performance')")
        .unwrap();
    conn.execute("INSERT INTO articles VALUES (2, 'Web Development', 'Modern web applications use JavaScript and APIs')")
        .unwrap();
    conn.execute("INSERT INTO articles VALUES (3, 'Database Design', 'Good database design leads to better performance')")
        .unwrap();
    conn.execute("INSERT INTO articles VALUES (4, 'API Development', 'RESTful APIs are common in web services')")
        .unwrap();

    // Test fts_score with fts_match query (FTS index requires fts_match in WHERE to be used)
    let rows = limbo_exec_rows(
        &conn,
        "SELECT fts_score(title, body, 'database') as score, id, title FROM articles WHERE fts_match(title, body, 'database') ORDER BY score DESC LIMIT 10",
    );
    assert_that!(rows)
        .named("ids matching 'database'")
        .column(1)
        .contains_exactly_in_any_order([Cell::from(1), Cell::from(3)]);

    // Test fts_match in WHERE clause with fts_score (combined pattern)
    // 'web' appears in doc 2 ("Web Development") and doc 4 ("web services")
    let rows = limbo_exec_rows(
        &conn,
        "SELECT fts_score(title, body, 'web') as score, id, title FROM articles WHERE fts_match(title, body, 'web')",
    );
    assert_that!(rows)
        .named("ids matching 'web'")
        .column(1)
        .contains_exactly_in_any_order([Cell::from(2), Cell::from(4)]);
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_order_by_and_limit(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    // Create table and FTS index
    conn.execute("CREATE TABLE notes(id INTEGER PRIMARY KEY, title TEXT, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX fts_notes ON notes USING fts (title, body)")
        .unwrap();

    // Insert multiple documents with the search term appearing different number of times
    conn.execute("INSERT INTO notes VALUES (1, 'test', 'This is a test document')")
        .unwrap();
    conn.execute("INSERT INTO notes VALUES (2, 'test test', 'test test test')")
        .unwrap();
    conn.execute("INSERT INTO notes VALUES (3, 'another', 'Another document without the keyword')")
        .unwrap();
    conn.execute("INSERT INTO notes VALUES (4, 'test again', 'The test word appears in test')")
        .unwrap();

    // Test ORDER BY score DESC LIMIT
    let rows = limbo_exec_rows(
        &conn,
        "SELECT fts_score(title, body, 'test') as score, id FROM notes WHERE fts_match(title, body, 'test') ORDER BY score DESC LIMIT 2",
    );
    assert_that!(rows)
        .has_length(2)
        .column(0)
        .satisfies_with_message(REAL_SCORES_NEVER_INCREASE, |scores| {
            scores_never_increase(scores)
        });

    // Test without LIMIT - should return all matches
    let rows = limbo_exec_rows(
        &conn,
        "SELECT fts_score(title, body, 'test') as score, id FROM notes WHERE fts_match(title, body, 'test') ORDER BY score DESC",
    );
    assert_that!(rows)
        .has_length(3) // Posts 1, 2, and 4 contain "test"
        .column(0)
        .satisfies_with_message(REAL_SCORES_NEVER_INCREASE, |scores| {
            scores_never_increase(scores)
        });
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_match_with_order_by_column_and_limit(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT, created_at INTEGER)")
        .unwrap();
    conn.execute("CREATE INDEX fts_notes ON notes USING fts (body)")
        .unwrap();
    conn.execute(
        "INSERT INTO notes VALUES
            (1, 'use the cache for lookups', 500),
            (2, 'invalidate the cache after sync', 900),
            (3, 'keep the cache bounded', 100),
            (4, 'prefer streaming over buffering', 1000),
            (5, 'warm the cache on startup', 700),
            (6, 'cache eviction is lru', 300),
            (7, 'never cache read errors', 800)",
    )
    .unwrap();

    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM notes WHERE fts_match(body, 'cache') ORDER BY created_at DESC LIMIT 2",
    );
    assert_that!(rows)
        .column(0)
        .contains_exactly([Cell::from(2), Cell::from(7)]);

    let rows = limbo_exec_rows(
        &conn,
        "SELECT id, fts_score(body, 'cache') AS score FROM notes WHERE fts_match(body, 'cache') ORDER BY created_at LIMIT 1",
    );
    assert_that!(rows)
        .column(0)
        .single_element()
        .is_equal_to(Cell::from(3));
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_limit_zero_and_negative(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE articles(id INTEGER PRIMARY KEY, title TEXT, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX fts_articles ON articles USING fts (title, body)")
        .unwrap();

    conn.execute("INSERT INTO articles VALUES (1, 'hello world', 'this is a test')")
        .unwrap();
    conn.execute("INSERT INTO articles VALUES (2, 'another', 'hello again')")
        .unwrap();
    conn.execute("INSERT INTO articles VALUES (3, 'no match', 'something else')")
        .unwrap();

    let rows = limbo_exec_rows(
        &conn,
        "SELECT fts_score(title, body, 'hello') as score FROM articles ORDER BY score DESC LIMIT 0",
    );
    assert!(rows.is_empty());

    let rows = limbo_exec_rows(
        &conn,
        "SELECT fts_score(title, body, 'hello') as score FROM articles ORDER BY score DESC LIMIT -1",
    );
    assert_eq!(rows.len(), 2);

    let rows = limbo_exec_rows(
        &conn,
        "SELECT fts_score(title, body, 'hello') as score FROM articles WHERE fts_match(title, body, 'hello') ORDER BY score DESC",
    );
    assert_eq!(rows.len(), 2);
}

/// Test FTS function recognition mode - queries that don't match predefined patterns
/// but are optimized via fts_match/fts_score function detection.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_function_recognition(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    // Create table with extra columns to ensure queries don't match simple patterns
    conn.execute(
        "CREATE TABLE articles(id INTEGER PRIMARY KEY, author TEXT, category TEXT, title TEXT, body TEXT, views INTEGER)",
    )
    .unwrap();
    conn.execute("CREATE INDEX fts_articles ON articles USING fts (title, body)")
        .unwrap();

    // Insert test data
    conn.execute(
        "INSERT INTO articles VALUES (1, 'Alice', 'tech', 'Rust Programming Guide', 'Learn Rust from scratch', 100)",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO articles VALUES (2, 'Bob', 'tech', 'Python Basics', 'Introduction to Python', 200)",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO articles VALUES (3, 'Alice', 'science', 'Rust in Nature', 'Oxidation and rust formation', 50)",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO articles VALUES (4, 'Charlie', 'tech', 'Advanced Rust Patterns', 'Rust ownership and lifetimes', 300)",
    )
    .unwrap();

    // Test 1: Query with many extra SELECT columns (doesn't match patterns)
    // This exercises function recognition: pattern expects only fts_score() as score
    // but we SELECT multiple additional columns
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id, author, title, category, views, fts_score(title, body, 'Rust') as score FROM articles WHERE fts_match(title, body, 'Rust')",
    );
    assert_that!(rows)
        .named("ids matching 'Rust'")
        .column(0)
        .contains_exactly_in_any_order([Cell::from(1), Cell::from(3), Cell::from(4)]);

    // Test 2: Query with extra WHERE and multiple columns
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id, title, views FROM articles WHERE fts_match(title, body, 'Rust') AND author = 'Alice'",
    );
    assert_that!(rows)
        .named("ids by Alice matching 'Rust'")
        .column(0)
        .contains_exactly_in_any_order([Cell::from(1), Cell::from(3)]);

    // Test 3: Complex query with score, extra columns, WHERE, and ORDER BY
    let rows = limbo_exec_rows(
        &conn,
        "SELECT fts_score(title, body, 'Rust') as score, id, title, author FROM articles WHERE fts_match(title, body, 'Rust') AND category = 'tech' ORDER BY score DESC",
    );
    assert_that!(rows)
        .has_length(2) // Posts 1 and 4 are tech posts about Rust
        .column(0)
        .satisfies_with_message(REAL_SCORES_NEVER_INCREASE, |scores| {
            scores_never_increase(scores)
        });

    // Test 4: Query with only fts_match (no fts_score) and extra columns
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id, author, views FROM articles WHERE fts_match(title, body, 'Python')",
    );
    assert_that!(rows)
        .column(0)
        .single_element()
        .is_equal_to(Cell::from(2));
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
const REAL_SCORES_NEVER_INCREASE: &str = "hold real scores that never increase";

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
fn scores_never_increase(scores: &[rusqlite::types::Value]) -> bool {
    scores.windows(2).all(|pair| match (&pair[0], &pair[1]) {
        (rusqlite::types::Value::Real(before), rusqlite::types::Value::Real(after)) => {
            before >= after
        }
        _ => false,
    })
}

/// Test query patterns that wouldn't work with pattern-based matching
/// but should work with function recognition.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_flexible_query_patterns(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute(
        "CREATE TABLE docs(id INTEGER PRIMARY KEY, author TEXT, category TEXT, title TEXT, body TEXT, created_at INTEGER)",
    )
    .unwrap();
    conn.execute("CREATE INDEX fts_docs ON docs USING fts (title, body)")
        .unwrap();

    // Insert test data
    conn.execute("INSERT INTO docs VALUES (1, 'Alice', 'tech', 'Rust Guide', 'Learn Rust programming', 1000)")
        .unwrap();
    conn.execute(
        "INSERT INTO docs VALUES (2, 'Bob', 'tech', 'Python Guide', 'Learn Python basics', 2000)",
    )
    .unwrap();
    conn.execute("INSERT INTO docs VALUES (3, 'Alice', 'science', 'Rust Chemistry', 'Rust and oxidation', 3000)")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES (4, 'Charlie', 'tech', 'Advanced Rust', 'Rust patterns and idioms', 4000)")
        .unwrap();
    conn.execute(
        "INSERT INTO docs VALUES (5, 'Alice', 'tech', 'More Rust', 'Even more Rust content', 5000)",
    )
    .unwrap();

    // Test 1: SELECT specific columns (not * or just score) - wouldn't match patterns
    // Patterns expect SELECT * or SELECT fts_score(...) as score
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id, title FROM docs WHERE fts_match(title, body, 'Rust')",
    );
    assert_eq!(rows.len(), 4); // Posts 1, 3, 4, 5

    // Test 2: ORDER BY non-score column ASC - patterns only support ORDER BY score DESC
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id, title FROM docs WHERE fts_match(title, body, 'Rust') ORDER BY id ASC",
    );
    assert_that!(rows)
        .named("ids read in ascending order")
        .column(0)
        .contains_exactly([Cell::from(1), Cell::from(3), Cell::from(4), Cell::from(5)]);

    // Test 3: ORDER BY non-score column DESC - wouldn't match patterns
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id, created_at FROM docs WHERE fts_match(title, body, 'Rust') ORDER BY created_at DESC",
    );
    assert_that!(rows)
        .named("created_at read in descending order")
        .column(1)
        .contains_exactly([
            Cell::from(5000),
            Cell::from(4000),
            Cell::from(3000),
            Cell::from(1000),
        ]);

    // Test 4: Multiple WHERE conditions with different operators
    // Patterns don't have additional WHERE conditions
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM docs WHERE fts_match(title, body, 'Rust') AND created_at >= 3000 AND author = 'Alice'",
    );
    assert_that!(rows)
        .named("ids by Alice created at 3000 or later")
        .column(0)
        .contains_exactly_in_any_order([Cell::from(3), Cell::from(5)]);

    // Test 5: LIMIT with non-pattern SELECT columns
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id, author FROM docs WHERE fts_match(title, body, 'Rust') LIMIT 2",
    );
    assert_eq!(rows.len(), 2); // Should return exactly 2 rows

    // Test 6: Computed expressions in SELECT - patterns don't handle expressions
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id, author || ' wrote ' || title as description FROM docs WHERE fts_match(title, body, 'Python')",
    );
    assert_that!(rows)
        .single_element()
        .nth_element(1)
        .is_equal_to(Cell::from("Bob wrote Python Guide"));

    // Test 7: fts_score with extra columns and WHERE - wouldn't match combined patterns
    let rows = limbo_exec_rows(
        &conn,
        "SELECT fts_score(title, body, 'Rust') as score, id, author, category FROM docs WHERE fts_match(title, body, 'Rust') AND category = 'tech'",
    );
    // Should return tech posts about Rust: 1, 4, 5
    assert_that!(rows.clone())
        .named("ids of tech posts matching 'Rust'")
        .column(1)
        .contains_exactly_in_any_order([Cell::from(1), Cell::from(4), Cell::from(5)]);
    assert_that!(rows)
        .named("scores of tech posts matching 'Rust'")
        .column(0)
        .all_satisfy(|score| matches!(score, rusqlite::types::Value::Real(score) if *score > 0.0));

    // Test 8: Multiple SELECT expressions with score
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id * 10 as id_times_ten, fts_score(title, body, 'Rust') as score FROM docs WHERE fts_match(title, body, 'Rust')",
    );
    // Ids 1, 3, 4 and 5, each multiplied by 10.
    assert_that!(rows)
        .named("id * 10")
        .column(0)
        .contains_exactly_in_any_order([
            Cell::from(10),
            Cell::from(30),
            Cell::from(40),
            Cell::from(50),
        ]);
}

/// Test FTS with different tokenizer configurations via WITH clause
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_tokenizer_configuration(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    // Test 1: Default tokenizer (should work without WITH clause)
    conn.execute("CREATE TABLE docs_default(id INTEGER PRIMARY KEY, content TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX fts_default ON docs_default USING fts (content)")
        .unwrap();

    conn.execute("INSERT INTO docs_default VALUES (1, 'Hello World')")
        .unwrap();
    conn.execute("INSERT INTO docs_default VALUES (2, 'hello there')")
        .unwrap();

    // Default tokenizer lowercases, so "hello" should match both
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM docs_default WHERE fts_match(content, 'hello')",
    );
    assert_eq!(rows.len(), 2);

    // Test 2: Raw tokenizer (exact match only, no tokenization)
    conn.execute("CREATE TABLE docs_raw(id INTEGER PRIMARY KEY, tag TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX fts_raw ON docs_raw USING fts (tag) WITH (tokenizer = 'raw')")
        .unwrap();

    conn.execute("INSERT INTO docs_raw VALUES (1, 'user-123')")
        .unwrap();
    conn.execute("INSERT INTO docs_raw VALUES (2, 'user-456')")
        .unwrap();
    conn.execute("INSERT INTO docs_raw VALUES (3, 'admin-123')")
        .unwrap();

    // Raw tokenizer should only match exact string
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM docs_raw WHERE fts_match(tag, 'user-123')",
    );
    assert_that!(rows)
        .column(0)
        .single_element()
        .is_equal_to(Cell::from(1));

    // Partial match should NOT work with raw tokenizer
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM docs_raw WHERE fts_match(tag, 'user')",
    );
    assert_eq!(rows.len(), 0);

    // Test 3: Simple tokenizer (whitespace/punctuation split)
    conn.execute("CREATE TABLE docs_simple(id INTEGER PRIMARY KEY, content TEXT)")
        .unwrap();
    conn.execute(
        "CREATE INDEX fts_simple ON docs_simple USING fts (content) WITH (tokenizer = 'simple')",
    )
    .unwrap();

    conn.execute("INSERT INTO docs_simple VALUES (1, 'Hello World')")
        .unwrap();
    conn.execute("INSERT INTO docs_simple VALUES (2, 'HELLO there')")
        .unwrap();

    // Simple tokenizer does basic split but preserves case
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM docs_simple WHERE fts_match(content, 'Hello')",
    );
    // Simple tokenizer in Tantivy lowercases by default too
    assert!(!rows.is_empty());
}

/// Test that invalid tokenizer names are rejected
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_invalid_tokenizer_rejected(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, content TEXT)")
        .unwrap();

    // This should fail because 'invalid_tokenizer' is not a supported tokenizer
    let result = conn.execute(
        "CREATE INDEX fts_docs ON docs USING fts (content) WITH (tokenizer = 'invalid_tokenizer')",
    );
    assert!(result.is_err());
}

/// Test FTS with ngram tokenizer for substring matching
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_ngram_tokenizer(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE products(id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    conn.execute(
        "CREATE INDEX fts_products ON products USING fts (name) WITH (tokenizer = 'ngram')",
    )
    .unwrap();

    conn.execute("INSERT INTO products VALUES (1, 'iPhone 15 Pro')")
        .unwrap();
    conn.execute("INSERT INTO products VALUES (2, 'Samsung Galaxy')")
        .unwrap();
    conn.execute("INSERT INTO products VALUES (3, 'Google Pixel')")
        .unwrap();

    // Ngram tokenizer should allow partial matches
    // Search for "Pho" should match "iPhone"
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM products WHERE fts_match(name, 'Pho')",
    );
    // With ngram(2,3), "Pho" generates ngrams that should match ngrams in "iPhone"
    assert!(!rows.is_empty());

    // Ngram should also follow the default/simple tokenizer case-insensitive behavior
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM products WHERE fts_match(name, 'pho')",
    );
    assert_that!(rows)
        .column(0)
        .single_element()
        .is_equal_to(Cell::from(1));

    // Search for "Gal" should match "Galaxy"
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM products WHERE fts_match(name, 'Gal')",
    );
    assert!(!rows.is_empty());
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_en_stem_tokenizer_matches_other_forms_of_a_word(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("INSERT INTO notes VALUES (1, 'She runs daily'), (2, 'walking home')")
        .unwrap();
    conn.execute("CREATE INDEX notes_stem ON notes USING fts (body) WITH (tokenizer = 'en_stem')")
        .unwrap();

    for (query, expected_id) in [("running", 1), ("RUN", 1), ("walks", 2)] {
        let rows = limbo_exec_rows(
            &conn,
            &format!("SELECT id FROM notes WHERE fts_match(body, '{query}')"),
        );
        assert_that!(rows)
            .column(0)
            .single_element()
            .is_equal_to(Cell::from(expected_id));
    }
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_ru_stem_tokenizer_matches_russian_word_forms(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute(
        "INSERT INTO notes VALUES \
         (1, 'Красивая машина'), (2, 'Пользуюсь машинами'), (3, 'Гуляю по парку')",
    )
    .unwrap();
    conn.execute(
        "CREATE INDEX notes_ru_stem ON notes USING fts (body) WITH (tokenizer = 'ru_stem')",
    )
    .unwrap();

    for query in ["машиной", "МАШИНАМИ"] {
        let rows = limbo_exec_rows(
            &conn,
            &format!("SELECT id FROM notes WHERE fts_match(body, '{query}') ORDER BY id"),
        );
        assert_that!(rows)
            .column(0)
            .contains_exactly([Cell::from(1), Cell::from(2)]);
    }

    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM notes WHERE fts_match(body, 'корабль') ORDER BY id",
    );
    assert!(rows.is_empty(), "unrelated Russian terms must not match");

    conn.execute(
        "INSERT INTO notes VALUES \
         (5, 'ёлки'), (6, 'елки'), (7, 'ёлка'), (8, 'ёлкой'), \
         (9, 'самолёт'), (10, 'самолет')",
    )
    .unwrap();
    for query in ["ёлки", "елки", "ёлка", "ёлкой", "ЁЛКИ", "ЕЛКИ"] {
        let rows = limbo_exec_rows(
            &conn,
            &format!("SELECT id FROM notes WHERE fts_match(body, '{query}') ORDER BY id"),
        );
        assert_that!(rows).column(0).contains_exactly([
            Cell::from(5),
            Cell::from(6),
            Cell::from(7),
            Cell::from(8),
        ]);
    }
    for query in ["самолёт", "самолет"] {
        let rows = limbo_exec_rows(
            &conn,
            &format!("SELECT id FROM notes WHERE fts_match(body, '{query}') ORDER BY id"),
        );
        assert_that!(rows)
            .column(0)
            .contains_exactly([Cell::from(9), Cell::from(10)]);
    }

    let long_token = "я".repeat(25); // 50 UTF-8 bytes; ru_stem has no 40-byte filter.
    conn.execute(format!("INSERT INTO notes VALUES (4, '{long_token}')"))
        .unwrap();
    let rows = limbo_exec_rows(
        &conn,
        &format!("SELECT id FROM notes WHERE fts_match(body, '{long_token}')"),
    );
    assert_that!(rows)
        .column(0)
        .single_element()
        .is_equal_to(Cell::from(4));

    let path = tmp_db.path.clone();
    let io = tmp_db.io.clone();
    let opts = tmp_db.db_opts;
    let flags = tmp_db.db_flags;
    conn.close().unwrap();
    drop(conn);
    drop(tmp_db);

    let db = turso_core::Database::open_file_with_flags(
        io,
        path.to_str().unwrap(),
        flags,
        opts,
        None,
        std::sync::Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM notes WHERE fts_match(body, 'машиной') ORDER BY id"
        ),
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(2)],
        ],
        "the Russian analyzer must be registered after reopening the database"
    );
}

/// A one-character typo in a WITH clause key must be an error, not a
/// silently different index (issue #8169).
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn fts_with_clause_rejects_typo_key(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    let result =
        conn.execute("CREATE INDEX fts_docs ON docs USING fts (body) WITH (tokenzier = 'ngram')");
    assert!(
        result.is_err(),
        "typo key 'tokenzier' was accepted; the index silently uses the default tokenizer"
    );
}

/// An unrecognised extra key next to a valid one must also be an error.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn fts_with_clause_rejects_unknown_key(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    let result = conn.execute(
        "CREATE INDEX fts_docs ON docs USING fts (body) WITH (tokenizer = 'ngram', completely_bogus_key = 42)",
    );
    assert!(
        result.is_err(),
        "unknown key 'completely_bogus_key' was accepted and ignored"
    );
}

/// The same key spelled in two casings must be rejected as a duplicate,
/// not have one spelling silently win.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn fts_with_clause_rejects_duplicate_key_across_casings(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    let result = conn.execute(
        "CREATE INDEX fts_docs ON docs USING fts (body) WITH (tokenizer = 'ngram', TOKENIZER = 'raw')",
    );
    assert!(
        result.is_err(),
        "'tokenizer' and 'TOKENIZER' name the same key and must be a duplicate error"
    );
}

/// Keys are case-insensitive like other SQL keywords in DDL: a mis-cased
/// key must configure the index, not be silently ignored (issue #8169).
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn fts_with_clause_treats_keys_case_insensitively(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX fts_docs ON docs USING fts (body) WITH (TOKENIZER = 'ngram')")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES (1, 'alpha')")
        .unwrap();

    // Only ngram can match the 2-character prefix 'al'; the default
    // tokenizer indexes whole words and returns nothing.
    let rows = limbo_exec_rows(&conn, "SELECT id FROM docs WHERE fts_match(body, 'al')");
    assert_eq!(
        rows.len(),
        1,
        "TOKENIZER = 'ngram' was accepted but ignored: the index got the default tokenizer"
    );
}

/// min_gram/max_gram in the WITH clause must actually change the ngram
/// window instead of being ignored (issue #8169). With the default window
/// of (2, 3) a 1-character query term can never match; min_gram = 1 makes
/// it match.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn fts_with_clause_configures_ngram_window(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE narrow(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute(
        "CREATE INDEX fts_narrow ON narrow USING fts (body) WITH (tokenizer = 'ngram', min_gram = 1, max_gram = 3)",
    )
    .unwrap();
    conn.execute("INSERT INTO narrow VALUES (1, 'alpha')")
        .unwrap();
    let rows = limbo_exec_rows(&conn, "SELECT id FROM narrow WHERE fts_match(body, 'a')");
    assert_eq!(
        rows.len(),
        1,
        "min_gram = 1 was ignored: a 1-character term did not match"
    );

    // The default window of (2, 3) cannot index 1-character grams, so the
    // same query on a default ngram index finds nothing.
    conn.execute("CREATE TABLE wide(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX fts_wide ON wide USING fts (body) WITH (tokenizer = 'ngram')")
        .unwrap();
    conn.execute("INSERT INTO wide VALUES (1, 'alpha')")
        .unwrap();
    let rows = limbo_exec_rows(&conn, "SELECT id FROM wide WHERE fts_match(body, 'a')");
    assert_eq!(
        rows.len(),
        0,
        "default ngram window unexpectedly matched a 1-character term"
    );
}

/// Bad ngram window values must fail at CREATE INDEX time with a clear
/// error rather than falling back to the default window.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn fts_with_clause_rejects_bad_ngram_window(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();

    // min_gram must be a positive integer
    for clause in [
        "WITH (tokenizer = 'ngram', min_gram = 0)",
        "WITH (tokenizer = 'ngram', min_gram = 'one')",
        // min_gram above max_gram (explicit or the default of 3)
        "WITH (tokenizer = 'ngram', min_gram = 4)",
        "WITH (tokenizer = 'ngram', min_gram = 3, max_gram = 2)",
        // the window only makes sense for the ngram tokenizer
        "WITH (tokenizer = 'raw', min_gram = 1)",
        "WITH (max_gram = 4)",
    ] {
        let result = conn.execute(format!(
            "CREATE INDEX fts_docs ON docs USING fts (body) {clause}"
        ));
        assert!(result.is_err(), "bad ngram window `{clause}` was accepted");
    }
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_functions_require_selected_index(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT, other TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES (1, 'quick fox', 'quick')")
        .unwrap();

    for sql in [
        "SELECT fts_match('salt and pepper', 'quick AND fox')",
        "SELECT fts_score('quick fox', 'quick')",
        "SELECT 'quick fox' MATCH 'quick'",
        "SELECT fts_match(other, 'quick') FROM docs",
        "SELECT fts_score(body, 'quick') FROM docs WHERE id = 1",
        "SELECT id FROM docs WHERE fts_match(body, 'quick') ORDER BY fts_score(body, 'fox') DESC LIMIT 1",
        "SELECT fts_match(body, 'fox') FROM docs WHERE fts_match(body, 'quick')",
        "SELECT fts_score(body, 'fox') FROM docs WHERE fts_match(body, 'quick')",
        "SELECT id FROM docs WHERE fts_match(body, 'quick') OR fts_match(body, 'fox')",
    ] {
        let error = conn.prepare(sql).expect_err(sql);
        assert!(
            matches!(&error, turso_core::LimboError::ParseError(_)),
            "expected a parse error for {sql}, got {error}"
        );
        assert!(error.to_string().contains("FTS"), "{sql}: {error}");
    }
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_highlight_without_selected_index(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES (1, 'haystack'), (2, 'a needle in the haystack')")
        .unwrap();

    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT fts_highlight(body, '<b>', '</b>', 'needle') FROM docs WHERE id = 2"
        ),
        vec![vec![rusqlite::types::Value::Text(
            "a <b>needle</b> in the haystack".to_string()
        )]]
    );
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT fts_highlight('quick fox', '<b>', '</b>', 'fox')"
        ),
        vec![vec![rusqlite::types::Value::Text(
            "quick <b>fox</b>".to_string()
        )]]
    );
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_score_uses_selected_match_index(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES (1, 'quick'), (2, 'quick quick quick')")
        .unwrap();

    let rows = limbo_exec_rows(
        &conn,
        "SELECT id, fts_score(body, 'quick') FROM docs WHERE fts_match(body, 'quick') AND id > 0 ORDER BY id",
    );
    assert_eq!(rows.len(), 2);
    let [rusqlite::types::Value::Real(first), rusqlite::types::Value::Real(second)] =
        [&rows[0][1], &rows[1][1]]
    else {
        panic!("expected real FTS scores: {rows:?}");
    };
    assert!(
        first > &0.0 && second > first,
        "expected ranked scores: {rows:?}"
    );
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_query_restricts_matches_to_named_field(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, title TEXT, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(title, body)")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES (1, 'needle', 'haystack'), (2, 'haystack', 'needle')")
        .unwrap();

    let rows = limbo_exec_rows(
        &conn,
        "SELECT id, fts_score(body, 'needle') FROM docs \
         WHERE fts_match(body, 'needle') ORDER BY id",
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], rusqlite::types::Value::Integer(2));
    assert!(matches!(rows[0][1], rusqlite::types::Value::Real(score) if score > 0.0));

    let rows = limbo_exec_rows(&conn, "SELECT id FROM docs WHERE body MATCH 'needle'");
    assert_eq!(rows, vec![vec![rusqlite::types::Value::Integer(2)]]);

    let rows = limbo_exec_rows(
        &conn,
        "SELECT id, fts_score(body, 'needle') AS score FROM docs ORDER BY score DESC LIMIT 1",
    );
    assert_eq!(rows[0][0], rusqlite::types::Value::Integer(2));

    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM docs WHERE fts_match(title, 'needle')",
    );
    assert_eq!(rows, vec![vec![rusqlite::types::Value::Integer(1)]]);

    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM docs WHERE fts_match(title, body, 'needle') ORDER BY id",
    );
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0], rusqlite::types::Value::Integer(1));
    assert_eq!(rows[1][0], rusqlite::types::Value::Integer(2));

    let error = limbo_exec_rows_fallible(
        &tmp_db,
        &conn,
        "SELECT fts_score(title, body, 'needle') FROM docs WHERE fts_match(body, 'needle')",
    )
    .expect_err("score must use the same fields as the match predicate");
    assert!(error.to_string().contains("selected FTS index"));

    conn.execute("CREATE TABLE more(id INTEGER PRIMARY KEY, title TEXT, summary TEXT, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX more_fts ON more USING fts(title, summary, body)")
        .unwrap();
    conn.execute(
        "INSERT INTO more VALUES (1, 'needle', '', ''), (2, '', 'needle', ''), (3, '', '', 'needle')",
    )
    .unwrap();
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM more WHERE fts_match(body, title, 'needle') ORDER BY id",
    );
    assert_eq!(
        rows,
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(3)]
        ]
    );
}

/// Test fts_highlight with FTS index queries
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_highlight_with_fts_query(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    // Create table and FTS index
    conn.execute("CREATE TABLE articles(id INTEGER PRIMARY KEY, title TEXT, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX fts_articles ON articles USING fts (title, body)")
        .unwrap();

    // Insert test data
    conn.execute("INSERT INTO articles VALUES (1, 'Database Design', 'Learn about database optimization and query performance')")
        .unwrap();
    conn.execute("INSERT INTO articles VALUES (2, 'Web Development', 'Building modern web applications with databases')")
        .unwrap();

    // Query with fts_match and fts_highlight together
    // New signature: fts_highlight(text..., before_tag, after_tag, query)
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id, fts_highlight(body, '<mark>', '</mark>', 'database') as highlighted FROM articles WHERE fts_match(title, body, 'database')",
    );

    // Should match article 1 (has "database" in both title and body)
    assert!(!rows.is_empty());

    // Check that the highlighted body contains the mark tags
    let mut found_highlight = false;
    for row in &rows {
        if let rusqlite::types::Value::Text(s) = &row[1] {
            if s.contains("<mark>") && s.contains("</mark>") {
                found_highlight = true;
                break;
            }
        }
    }
    assert!(
        found_highlight,
        "Expected highlighted text with <mark> tags"
    );
}

/// Test fts_highlight with NULL values
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_highlight_null_handling(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE docs(body TEXT)").unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES ('some text')")
        .unwrap();

    for sql in [
        "SELECT fts_highlight(body, NULL, '</b>', 'text') FROM docs WHERE fts_match(body, 'text')",
        "SELECT fts_highlight(body, '<b>', NULL, 'text') FROM docs WHERE fts_match(body, 'text')",
    ] {
        assert_that!(limbo_exec_rows(&conn, sql))
            .single_element()
            .is_equal_to(row![NULL]);
    }
}

/// Test field weights configuration for FTS indexes
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_field_weights(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    // Create table with title and body columns
    conn.execute("CREATE TABLE articles(id INTEGER PRIMARY KEY, title TEXT, body TEXT)")
        .unwrap();

    // Create FTS index with title weighted 2x higher than body
    conn.execute(
        "CREATE INDEX fts_weighted ON articles USING fts (title, body) WITH (weights='title=2.0,body=1.0')",
    )
    .unwrap();

    // Insert test data - same word in different columns
    conn.execute("INSERT INTO articles VALUES (1, 'rust programming', 'learn python programming')")
        .unwrap();
    conn.execute("INSERT INTO articles VALUES (2, 'python basics', 'rust is fast')")
        .unwrap();

    // Search for "rust" - article 1 has it in title (2x boost), article 2 has it in body (1x boost)
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id, fts_score(title, body, 'rust') as score FROM articles WHERE fts_match(title, body, 'rust') ORDER BY score DESC",
    );
    // Article 1 scores higher: rust is in its title, which carries a 2x boost.
    assert_that!(rows.clone())
        .named("ids read from the highest score down")
        .column(0)
        .contains_exactly([Cell::from(1), Cell::from(2)]);

    assert_that!(rows)
        .named("scores of the two articles")
        .column(1)
        .satisfies_with_message("score the title match above the body match", |scores| {
            matches!(
                scores[..],
                [
                    rusqlite::types::Value::Real(title),
                    rusqlite::types::Value::Real(body),
                ] if title > body
            )
        });
}

/// Test that invalid weight configurations are rejected
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_invalid_weights_rejected(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, title TEXT, body TEXT)")
        .unwrap();

    // Unknown column name should fail
    let result = conn.execute(
        "CREATE INDEX fts_bad ON docs USING fts (title, body) WITH (weights='unknown=2.0')",
    );
    assert!(result.is_err());

    // Invalid weight value should fail
    let result =
        conn.execute("CREATE INDEX fts_bad2 ON docs USING fts (title) WITH (weights='title=abc')");
    assert!(result.is_err());

    // Negative weight should fail
    let result =
        conn.execute("CREATE INDEX fts_bad3 ON docs USING fts (title) WITH (weights='title=-1.0')");
    assert!(result.is_err());

    // Missing equals sign should fail
    let result =
        conn.execute("CREATE INDEX fts_bad4 ON docs USING fts (title) WITH (weights='title2.0')");
    assert!(result.is_err());
}

/// Regression test: Query -> Insert -> Query should not panic with "dirty pages must be empty"
/// This tests that FTS cursor caching doesn't share pending_writes between cursors,
/// which would cause writes from one cursor to affect the Drop behavior of another.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test(
    init_sql = "CREATE TABLE articles(id INTEGER PRIMARY KEY, title TEXT, body TEXT)"
)]
fn test_fts_query_insert_query_no_panic(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    // Create FTS index
    conn.execute("CREATE INDEX fts_articles ON articles USING fts (title, body)")
        .unwrap();

    // Insert some initial data
    conn.execute(
        "INSERT INTO articles VALUES (1, 'Rust Programming', 'Rust is a systems language')",
    )
    .unwrap();
    conn.execute("INSERT INTO articles VALUES (2, 'Python Guide', 'Python is easy to learn')")
        .unwrap();

    // Query a few times (this caches the directory)
    let rows = limbo_exec_rows(
        &conn,
        "SELECT * FROM articles WHERE fts_match(title, body, 'Rust')",
    );
    assert_eq!(rows.len(), 1);

    let rows = limbo_exec_rows(
        &conn,
        "SELECT * FROM articles WHERE fts_match(title, body, 'Python')",
    );
    assert_eq!(rows.len(), 1);

    let rows = limbo_exec_rows(
        &conn,
        "SELECT * FROM articles WHERE fts_match(title, body, 'programming')",
    );
    assert_eq!(rows.len(), 1);

    // Insert more data (this should not cause dirty pages to leak to next read)
    conn.execute("INSERT INTO articles VALUES (3, 'Go Tutorial', 'Go is great for concurrency')")
        .unwrap();

    // Query again, should NOT panic with "dirty pages must be empty for read txn"
    let rows = limbo_exec_rows(
        &conn,
        "SELECT * FROM articles WHERE fts_match(title, body, 'Go')",
    );
    assert_eq!(rows.len(), 1);
    let rows = limbo_exec_rows(
        &conn,
        "SELECT * FROM articles WHERE fts_match(title, body, 'Rust')",
    );
    assert_eq!(rows.len(), 1);
}

/// Comprehensive FTS lifecycle test:
/// 1. Create index on table with many rows
/// 2. Query with FTS methods
/// 3. Insert into table
/// 4. Query again
/// 5. Delete from table
/// 6. Query again
/// 7. Large update
/// 8. Query again
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test(
    init_sql = "CREATE TABLE docs(id INTEGER PRIMARY KEY, category TEXT, title TEXT, body TEXT)"
)]
fn test_fts_comprehensive_lifecycle(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    // 1. Create FTS index
    conn.execute("CREATE INDEX fts_docs ON docs USING fts (title, body)")
        .unwrap();

    // Insert a moderate number of rows (100 documents across 4 categories)
    let categories = ["tech", "science", "business", "entertainment"];
    let tech_terms = [
        "Rust",
        "Python",
        "JavaScript",
        "programming",
        "software",
        "database",
    ];
    let science_terms = [
        "physics",
        "chemistry",
        "biology",
        "research",
        "experiment",
        "discovery",
    ];
    let business_terms = [
        "market",
        "investment",
        "startup",
        "revenue",
        "growth",
        "strategy",
    ];
    let entertainment_terms = [
        "movie",
        "music",
        "concert",
        "festival",
        "celebrity",
        "streaming",
    ];

    for i in 1..=100 {
        let category = categories[(i - 1) % 4];
        let terms = match category {
            "tech" => &tech_terms,
            "science" => &science_terms,
            "business" => &business_terms,
            _ => &entertainment_terms,
        };
        let term1 = terms[(i - 1) % terms.len()];
        let term2 = terms[i % terms.len()];
        let title = format!("{term1} Article {i}");
        let body = format!("This is article {i} about {term1} and {term2}. More content here.",);
        conn.execute(format!(
            "INSERT INTO docs VALUES ({i}, '{category}', '{title}', '{body}')",
        ))
        .unwrap();
    }

    // 2. Query with FTS methods - verify initial state
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM docs WHERE fts_match(title, body, 'Rust')",
    );
    assert!(!rows.is_empty(), "Should find Rust documents");
    let rust_count_initial = rows.len();

    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM docs WHERE fts_match(title, body, 'Python')",
    );
    assert!(!rows.is_empty(), "Should find Python documents");

    // Query with score ordering
    let rows = limbo_exec_rows(
        &conn,
        "SELECT fts_score(title, body, 'programming') as score, id FROM docs WHERE fts_match(title, body, 'programming') ORDER BY score DESC LIMIT 10",
    );
    assert!(!rows.is_empty(), "Should find programming documents");

    // 3. Insert new documents
    conn.execute("INSERT INTO docs VALUES (101, 'tech', 'Advanced Rust Techniques', 'Deep dive into Rust programming patterns and idioms')")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES (102, 'tech', 'Rust Memory Safety', 'Exploring Rust ownership and borrowing mechanisms')")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES (103, 'science', 'Rust Prevention', 'Studying corrosion and metal oxidation')")
        .unwrap();

    // 4. Query again - verify inserts are indexed
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM docs WHERE fts_match(title, body, 'Rust')",
    );
    // Should have more Rust documents now (original + new inserts)
    assert!(
        rows.len() >= rust_count_initial + 2,
        "Should find more Rust documents after insert. Got {}, expected at least {}",
        rows.len(),
        rust_count_initial + 2
    );

    // Verify specific new document is findable
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM docs WHERE fts_match(title, body, 'ownership borrowing')",
    );
    assert_that!(rows)
        .named("ids of memory safety documents")
        .column(0)
        .single_element()
        .is_equal_to(Cell::from(102));

    // 5. Delete from table
    conn.execute("DELETE FROM docs WHERE id = 101").unwrap();

    // 6. Query again - verify delete is reflected
    // Note: FTS delete support depends on implementation
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM docs WHERE fts_match(title, body, 'Advanced Techniques')",
    );
    // After delete, should not find document 101's content
    assert_that!(rows)
        .named("rows matching the deleted document")
        .is_empty();

    // Other documents should still be queryable
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM docs WHERE fts_match(title, body, 'ownership')",
    );
    assert_eq!(
        rows.len(),
        1,
        "Document 102 should still be findable after deleting 101"
    );

    // 7. Large update - update many rows
    conn.execute("UPDATE docs SET title = 'Updated ' || title WHERE category = 'tech'")
        .unwrap();

    // 8. Query again after update
    // Note: FTS update support may vary - just verify no panics and basic queries work
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM docs WHERE fts_match(title, body, 'Python')",
    );
    assert!(
        !rows.is_empty(),
        "Should still find Python documents after update"
    );

    let _science_rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM docs WHERE fts_match(title, body, 'science')",
    );
    // Science docs weren't updated, should still work
    // Note: "science" might be in body text or not

    // Verify fts_score still works
    let rows = limbo_exec_rows(
        &conn,
        "SELECT fts_score(title, body, 'database') as score, id FROM docs WHERE fts_match(title, body, 'database') ORDER BY score DESC",
    );
    // Just verify it doesn't panic and returns valid results
    for row in &rows {
        match &row[0] {
            rusqlite::types::Value::Real(score) => assert!(*score >= 0.0),
            rusqlite::types::Value::Integer(_) => {} // Some implementations may return int
            _ => panic!("Expected numeric score"),
        }
    }

    // Final verification - complex query with multiple conditions
    let rows = limbo_exec_rows(
        &conn,
        "SELECT fts_score(title, body, 'Rust') as score, id, category FROM docs WHERE fts_match(title, body, 'Rust') AND category = 'tech' ORDER BY score DESC LIMIT 5",
    );
    // Should find tech documents about Rust
    assert!(
        !rows.is_empty(),
        "Should find tech documents about Rust with complex query"
    );

    // Verify all results have category='tech'
    for row in &rows {
        match &row[2] {
            rusqlite::types::Value::Text(cat) => assert_eq!(cat, "tech"),
            _ => panic!("Expected text category"),
        }
    }
}

/// Test FTS behavior with explicit transactions
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test(
    init_sql = "CREATE TABLE articles(id INTEGER PRIMARY KEY, title TEXT, content TEXT)"
)]
fn test_fts_with_explicit_transactions(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    // Create FTS index
    conn.execute("CREATE INDEX fts_articles ON articles USING fts (title, content)")
        .unwrap();

    // Insert initial data
    conn.execute(
        "INSERT INTO articles VALUES (1, 'Rust Basics', 'Introduction to Rust programming')",
    )
    .unwrap();

    // Verify initial data is indexed
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM articles WHERE fts_match(title, content, 'Rust')",
    );
    assert_eq!(rows.len(), 1);

    // Start explicit transaction
    conn.execute("BEGIN").unwrap();

    // Insert within transaction
    conn.execute(
        "INSERT INTO articles VALUES (2, 'Advanced Rust', 'Rust ownership and lifetimes')",
    )
    .unwrap();
    conn.execute("INSERT INTO articles VALUES (3, 'Python Guide', 'Python for beginners')")
        .unwrap();

    // Commit transaction
    conn.execute("COMMIT").unwrap();

    // Verify all data is now indexed
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM articles WHERE fts_match(title, content, 'Rust')",
    );
    assert_eq!(rows.len(), 2, "Should find 2 Rust articles after commit");

    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM articles WHERE fts_match(title, content, 'Python')",
    );
    assert_eq!(rows.len(), 1, "Should find 1 Python article after commit");

    // Test rollback scenario
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO articles VALUES (4, 'Go Guide', 'Go concurrency patterns')")
        .unwrap();
    conn.execute("ROLLBACK").unwrap();

    // Verify rollback worked - Go article should not exist
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM articles WHERE fts_match(title, content, 'Go')",
    );
    assert_eq!(rows.len(), 0, "Should not find Go article after rollback");

    // Verify other data still intact
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM articles WHERE fts_match(title, content, 'Rust')",
    );
    assert_eq!(
        rows.len(),
        2,
        "Rust articles should still be indexed after rollback"
    );
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test(mvcc)]
fn test_fts_mvcc_lifecycle(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES (1, 'committed alpha'), (2, 'committed beta')")
        .unwrap();

    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'committed') ORDER BY id"
        ),
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(2)],
        ]
    );

    conn.execute("BEGIN").unwrap();
    conn.execute("UPDATE docs SET body = 'ephemeral update' WHERE id = 1")
        .unwrap();
    conn.execute("DELETE FROM docs WHERE id = 2").unwrap();
    conn.execute("INSERT INTO docs VALUES (3, 'ephemeral insert')")
        .unwrap();
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'ephemeral') ORDER BY id"
        ),
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(3)],
        ]
    );
    conn.execute("ROLLBACK").unwrap();

    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'committed') ORDER BY id"
        ),
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(2)],
        ]
    );
    assert!(limbo_exec_rows(
        &conn,
        "SELECT id FROM docs WHERE fts_match(body, 'ephemeral')"
    )
    .is_empty());

    conn.execute("BEGIN").unwrap();
    conn.execute("UPDATE docs SET body = 'durable update' WHERE id = 1")
        .unwrap();
    conn.execute("DELETE FROM docs WHERE id = 2").unwrap();
    conn.execute("INSERT INTO docs VALUES (3, 'durable insert')")
        .unwrap();
    conn.execute("COMMIT").unwrap();
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'durable') ORDER BY id"
        ),
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(3)],
        ]
    );

    conn.execute("OPTIMIZE INDEX docs_fts").unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'durable') ORDER BY id"
        ),
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(3)],
        ]
    );

    conn.execute("DROP INDEX docs_fts").unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'durable') ORDER BY id"
        ),
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(3)],
        ]
    );
}

/// A connection handle dropped mid-transaction with a parked FTS cursor used
/// to keep itself alive forever: the cursor's context held a strong
/// `Arc<Connection>`, so the connection referenced itself, its `Drop` never
/// ran, and its WAL write lock was never released — every later writer got
/// Busy until the process died.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test(mvcc)]
fn fts_dropped_connection_mid_transaction_releases_locks(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO docs VALUES (1, 'hello')")
        .unwrap();

    // Drop the handle with no COMMIT / ROLLBACK / close().
    let weak = std::sync::Arc::downgrade(&conn);
    drop(conn);
    assert_eq!(
        weak.strong_count(),
        0,
        "dropping the handle must actually drop the connection"
    );

    // A fresh connection must be able to write; the dropped transaction's
    // row must be gone.
    let fresh = tmp_db.connect_limbo();
    fresh
        .execute("INSERT INTO docs VALUES (2, 'world')")
        .unwrap();
    assert!(
        limbo_exec_rows(&fresh, "SELECT id FROM docs WHERE fts_match(body, 'hello')").is_empty()
    );
    assert_eq!(
        limbo_exec_rows(&fresh, "SELECT id FROM docs WHERE fts_match(body, 'world')"),
        vec![vec![rusqlite::types::Value::Integer(2)]]
    );
}

/// An MVCC database with FTS indexes and VACUUM, and a `docs` table with an FTS index on
/// `body` that holds one row that matches "hello".
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
fn fts_mvcc_db_with_vacuum(name: &str) -> TempDatabase {
    let tmp_db = TempDatabase::builder()
        .with_db_name(name)
        .with_opts(
            turso_core::DatabaseOpts::new()
                .with_index_method(true)
                .with_vacuum(true),
        )
        .with_mvcc(true)
        .build();
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES (1, 'hello'), (2, 'hello')")
        .unwrap();
    tmp_db
}

/// Steps `statement` until it gives a row, is done or fails, and runs its IO.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
fn fts_step(statement: &mut turso_core::Statement) -> Result<turso_core::StepResult> {
    loop {
        match statement.step()? {
            turso_core::StepResult::IO => statement.get_pager().io.step()?,
            result => return Ok(result),
        }
    }
}

/// Runs a TRUNCATE checkpoint and then VACUUM on a new connection, and returns the result
/// of VACUUM.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
fn fts_checkpoint_and_vacuum(tmp_db: &TempDatabase) -> turso_core::StepResult {
    let conn = tmp_db.connect_limbo();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    let mut vacuum = conn.prepare("VACUUM").unwrap();
    fts_step(&mut vacuum).unwrap()
}

/// An FTS SELECT that is done but not reset reads no more rows, so it must not keep the
/// row versions of its snapshot. VACUUM then runs, as on a database without MVCC.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[test]
fn fts_select_done_but_not_reset_does_not_block_vacuum_mvcc() {
    let tmp_db = fts_mvcc_db_with_vacuum("fts-select-done-vacuum.db");
    let conn = tmp_db.connect_limbo();
    let mut select = conn
        .prepare("SELECT id FROM docs WHERE fts_match(body, 'hello')")
        .unwrap();
    let mut rows = 0;
    while let turso_core::StepResult::Row = fts_step(&mut select).unwrap() {
        rows += 1;
    }
    assert_eq!(rows, 2);
    assert!(matches!(
        fts_checkpoint_and_vacuum(&tmp_db),
        turso_core::StepResult::Done
    ));
    drop(select);
}

/// A SELECT through an index method that failed and is not reset reads no more rows, so
/// the MVCC cursors of the index method must not keep the row versions of its snapshot.
/// Each later step returns the same error. The FTS index method closes its MVCC cursor
/// when the statement fails, but the toy vector index method keeps its cursors open.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[test]
fn index_method_select_failed_but_not_reset_does_not_block_vacuum_mvcc() {
    let tmp_db = fts_mvcc_db_with_vacuum("index-method-select-failed-vacuum.db");
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE vectors(id INTEGER PRIMARY KEY, embedding)")
        .unwrap();
    conn.execute("CREATE INDEX vectors_idx ON vectors USING toy_vector_sparse_ivf (embedding)")
        .unwrap();
    conn.execute(
        "INSERT INTO vectors VALUES \
         (1, vector32_sparse('[1, 0, 0]')), \
         (2, vector32_sparse('[0, 1, 0]'))",
    )
    .unwrap();
    let mut select = conn
        .prepare(
            "SELECT id, json('x' || id) FROM vectors \
             ORDER BY vector_distance_jaccard(embedding, vector32_sparse('[1, 0, 0]')) \
             LIMIT 2",
        )
        .unwrap();
    let error = loop {
        match fts_step(&mut select) {
            Ok(turso_core::StepResult::Row) => {}
            Ok(result) => panic!("expected an error, got {result:?}"),
            Err(error) => break error,
        }
    };
    assert_eq!(
        fts_step(&mut select).unwrap_err().to_string(),
        error.to_string()
    );
    assert!(matches!(
        fts_checkpoint_and_vacuum(&tmp_db),
        turso_core::StepResult::Done
    ));
    drop(select);
}

/// A commit that writes an FTS index runs the automatic checkpoint, so the logical log
/// stays short. The FTS cursor of the statement holds an MVCC cursor inside, and that
/// cursor must not block the checkpoint, in autocommit mode and after `COMMIT`.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[test]
fn fts_commits_run_the_automatic_checkpoint_mvcc() {
    for explicit in [false, true] {
        let tmp_db = fts_mvcc_db_with_vacuum(&format!("fts-auto-checkpoint-{explicit}.db"));
        let conn = tmp_db.connect_limbo();
        conn.execute("PRAGMA mvcc_checkpoint_threshold = 1")
            .unwrap();
        for id in 3..40 {
            if explicit {
                conn.execute("BEGIN").unwrap();
            }
            conn.execute(format!("INSERT INTO docs VALUES ({id}, 'hello')"))
                .unwrap();
            if explicit {
                conn.execute("COMMIT").unwrap();
            }
        }
        let log_size = conn
            .mv_store()
            .as_ref()
            .unwrap()
            .debug_gc_snapshot()
            .logical_log_size;
        assert!(log_size < 4096, "explicit {explicit}: log size {log_size}");
        assert_eq!(fts_ids(&conn, "hello"), (1..40).collect::<Vec<_>>());
    }
}

/// The FTS cursor of an INSERT that is done but not reset closes. The transaction still
/// publishes the FTS changes of the INSERT at COMMIT and discards them at ROLLBACK.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[test]
fn fts_insert_done_but_not_reset_in_transaction_mvcc() {
    for (end, ids) in [("COMMIT", vec![1, 2, 3]), ("ROLLBACK", vec![1, 2])] {
        let tmp_db = fts_mvcc_db_with_vacuum(&format!("fts-insert-done-{end}.db"));
        let conn = tmp_db.connect_limbo();
        conn.execute("BEGIN").unwrap();
        let mut insert = conn
            .prepare("INSERT INTO docs VALUES (3, 'hello')")
            .unwrap();
        assert!(matches!(
            fts_step(&mut insert).unwrap(),
            turso_core::StepResult::Done
        ));
        assert_eq!(fts_ids(&conn, "hello"), vec![1, 2, 3]);
        conn.execute(end).unwrap();
        assert_eq!(fts_ids(&conn, "hello"), ids, "after {end}");
        assert_eq!(
            fts_ids(&tmp_db.connect_limbo(), "hello"),
            ids,
            "after {end}"
        );
        drop(insert);
    }
}

/// The FTS cursor of an INSERT that failed and is not reset closes. A failed INSERT with
/// ABORT undoes all its rows, and one with FAIL keeps the rows before the error. COMMIT
/// publishes the FTS changes of the other statements of the transaction.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[test]
fn fts_insert_failed_but_not_reset_in_transaction_mvcc() {
    for (conflict, ids) in [("ABORT", vec![1, 2, 3]), ("FAIL", vec![1, 2, 3, 4])] {
        let tmp_db = fts_mvcc_db_with_vacuum(&format!("fts-insert-failed-{conflict}.db"));
        let conn = tmp_db.connect_limbo();
        conn.execute("BEGIN").unwrap();
        conn.execute("INSERT INTO docs VALUES (3, 'hello')")
            .unwrap();
        let mut insert = conn
            .prepare(format!(
                "INSERT OR {conflict} INTO docs VALUES (4, 'hello'), (1, 'hello')"
            ))
            .unwrap();
        let error = fts_step(&mut insert).unwrap_err();
        assert!(
            matches!(error, turso_core::LimboError::Constraint(_)),
            "{conflict}: {error:?}"
        );
        conn.execute("COMMIT").unwrap();
        assert_eq!(fts_ids(&conn, "hello"), ids, "{conflict}");
        assert_eq!(fts_ids(&tmp_db.connect_limbo(), "hello"), ids, "{conflict}");
        drop(insert);
    }
}

/// One statement driving two FTS write cursors over the same index — here a
/// trigger inserting into the table it fired on — used to let both cursors
/// flush divergent Tantivy directories over one backing store, killing the
/// index on disk permanently (every later read returned Corrupt). The second
/// writer must be refused, the statement must roll back atomically, and the
/// index must stay fully usable.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test(mvcc)]
fn fts_second_write_cursor_in_one_statement_fails_cleanly(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE t(a TEXT)").unwrap();
    conn.execute("CREATE INDEX ft ON t USING fts(a)").unwrap();
    conn.execute(
        "CREATE TRIGGER tr AFTER INSERT ON t WHEN NEW.a <> 'stop' BEGIN \
         INSERT INTO t VALUES('stop'); END",
    )
    .unwrap();

    // The trigger's INSERT opens a second write cursor on the same FTS index
    // while the firing statement's writer is still open. It must fail...
    assert!(conn.execute("INSERT INTO t VALUES ('go')").is_err());
    // ...and the whole statement must roll back, keeping table and index in
    // sync (previously the base row committed and the index died on disk).
    assert!(limbo_exec_rows(&conn, "SELECT rowid FROM t").is_empty());

    // The index must stay healthy and writable afterwards.
    conn.execute("DROP TRIGGER tr").unwrap();
    conn.execute("INSERT INTO t VALUES ('after')").unwrap();
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT a FROM t WHERE fts_match(a, 'after')"),
        vec![vec![rusqlite::types::Value::Text("after".to_string())]]
    );
}

/// Regression test: a write cursor that hits the shared read cache must not
/// adopt the cached Tantivy `Index`, whose directory belongs to the cache
/// entry — its writes would land in the cache entry's pending map and never
/// reach the backing B-tree. On a TEMP (or ATTACHed) database the
/// `is_in_write_tx()` guard is false, so a read followed by a write used to
/// lose every later FTS write silently.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test(mvcc)]
fn fts_temp_db_write_after_cached_read_reaches_index(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TEMP TABLE t(a TEXT)").unwrap();
    conn.execute("CREATE INDEX temp.ft ON t USING fts(a)")
        .unwrap();
    // Warm the read cache for the TEMP database before any write.
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT rowid FROM t WHERE fts_match(a, 'alpha')"),
        Vec::<Vec<rusqlite::types::Value>>::new()
    );

    conn.execute("INSERT INTO t VALUES ('alpha')").unwrap();
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT rowid FROM t WHERE fts_match(a, 'alpha')"),
        vec![vec![rusqlite::types::Value::Integer(1)]]
    );

    conn.execute("DELETE FROM t WHERE rowid = 1").unwrap();
    // The deleted row must not come back as a phantom from a stale index.
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT rowid FROM t WHERE fts_match(a, 'alpha')"),
        Vec::<Vec<rusqlite::types::Value>>::new()
    );
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test(mvcc)]
fn fts_trigger_writes_survive_repeated_subprogram_runs(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    conn.execute("CREATE TABLE source(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute(
        "CREATE TRIGGER copy_docs AFTER INSERT ON source BEGIN \
         INSERT INTO docs VALUES(NEW.id, NEW.body); END",
    )
    .unwrap();

    conn.execute("INSERT INTO source VALUES (1, 'first trigger'), (2, 'second trigger')")
        .unwrap();

    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'trigger') ORDER BY id"
        ),
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(2)],
        ]
    );
}

/// RAISE(IGNORE) is not an error: everything the trigger wrote before the
/// RAISE is kept. The trigger's FTS writes used to be discarded while its base
/// rows survived, leaving the table and index permanently out of sync in both
/// directions (missing entry after an INSERT, phantom entry after a DELETE).
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test(mvcc)]
fn fts_raise_ignore_keeps_trigger_writes_in_index(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    conn.execute("CREATE TABLE src(v INTEGER)").unwrap();
    conn.execute(
        "CREATE TRIGGER tr BEFORE INSERT ON src BEGIN \
         INSERT INTO docs VALUES(NEW.v, 'ignoredrow'); \
         SELECT RAISE(IGNORE); END",
    )
    .unwrap();

    conn.execute("INSERT INTO src VALUES (1)").unwrap();

    // The trigger's row is kept, and so must its index entry be.
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT id FROM docs ORDER BY id"),
        vec![vec![rusqlite::types::Value::Integer(1)]]
    );
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'ignoredrow')"
        ),
        vec![vec![rusqlite::types::Value::Integer(1)]]
    );
}

/// The DELETE direction of the RAISE(IGNORE) divergence: a row deleted by the
/// trigger must not come back as a phantom from a stale index entry.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test(mvcc)]
fn fts_raise_ignore_keeps_trigger_deletes_in_index(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES (1, 'orphanword')")
        .unwrap();
    conn.execute("CREATE TABLE src(v INTEGER)").unwrap();
    conn.execute(
        "CREATE TRIGGER tr BEFORE INSERT ON src BEGIN \
         DELETE FROM docs WHERE id = 1; \
         SELECT RAISE(IGNORE); END",
    )
    .unwrap();

    conn.execute("INSERT INTO src VALUES (1)").unwrap();

    assert!(limbo_exec_rows(&conn, "SELECT id FROM docs").is_empty());
    assert!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'orphanword')"
        )
        .is_empty(),
        "the deleted row must not survive as a phantom index entry"
    );
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test(mvcc)]
fn fts_raise_fail_keeps_base_rows_and_index_in_sync(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    conn.execute(
        "CREATE TRIGGER fail_second BEFORE INSERT ON docs WHEN NEW.id = 2 BEGIN \
         SELECT RAISE(FAIL, 'stop'); END",
    )
    .unwrap();

    assert!(conn
        .execute("INSERT INTO docs VALUES (1, 'first kept row'), (2, 'second rejected row')")
        .is_err());

    assert_eq!(
        limbo_exec_rows(&conn, "SELECT id FROM docs ORDER BY id"),
        vec![vec![rusqlite::types::Value::Integer(1)]]
    );
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'kept') ORDER BY id"
        ),
        vec![vec![rusqlite::types::Value::Integer(1)]]
    );

    conn.execute("BEGIN").unwrap();
    assert!(conn
        .execute("INSERT INTO docs VALUES (3, 'transaction kept row'), (2, 'still rejected')")
        .is_err());
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'kept') ORDER BY id"
        ),
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(3)],
        ]
    );
    conn.execute("COMMIT").unwrap();
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'kept') ORDER BY id"
        ),
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(3)],
        ]
    );

    conn.execute("CREATE TABLE source(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute(
        "CREATE TRIGGER copy_then_fail AFTER INSERT ON source BEGIN \
         INSERT INTO docs VALUES(NEW.id, NEW.body); \
         SELECT RAISE(FAIL, 'after copy'); END",
    )
    .unwrap();
    assert!(conn
        .execute("INSERT INTO source VALUES (4, 'trigger kept row')")
        .is_err());
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'kept') ORDER BY id"
        ),
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(3)],
            vec![rusqlite::types::Value::Integer(4)],
        ]
    );
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test(mvcc)]
fn test_fts_mvcc_connection_isolation(tmp_db: TempDatabase) {
    let writer = tmp_db.connect_limbo();
    let observer = tmp_db.connect_limbo();

    writer
        .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    writer
        .execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    writer
        .execute("INSERT INTO docs VALUES (1, 'committed token')")
        .unwrap();

    writer.execute("BEGIN").unwrap();
    writer
        .execute("UPDATE docs SET body = 'uncommitted token' WHERE id = 1")
        .unwrap();
    writer
        .execute("INSERT INTO docs VALUES (2, 'uncommitted token')")
        .unwrap();
    assert_eq!(
        limbo_exec_rows(
            &writer,
            "SELECT id FROM docs WHERE fts_match(body, 'uncommitted') ORDER BY id"
        ),
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(2)],
        ]
    );
    assert!(limbo_exec_rows(
        &observer,
        "SELECT id FROM docs WHERE fts_match(body, 'uncommitted')"
    )
    .is_empty());
    assert_eq!(
        limbo_exec_rows(
            &observer,
            "SELECT id FROM docs WHERE fts_match(body, 'committed')"
        ),
        vec![vec![rusqlite::types::Value::Integer(1)]]
    );

    writer.execute("COMMIT").unwrap();
    assert_eq!(
        limbo_exec_rows(
            &observer,
            "SELECT id FROM docs WHERE fts_match(body, 'uncommitted') ORDER BY id"
        ),
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(2)],
        ]
    );
}

#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn test_fts_mvcc_same_index_concurrent_writers_both_commit() {
    let tmp_db = TempDatabase::builder()
        .with_db_name("fts-same-index-concurrent-writers.db")
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .with_mvcc(true)
        .build();
    let first = tmp_db.connect_limbo();
    let second = tmp_db.connect_limbo();

    first
        .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    first
        .execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();

    // Two BEGIN CONCURRENT transactions insert different rows into the same
    // FTS index. Each writer builds its own immutable segment and publishes
    // it under a fresh segment id, so their registry rows are disjoint keys:
    // both commit.
    first.execute("BEGIN CONCURRENT").unwrap();
    second.execute("BEGIN CONCURRENT").unwrap();
    first
        .execute("INSERT INTO docs VALUES (1, 'writer one')")
        .unwrap();
    second
        .execute("INSERT INTO docs VALUES (2, 'writer two')")
        .unwrap();

    // Neither transaction sees the other's uncommitted document.
    assert_eq!(
        limbo_exec_rows(
            &first,
            "SELECT id FROM docs WHERE fts_match(body, 'writer') ORDER BY id"
        ),
        vec![vec![rusqlite::types::Value::Integer(1)]]
    );
    assert_eq!(
        limbo_exec_rows(
            &second,
            "SELECT id FROM docs WHERE fts_match(body, 'writer') ORDER BY id"
        ),
        vec![vec![rusqlite::types::Value::Integer(2)]]
    );

    first.execute("COMMIT").unwrap();
    second.execute("COMMIT").unwrap();

    assert_eq!(
        limbo_exec_rows(&first, "SELECT id FROM docs ORDER BY id"),
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(2)],
        ]
    );
    assert_eq!(
        limbo_exec_rows(
            &first,
            "SELECT id FROM docs WHERE fts_match(body, 'writer') ORDER BY id"
        ),
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(2)],
        ]
    );
    // A third connection sees both publications at a fresh snapshot.
    let third = tmp_db.connect_limbo();
    assert_eq!(
        limbo_exec_rows(
            &third,
            "SELECT id FROM docs WHERE fts_match(body, 'writer') ORDER BY id"
        ),
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(2)],
        ]
    );
}

/// Two overlapping BEGIN CONCURRENT writers on one FTS index, with every
/// commit checkpointed immediately (threshold 0). Under the v1 whole-manifest
/// format this scenario corrupted the index on disk (the second writer
/// rewrote shared metadata from a superseded base) and had to be refused.
/// With segment-registry storage each writer appends rows under its own
/// segment id, so both publications coexist — across the checkpoint too.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[test]
fn test_fts_mvcc_overlapping_writers_publish_across_checkpoint() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .with_mvcc(true)
        .build();
    let first = tmp_db.connect_limbo();
    let second = tmp_db.connect_limbo();

    first
        .execute("PRAGMA mvcc_checkpoint_threshold = 0")
        .unwrap();
    first
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    first
        .execute("CREATE INDEX ft ON t USING fts (body)")
        .unwrap();

    first.execute("BEGIN CONCURRENT").unwrap();
    second.execute("BEGIN CONCURRENT").unwrap();
    first.execute("INSERT INTO t VALUES (1, 'alpha')").unwrap();
    first.execute("COMMIT").unwrap();

    // `second` began before `first` published. Its segment rows are disjoint
    // from the winner's, so it commits even though its snapshot is older.
    second.execute("INSERT INTO t VALUES (2, 'beta')").unwrap();
    second.execute("COMMIT").unwrap();

    // The index must be readable and the base table writable from a fresh
    // connection, with both publications visible.
    let third = tmp_db.connect_limbo();
    assert_eq!(
        limbo_exec_rows(&third, "SELECT id FROM t WHERE fts_match(body, 'alpha')"),
        vec![vec![rusqlite::types::Value::Integer(1)]]
    );
    assert_eq!(
        limbo_exec_rows(&third, "SELECT id FROM t WHERE fts_match(body, 'beta')"),
        vec![vec![rusqlite::types::Value::Integer(2)]]
    );
    third.execute("INSERT INTO t VALUES (3, 'gamma')").unwrap();
    assert_eq!(
        limbo_exec_rows(&third, "SELECT id FROM t WHERE fts_match(body, 'gamma')"),
        vec![vec![rusqlite::types::Value::Integer(3)]]
    );
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[test]
fn test_fts_mvcc_different_index_writers_do_not_conflict() {
    let tmp_db = TempDatabase::builder()
        .with_db_name("fts-different-index-writers.db")
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .with_mvcc(true)
        .build();
    let first = tmp_db.connect_limbo();
    let second = tmp_db.connect_limbo();

    first
        .execute("CREATE TABLE first_docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    first
        .execute("CREATE INDEX first_fts ON first_docs USING fts(body)")
        .unwrap();
    first
        .execute("CREATE TABLE second_docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    first
        .execute("CREATE INDEX second_fts ON second_docs USING fts(body)")
        .unwrap();

    first.execute("BEGIN CONCURRENT").unwrap();
    second.execute("BEGIN CONCURRENT").unwrap();
    first
        .execute("INSERT INTO first_docs VALUES (1, 'first writer')")
        .unwrap();
    second
        .execute("INSERT INTO second_docs VALUES (2, 'second writer')")
        .unwrap();
    first.execute("COMMIT").unwrap();
    second.execute("COMMIT").unwrap();

    assert_eq!(
        limbo_exec_rows(
            &first,
            "SELECT id FROM first_docs WHERE fts_match(body, 'writer')"
        ),
        vec![vec![rusqlite::types::Value::Integer(1)]]
    );
    assert_eq!(
        limbo_exec_rows(
            &first,
            "SELECT id FROM second_docs WHERE fts_match(body, 'writer')"
        ),
        vec![vec![rusqlite::types::Value::Integer(2)]]
    );
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[test]
fn test_fts_mvcc_opposite_index_order_writers_both_commit() {
    let tmp_db = TempDatabase::builder()
        .with_db_name("fts-opposite-index-order.db")
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .with_mvcc(true)
        .build();
    let first = tmp_db.connect_limbo();
    let second = tmp_db.connect_limbo();

    first
        .execute("CREATE TABLE a(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    first
        .execute("CREATE INDEX a_fts ON a USING fts(body)")
        .unwrap();
    first
        .execute("CREATE TABLE b(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    first
        .execute("CREATE INDEX b_fts ON b USING fts(body)")
        .unwrap();

    // Two transactions write both FTS indexes in opposite order. Writers
    // take no per-index lease anymore — segment appends commute — so
    // neither order can conflict or deadlock.
    first.execute("BEGIN CONCURRENT").unwrap();
    second.execute("BEGIN CONCURRENT").unwrap();
    first
        .execute("INSERT INTO a VALUES (1, 'survives')")
        .unwrap();
    second
        .execute("INSERT INTO b VALUES (2, 'survives')")
        .unwrap();
    first
        .execute("INSERT INTO b VALUES (1, 'survives')")
        .unwrap();
    second
        .execute("INSERT INTO a VALUES (2, 'survives')")
        .unwrap();
    first.execute("COMMIT").unwrap();
    second.execute("COMMIT").unwrap();

    for table in ["a", "b"] {
        assert_eq!(
            limbo_exec_rows(
                &second,
                &format!("SELECT id FROM {table} WHERE fts_match(body, 'survives') ORDER BY id")
            ),
            vec![
                vec![rusqlite::types::Value::Integer(1)],
                vec![rusqlite::types::Value::Integer(2)],
            ],
            "both writers' documents must be searchable in {table}"
        );
    }
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[test]
fn test_fts_mvcc_savepoint_rollback_does_not_block_concurrent_writer() {
    let tmp_db = TempDatabase::builder()
        .with_db_name("fts-savepoint-concurrent-writer.db")
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .with_mvcc(true)
        .build();
    let first = tmp_db.connect_limbo();
    let second = tmp_db.connect_limbo();

    first
        .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    first
        .execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();

    first.execute("BEGIN CONCURRENT").unwrap();
    first.execute("SAVEPOINT pending_write").unwrap();
    first
        .execute("INSERT INTO docs VALUES (1, 'rolled back savepoint')")
        .unwrap();
    first.execute("ROLLBACK TO pending_write").unwrap();

    // Writers take no per-index lease, so the open transaction with a
    // rolled-back savepoint cannot block a concurrent writer.
    second.execute("BEGIN CONCURRENT").unwrap();
    second
        .execute("INSERT INTO docs VALUES (2, 'concurrent writer')")
        .unwrap();
    second.execute("COMMIT").unwrap();

    // The first transaction continues past its savepoint and commits; the
    // rolled-back document must not survive anywhere.
    first
        .execute("INSERT INTO docs VALUES (3, 'kept after savepoint')")
        .unwrap();
    first.execute("COMMIT").unwrap();

    assert_eq!(
        limbo_exec_rows(&second, "SELECT id FROM docs ORDER BY id"),
        vec![
            vec![rusqlite::types::Value::Integer(2)],
            vec![rusqlite::types::Value::Integer(3)],
        ]
    );
    assert!(limbo_exec_rows(
        &second,
        "SELECT id FROM docs WHERE fts_match(body, 'savepoint') AND id = 1"
    )
    .is_empty());
    assert_eq!(
        limbo_exec_rows(
            &second,
            "SELECT id FROM docs WHERE fts_match(body, 'concurrent')"
        ),
        vec![vec![rusqlite::types::Value::Integer(2)]]
    );
    assert_eq!(
        limbo_exec_rows(&second, "SELECT id FROM docs WHERE fts_match(body, 'kept')"),
        vec![vec![rusqlite::types::Value::Integer(3)]]
    );
}

/// A merge holds its segments through the row deletes of its transaction.
/// Closing the connection mid-transaction rolls those deletes back, so a
/// later merge gets the segments.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[test]
fn fts_mvcc_connection_close_releases_claimed_segments() {
    let tmp_db = TempDatabase::builder()
        .with_db_name("fts-close-claimed-segments.db")
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .with_mvcc(true)
        .build();
    let first = tmp_db.connect_limbo();
    let second = tmp_db.connect_limbo();

    first
        .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    first
        .execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    for id in 0..3 {
        first
            .execute(format!("INSERT INTO docs VALUES ({id}, 'merge fodder')"))
            .unwrap();
    }

    // Claim every segment mid-transaction, then close without committing:
    // the abandoned claim must not starve later merges.
    first.execute("BEGIN CONCURRENT").unwrap();
    first.execute("OPTIMIZE INDEX docs_fts").unwrap();
    first.close().unwrap();

    second.execute("OPTIMIZE INDEX docs_fts").unwrap();
    assert_eq!(
        limbo_exec_rows(
            &second,
            "SELECT count(*) FROM docs WHERE fts_match(body, 'merge')"
        ),
        vec![vec![rusqlite::types::Value::Integer(3)]]
    );
    assert_eq!(
        fts_stats_in_txn(&tmp_db, &second, "docs", "docs_fts").segment_count,
        Some(1),
        "the second connection's merge must run after the holder closed"
    );
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test(mvcc)]
fn test_fts_mvcc_recovery(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES (1, 'logical recovery'), (2, 'logical recovery')")
        .unwrap();

    let path = tmp_db.path.clone();
    let io = tmp_db.io.clone();
    let opts = tmp_db.db_opts;
    let flags = tmp_db.db_flags;
    conn.close().unwrap();
    drop(conn);
    drop(tmp_db);

    let db = turso_core::Database::open_file_with_flags(
        io.clone(),
        path.to_str().unwrap(),
        flags,
        opts,
        None,
        std::sync::Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'recovery') ORDER BY id"
        ),
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(2)],
        ]
    );

    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    conn.close().unwrap();
    drop(conn);
    drop(db);

    let db = turso_core::Database::open_file_with_flags(
        io,
        path.to_str().unwrap(),
        flags,
        opts,
        None,
        std::sync::Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'recovery') ORDER BY id"
        ),
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(2)],
        ]
    );
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test(mvcc)]
fn test_fts_renames_keep_weights_and_queries_working(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, a TEXT, b TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(a, b) WITH (weights = 'a=10.0,b=1.0')")
        .unwrap();
    // Without the weight on column a, row 2 ranks above row 1
    conn.execute(
        "INSERT INTO docs VALUES \
         (1, 'needle hay hay hay', ''), (2, '', 'needle'), (3, '', 'hay hay hay hay hay hay')",
    )
    .unwrap();
    conn.execute(r#"ALTER TABLE docs RENAME COLUMN a TO "my col""#)
        .unwrap();
    conn.execute("ALTER TABLE docs ALTER COLUMN b TO body TEXT")
        .unwrap();

    assert_eq!(
        limbo_exec_rows(
            &conn,
            r#"SELECT id FROM docs WHERE fts_match("my col", body, 'needle') ORDER BY fts_score("my col", body, 'needle') DESC"#
        ),
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(2)],
        ]
    );
    assert_eq!(
        limbo_exec_rows(
            &conn,
            r#"SELECT id FROM docs WHERE fts_match("my col", body, 'body:needle')"#
        ),
        vec![vec![rusqlite::types::Value::Integer(2)]]
    );
    conn.execute("INSERT INTO docs VALUES (4, 'fresh', '')")
        .unwrap();
    assert_eq!(
        limbo_exec_rows(
            &conn,
            r#"SELECT id FROM docs WHERE fts_match("my col", body, 'fresh')"#
        ),
        vec![vec![rusqlite::types::Value::Integer(4)]]
    );

    conn.execute(r#"ALTER TABLE docs RENAME TO "my docs""#)
        .unwrap();

    let path = tmp_db.path.clone();
    let opts = tmp_db.db_opts;
    let flags = tmp_db.db_flags;
    let mvcc = tmp_db.enable_mvcc;
    conn.close().unwrap();
    drop(conn);
    drop(tmp_db);
    let tmp_db = TempDatabase::builder()
        .with_db_path(&path)
        .with_opts(opts)
        .with_flags(flags)
        .with_mvcc(mvcc)
        .build();
    let conn = tmp_db.connect_limbo();

    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT sql FROM sqlite_schema WHERE name = 'docs_fts'"
        ),
        vec![vec![rusqlite::types::Value::Text(
            r#"CREATE INDEX docs_fts ON "my docs" USING fts ("my col", body) WITH (weights = 'my col=10.0,body=1.0')"#
                .to_string()
        )]]
    );
    assert_eq!(
        limbo_exec_rows(
            &conn,
            r#"SELECT id FROM "my docs" WHERE fts_match("my col", body, 'needle') ORDER BY fts_score("my col", body, 'needle') DESC"#
        ),
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(2)],
        ]
    );
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test(mvcc)]
fn test_fts_rename_column_to_name_fts_cannot_use_fails(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, a TEXT, b TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(a, b) WITH (weights = 'a=10.0')")
        .unwrap();
    let schema = "SELECT sql FROM sqlite_schema WHERE name IN ('docs', 'docs_fts') ORDER BY name";
    let schema_before = limbo_exec_rows(&conn, schema);

    conn.execute("BEGIN").unwrap();
    let error = conn
        .execute(r#"ALTER TABLE docs RENAME COLUMN a TO "a,c""#)
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("the name cannot be written in FTS weights"),
        "{error}"
    );
    let error = conn
        .execute(r#"ALTER TABLE docs RENAME COLUMN a TO "-x""#)
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains(r#"FTS cannot index a column named "-x""#),
        "{error}"
    );
    conn.execute("COMMIT").unwrap();
    assert_eq!(limbo_exec_rows(&conn, schema), schema_before);

    conn.execute("INSERT INTO docs VALUES (1, 'hello', 'x')")
        .unwrap();
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT id FROM docs WHERE fts_match(a, b, 'hello')"),
        vec![vec![rusqlite::types::Value::Integer(1)]]
    );
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[test]
fn fts_reopen_after_crash_shaped_drop_recovers_all_generations() {
    // Crash-shaped: the database handle is dropped without close(), so no
    // final checkpoint runs. Recovery must serve both the checkpointed
    // generation (in the main file) and the WAL-only generation.
    for mvcc in [false, true] {
        let mut builder = TempDatabase::builder()
            .with_opts(turso_core::DatabaseOpts::new().with_index_method(true));
        if mvcc {
            builder = builder.with_mvcc(true);
        }
        let tmp_db = builder.build();
        let conn = tmp_db.connect_limbo();
        conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
            .unwrap();
        conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
            .unwrap();
        conn.execute("INSERT INTO docs VALUES (1, 'checkpointed generation')")
            .unwrap();
        conn.execute("PRAGMA wal_checkpoint(FULL)").unwrap();
        conn.execute("INSERT INTO docs VALUES (2, 'walonly generation')")
            .unwrap();

        let path = tmp_db.path.clone();
        let opts = tmp_db.db_opts;
        let flags = tmp_db.db_flags;
        drop(conn);
        drop(tmp_db);

        let reopened = TempDatabase::builder()
            .with_db_path(&path)
            .with_opts(opts)
            .with_flags(flags)
            .with_mvcc(mvcc)
            .build();
        let conn = reopened.connect_limbo();
        for (token, id) in [("checkpointed", 1i64), ("walonly", 2)] {
            assert_eq!(
                limbo_exec_rows(
                    &conn,
                    &format!("SELECT id FROM docs WHERE fts_match(body, '{token}')")
                ),
                vec![vec![rusqlite::types::Value::Integer(id)]],
                "mvcc={mvcc}: generation '{token}' lost across a crash-shaped reopen"
            );
        }
    }
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[test]
fn fts_checkpoint_modes_preserve_index_content() {
    for mvcc in [false, true] {
        let opts = turso_core::DatabaseOpts::new()
            .with_index_method(true)
            .with_experimental_mvcc_passive_checkpoint(true);
        let mut builder = TempDatabase::builder().with_opts(opts);
        if mvcc {
            builder = builder.with_mvcc(true);
        }
        let tmp_db = builder.build();
        let conn = tmp_db.connect_limbo();
        conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
            .unwrap();
        conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
            .unwrap();

        let cases = [
            ("PASSIVE", "checkpointalpha"),
            ("FULL", "checkpointbravo"),
            ("RESTART", "checkpointcharlie"),
            ("TRUNCATE", "checkpointdelta"),
        ];
        for (id, (mode, token)) in cases.into_iter().enumerate() {
            let id = id as i64 + 1;
            conn.execute(format!("INSERT INTO docs VALUES ({id}, '{token}')"))
                .unwrap();
            conn.execute(format!("PRAGMA wal_checkpoint({mode})"))
                .unwrap();

            for (visible_id, (_, visible_token)) in cases.iter().take(id as usize).enumerate() {
                let visible_id = visible_id as i64 + 1;
                assert_eq!(
                    limbo_exec_rows(
                        &conn,
                        &format!("SELECT id FROM docs WHERE fts_match(body, '{visible_token}')")
                    ),
                    vec![vec![rusqlite::types::Value::Integer(visible_id)]],
                    "{mode} checkpoint lost FTS generation {visible_id}"
                );
            }
        }
    }
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[test]
fn test_fts_passive_checkpoint_preserves_pinned_reader() {
    for mvcc in [false, true] {
        let opts = turso_core::DatabaseOpts::new()
            .with_index_method(true)
            .with_experimental_mvcc_passive_checkpoint(true);
        let mut builder = TempDatabase::builder().with_opts(opts);
        if mvcc {
            builder = builder.with_mvcc(true);
        }
        let tmp_db = builder.build();
        let writer = tmp_db.connect_limbo();
        let reader = tmp_db.connect_limbo();
        writer
            .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
            .unwrap();
        writer
            .execute("CREATE INDEX docs_fts ON docs USING fts(body)")
            .unwrap();
        writer
            .execute("INSERT INTO docs VALUES (1, 'pinned generation')")
            .unwrap();

        reader.execute("BEGIN").unwrap();
        assert_eq!(
            limbo_exec_rows(
                &reader,
                "SELECT id FROM docs WHERE fts_match(body, 'pinned')"
            ),
            vec![vec![rusqlite::types::Value::Integer(1)]]
        );

        writer
            .execute("INSERT INTO docs VALUES (2, 'new generation')")
            .unwrap();
        if let Err(error) = writer.execute("PRAGMA wal_checkpoint(PASSIVE)") {
            assert!(
                matches!(error, turso_core::LimboError::Busy),
                "passive checkpoint returned unexpected error in {} mode: {error}",
                if mvcc { "MVCC" } else { "WAL" }
            );
        }
        assert!(
            limbo_exec_rows(&reader, "SELECT id FROM docs WHERE fts_match(body, 'new')").is_empty(),
            "a checkpoint must not move a pinned reader to the new FTS manifest"
        );
        reader.execute("COMMIT").unwrap();

        assert_eq!(
            limbo_exec_rows(&reader, "SELECT id FROM docs WHERE fts_match(body, 'new')"),
            vec![vec![rusqlite::types::Value::Integer(2)]],
            "the next transaction must observe the post-checkpoint manifest"
        );
    }
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_switch_to_mvcc(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES (1, 'before switch')")
        .unwrap();

    conn.pragma_update("journal_mode", "'mvcc'").unwrap();
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT id FROM docs WHERE fts_match(body, 'switch')"),
        vec![vec![rusqlite::types::Value::Integer(1)]]
    );

    conn.execute("UPDATE docs SET body = 'updated after transition' WHERE id = 1")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES (2, 'inserted after transition')")
        .unwrap();
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'transition') ORDER BY id"
        ),
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(2)],
        ]
    );
    assert!(
        limbo_exec_rows(&conn, "SELECT id FROM docs WHERE fts_match(body, 'switch')").is_empty()
    );

    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'transition') ORDER BY id"
        )
        .len(),
        2
    );

    conn.pragma_update("journal_mode", "'wal'").unwrap();
    conn.execute("UPDATE docs SET body = 'returned to wal' WHERE id = 1")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES (3, 'created in wal')")
        .unwrap();
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'wal') ORDER BY id"
        ),
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(3)],
        ],
        "FTS state must survive the MVCC-to-WAL transition"
    );
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test(init_sql = "CREATE TABLE docs(id INTEGER PRIMARY KEY, title TEXT, body TEXT)")]
fn test_fts_optimize_index(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    // Create FTS index
    conn.execute("CREATE INDEX fts_docs ON docs USING fts (title, body)")
        .unwrap();

    // Insert multiple batches of documents to create multiple segments
    for i in 0..10 {
        conn.execute(format!(
            "INSERT INTO docs VALUES ({i}, 'Document {i}', 'Content about topic {i} with keywords')",
        ))
        .unwrap();
    }

    // Verify documents are searchable
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM docs WHERE fts_match(title, body, 'Document')",
    );
    assert_eq!(rows.len(), 10, "Should find all 10 documents");

    // Open an independent cursor so the catalog is reconstructed from the
    // physical backing B-tree rather than inherited from an attachment cache.
    #[cfg(feature = "test_helper")]
    let stats_before_optimize = fts_test_stats(
        &tmp_db,
        &conn,
        "docs",
        "fts_docs",
        &[("title", 1), ("body", 2)],
    );
    #[cfg(feature = "test_helper")]
    assert_eq!(
        stats_before_optimize.segment_count,
        Some(10),
        "each single-row commit publishes one immutable segment; merges run only in OPTIMIZE"
    );

    // Run OPTIMIZE INDEX on specific index
    conn.execute("OPTIMIZE INDEX fts_docs").unwrap();
    #[cfg(feature = "test_helper")]
    let stats_after_optimize = fts_test_stats(
        &tmp_db,
        &conn,
        "docs",
        "fts_docs",
        &[("title", 1), ("body", 2)],
    );
    #[cfg(feature = "test_helper")]
    assert_eq!(stats_after_optimize.segment_count, Some(1));
    #[cfg(feature = "test_helper")]
    assert!(
        stats_after_optimize.storage_file_count < stats_before_optimize.storage_file_count,
        "optimize must physically remove obsolete segment files: \
         before={}, after={}",
        stats_before_optimize.storage_file_count,
        stats_after_optimize.storage_file_count
    );

    // Verify documents are still searchable after optimize
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM docs WHERE (title, body) MATCH 'Document'",
    );
    assert_eq!(
        rows.len(),
        10,
        "Should still find all 10 documents after optimize"
    );

    // Verify content is correct
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM docs WHERE (title, body) MATCH 'topic'",
    );
    assert_eq!(rows.len(), 10, "Should find all documents with 'topic'");
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test(init_sql = "CREATE TABLE articles(id INTEGER PRIMARY KEY, title TEXT)")]
fn test_fts_optimize_all_indexes(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    // Create second table manually
    conn.execute("CREATE TABLE posts(id INTEGER PRIMARY KEY, content TEXT)")
        .unwrap();

    // Create FTS indexes on multiple tables
    conn.execute("CREATE INDEX fts_articles ON articles USING fts (title)")
        .unwrap();
    conn.execute("CREATE INDEX fts_posts ON posts USING fts (content)")
        .unwrap();

    // Insert data
    conn.execute("INSERT INTO articles VALUES (1, 'Rust Programming')")
        .unwrap();
    conn.execute("INSERT INTO articles VALUES (2, 'Python Guide')")
        .unwrap();
    conn.execute("INSERT INTO posts VALUES (1, 'Learning Rust is fun')")
        .unwrap();
    conn.execute("INSERT INTO posts VALUES (2, 'Advanced Rust patterns')")
        .unwrap();

    // Run OPTIMIZE INDEX without specifying index name (optimizes all)
    conn.execute("OPTIMIZE INDEX").unwrap();

    // Verify all indexes still work
    let rows = limbo_exec_rows(
        &conn,
        "SELECT id FROM articles WHERE fts_match(title, 'Rust')",
    );
    assert_eq!(rows.len(), 1, "Should find Rust article");

    let rows = limbo_exec_rows(&conn, "SELECT id FROM posts WHERE content MATCH 'Rust'");
    assert_eq!(rows.len(), 2, "Should find both Rust posts");
}

/// Test that FTS functions work with column arguments in any order.
/// The index is created with columns (title, body), but queries should work
/// with fts_match(body, title, ...) as well as fts_match(title, body, ...).
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_column_order_agnostic(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    // Create table and FTS index with columns in order (title, body)
    conn.execute("CREATE TABLE articles(id INTEGER PRIMARY KEY, title TEXT, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX fts_articles ON articles USING fts (title, body)")
        .unwrap();

    // Insert test data - use 'database' in both articles 1 and 3
    conn.execute(
        "INSERT INTO articles VALUES (1, 'Database Design', 'Learn about database systems')",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO articles VALUES (2, 'Web Development', 'Building modern web applications')",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO articles VALUES (3, 'SQL Basics', 'Introduction to database and SQL')",
    )
    .unwrap();

    // Test standard column order: (title, body)
    let rows_standard = limbo_exec_rows(
        &conn,
        "SELECT id FROM articles WHERE (title, body) MATCH 'database'",
    );
    assert_that!(rows_standard)
        .named("ids for the standard column order")
        .column(0)
        .contains_exactly_in_any_order([Cell::from(1), Cell::from(3)]);

    // Test reversed column order: (body, title)
    // This should work with column-order-agnostic matching
    let rows_reversed = limbo_exec_rows(
        &conn,
        "SELECT id FROM articles WHERE (body, title) MATCH 'database'",
    );
    assert_that!(rows_reversed)
        .named("ids for the reversed column order")
        .column(0)
        .contains_exactly_in_any_order([Cell::from(1), Cell::from(3)]);

    // Test fts_score with reversed column order
    let rows_score_reversed = limbo_exec_rows(
        &conn,
        "SELECT id, fts_score(body, title, 'database') as score FROM articles WHERE (body, title) MATCH 'database' ORDER BY score DESC",
    );
    assert_that!(rows_score_reversed)
        .named("fts_score rows for the reversed column order")
        .has_length(2);
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn fts_argument_dependencies_own_row(tmp_db: TempDatabase) {
    let conn = fts_argument_dependencies_fixture(&tmp_db);
    let direct = limbo_exec_rows(&conn, "SELECT id FROM d WHERE fts_match(body, body)");
    let nested = limbo_exec_rows(
        &conn,
        "SELECT id FROM d WHERE fts_match(body, coalesce(body, 'database'))",
    );
    assert_eq!(
        direct,
        vec![row![1], row![2], row![3]],
        "coalesce result: {nested:?}"
    );
    assert_eq!(nested, vec![row![1], row![2], row![3]]);
    for argument in ["body", "coalesce(body, 'database')"] {
        let plan = limbo_exec_rows(
            &conn,
            &format!("EXPLAIN QUERY PLAN SELECT id FROM d WHERE fts_match(body, {argument})"),
        );
        assert_that!(plan).has_step_containing("QUERY INDEX METHOD fts");
    }
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn fts_argument_dependencies_later_table(tmp_db: TempDatabase) {
    let conn = fts_argument_dependencies_fixture(&tmp_db);
    let query = "SELECT q.rowid, d.id FROM d CROSS JOIN q
                 WHERE fts_match(d.body, q.term) ORDER BY q.rowid, d.id";
    assert_eq!(
        limbo_exec_rows(&conn, query),
        vec![
            row![1, 1],
            row![1, 3],
            row![3, 2],
            row![3, 3],
            row![4, 1],
            row![4, 3]
        ]
    );
    let plan = limbo_exec_rows(&conn, &format!("EXPLAIN QUERY PLAN {query}"));
    assert_that!(plan).has_step_containing("QUERY INDEX METHOD fts");
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test(mvcc)]
fn fts_argument_dependencies_indexed_predicate(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    for sql in [
        "CREATE TABLE d(id INTEGER PRIMARY KEY, body, term)",
        "CREATE INDEX fx ON d USING fts(body)",
        "CREATE INDEX source ON d(body, term)",
        "INSERT INTO d VALUES
         (1, 'database', 'sql'),
         (2, 'sql', 'sql'),
         (3, 'database sql', 'database NOT sql'),
         (4, 'database', 'database NOT sql'),
         (5, 'database sql', 'database AND sql'),
         (6, 'nothing', 'database'),
         (7, NULL, 'database'),
         (8, 'database', NULL)",
    ] {
        conn.execute(sql).unwrap();
    }
    for source in ["d", "d INDEXED BY source"] {
        let query = format!("SELECT id FROM {source} WHERE fts_match(body, term) ORDER BY id");
        assert_eq!(
            limbo_exec_rows(&conn, &query),
            vec![row![2], row![4], row![5]]
        );
        assert_fts_indexed_predicate(&conn, &query);
    }
    let query = "SELECT id FROM d WHERE fts_match(body, (SELECT term)) ORDER BY id";
    assert_eq!(
        limbo_exec_rows(&conn, query),
        vec![row![2], row![4], row![5]]
    );
    assert_fts_indexed_predicate(&conn, query);
    let query = "SELECT id FROM d WHERE fts_match(body, term) ORDER BY id DESC LIMIT 1 OFFSET 1";
    assert_eq!(limbo_exec_rows(&conn, query), vec![row![4]]);
    assert_fts_indexed_predicate(&conn, query);
    let query = "SELECT id FROM d WHERE id = 3 AND fts_match(body, term)";
    assert!(limbo_exec_rows(&conn, query).is_empty());
    assert_fts_indexed_predicate(&conn, query);

    conn.execute("INSERT INTO d VALUES(9, 'database NOT sql', 'unused')")
        .unwrap();
    let query = "SELECT id FROM d WHERE id = 9 AND fts_match(body, body)";
    assert!(limbo_exec_rows(&conn, query).is_empty());
    assert_fts_indexed_predicate(&conn, query);

    let query = "SELECT id FROM d WHERE fts_match(body, 'database')
                 AND fts_match(body, term) ORDER BY id";
    assert_eq!(limbo_exec_rows(&conn, query), vec![row![4], row![5]]);
    assert_fts_indexed_predicate(&conn, query);

    conn.execute("CREATE TABLE q(id)").unwrap();
    conn.execute("INSERT INTO q VALUES(3), (4), (10)").unwrap();
    let query = "SELECT q.id, d.id FROM q LEFT JOIN d
                 ON d.id = q.id AND fts_match(d.body, d.term) ORDER BY q.id";
    assert_eq!(
        limbo_exec_rows(&conn, query),
        vec![row![3, NULL], row![4, 4], row![10, NULL]]
    );
    assert_fts_indexed_predicate(&conn, query);

    conn.execute("BEGIN").unwrap();
    conn.execute("UPDATE d SET body = 'changed' WHERE fts_match(body, term)")
        .unwrap();
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT id FROM d WHERE body = 'changed' ORDER BY id"),
        vec![row![2], row![4], row![5]]
    );
    conn.execute("ROLLBACK").unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("DELETE FROM d WHERE fts_match(body, term)")
        .unwrap();
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT id FROM d ORDER BY id"),
        vec![row![1], row![3], row![6], row![7], row![8], row![9]]
    );
    conn.execute("ROLLBACK").unwrap();
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn fts_argument_dependencies_hash_join(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    for sql in [
        "CREATE TABLE d(id INTEGER PRIMARY KEY, body, term)",
        "CREATE INDEX fx ON d USING fts(body)",
        "INSERT INTO d VALUES
         (41, 'database sql', 'database NOT sql'),
         (62, 'database', 'database NOT sql'),
         (83, 'sql', 'sql')",
        "CREATE TABLE q(term)",
        "INSERT INTO q VALUES('database NOT sql'), ('missing')",
    ] {
        conn.execute(sql).unwrap();
    }
    let query = "SELECT d.body, q.term FROM d JOIN q ON d.term = q.term
                 WHERE fts_match(d.body, d.term) ORDER BY d.body";
    assert_eq!(
        limbo_exec_rows(&conn, query),
        vec![row!["database", "database NOT sql"]]
    );
    assert_that!(limbo_exec_rows(
        &conn,
        &format!("EXPLAIN QUERY PLAN {query}")
    ))
    .has_step_containing("HASH JOIN");
    assert_fts_indexed_predicate(&conn, query);

    // The FULL JOIN's unmatched q rows have a NULL d, so the WHERE term cannot
    // use the FTS index for d, and fts_match has no direct evaluation. SQLite
    // fails the same way: "unable to use function MATCH in the requested context".
    let error = conn
        .prepare(
            "SELECT d.body, q.term FROM d FULL JOIN q ON d.term = q.term
             WHERE fts_match(d.body, d.term)",
        )
        .expect_err("fts_match on the left table of a FULL JOIN must fail");
    assert!(
        error.to_string().contains("requires an FTS index query"),
        "{error}"
    );
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
fn assert_fts_indexed_predicate(conn: &Arc<turso_core::Connection>, query: &str) {
    let bytecode = limbo_exec_rows(conn, &format!("EXPLAIN {query}"));
    assert!(
        bytecode
            .iter()
            .any(|row| row[1] == rusqlite::types::Value::Text("IndexMethodQuery".into())),
        "{bytecode:?}"
    );
    assert!(
        !bytecode.iter().any(
            |row| row[1] == rusqlite::types::Value::Text("Function".into())
                && row[5] == rusqlite::types::Value::Text("fts_match".into())
        ),
        "{bytecode:?}"
    );
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn fts_argument_dependencies_outer_rows(tmp_db: TempDatabase) {
    let conn = fts_argument_dependencies_fixture(&tmp_db);
    for from in ["q CROSS JOIN d", "d JOIN q"] {
        let query = format!(
            "SELECT q.rowid, d.id FROM {from}
                             WHERE fts_match(d.body, coalesce(q.term, 'missing'))
                             ORDER BY q.rowid, d.id"
        );
        assert_eq!(
            limbo_exec_rows(&conn, &query),
            vec![
                row![1, 1],
                row![1, 3],
                row![3, 2],
                row![3, 3],
                row![4, 1],
                row![4, 3]
            ],
            "{from}"
        );
        let plan = limbo_exec_rows(&conn, &format!("EXPLAIN QUERY PLAN {query}"));
        assert_that!(plan).has_table_access_order(["q", "fts"]);
    }
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
fn fts_argument_dependencies_fixture(tmp_db: &TempDatabase) -> Arc<turso_core::Connection> {
    let conn = tmp_db.connect_limbo();
    for sql in [
        "CREATE TABLE d(id INTEGER PRIMARY KEY, body)",
        "CREATE INDEX fx ON d USING fts(body)",
        "INSERT INTO d VALUES(1, 'database'), (2, 'sql'), (3, 'database sql')",
        "CREATE TABLE q(term)",
        "INSERT INTO q VALUES('database'), ('missing'), ('sql'), ('database')",
    ] {
        conn.execute(sql).unwrap();
    }
    conn
}

/// Test that FTS works with JOINS
/// This tests the removal of the single-table restriction for custom index methods.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_with_join(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    // Create tables
    conn.execute(
        "CREATE TABLE articles(id INTEGER PRIMARY KEY, title TEXT, body TEXT, author_id INTEGER)",
    )
    .unwrap();
    conn.execute("CREATE TABLE authors(id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();

    // Create FTS index on articles
    conn.execute("CREATE INDEX fts_articles ON articles USING fts (title, body)")
        .unwrap();

    // Insert authors
    conn.execute("INSERT INTO authors VALUES (1, 'Alice')")
        .unwrap();
    conn.execute("INSERT INTO authors VALUES (2, 'Bob')")
        .unwrap();
    conn.execute("INSERT INTO authors VALUES (3, 'Charlie')")
        .unwrap();

    // Insert articles with author references - use 'database' consistently
    conn.execute(
        "INSERT INTO articles VALUES (1, 'Database Design', 'Learn about database systems', 1)",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO articles VALUES (2, 'Web Development', 'Building modern web applications', 2)",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO articles VALUES (3, 'SQL Basics', 'Introduction to database and SQL', 1)",
    )
    .unwrap();
    conn.execute("INSERT INTO articles VALUES (4, 'API Design', 'RESTful API best practices', 3)")
        .unwrap();

    // Test FTS with JOIN - find articles about 'database' with author names
    let rows = limbo_exec_rows(
        &conn,
        "SELECT a.id, a.title, u.name FROM articles a JOIN authors u ON a.author_id = u.id WHERE (a.title, a.body) MATCH 'database'",
    );
    assert_that!(rows.clone())
        .named("ids of articles about database")
        .column(0)
        .contains_exactly_in_any_order([Cell::from(1), Cell::from(3)]);
    assert_that!(rows)
        .named("author names of articles about database")
        .column(2)
        .contains_only([Cell::from("Alice")]);

    // Test FTS with JOIN and additional WHERE conditions
    let rows = limbo_exec_rows(
        &conn,
        "SELECT a.id, a.title, u.name FROM articles a JOIN authors u ON a.author_id = u.id WHERE (a.title, a.body) MATCH 'web' AND u.name = 'Bob'",
    );
    // Article 2 is Web Development, by Bob.
    assert_that!(rows)
        .named("ids of articles about web by Bob")
        .column(0)
        .single_element()
        .is_equal_to(Cell::from(2));
}

/// Test FTS with LEFT JOIN to ensure outer joins work correctly with FTS.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_with_left_join(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    // Create tables
    conn.execute(
        "CREATE TABLE posts(id INTEGER PRIMARY KEY, title TEXT, content TEXT, category_id INTEGER)",
    )
    .unwrap();
    conn.execute("CREATE TABLE categories(id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();

    // Create FTS index
    conn.execute("CREATE INDEX fts_posts ON posts USING fts (title, content)")
        .unwrap();

    // Insert categories
    conn.execute("INSERT INTO categories VALUES (1, 'Technology')")
        .unwrap();
    conn.execute("INSERT INTO categories VALUES (2, 'Science')")
        .unwrap();

    // Insert posts - some with category, some without (NULL category_id)
    conn.execute(
        "INSERT INTO posts VALUES (1, 'Rust Programming', 'Systems programming with Rust', 1)",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO posts VALUES (2, 'Python Basics', 'Introduction to Python programming', 1)",
    )
    .unwrap();
    conn.execute("INSERT INTO posts VALUES (3, 'Rust in Nature', 'How rust affects metal', 2)")
        .unwrap();
    conn.execute(
        "INSERT INTO posts VALUES (4, 'Uncategorized Rust', 'A post about Rust without category', NULL)",
    )
    .unwrap();

    // Test FTS with LEFT JOIN - should include post without category
    let rows = limbo_exec_rows(
        &conn,
        "SELECT p.id, p.title, c.name FROM posts p LEFT JOIN categories c ON p.category_id = c.id WHERE fts_match(p.title, p.content, 'Rust')",
    );
    // Post 4 is the uncategorized one.
    assert_that!(rows.clone())
        .named("ids of posts about Rust")
        .column(0)
        .contains_exactly_in_any_order([Cell::from(1), Cell::from(3), Cell::from(4)]);
    assert_that!(rows)
        .named("category names of posts about Rust")
        .column(2)
        .filtered_on(|category| *category == NULL)
        .has_length(1);
}

/// Test that FTS participates in join order optimization.
/// Uses EXPLAIN QUERY PLAN to verify the actual join order and that FTS is used.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_join_order_optimization(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    // Create a small authors table and a larger articles table
    conn.execute("CREATE TABLE authors(id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    conn.execute(
        "CREATE TABLE articles(id INTEGER PRIMARY KEY, title TEXT, body TEXT, author_id INTEGER)",
    )
    .unwrap();

    // Create FTS index on articles
    conn.execute("CREATE INDEX fts_articles ON articles USING fts (title, body)")
        .unwrap();

    // Insert a few authors (small table)
    for i in 1..=5 {
        conn.execute(format!("INSERT INTO authors VALUES ({i}, 'Author{i}')"))
            .unwrap();
    }
    // so we use real statistics
    conn.execute("ANALYZE").unwrap();

    // Insert many articles (larger table) - more than authors to show cardinality difference
    for i in 1..=50 {
        let author_id = (i % 5) + 1;
        let (title, body) = if i % 10 == 0 {
            // Every 10th article is about database
            (
                format!("Database Article {i}"),
                "Content about database systems and SQL".to_string(),
            )
        } else {
            (
                format!("General Article {i}"),
                "General content about various topics".to_string(),
            )
        };
        conn.execute(format!(
            "INSERT INTO articles VALUES ({i}, '{title}', '{body}', {author_id})"
        ))
        .unwrap();
    }

    let query = "SELECT a.id, a.title, u.name FROM articles a JOIN authors u ON a.author_id = u.id WHERE fts_match(a.title, a.body, 'database')";
    let eqp_rows = limbo_exec_rows(&conn, &format!("EXPLAIN QUERY PLAN {query}"));

    assert_that!(&eqp_rows)
        .described_as("the FTS index method must drive the join, with authors second")
        .has_table_access_order(["fts", "u"]);
    assert_that!(eqp_rows)
        .described_as("the optimizer must use the FTS index")
        .column(3)
        .any_satisfies(is_fts_lookup);

    // Execute the query and verify results
    let rows = limbo_exec_rows(&conn, query);

    assert_that!(rows)
        .described_as("every match must carry its author name")
        .has_length(5)
        .column(2)
        .all_satisfy(
            |name| matches!(name, rusqlite::types::Value::Text(n) if n.starts_with("Author")),
        );

    let query2 = "SELECT a.id, a.title, u.name FROM authors u JOIN articles a ON u.id = a.author_id WHERE fts_match(a.title, a.body, 'database')";
    let eqp_rows2 = limbo_exec_rows(&conn, &format!("EXPLAIN QUERY PLAN {query2}"));

    assert_that!(eqp_rows2)
        .described_as("the FTS index must still be used with the table order reversed")
        .column(3)
        .any_satisfies(is_fts_lookup);

    assert_that!(limbo_exec_rows(&conn, query2))
        .described_as("the reversed table order must find the same 5 articles")
        .has_length(5);
}

/// Test FTS with multiple joins to verify cost-based optimization works
/// with more complex join patterns.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_multi_table_join(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    // Create three tables: categories, authors, articles
    conn.execute("CREATE TABLE categories(id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    conn.execute("CREATE TABLE authors(id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    conn.execute(
        "CREATE TABLE articles(id INTEGER PRIMARY KEY, title TEXT, body TEXT, author_id INTEGER, category_id INTEGER)",
    )
    .unwrap();

    // Create FTS index on articles
    conn.execute("CREATE INDEX fts_articles ON articles USING fts (title, body)")
        .unwrap();

    // Insert categories
    conn.execute("INSERT INTO categories VALUES (1, 'Technology')")
        .unwrap();
    conn.execute("INSERT INTO categories VALUES (2, 'Science')")
        .unwrap();
    conn.execute("INSERT INTO categories VALUES (3, 'Arts')")
        .unwrap();

    // Insert authors
    conn.execute("INSERT INTO authors VALUES (1, 'Alice')")
        .unwrap();
    conn.execute("INSERT INTO authors VALUES (2, 'Bob')")
        .unwrap();

    // Insert articles
    conn.execute(
        "INSERT INTO articles VALUES (1, 'Database Systems', 'Introduction to database management', 1, 1)",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO articles VALUES (2, 'Machine Learning', 'AI and neural networks', 2, 2)",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO articles VALUES (3, 'SQL Performance', 'Optimizing database queries', 1, 1)",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO articles VALUES (4, 'Modern Art', 'Contemporary art movements', 2, 3)",
    )
    .unwrap();

    // Test three-way join with FTS
    let rows = limbo_exec_rows(
        &conn,
        "SELECT a.title, u.name, c.name FROM articles a \
         JOIN authors u ON a.author_id = u.id \
         JOIN categories c ON a.category_id = c.id \
         WHERE (a.title, a.body) MATCH 'database'",
    );

    // Should find 2 articles about database (articles 1 and 3)
    assert_that!(rows)
        .named("titles of articles about database")
        .column(0)
        .contains_exactly_in_any_order([
            Cell::from("Database Systems"),
            Cell::from("SQL Performance"),
        ]);
}

/// Regression test for issue 7522: a rolled-back transaction containing FTS
/// writes and OPTIMIZE INDEX must not leave the shared directory cache
/// pointing at segment files whose BTree rows were rolled back. Before the
/// fix, the next write against the index failed with
/// `FileDoesNotExist("<uuid>.term")`.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[test]
fn fts_rolled_back_optimize_does_not_leak_segment_state() {
    let _ = env_logger::try_init();
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .build();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, x TEXT, f TEXT, b BLOB)")
        .unwrap();
    conn.execute("CREATE INDEX idx ON t USING fts(f)").unwrap();
    conn.execute(
        "INSERT INTO t(id,x,f,b) VALUES (270323, 'x', 'optimize', X'01'), (-596572, NULL, 'foo', X'02')",
    )
    .unwrap();

    conn.execute("BEGIN").unwrap();
    conn.execute("UPDATE t SET b=X'D9', f='rust token full search text search rollback'")
        .unwrap();
    conn.execute("OPTIMIZE INDEX idx").unwrap();
    conn.execute("ROLLBACK").unwrap();

    // Writes after the rollback must see the pre-transaction index state.
    conn.execute("INSERT INTO t(id) VALUES (32378), (NULL), (524997)")
        .unwrap();
    conn.execute("DELETE FROM t WHERE x").unwrap();

    // The rolled-back UPDATE must not be searchable; the surviving row is.
    let hits = limbo_exec_rows(&conn, "SELECT id FROM t WHERE f MATCH 'foo'");
    assert_eq!(
        hits.len(),
        1,
        "pre-transaction document must remain searchable"
    );
    let rolled_back = limbo_exec_rows(&conn, "SELECT id FROM t WHERE f MATCH 'rollback'");
    assert!(
        rolled_back.is_empty(),
        "rolled-back document must not be searchable"
    );
}

/// OPTIMIZE runs inside the caller's transaction. A rollback must restore
/// both the pre-merge registry rows and every retired segment, and a later
/// OPTIMIZE must be able to merge those restored segments.
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_rolled_back_optimize_restores_segments() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .build();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    for id in 0..7 {
        conn.execute(format!(
            "INSERT INTO docs VALUES ({id}, 'committed common document {id}')"
        ))
        .unwrap();
    }
    assert_eq!(
        fts_test_stats(&tmp_db, &conn, "docs", "docs_fts", &[("body", 1)]).segment_count,
        Some(7)
    );

    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO docs VALUES (7, 'ephemeralrollbacktoken common document')")
        .unwrap();
    conn.execute("OPTIMIZE INDEX docs_fts").unwrap();
    assert_eq!(
        fts_test_stats(&tmp_db, &conn, "docs", "docs_fts", &[("body", 1)]).segment_count,
        Some(1),
        "the in-transaction OPTIMIZE should merge everything into one segment"
    );
    conn.execute("ROLLBACK").unwrap();

    assert_eq!(
        fts_test_stats(&tmp_db, &conn, "docs", "docs_fts", &[("body", 1)]).segment_count,
        Some(7),
        "rollback must restore the seven pre-merge segments"
    );
    assert!(limbo_exec_rows(
        &conn,
        "SELECT id FROM docs WHERE fts_match(body, 'ephemeralrollbacktoken')"
    )
    .is_empty());

    conn.execute("INSERT INTO docs VALUES (8, 'surviving common document')")
        .unwrap();
    conn.execute("OPTIMIZE INDEX docs_fts").unwrap();
    assert_eq!(
        fts_test_stats(&tmp_db, &conn, "docs", "docs_fts", &[("body", 1)]).segment_count,
        Some(1),
        "a later OPTIMIZE should merge the restored segments"
    );
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT id FROM docs WHERE fts_match(body, 'common')").len(),
        8
    );
}

/// Sequential INSERT statements append segments without ever reading the
/// existing index: the write fast path stops at format detection.
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_insert_statements_never_load_the_index() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .build();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();

    conn.execute("INSERT INTO docs VALUES (1, 'first appended document')")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES (2, 'second appended document')")
        .unwrap();
    // The insert statements never read the index, and the segments they
    // published are already resident in the shared byte cache — so nothing
    // has been loaded from backing storage at all.
    let stats = fts_attachment_test_stats(&tmp_db, &conn, "docs", "docs_fts");
    assert_eq!(
        stats.full_snapshot_loads,
        Some(0),
        "insert statements must append segments without reading the index"
    );
    assert_eq!(stats.segment_count, Some(2));
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'appended')"
        )
        .len(),
        2
    );
    let before_drop = fts_attachment_test_stats(&tmp_db, &conn, "docs", "docs_fts");

    // Destroying an index must clear its shared caches so an index with the
    // same name can be created immediately with a fresh incarnation.
    conn.execute("DROP INDEX docs_fts").unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'appended')"
        )
        .len(),
        2
    );
    let after_recreate = fts_attachment_test_stats(&tmp_db, &conn, "docs", "docs_fts");
    assert_ne!(
        after_recreate.index_incarnation, before_drop.index_incarnation,
        "drop/recreate must allocate a distinct persistent index incarnation"
    );
}

/// Later statements inside one explicit transaction must see the documents
/// earlier statements published (own-write visibility of segment rows), and
/// the whole set becomes visible to others only at COMMIT.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[test]
fn fts_explicit_transaction_sees_own_writes_before_commit() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .build();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();

    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO docs VALUES (1, 'explicit transaction writer')")
        .unwrap();
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'transaction')"
        ),
        vec![vec![rusqlite::types::Value::Integer(1)]],
        "the second statement must see the first statement's document"
    );
    conn.execute("INSERT INTO docs VALUES (2, 'newest transaction cursor')")
        .unwrap();
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'transaction') ORDER BY id"
        ),
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(2)]
        ]
    );
    conn.execute("COMMIT").unwrap();

    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'transaction') ORDER BY id"
        ),
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(2)]
        ]
    );
}

#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_mvcc_statements_in_one_transaction_publish_independent_segments() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .with_mvcc(true)
        .build();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();

    conn.execute("BEGIN CONCURRENT").unwrap();
    conn.execute("INSERT INTO docs VALUES (1, 'first retained writer')")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES (2, 'second retained writer')")
        .unwrap();
    // Own segments are visible to the transaction before commit.
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'retained') ORDER BY id"
        ),
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(2)]
        ]
    );
    conn.execute("COMMIT").unwrap();

    // The stats probe needs a live MVCC transaction; the SELECT starts it.
    conn.execute("BEGIN").unwrap();
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'retained') ORDER BY id"
        ),
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(2)]
        ]
    );
    let stats = fts_attachment_test_stats(&tmp_db, &conn, "docs", "docs_fts");
    conn.execute("COMMIT").unwrap();
    assert_eq!(
        stats.segment_count,
        Some(2),
        "each statement's flush publishes one immutable segment"
    );
}

#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_mvcc_repeated_reads_reuse_the_cached_searcher() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .with_mvcc(true)
        .build();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES (1, 'first transaction')")
        .unwrap();

    conn.execute("BEGIN").unwrap();
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT id FROM docs WHERE fts_match(body, 'first')"),
        vec![vec![rusqlite::types::Value::Integer(1)]]
    );
    let after_first = fts_attachment_test_stats(&tmp_db, &conn, "docs", "docs_fts");
    conn.execute("COMMIT").unwrap();

    // A new read transaction over the unchanged registry sees the same
    // segment set, so it shares the cached searcher instead of rebuilding.
    conn.execute("BEGIN").unwrap();
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT id FROM docs WHERE fts_match(body, 'first')"),
        vec![vec![rusqlite::types::Value::Integer(1)]]
    );
    let after_second = fts_attachment_test_stats(&tmp_db, &conn, "docs", "docs_fts");
    conn.execute("COMMIT").unwrap();

    assert_eq!(
        after_second.full_snapshot_loads, after_first.full_snapshot_loads,
        "an unchanged segment set must not be reloaded from storage"
    );
    // The SELECT under test and the stats probe both hit; require two so the
    // assertion fails if the SELECT is deleted.
    assert!(
        after_second.read_cache_hits.unwrap() >= after_first.read_cache_hits.unwrap() + 2,
        "repeated reads over one segment set must share the cached searcher"
    );
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[test]
fn fts_savepoint_rollback_discards_statement_documents() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .build();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();

    conn.execute("BEGIN").unwrap();
    conn.execute("SAVEPOINT before_fts").unwrap();
    conn.execute("INSERT INTO docs VALUES (1, 'rolled back writer state')")
        .unwrap();
    conn.execute("ROLLBACK TO before_fts").unwrap();
    conn.execute("COMMIT").unwrap();

    assert!(
        limbo_exec_rows(&conn, "SELECT id FROM docs WHERE fts_match(body, 'rolled')").is_empty(),
        "ROLLBACK TO must remove the savepoint's segment rows"
    );

    conn.execute("INSERT INTO docs VALUES (2, 'surviving writer state')")
        .unwrap();
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'surviving')"
        ),
        vec![vec![rusqlite::types::Value::Integer(2)]]
    );
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[test]
fn fts_mvcc_rolled_back_concurrent_writer_leaves_no_trace() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .with_mvcc(true)
        .build();
    let keeper = tmp_db.connect_limbo();
    let quitter = tmp_db.connect_limbo();

    keeper
        .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    keeper
        .execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();

    keeper.execute("BEGIN CONCURRENT").unwrap();
    quitter.execute("BEGIN CONCURRENT").unwrap();
    keeper
        .execute("INSERT INTO docs VALUES (1, 'keeper writer')")
        .unwrap();
    quitter
        .execute("INSERT INTO docs VALUES (2, 'quitter writer')")
        .unwrap();
    // One concurrent writer rolls back; its segment rows vanish with its
    // transaction and must not disturb the other writer.
    quitter.execute("ROLLBACK").unwrap();
    keeper
        .execute("INSERT INTO docs VALUES (3, 'keeper second statement')")
        .unwrap();
    keeper.execute("COMMIT").unwrap();

    assert_eq!(
        limbo_exec_rows(
            &keeper,
            "SELECT id FROM docs WHERE fts_match(body, 'writer') ORDER BY id"
        ),
        vec![vec![rusqlite::types::Value::Integer(1)]],
        "the rolled-back document must not be searchable"
    );

    // The quitter retries in a fresh transaction and succeeds.
    quitter.execute("BEGIN CONCURRENT").unwrap();
    quitter
        .execute("INSERT INTO docs VALUES (2, 'quitter retry writer')")
        .unwrap();
    quitter.execute("COMMIT").unwrap();

    assert_eq!(
        limbo_exec_rows(
            &keeper,
            "SELECT id FROM docs WHERE fts_match(body, 'writer') ORDER BY id"
        ),
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(2)],
        ]
    );
}

/// Alternating writers on two WAL connections: every commit must be
/// visible to reads on both connections (each read scans the registry at
/// its own WAL snapshot; stale cached state can never resurface).
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[test]
fn fts_wal_alternating_connection_writes_stay_searchable() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .build();
    let conn_a = tmp_db.connect_limbo();
    let conn_b = tmp_db.connect_limbo();

    conn_a
        .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn_a
        .execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();

    conn_a
        .execute("INSERT INTO docs VALUES (1, 'alpha document')")
        .unwrap();
    assert_eq!(
        limbo_exec_rows(
            &conn_b,
            "SELECT id FROM docs WHERE fts_match(body, 'alpha')"
        ),
        vec![vec![rusqlite::types::Value::Integer(1)]]
    );
    conn_b
        .execute("INSERT INTO docs VALUES (2, 'beta document')")
        .unwrap();
    conn_a
        .execute("INSERT INTO docs VALUES (3, 'gamma document')")
        .unwrap();

    for conn in [&conn_a, &conn_b] {
        assert_eq!(
            limbo_exec_rows(
                conn,
                "SELECT id FROM docs WHERE fts_match(body, 'document') ORDER BY id"
            ),
            vec![
                vec![rusqlite::types::Value::Integer(1)],
                vec![rusqlite::types::Value::Integer(2)],
                vec![rusqlite::types::Value::Integer(3)],
            ]
        );
    }
}

/// A retained-cache budget too small to hold anything only affects
/// performance: every committed document stays searchable, reloaded from
/// the backing rows on each read.
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_tiny_retained_cache_budget_only_affects_performance() {
    use turso_core::index_method::fts::set_fts_retained_cache_bytes_for_test;

    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .build();
    let conn_a = tmp_db.connect_limbo();
    let conn_b = tmp_db.connect_limbo();

    conn_a
        .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn_a
        .execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    conn_a
        .execute("INSERT INTO docs VALUES (1, 'alpha stays visible')")
        .unwrap();

    set_fts_retained_cache_bytes_for_test(Some(1));
    conn_b
        .execute("INSERT INTO docs VALUES (2, 'bravo must survive')")
        .unwrap();
    assert_eq!(
        limbo_exec_rows(
            &conn_a,
            "SELECT id FROM docs WHERE fts_match(body, 'bravo')"
        ),
        vec![vec![rusqlite::types::Value::Integer(2)]]
    );
    conn_a
        .execute("INSERT INTO docs VALUES (3, 'charlie added later')")
        .unwrap();
    set_fts_retained_cache_bytes_for_test(None);

    assert_eq!(
        limbo_exec_rows(
            &conn_a,
            "SELECT id FROM docs WHERE fts_match(body, 'bravo') UNION SELECT id FROM docs WHERE fts_match(body, 'charlie') ORDER BY id"
        ),
        vec![
            vec![rusqlite::types::Value::Integer(2)],
            vec![rusqlite::types::Value::Integer(3)],
        ],
        "every committed document must stay searchable under cache churn"
    );
}

#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_create_persists_real_index_incarnation() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .build();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();

    // CREATE INDEX stages the control row. The control row gets a real
    // incarnation number, so the code can tell a dropped and recreated
    // index from the old one.
    let stats = fts_attachment_test_stats(&tmp_db, &conn, "docs", "docs_fts");
    assert_eq!(stats.storage_format_version, Some(2));
    assert!(
        stats
            .index_incarnation
            .is_some_and(|incarnation| incarnation != 0),
        "the persisted control record must carry a real index incarnation"
    );
}

#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_segment_registry_is_transactional() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .build();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    let created = fts_attachment_test_stats(&tmp_db, &conn, "docs", "docs_fts");
    assert_eq!(created.storage_format_version, Some(2));
    assert_eq!(created.segment_count, Some(0));

    conn.execute("INSERT INTO docs VALUES (1, 'committed segment')")
        .unwrap();
    let committed = fts_attachment_test_stats(&tmp_db, &conn, "docs", "docs_fts");
    assert_eq!(
        committed.segment_count,
        Some(1),
        "a committed write must publish its registry row"
    );
    assert_eq!(committed.index_incarnation, created.index_incarnation);

    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO docs VALUES (2, 'rolled back segment')")
        .unwrap();
    conn.execute("ROLLBACK").unwrap();
    let rolled_back = fts_attachment_test_stats(&tmp_db, &conn, "docs", "docs_fts");
    assert_eq!(
        rolled_back.segment_count, committed.segment_count,
        "rollback must remove the transaction's registry rows"
    );
    assert_eq!(rolled_back.index_incarnation, created.index_incarnation);
    assert!(
        limbo_exec_rows(&conn, "SELECT id FROM docs WHERE fts_match(body, 'rolled')").is_empty()
    );
}

#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_mvcc_reuses_snapshot_within_one_read_transaction() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .with_mvcc(true)
        .build();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES (1, 'same snapshot cache')")
        .unwrap();

    conn.execute("BEGIN").unwrap();
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'snapshot')"
        ),
        vec![vec![rusqlite::types::Value::Integer(1)]]
    );
    let after_first = fts_attachment_test_stats(&tmp_db, &conn, "docs", "docs_fts");

    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'snapshot')"
        ),
        vec![vec![rusqlite::types::Value::Integer(1)]]
    );
    let after_second = fts_attachment_test_stats(&tmp_db, &conn, "docs", "docs_fts");
    conn.execute("COMMIT").unwrap();

    assert_eq!(
        after_second.full_snapshot_loads, after_first.full_snapshot_loads,
        "the second read in one MVCC transaction must not rescan the directory"
    );
    // The stats probe itself opens a read cursor and scores one cache hit, so
    // require two: the probe's and the SELECT under test's. A plain `>` would
    // pass even with the SELECT deleted.
    assert!(
        after_second.read_cache_hits.unwrap() >= after_first.read_cache_hits.unwrap() + 2,
        "the second read must use the transaction-bound snapshot cache"
    );
}

#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_wal_reuses_segments_after_unrelated_commit() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .build();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE TABLE unrelated(value TEXT)").unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES (1, 'stable manifest')")
        .unwrap();
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT id FROM docs WHERE fts_match(body, 'stable')"),
        vec![vec![rusqlite::types::Value::Integer(1)]]
    );
    let before = fts_attachment_test_stats(&tmp_db, &conn, "docs", "docs_fts");

    conn.execute("INSERT INTO unrelated VALUES ('changes the WAL position')")
        .unwrap();
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT id FROM docs WHERE fts_match(body, 'stable')"),
        vec![vec![rusqlite::types::Value::Integer(1)]]
    );
    let after = fts_attachment_test_stats(&tmp_db, &conn, "docs", "docs_fts");

    assert_eq!(
        after.full_snapshot_loads, before.full_snapshot_loads,
        "an unrelated commit must not reload the FTS segment files"
    );
    assert!(
        after.read_cache_hits > before.read_cache_hits,
        "the unchanged segment set must share the cached searcher across the commit"
    );
}

#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_mvcc_reuses_segments_across_read_transactions() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .with_mvcc(true)
        .build();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES (1, 'autocommit manifest')")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'autocommit')"
        ),
        vec![vec![rusqlite::types::Value::Integer(1)]]
    );
    let before = fts_attachment_test_stats(&tmp_db, &conn, "docs", "docs_fts");
    conn.execute("COMMIT").unwrap();

    conn.execute("BEGIN").unwrap();
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'autocommit')"
        ),
        vec![vec![rusqlite::types::Value::Integer(1)]]
    );
    let after = fts_attachment_test_stats(&tmp_db, &conn, "docs", "docs_fts");
    conn.execute("COMMIT").unwrap();

    assert_eq!(
        after.full_snapshot_loads, before.full_snapshot_loads,
        "a new MVCC read transaction must not reload an unchanged segment set"
    );
    assert!(
        after.read_cache_hits > before.read_cache_hits,
        "the new MVCC snapshot must share the cached searcher for the same segment set"
    );
}

#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_new_segment_set_invalidates_stale_searcher_once() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .build();
    let writer = tmp_db.connect_limbo();
    let reader = tmp_db.connect_limbo();

    writer
        .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    writer
        .execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    writer
        .execute("INSERT INTO docs VALUES (1, 'first generation')")
        .unwrap();
    assert_eq!(
        limbo_exec_rows(
            &reader,
            "SELECT id FROM docs WHERE fts_match(body, 'first')"
        ),
        vec![vec![rusqlite::types::Value::Integer(1)]]
    );
    let before_write = fts_attachment_test_stats(&tmp_db, &reader, "docs", "docs_fts");

    writer
        .execute("INSERT INTO docs VALUES (2, 'second generation')")
        .unwrap();
    assert_eq!(
        limbo_exec_rows(
            &reader,
            "SELECT id FROM docs WHERE fts_match(body, 'second')"
        ),
        vec![vec![rusqlite::types::Value::Integer(2)]],
        "the observer must reject its stale snapshot after the writer commits"
    );
    let after_write = fts_attachment_test_stats(&tmp_db, &reader, "docs", "docs_fts");
    assert!(
        after_write.read_cache_misses > before_write.read_cache_misses,
        "a changed segment set must miss the searcher cache"
    );
    // Pins that the SELECT — not the stats probe — performed the reload: the
    // probe after a successful reload scores a cache hit, while a probe that
    // had to do the reload itself would not. Without this, deleting the
    // SELECT above still satisfies the two counter assertions.
    assert!(
        after_write.read_cache_hits > before_write.read_cache_hits,
        "the stats probe after the reload must hit the refreshed cache"
    );

    assert_eq!(
        limbo_exec_rows(
            &reader,
            "SELECT id FROM docs WHERE fts_match(body, 'second')"
        ),
        vec![vec![rusqlite::types::Value::Integer(2)]]
    );
    let after_reuse = fts_attachment_test_stats(&tmp_db, &reader, "docs", "docs_fts");
    assert_eq!(
        after_reuse.full_snapshot_loads, after_write.full_snapshot_loads,
        "the newly loaded segment set must be reusable without another full scan"
    );
}

/// FTS read state belongs to the connection snapshot that populated it.
/// Sharing that state with another connection must not expose uncommitted index
/// maintenance from an active writer transaction.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[test]
fn fts_uncommitted_changes_are_connection_isolated() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .build();
    let writer = tmp_db.connect_limbo();
    let observer = tmp_db.connect_limbo();

    writer
        .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, content TEXT)")
        .unwrap();
    writer
        .execute("CREATE INDEX docs_fts ON docs USING fts(content)")
        .unwrap();
    writer
        .execute("INSERT INTO docs VALUES (10, 'charlie'), (13, 'charlie'), (20, 'unrelated')")
        .unwrap();

    let query = "SELECT id FROM docs WHERE fts_match(content, 'charlie') ORDER BY id";
    assert_eq!(
        limbo_exec_rows(&observer, query),
        vec![
            vec![rusqlite::types::Value::Integer(10)],
            vec![rusqlite::types::Value::Integer(13)],
        ]
    );
    assert_eq!(
        limbo_exec_rows(&writer, query),
        vec![
            vec![rusqlite::types::Value::Integer(10)],
            vec![rusqlite::types::Value::Integer(13)],
        ],
        "writer should warm its own cached read state before starting the transaction"
    );

    writer.execute("BEGIN").unwrap();
    writer
        .execute("UPDATE docs SET content = NULL WHERE id = 10")
        .unwrap();
    writer
        .execute("INSERT INTO docs VALUES (14, 'charlie')")
        .unwrap();

    assert_eq!(
        limbo_exec_rows(&writer, query),
        vec![
            vec![rusqlite::types::Value::Integer(13)],
            vec![rusqlite::types::Value::Integer(14)],
        ]
    );
    assert_eq!(
        limbo_exec_rows(&observer, query),
        vec![
            vec![rusqlite::types::Value::Integer(10)],
            vec![rusqlite::types::Value::Integer(13)],
        ],
        "observer must retain its committed FTS snapshot"
    );

    writer.execute("ROLLBACK").unwrap();
    assert_eq!(
        limbo_exec_rows(&writer, query),
        vec![
            vec![rusqlite::types::Value::Integer(10)],
            vec![rusqlite::types::Value::Integer(13)],
        ]
    );

    writer
        .execute("INSERT INTO docs VALUES (14, 'charlie')")
        .unwrap();
    assert_eq!(
        limbo_exec_rows(&observer, query),
        vec![
            vec![rusqlite::types::Value::Integer(10)],
            vec![rusqlite::types::Value::Integer(13)],
            vec![rusqlite::types::Value::Integer(14)],
        ],
        "observer must discard its cached FTS state when the WAL snapshot advances"
    );
}

/// The searcher cache is keyed by the visible segment set, so any number of
/// connections reading the same committed index share one entry — the
/// per-connection cache ceiling of the v1 design is gone — and the byte
/// cache stays within its aggregate budget.
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_read_cache_is_shared_across_connections_and_bounded() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .build();
    let setup = tmp_db.connect_limbo();
    setup
        .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, content TEXT)")
        .unwrap();
    setup
        .execute("CREATE INDEX docs_fts ON docs USING fts(content)")
        .unwrap();
    setup
        .execute("INSERT INTO docs VALUES (1, 'database document')")
        .unwrap();

    let attachment = FtsIndexMethod
        .attach(
            &turso_sqlite::SqliteDialect,
            &IndexMethodConfiguration {
                table_name: "docs".to_string(),
                index_name: "docs_fts".to_string(),
                columns: vec![IndexColumn::new("content", 1, CollationSeq::BINARY)],
                parameters: HashMap::default(),
            },
        )
        .unwrap();
    let readers = (0..5).map(|_| tmp_db.connect_limbo()).collect::<Vec<_>>();

    let mut hits_before = 0;
    for (round, reader) in readers.iter().enumerate() {
        let mut cursor = attachment.init().unwrap();
        run(&tmp_db, || {
            cursor.open_read(&index_method_context(reader, attachment.as_ref()))
        })
        .unwrap();
        let stats = cursor.test_stats().unwrap().unwrap();
        assert_eq!(
            stats.cached_connection_count,
            Some(1),
            "every reader of one segment set must share one cached searcher (round {round})"
        );
        // The probe attachment is fresh (its own byte cache), so the first
        // reader loads the one segment; every later reader is served from
        // the shared cache.
        assert_eq!(
            stats.full_snapshot_loads,
            Some(1),
            "only the first reader may load segment bytes (round {round})"
        );
        if round > 0 {
            assert!(
                stats.read_cache_hits.unwrap() > hits_before,
                "later readers must hit the shared searcher cache (round {round})"
            );
        }
        hits_before = stats.read_cache_hits.unwrap();
        assert!(
            stats.cached_bytes.unwrap() <= 192 * 1024 * 1024,
            "retained segment bytes exceeded the aggregate cache budget"
        );
    }
}

/// Unordered MATCH cursors stream from Tantivy. UPDATE and DELETE must first
/// collect their rowids so index maintenance cannot perturb the active scorer.
/// Regression test: under MVCC, an autocommit write that runs while a sibling
/// root statement is still open cannot commit at its own halt — it joins the
/// shared implicit transaction. That halt exit used to release the statement
/// savepoint without staging the FTS documents or handing the cursor to the
/// connection, so the base row committed while its index entry was silently
/// dropped (and the cursor's Drop tripped a debug assert).
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[test]
fn fts_mvcc_deferred_autocommit_write_keeps_index_entries() {
    let tmp_db = TempDatabase::builder()
        .with_mvcc(true)
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .build();
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES (1, 'alpha')")
        .unwrap();

    // Statement A: step to the first row and hold it open.
    let mut reader = conn.prepare("SELECT id FROM docs").unwrap();
    loop {
        match reader.step().unwrap() {
            turso_core::StepResult::Row => break,
            turso_core::StepResult::IO => reader.get_pager().io.step().unwrap(),
            other => panic!("expected a row from the held-open reader, got {other:?}"),
        }
    }

    // Statement B on the same connection: its halt defers the commit to the
    // shared implicit transaction that statement A still holds open.
    conn.execute("INSERT INTO docs VALUES (2, 'bravo')")
        .unwrap();

    // Finish statement A so the shared transaction commits.
    loop {
        match reader.step().unwrap() {
            turso_core::StepResult::Row => {}
            turso_core::StepResult::IO => reader.get_pager().io.step().unwrap(),
            turso_core::StepResult::Done => break,
            other => panic!("expected the reader to finish, got {other:?}"),
        }
    }
    drop(reader);

    assert_eq!(
        limbo_exec_rows(&conn, "SELECT id FROM docs ORDER BY id"),
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(2)],
        ]
    );
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT id FROM docs WHERE fts_match(body, 'bravo')"),
        vec![vec![rusqlite::types::Value::Integer(2)]],
        "the deferred autocommit write must keep its FTS index entry"
    );
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[test]
fn fts_streaming_dml_collects_stable_rowids() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .build();
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, content TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(content)")
        .unwrap();

    let values = (0..32)
        .map(|id| format!("({id}, 'common document {id}')"))
        .collect::<Vec<_>>()
        .join(",");
    conn.execute(format!("INSERT INTO docs VALUES {values}"))
        .unwrap();

    conn.execute(
        "UPDATE docs SET content = 'updated document' \
         WHERE fts_match(content, 'common')",
    )
    .unwrap();
    assert!(limbo_exec_rows(
        &conn,
        "SELECT id FROM docs WHERE fts_match(content, 'common')"
    )
    .is_empty());
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(content, 'updated')"
        )
        .len(),
        32
    );

    conn.execute("DELETE FROM docs WHERE fts_match(content, 'updated')")
        .unwrap();
    assert!(limbo_exec_rows(&conn, "SELECT id FROM docs").is_empty());
    assert!(limbo_exec_rows(
        &conn,
        "SELECT id FROM docs WHERE fts_match(content, 'updated')"
    )
    .is_empty());
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_fk_cascade_delete_flush(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();
    conn.execute("PRAGMA foreign_keys=ON").unwrap();
    conn.execute("CREATE TABLE parent(id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute(
        "CREATE TABLE docs(\
             id INTEGER PRIMARY KEY, \
             parent_id INTEGER REFERENCES parent(id) ON DELETE CASCADE, \
             title TEXT, \
             body TEXT)",
    )
    .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(title, body)")
        .unwrap();
    conn.execute("INSERT INTO parent VALUES (1), (2)").unwrap();
    conn.execute("INSERT INTO docs VALUES (10, 1, 'cascade', 'x'), (20, 2, 'keep', 'y')")
        .unwrap();
    conn.execute("DELETE FROM parent WHERE id = 1").unwrap();

    let remaining: Vec<(i64,)> = conn.exec_rows("SELECT id FROM docs ORDER BY id");
    assert_eq!(remaining, vec![(20,)]);

    let stale: Vec<(i64,)> =
        conn.exec_rows("SELECT id FROM docs WHERE fts_match(title, body, 'cascade') ORDER BY id");
    assert!(
        stale.is_empty(),
        "cascade-deleted row must be removed from the FTS index, got {stale:?}"
    );
    let alive: Vec<(i64,)> =
        conn.exec_rows("SELECT id FROM docs WHERE fts_match(title, body, 'keep') ORDER BY id");
    assert_eq!(alive, vec![(20,)]);
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_trigger_subprogram_flush(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE source(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE TABLE audit(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX audit_fts ON audit USING fts (body)")
        .unwrap();
    conn.execute(
        "CREATE TRIGGER src_trigger AFTER INSERT ON source BEGIN \
             INSERT INTO audit(id, body) VALUES (NEW.id, NEW.body); \
         END",
    )
    .unwrap();

    // trigger fires once per row through the same cached subprogram
    // 'charlie' is the last fire, and is flushed at its own halt
    conn.execute("INSERT INTO source(id, body) VALUES (1, 'alpha'), (2, 'bravo'), (3, 'charlie')")
        .unwrap();

    for (term, expected_id) in [("alpha", 1), ("bravo", 2), ("charlie", 3)] {
        let ids: Vec<(i64,)> = conn.exec_rows(&format!(
            "SELECT id FROM audit WHERE fts_match(body, '{term}')"
        ));
        assert_eq!(
            ids,
            vec![(expected_id,)],
            "FTS index updated by the trigger should return id {expected_id} for '{term}'"
        );
    }
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_trigger_update_subprogram_flush(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE message(id INTEGER PRIMARY KEY, tag TEXT)")
        .unwrap();
    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts (body)")
        .unwrap();
    conn.execute("INSERT INTO docs(id, body) VALUES (1, 'original text')")
        .unwrap();
    conn.execute(
        "CREATE TRIGGER msg_update_trg AFTER UPDATE ON message BEGIN \
             UPDATE docs SET body = 'updated text' WHERE id = NEW.id; \
         END",
    )
    .unwrap();

    conn.execute("INSERT INTO message(id, tag) VALUES (1, 'aba')")
        .unwrap();

    // UPDATE fires trigger, which re-indexes doc 1 inside the subprogram (FTS delete + insert)
    conn.execute("UPDATE message SET tag = 'bab' WHERE id = 1")
        .unwrap();

    let updated: Vec<(i64,)> =
        conn.exec_rows("SELECT id FROM docs WHERE fts_match(body, 'updated')");
    assert_eq!(
        updated,
        vec![(1,)],
        "re-indexed doc must be found by its NEW term"
    );

    let stale: Vec<(i64,)> =
        conn.exec_rows("SELECT id FROM docs WHERE fts_match(body, 'original')");
    assert!(
        stale.is_empty(),
        "the OLD term must be gone from the FTS index after the in-subprogram UPDATE, got {stale:?}"
    );
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[turso_macros::test]
fn test_fts_trigger_abort_not_flushed(tmp_db: TempDatabase) {
    let _ = env_logger::try_init();
    let conn = tmp_db.connect_limbo();

    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("CREATE TABLE log(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX log_fts ON log USING fts (body)")
        .unwrap();
    conn.execute("CREATE TABLE uniq_t(x INTEGER UNIQUE)")
        .unwrap();
    conn.execute("INSERT INTO uniq_t(x) VALUES (1)").unwrap();

    // trigger buffers FTS doc, then violates UNIQUE -> subprogram aborts
    conn.execute(
        "CREATE TRIGGER t_trg AFTER INSERT ON t BEGIN \
             INSERT INTO log(id, body) VALUES (NEW.id, 'ghost'); \
             INSERT INTO uniq_t(x) VALUES (1); \
         END",
    )
    .unwrap();

    // insert must fail: trigger's UNIQUE violation aborts the whole statement
    let res = conn.execute("INSERT INTO t(id) VALUES (1)");
    assert!(
        res.is_err(),
        "expected trigger's UNIQUE violation to abort the insert"
    );

    // whole statement rolled back
    let t_rows: Vec<(i64,)> = conn.exec_rows("SELECT id FROM t");
    assert!(t_rows.is_empty(), "aborted top-level insert must roll back");

    let log_rows: Vec<(i64,)> = conn.exec_rows("SELECT id FROM log");
    assert!(log_rows.is_empty(), "aborted trigger insert must roll back");

    let ghost: Vec<(i64,)> = conn.exec_rows("SELECT id FROM log WHERE fts_match(body, 'ghost')");
    assert!(
        ghost.is_empty(),
        "aborted subprogram's FTS doc must not be indexed, got {ghost:?}"
    );
}

/// A database whose FTS index was written by the pre-registry
/// implementation (fixture created by tursodb v0.8.0-pre.7: a whole
/// Tantivy directory stored as `(path, chunk_no, bytes)` rows, including a
/// `.del` file from a DELETE and an UPDATE) is refused with a rebuild hint
/// on reads and writes. The base table stays readable, and
/// `DROP INDEX` + `CREATE INDEX` rebuilds the index from it.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
fn check_pre_registry_store_is_refused_until_rebuilt(mvcc: bool) {
    use rusqlite::types::Value::{Integer, Text};

    let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("integration/index_method/fixtures/fts_pre_registry_v0.8.0-pre.7.db");
    let tmp_dir = tempfile::TempDir::new().unwrap();
    let db_path = tmp_dir.path().join("pre_registry.db");
    std::fs::copy(&fixture, &db_path).unwrap();
    let tmp_db = TempDatabase::builder()
        .with_db_path(&db_path)
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .build();
    let conn = tmp_db.connect_limbo();
    if mvcc {
        conn.pragma_update("journal_mode", "'mvcc'").unwrap();
    }

    // The fixture holds rows 1, 3, 4, 5, 6 (row 2 deleted, row 3 updated).
    // Opening the database, loading the catalog, and using anything other
    // than the old index must all work: the check lives in the cursor open
    // path, not in schema loading, so the database is never bricked.
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT name FROM sqlite_master WHERE name = 'docs_fts'"
        ),
        vec![vec![Text("docs_fts".to_string())]],
        "the catalog must load with the old index in it"
    );
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT count(*) FROM docs"),
        vec![vec![Integer(5)]],
        "the base table must not depend on the index's storage format"
    );
    conn.execute("CREATE TABLE unrelated(x)").unwrap();
    conn.execute("INSERT INTO unrelated VALUES (1)").unwrap();
    let expect_refused = |err: turso_core::LimboError, what: &str| {
        let text = err.to_string();
        assert!(
            text.contains("older version of Turso") && text.contains("DROP INDEX docs_fts"),
            "{what} on a pre-registry store must ask for a rebuild, got: {text}"
        );
    };
    expect_refused(
        limbo_exec_rows_fallible(
            &tmp_db,
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'alpha')",
        )
        .unwrap_err(),
        "a query",
    );
    expect_refused(
        conn.execute("INSERT INTO docs VALUES (7, 'oscar papa')")
            .unwrap_err(),
        "a write",
    );
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT count(*) FROM docs"),
        vec![vec![Integer(5)]],
        "a refused write must not leave a base-table row behind"
    );

    // DROP INDEX never opens the store, so the rebuild always works, and
    // the table is writable again as soon as the old index is gone.
    conn.execute("DROP INDEX docs_fts").unwrap();
    conn.execute("INSERT INTO docs VALUES (7, 'oscar papa')")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();

    let ids = |term: &str| {
        limbo_exec_rows(
            &conn,
            &format!("SELECT id FROM docs WHERE fts_match(body, '{term}') ORDER BY id"),
        )
    };
    assert_eq!(ids("alpha"), vec![vec![Integer(1)]]);
    assert_eq!(
        ids("kilo"),
        vec![vec![Integer(3)]],
        "the rebuilt index reflects the fixture's UPDATE"
    );
    assert!(
        ids("charlie").is_empty(),
        "the rebuilt index reflects the fixture's DELETE"
    );
    assert!(
        ids("echo").is_empty(),
        "the pre-UPDATE posting must not come back"
    );
    assert_eq!(
        ids("oscar"),
        vec![vec![Integer(7)]],
        "the rebuild must index rows written while no index existed"
    );
    conn.execute("INSERT INTO docs VALUES (8, 'papa quebec')")
        .unwrap();
    assert_eq!(ids("quebec"), vec![vec![Integer(8)]]);
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[test]
fn fts_pre_registry_store_is_refused_until_rebuilt() {
    check_pre_registry_store_is_refused_until_rebuilt(false);
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[test]
fn fts_pre_registry_store_is_refused_until_rebuilt_under_mvcc() {
    check_pre_registry_store_is_refused_until_rebuilt(true);
}

/// A long-running MVCC reader must see a frozen segment set while
/// concurrent transactions publish new segments and a merge retires the
/// ones it is reading — the retired registry rows stay visible to the old
/// snapshot through their version chains.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[test]
fn fts_mvcc_long_reader_sees_frozen_segments_across_commits_and_merge() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .with_mvcc(true)
        .build();
    let writer = tmp_db.connect_limbo();
    let reader = tmp_db.connect_limbo();

    writer
        .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    writer
        .execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    writer
        .execute("INSERT INTO docs VALUES (1, 'stable alpha')")
        .unwrap();
    writer
        .execute("INSERT INTO docs VALUES (2, 'stable bravo')")
        .unwrap();

    let query = "SELECT id FROM docs WHERE fts_match(body, 'stable') ORDER BY id";
    let frozen = vec![
        vec![rusqlite::types::Value::Integer(1)],
        vec![rusqlite::types::Value::Integer(2)],
    ];

    reader.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(limbo_exec_rows(&reader, query), frozen);

    // Concurrent commits add a segment, tombstone a document, and a merge
    // retires every segment the reader is pinned to.
    writer
        .execute("INSERT INTO docs VALUES (3, 'stable charlie')")
        .unwrap();
    writer.execute("DELETE FROM docs WHERE id = 1").unwrap();
    writer.execute("OPTIMIZE INDEX docs_fts").unwrap();

    assert_eq!(
        limbo_exec_rows(&reader, query),
        frozen,
        "the pinned reader must keep seeing its snapshot's segment set"
    );
    reader.execute("COMMIT").unwrap();

    assert_eq!(
        limbo_exec_rows(&reader, query),
        vec![
            vec![rusqlite::types::Value::Integer(2)],
            vec![rusqlite::types::Value::Integer(3)],
        ],
        "a fresh snapshot sees the merged post-delete state"
    );
}

/// Repro of the CLI smoke-test failure: SELECT between UPDATE and DELETE,
/// then the same query after DELETE resurrects the updated row's old
/// posting.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[test]
fn fts_update_then_delete_with_interleaved_reads_keeps_tombstones() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .build();
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    conn.execute(
        "INSERT INTO docs VALUES (1, 'the quick brown fox'), (2, 'jumped over the lazy dog'), (3, 'quick reflexes')",
    )
    .unwrap();
    let quick = "SELECT id FROM docs WHERE fts_match(body, 'quick') ORDER BY id";
    assert_eq!(
        limbo_exec_rows(&conn, quick),
        vec![
            vec![rusqlite::types::Value::Integer(1)],
            vec![rusqlite::types::Value::Integer(3)],
        ]
    );
    conn.execute("UPDATE docs SET body = 'slow green turtle' WHERE id = 1")
        .unwrap();
    assert_eq!(
        limbo_exec_rows(&conn, quick),
        vec![vec![rusqlite::types::Value::Integer(3)]]
    );
    conn.execute("DELETE FROM docs WHERE id = 3").unwrap();
    assert_eq!(
        limbo_exec_rows(&conn, quick),
        Vec::<Vec<rusqlite::types::Value>>::new(),
        "both quick postings are dead: one tombstoned by the UPDATE, one by the DELETE"
    );
}

/// Two concurrent OPTIMIZE transactions on one index. The first merge
/// deletes the registry row of every segment. The second merge tries the
/// same deletes, every one conflicts with the open first merge, so it skips
/// every segment and publishes nothing. If both merges ran, each would
/// publish its own merged segment over the same inputs and every document
/// would match twice. Registry rows get no commit-time validation (the
/// backing index is not unique), so the statement-time conflict is the
/// only thing between the two merges.
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_mvcc_concurrent_optimize_skips_segments_another_merge_holds() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .with_mvcc(true)
        .build();
    let first = tmp_db.connect_limbo();
    let second = tmp_db.connect_limbo();

    first
        .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    first
        .execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    for id in 0..8 {
        first
            .execute(format!("INSERT INTO docs VALUES ({id}, 'common doc {id}')"))
            .unwrap();
    }
    assert_eq!(
        fts_stats_in_txn(&tmp_db, &first, "docs", "docs_fts").segment_count,
        Some(8)
    );

    first.execute("BEGIN CONCURRENT").unwrap();
    first.execute("OPTIMIZE INDEX docs_fts").unwrap();

    // The overlapping merge finds every segment held: it is a no-op and
    // its transaction stays usable.
    second.execute("BEGIN CONCURRENT").unwrap();
    second
        .execute("OPTIMIZE INDEX docs_fts")
        .expect("a merge whose segments another merge holds must skip, not fail");
    second.execute("COMMIT").unwrap();
    first.execute("COMMIT").unwrap();

    // Exactly one merged segment; every document matches exactly once.
    let third = tmp_db.connect_limbo();
    assert_eq!(
        fts_stats_in_txn(&tmp_db, &third, "docs", "docs_fts").segment_count,
        Some(1),
        "exactly one merge may retire the eight input segments"
    );
    assert_eq!(
        limbo_exec_rows(
            &third,
            "SELECT id FROM docs WHERE fts_match(body, 'common') ORDER BY id"
        )
        .len(),
        8,
        "each document must match exactly once after the merge"
    );

    // Once the winner has committed, a fresh transaction can merge again.
    second.execute("OPTIMIZE INDEX docs_fts").unwrap();
}

/// A merge from a snapshot older than a committed and checkpointed merge.
/// The old snapshot still sees the input segments, but their registry rows
/// were deleted after that snapshot: every delete conflicts, the stale
/// merge skips every segment, and the checkpointed merge stays the only
/// one. Without the statement-time conflict, the stale merge would publish
/// a second copy of every document.
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_mvcc_optimize_vs_optimize_across_checkpoint() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .with_mvcc(true)
        .build();
    let first = tmp_db.connect_limbo();
    let second = tmp_db.connect_limbo();

    first
        .execute("PRAGMA mvcc_checkpoint_threshold = 0")
        .unwrap();
    first
        .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    first
        .execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    for id in 0..6 {
        first
            .execute(format!("INSERT INTO docs VALUES ({id}, 'common doc {id}')"))
            .unwrap();
    }

    // `second` pins its snapshot before the merge publishes.
    second.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(
        limbo_exec_rows(
            &second,
            "SELECT id FROM docs WHERE fts_match(body, 'common')"
        )
        .len(),
        6
    );

    // The merge commits and is checkpointed immediately (threshold 0).
    first.execute("OPTIMIZE INDEX docs_fts").unwrap();

    // A merge from the still-open older snapshot finds every segment
    // already taken: it publishes nothing and commits cleanly.
    second
        .execute("OPTIMIZE INDEX docs_fts")
        .expect("a stale merge must skip the segments a newer merge took, not fail");
    second.execute("COMMIT").unwrap();

    let third = tmp_db.connect_limbo();
    assert_eq!(
        fts_stats_in_txn(&tmp_db, &third, "docs", "docs_fts").segment_count,
        Some(1)
    );
    assert_eq!(
        limbo_exec_rows(
            &third,
            "SELECT id FROM docs WHERE fts_match(body, 'common') ORDER BY id"
        )
        .len(),
        6,
        "each document must match exactly once after the checkpointed merge"
    );
    third
        .execute("INSERT INTO docs VALUES (100, 'still writable')")
        .unwrap();
}

/// A merge holds the old segments while a writer appends new ones. A later
/// OPTIMIZE from a snapshot that sees both merges only the new segments:
/// the deletes of the old registry rows conflict with the open merge, the
/// new rows are free. Both merges commit, and every document matches once.
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_mvcc_optimize_merges_only_the_segments_no_other_merge_holds() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .with_mvcc(true)
        .build();
    let writer = tmp_db.connect_limbo();
    let early_merger = tmp_db.connect_limbo();
    let late_merger = tmp_db.connect_limbo();

    writer
        .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    writer
        .execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    writer.execute("PRAGMA fts_merge_threshold = 0").unwrap();
    for id in 0..4 {
        writer
            .execute(format!(
                "INSERT INTO docs VALUES ({id}, 'common old doc {id}')"
            ))
            .unwrap();
    }

    early_merger.execute("BEGIN CONCURRENT").unwrap();
    early_merger.execute("OPTIMIZE INDEX docs_fts").unwrap();

    for id in 10..14 {
        writer
            .execute(format!(
                "INSERT INTO docs VALUES ({id}, 'common new doc {id}')"
            ))
            .unwrap();
    }

    late_merger.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(fts_ids(&late_merger, "common").len(), 8);
    late_merger.execute("OPTIMIZE INDEX docs_fts").unwrap();
    assert_eq!(
        fts_ids(&late_merger, "common"),
        vec![0, 1, 2, 3, 10, 11, 12, 13],
        "the late merge keeps the old segments it could not take"
    );
    late_merger.execute("COMMIT").unwrap();
    early_merger.execute("COMMIT").unwrap();

    let fresh = tmp_db.connect_limbo();
    assert_eq!(fts_ids(&fresh, "common"), vec![0, 1, 2, 3, 10, 11, 12, 13]);
    assert_eq!(fts_ids(&fresh, "new"), vec![10, 11, 12, 13]);
    assert_eq!(
        fts_stats_in_txn(&tmp_db, &fresh, "docs", "docs_fts").segment_count,
        Some(2),
        "one merged segment per merge: the old four and the new four"
    );
}

/// A merge and a plain writer overlap; both must commit in either commit
/// order. The merge deletes the old descriptor rows while the writer appends
/// a disjoint new one — a false conflict here would reintroduce the old
/// single-writer ceiling, and a lost segment would silently drop documents.
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_mvcc_writer_and_merge_commit_concurrently() {
    for merge_commits_first in [true, false] {
        let tmp_db = TempDatabase::builder()
            .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
            .with_mvcc(true)
            .build();
        let writer = tmp_db.connect_limbo();
        let merger = tmp_db.connect_limbo();

        writer
            .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
            .unwrap();
        writer
            .execute("CREATE INDEX docs_fts ON docs USING fts(body)")
            .unwrap();
        for id in 0..5 {
            writer
                .execute(format!("INSERT INTO docs VALUES ({id}, 'common doc {id}')"))
                .unwrap();
        }

        writer.execute("BEGIN CONCURRENT").unwrap();
        writer
            .execute("INSERT INTO docs VALUES (100, 'common fresh writer doc')")
            .unwrap();

        merger.execute("BEGIN CONCURRENT").unwrap();
        merger.execute("OPTIMIZE INDEX docs_fts").unwrap();

        if merge_commits_first {
            merger.execute("COMMIT").unwrap();
            writer.execute("COMMIT").unwrap_or_else(|e| {
                panic!("writer appending a disjoint segment must not conflict with the merge: {e}")
            });
        } else {
            writer.execute("COMMIT").unwrap();
            merger.execute("COMMIT").unwrap_or_else(|e| {
                panic!("merge of pre-existing segments must not conflict with the writer: {e}")
            });
        }

        let third = tmp_db.connect_limbo();
        assert_eq!(
            limbo_exec_rows(
                &third,
                "SELECT id FROM docs WHERE fts_match(body, 'common') ORDER BY id"
            )
            .len(),
            6,
            "all six documents must match exactly once (merge_commits_first={merge_commits_first})"
        );
        assert_eq!(
            limbo_exec_rows(
                &third,
                "SELECT id FROM docs WHERE fts_match(body, 'fresh') ORDER BY id"
            ),
            vec![vec![rusqlite::types::Value::Integer(100)]],
            "the concurrent writer's segment must survive the merge (merge_commits_first={merge_commits_first})"
        );
        assert_eq!(
            fts_stats_in_txn(&tmp_db, &third, "docs", "docs_fts").segment_count,
            Some(2),
            "merged segment plus the writer's segment (merge_commits_first={merge_commits_first})"
        );
    }
}

/// §8 row 2: two concurrent transactions touching the same row resolve by
/// first-committer-wins on the base row, and the loser's tombstones and
/// segments leave no trace — in memory or on disk after a checkpoint.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[test]
fn fts_mvcc_same_row_writers_conflict_and_leave_index_clean() {
    for (loser_sql, loser_token) in [
        ("UPDATE docs SET body = 'beta loser' WHERE id = 1", "loser"),
        ("DELETE FROM docs WHERE id = 1", ""),
    ] {
        let tmp_db = TempDatabase::builder()
            .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
            .with_mvcc(true)
            .build();
        let first = tmp_db.connect_limbo();
        let second = tmp_db.connect_limbo();

        first
            .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
            .unwrap();
        first
            .execute("CREATE INDEX docs_fts ON docs USING fts(body)")
            .unwrap();
        first
            .execute("INSERT INTO docs VALUES (1, 'original token')")
            .unwrap();

        first.execute("BEGIN CONCURRENT").unwrap();
        second.execute("BEGIN CONCURRENT").unwrap();
        first
            .execute("UPDATE docs SET body = 'alpha winner' WHERE id = 1")
            .unwrap();

        // The loser may be refused eagerly at the statement or at COMMIT;
        // silent success of both is the corruption case.
        let mut lost = second.execute(loser_sql).is_err();
        first.execute("COMMIT").unwrap();
        if !lost {
            lost = second.execute("COMMIT").is_err();
        }
        assert!(
            lost,
            "second writer of the same row must lose first-committer-wins ({loser_sql})"
        );
        if second.execute("ROLLBACK").is_err() {
            // The failed COMMIT may already have rolled the transaction back.
        }

        let third = tmp_db.connect_limbo();
        let assert_clean = |conn: &std::sync::Arc<turso_core::Connection>| {
            assert_eq!(
                limbo_exec_rows(conn, "SELECT id FROM docs WHERE fts_match(body, 'winner')"),
                vec![vec![rusqlite::types::Value::Integer(1)]],
                "the winner's posting must be searchable"
            );
            assert!(
                limbo_exec_rows(
                    conn,
                    "SELECT id FROM docs WHERE fts_match(body, 'original')"
                )
                .is_empty(),
                "the winner's tombstone must kill the original posting"
            );
            if !loser_token.is_empty() {
                assert!(
                    limbo_exec_rows(
                        conn,
                        &format!("SELECT id FROM docs WHERE fts_match(body, '{loser_token}')")
                    )
                    .is_empty(),
                    "the loser's segment must never become visible"
                );
            }
        };
        assert_clean(&third);

        // Nothing half-published from the loser may survive to disk.
        third.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        let reopened = tmp_db.connect_limbo();
        assert_clean(&reopened);
    }
}

/// Delete every document, then OPTIMIZE. The Tantivy merger silently drops
/// input segments whose meta claims zero docs, and a merge whose inputs are
/// fully tombstoned produces an empty output — neither may publish a
/// zero-doc descriptor that poisons later merges, and the index must stay
/// fully usable afterwards.
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[turso_macros::test(mvcc)]
fn fts_optimize_after_deleting_everything(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    for id in 0..6 {
        conn.execute(format!("INSERT INTO docs VALUES ({id}, 'common doc {id}')"))
            .unwrap();
    }
    conn.execute("DELETE FROM docs").unwrap();
    assert!(
        limbo_exec_rows(&conn, "SELECT id FROM docs WHERE fts_match(body, 'common')").is_empty()
    );
    assert!(limbo_exec_rows(
        &conn,
        "SELECT fts_score(body, 'common') FROM docs WHERE fts_match(body, 'common')"
    )
    .is_empty());

    conn.execute("OPTIMIZE INDEX docs_fts").unwrap();
    assert!(
        limbo_exec_rows(&conn, "SELECT id FROM docs WHERE fts_match(body, 'common')").is_empty(),
        "tombstoned postings must not resurrect through the merge"
    );

    // Same-transaction insert-then-delete: the writer kills postings in its
    // own private, not-yet-published segment.
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO docs VALUES (7, 'common ephemeral')")
        .unwrap();
    conn.execute("DELETE FROM docs WHERE id = 7").unwrap();
    conn.execute("COMMIT").unwrap();
    assert!(
        limbo_exec_rows(&conn, "SELECT id FROM docs WHERE fts_match(body, 'common')").is_empty()
    );
    conn.execute("OPTIMIZE INDEX docs_fts").unwrap();

    // The index must remain fully usable.
    conn.execute("INSERT INTO docs VALUES (8, 'common survivor')")
        .unwrap();
    assert_eq!(
        limbo_exec_rows(&conn, "SELECT id FROM docs WHERE fts_match(body, 'common')"),
        vec![vec![rusqlite::types::Value::Integer(8)]]
    );
    conn.execute("OPTIMIZE INDEX docs_fts").unwrap();
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'survivor')"
        ),
        vec![vec![rusqlite::types::Value::Integer(8)]]
    );
    let stats = fts_stats_in_txn(&tmp_db, &conn, "docs", "docs_fts");
    assert_eq!(
        stats.segment_count,
        Some(1),
        "empty segments must be compacted away, leaving only the survivor's"
    );
}

/// BM25 statistics are per-Searcher over the snapshot's segment set: a
/// pinned reader's scores must be bit-stable across concurrent commits and
/// merges, and the score (TopDocs) path must honor tombstones end-to-end.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[test]
fn fts_mvcc_scores_stable_within_snapshot_and_adapt_across() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .with_mvcc(true)
        .build();
    let reader = tmp_db.connect_limbo();
    let writer = tmp_db.connect_limbo();

    writer
        .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    writer
        .execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    for (id, extra) in [(1, "apple"), (2, "banana"), (3, "cherry"), (4, "date")] {
        writer
            .execute(format!("INSERT INTO docs VALUES ({id}, 'shared {extra}')"))
            .unwrap();
    }

    let score_query = "SELECT id, fts_score(body, 'shared') AS s FROM docs \
                       WHERE fts_match(body, 'shared') ORDER BY s DESC, id ASC";
    reader.execute("BEGIN CONCURRENT").unwrap();
    let before = limbo_exec_rows(&reader, score_query);
    assert_eq!(before.len(), 4);

    // Concurrent churn: more `shared` docs, a delete, and a merge.
    for id in 10..30 {
        writer
            .execute(format!(
                "INSERT INTO docs VALUES ({id}, 'shared filler {id}')"
            ))
            .unwrap();
    }
    writer.execute("DELETE FROM docs WHERE id = 2").unwrap();
    writer.execute("OPTIMIZE INDEX docs_fts").unwrap();

    let during = limbo_exec_rows(&reader, score_query);
    assert_eq!(
        during, before,
        "a pinned snapshot's scores and order must be frozen across concurrent commits and merges"
    );
    reader.execute("COMMIT").unwrap();

    let after = limbo_exec_rows(&reader, score_query);
    assert_eq!(
        after.len(),
        23,
        "fresh snapshot: 4 original - 1 deleted + 20 filler"
    );
    assert_that!(after.clone())
        .named("ids on the score path")
        .column(0)
        .does_not_contain(Cell::from(2));
    assert_ne!(
        after[..4],
        before[..],
        "scores must adapt to the new snapshot's statistics"
    );
}

/// DROP INDEX racing an open concurrent FTS writer: whichever side is
/// refused, the database must end in a consistent state — never Corrupt,
/// and a rebuilt index must reflect exactly the committed rows.
#[cfg(all(feature = "fts", not(target_family = "wasm")))]
#[test]
fn fts_mvcc_drop_index_vs_concurrent_writer_stays_consistent() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .with_mvcc(true)
        .build();
    let writer = tmp_db.connect_limbo();
    let dropper = tmp_db.connect_limbo();

    writer
        .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    writer
        .execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    writer
        .execute("INSERT INTO docs VALUES (1, 'committed base doc')")
        .unwrap();

    writer.execute("BEGIN CONCURRENT").unwrap();
    writer
        .execute("INSERT INTO docs VALUES (2, 'racing drop doc')")
        .unwrap();

    let drop_result = dropper.execute("DROP INDEX docs_fts");
    let commit_result = writer.execute("COMMIT");
    // Exactly one side must win: both succeeding means the writer published
    // segment rows into an index that no longer exists. Which side loses is
    // implementation-defined (today: the DROP wins and the writer's COMMIT
    // is refused with SchemaConflict).
    assert!(
        drop_result.is_err() || commit_result.is_err(),
        "DROP INDEX and a concurrent FTS writer must not both succeed: \
         drop={drop_result:?} commit={commit_result:?}"
    );
    let _ = writer.execute("ROLLBACK");

    // Whatever happened, the database must stay consistent and rebuildable.
    let fresh = tmp_db.connect_limbo();
    let _ = fresh.execute("DROP INDEX docs_fts");
    fresh
        .execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    let expected_rows = limbo_exec_rows(&fresh, "SELECT id FROM docs ORDER BY id");
    let matched = limbo_exec_rows(
        &fresh,
        "SELECT id FROM docs WHERE fts_match(body, 'doc') ORDER BY id",
    );
    assert_eq!(
        matched, expected_rows,
        "a rebuilt index must reflect exactly the committed base rows"
    );
}

// ============ MVCC deletes do not conflict with merges ============
//
// A tombstone names a document by the identity the index gave it. A merge
// copies that identity into the merged segment. So a delete and a merge
// never need to conflict. Whichever commits first, a later reader applies
// the tombstone to the segment that holds the document now, and every
// surviving document matches exactly once.

/// A tombstone writer whose snapshot is older than a committed merge. Its
/// visible segment set is the one from before the merge, but the tombstone
/// it writes names the document, so the merged segment applies it too.
/// Both commit.
///
/// Reduced from `fts_mvcc_concurrent_writers_model_fuzz` seed 8919. The
/// old code refused this case with a conflict.
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_mvcc_stale_snapshot_update_commits_after_merge() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .with_mvcc(true)
        .build();
    let writer = tmp_db.connect_limbo();
    let merger = tmp_db.connect_limbo();

    writer
        .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    writer
        .execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    for id in 0..4 {
        writer
            .execute(format!("INSERT INTO docs VALUES ({id}, 'stale doc {id}')"))
            .unwrap();
    }

    // Pin the writer's snapshot before the merge, then merge and commit.
    writer.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(fts_ids(&writer, "stale"), vec![0, 1, 2, 3]);
    merger.execute("OPTIMIZE INDEX docs_fts").unwrap();

    // The writer deletes id 1 from a segment that the merge dropped, then
    // indexes it again under a fresh identity. Both must commit.
    writer
        .execute("UPDATE docs SET body = 'fresh doc' WHERE id = 1")
        .unwrap();
    writer.execute("COMMIT").unwrap();

    let fresh = tmp_db.connect_limbo();
    assert_eq!(
        fts_ids(&fresh, "stale"),
        vec![0, 2, 3],
        "id 1's old posting must not survive the update"
    );
    assert_eq!(fts_ids(&fresh, "fresh"), vec![1]);
    assert_eq!(fts_ids(&fresh, "doc"), vec![0, 1, 2, 3]);
    assert_eq!(
        fts_stats_in_txn(&tmp_db, &fresh, "docs", "docs_fts").segment_count,
        Some(2),
        "the merged segment plus the writer's re-indexed document"
    );
}

/// A DELETE and a merge overlap and commit in either order, for both an
/// explicit OPTIMIZE and the automatic merge on the write path. Both
/// commit, the deleted document stays hidden, and every other document
/// matches once.
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_mvcc_delete_and_merge_commit_in_either_order() {
    for (merge_sql, auto_merge) in [
        ("OPTIMIZE INDEX docs_fts", false),
        (
            "INSERT INTO docs VALUES (100, 'common auto-merge trigger')",
            true,
        ),
    ] {
        for delete_commits_first in [true, false] {
            let label =
                format!("merge_sql={merge_sql:?} delete_commits_first={delete_commits_first}");
            let tmp_db = TempDatabase::builder()
                .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
                .with_mvcc(true)
                .build();
            let deleter = tmp_db.connect_limbo();
            let merger = tmp_db.connect_limbo();

            deleter
                .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
                .unwrap();
            deleter
                .execute("CREATE INDEX docs_fts ON docs USING fts(body)")
                .unwrap();
            for id in 0..4 {
                deleter
                    .execute(format!("INSERT INTO docs VALUES ({id}, 'common doc {id}')"))
                    .unwrap();
            }
            if auto_merge {
                merger.execute("PRAGMA fts_merge_threshold = 1").unwrap();
            }

            deleter.execute("BEGIN CONCURRENT").unwrap();
            deleter.execute("DELETE FROM docs WHERE id = 1").unwrap();

            merger.execute("BEGIN CONCURRENT").unwrap();
            merger
                .execute(merge_sql)
                .unwrap_or_else(|e| panic!("merge must not be refused ({label}): {e}"));

            if delete_commits_first {
                deleter.execute("COMMIT").unwrap();
                merger.execute("COMMIT").unwrap_or_else(|e| {
                    panic!("merge must commit after the delete ({label}): {e}")
                });
            } else {
                merger.execute("COMMIT").unwrap();
                deleter.execute("COMMIT").unwrap_or_else(|e| {
                    panic!("delete must commit after the merge ({label}): {e}")
                });
            }

            let mut expected = vec![0, 2, 3];
            if auto_merge {
                expected.push(100);
            }
            let reader = tmp_db.connect_limbo();
            assert_eq!(fts_ids(&reader, "common"), expected, "{label}");
            assert_eq!(
                fts_stats_in_txn(&tmp_db, &reader, "docs", "docs_fts").segment_count,
                Some(1),
                "{label}"
            );

            // A later merge drops the concurrent tombstone, and nothing
            // comes back.
            reader.execute("OPTIMIZE INDEX docs_fts").unwrap();
            assert_eq!(fts_ids(&reader, "common"), expected, "{label}");
            assert!(
                fts_tombstone_paths(&tmp_db, &reader, "docs", "docs_fts").is_empty(),
                "{label}"
            );
        }
    }
}

/// The merger fixes its snapshot with a read, then a deleter commits. The
/// merge cannot see the tombstone and keeps the document. But the tombstone
/// names the document's identity, and the merged segment keeps that
/// identity, so readers still hide the document. Both commit.
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_mvcc_merge_at_stale_snapshot_keeps_committed_delete() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .with_mvcc(true)
        .build();
    let deleter = tmp_db.connect_limbo();
    let merger = tmp_db.connect_limbo();

    deleter
        .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    deleter
        .execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    for id in 0..4 {
        deleter
            .execute(format!("INSERT INTO docs VALUES ({id}, 'common doc {id}')"))
            .unwrap();
    }

    merger.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(fts_ids(&merger, "common"), vec![0, 1, 2, 3]);

    deleter.execute("DELETE FROM docs WHERE id = 1").unwrap();

    merger.execute("OPTIMIZE INDEX docs_fts").unwrap();
    merger.execute("COMMIT").unwrap();

    let reader = tmp_db.connect_limbo();
    assert_eq!(fts_ids(&reader, "common"), vec![0, 2, 3]);
    assert_eq!(
        fts_stats_in_txn(&tmp_db, &reader, "docs", "docs_fts").segment_count,
        Some(1)
    );
    assert_eq!(
        fts_tombstone_paths(&tmp_db, &reader, "docs", "docs_fts").len(),
        1,
        "the merge could not see the tombstone, so it must leave it in place"
    );
    // A fresh merge sees the tombstone and drops it.
    merger.execute("OPTIMIZE INDEX docs_fts").unwrap();
    assert_eq!(fts_ids(&reader, "common"), vec![0, 2, 3]);
    assert!(fts_tombstone_paths(&tmp_db, &reader, "docs", "docs_fts").is_empty());
}

/// A running merge holds its segments. A deleter that arrives while the
/// merge runs is not a merge and touches none of those rows. The deleter
/// commits before the merge does, and the merge still commits.
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_mvcc_delete_during_in_flight_merge_commits() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .with_mvcc(true)
        .build();
    let deleter = tmp_db.connect_limbo();
    let merger = tmp_db.connect_limbo();

    deleter
        .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    deleter
        .execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    for id in 0..4 {
        deleter
            .execute(format!("INSERT INTO docs VALUES ({id}, 'common doc {id}')"))
            .unwrap();
    }

    merger.execute("BEGIN CONCURRENT").unwrap();
    merger.execute("OPTIMIZE INDEX docs_fts").unwrap();

    deleter.execute("BEGIN CONCURRENT").unwrap();
    deleter.execute("DELETE FROM docs WHERE id = 1").unwrap();
    deleter.execute("COMMIT").unwrap();
    merger.execute("COMMIT").unwrap();

    let reader = tmp_db.connect_limbo();
    assert_eq!(fts_ids(&reader, "common"), vec![0, 2, 3]);
    assert_eq!(
        fts_stats_in_txn(&tmp_db, &reader, "docs", "docs_fts").segment_count,
        Some(1)
    );
}

/// An UPDATE is a delete plus an insert of the same rowid. The old document
/// gets a tombstone by identity, and the new document gets a fresh
/// identity in a new segment. When the UPDATE races a merge in either
/// commit order, the new document must stay visible and the old one must
/// stay hidden.
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_mvcc_update_racing_merge_keeps_new_document_visible() {
    for merge_commits_first in [true, false] {
        let tmp_db = TempDatabase::builder()
            .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
            .with_mvcc(true)
            .build();
        let updater = tmp_db.connect_limbo();
        let merger = tmp_db.connect_limbo();

        updater
            .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
            .unwrap();
        updater
            .execute("CREATE INDEX docs_fts ON docs USING fts(body)")
            .unwrap();
        for id in 0..4 {
            updater
                .execute(format!("INSERT INTO docs VALUES ({id}, 'stale doc {id}')"))
                .unwrap();
        }

        updater.execute("BEGIN CONCURRENT").unwrap();
        updater
            .execute("UPDATE docs SET body = 'fresh doc 1' WHERE id = 1")
            .unwrap();
        merger.execute("BEGIN CONCURRENT").unwrap();
        merger.execute("OPTIMIZE INDEX docs_fts").unwrap();

        if merge_commits_first {
            merger.execute("COMMIT").unwrap();
            updater.execute("COMMIT").unwrap_or_else(|e| {
                panic!("update must commit after the merge (merge_commits_first={merge_commits_first}): {e}")
            });
        } else {
            updater.execute("COMMIT").unwrap();
            merger.execute("COMMIT").unwrap_or_else(|e| {
                panic!("merge must commit after the update (merge_commits_first={merge_commits_first}): {e}")
            });
        }

        let reader = tmp_db.connect_limbo();
        assert_eq!(
            fts_ids(&reader, "stale"),
            vec![0, 2, 3],
            "the old posting must stay hidden (merge_commits_first={merge_commits_first})"
        );
        assert_eq!(
            fts_ids(&reader, "fresh"),
            vec![1],
            "the re-indexed document must be visible (merge_commits_first={merge_commits_first})"
        );
        assert_eq!(
            fts_ids(&reader, "doc"),
            vec![0, 1, 2, 3],
            "every document matches exactly once (merge_commits_first={merge_commits_first})"
        );

        reader.execute("OPTIMIZE INDEX docs_fts").unwrap();
        assert_eq!(fts_ids(&reader, "stale"), vec![0, 2, 3]);
        assert_eq!(fts_ids(&reader, "fresh"), vec![1]);
        assert_eq!(
            fts_stats_in_txn(&tmp_db, &reader, "docs", "docs_fts").segment_count,
            Some(1)
        );
    }
}

/// A merge deletes the tombstone rows of exactly the documents it dropped.
/// A tombstone that it could not see (one committed after its snapshot)
/// names a document it kept. That row must survive the merge and still
/// apply to the merged segment.
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_merge_deletes_only_tombstones_of_dropped_documents() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .with_mvcc(true)
        .build();
    let deleter = tmp_db.connect_limbo();
    let merger = tmp_db.connect_limbo();
    let reader = tmp_db.connect_limbo();

    deleter
        .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    deleter
        .execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    deleter
        .execute(
            "INSERT INTO docs VALUES (0, 'common doc 0'), (1, 'common doc 1'), \
             (2, 'common doc 2'), (3, 'common doc 3'), (4, 'common doc 4')",
        )
        .unwrap();

    deleter.execute("DELETE FROM docs WHERE id = 1").unwrap();
    let seen_by_merge = fts_tombstone_paths(&tmp_db, &reader, "docs", "docs_fts");
    assert_eq!(seen_by_merge.len(), 1);

    merger.execute("BEGIN CONCURRENT").unwrap();
    assert_eq!(fts_ids(&merger, "common"), vec![0, 2, 3, 4]);
    deleter.execute("DELETE FROM docs WHERE id = 2").unwrap();
    let before_merge = fts_tombstone_paths(&tmp_db, &reader, "docs", "docs_fts");
    assert_eq!(before_merge.len(), 2);
    let hidden_from_merge: Vec<&String> = before_merge
        .iter()
        .filter(|path| !seen_by_merge.contains(path))
        .collect();
    assert_eq!(hidden_from_merge.len(), 1);

    merger.execute("OPTIMIZE INDEX docs_fts").unwrap();
    merger.execute("COMMIT").unwrap();

    assert_eq!(
        fts_tombstone_paths(&tmp_db, &reader, "docs", "docs_fts"),
        vec![hidden_from_merge[0].clone()],
        "the merge retires the tombstone it applied and leaves the one it could not see"
    );
    assert_eq!(fts_ids(&reader, "common"), vec![0, 3, 4]);
    assert_eq!(
        fts_stats_in_txn(&tmp_db, &reader, "docs", "docs_fts").segment_count,
        Some(1)
    );

    merger.execute("OPTIMIZE INDEX docs_fts").unwrap();
    assert!(fts_tombstone_paths(&tmp_db, &reader, "docs", "docs_fts").is_empty());
    assert_eq!(fts_ids(&reader, "common"), vec![0, 3, 4]);
}

/// Two transactions each delete a different row from the same segment and
/// commit concurrently: neither blocks the other and both tombstones land.
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_mvcc_concurrent_deleters_do_not_serialize() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .with_mvcc(true)
        .build();
    let a = tmp_db.connect_limbo();
    let b = tmp_db.connect_limbo();

    a.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    a.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    a.execute("INSERT INTO docs VALUES (1, 'common one'), (2, 'common two'), (3, 'common three')")
        .unwrap();

    a.execute("BEGIN CONCURRENT").unwrap();
    b.execute("BEGIN CONCURRENT").unwrap();
    a.execute("DELETE FROM docs WHERE id = 1").unwrap();
    b.execute("DELETE FROM docs WHERE id = 2").unwrap();
    a.execute("COMMIT").unwrap();
    b.execute("COMMIT").unwrap();

    let reader = tmp_db.connect_limbo();
    assert_eq!(
        limbo_exec_rows(
            &reader,
            "SELECT id FROM docs WHERE fts_match(body, 'common')"
        ),
        vec![vec![rusqlite::types::Value::Integer(3)]],
    );
    reader.execute("OPTIMIZE INDEX docs_fts").unwrap();
    assert_eq!(
        limbo_exec_rows(
            &reader,
            "SELECT id FROM docs WHERE fts_match(body, 'common')"
        ),
        vec![vec![rusqlite::types::Value::Integer(3)]],
    );
}

/// A backing store that exists but holds no control row (the state left by
/// recreating the internal table behind the index's back) reads as an empty
/// index but must refuse writes: segments appended without a control row
/// would make every later open fail with a corruption error.
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_store_without_control_row_refuses_writes_and_reads_empty() {
    for mvcc in [false, true] {
        let tmp_db = TempDatabase::builder()
            .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
            .with_mvcc(mvcc)
            .build();
        let conn = tmp_db.connect_limbo();
        conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
            .unwrap();
        conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
            .unwrap();
        conn.execute("INSERT INTO docs VALUES (1, 'alpha')")
            .unwrap();

        conn.execute("CREATE TABLE touch(x)").unwrap();

        // Under MVCC, BEGIN starts the transaction lazily; the wiper needs a
        // live write transaction, so touch an unrelated table first.
        conn.execute("BEGIN").unwrap();
        conn.execute("INSERT INTO touch VALUES (1)").unwrap();
        let mut wiper =
            turso_core::index_method::fts::FtsBackingRowWiper::new(&conn, MAIN_DB_ID, "docs_fts")
                .unwrap();
        run(&tmp_db, || wiper.step()).unwrap();
        drop(wiper);
        conn.execute("COMMIT").unwrap();

        assert!(
            limbo_exec_rows(&conn, "SELECT id FROM docs WHERE fts_match(body, 'alpha')").is_empty(),
            "a control-less store reads as an empty index (mvcc={mvcc})"
        );
        let refused = conn.execute("INSERT INTO docs VALUES (2, 'beta')");
        assert!(
            matches!(refused, Err(turso_core::LimboError::Corrupt(_))),
            "a write to a control-less store must be refused, got: {refused:?} (mvcc={mvcc})"
        );
        // Nothing was appended, so the index still opens and reads as empty.
        assert!(
            limbo_exec_rows(&conn, "SELECT id FROM docs WHERE fts_match(body, 'beta')").is_empty(),
            "the refused write must leave the store readable (mvcc={mvcc})"
        );
        // The store must also refuse a DELETE that finds its rows through the
        // index, although that DELETE reads the store before it writes it.
        let refused = conn.execute("DELETE FROM docs WHERE fts_match(body, 'alpha')");
        assert!(
            matches!(refused, Err(turso_core::LimboError::Corrupt(_))),
            "a DELETE through a control-less store must be refused, got: {refused:?} (mvcc={mvcc})"
        );

        // The rebuild the error message asks for works.
        conn.execute("DROP INDEX docs_fts").unwrap();
        conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
            .unwrap();
        conn.execute("INSERT INTO docs VALUES (2, 'beta')").unwrap();
        assert_eq!(
            limbo_exec_rows(&conn, "SELECT id FROM docs WHERE fts_match(body, 'beta')"),
            vec![vec![rusqlite::types::Value::Integer(2)]],
            "the rebuilt index is writable and searchable (mvcc={mvcc})"
        );
    }
}

/// With foreign keys on, DROP TABLE of a referenced table deletes its rows
/// before it removes the table and its FTS index. The deletion does not open
/// or write the FTS index. So when the foreign key is in another table, as
/// here, the statement succeeds even when the FTS store has no control row
/// and refuses writes.
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn drop_referenced_table_with_fts_store_without_control_row() {
    for mvcc in [false, true] {
        let tmp_db = TempDatabase::builder()
            .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
            .with_mvcc(mvcc)
            .build();
        let conn = tmp_db.connect_limbo();
        conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
            .unwrap();
        conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
            .unwrap();
        conn.execute("INSERT INTO docs VALUES (1, 'alpha')")
            .unwrap();
        conn.execute("CREATE TABLE kids(doc_id INTEGER REFERENCES docs(id) ON DELETE CASCADE)")
            .unwrap();
        conn.execute("INSERT INTO kids VALUES (1)").unwrap();
        conn.execute("CREATE TABLE touch(x)").unwrap();

        // Under MVCC, BEGIN starts the transaction lazily; the wiper needs a
        // live write transaction, so touch an unrelated table first.
        conn.execute("BEGIN").unwrap();
        conn.execute("INSERT INTO touch VALUES (1)").unwrap();
        let mut wiper =
            turso_core::index_method::fts::FtsBackingRowWiper::new(&conn, MAIN_DB_ID, "docs_fts")
                .unwrap();
        run(&tmp_db, || wiper.step()).unwrap();
        drop(wiper);
        conn.execute("COMMIT").unwrap();

        conn.execute("PRAGMA foreign_keys = ON").unwrap();
        if let Err(err) = conn.execute("DROP TABLE docs") {
            panic!("DROP TABLE must not open the FTS store, got: {err} (mvcc={mvcc})");
        }
        assert!(
            limbo_exec_rows(&conn, "SELECT doc_id FROM kids").is_empty(),
            "the ON DELETE CASCADE deletes the child row (mvcc={mvcc})"
        );
    }
}

/// Worktree-local debug tool: dump the raw FTS backing rows of the whopper
/// database named by FTS_DUMP_DB, list physical duplicate keys, and re-run
/// the fts_match/base-scan differential per token on a fresh (disk-truth)
/// open. Does nothing without the env var.
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_dump_backing_rows_tool() {
    let Some(path) = std::env::var_os("FTS_DUMP_DB") else {
        return;
    };
    let tmp_db = TempDatabase::builder()
        .with_db_path(std::path::Path::new(&path))
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .build();
    let conn = tmp_db.connect_limbo();

    conn.execute("BEGIN").unwrap();
    let _ = limbo_exec_rows(&conn, "SELECT count(*) FROM fts_docs");
    let mut dumper =
        turso_core::index_method::fts::FtsBackingRowDumper::new(&conn, MAIN_DB_ID, "fts_docs_fts")
            .unwrap();
    run(&tmp_db, || dumper.step()).unwrap();
    let rows = std::mem::take(&mut dumper.rows);
    drop(dumper);
    conn.execute("ROLLBACK").unwrap();

    println!("total backing rows: {}", rows.len());
    let mut counts: std::collections::BTreeMap<&str, usize> = Default::default();
    for (path, _, _, _) in &rows {
        let kind = if path.starts_with("fts2/seg/") {
            "seg"
        } else if path.starts_with("fts2/chunk/") {
            "chunk"
        } else if path.starts_with("fts2/tomb/") {
            "tomb"
        } else {
            "other"
        };
        *counts.entry(kind).or_default() += 1;
    }
    println!("row kinds: {counts:?}");
    for window in rows.windows(2) {
        let (ap, ac, al, ah) = &window[0];
        let (bp, bc, bl, bh) = &window[1];
        if ap == bp && ac == bc {
            println!(
                "DUPLICATE KEY: path={ap} chunk_no={ac} len_a={al} hash_a={ah:016x} \
                 len_b={bl} hash_b={bh:016x} identical={}",
                al == bl && ah == bh
            );
        }
    }
    for (path, chunk_no, len, _) in &rows {
        if path.starts_with("fts2/seg/") || path.starts_with("fts2/control") {
            println!("row: {path} chunk_no={chunk_no} len={len}");
        }
    }
    let tomb_counts: std::collections::BTreeMap<String, usize> = rows
        .iter()
        .filter(|(p, _, _, _)| p.starts_with("fts2/tomb/"))
        .fold(Default::default(), |mut m, (p, _, _, _)| {
            *m.entry(p.clone()).or_default() += 1;
            m
        });
    println!("tombstone rows per segment: {tomb_counts:?}");

    for token in [
        "alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel",
    ] {
        let sql = format!(
            "SELECT \
               (SELECT group_concat(id) FROM (\
                  SELECT id FROM fts_docs WHERE fts_match(body, '{token}') \
                  EXCEPT \
                  SELECT id FROM fts_docs WHERE (' '||body||' ') LIKE '% {token} %')), \
               (SELECT group_concat(id) FROM (\
                  SELECT id FROM fts_docs WHERE (' '||body||' ') LIKE '% {token} %' \
                  EXCEPT \
                  SELECT id FROM fts_docs WHERE fts_match(body, '{token}')))"
        );
        let rows = limbo_exec_rows(&conn, &sql);
        println!("differential {token}: {rows:?}");
    }
}

/// Deterministic reproduction of the multiprocess torn-read anomaly the
/// whopper FTS differential caught (worktree-local; asserts CONSISTENCY, so
/// it is RED while the bug exists).
///
/// Mechanism under test: `Pager::read_page`'s cache-hit fast path returns
/// shared-cache pages with no per-snapshot validation. The cache is shared
/// by every connection of one Database (one "process"), while commits from
/// another Database over the same file (another "process") do not write
/// through it. A connection holding an old read snapshot legally re-loads
/// old-version pages into the shared cache after a sibling's
/// changed-detection cleared it; a fresh-snapshot sibling then cache-hits a
/// MIXTURE of old and new pages inside one statement.
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn multiprocess_shared_cache_serves_snapshot_consistent_pages() {
    use turso_core::{Database, DatabaseOpts, OpenFlags};
    use turso_sqlite::SqliteDialect;
    // Multiprocess WAL needs an IO backend with shared-memory coordination.
    // The default platform IO has it on unix but not on Windows (only the
    // IOCP backend does there), and the open below refuses without it.
    {
        let probe: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
        if !probe.supports_shared_wal_coordination() {
            println!("skipping: platform IO does not support multiprocess WAL");
            return;
        }
    }
    let tmp_dir = tempfile::TempDir::new().unwrap();
    let path = tmp_dir.path().join("torn.db");
    let path = path.to_str().unwrap();
    let open = || {
        let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
        Database::open_file_with_flags(
            io,
            path,
            OpenFlags::default(),
            DatabaseOpts::new()
                .with_multiprocess_wal(true)
                .with_index_method(true),
            None,
            Arc::new(SqliteDialect),
        )
        .unwrap()
    };
    let db1 = open();
    let db2 = open();

    let setup = db1
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    setup
        .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    setup
        .execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    for id in 0..200 {
        setup
            .execute(format!(
                "INSERT INTO docs VALUES ({id}, 'alpha filler{id}')"
            ))
            .unwrap();
    }

    let run_rows = |conn: &Arc<turso_core::Connection>, sql: &str| -> Vec<Vec<turso_core::Value>> {
        let mut stmt = conn.prepare(sql).unwrap();
        let mut rows = Vec::new();
        loop {
            match stmt.step().unwrap() {
                turso_core::StepResult::Row => {
                    rows.push(stmt.row().unwrap().get_values().cloned().collect());
                }
                turso_core::StepResult::IO => {
                    stmt._io().step().unwrap();
                }
                turso_core::StepResult::Done => break,
                r => panic!("unexpected step result {r:?}"),
            }
        }
        rows
    };

    // Step 1: "process" 1, connection X pins an old snapshot and warms the
    // shared cache with FTS backing pages at that snapshot.
    let conn_x = db1
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn_x.execute("BEGIN").unwrap();
    let _ = run_rows(
        &conn_x,
        "SELECT count(*) FROM docs WHERE fts_match(body, 'alpha')",
    );

    // Step 2: "process" 2 commits FTS churn — deletes make old postings
    // dead (tombstones) and add new ones. Process 1's cache sees none of it.
    let writer = db2
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    for id in 0..50 {
        writer
            .execute(format!(
                "UPDATE docs SET body = 'bravo fresh{id}' WHERE id = {id}"
            ))
            .unwrap();
    }

    // Step 3: process 1, connection Z begins a fresh snapshot: its
    // changed-detection clears the shared cache and loads some NEW pages.
    let conn_z = db1
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let _ = run_rows(&conn_z, "SELECT count(*) FROM docs WHERE id < 10");

    // Step 4: connection X (still pinned at the OLD snapshot) runs another
    // FTS statement: its loads are bounded by its own snapshot and re-fill
    // the shared cache with OLD-version FTS pages.
    let _ = run_rows(
        &conn_x,
        "SELECT count(*) FROM docs WHERE fts_match(body, 'alpha')",
    );
    conn_x.execute("COMMIT").unwrap();

    // Step 5: a fresh-snapshot statement on process 1 must see a
    // self-consistent view: fts_match and the padded-LIKE base scan agree.
    // `conn_z`'s last-seen snapshot is already current, so its begin skips
    // the cache clear — it reads whatever mixture the shared cache holds.
    let conn_y = conn_z;
    for token in ["alpha", "bravo"] {
        let rows = run_rows(
            &conn_y,
            &format!(
                "SELECT \
                   (SELECT count(*) FROM (\
                      SELECT id FROM docs WHERE fts_match(body, '{token}') \
                      EXCEPT \
                      SELECT id FROM docs WHERE (' '||body||' ') LIKE '% {token} %')) \
                 + (SELECT count(*) FROM (\
                      SELECT id FROM docs WHERE (' '||body||' ') LIKE '% {token} %' \
                      EXCEPT \
                      SELECT id FROM docs WHERE fts_match(body, '{token}')))"
            ),
        );
        assert_eq!(
            rows,
            vec![vec![turso_core::Value::from_i64(0)]],
            "token {token}: fts_match and the base scan disagree — torn snapshot \
             served from the shared page cache"
        );
    }
}

/// B1 write-path auto-merge: single-row autocommit inserts must not let the
/// visible segment set grow past `PRAGMA fts_merge_threshold` by more than
/// the one segment the triggering statement itself appends. Runs in both
/// WAL and MVCC modes (in WAL the pager write lock serializes merges).
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_auto_merge_bounds_segment_count() {
    for mvcc in [false, true] {
        let tmp_db = TempDatabase::builder()
            .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
            .with_mvcc(mvcc)
            .build();
        let conn = tmp_db.connect_limbo();
        conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
            .unwrap();
        conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
            .unwrap();
        conn.execute("PRAGMA fts_merge_threshold = 4").unwrap();
        assert_eq!(
            limbo_exec_rows(&conn, "PRAGMA fts_merge_threshold"),
            vec![vec![rusqlite::types::Value::Integer(4)]]
        );

        const ROWS: i64 = 30;
        for id in 0..ROWS {
            conn.execute(format!("INSERT INTO docs VALUES ({id}, 'common doc {id}')"))
                .unwrap();
        }

        let stats = fts_stats_in_txn(&tmp_db, &conn, "docs", "docs_fts");
        let segment_count = stats.segment_count.expect("snapshot must be loaded");
        assert!(
            segment_count <= 5,
            "auto-merge must keep the visible set at threshold + 1 at most, \
             got {segment_count} segments (mvcc={mvcc})"
        );

        // Every document still matches exactly once through the merged view.
        assert_eq!(
            limbo_exec_rows(
                &conn,
                "SELECT count(*) FROM docs WHERE fts_match(body, 'common')"
            ),
            vec![vec![rusqlite::types::Value::Integer(ROWS)]],
            "mvcc={mvcc}"
        );
    }
}

/// B1: a merge-threshold of 0 disables the write path merge entirely — each
/// autocommit insert keeps appending its own segment.
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_auto_merge_disabled_by_zero_threshold() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .build();
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    conn.execute("PRAGMA fts_merge_threshold = 0").unwrap();
    for id in 0..12 {
        conn.execute(format!("INSERT INTO docs VALUES ({id}, 'plain doc {id}')"))
            .unwrap();
    }
    assert_eq!(
        fts_stats_in_txn(&tmp_db, &conn, "docs", "docs_fts").segment_count,
        Some(12),
        "threshold 0 must leave one segment per single-row insert"
    );
    assert!(
        conn.execute("PRAGMA fts_merge_threshold = -1").is_err(),
        "negative thresholds must be rejected"
    );
}

/// B1: a concurrent merge that holds every visible segment makes the
/// write-path merge skip silently. The writer's inserts must succeed, and
/// the deferred merge happens on a later insert once the segments are free.
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_auto_merge_skips_segments_another_merge_holds() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .with_mvcc(true)
        .build();
    let writer = tmp_db.connect_limbo();
    let merger = tmp_db.connect_limbo();

    writer
        .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    writer
        .execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    writer.execute("PRAGMA fts_merge_threshold = 2").unwrap();
    for id in 0..3 {
        writer
            .execute(format!("INSERT INTO docs VALUES ({id}, 'early doc {id}')"))
            .unwrap();
    }

    // The merger's open transaction holds the three early segments.
    merger.execute("BEGIN CONCURRENT").unwrap();
    merger.execute("OPTIMIZE INDEX docs_fts").unwrap();

    // Every insert is past the threshold, so each one attempts the merge.
    // The held segments must never fail the writer. The segments the
    // writer itself appends are free, so it merges those among themselves.
    for id in 10..16 {
        writer
            .execute(format!("INSERT INTO docs VALUES ({id}, 'later doc {id}')"))
            .unwrap_or_else(|e| {
                panic!("a contended auto-merge must skip, not fail the writer: {e}")
            });
    }
    merger.execute("COMMIT").unwrap();

    // The segments are free again: the next insert merges everything down.
    writer
        .execute("INSERT INTO docs VALUES (100, 'final doc')")
        .unwrap();
    let fresh = tmp_db.connect_limbo();
    let stats = fts_stats_in_txn(&tmp_db, &fresh, "docs", "docs_fts");
    let segment_count = stats.segment_count.expect("snapshot must be loaded");
    assert!(
        segment_count <= 3,
        "the deferred merge must collapse the backlog, got {segment_count} segments"
    );
    assert_eq!(
        limbo_exec_rows(
            &fresh,
            "SELECT count(*) FROM docs WHERE fts_match(body, 'doc')"
        ),
        vec![vec![rusqlite::types::Value::Integer(10)]],
        "every document must match exactly once after skipped and deferred merges"
    );
}

/// B2 helper: build one large (>100KB) merged segment from `rows` documents
/// with wide vocabulary, then return the connection. The follow-up OPTIMIZE
/// compacts the batch flushes into a single segment.
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
fn fts_build_large_segment(conn: &Arc<turso_core::Connection>, rows: usize) {
    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    let mut sql = String::from("INSERT INTO docs VALUES ");
    for id in 0..rows {
        if id > 0 {
            sql.push(',');
        }
        sql.push_str(&format!(
            "({id}, 'bulk document number{id} vocab{} vocab{} filler{} extra{} common corpus text')",
            id * 7 % 3000,
            id * 13 % 3000,
            id * 17 % 3000,
            id * 19 % 3000,
        ));
    }
    conn.execute(sql).unwrap();
    conn.execute("OPTIMIZE INDEX docs_fts").unwrap();
}

/// B2 tiered candidacy: the write-path merge must only rewrite the small
/// tier — one large segment plus many single-row segments merge down to
/// exactly two segments (the untouched large one and the merged smalls),
/// not one.
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_auto_merge_spares_large_segments() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .build();
    let conn = tmp_db.connect_limbo();
    fts_build_large_segment(&conn, 3000);
    let stats = fts_stats_in_txn(&tmp_db, &conn, "docs", "docs_fts");
    assert_eq!(stats.segment_count, Some(1));
    assert!(
        stats.cached_bytes.unwrap() > 100 * 1024,
        "premise: the merged segment must exceed the smallest merge layer \
         (100KB), got {} bytes",
        stats.cached_bytes.unwrap()
    );

    conn.execute("PRAGMA fts_merge_threshold = 2").unwrap();
    for id in 10_000..10_006 {
        conn.execute(format!("INSERT INTO docs VALUES ({id}, 'tiny doc {id}')"))
            .unwrap();
    }

    let stats = fts_stats_in_txn(&tmp_db, &conn, "docs", "docs_fts");
    assert_eq!(
        stats.segment_count,
        Some(2),
        "the large segment must not be rewritten by the small-tier merge"
    );
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT count(*) FROM docs WHERE fts_match(body, 'tiny')"
        ),
        vec![vec![rusqlite::types::Value::Integer(6)]]
    );
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT count(*) FROM docs WHERE fts_match(body, 'corpus')"
        ),
        vec![vec![rusqlite::types::Value::Integer(3000)]]
    );
}

/// B2 dead-space awareness: a segment that is at least half tombstoned is
/// picked by the write-path merge even when its size tier would spare it.
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_auto_merge_rewrites_tombstone_heavy_segments() {
    let tmp_db = TempDatabase::builder()
        .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
        .build();
    let conn = tmp_db.connect_limbo();
    fts_build_large_segment(&conn, 3000);
    let stats = fts_stats_in_txn(&tmp_db, &conn, "docs", "docs_fts");
    assert!(
        stats.cached_bytes.unwrap() > 100 * 1024,
        "premise: large segment"
    );

    // Tombstone 60% of the large segment, then trigger the write-path merge
    // exactly once (the second small insert pushes the count past the
    // threshold).
    conn.execute("DELETE FROM docs WHERE id < 1800").unwrap();
    conn.execute("PRAGMA fts_merge_threshold = 2").unwrap();
    for id in 10_000..10_002 {
        conn.execute(format!("INSERT INTO docs VALUES ({id}, 'tiny doc {id}')"))
            .unwrap();
    }

    let stats = fts_stats_in_txn(&tmp_db, &conn, "docs", "docs_fts");
    assert_eq!(
        stats.segment_count,
        Some(1),
        "a >=50% tombstoned segment must be rewritten regardless of its size tier"
    );
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT count(*) FROM docs WHERE fts_match(body, 'corpus')"
        ),
        vec![vec![rusqlite::types::Value::Integer(1200)]],
        "only the live documents survive the compaction"
    );
    assert_eq!(
        limbo_exec_rows(
            &conn,
            "SELECT count(*) FROM docs WHERE fts_match(body, 'tiny')"
        ),
        vec![vec![rusqlite::types::Value::Integer(2)]]
    );
}

/// While two other connections run a loop of single-row UPDATEs, each in
/// its own BEGIN CONCURRENT transaction, an OPTIMIZE in a BEGIN CONCURRENT
/// transaction must succeed within a bounded number of attempts. Afterwards
/// the index must agree with the table.
///
/// The transactions overlap, so UPDATEs commit tombstones for documents
/// that a merge in progress is moving. A merge keeps the identity that keys
/// each tombstone, so an UPDATE and a merge never conflict. The retry loop
/// only covers engine-level contention (checkpoints, schema reloads).
///
/// The connections must not use plain write transactions here. Plain MVCC
/// write transactions take one exclusive slot, and two tight UPDATE loops
/// hold that slot almost all of the time, so OPTIMIZE would starve for a
/// reason that has nothing to do with the index.
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
#[test]
fn fts_optimize_succeeds_under_concurrent_update_churn() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let tmp_db = Arc::new(
        TempDatabase::builder()
            .with_opts(turso_core::DatabaseOpts::new().with_index_method(true))
            .with_mvcc(true)
            .build(),
    );
    let setup = tmp_db.connect_limbo();
    setup
        .execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    setup
        .execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    for id in 0..40 {
        setup
            .execute(format!("INSERT INTO docs VALUES ({id}, 'seed doc {id}')"))
            .unwrap();
    }

    let stop = Arc::new(AtomicBool::new(false));
    let mut updaters = Vec::new();
    // Two updaters on disjoint id ranges. They never conflict with each
    // other on base rows.
    for (lo, hi) in [(0i64, 20i64), (20, 40)] {
        let tmp_db = Arc::clone(&tmp_db);
        let stop = Arc::clone(&stop);
        updaters.push(std::thread::spawn(move || {
            let conn = tmp_db.connect_limbo();
            // Keep the churn manual-OPTIMIZE-shaped: no write-path merges.
            conn.execute("PRAGMA fts_merge_threshold = 0").unwrap();
            let mut round = 0i64;
            let mut committed = 0u64;
            while !stop.load(Ordering::Acquire) {
                for id in lo..hi {
                    if stop.load(Ordering::Acquire) {
                        break;
                    }
                    let update =
                        format!("UPDATE docs SET body = 'round {round} doc {id}' WHERE id = {id}");
                    match run_in_concurrent_transaction(&conn, &update) {
                        Ok(()) => committed += 1,
                        Err(
                            turso_core::LimboError::Busy
                            | turso_core::LimboError::BusySnapshot
                            | turso_core::LimboError::WriteWriteConflict
                            | turso_core::LimboError::CommitDependencyAborted
                            | turso_core::LimboError::SchemaUpdated,
                        ) => {}
                        Err(e) => panic!("updater failed abnormally: {e}"),
                    }
                }
                round += 1;
            }
            committed
        }));
    }

    // Give the churn a moment to be genuinely concurrent.
    std::thread::sleep(std::time::Duration::from_millis(50));

    let optimizer = tmp_db.connect_limbo();
    const MAX_ATTEMPTS: usize = 500;
    let mut attempts = 0;
    let succeeded = loop {
        attempts += 1;
        match run_in_concurrent_transaction(&optimizer, "OPTIMIZE INDEX docs_fts") {
            Ok(()) => break true,
            Err(
                turso_core::LimboError::Busy
                | turso_core::LimboError::BusySnapshot
                | turso_core::LimboError::WriteWriteConflict
                | turso_core::LimboError::CommitDependencyAborted
                | turso_core::LimboError::SchemaUpdated,
            ) => {
                if attempts >= MAX_ATTEMPTS {
                    break false;
                }
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
            Err(e) => panic!("OPTIMIZE failed abnormally: {e}"),
        }
    };

    stop.store(true, Ordering::Release);
    let committed_updates: u64 = updaters
        .into_iter()
        .map(|updater| updater.join().unwrap())
        .sum();
    assert!(
        succeeded,
        "OPTIMIZE was starved for {MAX_ATTEMPTS} attempts under concurrent UPDATE churn"
    );
    assert!(
        committed_updates > 0,
        "the updaters must have committed some UPDATEs"
    );
    println!(
        "OPTIMIZE succeeded after {attempts} attempt(s) against {committed_updates} committed UPDATEs"
    );

    // The index is still coherent after the churn + merge.
    let check = tmp_db.connect_limbo();
    assert_eq!(
        limbo_exec_rows(
            &check,
            "SELECT count(*) FROM docs WHERE fts_match(body, 'doc')"
        ),
        vec![vec![rusqlite::types::Value::Integer(40)]]
    );
}

/// Run one statement inside its own BEGIN CONCURRENT transaction. On any
/// error the transaction is rolled back, so the connection is ready for the
/// next attempt.
#[cfg(all(feature = "fts", feature = "test_helper", not(target_family = "wasm")))]
fn run_in_concurrent_transaction(
    conn: &Arc<turso_core::Connection>,
    sql: &str,
) -> turso_core::Result<()> {
    conn.execute("BEGIN CONCURRENT")?;
    let result = conn.execute(sql).and_then(|()| conn.execute("COMMIT"));
    if result.is_err() {
        let _ = conn.execute("ROLLBACK");
    }
    result
}

#[turso_macros::test]
fn rejected_index_method_value_keeps_row_and_index_consistent(tmp_db: TempDatabase) {
    // The index method rejects the new value after the UPDATE already
    // removed the row's old index entries, so the statement needs a
    // statement savepoint: on error the entries come back, the transaction
    // survives, and the index still finds the row.
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE vectors (id INTEGER PRIMARY KEY, embedding)")
        .unwrap();
    conn.execute("CREATE INDEX vectors_idx ON vectors USING toy_vector_sparse_ivf (embedding)")
        .unwrap();
    conn.execute("INSERT INTO vectors VALUES (1, vector32_sparse('[1,0,0]'))")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    assert!(conn
        .execute("UPDATE vectors SET embedding = 'zz' WHERE id = 1")
        .is_err());
    assert!(!conn.get_auto_commit(), "the transaction must survive");
    conn.execute("COMMIT").unwrap();
    let rows: Vec<(i64,)> = conn.exec_rows(
        "SELECT id FROM vectors \
         ORDER BY vector_distance_jaccard(embedding, vector32_sparse('[1,0,0]')) LIMIT 5",
    );
    assert_eq!(
        rows,
        vec![(1,)],
        "the query must still find the row through the index"
    );
    // integrity_check still reports the row missing from the backing
    // B-trees: index-method writes survive transaction rollback, a
    // pre-existing bug (main corrupts the same way through plain ROLLBACK
    // and autocommit error rollback). Once that is fixed, assert
    // integrity_check here too.
}

#[turso_macros::test]
fn fts_drop_index_fails_while_an_fts_query_is_reading(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    conn.execute("CREATE TABLE d(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX fx ON d USING fts(body)")
        .unwrap();
    for id in 1..=50 {
        conn.execute(format!("INSERT INTO d VALUES ({id}, 'word{id} common')"))
            .unwrap();
    }

    let mut select = conn
        .prepare("SELECT id FROM d WHERE fts_match(body, 'common')")
        .unwrap();
    let mut rows = 0;
    loop {
        match select.step().unwrap() {
            turso_core::StepResult::Row => {
                rows += 1;
                if rows == 1 {
                    let err = conn.execute("DROP INDEX fx").unwrap_err();
                    assert!(
                        matches!(err, turso_core::LimboError::TableLocked),
                        "{err:?}"
                    );
                }
            }
            turso_core::StepResult::IO => select._io().step().unwrap(),
            turso_core::StepResult::Done => break,
            r => panic!("unexpected step result: {r:?}"),
        }
    }
    assert_eq!(rows, 50);
    drop(select);

    conn.execute("DROP INDEX fx").unwrap();
    let integrity: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
    assert_eq!(integrity, vec![("ok".to_string(),)]);
}
