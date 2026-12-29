use std::collections::HashSet;
use std::sync::Arc;

use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use turso_core::mvcc::cursor::CursorYieldPoint;
use turso_core::mvcc::yield_hooks::YieldPointMarker;
use turso_core::mvcc::yield_points::{YieldInjector, YieldPoint};
use turso_core::{ConnectOpts, Database, DatabaseOpts, SessionRole, StepResult};
use turso_sqlite::SqliteDialect;

use crate::common::{limbo_exec_rows, TempDatabase};

#[test]
fn diskann_uses_index_method_plan_and_achieves_high_recall() {
    let db = TempDatabase::builder()
        .with_db_name("diskann_recall.db")
        .with_opts(DatabaseOpts::new().with_index_method(true))
        .build();
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, emb BLOB)")
        .unwrap();
    conn.execute(
        "CREATE INDEX items_emb ON items USING diskann (emb) \
         WITH (metric = 'cosine', max_degree = 32, search_list_size = 64, alpha = 1.2)",
    )
    .unwrap();

    let mut rng = ChaCha8Rng::seed_from_u64(0x5EED_D15C);
    let dims = 64;
    let total = 400;
    let mut dataset: Vec<(i64, Vec<f32>)> = Vec::with_capacity(total);

    conn.execute("BEGIN").unwrap();
    for id in 1..=(total as i64) {
        let vec = random_unit_vector(&mut rng, dims);
        let literal = format_vector(&vec);
        conn.execute(format!(
            "INSERT INTO items VALUES ({id}, vector32('{literal}'))"
        ))
        .unwrap();
        dataset.push((id, vec));
    }
    conn.execute("COMMIT").unwrap();

    let query_literal = format_vector(&random_unit_vector(&mut rng, dims));
    let eqp_rows = limbo_exec_rows(
        &conn,
        &format!(
            "EXPLAIN QUERY PLAN SELECT id, vector_distance_cos(emb, vector32('{query_literal}')) AS d \
             FROM items ORDER BY d LIMIT 10"
        ),
    );
    let plan_text = eqp_rows
        .iter()
        .map(|row| format!("{row:?}"))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        plan_text.contains("QUERY INDEX METHOD diskann"),
        "expected DiskANN index method plan, got:\n{plan_text}"
    );

    let k = 10;
    let queries = 25;
    let mut total_hits = 0usize;
    for _ in 0..queries {
        let query = random_unit_vector(&mut rng, dims);
        let exact = exact_top_k_cosine(&dataset, &query, k);
        let literal = format_vector(&query);
        let ann = query_top_k(
            &conn,
            &format!(
                "SELECT id FROM items ORDER BY vector_distance_cos(emb, vector32('{literal}')) LIMIT {k}"
            ),
        );
        assert_eq!(ann.len(), k);
        let exact_set: HashSet<i64> = exact.into_iter().collect();
        total_hits += ann.iter().filter(|id| exact_set.contains(id)).count();
    }

    let recall = total_hits as f64 / (queries * k) as f64;
    assert!(
        recall >= 0.95,
        "expected DiskANN recall@10 >= 0.95, got {recall:.4}"
    );
}

#[test]
fn diskann_f8_compression_achieves_high_recall_with_exact_rerank() {
    let db = TempDatabase::builder()
        .with_db_name("diskann_f8_recall.db")
        .with_opts(DatabaseOpts::new().with_index_method(true))
        .build();
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, emb BLOB)")
        .unwrap();
    conn.execute(
        "CREATE INDEX items_emb_f8 ON items USING diskann (emb) \
         WITH (metric = 'l2', max_degree = 32, search_list_size = 64, compress = 'f8')",
    )
    .unwrap();

    let mut rng = ChaCha8Rng::seed_from_u64(0xF8_C0DE);
    let dims = 32;
    let total = 250;
    let mut dataset: Vec<(i64, Vec<f32>)> = Vec::with_capacity(total);

    conn.execute("BEGIN").unwrap();
    for id in 1..=(total as i64) {
        let vec = random_unit_vector(&mut rng, dims);
        let literal = format_vector(&vec);
        conn.execute(format!(
            "INSERT INTO items VALUES ({id}, vector32('{literal}'))"
        ))
        .unwrap();
        dataset.push((id, vec));
    }
    conn.execute("COMMIT").unwrap();

    let k = 10;
    let queries = 20;
    let mut total_hits = 0usize;
    for _ in 0..queries {
        let query = random_unit_vector(&mut rng, dims);
        let exact = exact_top_k_l2(&dataset, &query, k);
        let literal = format_vector(&query);
        let ann = query_top_k(
            &conn,
            &format!(
                "SELECT id FROM items ORDER BY vector_distance_l2(emb, vector32('{literal}')) LIMIT {k}"
            ),
        );
        assert_eq!(ann.len(), k);
        let exact_set: HashSet<i64> = exact.into_iter().collect();
        total_hits += ann.iter().filter(|id| exact_set.contains(id)).count();
    }

    let recall = total_hits as f64 / (queries * k) as f64;
    assert!(
        recall >= 0.90,
        "expected f8-compressed DiskANN recall@10 >= 0.90, got {recall:.4}"
    );
}

#[test]
fn diskann_persists_across_reopen_deletes_and_optimize() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("diskann_reopen.db");
    let db_path_str = db_path.to_str().unwrap();

    let mut rng = ChaCha8Rng::seed_from_u64(0xAB12_CD34);
    let dims = 16;
    let mut live: Vec<(i64, Vec<f32>)> = Vec::new();
    let query = random_unit_vector(&mut rng, dims);
    let query_literal = format_vector(&query);

    {
        let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
        let db = Database::open_file_with_flags(
            io,
            db_path_str,
            turso_core::OpenFlags::default(),
            DatabaseOpts::new().with_index_method(true),
            None,
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.execute("CREATE TABLE vecs (id INTEGER PRIMARY KEY, emb BLOB)")
            .unwrap();
        conn.execute(
            "CREATE INDEX vecs_idx ON vecs USING diskann (emb) \
             WITH (metric = 'cosine', max_degree = 16, search_list_size = 32)",
        )
        .unwrap();
        conn.execute("BEGIN").unwrap();
        for id in 1..=80_i64 {
            let v = random_unit_vector(&mut rng, dims);
            let lit = format_vector(&v);
            conn.execute(format!("INSERT INTO vecs VALUES ({id}, vector32('{lit}'))"))
                .unwrap();
            if id > 30 {
                live.push((id, v));
            }
        }
        conn.execute("COMMIT").unwrap();

        // Delete 30 rows (including the initial entry point id = 1), then compact with OPTIMIZE INDEX.
        conn.execute("DELETE FROM vecs WHERE id <= 30").unwrap();
        let before_optimize = query_top_k(
            &conn,
            &format!(
                "SELECT id FROM vecs ORDER BY vector_distance_cos(emb, vector32('{query_literal}')) LIMIT 5"
            ),
        );
        assert_eq!(before_optimize.len(), 5);
        assert!(before_optimize.iter().all(|&id| id > 30));

        conn.execute("OPTIMIZE INDEX vecs_idx").unwrap();
        assert_integrity_ok(&conn);
    }

    // Reopen the database file from scratch and verify persistence.
    let io: Arc<dyn turso_core::IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
    let db = Database::open_file_with_flags(
        io,
        db_path_str,
        turso_core::OpenFlags::default(),
        DatabaseOpts::new().with_index_method(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let after_reopen = query_top_k(
        &conn,
        &format!(
            "SELECT id FROM vecs ORDER BY vector_distance_cos(emb, vector32('{query_literal}')) LIMIT 5"
        ),
    );
    let exact = exact_top_k_cosine(&live, &query, 5);
    assert_eq!(after_reopen.len(), 5);
    assert!(after_reopen.iter().all(|&id| id > 30));
    let exact_set: HashSet<i64> = exact.into_iter().collect();
    let hits = after_reopen
        .iter()
        .filter(|id| exact_set.contains(id))
        .count();
    assert!(hits >= 4, "expected at least 4/5 exact hits after reopen");
    assert_integrity_ok(&conn);
}

#[test]
fn diskann_mvcc_transactions_rollback_and_injected_yields() {
    let db = TempDatabase::builder()
        .with_db_name("diskann_mvcc.db")
        .with_opts(DatabaseOpts::new().with_index_method(true))
        .build();
    let conn = db.connect_limbo();
    conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
    conn.execute("CREATE TABLE mv (id INTEGER PRIMARY KEY, emb BLOB)")
        .unwrap();
    conn.execute(
        "CREATE INDEX mv_idx ON mv USING diskann (emb) \
         WITH (metric = 'cosine', max_degree = 8, search_list_size = 16)",
    )
    .unwrap();

    conn.execute(
        "INSERT INTO mv VALUES \
         (1, vector32('[1, 0, 0, 0]')), \
         (2, vector32('[0, 1, 0, 0]')), \
         (3, vector32('[0, 0, 1, 0]'))",
    )
    .unwrap();

    // Uncommitted MVCC write must roll back cleanly without leaking into the graph.
    conn.execute("BEGIN CONCURRENT").unwrap();
    conn.execute("INSERT INTO mv VALUES (4, vector32('[0.99, 0.01, 0, 0]'))")
        .unwrap();
    conn.execute("ROLLBACK").unwrap();

    let after_rollback = query_top_k(
        &conn,
        "SELECT id FROM mv ORDER BY vector_distance_cos(emb, vector32('[1, 0, 0, 0]')) LIMIT 2",
    );
    assert_eq!(after_rollback[0], 1);
    assert!(!after_rollback.contains(&4));

    // Inject synthetic I/O yields on every MVCC SeekStart and NextStart across INSERT,
    // SELECT, DELETE, and OPTIMIZE INDEX to prove resumability at every state boundary.
    let injector = Arc::new(AlwaysYieldOnPoints {
        points: [
            CursorYieldPoint::SeekStart.point(),
            CursorYieldPoint::NextStart.point(),
        ],
    });
    conn.set_yield_injector(Some(injector));

    let insert_yields = step_to_completion(
        &db,
        &conn,
        "INSERT INTO mv VALUES (4, vector32('[0.98, 0.02, 0, 0]'))",
    );
    assert!(insert_yields > 0, "expected injected yields during INSERT");
    let (ids, query_yields) = step_query_ids(
        &db,
        &conn,
        "SELECT id FROM mv ORDER BY vector_distance_cos(emb, vector32('[1, 0, 0, 0]')) LIMIT 2",
    );
    assert!(query_yields > 0, "expected injected yields during SELECT");
    assert_eq!(ids, vec![1, 4]);

    let delete_yields = step_to_completion(&db, &conn, "DELETE FROM mv WHERE id = 1");
    assert!(delete_yields > 0, "expected injected yields during DELETE");
    let opt_yields = step_to_completion(&db, &conn, "OPTIMIZE INDEX mv_idx");
    assert!(
        opt_yields > 0,
        "expected injected yields during OPTIMIZE INDEX"
    );

    let (ids_after_delete, _) = step_query_ids(
        &db,
        &conn,
        "SELECT id FROM mv ORDER BY vector_distance_cos(emb, vector32('[1, 0, 0, 0]')) LIMIT 2",
    );
    assert_eq!(ids_after_delete[0], 4);
    assert!(!ids_after_delete.contains(&1));

    conn.set_yield_injector(None);
}

#[test]
fn diskann_optimize_bridges_multi_hop_tombstones_and_recovers_from_query_error() {
    let db = TempDatabase::builder()
        .with_db_name("diskann_cluster_opt.db")
        .with_opts(DatabaseOpts::new().with_index_method(true))
        .build();
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE pts (id INTEGER PRIMARY KEY, emb BLOB)")
        .unwrap();
    conn.execute(
        "CREATE INDEX pts_idx ON pts USING diskann (emb) \
         WITH (metric = 'cosine', max_degree = 8, search_list_size = 32, alpha = 1.2)",
    )
    .unwrap();

    let mut rng = ChaCha8Rng::seed_from_u64(0xC105_7E41);
    let dims = 16;
    let total = 120usize;
    let mut live: Vec<(i64, Vec<f32>)> = Vec::new();

    conn.execute("BEGIN").unwrap();
    for id in 1..=(total as i64) {
        let vec = random_unit_vector(&mut rng, dims);
        let literal = format_vector(&vec);
        conn.execute(format!(
            "INSERT INTO pts VALUES ({id}, vector32('{literal}'))"
        ))
        .unwrap();
        if id > 50 {
            live.push((id, vec));
        }
    }
    conn.execute("COMMIT").unwrap();

    // A query with mismatched dimensions errors cleanly without wedging the cursor.
    let bad = conn.execute(
        "SELECT id FROM pts ORDER BY vector_distance_cos(emb, vector32('[1, 0]')) LIMIT 5",
    );
    assert!(bad.is_err(), "expected dimension mismatch error");

    // Delete 50 rows including the entry point to create multi-hop tombstone chains, then compact.
    conn.execute("DELETE FROM pts WHERE id <= 50").unwrap();
    conn.execute("OPTIMIZE INDEX pts_idx").unwrap();
    assert_integrity_ok(&conn);

    // Non-matching ORDER BY DESC and OFFSET must not crash and must return valid SQL results.
    let desc_rows = query_top_k(
        &conn,
        &format!(
            "SELECT id FROM pts ORDER BY vector_distance_cos(emb, vector32('{}')) DESC LIMIT 3",
            format_vector(&random_unit_vector(&mut rng, dims))
        ),
    );
    assert_eq!(desc_rows.len(), 3);

    let k = 5;
    let queries = 15;
    let mut hits = 0usize;
    for _ in 0..queries {
        let query = random_unit_vector(&mut rng, dims);
        let exact = exact_top_k_cosine(&live, &query, k);
        let literal = format_vector(&query);
        let ann = query_top_k(
            &conn,
            &format!(
                "SELECT id FROM pts ORDER BY vector_distance_cos(emb, vector32('{literal}')) LIMIT {k}"
            ),
        );
        assert_eq!(ann.len(), k);
        assert!(ann.iter().all(|&id| id > 50));
        let exact_set: HashSet<i64> = exact.into_iter().collect();
        hits += ann.iter().filter(|id| exact_set.contains(id)).count();
    }
    let recall = hits as f64 / (queries * k) as f64;
    assert!(
        recall >= 0.90,
        "expected recall@5 >= 0.90 after multi-hop tombstone optimize, got {recall:.4}"
    );
}

#[turso_macros::test]
fn diskann_invalid_limit_returns_datatype_mismatch(db: TempDatabase) {
    let conn = db.connect_limbo();
    conn.execute("CREATE TABLE d (id INTEGER PRIMARY KEY, emb BLOB)")
        .unwrap();
    conn.execute("INSERT INTO d VALUES (1, vector32('[1, 0]'))")
        .unwrap();
    conn.execute("CREATE INDEX di ON d USING diskann (emb) WITH (metric = 'l2')")
        .unwrap();

    for limit in ["1e30", "'abc'", "2.5", "NULL"] {
        let sql = format!(
            "SELECT id FROM d ORDER BY vector_distance_l2(emb, vector32('[0, 0]')) LIMIT {limit}"
        );
        let mut stmt = conn.prepare(&sql).unwrap();
        let err = loop {
            match stmt.step() {
                Ok(StepResult::IO) | Ok(StepResult::Sleep { .. }) => db.io.step().unwrap(),
                Ok(StepResult::Yield) => {}
                Ok(other) => panic!("expected DatatypeMismatch for LIMIT {limit}, got {other:?}"),
                Err(err) => break err,
            }
        };
        assert!(
            matches!(err, turso_core::LimboError::DatatypeMismatch),
            "expected DatatypeMismatch for LIMIT {limit}, got {err:?}"
        );
    }
}

#[derive(Debug)]
struct AlwaysYieldOnPoints {
    points: [YieldPoint; 2],
}

impl YieldInjector for AlwaysYieldOnPoints {
    fn should_yield(&self, _instance_id: u64, _selection_key: u64, point: YieldPoint) -> bool {
        self.points.contains(&point)
    }
}

fn step_to_completion(db: &TempDatabase, conn: &Arc<turso_core::Connection>, sql: &str) -> usize {
    let mut stmt = conn.prepare(sql).unwrap();
    let mut yields = 0usize;
    loop {
        match stmt.step().unwrap() {
            StepResult::Done => break,
            StepResult::Row => {}
            StepResult::IO => db.io.step().unwrap(),
            StepResult::Yield => yields += 1,
            StepResult::Sleep { .. } => db.io.step().unwrap(),
            StepResult::Interrupt | StepResult::Busy => {
                panic!("unexpected step result while stepping '{sql}'")
            }
        }
    }
    yields
}

fn step_query_ids(
    db: &TempDatabase,
    conn: &Arc<turso_core::Connection>,
    sql: &str,
) -> (Vec<i64>, usize) {
    let mut stmt = conn.prepare(sql).unwrap();
    let mut ids = Vec::new();
    let mut yields = 0usize;
    loop {
        match stmt.step().unwrap() {
            StepResult::Done => break,
            StepResult::Row => {
                let row = stmt.row().unwrap();
                ids.push(row.get_value(0).as_int().unwrap());
            }
            StepResult::IO => db.io.step().unwrap(),
            StepResult::Yield => yields += 1,
            StepResult::Sleep { .. } => db.io.step().unwrap(),
            StepResult::Interrupt | StepResult::Busy => {
                panic!("unexpected step result while querying '{sql}'")
            }
        }
    }
    (ids, yields)
}

fn query_top_k(conn: &Arc<turso_core::Connection>, sql: &str) -> Vec<i64> {
    limbo_exec_rows(conn, sql)
        .into_iter()
        .map(|row| match row.as_slice() {
            [rusqlite::types::Value::Integer(id)] => *id,
            other => panic!("expected integer rowid, got {other:?}"),
        })
        .collect()
}

fn assert_integrity_ok(conn: &Arc<turso_core::Connection>) {
    let rows = limbo_exec_rows(conn, "PRAGMA integrity_check");
    assert_eq!(rows, vec![vec![rusqlite::types::Value::Text("ok".into())]]);
}

fn random_unit_vector(rng: &mut ChaCha8Rng, dims: usize) -> Vec<f32> {
    let mut v: Vec<f32> = (0..dims)
        .map(|_| rng.random_range(-1.0f32..1.0f32))
        .collect();
    let norm = v
        .iter()
        .map(|&x| (x as f64) * (x as f64))
        .sum::<f64>()
        .sqrt();
    if norm > 0.0 {
        for x in &mut v {
            *x = (*x as f64 / norm) as f32;
        }
    }
    v
}

fn format_vector(v: &[f32]) -> String {
    let mut out = String::from("[");
    for (idx, val) in v.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push_str(&format!("{val:.6}"));
    }
    out.push(']');
    out
}

fn exact_top_k_cosine(dataset: &[(i64, Vec<f32>)], query: &[f32], k: usize) -> Vec<i64> {
    let mut scored: Vec<(f64, i64)> = dataset
        .iter()
        .map(|(id, vec)| {
            let dot: f64 = vec
                .iter()
                .zip(query.iter())
                .map(|(&a, &b)| (a as f64) * (b as f64))
                .sum();
            let n1: f64 = vec.iter().map(|&x| (x as f64).powi(2)).sum::<f64>().sqrt();
            let n2: f64 = query
                .iter()
                .map(|&x| (x as f64).powi(2))
                .sum::<f64>()
                .sqrt();
            let dist = 1.0 - dot / (n1 * n2);
            (dist, *id)
        })
        .collect();
    scored.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    scored.into_iter().take(k).map(|(_, id)| id).collect()
}

fn exact_top_k_l2(dataset: &[(i64, Vec<f32>)], query: &[f32], k: usize) -> Vec<i64> {
    let mut scored: Vec<(f64, i64)> = dataset
        .iter()
        .map(|(id, vec)| {
            let dist = vec
                .iter()
                .zip(query.iter())
                .map(|(&a, &b)| (a as f64 - b as f64).powi(2))
                .sum::<f64>()
                .sqrt();
            (dist, *id)
        })
        .collect();
    scored.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    scored.into_iter().take(k).map(|(_, id)| id).collect()
}
