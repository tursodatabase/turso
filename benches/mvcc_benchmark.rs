use std::num::NonZeroUsize;
use std::sync::Arc;
#[cfg(not(feature = "codspeed"))]
use std::time::{Duration, Instant};
use turso_sqlite::SqliteDialect;

#[cfg(not(feature = "codspeed"))]
use criterion::{
    async_executor::FuturesExecutor, criterion_group, criterion_main, Bencher, Criterion,
    Throughput,
};

#[cfg(feature = "codspeed")]
use codspeed_criterion_compat::{
    async_executor::FuturesExecutor, criterion_group, criterion_main, Bencher, Criterion,
    Throughput,
};

use turso_core::mvcc::clock::MvccClock;
use turso_core::mvcc::database::{MvStore, Row, RowID, RowKey};
use turso_core::types::{IOResult, ImmutableRecord, Text};
use turso_core::{alloc::DynAllocator, SessionRole};
use turso_core::{ConnectOpts, Connection, Database, MemoryIO, Statement, StepResult, Value};

struct BenchDb {
    _db: Arc<Database>,
    conn: Arc<Connection>,
    mvcc_store: Arc<MvStore<MvccClock, DynAllocator>>,
}

fn bench_db() -> BenchDb {
    let io = Arc::new(MemoryIO::new());
    let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    // Enable MVCC via PRAGMA
    conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
    let mvcc_store = db.get_mv_store().clone().unwrap();
    BenchDb {
        _db: db,
        conn,
        mvcc_store,
    }
}

#[turso_macros::codspeed_criterion_benchmark]
fn bench(c: &mut Criterion) {
    let mut group = c.benchmark_group("mvcc-ops-throughput");
    group.throughput(Throughput::Elements(1));

    group.bench_function("begin_tx + rollback_tx", |b| {
        let db = bench_db();
        b.to_async(FuturesExecutor).iter(|| async {
            let conn = db.conn.clone();
            let tx_id = db.mvcc_store.begin_tx(conn.get_pager()).unwrap();
            db.mvcc_store
                .rollback_tx(tx_id, conn.get_pager(), &conn, turso_core::MAIN_DB_ID);
        })
    });

    let db = bench_db();
    group.bench_function("begin_tx + commit_tx", |b| {
        b.to_async(FuturesExecutor).iter(|| async {
            let conn = &db.conn;
            let tx_id = db.mvcc_store.begin_tx(conn.get_pager()).unwrap();
            let mv_store = &db.mvcc_store;
            let mut sm = mv_store
                .commit_tx(tx_id, conn, turso_core::MAIN_DB_ID)
                .unwrap();
            // TODO: sync IO hack
            loop {
                let res = sm.step(mv_store).unwrap();
                match res {
                    IOResult::IO(io) => io.wait(db._db.io.as_ref()).unwrap(),
                    IOResult::Done(_) => break,
                }
            }
        })
    });

    let db = bench_db();
    group.bench_function("begin_tx-read-commit_tx", |b| {
        b.to_async(FuturesExecutor).iter(|| async {
            let conn = &db.conn;
            let tx_id = db.mvcc_store.begin_tx(conn.get_pager()).unwrap();
            db.mvcc_store
                .read(
                    tx_id,
                    &RowID {
                        table_id: (-2).into(),
                        row_id: RowKey::Int(1),
                    },
                )
                .unwrap();
            let mv_store = &db.mvcc_store;
            let mut sm = mv_store
                .commit_tx(tx_id, conn, turso_core::MAIN_DB_ID)
                .unwrap();
            // TODO: sync IO hack
            loop {
                let res = sm.step(mv_store).unwrap();
                match res {
                    IOResult::IO(io) => io.wait(db._db.io.as_ref()).unwrap(),
                    IOResult::Done(_) => break,
                }
            }
        })
    });

    let db = bench_db();
    let record = ImmutableRecord::from_values(&vec![Value::Text(Text::new("World"))], 1).unwrap();
    let record_data = record.as_blob();
    group.bench_function("begin_tx-update-commit_tx", |b| {
        b.to_async(FuturesExecutor).iter(|| async {
            let conn = &db.conn;
            let tx_id = db.mvcc_store.begin_tx(conn.get_pager()).unwrap();
            db.mvcc_store
                .update(
                    tx_id,
                    Row::new_table_row(RowID::new((-2).into(), RowKey::Int(1)), record_data)
                        .unwrap(),
                )
                .unwrap();
            let mv_store = &db.mvcc_store;
            let mut sm = mv_store
                .commit_tx(tx_id, conn, turso_core::MAIN_DB_ID)
                .unwrap();
            // TODO: sync IO hack
            loop {
                let res = sm.step(mv_store).unwrap();
                match res {
                    IOResult::IO(io) => io.wait(db._db.io.as_ref()).unwrap(),
                    IOResult::Done(_) => break,
                }
            }
        })
    });

    let db = bench_db();
    let tx_id = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    db.mvcc_store
        .insert(
            tx_id,
            Row::new_table_row(RowID::new((-2).into(), RowKey::Int(1)), record_data).unwrap(),
        )
        .unwrap();
    group.bench_function("read", |b| {
        b.to_async(FuturesExecutor).iter(|| async {
            db.mvcc_store
                .read(
                    tx_id,
                    &RowID {
                        table_id: (-2).into(),
                        row_id: RowKey::Int(1),
                    },
                )
                .unwrap();
        })
    });

    let db = bench_db();
    let tx_id = db.mvcc_store.begin_tx(db.conn.get_pager()).unwrap();
    db.mvcc_store
        .insert(
            tx_id,
            Row::new_table_row(RowID::new((-2).into(), RowKey::Int(1)), record_data).unwrap(),
        )
        .unwrap();
    group.bench_function("update", |b| {
        b.to_async(FuturesExecutor).iter(|| async {
            db.mvcc_store
                .update(
                    tx_id,
                    Row::new_table_row(RowID::new((-2).into(), RowKey::Int(1)), record_data)
                        .unwrap(),
                )
                .unwrap();
        })
    });
}

// ---------------------------------------------------------------------------
// "Huge multi-write" batch-insert benchmark.
//
// Models the shape of a workload that hit a pathological MVCC slowdown: a single
// batch `INSERT ... SELECT` that joins a `VALUES` list of new rows against a
// one-row `metadata` table and inserts them into a table with a UNIQUE index,
// with `RETURNING`. The hot path is a per-row eq-only probe (`NoConflict` on the
// UNIQUE `seq` index, and `NotExists` on the INTEGER PRIMARY KEY rowid).
//
// The `pending_invisible` parameter opens a second connection that holds an
// uncommitted `BEGIN CONCURRENT` transaction full of entries that are invisible
// to the measured connection — reproducing concurrent in-flight batch inserts.
// Before the eq-only seek bound was added, each probe scanned O(pending) invisible
// skiplist entries, so the benchmark's time grew with `pending`; after the fix it
// should stay roughly flat.
//
// Two variants isolate the two seek paths via `GhostPlacement`:
// - `IndexProbe`  (`mvcc-huge-multi-write`): ghost rows have LOW rowids and HIGH
//   `seq`, so only the eq-only *index* probe (`seek_index`) walks toward them.
// - `RowidProbe`  (`mvcc-huge-multi-write-rowid`): ghost rows have HIGH rowids and
//   LOW `seq`, so only the eq-only *table-rowid* probe (`seek_rowid`) walks toward
//   them.
// ---------------------------------------------------------------------------

/// Selects which per-row eq-only probe the invisible ghost rows force to scan,
/// by placing the ghosts in that probe's forward seek path (and out of the
/// other's).
#[derive(Clone, Copy)]
enum GhostPlacement {
    /// Low rowid, high `seq`: exercises `seek_index` (the UNIQUE-index probe).
    IndexProbe,
    /// High rowid, low `seq`: exercises `seek_rowid` (the INTEGER PRIMARY KEY probe).
    RowidProbe,
}

/// Number of anonymized payload (TEXT) columns on `core`, mirroring wide rows
/// without reproducing any real schema.
const HUGE_WRITE_PAYLOAD_COLS: usize = 8;
/// Rows inserted per measured batch (kept small so the benchmark stays quick while
/// exercising the same per-row index-probe path as a much larger batch).
const HUGE_WRITE_ROWS_PER_BATCH: usize = 32;
/// First rowid/`seq` the measured batches use. Kept above every ghost *rowid* so
/// the table's rowid-uniqueness seek never walks into the ghost rows.
const HUGE_WRITE_SEQ_BASE: i64 = 1_000_000;
/// The ghost connection's invisible index entries use `seq` values far above
/// anything the measured batch inserts, so every measured eq-only index probe
/// scans toward them (pre-fix) rather than stopping at a visible neighbor.
const GHOST_SEQ_BASE: i64 = 100_000_000;
/// For `GhostPlacement::RowidProbe`, the ghost rows' *rowids* sit far above any
/// rowid the measured batch reaches (which climbs from `HUGE_WRITE_SEQ_BASE` over
/// a run), so every measured table-rowid probe scans toward them (pre-fix) rather
/// than stopping at a visible neighbor.
const GHOST_ROWID_BASE: i64 = 1_000_000_000;
/// Rebuild the database (and ghost) every this many measured batches to keep the
/// committed-row footprint bounded over a long Criterion run.
#[cfg(not(feature = "codspeed"))]
const HUGE_WRITE_RESET_EVERY: u64 = 2_000;

fn payload_columns() -> String {
    (0..HUGE_WRITE_PAYLOAD_COLS)
        .map(|c| format!("c{c}"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn create_core_table_sql() -> String {
    let cols = (0..HUGE_WRITE_PAYLOAD_COLS)
        .map(|c| format!("c{c} TEXT"))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "CREATE TABLE core(rowid_pk INTEGER PRIMARY KEY, seq INTEGER, {cols}, \
         rank INTEGER, row_number INTEGER, created_ts INTEGER, modified_ts INTEGER)"
    )
}

/// The anonymized, shrunken batch write. `?1` is the rolling base for the unique
/// `seq` (and rowid), so successive iterations insert disjoint, ascending keys.
fn build_huge_multi_write(rows: usize) -> String {
    let col_list = payload_columns();
    let mut values = String::new();
    for off in 0..rows {
        if off > 0 {
            values.push(',');
        }
        let payload = (0..HUGE_WRITE_PAYLOAD_COLS)
            .map(|c| format!("'v{c}'"))
            .collect::<Vec<_>>()
            .join(", ");
        // (payload..., rank, off)
        values.push_str(&format!("({payload}, 0, {off})"));
    }
    format!(
        "WITH metadata_values AS (SELECT max_row_number, latest_op_timestamp FROM metadata), \
         new_rows({col_list}, rank, off) AS (VALUES {values}) \
         INSERT INTO core (rowid_pk, seq, {col_list}, rank, row_number, created_ts, modified_ts) \
         SELECT ?1 + off, ?1 + off, {col_list}, rank, max_row_number + off, \
                latest_op_timestamp, latest_op_timestamp \
         FROM new_rows, metadata_values \
         RETURNING rowid_pk, row_number"
    )
}

fn ghost_insert_sql(pending: i64, placement: GhostPlacement) -> String {
    let col_list = payload_columns();
    let payload = (0..HUGE_WRITE_PAYLOAD_COLS)
        .map(|_| "'ghost'")
        .collect::<Vec<_>>()
        .join(", ");
    let mut values = String::new();
    for j in 0..pending {
        if j > 0 {
            values.push(',');
        }
        let (rowid, seq) = match placement {
            // Low rowid (out of the measured rowid seek's forward path), high seq
            // (in the measured index probe's forward path).
            GhostPlacement::IndexProbe => (j + 1, GHOST_SEQ_BASE + j),
            // High rowid (in the measured rowid seek's forward path), low seq
            // (out of the measured index probe's forward path).
            GhostPlacement::RowidProbe => (GHOST_ROWID_BASE + j, j + 1),
        };
        values.push_str(&format!("({rowid}, {seq}, {payload}, 0, {seq}, 0, 0)"));
    }
    format!(
        "INSERT INTO core (rowid_pk, seq, {col_list}, rank, row_number, created_ts, modified_ts) \
         VALUES {values}"
    )
}

/// A fresh MVCC database with the benchmark schema and, optionally, a ghost
/// connection holding `pending` uncommitted (invisible) index entries.
struct HugeMultiWriteHarness {
    db: Arc<Database>,
    conn: Arc<Connection>,
    // Held only to keep the BEGIN CONCURRENT transaction (and its invisible rows)
    // alive for the lifetime of the harness.
    _ghost: Option<Arc<Connection>>,
}

impl HugeMultiWriteHarness {
    fn new(pending: i64, placement: GhostPlacement) -> Self {
        // In-memory IO: no fsync per commit, so the measurement reflects the
        // CPU-bound index-probe path the eq-only seek bound affects.
        let io = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
        // Keep everything in MvStore so the measurement reflects the in-memory
        // index path rather than checkpoint I/O.
        conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
            .unwrap();
        conn.wal_auto_actions_disable();
        conn.execute("CREATE TABLE metadata(max_row_number INTEGER, latest_op_timestamp INTEGER)")
            .unwrap();
        conn.execute("INSERT INTO metadata VALUES (1000000, 1700000000)")
            .unwrap();
        conn.execute(create_core_table_sql()).unwrap();
        conn.execute("CREATE UNIQUE INDEX idx_core_seq ON core(seq)")
            .unwrap();

        let ghost = (pending > 0).then(|| {
            let ghost = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
            ghost.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
            ghost.execute("BEGIN CONCURRENT").unwrap();
            ghost.execute(ghost_insert_sql(pending, placement)).unwrap();
            // Intentionally not committed: these rows stay invisible to `conn`.
            ghost
        });

        Self {
            db,
            conn,
            _ghost: ghost,
        }
    }
}

fn run_to_completion(db: &Arc<Database>, stmt: &mut Statement) {
    loop {
        match stmt.step().unwrap() {
            StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => {
                db.io.step().unwrap();
            }
            // Drain the RETURNING rows.
            StepResult::Row => {}
            StepResult::Done => break,
            StepResult::Busy => panic!("the benchmark statement returned Busy"),
            StepResult::Interrupt => panic!("the benchmark statement was interrupted"),
        }
    }
}

#[turso_macros::codspeed_criterion_benchmark]
fn run_huge_multi_write(c: &mut Criterion, group_name: &str, placement: GhostPlacement) {
    let idx1 = NonZeroUsize::new(1).unwrap();
    let sql = build_huge_multi_write(HUGE_WRITE_ROWS_PER_BATCH);

    let mut group = c.benchmark_group(group_name);
    group.sample_size(10);
    group.throughput(Throughput::Elements(HUGE_WRITE_ROWS_PER_BATCH as u64));

    for &pending in &[0i64, 1_000, 4_000] {
        group.bench_function(
            format!("rows={HUGE_WRITE_ROWS_PER_BATCH}/pending_invisible={pending}"),
            |b| {
                // codspeed-criterion-compat does not run the closure of `iter_custom`,
                // so a CodSpeed build runs one batch per `iter` call. The harness is
                // built before `iter`, which keeps the database setup out of the
                // measurement. `iter` calls its closure only a few times, so the
                // committed rows stay bounded without a rebuild.
                #[cfg(feature = "codspeed")]
                {
                    let harness = HugeMultiWriteHarness::new(pending, placement);
                    let mut stmt = harness.conn.prepare(&sql).unwrap();
                    let mut base = HUGE_WRITE_SEQ_BASE;
                    b.iter(|| {
                        stmt.bind_at(idx1, Value::from_i64(base)).unwrap();
                        run_to_completion(&harness.db, &mut stmt);
                        stmt.reset().unwrap();
                        base += HUGE_WRITE_ROWS_PER_BATCH as i64;
                    });
                }
                #[cfg(not(feature = "codspeed"))]
                b.iter_custom(|iters| {
                    let mut total = Duration::ZERO;
                    let mut harness: Option<HugeMultiWriteHarness> = None;
                    let mut stmt: Option<Statement> = None;
                    let mut base = HUGE_WRITE_SEQ_BASE;
                    for i in 0..iters {
                        if i % HUGE_WRITE_RESET_EVERY == 0 {
                            // Rebuild from scratch (setup time is excluded from `total`).
                            let h = HugeMultiWriteHarness::new(pending, placement);
                            stmt = Some(h.conn.prepare(&sql).unwrap());
                            harness = Some(h);
                            base = HUGE_WRITE_SEQ_BASE;
                        }
                        let db = &harness.as_ref().unwrap().db;
                        let stmt = stmt.as_mut().unwrap();
                        stmt.bind_at(idx1, Value::from_i64(base)).unwrap();
                        let start = Instant::now();
                        run_to_completion(db, stmt);
                        total += start.elapsed();
                        stmt.reset().unwrap();
                        base += HUGE_WRITE_ROWS_PER_BATCH as i64;
                    }
                    total
                });
            },
        );
    }
    group.finish();
}

/// Guards the eq-only bound on the UNIQUE-index probe (`seek_index`): the ghost
/// rows' `seq` values sit above the measured batch, so each per-row `NoConflict`
/// probe would scan O(pending) invisible entries without the bound.
#[turso_macros::codspeed_criterion_benchmark]
fn bench_huge_multi_write(c: &mut Criterion) {
    run_huge_multi_write(c, "mvcc-huge-multi-write", GhostPlacement::IndexProbe);
}

/// Guards the eq-only bound on the table-rowid probe (`seek_rowid`): the ghost
/// rows' rowids sit above the measured batch, so each per-row `NotExists` probe
/// would scan O(pending) invisible entries without the bound. Time should stay
/// flat across `pending`; pre-fix it grew ~linearly (O(rows * pending)).
#[turso_macros::codspeed_criterion_benchmark]
fn bench_huge_multi_write_rowid(c: &mut Criterion) {
    run_huge_multi_write(c, "mvcc-huge-multi-write-rowid", GhostPlacement::RowidProbe);
}

/// Rows that one transaction of [`bench_foreign_key_child_insert`] writes.
const FK_ROWS_PER_TXN: i64 = 100;
/// Parent rows of [`bench_foreign_key_child_insert`]. The child rows of one
/// transaction have different parent rows.
const FK_PARENTS: i64 = 1_000;
/// Transactions that [`bench_foreign_key_child_insert`] runs on one database.
/// Then it makes a new database, so that the committed rows stay bounded.
const FK_TXNS_PER_DB: u64 = 200;

/// Child inserts with a foreign key check: one transaction inserts 100 child
/// rows with one statement each, and commits. Each insert probes its parent
/// key and records the key that it read, so a change of the cost to record
/// shows in the cases with foreign keys on. With foreign keys off, the inserts
/// run no foreign key check and record nothing. These cases are the control:
/// their difference from the cases with foreign keys on is the check and its
/// record together. No other transaction writes the parent table, so COMMIT
/// does not look at the keys again.
#[turso_macros::codspeed_criterion_benchmark]
fn bench_foreign_key_child_insert(c: &mut Criterion) {
    let mut group = c.benchmark_group("mvcc-foreign-key-child-insert");
    group.sample_size(10);
    group.throughput(Throughput::Elements(FK_ROWS_PER_TXN as u64));

    for (key, insert) in [
        ("rowid", "INSERT INTO child VALUES (?1, ?2, NULL)"),
        ("unique", "INSERT INTO child VALUES (?1, NULL, 'k' || ?2)"),
    ] {
        for (foreign_keys, setting) in [(true, "on"), (false, "off")] {
            group.bench_function(format!("key={key}/foreign_keys={setting}"), |b| {
                measure_on_fresh_state(
                    b,
                    FK_TXNS_PER_DB,
                    || ChildWriter::new(insert, foreign_keys),
                    ChildWriter::insert_children,
                );
            });
        }
    }

    group.finish();
}

/// The cost of the COMMIT check of a probed parent key: a transaction that
/// inserted one child row commits, after the parent row got new versions that
/// its snapshot does not have. COMMIT reads each version of the parent row to
/// see that the row is still there. With no new version, COMMIT does not look
/// at the key.
#[turso_macros::codspeed_criterion_benchmark]
fn bench_foreign_key_commit_after_parent_updates(c: &mut Criterion) {
    let mut group = c.benchmark_group("mvcc-foreign-key-commit-after-parent-updates");
    group.sample_size(10);
    group.throughput(Throughput::Elements(1));

    for newer_versions in [0, 1_000] {
        group.bench_function(format!("newer_parent_versions={newer_versions}"), |b| {
            measure_on_fresh_state(
                b,
                OldSnapshotWriters::COUNT,
                || {
                    OldSnapshotWriters::new(
                        ChildIndexes::No,
                        "INSERT INTO child VALUES (?1, 1, NULL)",
                        |db| {
                            let mut update = db
                                .conn
                                .prepare("UPDATE parent SET n = n + 1 WHERE id = 1")
                                .unwrap();

                            for _ in 0..newer_versions {
                                run(db, &mut update, &[]);
                            }
                        },
                    )
                },
                OldSnapshotWriters::commit,
            );
        });
    }

    group.finish();
}

/// The cost of the COMMIT check of the child rows of a parent key: a
/// transaction that deleted one parent row commits, after another transaction
/// added child rows of other parent rows. With indexes on the child keys,
/// COMMIT looks up the keys of the deleted row in the indexes. Without them,
/// COMMIT compares each new row of the child table with the keys, so its time
/// grows with the number of new child rows. With no new child row, COMMIT does
/// not look at the child table.
#[turso_macros::codspeed_criterion_benchmark]
fn bench_foreign_key_commit_after_parent_delete(c: &mut Criterion) {
    let mut group = c.benchmark_group("mvcc-foreign-key-commit-after-parent-delete");
    group.sample_size(10);
    group.throughput(Throughput::Elements(1));

    for (child_indexes, setting) in [(ChildIndexes::Yes, "yes"), (ChildIndexes::No, "no")] {
        for new_child_rows in [0, OldSnapshotWriters::PARENTS_WITH_CHILDREN] {
            group.bench_function(
                format!("child_indexes={setting}/new_child_rows={new_child_rows}"),
                |b| {
                    measure_on_fresh_state(
                        b,
                        OldSnapshotWriters::COUNT,
                        || {
                            OldSnapshotWriters::new(
                                child_indexes,
                                "DELETE FROM parent WHERE id = ?1",
                                |db| {
                                    // The first COUNT parent rows get no child
                                    // row.
                                    db.connect(false)
                                        .execute(format!(
                                            "INSERT INTO child SELECT id, id, 'k' || id FROM parent \
                                             WHERE id > {} LIMIT {new_child_rows}",
                                            OldSnapshotWriters::COUNT
                                        ))
                                        .unwrap();
                                },
                            )
                        },
                        OldSnapshotWriters::commit,
                    );
                },
            );
        }
    }

    group.finish();
}

/// Runs `run` once for each iteration on a state that `setup` makes, and
/// measures only `run`. `run` gets the number of the iteration on this state.
/// After `runs_per_state` iterations, `setup` makes a new state.
///
/// codspeed-criterion-compat does not run the closure of `iter_custom`, so a
/// CodSpeed build makes one state before `iter`, which calls its closure only
/// a few times.
fn measure_on_fresh_state<S>(
    b: &mut Bencher<'_>,
    runs_per_state: u64,
    setup: impl Fn() -> S,
    mut run: impl FnMut(&mut S, u64),
) {
    #[cfg(feature = "codspeed")]
    {
        let mut state = setup();
        let mut iteration = 0;
        b.iter(|| {
            assert!(iteration < runs_per_state, "the state is used up");
            run(&mut state, iteration);
            iteration += 1;
        });
    }
    #[cfg(not(feature = "codspeed"))]
    b.iter_custom(|iters| {
        let mut total = Duration::ZERO;
        let mut state = None;

        for iteration in 0..iters {
            let run_on_state = iteration % runs_per_state;

            if run_on_state == 0 {
                // Drop the old state first, so that one database is in memory.
                drop(state.take());
                state = Some(setup());
            }

            let state = state.as_mut().expect("the first iteration makes a state");
            let start = Instant::now();
            run(state, run_on_state);
            total += start.elapsed();
        }

        total
    });
}

/// A connection that inserts child rows.
struct ChildWriter {
    db: ForeignKeyDb,
    _conn: Arc<Connection>,
    begin: Statement,
    insert: Statement,
    commit: Statement,
}

impl ChildWriter {
    /// `insert` takes the id of the child row and the id of its parent row.
    fn new(insert: &str, foreign_keys: bool) -> Self {
        let db = ForeignKeyDb::new(FK_PARENTS, ChildIndexes::No);
        let conn = db.connect(foreign_keys);

        Self {
            begin: conn.prepare("BEGIN CONCURRENT").unwrap(),
            insert: conn.prepare(insert).unwrap(),
            commit: conn.prepare("COMMIT").unwrap(),
            _conn: conn,
            db,
        }
    }

    /// Transaction number `txn` on this database: it inserts
    /// [`FK_ROWS_PER_TXN`] child rows, each of another parent row.
    fn insert_children(&mut self, txn: u64) {
        run(&self.db, &mut self.begin, &[]);
        let first_id = txn as i64 * FK_ROWS_PER_TXN;

        for id in first_id..first_id + FK_ROWS_PER_TXN {
            run(&self.db, &mut self.insert, &[id, id % FK_PARENTS + 1]);
        }

        run(&self.db, &mut self.commit, &[]);
    }
}

/// Open transactions that took their snapshot before another connection wrote,
/// and that wrote after it. Only the COMMIT of each one is measured.
struct OldSnapshotWriters {
    db: ForeignKeyDb,
    commits: Vec<OldSnapshotCommit>,
}

struct OldSnapshotCommit {
    _conn: Arc<Connection>,
    commit: Statement,
}

impl OldSnapshotWriters {
    /// The number of open transactions. Each one is measured once.
    const COUNT: u64 = 64;
    /// The parent rows that can get a child row from the other connection.
    const PARENTS_WITH_CHILDREN: i64 = 1_000;

    /// Each transaction runs `write` with its number, from 1, after
    /// `others_write` wrote on another connection.
    fn new(
        child_indexes: ChildIndexes,
        write: &str,
        others_write: impl FnOnce(&ForeignKeyDb),
    ) -> Self {
        let db = ForeignKeyDb::new(
            Self::COUNT as i64 + Self::PARENTS_WITH_CHILDREN,
            child_indexes,
        );
        let conns: Vec<_> = (0..Self::COUNT)
            .map(|_| {
                let conn = db.connect(true);
                db.begin_with_snapshot(&conn);
                conn
            })
            .collect();
        others_write(&db);
        let commits = conns
            .into_iter()
            .zip(1..)
            .map(|(conn, txn)| {
                let mut write = conn.prepare(write).unwrap();
                run(&db, &mut write, &[txn]);

                OldSnapshotCommit {
                    commit: conn.prepare("COMMIT").unwrap(),
                    _conn: conn,
                }
            })
            .collect();

        Self { db, commits }
    }

    /// Commits transaction number `txn`, from 0.
    fn commit(&mut self, txn: u64) {
        run(&self.db, &mut self.commits[txn as usize].commit, &[]);
    }
}

/// Whether the child table has an index on each of its foreign keys.
#[derive(Clone, Copy)]
enum ChildIndexes {
    Yes,
    No,
}

/// A fresh MVCC database with `parents` rows in `parent`. A row of `child`
/// references a parent row by its rowid (`parent_id`) or by its UNIQUE key
/// (`parent_code`).
struct ForeignKeyDb {
    db: Arc<Database>,
    conn: Arc<Connection>,
}

impl ForeignKeyDb {
    fn new(parents: i64, child_indexes: ChildIndexes) -> Self {
        let io = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
        // Keep every row version in the MvStore, so that the benchmarks measure
        // the versions and not checkpoint I/O.
        conn.execute("PRAGMA mvcc_checkpoint_threshold = -1")
            .unwrap();
        conn.wal_auto_actions_disable();
        conn.execute("CREATE TABLE parent(id INTEGER PRIMARY KEY, code TEXT UNIQUE, n INTEGER)")
            .unwrap();
        conn.execute(
            "CREATE TABLE child(id INTEGER PRIMARY KEY, \
             parent_id INTEGER REFERENCES parent(id), parent_code TEXT REFERENCES parent(code))",
        )
        .unwrap();

        match child_indexes {
            ChildIndexes::Yes => {
                conn.execute("CREATE INDEX child_parent_id ON child(parent_id)")
                    .unwrap();
                conn.execute("CREATE INDEX child_parent_code ON child(parent_code)")
                    .unwrap();
            }
            ChildIndexes::No => {}
        }

        conn.execute(format!(
            "WITH RECURSIVE seq(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM seq WHERE i < {parents}) \
             INSERT INTO parent SELECT i, 'k' || i, 0 FROM seq"
        ))
        .unwrap();

        Self { db, conn }
    }

    /// A new connection with foreign keys on or off.
    fn connect(&self, foreign_keys: bool) -> Arc<Connection> {
        let conn = self
            .db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.set_foreign_keys_enabled(foreign_keys);
        conn
    }

    /// Starts a concurrent transaction on `conn`, with its snapshot. A
    /// transaction takes its snapshot at its first statement.
    fn begin_with_snapshot(&self, conn: &Arc<Connection>) {
        conn.execute("BEGIN CONCURRENT").unwrap();
        let mut read = conn.prepare("SELECT count(*) FROM parent").unwrap();
        run(self, &mut read, &[]);
    }
}

/// Runs `stmt` with the parameters `params`, and resets it.
fn run(db: &ForeignKeyDb, stmt: &mut Statement, params: &[i64]) {
    for (position, param) in (1..).zip(params) {
        let position = NonZeroUsize::new(position).expect("positions start at 1");
        stmt.bind_at(position, Value::from_i64(*param)).unwrap();
    }

    run_to_completion(&db.db, stmt);
    stmt.reset().unwrap();
}

criterion_group! {
    name = benches;
    config = Criterion::default();
    targets = bench, bench_huge_multi_write, bench_huge_multi_write_rowid,
        bench_foreign_key_child_insert, bench_foreign_key_commit_after_parent_updates,
        bench_foreign_key_commit_after_parent_delete
}

criterion_main!(benches);
