//! The five TPC-C transactions: what the staff of a wholesale supplier does all
//! day.
//!
//!   - new_order    : a customer orders 5 to 15 items
//!   - payment      : a customer pays, often known only by last name
//!   - order_status : a customer asks for the status of the last order
//!   - delivery     : the oldest open order of each of the 10 districts is delivered
//!   - stock_level  : how many of the recently sold items are low on stock
//!
//! Each transaction runs in a WAL database with `BEGIN`, and in an MVCC
//! database with `BEGIN CONCURRENT`. One iteration runs 5 transactions of one
//! kind on one connection of the `turso` crate. There are no other connections,
//! so no transactions conflict.
//!
//! A warm-up runs before each iteration, and its time is not measured. It runs
//! 5 each of new_order, payment and delivery, and then 5 of the measured kind.
//! Thus the measured transactions use prepared statements and read rows that
//! other transactions changed.
//!
//! The database is a file with one warehouse, 10 times smaller than the
//! specification asks for. Each iteration gets a new copy of the file and runs
//! the same transactions, so its time does not depend on the iterations before
//! it. The page cache is larger than the database.
//!
//! No automatic checkpoint runs. Many transactions share the cost of a
//! checkpoint, so the time of an iteration would depend on whether it has one.
//! checkpoint_n_rows and mvcc_checkpoint_benchmark measure checkpoints.
//!
//! CodSpeed does not count the time in system calls, so its results do not
//! include the cost of the disk. A local run does.
//!
//! The specification also asks for customers and items of other warehouses, and
//! for new orders that roll back. This benchmark has neither. `perf/tpc-c` runs
//! a mix of all five transactions for a fixed time, and compares the throughput
//! with SQLite.
//!
//! Run:  cargo bench -p turso_benches --bench tpc_c_benchmark

#[cfg(not(feature = "codspeed"))]
use criterion::{
    criterion_group, criterion_main, BatchSize, BenchmarkId, Criterion, SamplingMode, Throughput,
};

#[cfg(feature = "codspeed")]
use codspeed_criterion_compat::{
    criterion_group, criterion_main, BatchSize, BenchmarkId, Criterion, SamplingMode, Throughput,
};

use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::path::Path;
use tempfile::TempDir;
use tokio::runtime;
use turso::transaction::TransactionBehavior;
use turso::{Builder, Connection, IntoParams, Row};

const SCHEMA: &str = include_str!("../perf/tpc-c/create_table_sqlite.sql");
const INDEXES: &str = include_str!("../perf/tpc-c/add_fkey_idx_sqlite.sql");
const POPULATE: &str = include_str!("tpc_c_populate.sql");

/// The number of transactions that an iteration measures
const TRANSACTIONS: u64 = 5;

// What tpc_c_populate.sql puts into the database
const WAREHOUSE: i64 = 1;
const DISTRICTS: i64 = 10;
const ITEMS: i64 = 10_000;
const CUSTOMERS_PER_DISTRICT: i64 = 300;
const LAST_NAMES: i64 = 100;

const NOW: &str = "2026-01-02 00:00:00";

struct Mode {
    /// The value of `PRAGMA journal_mode`
    name: &'static str,
    behavior: TransactionBehavior,
    /// The pragma, and its value, that turns automatic checkpoints off
    no_checkpoint: (&'static str, i64),
}

const MODES: [Mode; 2] = [
    Mode {
        name: "wal",
        behavior: TransactionBehavior::Deferred,
        no_checkpoint: ("wal_autocheckpoint", 0),
    },
    Mode {
        name: "mvcc",
        behavior: TransactionBehavior::Concurrent,
        no_checkpoint: ("mvcc_checkpoint_threshold", -1),
    },
];

#[derive(Clone, Copy)]
enum TransactionKind {
    NewOrder,
    Payment,
    OrderStatus,
    Delivery,
    StockLevel,
}

impl TransactionKind {
    const ALL: [TransactionKind; 5] = [
        TransactionKind::NewOrder,
        TransactionKind::Payment,
        TransactionKind::OrderStatus,
        TransactionKind::Delivery,
        TransactionKind::StockLevel,
    ];

    fn name(self) -> &'static str {
        match self {
            TransactionKind::NewOrder => "new_order",
            TransactionKind::Payment => "payment",
            TransactionKind::OrderStatus => "order_status",
            TransactionKind::Delivery => "delivery",
            TransactionKind::StockLevel => "stock_level",
        }
    }

    /// How many rows one transaction adds to orders, new_orders and history
    fn added_rows(self) -> [i64; 3] {
        match self {
            TransactionKind::NewOrder => [1, 1, 0],
            TransactionKind::Payment => [0, 0, 1],
            TransactionKind::Delivery => [0, -DISTRICTS, 0],
            TransactionKind::OrderStatus | TransactionKind::StockLevel => [0, 0, 0],
        }
    }
}

#[turso_macros::codspeed_criterion_benchmark]
fn bench_tpc_c(criterion: &mut Criterion) {
    let runtime = runtime::Builder::new_current_thread().build().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let template = dir.path().join("template.db");
    runtime.block_on(create_database(&template));

    let mut group = criterion.benchmark_group("TPC-C");
    group.sampling_mode(SamplingMode::Flat);
    group.sample_size(10);
    group.throughput(Throughput::Elements(TRANSACTIONS));

    for kind in TransactionKind::ALL {
        for mode in &MODES {
            runtime.block_on(check(&template, mode, kind));
            group.bench_function(BenchmarkId::new(kind.name(), mode.name), |b| {
                b.iter_batched(
                    || runtime.block_on(Terminal::warmed_up(&template, mode, kind)),
                    |mut terminal| {
                        runtime.block_on(terminal.run(kind));
                        terminal
                    },
                    BatchSize::PerIteration,
                )
            });
        }
    }

    group.finish();
}

/// Runs one iteration and checks the rows that it leaves. Without this check, a
/// bug that skips work would look like an improvement.
async fn check(template: &Path, mode: &'static Mode, kind: TransactionKind) {
    let context = format!("{} in {} mode", kind.name(), mode.name);
    let mut terminal = Terminal::warmed_up(template, mode, kind).await;
    let before = count_rows(&terminal.conn).await;
    terminal.run(kind).await;
    let after = count_rows(&terminal.conn).await;

    let added: [i64; 3] = std::array::from_fn(|table| after[table] - before[table]);
    assert_eq!(
        added,
        kind.added_rows().map(|rows| rows * TRANSACTIONS as i64),
        "rows added to orders, new_orders and history by {context}"
    );

    for (condition, violations) in CONSISTENCY_CONDITIONS {
        let violations: i64 = query_row(&terminal.conn, violations, ())
            .await
            .get(0)
            .unwrap();
        assert_eq!(
            violations, 0,
            "violations of \"{condition}\" after {context}"
        );
    }

    // stock_level changes no rows, so the checks above cannot see a wrong
    // answer.
    if let TransactionKind::StockLevel = kind {
        let terminal = Terminal::open(template, mode).await;
        let low_stock = count_low_stock(&terminal.conn, 1, 301, 20).await;
        assert_eq!(
            low_stock, 24,
            "items with low stock, as counted by SQLite, for {context}"
        );
    }
}

/// The number of rows in orders, new_orders and history
async fn count_rows(conn: &Connection) -> [i64; 3] {
    let row = query_row(
        conn,
        "SELECT (SELECT count(*) FROM orders), (SELECT count(*) FROM new_orders),
           (SELECT count(*) FROM history)",
        (),
    )
    .await;

    [0, 1, 2].map(|column| row.get(column).unwrap())
}

/// 6 of the 12 consistency conditions in clause 3.3.2 of the specification, and
/// a query for each one that counts the rows that violate it. The queries are
/// correct only for a database with one warehouse.
const CONSISTENCY_CONDITIONS: [(&str, &str); 6] = [
    (
        "1: the payments of a warehouse are the payments of its districts",
        "SELECT count(*) FROM warehouse
         WHERE abs(w_ytd - (SELECT sum(d_ytd) FROM district)) > 0.01",
    ),
    (
        "2: the next order of a district follows its last order and its last open order",
        "SELECT count(*) FROM district
         WHERE d_next_o_id - 1 IS NOT (SELECT max(o_id) FROM orders WHERE o_d_id = d_id)
           OR d_next_o_id - 1 IS NOT (SELECT max(no_o_id) FROM new_orders WHERE no_d_id = d_id)",
    ),
    (
        "3: the open orders of a district have no gaps",
        "SELECT count(*) FROM (
           SELECT 1 FROM new_orders GROUP BY no_d_id
           HAVING max(no_o_id) - min(no_o_id) + 1 <> count(*))",
    ),
    (
        "4: the orders of a district have as many lines as they say",
        "SELECT count(*) FROM district
         WHERE (SELECT sum(o_ol_cnt) FROM orders WHERE o_d_id = d_id)
           IS NOT (SELECT count(*) FROM order_line WHERE ol_d_id = d_id)",
    ),
    (
        "9: the payments of a district are in its history",
        "SELECT count(*) FROM district
         WHERE abs(d_ytd - (SELECT sum(h_amount) FROM history WHERE h_d_id = d_id)) > 0.01",
    ),
    (
        "12: a customer owes what was delivered and is not paid",
        "SELECT count(*) FROM customer
         WHERE abs(c_balance + c_ytd_payment - (
           SELECT total(ol_amount) FROM orders, order_line
           WHERE o_w_id = c_w_id AND o_d_id = c_d_id AND o_c_id = c_id
             AND ol_w_id = o_w_id AND ol_d_id = o_d_id AND ol_o_id = o_id
             AND ol_delivery_d IS NOT NULL)) > 0.01",
    ),
];

/// A terminal where an employee enters transactions. It has its own copy of the
/// database.
struct Terminal {
    conn: Connection,
    behavior: TransactionBehavior,
    /// Chooses the customers, the items and the amounts
    rng: ChaCha8Rng,
    _dir: TempDir,
}

impl Terminal {
    async fn warmed_up(template: &Path, mode: &Mode, kind: TransactionKind) -> Self {
        let mut terminal = Self::open(template, mode).await;

        for kind in [
            TransactionKind::NewOrder,
            TransactionKind::Payment,
            TransactionKind::Delivery,
            kind,
        ] {
            terminal.run(kind).await;
        }

        terminal
    }

    async fn open(template: &Path, mode: &Mode) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tpc-c.db");
        std::fs::copy(template, &path).unwrap();
        let conn = connect(&path).await;
        conn.pragma_update("cache_size", -65536).await.unwrap();
        conn.pragma_update("journal_mode", mode.name).await.unwrap();
        let (pragma, value) = mode.no_checkpoint;
        conn.pragma_update(pragma, value).await.unwrap();

        Self {
            conn,
            behavior: mode.behavior,
            rng: ChaCha8Rng::seed_from_u64(0),
            _dir: dir,
        }
    }

    /// Runs `TRANSACTIONS` transactions
    async fn run(&mut self, kind: TransactionKind) {
        for _ in 0..TRANSACTIONS {
            let tx = self
                .conn
                .transaction_with_behavior(self.behavior)
                .await
                .unwrap();
            let rng = &mut self.rng;

            match kind {
                TransactionKind::NewOrder => new_order(&tx, rng).await,
                TransactionKind::Payment => payment(&tx, rng).await,
                TransactionKind::OrderStatus => order_status(&tx, rng).await,
                TransactionKind::Delivery => delivery(&tx, rng).await,
                TransactionKind::StockLevel => stock_level(&tx, rng).await,
            }

            tx.commit().await.unwrap();
        }
    }
}

async fn new_order(tx: &Connection, rng: &mut ChaCha8Rng) {
    let district = rng.random_range(1..=DISTRICTS);
    let customer = nurand(rng, 127, CUSTOMERS_PER_DISTRICT);
    let line_count = rng.random_range(5..=15);

    query_row(
        tx,
        "SELECT c_discount, c_last, c_credit, w_tax FROM customer, warehouse
         WHERE w_id = ? AND c_w_id = w_id AND c_d_id = ? AND c_id = ?",
        (WAREHOUSE, district, customer),
    )
    .await;
    let order: i64 = query_row(
        tx,
        "SELECT d_next_o_id, d_tax FROM district WHERE d_w_id = ? AND d_id = ?",
        (WAREHOUSE, district),
    )
    .await
    .get(0)
    .unwrap();
    change_row(
        tx,
        "UPDATE district SET d_next_o_id = ? WHERE d_w_id = ? AND d_id = ?",
        (order + 1, WAREHOUSE, district),
    )
    .await;
    change_row(
        tx,
        "INSERT INTO orders (o_id, o_d_id, o_w_id, o_c_id, o_entry_d, o_ol_cnt, o_all_local)
         VALUES (?, ?, ?, ?, ?, ?, 1)",
        (order, district, WAREHOUSE, customer, NOW, line_count),
    )
    .await;
    change_row(
        tx,
        "INSERT INTO new_orders (no_o_id, no_d_id, no_w_id) VALUES (?, ?, ?)",
        (order, district, WAREHOUSE),
    )
    .await;

    for line in 1..=line_count {
        let item = nurand(rng, 1023, ITEMS);
        let quantity = rng.random_range(1..=10);
        let price: f64 = query_row(
            tx,
            "SELECT i_price, i_name, i_data FROM item WHERE i_id = ?",
            (item,),
        )
        .await
        .get(0)
        .unwrap();
        let stock = query_row(
            tx,
            "SELECT s_quantity, s_dist_01, s_dist_02, s_dist_03, s_dist_04, s_dist_05,
               s_dist_06, s_dist_07, s_dist_08, s_dist_09, s_dist_10, s_data
             FROM stock WHERE s_w_id = ? AND s_i_id = ?",
            (WAREHOUSE, item),
        )
        .await;
        let in_stock: i64 = stock.get(0).unwrap();
        let district_info: String = stock.get(district as usize).unwrap();
        let restock = if in_stock >= quantity + 10 { 0 } else { 91 };
        change_row(
            tx,
            "UPDATE stock SET s_quantity = ?, s_ytd = s_ytd + ?, s_order_cnt = s_order_cnt + 1
             WHERE s_w_id = ? AND s_i_id = ?",
            (in_stock - quantity + restock, quantity, WAREHOUSE, item),
        )
        .await;
        change_row(
            tx,
            "INSERT INTO order_line (ol_o_id, ol_d_id, ol_w_id, ol_number, ol_i_id,
               ol_supply_w_id, ol_quantity, ol_amount, ol_dist_info)
             VALUES (?1, ?2, ?3, ?4, ?5, ?3, ?6, ?7, ?8)",
            (
                order,
                district,
                WAREHOUSE,
                line,
                item,
                quantity,
                quantity as f64 * price,
                district_info,
            ),
        )
        .await;
    }
}

async fn payment(tx: &Connection, rng: &mut ChaCha8Rng) {
    let district = rng.random_range(1..=DISTRICTS);
    let amount = rng.random_range(100..=500_000) as f64 / 100.0;

    change_row(
        tx,
        "UPDATE warehouse SET w_ytd = w_ytd + ? WHERE w_id = ?",
        (amount, WAREHOUSE),
    )
    .await;
    let warehouse_name: String = query_row(
        tx,
        "SELECT w_name, w_street_1, w_street_2, w_city, w_state, w_zip
         FROM warehouse WHERE w_id = ?",
        (WAREHOUSE,),
    )
    .await
    .get(0)
    .unwrap();
    change_row(
        tx,
        "UPDATE district SET d_ytd = d_ytd + ? WHERE d_w_id = ? AND d_id = ?",
        (amount, WAREHOUSE, district),
    )
    .await;
    let district_name: String = query_row(
        tx,
        "SELECT d_name, d_street_1, d_street_2, d_city, d_state, d_zip
         FROM district WHERE d_w_id = ? AND d_id = ?",
        (WAREHOUSE, district),
    )
    .await
    .get(0)
    .unwrap();
    let customer = choose_customer(tx, rng, district).await;
    query_row(
        tx,
        "SELECT c_first, c_middle, c_last, c_street_1, c_street_2, c_city, c_state, c_zip,
           c_phone, c_credit, c_credit_lim, c_discount, c_balance, c_since
         FROM customer WHERE c_w_id = ? AND c_d_id = ? AND c_id = ?",
        (WAREHOUSE, district, customer),
    )
    .await;
    // A customer with bad credit gets a record of the payment in c_data.
    change_row(
        tx,
        "UPDATE customer
         SET c_balance = c_balance - ?1, c_ytd_payment = c_ytd_payment + ?1,
           c_payment_cnt = c_payment_cnt + 1,
           c_data = iif(c_credit = 'BC',
             substr(format('%d %d %d %d %d %.2f|', ?4, ?3, ?2, ?3, ?2, ?1) || c_data, 1, 500),
             c_data)
         WHERE c_w_id = ?2 AND c_d_id = ?3 AND c_id = ?4",
        (amount, WAREHOUSE, district, customer),
    )
    .await;
    change_row(
        tx,
        "INSERT INTO history (h_c_id, h_c_d_id, h_c_w_id, h_d_id, h_w_id, h_date, h_amount,
           h_data)
         VALUES (?1, ?2, ?3, ?2, ?3, ?4, ?5, ?6)",
        (
            customer,
            district,
            WAREHOUSE,
            NOW,
            amount,
            format!("{warehouse_name}    {district_name}"),
        ),
    )
    .await;
}

async fn order_status(tx: &Connection, rng: &mut ChaCha8Rng) {
    let district = rng.random_range(1..=DISTRICTS);

    let customer = choose_customer(tx, rng, district).await;
    query_row(
        tx,
        "SELECT c_balance, c_first, c_middle, c_last
         FROM customer WHERE c_w_id = ? AND c_d_id = ? AND c_id = ?",
        (WAREHOUSE, district, customer),
    )
    .await;
    let order = query_row(
        tx,
        "SELECT o_id, o_ol_cnt, o_entry_d, o_carrier_id FROM orders
         WHERE o_w_id = ? AND o_d_id = ? AND o_c_id = ? ORDER BY o_id DESC LIMIT 1",
        (WAREHOUSE, district, customer),
    )
    .await;
    let (order, line_count): (i64, i64) = (order.get(0).unwrap(), order.get(1).unwrap());
    let lines = query_rows(
        tx,
        "SELECT ol_i_id, ol_supply_w_id, ol_quantity, ol_amount, ol_delivery_d
         FROM order_line WHERE ol_w_id = ? AND ol_d_id = ? AND ol_o_id = ?",
        (WAREHOUSE, district, order),
    )
    .await;
    assert_eq!(lines.len() as i64, line_count, "lines of order {order}");
}

async fn delivery(tx: &Connection, rng: &mut ChaCha8Rng) {
    let carrier = rng.random_range(1..=10);

    for district in 1..=DISTRICTS {
        let order: i64 = query_row(
            tx,
            "SELECT min(no_o_id) FROM new_orders WHERE no_w_id = ? AND no_d_id = ?",
            (WAREHOUSE, district),
        )
        .await
        .get(0)
        .unwrap();
        change_row(
            tx,
            "DELETE FROM new_orders WHERE no_w_id = ? AND no_d_id = ? AND no_o_id = ?",
            (WAREHOUSE, district, order),
        )
        .await;
        let customer: i64 = query_row(
            tx,
            "SELECT o_c_id FROM orders WHERE o_w_id = ? AND o_d_id = ? AND o_id = ?",
            (WAREHOUSE, district, order),
        )
        .await
        .get(0)
        .unwrap();
        change_row(
            tx,
            "UPDATE orders SET o_carrier_id = ? WHERE o_w_id = ? AND o_d_id = ? AND o_id = ?",
            (carrier, WAREHOUSE, district, order),
        )
        .await;
        change_rows(
            tx,
            "UPDATE order_line SET ol_delivery_d = ?
             WHERE ol_w_id = ? AND ol_d_id = ? AND ol_o_id = ?",
            (NOW, WAREHOUSE, district, order),
        )
        .await;
        let amount: f64 = query_row(
            tx,
            "SELECT sum(ol_amount) FROM order_line
             WHERE ol_w_id = ? AND ol_d_id = ? AND ol_o_id = ?",
            (WAREHOUSE, district, order),
        )
        .await
        .get(0)
        .unwrap();
        change_row(
            tx,
            "UPDATE customer
             SET c_balance = c_balance + ?, c_delivery_cnt = c_delivery_cnt + 1
             WHERE c_w_id = ? AND c_d_id = ? AND c_id = ?",
            (amount, WAREHOUSE, district, customer),
        )
        .await;
    }
}

async fn stock_level(tx: &Connection, rng: &mut ChaCha8Rng) {
    let district = rng.random_range(1..=DISTRICTS);
    let threshold = rng.random_range(10..=20);

    let next_order: i64 = query_row(
        tx,
        "SELECT d_next_o_id FROM district WHERE d_w_id = ? AND d_id = ?",
        (WAREHOUSE, district),
    )
    .await
    .get(0)
    .unwrap();
    count_low_stock(tx, district, next_order, threshold).await;
}

/// Counts the items of the last 20 orders of a district whose stock is below
/// `threshold`
async fn count_low_stock(conn: &Connection, district: i64, next_order: i64, threshold: i64) -> i64 {
    query_row(
        conn,
        "SELECT count(DISTINCT s_i_id) FROM order_line, stock
         WHERE ol_w_id = ?1 AND ol_d_id = ?2 AND ol_o_id >= ?3 - 20 AND ol_o_id < ?3
           AND s_w_id = ?1 AND s_i_id = ol_i_id AND s_quantity < ?4",
        (WAREHOUSE, district, next_order, threshold),
    )
    .await
    .get(0)
    .unwrap()
}

/// Returns the id of a customer of `district`. In 60% of the cases, the
/// employee knows only the last name, and takes the middle one of the customers
/// with that name.
async fn choose_customer(tx: &Connection, rng: &mut ChaCha8Rng, district: i64) -> i64 {
    if rng.random_range(1..=100) > 60 {
        return nurand(rng, 127, CUSTOMERS_PER_DISTRICT);
    }

    let last_name = format!("LAST-{:06}", nurand(rng, 31, LAST_NAMES) - 1);
    let customers = query_rows(
        tx,
        "SELECT c_id FROM customer WHERE c_w_id = ? AND c_d_id = ? AND c_last = ?
         ORDER BY c_first",
        (WAREHOUSE, district, last_name),
    )
    .await;

    customers[customers.len() / 2].get(0).unwrap()
}

/// Returns a number from 1 to `max`. As the specification asks, some numbers
/// occur more often than others, like popular items in a shop. The OR with a
/// random number from 0 to `a` causes this. `a` is smaller than in the
/// specification, because `max` is 10 times smaller too.
fn nurand(rng: &mut ChaCha8Rng, a: i64, max: i64) -> i64 {
    (rng.random_range(0..=a) | rng.random_range(1..=max)) % max + 1
}

/// Runs a query that returns one row
async fn query_row(conn: &Connection, sql: &str, params: impl IntoParams) -> Row {
    let mut rows = query_rows(conn, sql, params).await;
    assert_eq!(rows.len(), 1, "number of rows of {sql}");
    rows.remove(0)
}

async fn query_rows(conn: &Connection, sql: &str, params: impl IntoParams) -> Vec<Row> {
    let result = async {
        let mut statement = conn.prepare_cached(sql).await?;
        let mut rows = statement.query(params).await?;
        let mut result = Vec::new();

        while let Some(row) = rows.next().await? {
            result.push(row);
        }

        turso::Result::Ok(result)
    };

    result.await.unwrap_or_else(|e| panic!("{e} in {sql}"))
}

/// Runs a statement that inserts, updates or deletes one row
async fn change_row(conn: &Connection, sql: &str, params: impl IntoParams) {
    let changed = change_rows(conn, sql, params).await;
    assert_eq!(changed, 1, "number of rows changed by {sql}");
}

/// Runs a statement and returns the number of rows that it changed
async fn change_rows(conn: &Connection, sql: &str, params: impl IntoParams) -> u64 {
    let result = async { conn.prepare_cached(sql).await?.execute(params).await };
    result.await.unwrap_or_else(|e| panic!("{e} in {sql}"))
}

async fn create_database(path: &Path) {
    let mut conn = connect(path).await;
    conn.execute_batch(SCHEMA).await.unwrap();
    conn.execute_batch(INDEXES).await.unwrap();
    let tx = conn.transaction().await.unwrap();
    tx.execute_batch(POPULATE).await.unwrap();
    tx.commit().await.unwrap();

    // Move all pages from the WAL to the database file, so that a copy of the
    // file has all the data.
    let checkpoint = query_row(&conn, "PRAGMA wal_checkpoint(TRUNCATE)", ()).await;
    assert_eq!(
        checkpoint.get::<i64>(0).unwrap(),
        0,
        "the checkpoint failed"
    );
}

async fn connect(path: &Path) -> Connection {
    let db = Builder::new_local(path.to_str().unwrap())
        .build()
        .await
        .unwrap();

    db.connect().unwrap()
}

criterion_group!(benches, bench_tpc_c);
criterion_main!(benches);
