//! Property tests: B-tree operations on a corrupt database file terminate and
//! use a bounded quantity of memory.
//!
//! Each case builds a valid database with SQLite, changes some bytes of the
//! file (mostly page numbers: child pointers, overflow pointers, freelist
//! pointers, header fields), opens the file with Turso and runs a fixed set of
//! reads and writes. A statement can return an error or panic. A statement
//! must not:
//!
//! - run for longer than `OP_TIMEOUT`,
//! - step more than `MAX_STEPS` times,
//! - allocate more than `MEMORY_BUDGET` bytes that it does not free,
//! - return rows from a B-tree whose root page is a page of the other kind
//!   (a table root that is an index page, or the reverse). SQLite returns
//!   "database disk image is malformed" for these statements.
//!
//! Run the test in the debug and the release profile. Some checks of the
//! B-tree code are `debug_assert!`, so some panics occur only in one profile:
//!
//! ```text
//! cargo test -p core_tester --test corruption_tests btree_operations -- --nocapture
//! cargo test --release -p core_tester --test corruption_tests btree_operations -- --nocapture
//! ```
//!
//! Cases below `mutate::FIRST_GENERATION_CASES` change 1 to 3 places of the
//! file. The next cases change one place, mostly a child pointer to its own
//! page or the root page of a B-tree in sqlite_schema.
//!
//! This target has its own binary because it installs a `#[global_allocator]`
//! that counts the bytes each thread allocates.
//!
//! Environment variables:
//!
//! - `CORRUPTION_SEED`: the seed of the run. The default is `DEFAULT_SEED`.
//! - `CORRUPTION_CASES`: the number of cases. The default is `DEFAULT_CASES`.
//! - `CORRUPTION_CASE`: run only this case of the seed.

mod dbfile;
mod mutate;

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rand::SeedableRng;
use rand_chacha::ChaCha8Rng;
use turso_core::{ConnectOpts, Database, OpenFlags, Row, SessionRole, StepResult};
use turso_sqlite::SqliteDialect;

use crate::dbfile::DbLayout;
use crate::mutate::{Case, WrongKindRoot};

/// CI runs this seed, so that a test run does not fail because a random seed
/// found a new panic. To look for new failures, set `CORRUPTION_SEED`.
const DEFAULT_SEED: u64 = 1;
const DEFAULT_CASES: u64 = 300;
const OP_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_STEPS: u64 = 1_000_000;
/// The test databases are smaller than 1 MiB. An operation that needs more
/// than this quantity of memory reads data that the file does not contain.
const MEMORY_BUDGET: isize = 256 * 1024 * 1024;

// ---------------------------------------------------------------------------
// Allocator that keeps a per-thread budget.
// ---------------------------------------------------------------------------

struct BudgetAllocator;

thread_local! {
    /// Bytes that this thread allocated and did not free, since the budget
    /// was armed. Frees of memory from other threads can make it go down.
    static LIVE: Cell<isize> = const { Cell::new(0) };
    /// When set, an allocation that makes `LIVE` larger than this value fails.
    static BUDGET: Cell<Option<isize>> = const { Cell::new(None) };
    /// Set when an allocation failed because of the budget.
    static OVER_BUDGET: Cell<bool> = const { Cell::new(false) };
    /// Describes the case and statement for the failure message.
    static LABEL: RefCell<String> = const { RefCell::new(String::new()) };
}

/// Returns false if the allocation must fail.
fn account_alloc(size: usize) -> bool {
    let Ok(Some(budget)) = BUDGET.try_with(Cell::get) else {
        let _ = LIVE.try_with(|l| l.set(l.get() + size as isize));
        return true;
    };
    let live = LIVE.with(Cell::get) + size as isize;
    if live > budget {
        // Disarm first: printing the message allocates.
        BUDGET.with(|b| b.set(None));
        OVER_BUDGET.with(|o| o.set(true));
        LABEL.with(|l| {
            eprintln!(
                "memory budget of {budget} bytes exceeded by an allocation of {size} bytes in: {}",
                l.borrow()
            )
        });
        return false;
    }
    LIVE.with(|l| l.set(live));
    true
}

fn account_free(size: usize) {
    let _ = LIVE.try_with(|l| l.set(l.get() - size as isize));
}

unsafe impl GlobalAlloc for BudgetAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if !account_alloc(layout.size()) {
            return std::ptr::null_mut();
        }
        System.alloc(layout)
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        if !account_alloc(layout.size()) {
            return std::ptr::null_mut();
        }
        System.alloc_zeroed(layout)
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        System.dealloc(ptr, layout);
        account_free(layout.size());
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if new_size > layout.size() && !account_alloc(new_size - layout.size()) {
            return std::ptr::null_mut();
        }
        let new_ptr = System.realloc(ptr, layout, new_size);
        if new_ptr.is_null() {
            if new_size > layout.size() {
                account_free(new_size - layout.size());
            }
        } else if new_size < layout.size() {
            account_free(layout.size() - new_size);
        }
        new_ptr
    }
}

#[global_allocator]
static GLOBAL: BudgetAllocator = BudgetAllocator;

/// Arms the budget of the current thread for the duration of `f`. Returns
/// true if an allocation went over the budget.
fn with_memory_budget<T>(label: &str, f: impl FnOnce() -> T) -> (T, bool) {
    LABEL.with(|l| {
        let mut l = l.borrow_mut();
        l.clear();
        l.push_str(label);
    });
    OVER_BUDGET.with(|o| o.set(false));
    let base = LIVE.with(Cell::get);
    BUDGET.with(|b| b.set(Some(base + MEMORY_BUDGET)));
    /// Disarms the budget also when `f` panics.
    struct Disarm;
    impl Drop for Disarm {
        fn drop(&mut self) {
            BUDGET.with(|b| b.set(None));
        }
    }
    let disarm = Disarm;
    let out = f();
    drop(disarm);
    (out, OVER_BUDGET.with(Cell::get))
}

/// The budget must catch an allocation that is too large, else the main
/// test can pass without checking anything.
#[test]
fn memory_budget_catches_large_allocation() {
    let (result, over) = with_memory_budget("self test", || {
        Vec::<u8>::new().try_reserve_exact(MEMORY_BUDGET as usize + 1)
    });
    assert!(result.is_err());
    assert!(over);
    let (result, over) =
        with_memory_budget("self test", || Vec::<u8>::new().try_reserve_exact(1024));
    assert!(result.is_ok());
    assert!(!over);
}

// ---------------------------------------------------------------------------
// The workload.
// ---------------------------------------------------------------------------

/// Statements that each case runs, in this order, on one connection. Together
/// they read every B-tree forward, backward and by seek, read overflow chains,
/// and write: insert with balance, update with overflow, delete, clear and
/// destroy B-trees, and read the freelist.
const OPS: &[&str] = &[
    "PRAGMA integrity_check",
    "PRAGMA quick_check",
    "SELECT count(*) FROM t1",
    "SELECT a, length(b), substr(b, 300, 8), c FROM t1",
    "SELECT a, length(b), c FROM t1 ORDER BY a DESC",
    "SELECT * FROM t1 WHERE a = 77",
    "SELECT a FROM t1 WHERE a > 120 AND a < 140",
    "SELECT c FROM t1 WHERE c >= 'c-0050' ORDER BY c",
    "SELECT c FROM t1 WHERE c = 'c-0123'",
    "SELECT count(*) FROM t2",
    "SELECT x, length(y) FROM t2 ORDER BY x DESC",
    "SELECT * FROM t2 WHERE x >= 'key-0042' AND x < 'key-0043'",
    "SELECT count(*) FROM t3",
    "SELECT count(*) FROM t2 WHERE x > 'key-0050'",
    "SELECT max(x) FROM t2",
    "SELECT q FROM t3 WHERE q >= 'q-000400' ORDER BY q DESC",
    "SELECT * FROM t3 WHERE q = 'q-000500'",
    "SELECT DISTINCT c FROM t1",
    "SELECT max(a) FROM t1",
    "INSERT INTO t1(b, c) VALUES (randomblob(3000), 'new')",
    "INSERT INTO t1(b, c) SELECT b, c || '-copy' FROM t1 WHERE a % 9 = 0",
    "INSERT INTO t2 VALUES ('key-zzzz-zzzz-zzzz-zzzz-zzzz-zzzz-zzzz-zzzz', randomblob(2000))",
    // Each new key is next to an old key, so the inserts balance index pages
    // at all places of the B-tree.
    "INSERT INTO t2 SELECT x || ' ', zeroblob(10) FROM t2",
    "INSERT INTO t3 SELECT p + 5000, q || ' ' FROM t3",
    "UPDATE t1 SET b = randomblob(1500) WHERE a % 7 = 0",
    "UPDATE t2 SET y = zeroblob(10) WHERE x < 'key-0100'",
    "DELETE FROM t1 WHERE a % 5 = 0",
    "CREATE INDEX t1_b ON t1(b)",
    "DROP INDEX t1_c",
    "DELETE FROM t3",
    "DROP TABLE t2",
    "PRAGMA integrity_check",
    "VACUUM",
    "DROP TABLE t1",
];

#[derive(Debug)]
enum OpFailure {
    Steps,
    Memory,
    /// The statement read a B-tree whose root page is of the other kind and
    /// did not return an error.
    ReadWrongKindRoot,
    /// `PRAGMA integrity_check` returned "ok" for a B-tree whose root page is
    /// of the other kind.
    IntegrityOkOnWrongKindRoot,
}

#[derive(Debug)]
struct Failure {
    case: u64,
    mutations: String,
    op: &'static str,
    kind: OpFailure,
}

/// Messages from the worker thread of a case to the test thread.
enum Event {
    Start(&'static str),
    Panicked(&'static str),
    Failed(Failure),
    Done { panicked: Option<&'static str> },
}

/// Steps the statement to the end and calls `on_row` for each row. Returns
/// `Err` if it steps more than `MAX_STEPS` times, else the error of the
/// statement, if any.
fn drain(
    stmt: &mut turso_core::Statement,
    on_row: &mut dyn FnMut(&Row),
) -> Result<Option<String>, u64> {
    let mut steps = 0u64;
    loop {
        steps += 1;
        if steps > MAX_STEPS {
            return Err(steps);
        }
        match stmt.step() {
            Ok(StepResult::IO) => {
                if let Err(e) = stmt._io().step() {
                    return Ok(Some(e.to_string()));
                }
            }
            Ok(StepResult::Row) => on_row(stmt.row().unwrap()),
            Ok(StepResult::Yield | StepResult::Sleep { .. }) => {}
            Ok(StepResult::Done) => return Ok(None),
            Ok(r @ (StepResult::Interrupt | StepResult::Busy)) => {
                return Ok(Some(format!("{r:?}")))
            }
            Err(e) => return Ok(Some(e.to_string())),
        }
    }
}

fn open(
    path: &std::path::Path,
) -> turso_core::Result<(Arc<Database>, Arc<turso_core::Connection>)> {
    let io: Arc<dyn turso_core::IO + Send> = Arc::new(turso_core::PlatformIO::new().unwrap());
    let db = Database::open_file_with_flags(
        io,
        path.to_str().unwrap(),
        OpenFlags::default(),
        turso_core::DatabaseOpts::new().with_vacuum(true),
        None,
        Arc::new(SqliteDialect),
    )?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    Ok((db, conn))
}

/// Runs `OPS` on the valid file and requires each statement to succeed, so
/// that the corrupt cases run the same code as a normal workload.
fn check_workload_on_valid_file(path: &std::path::Path) {
    let (_db, conn) = open(path).unwrap();
    for op in OPS {
        let mut stmt = conn
            .prepare(*op)
            .unwrap_or_else(|e| panic!("`{op}` on the valid file: {e}"));
        match drain(&mut stmt, &mut |_| {}) {
            Ok(None) => {}
            Ok(Some(e)) => panic!("`{op}` on the valid file: {e}"),
            Err(steps) => panic!("`{op}` on the valid file: more than {steps} steps"),
        }
    }
}

/// What the valid file tells about a statement of `OPS`, for the cases that
/// change a root page to a root of the other kind.
#[derive(Debug, Clone)]
enum WrongKindCheck {
    /// The result of the statement is not known. Either it is a PRAGMA, or it
    /// comes after a statement that changes the schema or frees pages: a page
    /// of the changed B-tree can then be a page of a new B-tree.
    Unknown,
    /// `PRAGMA integrity_check`: it must not return "ok".
    Integrity,
    /// The root pages that the statement opens a cursor on, in the plan for
    /// the valid file. The plan for the changed file is the same, because
    /// only a root page number changed.
    Opens {
        /// The statement always reads these B-trees.
        always: Vec<u32>,
        /// The statement reads these B-trees only to get the columns of a
        /// row that an index seek found (`DeferredSeek`). If the seek finds
        /// no row, the statement does not read them. SQLite does the same.
        for_rows: Vec<u32>,
    },
}

/// Prepares each statement of `OPS` with `EXPLAIN` on the valid file at
/// `path`, which no statement has changed.
fn wrong_kind_checks(path: &std::path::Path) -> Vec<WrongKindCheck> {
    let (_db, conn) = open(path).unwrap();
    let mut schema_changed = false;
    OPS.iter()
        .map(|op| {
            schema_changed |= ["CREATE", "DROP", "VACUUM"]
                .iter()
                .any(|k| op.starts_with(k));
            if schema_changed {
                return WrongKindCheck::Unknown;
            }
            if *op == "PRAGMA integrity_check" {
                return WrongKindCheck::Integrity;
            }
            if op.starts_with("PRAGMA") {
                // `quick_check` opens each B-tree, but it reports a problem
                // as a row, not as an error. SQLite's `quick_check` does
                // not compare a table with its indexes, so it can return
                // "ok" for this file.
                return WrongKindCheck::Unknown;
            }
            let mut stmt = conn.prepare(format!("EXPLAIN {op}")).unwrap();
            // Cursor number to root page, and the cursors of DeferredSeek.
            let mut roots = BTreeMap::new();
            let mut deferred = vec![];
            let result = drain(&mut stmt, &mut |row| {
                let p = |i| row.get_value(i).as_int().unwrap();
                match row.get_value(1).to_text().unwrap_or("") {
                    "OpenRead" | "OpenWrite" => {
                        roots.insert(p(2), p(3) as u32);
                    }
                    "DeferredSeek" => deferred.push(p(3)),
                    _ => {}
                }
            });
            assert_eq!(result, Ok(None), "EXPLAIN {op}");
            assert!(!roots.is_empty(), "{op}");
            let (for_rows, always): (Vec<_>, Vec<_>) =
                roots.into_iter().partition(|(c, _)| deferred.contains(c));
            WrongKindCheck::Opens {
                always: always.into_iter().map(|(_, r)| r).collect(),
                for_rows: for_rows.into_iter().map(|(_, r)| r).collect(),
            }
        })
        .collect()
}

/// Opens the corrupt file and runs `OPS`. An error from opening the file or
/// from a statement is a valid result, except for a statement that reads the
/// B-tree of `wrong_kind_root`: it must return an error.
fn run_case(
    path: &std::path::Path,
    case: u64,
    mutations: &str,
    wrong_kind_root: Option<(WrongKindRoot, &[WrongKindCheck])>,
    tx: &mpsc::Sender<Event>,
) -> Result<(), ()> {
    let fail = |op, kind| {
        let _ = tx.send(Event::Failed(Failure {
            case,
            mutations: mutations.to_string(),
            op,
            kind,
        }));
    };
    let mut handles = None;
    for (i, op) in OPS.iter().enumerate() {
        let check = wrong_kind_root.map(|(wrong, checks)| (wrong, &checks[i]));
        if handles.is_none() {
            // Open the file again after a panic, so that a panic in one
            // statement does not stop the test of the next statements.
            let _ = tx.send(Event::Start("<open>"));
            let label = format!("case {case} [{mutations}] open");
            let opened = std::panic::catch_unwind(AssertUnwindSafe(|| {
                with_memory_budget(&label, || open(path))
            }));
            match opened {
                Ok((_, true)) => {
                    fail("<open>", OpFailure::Memory);
                    return Err(());
                }
                Ok((Ok(h), false)) => handles = Some(h),
                Ok((Err(_), false)) => return Ok(()),
                Err(_) => {
                    let _ = tx.send(Event::Panicked("<open>"));
                    return Ok(());
                }
            }
        }
        let (_, conn) = handles.as_ref().unwrap();
        let _ = tx.send(Event::Start(op));
        let label = format!("case {case} [{mutations}] `{op}`");
        // Only the output of integrity_check is checked. Other statements can
        // return many rows.
        let keep_rows = matches!(check, Some((_, WrongKindCheck::Integrity)));
        let mut first_column = vec![];
        let mut rows = 0u64;
        let run = std::panic::catch_unwind(AssertUnwindSafe(|| {
            with_memory_budget(&label, || match conn.prepare(*op) {
                Ok(mut stmt) => drain(&mut stmt, &mut |row| {
                    rows += 1;
                    if keep_rows {
                        first_column.push(row.get_value(0).to_string());
                    }
                }),
                Err(e) => Ok(Some(e.to_string())),
            })
        }));
        match run {
            Ok((_, true)) => {
                fail(op, OpFailure::Memory);
                return Err(());
            }
            Ok((Err(_), false)) => {
                fail(op, OpFailure::Steps);
                return Err(());
            }
            Ok((Ok(error), false)) => match check {
                Some((wrong, WrongKindCheck::Opens { always, for_rows }))
                    if error.is_none()
                        && (always.contains(&wrong.original_root)
                            || (rows > 0 && for_rows.contains(&wrong.original_root))) =>
                {
                    fail(op, OpFailure::ReadWrongKindRoot);
                    return Err(());
                }
                Some((_, WrongKindCheck::Integrity)) if first_column == ["ok"] => {
                    fail(op, OpFailure::IntegrityOkOnWrongKindRoot);
                    return Err(());
                }
                _ => {}
            },
            Err(_) => {
                let _ = tx.send(Event::Panicked(op));
                // Dropping the handles can panic again.
                let h = handles.take();
                let _ = std::panic::catch_unwind(AssertUnwindSafe(move || drop(h)));
            }
        }
    }
    Ok(())
}

fn env_u64(name: &str) -> Option<u64> {
    std::env::var(name).ok().map(|v| {
        v.parse()
            .unwrap_or_else(|_| panic!("{name} must be an unsigned integer, got {v:?}"))
    })
}

#[test]
fn btree_operations_on_corrupt_file_terminate_with_bounded_memory() {
    let seed = env_u64("CORRUPTION_SEED").unwrap_or(DEFAULT_SEED);
    let cases = env_u64("CORRUPTION_CASES").unwrap_or(DEFAULT_CASES);
    eprintln!("CORRUPTION_SEED={seed} CORRUPTION_CASES={cases}");
    let cases: Vec<u64> = match env_u64("CORRUPTION_CASE") {
        Some(case) => vec![case],
        None => (0..cases).collect(),
    };
    let result = sweep(seed, &cases);
    if !result.failures.is_empty() {
        let mut msg = format!(
            "CORRUPTION_SEED={seed}: {} cases did not terminate, used too much memory or \
             returned rows from a B-tree of the wrong kind:\n",
            result.failures.len()
        );
        for f in &result.failures {
            msg.push_str(&format!(
                "  CORRUPTION_CASE={} {:?} in `{}` after: {}\n",
                f.case, f.kind, f.op, f.mutations
            ));
        }
        panic!("{msg}");
    }
}

/// Cases that panicked before a fix. Each fix of a panic on a corrupt file
/// adds the `(CORRUPTION_SEED, CORRUPTION_CASE)` that found it.
const CASES_THAT_MUST_NOT_PANIC: &[(u64, &[u64])] = &[
    (
        1,
        &[
            5, 10, 27, 47, 72, 77, 79, 90, 93, 108, 109, 117, 118, 148, 150, 167,
        ],
    ),
    (
        2,
        &[
            2, 17, 24, 31, 41, 50, 57, 63, 78, 80, 88, 93, 97, 107, 125, 127, 135, 136, 144, 148,
            151, 167,
        ],
    ),
    (
        3,
        &[
            0, 3, 4, 13, 15, 16, 17, 46, 48, 51, 69, 78, 81, 89, 94, 96, 108, 111, 132, 188,
        ],
    ),
    (
        4,
        &[
            1, 14, 28, 73, 92, 109, 119, 134, 137, 138, 140, 142, 143, 276, 302,
        ],
    ),
    (5, &[27, 40, 82, 133, 159, 176]),
    (6, &[1, 4, 5, 11, 18, 23, 39, 41, 56, 63, 80, 100, 111, 130]),
    (7, &[7, 23, 30, 54, 70, 77, 97, 103, 115, 144]),
    (
        8,
        &[
            1, 13, 16, 18, 21, 32, 38, 43, 45, 49, 51, 56, 68, 81, 91, 126,
        ],
    ),
    (9, &[32]),
    (11, &[197]),
    (14, &[102]),
    (15, &[96]),
    (17, &[31]),
    (18, &[92]),
    (20, &[88, 97]),
    (21, &[102]),
    (24, &[121]),
];

#[test]
fn fixed_corruption_cases_do_not_panic() {
    let mut panicked = Vec::new();
    for &(seed, cases) in CASES_THAT_MUST_NOT_PANIC {
        let result = sweep(seed, cases);
        assert!(
            result.failures.is_empty(),
            "CORRUPTION_SEED={seed}: {:?}",
            result.failures
        );
        for (cause, (_, first_case)) in &result.panic_causes {
            panicked.push(format!(
                "CORRUPTION_SEED={seed} CORRUPTION_CASE={first_case}: {cause}"
            ));
        }
    }
    assert!(panicked.is_empty(), "panics:\n{}", panicked.join("\n"));
}

/// The result of [sweep].
struct SweepResult {
    failures: Vec<Failure>,
    /// For each panic cause: the number of panics and the first case that had it.
    panic_causes: BTreeMap<String, (usize, String)>,
}

/// The panic hook is global to the process, so only one sweep runs at a time.
static SWEEP_LOCK: Mutex<()> = Mutex::new(());

/// Runs `cases` of `seed`. Panics when a statement does not finish in time.
fn sweep(seed: u64, cases: &[u64]) -> SweepResult {
    let _serial = SWEEP_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let tmp = tempfile::TempDir::new().unwrap();
    let base_path = tmp.path().join("base.db");
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    dbfile::build_base_db(&base_path, &mut rng);
    let base = std::fs::read(&base_path).unwrap();
    let layout = DbLayout::parse(&base);
    let control_path = tmp.path().join("control.db");
    std::fs::write(&control_path, &base).unwrap();
    check_workload_on_valid_file(&control_path);
    let plan_path = tmp.path().join("plan.db");
    std::fs::write(&plan_path, &base).unwrap();
    let checks = Arc::new(wrong_kind_checks(&plan_path));
    let interior_count = |is_index: bool, is_root: bool| {
        layout
            .interior
            .iter()
            .filter(|p| p.is_index() == is_index && p.is_root() == is_root)
            .count()
    };
    eprintln!(
        "base database: {} pages, {} interior (table root/non-root {}/{}, index root/non-root \
         {}/{}), {} leaf, {} overflow, {} freelist",
        layout.page_count,
        layout.interior.len(),
        interior_count(false, true),
        interior_count(false, false),
        interior_count(true, true),
        interior_count(true, false),
        layout.leaves.len(),
        layout.overflow_pages().count(),
        layout.freelist.len()
    );

    // Statements are allowed to panic. In place of the default panic message,
    // count the panics by location and message, so that the summary shows
    // each different panic once.
    let default_hook = std::panic::take_hook();
    // For each cause: the number of panics and the first case that had it.
    let panic_causes: Arc<Mutex<BTreeMap<String, (usize, String)>>> = Arc::default();
    let hook_causes = panic_causes.clone();
    std::panic::set_hook(Box::new(move |info| {
        let message = info
            .payload()
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| info.payload().downcast_ref::<&str>().copied())
            .unwrap_or("<no message>");
        let first_line = message.lines().next().unwrap_or("");
        let short: String = first_line.chars().take(160).collect();
        let location = info
            .location()
            .map(|l| format!("{}:{}", l.file(), l.line()))
            .unwrap_or_default();
        // The callers in core show which code reached a shared helper.
        let repo_root = format!(
            "{}/",
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .parent()
                .unwrap()
                .display()
        );
        let backtrace = std::backtrace::Backtrace::force_capture().to_string();
        let callers: Vec<&str> = backtrace
            .lines()
            .filter_map(|line| line.trim().strip_prefix("at "))
            .filter_map(|at| at.strip_prefix(repo_root.as_str()))
            .filter(|path| path.starts_with("core/") && !path.starts_with(&format!("{location}:")))
            .take(3)
            .collect();
        let case = std::thread::current()
            .name()
            .and_then(|n| n.strip_prefix("corruption-case-"))
            .unwrap_or("?")
            .to_string();
        let key = format!("{location}: {short}\n         via {}", callers.join(" <- "));
        hook_causes
            .lock()
            .unwrap()
            .entry(key)
            .or_insert((0, case))
            .0 += 1;
    }));

    let mut failures = Vec::new();
    let mut panics = Vec::new();
    for &case in cases {
        let mut case_rng =
            ChaCha8Rng::seed_from_u64(seed ^ case.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let Case {
            mutations,
            wrong_kind_root,
        } = Case::generate(&layout, case, &mut case_rng);
        let mut bytes = base.clone();
        for m in &mutations {
            m.apply(&layout, &mut bytes);
        }
        let desc = mutations
            .iter()
            .map(|m| format!("{m:?}"))
            .collect::<Vec<_>>()
            .join("; ");
        let path = tmp.path().join(format!("case-{case}.db"));
        std::fs::write(&path, &bytes).unwrap();

        let (tx, rx) = mpsc::channel();
        let thread_desc = desc.clone();
        let thread_path = path.clone();
        let thread_checks = checks.clone();
        std::thread::Builder::new()
            .name(format!("corruption-case-{case}"))
            .stack_size(16 * 1024 * 1024)
            .spawn(move || {
                let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
                    let wrong_kind_root = wrong_kind_root.map(|w| (w, thread_checks.as_slice()));
                    run_case(&thread_path, case, &thread_desc, wrong_kind_root, &tx)
                }));
                let panicked = match result {
                    Ok(_) => None,
                    Err(_) => Some("panic"),
                };
                let _ = tx.send(Event::Done { panicked });
            })
            .unwrap();

        let mut current_op = "<open>";
        let mut last_event = Instant::now();
        loop {
            match rx.recv_timeout(OP_TIMEOUT.saturating_sub(last_event.elapsed())) {
                Ok(Event::Start(op)) => {
                    current_op = op;
                    last_event = Instant::now();
                }
                Ok(Event::Panicked(op)) => panics.push((case, op, desc.clone())),
                Ok(Event::Failed(f)) => failures.push(f),
                Ok(Event::Done { panicked }) => {
                    if panicked.is_some() {
                        panics.push((case, current_op, desc.clone()));
                    }
                    break;
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    // The worker thread does not stop. Fail now so that it
                    // does not use CPU for the next cases.
                    std::panic::set_hook(default_hook);
                    panic!(
                        "CORRUPTION_SEED={seed} CORRUPTION_CASE={case}: `{current_op}` did not \
                         finish in {OP_TIMEOUT:?} after these changes to the file: {desc}"
                    );
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }
        let _ = std::fs::remove_file(&path);
    }
    std::panic::set_hook(default_hook);

    eprintln!(
        "{} cases, {} with a panic (allowed), {} failures",
        cases.len(),
        panics.len(),
        failures.len()
    );
    for (case, op, desc) in &panics {
        eprintln!("  panic: case {case} in `{op}` after: {desc}");
    }
    for (cause, (count, first_case)) in panic_causes.lock().unwrap().iter() {
        eprintln!("  {count:>4} x (first CORRUPTION_CASE={first_case}) {cause}");
    }
    let panic_causes = std::mem::take(&mut *panic_causes.lock().unwrap());
    SweepResult {
        failures,
        panic_causes,
    }
}
