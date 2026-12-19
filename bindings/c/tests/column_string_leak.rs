//! Regression test for issue #13820.
//!
//! SQLite owns the strings that `sqlite3_column_name`, `sqlite3_column_decltype`
//! and `sqlite3_column_table_name` return. The caller must not free them, so
//! repeated calls on one statement must not keep more and more memory.
//!
//! The leak tests count the bytes that the test thread allocates and frees,
//! and check that many calls on one prepared statement do not grow the heap.
//!
//! As in SQLite, the strings are made when the statement is prepared. The
//! other tests check that they change only when `sqlite3_step` prepares the
//! statement again.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::ffi::{c_char, c_int, CStr};
use std::ptr;

use turso_sqlite3::{
    sqlite3, sqlite3_close, sqlite3_column_count, sqlite3_column_decltype, sqlite3_column_name,
    sqlite3_column_table_name, sqlite3_column_text, sqlite3_exec, sqlite3_finalize, sqlite3_open,
    sqlite3_prepare_v2, sqlite3_step, sqlite3_stmt, sqlite3_stmt_status, SQLITE_OK, SQLITE_ROW,
    SQLITE_STMTSTATUS_REPREPARE,
};

thread_local! {
    /// Bytes that this thread allocated minus bytes that this thread freed.
    static LIVE_BYTES: Cell<isize> = const { Cell::new(0) };
}

struct CountingAllocator;

fn add_live_bytes(delta: isize) {
    // The thread-local value can be gone while the thread exits.
    let _ = LIVE_BYTES.try_with(|live| live.set(live.get() + delta));
}

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = System.alloc(layout);
        if !ptr.is_null() {
            add_live_bytes(layout.size() as isize);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        System.dealloc(ptr, layout);
        add_live_bytes(-(layout.size() as isize));
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let new_ptr = System.realloc(ptr, layout, new_size);
        if !new_ptr.is_null() {
            add_live_bytes(new_size as isize - layout.size() as isize);
        }
        new_ptr
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

type ColumnStringFn = unsafe extern "C" fn(*mut sqlite3_stmt, c_int) -> *const c_char;

const CALLS: usize = 10_000;
/// The calls must not allocate, but leave room for noise. A leak of one string
/// per call keeps much more than this.
const MAX_GROWTH_BYTES: isize = 1024;

fn live_bytes_growth(column_string: ColumnStringFn, expected: [&str; 2]) -> isize {
    unsafe {
        let mut db: *mut sqlite3 = ptr::null_mut();
        assert_eq!(sqlite3_open(c":memory:".as_ptr(), &mut db), SQLITE_OK);
        assert_eq!(
            sqlite3_exec(
                db,
                c"CREATE TABLE a_fairly_long_table_name(a_fairly_long_column_name_number_one INTEGER, a_fairly_long_column_name_number_two TEXT)".as_ptr(),
                None,
                ptr::null_mut(),
                ptr::null_mut(),
            ),
            SQLITE_OK
        );
        let mut stmt: *mut sqlite3_stmt = ptr::null_mut();
        assert_eq!(
            sqlite3_prepare_v2(
                db,
                c"SELECT a_fairly_long_column_name_number_one, a_fairly_long_column_name_number_two FROM a_fairly_long_table_name".as_ptr(),
                -1,
                &mut stmt,
                ptr::null_mut(),
            ),
            SQLITE_OK
        );

        for (idx, expected) in expected.iter().enumerate() {
            let value = column_string(stmt, idx as c_int);
            assert!(!value.is_null());
            assert_eq!(CStr::from_ptr(value).to_str().unwrap(), *expected);
        }

        let before = LIVE_BYTES.with(Cell::get);
        for _ in 0..CALLS {
            assert!(!column_string(stmt, 0).is_null());
            assert!(!column_string(stmt, 1).is_null());
        }
        let growth = LIVE_BYTES.with(Cell::get) - before;

        assert_eq!(sqlite3_finalize(stmt), SQLITE_OK);
        assert_eq!(sqlite3_close(db), SQLITE_OK);
        growth
    }
}

fn assert_no_leak(name: &str, growth: isize) {
    assert!(
        growth <= MAX_GROWTH_BYTES,
        "{name} kept {growth} bytes after {CALLS} x 2 calls on one statement"
    );
}

#[test]
fn column_name_does_not_leak() {
    let growth = live_bytes_growth(
        sqlite3_column_name,
        [
            "a_fairly_long_column_name_number_one",
            "a_fairly_long_column_name_number_two",
        ],
    );
    assert_no_leak("sqlite3_column_name", growth);
}

#[test]
fn column_decltype_does_not_leak() {
    let growth = live_bytes_growth(sqlite3_column_decltype, ["INTEGER", "TEXT"]);
    assert_no_leak("sqlite3_column_decltype", growth);
}

#[test]
fn column_table_name_does_not_leak() {
    let growth = live_bytes_growth(
        sqlite3_column_table_name,
        ["a_fairly_long_table_name", "a_fairly_long_table_name"],
    );
    assert_no_leak("sqlite3_column_table_name", growth);
}

unsafe fn open_memory_db() -> *mut sqlite3 {
    let mut db: *mut sqlite3 = ptr::null_mut();
    assert_eq!(sqlite3_open(c":memory:".as_ptr(), &mut db), SQLITE_OK);
    db
}

unsafe fn exec(db: *mut sqlite3, sql: &CStr) {
    assert_eq!(
        sqlite3_exec(db, sql.as_ptr(), None, ptr::null_mut(), ptr::null_mut()),
        SQLITE_OK,
        "{sql:?}"
    );
}

unsafe fn prepare(db: *mut sqlite3, sql: &CStr) -> *mut sqlite3_stmt {
    let mut stmt: *mut sqlite3_stmt = ptr::null_mut();
    assert_eq!(
        sqlite3_prepare_v2(db, sql.as_ptr(), -1, &mut stmt, ptr::null_mut()),
        SQLITE_OK,
        "{sql:?}"
    );
    stmt
}

/// Returns the strings that `column_string` gives for all result columns.
unsafe fn column_strings(stmt: *mut sqlite3_stmt, column_string: ColumnStringFn) -> Vec<String> {
    (0..sqlite3_column_count(stmt))
        .map(|idx| {
            let value = column_string(stmt, idx);
            assert!(!value.is_null(), "column {idx}");
            CStr::from_ptr(value).to_str().unwrap().to_owned()
        })
        .collect()
}

#[test]
fn column_name_is_fixed_at_prepare() {
    unsafe {
        let db = open_memory_db();
        exec(db, c"CREATE TABLE t(a INTEGER)");
        let stmt = prepare(db, c"SELECT a FROM t");

        let before = sqlite3_column_name(stmt, 0);
        assert_eq!(CStr::from_ptr(before).to_str().unwrap(), "a");

        // A statement that is prepared now has the name `t.a`.
        exec(db, c"PRAGMA full_column_names = ON");
        let other = prepare(db, c"SELECT a FROM t");
        assert_eq!(column_strings(other, sqlite3_column_name), ["t.a"]);
        assert_eq!(sqlite3_finalize(other), SQLITE_OK);

        let after = sqlite3_column_name(stmt, 0);
        assert_eq!(after, before);
        assert_eq!(CStr::from_ptr(after).to_str().unwrap(), "a");

        assert_eq!(sqlite3_finalize(stmt), SQLITE_OK);
        assert_eq!(sqlite3_close(db), SQLITE_OK);
    }
}

#[test]
fn column_strings_follow_reprepare_in_step() {
    unsafe {
        let db = open_memory_db();
        exec(db, c"CREATE TABLE t(a INTEGER, b TEXT)");
        exec(db, c"INSERT INTO t VALUES (1, 'two')");
        let stmt = prepare(db, c"SELECT * FROM t");
        assert_eq!(column_strings(stmt, sqlite3_column_name), ["a", "b"]);
        assert_eq!(
            column_strings(stmt, sqlite3_column_decltype),
            ["INTEGER", "TEXT"]
        );

        exec(db, c"ALTER TABLE t RENAME COLUMN a TO z");
        exec(db, c"ALTER TABLE t ADD COLUMN c REAL DEFAULT 3.5");

        // The strings stay the same until a step prepares the statement again.
        assert_eq!(column_strings(stmt, sqlite3_column_name), ["a", "b"]);
        assert_eq!(column_strings(stmt, sqlite3_column_table_name), ["t", "t"]);

        // A reset of the counter must not hide the new prepare.
        sqlite3_stmt_status(stmt, SQLITE_STMTSTATUS_REPREPARE, 1);
        assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
        assert_eq!(sqlite3_stmt_status(stmt, SQLITE_STMTSTATUS_REPREPARE, 1), 1);

        assert_eq!(sqlite3_column_count(stmt), 3);
        assert_eq!(column_strings(stmt, sqlite3_column_name), ["z", "b", "c"]);
        assert_eq!(
            column_strings(stmt, sqlite3_column_decltype),
            ["INTEGER", "TEXT", "REAL"]
        );
        assert_eq!(
            column_strings(stmt, sqlite3_column_table_name),
            ["t", "t", "t"]
        );
        // The new column also has a value.
        let value = sqlite3_column_text(stmt, 2);
        assert!(!value.is_null());
        assert_eq!(CStr::from_ptr(value.cast()).to_str().unwrap(), "3.5");

        assert_eq!(sqlite3_finalize(stmt), SQLITE_OK);
        assert_eq!(sqlite3_close(db), SQLITE_OK);
    }
}
