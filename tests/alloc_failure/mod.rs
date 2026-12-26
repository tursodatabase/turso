//! Allocation failure regression tests.
//!
//! Separate test target because this file installs a failing
//! `#[global_allocator]` that fails one selected reallocation on the test
//! thread.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::num::NonZeroUsize;
use std::sync::Arc;
use turso_core::security::roles::SessionRole;
use turso_core::vdbe::StepResult;
use turso_core::{ConnectOpts, Database, LimboError, MemoryIO, OpenOptions, Value};
use turso_sqlite::SqliteDialect;

thread_local! {
    static FAIL_REALLOC_FROM: Cell<Option<usize>> = const { Cell::new(None) };
}

struct FailingAllocator;

unsafe impl GlobalAlloc for FailingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let fail = FAIL_REALLOC_FROM.with(|slot| {
            if slot.get() == Some(layout.size()) {
                slot.set(None);
                true
            } else {
                false
            }
        });
        if fail {
            return std::ptr::null_mut();
        }
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOCATOR: FailingAllocator = FailingAllocator;

struct FailReallocFrom;

impl FailReallocFrom {
    fn arm(old_size: usize) -> Self {
        FAIL_REALLOC_FROM.with(|slot| slot.set(Some(old_size)));
        Self
    }
}

impl Drop for FailReallocFrom {
    fn drop(&mut self) {
        FAIL_REALLOC_FROM.with(|slot| slot.set(None));
    }
}

#[test]
fn json_plain_string_growth_allocation_failure_returns_out_of_memory() {
    let io = Arc::new(MemoryIO::new());
    let db = Database::open(io, ":memory:", OpenOptions::new(Arc::new(SqliteDialect))).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    let numbers = ["123456789012"; 10].join(",");
    let input = format!("[{numbers},\"x\"]");
    // Jsonb::from_str preallocates input.len() + PARSE_CAPACITY_SLACK, and the
    // ten numeric headers leave only the trailing string needing a reallocation.
    const PARSE_CAPACITY_SLACK: usize = 8;
    let parser_capacity = input.len() + PARSE_CAPACITY_SLACK;
    let mut stmt = conn.prepare("SELECT json(?1)").unwrap();
    stmt.bind_at(NonZeroUsize::new(1).unwrap(), Value::build_text(input))
        .unwrap();

    let _fail = FailReallocFrom::arm(parser_capacity);
    let error = loop {
        match stmt.step() {
            Err(error) => break error,
            Ok(StepResult::Row) => panic!("expected allocation failure"),
            Ok(StepResult::IO | StepResult::Yield | StepResult::Sleep { .. }) => {
                stmt._io().step().unwrap();
            }
            Ok(StepResult::Done) => panic!("expected allocation failure"),
            Ok(StepResult::Interrupt | StepResult::Busy) => {
                panic!("unexpected statement result")
            }
        }
    };
    assert!(matches!(error, LimboError::OutOfMemory), "{error:?}");
}
