//! A statement that reads a number in `jsonb` keeps no memory after the
//! database is closed: a program can give each database its own allocator.
#![cfg(nightly)]
#![feature(allocator_api)]

use std::{cell::Cell, ptr::NonNull};
use turso_core::alloc::{
    set_allocator, AllocError, ApiAllocator, Global, Layout, TursoAllocBackend,
};
use turso_pg::{Connection, DatabaseOpts, OpenFlags};

thread_local! {
    static LIVE_BYTES: Cell<isize> = const { Cell::new(0) };
}

struct CountingBackend;

unsafe impl TursoAllocBackend for CountingBackend {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        LIVE_BYTES.set(LIVE_BYTES.get() + layout.size() as isize);
        Global.allocate(layout)
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        LIVE_BYTES.set(LIVE_BYTES.get() - layout.size() as isize);
        unsafe { Global.deallocate(ptr, layout) }
    }
}

static BACKEND: CountingBackend = CountingBackend;

#[test]
fn numbers_in_jsonb_keep_no_memory_after_close() {
    unsafe { set_allocator(&BACKEND).unwrap() };
    // The first statement of the process fills caches that stay.
    bytes_kept_by("SELECT 1");
    let kept_by_any_statement = bytes_kept_by("SELECT 1");
    // Print, compare, hash and cast a number.
    for sql in [
        "SELECT '{\"b\": 2}'::jsonb::text",
        "SELECT '1.5'::jsonb < '2.5'::jsonb",
        "SELECT jsonb_hash('2.5'::jsonb), jsonb_hash_extended('2.5'::jsonb, 1)",
        "SELECT '2.5'::jsonb::int4",
    ] {
        assert_eq!(bytes_kept_by(sql), kept_by_any_statement, "{sql}");
    }
}

/// The bytes that are still allocated after `sql` ran in a new database and
/// the database is closed.
fn bytes_kept_by(sql: &str) -> isize {
    let before = LIVE_BYTES.get();
    {
        let (_io, db) =
            turso_pg::open_database(":memory:", None, OpenFlags::default(), DatabaseOpts::new())
                .unwrap();
        let conn = Connection::connect(&db).unwrap();
        conn.prepare(sql).unwrap().run_collect_rows().unwrap();
    }
    LIVE_BYTES.get() - before
}
