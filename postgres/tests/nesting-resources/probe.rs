//! One resource sample on a PostgreSQL worker stack.
use std::alloc::{GlobalAlloc, Layout, System};
use std::ptr;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::time::Instant;
use turso_core::{ConnectOpts, Database, MemoryIO, OpenOptions, SessionRole};
use turso_pg::{ErrorReport, PgConnection};

const STACK: usize = 2 << 20;
const PATTERN: u8 = 0xa5;

#[global_allocator]
static ALLOCATOR: Counter = Counter;
struct Counter;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
static TOTAL: AtomicUsize = AtomicUsize::new(0);

// Preserve System's realloc and alloc_zeroed paths. Count only growth on realloc.
unsafe impl GlobalAlloc for Counter {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(layout) };
        account(p, 0, layout.size());
        p
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc_zeroed(layout) };
        account(p, 0, layout.size());
        p
    }

    unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Relaxed);
        unsafe { System.dealloc(p, layout) }
    }

    unsafe fn realloc(&self, p: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let result = unsafe { System.realloc(p, layout, size) };
        account(result, layout.size(), size);
        result
    }
}

fn account(p: *mut u8, old: usize, new: usize) {
    if !p.is_null() {
        let growth = new.wrapping_sub(old);
        let live = LIVE.fetch_add(growth, Relaxed).wrapping_add(growth);
        PEAK.fetch_max(live, Relaxed);
        TOTAL.fetch_add(new.saturating_sub(old), Relaxed);
    }
}

enum Operation {
    Parse,
    Prepare(PgConnection),
    Execute(PgConnection),
    Embedded(Arc<turso_core::Connection>),
    Control,
}

struct Sample {
    operation: Operation,
    sql: String,
    state: &'static str,
    peak: usize,
    total: usize,
    retained: isize,
    nanos: u128,
    cpu_nanos: u128,
}

fn main() {
    let mut args = std::env::args().skip(1);
    let mode = args.next().unwrap();
    let phase = args.next().unwrap();
    let sql = args.next().unwrap();
    let operation = match phase.as_str() {
        "parse" => Operation::Parse,
        "control" => Operation::Control,
        "embedded" => {
            let db = Database::open(
                Arc::new(MemoryIO::new()),
                ":memory:",
                OpenOptions::new(Arc::new(turso_pg::PostgresDialect)),
            )
            .unwrap();
            Operation::Embedded(
                db.connect(ConnectOpts::new(SessionRole::Superuser))
                    .unwrap(),
            )
        }
        "prepare" | "execute" => {
            let db = turso_pg::open_database_with_io(
                Arc::new(MemoryIO::new()),
                "nested.db",
                turso_core::OpenFlags::default(),
                turso_core::DatabaseOpts::new(),
            )
            .unwrap();
            let conn = PgConnection::connect(&db).unwrap();
            conn.execute("CREATE TABLE t(x int)").unwrap();
            if phase == "prepare" {
                Operation::Prepare(conn)
            } else {
                Operation::Execute(conn)
            }
        }
        _ => panic!("unknown phase"),
    };
    let mut sample = Sample {
        operation,
        sql,
        state: "",
        peak: 0,
        total: 0,
        retained: 0,
        nanos: 0,
        cpu_nanos: 0,
    };
    let stack = if mode == "stack" {
        water_mark(&mut sample)
    } else {
        // Painting a stack makes all of its pages resident. Use a separate,
        // ordinary worker for heap, time and process high-water measurements.
        sample = std::thread::Builder::new()
            .stack_size(STACK)
            .spawn(move || {
                let before = run(&sample);
                let start = LIVE.load(Relaxed);
                PEAK.store(start, Relaxed);
                TOTAL.store(0, Relaxed);
                let cpu_start = thread_cpu_nanos();
                let now = Instant::now();
                sample.state = run(&sample);
                sample.nanos = now.elapsed().as_nanos();
                sample.cpu_nanos = thread_cpu_nanos().saturating_sub(cpu_start);
                sample.peak = PEAK.load(Relaxed).saturating_sub(start);
                sample.total = TOTAL.load(Relaxed);
                sample.retained = LIVE.load(Relaxed) as isize - start as isize;
                assert_eq!(before, sample.state);
                sample
            })
            .unwrap()
            .join()
            .unwrap();
        0
    };
    let mut usage = unsafe { std::mem::zeroed() };
    assert_eq!(unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) }, 0);
    let rss = usage.ru_maxrss * if cfg!(target_os = "macos") { 1 } else { 1024 };
    println!(
        "{} {stack} {} {} {} {} {} {rss}",
        sample.state, sample.peak, sample.total, sample.retained, sample.nanos, sample.cpu_nanos
    );
}

#[inline(never)]
fn run(sample: &Sample) -> &'static str {
    let sql = sample.sql.as_str();
    match &sample.operation {
        Operation::Control => "ok",
        Operation::Parse => match turso_pg_parser::parse(sql) {
            Ok(_) => "ok",
            Err(e) => ErrorReport::from(&turso_pg::sql_parse_error(e)).sqlstate,
        },
        Operation::Prepare(conn) => match conn.prepare(sql) {
            Ok(_) => "ok",
            Err(e) => e.sqlstate,
        },
        Operation::Execute(conn) => match conn.execute(sql) {
            Ok(_) => "ok",
            Err(e) => e.sqlstate,
        },
        Operation::Embedded(conn) => match conn.execute(sql) {
            Ok(_) => "ok",
            Err(e) => ErrorReport::from(&e).sqlstate,
        },
    }
}

unsafe extern "C" {
    fn pthread_attr_setstack(
        attr: *mut libc::pthread_attr_t,
        addr: *mut libc::c_void,
        size: usize,
    ) -> libc::c_int;
}

// A private mapping lets us paint the entire usable stack before pthread_create
// and examine it after pthread_join. No stack is accessed while it is in use.
fn water_mark(sample: &mut Sample) -> usize {
    unsafe {
        let page = libc::sysconf(libc::_SC_PAGESIZE) as usize;
        let mapping = libc::mmap(
            ptr::null_mut(),
            STACK + page,
            libc::PROT_NONE,
            libc::MAP_PRIVATE | libc::MAP_ANON,
            -1,
            0,
        );
        assert_ne!(mapping, libc::MAP_FAILED);
        let low = mapping.cast::<u8>().add(page);
        assert_eq!(
            libc::mprotect(low.cast(), STACK, libc::PROT_READ | libc::PROT_WRITE),
            0
        );
        low.write_bytes(PATTERN, STACK);
        let mut attr = std::mem::zeroed();
        assert_eq!(libc::pthread_attr_init(&mut attr), 0);
        assert_eq!(pthread_attr_setstack(&mut attr, low.cast(), STACK), 0);
        let mut thread = std::mem::zeroed();
        assert_eq!(
            libc::pthread_create(&mut thread, &attr, worker, ptr::from_mut(sample).cast()),
            0
        );
        assert_eq!(libc::pthread_join(thread, ptr::null_mut()), 0);
        assert_eq!(libc::pthread_attr_destroy(&mut attr), 0);
        let untouched = std::slice::from_raw_parts(low, STACK)
            .iter()
            .take_while(|&&byte| byte == PATTERN)
            .count();
        assert_eq!(libc::munmap(mapping, STACK + page), 0);
        assert!(untouched > 0 && untouched < STACK);
        STACK - untouched
    }
}

extern "C" fn worker(arg: *mut libc::c_void) -> *mut libc::c_void {
    // The parent holds exclusive access to sample and waits for this worker.
    let sample = unsafe { &mut *arg.cast::<Sample>() };
    sample.state = run(sample);
    ptr::null_mut()
}

fn thread_cpu_nanos() -> u128 {
    let mut time = std::mem::MaybeUninit::<libc::timespec>::uninit();
    let result = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, time.as_mut_ptr()) };
    assert_eq!(result, 0);
    let time = unsafe { time.assume_init() };
    (time.tv_sec as u128) * 1_000_000_000 + time.tv_nsec as u128
}
