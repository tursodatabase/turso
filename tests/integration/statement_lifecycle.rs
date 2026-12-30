use std::collections::{HashMap, HashSet};
use turso_sqlite::SqliteDialect;

use turso_core::io::{MemoryIO, PlatformIO, IO};
use turso_core::mvcc::cursor::CursorYieldPoint;
use turso_core::mvcc::yield_hooks::YieldPointMarker;
use turso_core::mvcc::yield_points::{YieldInjector, YieldPoint};
use turso_core::security::roles::SessionRole;
use turso_core::sync::{Arc, Mutex};
#[cfg(any(feature = "fts", feature = "io_memory_yield"))]
use turso_core::StepResult;
use turso_core::{
    ConnectOpts, Connection, Database, DatabaseOpts, LimboError, OpenFlags, Result, Value,
};

#[derive(Debug)]
struct FailingPrepareIndexMethod;

#[derive(Debug)]
struct FailingPrepareAttachment {
    table_name: String,
    index_name: String,
}

#[derive(Debug, Default)]
struct FailingPrepareCursor {
    dirty: bool,
}

impl turso_core::index_method::IndexMethod for FailingPrepareIndexMethod {
    fn attach(
        &self,
        _dialect: &dyn turso_core::Dialect,
        configuration: &turso_core::index_method::IndexMethodConfiguration,
    ) -> Result<Arc<dyn turso_core::index_method::IndexMethodAttachment>> {
        Ok(Arc::new(FailingPrepareAttachment {
            table_name: configuration.table_name.clone(),
            index_name: configuration.index_name.clone(),
        }))
    }
}

impl turso_core::index_method::IndexMethodAttachment for FailingPrepareAttachment {
    fn definition<'a>(&'a self) -> turso_core::index_method::IndexMethodDefinition<'a> {
        turso_core::index_method::IndexMethodDefinition {
            method_name: "failing_prepare",
            table_name: &self.table_name,
            index_name: &self.index_name,
            patterns: &[],
            backing_btree: false,
            results_materialized: true,
            mvcc_support: turso_core::index_method::IndexMethodMvccSupport::ExternalTransactional,
        }
    }

    fn init(&self) -> Result<Box<dyn turso_core::index_method::IndexMethodCursor>> {
        Ok(Box::new(FailingPrepareCursor::default()))
    }

    fn backing_schema(&self) -> turso_core::index_method::BackingSchema {
        turso_core::index_method::BackingSchema::default()
    }
}

impl turso_core::index_method::IndexMethodCursor for FailingPrepareCursor {
    fn create(
        &mut self,
        _context: &turso_core::index_method::IndexMethodContext,
    ) -> turso_core::types::IOResultOr<()> {
        Ok(turso_core::IOResult::Done(()))
    }

    fn destroy(
        &mut self,
        _context: &turso_core::index_method::IndexMethodContext,
    ) -> turso_core::types::IOResultOr<()> {
        Ok(turso_core::IOResult::Done(()))
    }

    fn open_read(
        &mut self,
        _context: &turso_core::index_method::IndexMethodContext,
    ) -> turso_core::types::IOResultOr<()> {
        Ok(turso_core::IOResult::Done(()))
    }

    fn open_write(
        &mut self,
        _context: &turso_core::index_method::IndexMethodContext,
    ) -> turso_core::types::IOResultOr<()> {
        Ok(turso_core::IOResult::Done(()))
    }

    fn insert(
        &mut self,
        _values: &[turso_core::vdbe::Register],
    ) -> turso_core::types::IOResultOr<()> {
        self.dirty = true;
        Ok(turso_core::IOResult::Done(()))
    }

    fn delete(
        &mut self,
        _values: &[turso_core::vdbe::Register],
    ) -> turso_core::types::IOResultOr<()> {
        self.dirty = true;
        Ok(turso_core::IOResult::Done(()))
    }

    fn query_start(
        &mut self,
        _values: &[turso_core::vdbe::Register],
    ) -> turso_core::types::IOResultOr<bool> {
        Ok(turso_core::IOResult::Done(false))
    }

    fn query_next(&mut self) -> turso_core::types::IOResultOr<bool> {
        Ok(turso_core::IOResult::Done(false))
    }

    fn query_column(&mut self, _idx: usize) -> turso_core::types::IOResultOr<Value> {
        Err(LimboError::InternalError("failing_prepare has no query rows".to_string()).into())
    }

    fn query_rowid(&mut self) -> turso_core::types::IOResultOr<Option<i64>> {
        Ok(turso_core::IOResult::Done(None))
    }

    fn stage_statement_commit(
        &mut self,
        _context: &turso_core::index_method::IndexMethodContext,
    ) -> turso_core::types::IOResultOr<()> {
        if self.dirty {
            return Err(LimboError::InternalError(
                "forced index-method preparation failure".to_string(),
            )
            .into());
        }
        Ok(turso_core::IOResult::Done(()))
    }
}

#[derive(Debug)]
struct FixedYieldInjector {
    remaining: Mutex<HashSet<YieldPoint>>,
}

impl FixedYieldInjector {
    fn new(points: impl IntoIterator<Item = YieldPoint>) -> Arc<Self> {
        Arc::new(Self {
            remaining: Mutex::new(points.into_iter().collect()),
        })
    }
}

impl YieldInjector for FixedYieldInjector {
    fn should_yield(&self, _instance_id: u64, _selection_key: u64, point: YieldPoint) -> bool {
        self.remaining.lock().remove(&point)
    }
}

fn drive_attach(conn: &Arc<Connection>, path: &str, alias: &str) {
    let mut state = turso_core::attach::AttachDatabaseState::default();
    loop {
        match conn.attach_database(path, alias, &mut state).unwrap() {
            turso_core::IOResult::Done(()) => return,
            turso_core::IOResult::IO(io) => io.wait(conn.db.io.as_ref()).unwrap(),
        }
    }
}

fn get_rows(conn: &Arc<Connection>, query: &str) -> Vec<Vec<Value>> {
    let mut stmt = conn.prepare(query).unwrap();
    let mut rows = Vec::new();
    stmt.run_with_row_callback(|row| {
        let values = row.get_values().cloned().collect::<Vec<_>>();
        rows.push(values);
        Ok(())
    })
    .unwrap();
    rows
}

#[test]
fn fail_rolls_back_base_rows_when_index_method_preparation_fails() {
    let io = Arc::new(MemoryIO::new());
    let db = Database::open_file_with_flags(
        io,
        ":memory:index-method-failing-prepare",
        OpenFlags::default(),
        DatabaseOpts::new().with_index_method(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    std::sync::Arc::make_mut(&mut db.builtin_syms.write().index_methods).insert(
        "failing_prepare".to_string(),
        Arc::new(FailingPrepareIndexMethod),
    );
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fail ON docs USING failing_prepare(body)")
        .unwrap();
    conn.execute(
        "CREATE TRIGGER fail_second BEFORE INSERT ON docs WHEN NEW.id = 2 BEGIN \
         SELECT RAISE(FAIL, 'stop'); END",
    )
    .unwrap();

    let error = conn
        .execute("INSERT INTO docs VALUES (1, 'first'), (2, 'second')")
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("forced index-method preparation failure"),
        "unexpected error: {error}"
    );
    assert!(get_rows(&conn, "SELECT id FROM docs").is_empty());
}

/// A trigger program reads NEW in the registers of the statement that fires
/// it, which lends them to the program for each step. After a yield inside
/// the program, the statement must own its registers again, and the next step
/// must lend them again.
#[test]
fn trigger_program_reads_new_after_a_yield_inside_it() {
    let io = Arc::new(MemoryIO::new());
    let db = Database::open_file(
        io.clone(),
        ":memory:trigger-program-yield",
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    // The cursor yield points are in the MVCC cursor.
    conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b TEXT)")
        .unwrap();
    conn.execute("CREATE TABLE other(x INTEGER)").unwrap();
    conn.execute("INSERT INTO other VALUES (1), (2), (3)")
        .unwrap();
    conn.execute("CREATE TABLE log(id INTEGER, a INTEGER, b TEXT, n INTEGER)")
        .unwrap();
    // The first cursor step of the INSERT is in the scan of `other`, so the
    // yield comes inside the trigger program. The program reads NEW again
    // after the yield: the values of a multi-row VALUES stay where they are,
    // and do not move to the start of the program.
    conn.execute(
        "CREATE TRIGGER log_insert AFTER INSERT ON t BEGIN \
         INSERT INTO log SELECT NEW.id, NEW.a, NEW.b, sum(x) FROM other; \
         INSERT INTO log VALUES (NEW.id, NEW.a, NEW.b, -1), (NEW.id, NEW.a, NEW.b, -2); \
         END",
    )
    .unwrap();

    let injector = FixedYieldInjector::new([CursorYieldPoint::NextStart.point()]);
    conn.set_yield_injector(Some(injector.clone()));
    let mut stmt = conn
        .prepare("INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y')")
        .unwrap();
    let mut yields = 0;
    loop {
        match stmt.step().unwrap() {
            turso_core::StepResult::IO => io.step().unwrap(),
            turso_core::StepResult::Yield => yields += 1,
            turso_core::StepResult::Done => break,
            other => panic!("unexpected step result: {other:?}"),
        }
    }
    conn.set_yield_injector(None);
    assert!(
        yields > 0 && injector.remaining.lock().is_empty(),
        "the injected yield never fired, so nothing was tested"
    );

    let row = |id: i64, a: i64, b: &str, n: i64| {
        vec![
            Value::from_i64(id),
            Value::from_i64(a),
            Value::build_text(b.to_string()),
            Value::from_i64(n),
        ]
    };
    assert_eq!(
        get_rows(&conn, "SELECT id, a, b, n FROM log ORDER BY id, n"),
        vec![
            row(1, 10, "x", -2),
            row(1, 10, "x", -1),
            row(1, 10, "x", 6),
            row(2, 20, "y", -2),
            row(2, 20, "y", -1),
            row(2, 20, "y", 6),
        ]
    );
    assert_eq!(
        get_rows(&conn, "SELECT id, a, b FROM t ORDER BY id"),
        vec![
            vec![
                Value::from_i64(1),
                Value::from_i64(10),
                Value::build_text("x")
            ],
            vec![
                Value::from_i64(2),
                Value::from_i64(20),
                Value::build_text("y")
            ],
        ]
    );
}

/// Delegates to `MemoryIO` and counts every `step` / `wait_for_completion`
/// made while the test is inside `Statement::step`: that is the engine
/// pumping I/O synchronously instead of yielding it to the caller.
#[cfg(any(feature = "fts", feature = "io_memory_yield"))]
struct NoPumpInsideStepIo {
    inner: Arc<dyn turso_core::IO>,
    inside_step: std::sync::atomic::AtomicBool,
    pumps_inside_step: std::sync::atomic::AtomicUsize,
}

#[cfg(any(feature = "fts", feature = "io_memory_yield"))]
impl std::fmt::Debug for NoPumpInsideStepIo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NoPumpInsideStepIo")
            .field("pumps_inside_step", &self.pumps_inside_step())
            .finish()
    }
}

#[cfg(any(feature = "fts", feature = "io_memory_yield"))]
impl NoPumpInsideStepIo {
    fn new(inner: Arc<dyn turso_core::IO>) -> Self {
        Self {
            inner,
            inside_step: std::sync::atomic::AtomicBool::new(false),
            pumps_inside_step: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    fn note_pump(&self) {
        if self.inside_step.load(std::sync::atomic::Ordering::SeqCst) {
            self.pumps_inside_step
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    fn pumps_inside_step(&self) -> usize {
        self.pumps_inside_step
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Run `sql` to completion the way an async host does: every I/O
    /// yield comes back to us and we pump it ourselves. Returns how many
    /// times the statement handed us I/O.
    fn drive(&self, conn: &Arc<Connection>, sql: &str) -> usize {
        let (io_yields, result) = self.drive_to_end(conn, sql);
        if let Err(err) = result {
            panic!("unexpected error driving {sql}: {err}");
        }
        io_yields
    }

    /// Like [`Self::drive`], but the statement can also end with an error.
    /// Returns how many times the statement handed us I/O, and how it ended.
    fn drive_to_end(&self, conn: &Arc<Connection>, sql: &str) -> (usize, Result<()>) {
        let mut stmt = conn.prepare(sql).unwrap();
        let mut io_yields = 0;
        loop {
            self.inside_step
                .store(true, std::sync::atomic::Ordering::SeqCst);
            let result = stmt.step();
            self.inside_step
                .store(false, std::sync::atomic::Ordering::SeqCst);
            match result {
                Ok(StepResult::IO) => {
                    io_yields += 1;
                    self.inner.step().unwrap();
                }
                Ok(StepResult::Yield) => {}
                Ok(StepResult::Done) => return (io_yields, Ok(())),
                Err(err) => return (io_yields, Err(err)),
                Ok(other) => panic!("unexpected result driving {sql}: {other:?}"),
            }
        }
    }
}

#[cfg(any(feature = "fts", feature = "io_memory_yield"))]
#[turso_macros::delegate(to = *self.inner)]
impl turso_core::Clock for NoPumpInsideStepIo {}

#[cfg(any(feature = "fts", feature = "io_memory_yield"))]
impl turso_core::IO for NoPumpInsideStepIo {
    fn open_file(
        &self,
        path: &str,
        flags: OpenFlags,
        direct: bool,
    ) -> turso_core::Result<Arc<dyn turso_core::File>> {
        self.inner.open_file(path, flags, direct)
    }

    fn remove_file(&self, path: &str) -> turso_core::Result<()> {
        self.inner.remove_file(path)
    }

    fn step(&self) -> turso_core::Result<()> {
        self.note_pump();
        self.inner.step()
    }

    fn wait_for_completion(&self, c: turso_core::Completion) -> turso_core::Result<()> {
        self.note_pump();
        self.inner.wait_for_completion(c)
    }

    fn cancel(&self, c: &[turso_core::Completion]) -> turso_core::Result<()> {
        self.inner.cancel(c)
    }

    fn drain_completions(&self, completions: &[turso_core::Completion]) -> turso_core::Result<()> {
        self.inner.drain_completions(completions)
    }

    fn get_memory_io(&self) -> Arc<MemoryIO> {
        self.inner.get_memory_io()
    }
}

/// The FTS backing store is created and dropped with nested DDL
/// statements. They must be stepped cooperatively: an I/O yield inside
/// them has to reach the caller of `Statement::step`, not be pumped with
/// `io.step()` inside the opcode (which blocks, and is impossible on hosts
/// with no synchronous I/O pump).
#[cfg(feature = "fts")]
#[test]
fn fts_backing_store_ddl_yields_its_io_instead_of_pumping_it() {
    let io = Arc::new(NoPumpInsideStepIo::new(Arc::new(MemoryIO::new())));
    let db = Database::open_file_with_flags(
        io.clone(),
        ":memory:fts-backing-store-ddl",
        OpenFlags::default(),
        DatabaseOpts::new().with_index_method(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();

    // The first cursor `next()` of the whole CREATE INDEX happens inside
    // the nested CREATE TABLE (its schema scan), so this yield fires there.
    let injector = FixedYieldInjector::new([CursorYieldPoint::NextStart.point()]);
    conn.set_yield_injector(Some(injector.clone()));
    io.drive(&conn, "CREATE INDEX docs_fts ON docs USING fts(body)");
    conn.set_yield_injector(None);
    assert!(
        injector.remaining.lock().is_empty(),
        "the injected yield never fired, so nothing was tested"
    );
    assert_eq!(
        io.pumps_inside_step(),
        0,
        "CREATE INDEX pumped I/O synchronously inside Statement::step for its \
         backing-store DDL instead of yielding it"
    );
    conn.execute("INSERT INTO docs VALUES (1, 'cooperative ddl')")
        .unwrap();
    assert_eq!(
        get_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'cooperative')"
        )
        .len(),
        1
    );

    let injector = FixedYieldInjector::new([CursorYieldPoint::NextStart.point()]);
    conn.set_yield_injector(Some(injector.clone()));
    io.drive(&conn, "DROP INDEX docs_fts");
    conn.set_yield_injector(None);
    assert!(injector.remaining.lock().is_empty());
    assert_eq!(
        io.pumps_inside_step(),
        0,
        "DROP INDEX pumped I/O synchronously inside Statement::step for its \
         backing-store DDL instead of yielding it"
    );
    assert!(get_rows(
        &conn,
        "SELECT name FROM sqlite_schema WHERE name LIKE '%fts_dir%'"
    )
    .is_empty());
}

/// Yields exactly once at every visit of every cursor boundary: the first
/// time a `(cursor, point)` pair asks it yields, the re-ask on re-entry
/// proceeds, the next visit yields again. Exercises re-entry at every
/// resumable boundary a statement crosses.
#[cfg(feature = "fts")]
#[derive(Debug, Default)]
struct YieldAtEveryVisit {
    armed: Mutex<HashMap<(u64, YieldPoint), bool>>,
    fired: std::sync::atomic::AtomicUsize,
}

#[cfg(feature = "fts")]
impl YieldInjector for YieldAtEveryVisit {
    fn should_yield(&self, instance_id: u64, _selection_key: u64, point: YieldPoint) -> bool {
        let mut armed = self.armed.lock();
        let slot = armed.entry((instance_id, point)).or_insert(true);
        let fire = *slot;
        *slot = !fire;
        if fire {
            self.fired.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        fire
    }
}

/// The backing-store DDL and everything around it must survive being
/// suspended and resumed at every cursor boundary, with no synchronous
/// I/O pump anywhere inside `Statement::step`.
#[cfg(feature = "fts")]
#[test]
fn fts_backing_store_ddl_survives_a_yield_at_every_cursor_boundary() {
    let io = Arc::new(NoPumpInsideStepIo::new(Arc::new(MemoryIO::new())));
    let db = Database::open_file_with_flags(
        io.clone(),
        ":memory:fts-backing-store-ddl-every-yield",
        OpenFlags::default(),
        DatabaseOpts::new().with_index_method(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    for id in 1..=20 {
        conn.execute(format!(
            "INSERT INTO docs VALUES ({id}, 'row {id} {}')",
            if id % 2 == 0 { "even" } else { "odd" }
        ))
        .unwrap();
    }

    let injector = Arc::new(YieldAtEveryVisit::default());
    conn.set_yield_injector(Some(injector.clone()));
    // Creates the backing store with nested DDL, then populates the index
    // from the 20 rows through the insert hook.
    io.drive(&conn, "CREATE INDEX docs_fts ON docs USING fts(body)");
    let after_create = injector.fired.load(std::sync::atomic::Ordering::SeqCst);
    assert!(
        after_create > 0,
        "no cursor boundary yielded during CREATE INDEX"
    );
    assert_eq!(
        io.pumps_inside_step(),
        0,
        "CREATE INDEX pumped I/O inside Statement::step"
    );

    io.drive(&conn, "INSERT INTO docs VALUES (21, 'row 21 odd')");
    io.drive(&conn, "DROP INDEX docs_fts");
    assert!(
        injector.fired.load(std::sync::atomic::Ordering::SeqCst) > after_create,
        "no cursor boundary yielded after CREATE INDEX"
    );
    assert_eq!(
        io.pumps_inside_step(),
        0,
        "DROP INDEX pumped I/O inside Statement::step"
    );
    io.drive(&conn, "CREATE INDEX docs_fts ON docs USING fts(body)");
    assert_eq!(io.pumps_inside_step(), 0);
    conn.set_yield_injector(None);

    assert_eq!(
        get_rows(
            &conn,
            "SELECT count(*) FROM docs WHERE fts_match(body, 'odd')"
        )[0][0],
        Value::from_i64(11)
    );
    assert_eq!(
        get_rows(
            &conn,
            "SELECT count(*) FROM docs WHERE fts_match(body, 'even')"
        )[0][0],
        Value::from_i64(10)
    );
    assert_eq!(
        get_rows(
            &conn,
            "SELECT count(*) FROM sqlite_schema WHERE name LIKE '%fts_dir_docs_fts%'"
        )[0][0],
        Value::from_i64(2),
        "one backing table and one backing index"
    );
}

#[cfg(all(feature = "fts", feature = "io_memory_yield", feature = "test_helper"))]
#[test]
fn fts_optimize_resumes_and_rolls_back_at_each_merge_phase() {
    fts_merge_resumes_and_rolls_back_at_each_phase(false);
}

#[cfg(all(feature = "fts", feature = "io_memory_yield", feature = "test_helper"))]
#[test]
fn fts_auto_merge_resumes_and_rolls_back_at_each_merge_phase() {
    fts_merge_resumes_and_rolls_back_at_each_phase(true);
}

#[cfg(all(feature = "fts", feature = "io_memory_yield", feature = "test_helper"))]
fn fts_merge_resumes_and_rolls_back_at_each_phase(auto_merge: bool) {
    use turso_core::index_method::{fts::FtsBackingRowDumper, IndexMethodYieldPoint};

    let points = if auto_merge {
        [
            IndexMethodYieldPoint::FtsStatementFlushStaged.point(),
            IndexMethodYieldPoint::FtsAutoMergeClaimStaged.point(),
            IndexMethodYieldPoint::FtsAutoMergeStaged.point(),
        ]
    } else {
        [
            IndexMethodYieldPoint::FtsOptimizeFlushStaged.point(),
            IndexMethodYieldPoint::FtsOptimizeClaimStaged.point(),
            IndexMethodYieldPoint::FtsOptimizeMergeStaged.point(),
        ]
    };
    for mvcc in [false, true] {
        for abandon_after in [None, Some(1), Some(2), Some(3)] {
            let io = Arc::new(turso_core::MemoryYieldIO::new());
            let db = Database::open_file_with_flags(
                io.clone(),
                &format!("fts-merge-phases-{auto_merge}-{mvcc}-{abandon_after:?}.db"),
                OpenFlags::default(),
                DatabaseOpts::new().with_index_method(true),
                None,
                Arc::new(SqliteDialect),
            )
            .unwrap();
            let conn = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
            if mvcc {
                conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
            }
            conn.execute("PRAGMA fts_merge_threshold = 0").unwrap();
            conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
                .unwrap();
            conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
                .unwrap();
            for id in [2, 7, 11] {
                conn.execute(format!(
                    "INSERT INTO docs VALUES ({id}, 'common document {id}')"
                ))
                .unwrap();
            }
            conn.execute("DELETE FROM docs WHERE id = 7").unwrap();
            let sql = if auto_merge {
                conn.execute("PRAGMA fts_merge_threshold = 2").unwrap();
                "INSERT INTO docs VALUES (19, 'common document 19')"
            } else {
                "OPTIMIZE INDEX docs_fts"
            };
            conn.set_yield_injector(Some(FixedYieldInjector::new(points)));
            let mut statement = conn.prepare(sql).unwrap();
            let mut yields = 0;
            loop {
                match statement.step().unwrap() {
                    StepResult::IO => io.step().unwrap(),
                    StepResult::Yield => {
                        yields += 1;
                        if abandon_after == Some(yields) {
                            break;
                        }
                    }
                    StepResult::Done => {
                        assert!(abandon_after.is_none());
                        assert_eq!(yields, points.len());
                        break;
                    }
                    other => panic!("unexpected result for {sql}: {other:?}"),
                }
            }
            drop(statement);
            conn.set_yield_injector(None);

            let mut expected = vec![vec![Value::from_i64(2)], vec![Value::from_i64(11)]];
            if auto_merge && abandon_after.is_none() {
                expected.push(vec![Value::from_i64(19)]);
            }
            conn.execute("BEGIN").unwrap();
            assert_eq!(get_rows(&conn, "SELECT id FROM docs ORDER BY id"), expected);
            assert_eq!(
                get_rows(
                    &conn,
                    "SELECT id FROM docs WHERE fts_match(body, 'common') ORDER BY id"
                ),
                expected,
                "mvcc={mvcc}, abandon_after={abandon_after:?}"
            );
            let mut dumper =
                FtsBackingRowDumper::new(&conn, turso_core::MAIN_DB_ID, "docs_fts").unwrap();
            loop {
                match dumper.step().unwrap() {
                    turso_core::IOResult::Done(()) => break,
                    turso_core::IOResult::IO(completion) => completion.wait(io.as_ref()).unwrap(),
                }
            }
            assert_eq!(
                dumper
                    .rows
                    .iter()
                    .filter(|(path, ..)| path.starts_with("fts2/seg/"))
                    .count(),
                if abandon_after.is_some() { 3 } else { 1 },
                "mvcc={mvcc}, abandon_after={abandon_after:?}"
            );
            drop(dumper);
            conn.execute("COMMIT").unwrap();
            conn.execute("OPTIMIZE INDEX docs_fts").unwrap();
            assert_eq!(
                get_rows(
                    &conn,
                    "SELECT id FROM docs WHERE fts_match(body, 'common') ORDER BY id"
                ),
                expected
            );
        }
    }
}

/// Same contract on a backend with no synchronous completions:
/// `MemoryYieldIO` finishes every read/write/sync only at `io.step()`, the
/// way a WASM-style host behaves. Any I/O the backing-store DDL performs
/// must surface as `StepResult::IO` from the outer statement — a
/// synchronous pump inside the opcode is the bug. Runs in WAL and MVCC
/// journal modes.
#[cfg(all(feature = "fts", feature = "io_memory_yield"))]
#[test]
fn fts_backing_store_ddl_yields_real_io_on_a_deferred_backend() {
    for mvcc in [false, true] {
        let io = Arc::new(NoPumpInsideStepIo::new(Arc::new(
            turso_core::MemoryYieldIO::new(),
        )));
        let db = Database::open_file_with_flags(
            io.clone(),
            &format!("fts-ddl-deferred-io-{mvcc}.db"),
            OpenFlags::default(),
            DatabaseOpts::new().with_index_method(true),
            None,
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        if mvcc {
            conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
        }
        conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
            .unwrap();
        for id in 1..=20 {
            conn.execute(format!("INSERT INTO docs VALUES ({id}, 'seeded row {id}')"))
                .unwrap();
        }

        let io_yields = io.drive(&conn, "CREATE INDEX docs_fts ON docs USING fts(body)");
        assert!(
            io_yields > 0,
            "the deferred backend surfaced no I/O during CREATE INDEX (mvcc={mvcc})"
        );
        assert_eq!(
            io.pumps_inside_step(),
            0,
            "CREATE INDEX pumped deferred I/O inside Statement::step (mvcc={mvcc})"
        );

        conn.execute("INSERT INTO docs VALUES (21, 'fresh row 21')")
            .unwrap();
        assert_eq!(
            get_rows(
                &conn,
                "SELECT count(*) FROM docs WHERE fts_match(body, 'seeded')"
            )[0][0],
            Value::from_i64(20),
            "mvcc={mvcc}"
        );

        io.drive(&conn, "DROP INDEX docs_fts");
        assert_eq!(
            io.pumps_inside_step(),
            0,
            "DROP INDEX pumped deferred I/O inside Statement::step (mvcc={mvcc})"
        );
        io.drive(&conn, "CREATE INDEX docs_fts ON docs USING fts(body)");
        assert_eq!(io.pumps_inside_step(), 0, "mvcc={mvcc}");
        assert_eq!(
            get_rows(
                &conn,
                "SELECT count(*) FROM docs WHERE fts_match(body, 'fresh')"
            )[0][0],
            Value::from_i64(1),
            "mvcc={mvcc}"
        );
    }
}

/// The toy vector index creates and drops its backing stores through the
/// handle that core owns. As a result, its DDL must give its I/O to the
/// caller, like all other index-method work. It must not run the I/O inside
/// the opcode.
#[cfg(feature = "io_memory_yield")]
#[test]
fn toy_index_backing_store_ddl_yields_real_io_on_a_deferred_backend() {
    for mvcc in [false, true] {
        let io = Arc::new(NoPumpInsideStepIo::new(Arc::new(
            turso_core::MemoryYieldIO::new(),
        )));
        let db = Database::open_file_with_flags(
            io.clone(),
            &format!("toy-ddl-deferred-io-{mvcc}.db"),
            OpenFlags::default(),
            DatabaseOpts::new().with_index_method(true),
            None,
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        if mvcc {
            conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
        }
        conn.execute("CREATE TABLE vectors(id INTEGER PRIMARY KEY, embedding)")
            .unwrap();
        for id in 1..=5 {
            conn.execute(format!(
                "INSERT INTO vectors VALUES ({id}, vector32_sparse('[{id}, 0, 1]'))"
            ))
            .unwrap();
        }

        let io_yields = io.drive(
            &conn,
            "CREATE INDEX vectors_idx ON vectors USING toy_vector_sparse_ivf (embedding)",
        );
        assert!(
            io_yields > 0,
            "the deferred backend surfaced no I/O during CREATE INDEX (mvcc={mvcc})"
        );
        assert_eq!(
            io.pumps_inside_step(),
            0,
            "CREATE INDEX pumped deferred I/O inside Statement::step (mvcc={mvcc})"
        );
        assert_eq!(
            get_rows(
                &conn,
                "SELECT id FROM vectors \
                 ORDER BY vector_distance_jaccard(embedding, vector32_sparse('[3, 0, 1]')) \
                 LIMIT 1"
            )[0][0],
            Value::from_i64(3),
            "mvcc={mvcc}"
        );

        io.drive(&conn, "DROP INDEX vectors_idx");
        assert_eq!(
            io.pumps_inside_step(),
            0,
            "DROP INDEX pumped deferred I/O inside Statement::step (mvcc={mvcc})"
        );
        assert_eq!(
            get_rows(
                &conn,
                "SELECT count(*) FROM sqlite_master \
                 WHERE name IN ('vectors_idx_inverted_index', 'vectors_idx_stats')"
            )[0][0],
            Value::from_i64(0),
            "mvcc={mvcc}"
        );
    }
}

/// A FAIL error keeps the rows that the statement wrote before the error, and
/// an autocommit statement then commits them. That commit must give its I/O
/// to the caller, like every other commit. Each FAIL shape is tested: the
/// statement's OR FAIL, RAISE(FAIL) in a trigger, and a constraint with
/// ON CONFLICT FAIL. Runs in WAL and MVCC journal modes.
#[cfg(feature = "io_memory_yield")]
#[test]
fn fail_commit_yields_real_io_on_a_deferred_backend() {
    for mvcc in [false, true] {
        let io = Arc::new(NoPumpInsideStepIo::new(Arc::new(
            turso_core::MemoryYieldIO::new(),
        )));
        let db = Database::open_file_with_flags(
            io.clone(),
            &format!("fail-commit-deferred-io-{mvcc}.db"),
            OpenFlags::default(),
            DatabaseOpts::new(),
            None,
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        if mvcc {
            conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
        }
        conn.execute(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, u UNIQUE, n NOT NULL ON CONFLICT FAIL)",
        )
        .unwrap();
        conn.execute(
            "CREATE TRIGGER stop BEFORE INSERT ON t WHEN NEW.u < 0 BEGIN \
             SELECT RAISE(FAIL, 'stop'); END",
        )
        .unwrap();

        for (sql, expected_error) in [
            (
                "INSERT OR FAIL INTO t VALUES (1, 1, 1), (2, 1, 2)",
                "UNIQUE",
            ),
            ("INSERT INTO t VALUES (3, 3, 3), (4, -1, 4)", "stop"),
            ("INSERT INTO t VALUES (5, 5, 5), (6, 6, NULL)", "NOT NULL"),
        ] {
            let (io_yields, result) = io.drive_to_end(&conn, sql);
            let error = result.expect_err(sql);
            assert!(
                error.to_string().contains(expected_error),
                "{sql} (mvcc={mvcc}): unexpected error {error}"
            );
            assert_eq!(
                io.pumps_inside_step(),
                0,
                "{sql} pumped deferred I/O inside Statement::step (mvcc={mvcc})"
            );
            assert!(
                io_yields > 0,
                "the deferred backend surfaced no I/O during {sql} (mvcc={mvcc})"
            );
        }

        // Another connection sees only committed rows.
        let reader = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        assert_eq!(
            get_rows(&reader, "SELECT id FROM t ORDER BY id"),
            vec![
                vec![Value::from_i64(1)],
                vec![Value::from_i64(3)],
                vec![Value::from_i64(5)],
            ],
            "FAIL keeps and commits the rows written before the error (mvcc={mvcc})"
        );
    }
}

#[cfg(feature = "fts")]
#[test]
fn abandoning_after_index_method_prepare_rolls_back_without_drop_io() {
    use turso_core::index_method::IndexMethodYieldPoint;

    let io = Arc::new(MemoryIO::new());
    let db = Database::open_file_with_flags(
        io.clone(),
        ":memory:index-method-finalize-abandon",
        OpenFlags::default(),
        DatabaseOpts::new().with_index_method(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();

    conn.set_yield_injector(Some(FixedYieldInjector::new([
        IndexMethodYieldPoint::AfterPrepareStatement.point(),
    ])));
    let mut insert = conn
        .prepare("INSERT INTO docs VALUES (1, 'abandoned after prepare')")
        .unwrap();
    loop {
        match insert.step().unwrap() {
            StepResult::IO => io.step().unwrap(),
            StepResult::Yield => break,
            StepResult::Done => panic!("INSERT completed before the injected finalization yield"),
            other => panic!("unexpected INSERT result: {other:?}"),
        }
    }
    drop(insert);
    conn.set_yield_injector(None);

    assert!(get_rows(&conn, "SELECT id FROM docs").is_empty());
    assert!(get_rows(
        &conn,
        "SELECT id FROM docs WHERE fts_match(body, 'abandoned')"
    )
    .is_empty());

    conn.execute("INSERT INTO docs VALUES (2, 'surviving retry')")
        .unwrap();
    assert_eq!(
        get_rows(
            &conn,
            "SELECT id FROM docs WHERE fts_match(body, 'surviving')"
        ),
        vec![vec![Value::from_i64(2)]]
    );
}

fn open_mvcc_database_with_opts(path: &str, opts: DatabaseOpts) -> Arc<Database> {
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let db = Database::open_file_with_flags(
        io,
        path,
        OpenFlags::default(),
        opts,
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
    conn.close().unwrap();
    db
}

struct SameConnectionMvcc {
    conn: Arc<Connection>,
    observer: Arc<Connection>,
}

struct SameConnectionWal {
    conn: Arc<Connection>,
    observer: Arc<Connection>,
}

impl SameConnectionWal {
    fn new(path: &str) -> Self {
        let io = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, path, Arc::new(SqliteDialect)).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        let observer = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        Self { conn, observer }
    }

    fn setup_rows_table(&self) {
        self.conn
            .execute("CREATE TABLE rows(id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
    }
}

impl SameConnectionMvcc {
    fn new(path: &str) -> Self {
        let io = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, path, Arc::new(SqliteDialect)).unwrap();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
        let observer = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        Self { conn, observer }
    }

    fn setup_rows_table(&self) {
        self.conn
            .execute("CREATE TABLE rows(id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
    }

    fn setup_rows_and_source_tables(&self) {
        self.setup_rows_table();
        self.conn
            .execute("CREATE TABLE src(id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        self.conn
            .execute("INSERT INTO src VALUES (2, 'src-two')")
            .unwrap();
        self.conn
            .execute("PRAGMA wal_checkpoint(TRUNCATE)")
            .unwrap();
    }

    fn observer_ids(&self) -> Vec<i64> {
        ids_from_query(&self.observer, "SELECT id FROM rows ORDER BY id")
    }

    fn observer_count(&self) -> i64 {
        scalar_i64(&self.observer, "SELECT COUNT(*) FROM rows")
    }

    fn observer_value_for_id(&self, id: i64) -> String {
        scalar_text(
            &self.observer,
            &format!("SELECT v FROM rows WHERE id = {id}"),
        )
    }
}

fn scalar_i64(conn: &Arc<Connection>, sql: &str) -> i64 {
    let rows = get_rows(conn, sql);
    assert_eq!(rows.len(), 1, "expected one row for {sql}, got {rows:?}");
    rows[0][0]
        .as_int()
        .unwrap_or_else(|| panic!("expected integer scalar for {sql}, got {:?}", rows[0][0]))
}

fn scalar_text(conn: &Arc<Connection>, sql: &str) -> String {
    let rows = get_rows(conn, sql);
    assert_eq!(rows.len(), 1, "expected one row for {sql}, got {rows:?}");
    rows[0][0].to_string()
}

fn ids_from_query(conn: &Arc<Connection>, sql: &str) -> Vec<i64> {
    get_rows(conn, sql)
        .into_iter()
        .map(|row| {
            row[0]
                .as_int()
                .unwrap_or_else(|| panic!("expected integer id for {sql}, got {:?}", row[0]))
        })
        .collect()
}

fn prepare_insert_returning(conn: &Arc<Connection>, id: i64, value: &str) -> turso_core::Statement {
    conn.prepare(format!(
        "INSERT INTO rows VALUES ({id}, '{value}') RETURNING id"
    ))
    .unwrap()
}

fn step_returning_id(stmt: &mut turso_core::Statement) -> i64 {
    match stmt.step().unwrap() {
        turso_core::StepResult::Row => stmt.row().unwrap().get::<i64>(0).unwrap(),
        other => panic!("expected RETURNING row, got {other:?}"),
    }
}

/// Same-connection conflicts surface as `Err(StatementsInProgress)` — a
/// BUSY-class error that aborts the statement instead of the retryable
/// `StepResult::Busy`, mirroring SQLite's "SQL statements in progress"
/// rejections (error-class SQLITE_BUSY that never invokes the busy handler).
fn expect_step_busy(stmt: &mut turso_core::Statement, context: &str) {
    match stmt.step() {
        Err(LimboError::StatementsInProgress(_)) => {}
        Ok(result) => panic!("expected StatementsInProgress for {context}, got {result:?}"),
        Err(err) => panic!("expected StatementsInProgress for {context}, got {err:?}"),
    }
}

fn expect_busy(result: Result<()>, context: &str) {
    let err = result.expect_err(context);
    assert!(
        matches!(err, LimboError::StatementsInProgress(_)),
        "expected StatementsInProgress for {context}, got {err:?}"
    );
}

fn expect_unfinished_write_commit_error(result: Result<()>) {
    let err = result.expect_err("COMMIT should reject an abandoned unfinished write");
    assert!(
        matches!(&err, LimboError::TxError(message) if message.contains("unfinished write statement was abandoned")),
        "expected unfinished-write TxError, got {err:?}"
    );
}

/// Step until the injected yield suspends the statement mid-execution,
/// driving any genuine I/O encountered before the injection point. Injected
/// yields surface as `StepResult::Yield` (explicit yields are not stored as
/// pending I/O), so the statement stays parked at the same PC afterwards.
fn expect_injected_yield(stmt: &mut turso_core::Statement, context: &str) {
    loop {
        match stmt.step().unwrap() {
            turso_core::StepResult::Yield => return,
            turso_core::StepResult::IO => stmt.get_pager().io.step().unwrap(),
            other => panic!("expected injected yield during {context}, got {other:?}"),
        }
    }
}

fn finish_without_rows(stmt: &mut turso_core::Statement) {
    loop {
        match stmt.step().unwrap() {
            turso_core::StepResult::Done => return,
            turso_core::StepResult::IO => stmt.get_pager().io.step().unwrap(),
            turso_core::StepResult::Row => panic!("expected statement to finish without more rows"),
            other => panic!("expected statement to finish, got {other:?}"),
        }
    }
}

fn drain_returning_ids(stmt: &mut turso_core::Statement) -> Vec<i64> {
    let mut ids = Vec::new();
    loop {
        match stmt.step().unwrap() {
            turso_core::StepResult::Done => return ids,
            turso_core::StepResult::IO => stmt.get_pager().io.step().unwrap(),
            turso_core::StepResult::Row => ids.push(stmt.row().unwrap().get::<i64>(0).unwrap()),
            other => panic!("expected RETURNING rows or Done, got {other:?}"),
        }
    }
}

fn prepare_yielding_insert_select(env: &SameConnectionMvcc) -> turso_core::Statement {
    prepare_yielding_insert_select_sql(env, "INSERT INTO rows SELECT id, v FROM src")
}

fn prepare_yielding_insert_select_sql(
    env: &SameConnectionMvcc,
    sql: &str,
) -> turso_core::Statement {
    prepare_yielding_statement(&env.conn, sql, CursorYieldPoint::NextStart, "INSERT SELECT")
}

/// Prepare a statement, force it to suspend at one cursor yield point, then
/// disable injection so later steps exercise normal resume/cleanup behavior.
fn prepare_yielding_statement(
    conn: &Arc<Connection>,
    sql: impl AsRef<str>,
    yield_point: CursorYieldPoint,
    context: &str,
) -> turso_core::Statement {
    conn.set_yield_injector(Some(FixedYieldInjector::new([yield_point.point()])));
    let mut stmt = conn.prepare(sql).unwrap();
    expect_injected_yield(&mut stmt, context);
    conn.set_yield_injector(None);
    stmt
}

fn prepare_yielding_update_all_rows(conn: &Arc<Connection>, value: &str) -> turso_core::Statement {
    prepare_yielding_statement(
        conn,
        format!("UPDATE rows SET v = '{value}'"),
        CursorYieldPoint::NextStart,
        "UPDATE all rows",
    )
}

fn prepare_wal_update_yielding_on_table_read(
    env: &SameConnectionWal,
    value: &str,
) -> turso_core::Statement {
    let root_page = scalar_i64(
        &env.conn,
        "SELECT rootpage FROM sqlite_schema WHERE type = 'table' AND name = 'rows'",
    );
    env.conn.get_pager().arm_spill_yield_on_read(root_page, 0);
    let mut stmt = env
        .conn
        .prepare(format!("UPDATE rows SET v = '{value}'"))
        .unwrap();
    expect_injected_yield(&mut stmt, "WAL UPDATE table read");
    stmt
}

#[test]
fn test_returning_owner_drop_does_not_commit_interrupted_drop_table() {
    let io = Arc::new(MemoryIO::new());
    let path = ":memory:returning-owner-interrupted-drop-table";
    let db = Database::open_file(io.clone(), path, Arc::new(SqliteDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
    conn.execute(
        "CREATE TABLE core(\
            id INTEGER PRIMARY KEY, \
            row_number INTEGER, \
            deletion_timestamp INTEGER\
        )",
    )
    .unwrap();
    conn.execute("CREATE TABLE other(id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    conn.execute(
        "CREATE UNIQUE INDEX core_active_row_number_index \
         ON core (row_number) WHERE deletion_timestamp IS NULL",
    )
    .unwrap();

    let before = get_rows(
        &conn,
        "SELECT type, name FROM sqlite_schema \
         WHERE tbl_name = 'core' ORDER BY rowid",
    );
    assert_eq!(before.len(), 2);
    assert_eq!(before[0][0].to_string(), "table");
    assert_eq!(before[0][1].to_string(), "core");
    assert_eq!(before[1][0].to_string(), "index");
    assert_eq!(before[1][1].to_string(), "core_active_row_number_index");

    let mut returning_owner = conn
        .prepare("INSERT INTO other VALUES (1) RETURNING id")
        .unwrap();
    match returning_owner.step().unwrap() {
        turso_core::StepResult::Row => {
            let row = returning_owner.row().unwrap();
            assert_eq!(row.get::<i64>(0).unwrap(), 1);
        }
        other => panic!("expected INSERT RETURNING to yield its row; got {other:?}"),
    }

    conn.set_yield_injector(Some(FixedYieldInjector::new([
        CursorYieldPoint::NextStart.point()
    ])));
    let mut drop_stmt = conn.prepare("DROP TABLE core").unwrap();
    expect_step_busy(&mut drop_stmt, "DROP TABLE while RETURNING is active");
    conn.set_yield_injector(None);

    drop(returning_owner);
    drop(drop_stmt);
    drop(conn);
    drop(db);

    let db = Database::open_file(io, path, Arc::new(SqliteDialect)).expect(
        "reopen should not fail; dropping a RETURNING owner must not commit another statement's interrupted DROP",
    );
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let after = get_rows(
        &conn,
        "SELECT type, name FROM sqlite_schema \
         WHERE tbl_name = 'core' ORDER BY rowid",
    );
    assert_eq!(after.len(), 2, "schema must not be half-dropped: {after:?}");
    assert_eq!(after[0][0].to_string(), "table");
    assert_eq!(after[0][1].to_string(), "core");
    assert_eq!(after[1][0].to_string(), "index");
    assert_eq!(after[1][1].to_string(), "core_active_row_number_index");
}

#[test]
fn test_interrupt_between_steps_rolls_back_returning_insert() {
    let io = Arc::new(MemoryIO::new());
    let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();

    let mut stmt = conn
        .prepare("INSERT INTO t VALUES (1) RETURNING id")
        .unwrap();
    assert_eq!(step_returning_id(&mut stmt), 1);
    stmt.interrupt();
    match stmt.step().unwrap() {
        turso_core::StepResult::Interrupt => {}
        other => panic!("expected the interrupted statement to stop; got {other:?}"),
    }
    drop(stmt);

    assert_eq!(scalar_i64(&conn, "SELECT count(*) FROM t"), 0);
}

/// An interrupt before the first step of a statement stops that step. The
/// next step runs the statement, which then makes its registers and cursor
/// slots, although its state is not `Init` any more.
#[test]
fn test_statement_interrupted_before_its_first_step_runs_at_the_next_step() {
    let io = Arc::new(MemoryIO::new());
    let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE t(a)").unwrap();
    conn.execute("INSERT INTO t VALUES (1), (2)").unwrap();

    let mut stmt = conn.prepare("SELECT a, a + 1 FROM t").unwrap();
    stmt.interrupt();
    match stmt.step().unwrap() {
        StepResult::Interrupt => {}
        other => panic!("expected the interrupted statement to stop; got {other:?}"),
    }
    let mut rows = Vec::new();
    stmt.run_with_row_callback(|row| {
        rows.push(
            row.get_values()
                .map(|value| value.as_int().expect("an integer column"))
                .collect::<Vec<_>>(),
        );
        Ok(())
    })
    .unwrap();
    assert_eq!(rows, vec![vec![1, 2], vec![2, 3]]);
}

#[test]
fn test_interrupt_while_mvcc_commit_waits_on_fsync_lets_commit_finish() -> anyhow::Result<()> {
    use crate::queued_io::{QueuedIo, QueuedIoOpKind};
    let io = Arc::new(QueuedIo::new());
    let db = Database::open_file(io.clone(), "mvcc-interrupt.db", Arc::new(SqliteDialect))?;
    let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
    conn.execute("PRAGMA journal_mode = 'mvcc'")?;
    conn.execute("CREATE TABLE t(x INTEGER)")?;
    let mut stmt = conn.prepare("INSERT INTO t VALUES (1)")?;
    let mut interrupted = false;
    loop {
        match stmt.step()? {
            StepResult::IO => {
                let event = io.step_one()?.expect("the statement waits on queued IO");
                if event.kind == QueuedIoOpKind::Sync && !interrupted {
                    stmt.interrupt();
                    interrupted = true;
                }
            }
            StepResult::Done => break,
            other => panic!("expected the started commit to finish; got {other:?}"),
        }
    }
    assert!(interrupted, "the commit never waited on an fsync");
    assert_eq!(scalar_i64(&conn, "SELECT count(*) FROM t"), 1);
    Ok(())
}

#[test]
fn test_drop_table_while_returning_active_is_table_locked() {
    let env = SameConnectionMvcc::new(":memory:drop-table-returning-active-locked");
    env.conn
        .execute("CREATE TABLE core(id INTEGER PRIMARY KEY)")
        .unwrap();
    env.conn
        .execute("CREATE TABLE other(id INTEGER PRIMARY KEY)")
        .unwrap();
    env.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let mut returning = env
        .conn
        .prepare("INSERT INTO other VALUES (1), (2) RETURNING id")
        .unwrap();
    assert_eq!(step_returning_id(&mut returning), 1);

    let mut dropper = env.conn.prepare("DROP TABLE core").unwrap();
    expect_step_busy(&mut dropper, "DROP TABLE while RETURNING is active");
    drop(dropper);

    assert_eq!(
        scalar_i64(
            &env.observer,
            "SELECT COUNT(*) FROM sqlite_schema WHERE type = 'table' AND name = 'core'"
        ),
        1,
        "failed DROP must leave the table schema intact"
    );
    assert_eq!(
        scalar_i64(&env.observer, "SELECT COUNT(*) FROM other"),
        0,
        "failed DROP must not commit the active RETURNING writer"
    );

    assert_eq!(step_returning_id(&mut returning), 2);
    finish_without_rows(&mut returning);
    assert_eq!(scalar_i64(&env.observer, "SELECT COUNT(*) FROM other"), 2);
}

#[test]
fn test_second_returning_writer_is_busy_and_first_can_commit_after_second_drop() {
    let env = SameConnectionMvcc::new(":memory:multi-returning-first-then-second");
    env.setup_rows_table();

    let mut first = prepare_insert_returning(&env.conn, 1, "one");
    assert_eq!(step_returning_id(&mut first), 1);
    let mut second = prepare_insert_returning(&env.conn, 2, "two");
    expect_step_busy(&mut second, "second RETURNING writer");

    assert_eq!(env.observer_ids(), Vec::<i64>::new());
    drop(second);
    drop(first);
    assert_eq!(env.observer_ids(), vec![1]);
}

#[test]
fn test_second_returning_writer_is_busy_and_first_can_commit_after_first_drop() {
    let env = SameConnectionMvcc::new(":memory:multi-returning-second-then-first");
    env.setup_rows_table();

    let mut first = prepare_insert_returning(&env.conn, 1, "one");
    assert_eq!(step_returning_id(&mut first), 1);
    let mut second = prepare_insert_returning(&env.conn, 2, "two");
    expect_step_busy(&mut second, "second RETURNING writer");

    drop(second);
    assert_eq!(env.observer_ids(), Vec::<i64>::new());
    drop(first);
    assert_eq!(env.observer_ids(), vec![1]);
}

#[test]
fn test_busy_second_returning_writer_does_not_block_first_reset_commit() {
    let env = SameConnectionMvcc::new(":memory:returning-reset-defers");
    env.setup_rows_table();

    let mut first = prepare_insert_returning(&env.conn, 1, "one");
    assert_eq!(step_returning_id(&mut first), 1);
    let mut second = prepare_insert_returning(&env.conn, 2, "two");
    expect_step_busy(&mut second, "second RETURNING writer");

    drop(second);
    first.reset().unwrap();
    assert_eq!(env.observer_ids(), vec![1]);
}

/// BEGIN IMMEDIATE uses the write transaction of the INSERT, as in SQLite.
#[test]
fn test_begin_immediate_joins_returning_writer() {
    run_in_wal_and_mvcc(|conn, observer| {
        let committed_ids = || ids_from_query(observer, "SELECT id FROM rows ORDER BY id");
        for (id, begin, reset) in [
            (1, "BEGIN IMMEDIATE", false),
            (3, "BEGIN IMMEDIATE", true),
            (5, "BEGIN EXCLUSIVE", false),
        ] {
            if id == 5 {
                conn.execute("CREATE TEMP TABLE scratch(x)").unwrap();
            }
            let visible = committed_ids();
            let mut returning = conn
                .prepare(format!(
                    "INSERT INTO rows VALUES ({id}, 'a'), ({id} + 1, 'b') RETURNING id"
                ))
                .unwrap();
            assert_eq!(step_returning_id(&mut returning), id);
            conn.execute(begin).unwrap();
            assert!(!conn.get_auto_commit());
            assert!(matches!(
                conn.execute(begin),
                Err(LimboError::TransactionAlreadyActive)
            ));
            expect_busy(conn.execute("COMMIT"), "COMMIT while RETURNING is active");
            if reset {
                returning.reset().unwrap();
            } else {
                assert_eq!(step_returning_id(&mut returning), id + 1);
                finish_without_rows(&mut returning);
            }
            assert_eq!(
                committed_ids(),
                visible,
                "the INSERT must not commit the transaction of {begin}"
            );
            conn.execute("COMMIT").unwrap();
            assert_eq!(committed_ids(), (1..=id + 1).collect::<Vec<_>>());
        }
    });
}

/// BEGIN IMMEDIATE locks the main database for an INSERT that writes only to
/// the temp database.
#[test]
fn test_begin_immediate_joins_temp_writer() {
    run_in_wal_and_mvcc(|conn, observer| {
        conn.execute("CREATE TEMP TABLE scratch(x)").unwrap();
        let mut returning = conn
            .prepare("INSERT INTO scratch VALUES (1), (2) RETURNING x")
            .unwrap();
        assert_eq!(step_returning_id(&mut returning), 1);
        conn.execute("BEGIN IMMEDIATE").unwrap();
        assert_eq!(step_returning_id(&mut returning), 2);
        finish_without_rows(&mut returning);
        conn.execute("INSERT INTO rows VALUES (1, 'a')").unwrap();
        assert!(ids_from_query(observer, "SELECT id FROM rows").is_empty());
        let result = observer.execute("INSERT INTO rows VALUES (2, 'b')");
        assert!(matches!(result, Err(LimboError::Busy)), "got {result:?}");
        conn.execute("COMMIT").unwrap();
        assert_eq!(ids_from_query(observer, "SELECT id FROM rows"), [1]);
        assert_eq!(ids_from_query(conn, "SELECT x FROM scratch"), [1, 2]);
    });
}

/// With change data capture, COMMIT adds its own record to the CDC table. A
/// COMMIT that a write statement refused must not add the record when it steps
/// again after its transaction has ended.
#[test]
fn test_refused_cdc_commit_steps_again() {
    run_in_wal_and_mvcc(|conn, observer| {
        // Each transaction here inserts one row.
        let assert_one_record_per_commit = || {
            assert_eq!(
                scalar_i64(
                    observer,
                    "SELECT count(*) FROM turso_cdc WHERE change_type = 2"
                ),
                scalar_i64(observer, "SELECT count(*) FROM rows")
            );
        };
        let expect_no_transaction = |commit: &mut turso_core::Statement| {
            let result = commit.step();
            assert!(
                matches!(result, Err(LimboError::NoActiveTransaction { .. })),
                "got {result:?}"
            );
        };
        conn.execute("PRAGMA capture_data_changes_conn('full')")
            .unwrap();
        let start_insert = |id: i64| {
            let mut insert = conn
                .prepare(format!("INSERT INTO rows VALUES ({id}, 'a') RETURNING id"))
                .unwrap();
            assert_eq!(step_returning_id(&mut insert), id);
            insert
        };
        let start_select = || {
            let mut select = conn
                .prepare("SELECT value FROM generate_series(1, 2)")
                .unwrap();
            assert_eq!(step_returning_id(&mut select), 1);
            select
        };
        let finish_select = |mut select: turso_core::Statement| {
            assert_eq!(step_returning_id(&mut select), 2);
            finish_without_rows(&mut select);
        };

        // No explicit transaction is open.
        for (id, drop_insert) in [(1, false), (2, true)] {
            let mut insert = start_insert(id);
            let select = start_select();
            let mut commit = conn.prepare("COMMIT").unwrap();
            expect_no_transaction(&mut commit);
            if !drop_insert {
                finish_without_rows(&mut insert);
            }
            drop(insert);
            expect_no_transaction(&mut commit);
            finish_select(select);
            assert_one_record_per_commit();
        }

        // The transaction ends before the refused COMMIT steps again.
        for (id, end) in [(3, "COMMIT"), (4, "ROLLBACK")] {
            conn.execute("BEGIN").unwrap();
            let mut insert = start_insert(id);
            let mut commit = conn.prepare("COMMIT").unwrap();
            expect_busy(commit.step().map(drop), "COMMIT while RETURNING is active");
            finish_without_rows(&mut insert);
            conn.execute(end).unwrap();
            let select = start_select();
            expect_no_transaction(&mut commit);
            finish_select(select);
            assert_one_record_per_commit();
        }

        // The transaction is still open, so the refused COMMIT ends it.
        conn.execute("BEGIN").unwrap();
        let mut insert = start_insert(5);
        let mut commit = conn.prepare("COMMIT").unwrap();
        expect_busy(commit.step().map(drop), "COMMIT while RETURNING is active");
        finish_without_rows(&mut insert);
        finish_without_rows(&mut commit);
        assert!(conn.get_auto_commit());
        assert_one_record_per_commit();

        // The first change of the transaction is captured after the refusal: a
        // write to a temp table is not captured.
        conn.execute("CREATE TEMP TABLE scratch(x)").unwrap();
        conn.execute("BEGIN").unwrap();
        let mut insert = conn
            .prepare("INSERT INTO scratch VALUES (1) RETURNING x")
            .unwrap();
        assert_eq!(step_returning_id(&mut insert), 1);
        let mut commit = conn.prepare("COMMIT").unwrap();
        expect_busy(commit.step().map(drop), "COMMIT while RETURNING is active");
        finish_without_rows(&mut insert);
        conn.execute("INSERT INTO rows VALUES (6, 'a')").unwrap();
        finish_without_rows(&mut commit);
        assert_one_record_per_commit();
        assert_eq!(
            scalar_i64(
                observer,
                "SELECT count(*) FROM rows WHERE id IN (1, 3, 5, 6)"
            ),
            4
        );
    });
}

/// A stale statement in a transaction must still run when another connection
/// published a newer schema after the transaction took its snapshot.
#[test]
fn test_mvcc_stale_statement_reprepares_against_the_schema_of_its_transaction() {
    let env = SameConnectionMvcc::new(":memory:mvcc-reprepare-older-snapshot");
    env.setup_rows_table();
    let mut stale = env.conn.prepare("SELECT count(*) FROM rows").unwrap();
    env.conn.execute("CREATE TABLE t1(x)").unwrap();
    env.conn.execute("BEGIN").unwrap();
    assert_eq!(scalar_i64(&env.conn, "SELECT count(*) FROM rows"), 0);
    env.observer.execute("CREATE TABLE t2(x)").unwrap();
    env.observer
        .execute("INSERT INTO rows VALUES (1, 'a')")
        .unwrap();

    assert_eq!(step_returning_id(&mut stale), 0);
    finish_without_rows(&mut stale);
    env.conn.execute("COMMIT").unwrap();
    assert_eq!(scalar_i64(&env.conn, "SELECT count(*) FROM rows"), 1);
    env.conn.execute("INSERT INTO t2 VALUES (1)").unwrap();
}

/// BEGIN takes over the transaction of a SELECT that is still open. The SELECT
/// must not end it.
#[test]
fn test_begin_keeps_its_transaction_when_an_earlier_select_ends() {
    run_in_wal_and_mvcc(|conn, observer| {
        let committed_ids = || ids_from_query(observer, "SELECT id FROM rows ORDER BY id");
        conn.execute("INSERT INTO rows VALUES (1, 'a'), (2, 'b')")
            .unwrap();
        let mut committed = vec![1, 2];
        for (id, begin, drop_select) in [
            (3, "BEGIN", true),
            (4, "BEGIN", false),
            (5, "BEGIN IMMEDIATE", true),
            (6, "BEGIN IMMEDIATE", false),
            (7, "SAVEPOINT s", true),
            (8, "SAVEPOINT s", false),
        ] {
            let mut select = conn.prepare("SELECT id FROM rows ORDER BY id").unwrap();
            assert_eq!(step_returning_id(&mut select), 1);
            conn.execute(begin).unwrap();
            conn.execute(format!("INSERT INTO rows VALUES ({id}, 'c')"))
                .unwrap();
            if drop_select {
                drop(select);
            } else {
                select.reset().unwrap();
            }
            assert!(!conn.get_auto_commit(), "{begin}, drop: {drop_select}");
            assert_eq!(committed_ids(), committed);
            conn.execute("COMMIT").unwrap();
            committed.push(id);
            assert_eq!(committed_ids(), committed);
            // The connection holds no lock.
            observer
                .execute("UPDATE rows SET v = 'd' WHERE id = 1")
                .unwrap();
        }
    });
}

/// A statement that is prepared again must not end the transaction in which
/// another statement of its connection writes.
#[test]
fn test_stale_statement_keeps_rows_of_active_writer() {
    run_in_wal_and_mvcc(|conn, observer| {
        let committed_ids = || ids_from_query(observer, "SELECT id FROM rows ORDER BY id");
        let mut committed = Vec::new();
        for (id, stale_sql, end) in [
            (1, "BEGIN IMMEDIATE", "COMMIT"),
            (3, "BEGIN IMMEDIATE", "ROLLBACK"),
            (5, "SELECT count(*) FROM rows", ""),
        ] {
            let mut stale = conn.prepare(stale_sql).unwrap();
            conn.execute(format!("CREATE TABLE changes_schema_{id}(x)"))
                .unwrap();
            let mut returning = conn
                .prepare(format!(
                    "INSERT INTO rows VALUES ({id}, 'a'), ({id} + 1, 'b') RETURNING id"
                ))
                .unwrap();
            assert_eq!(step_returning_id(&mut returning), id);
            if end.is_empty() {
                assert_eq!(step_returning_id(&mut stale), committed.len() as i64 + 2);
            }
            finish_without_rows(&mut stale);
            assert_eq!(
                committed_ids(),
                committed,
                "{stale_sql} must not commit the rows of the INSERT"
            );
            assert_eq!(step_returning_id(&mut returning), id + 1);
            finish_without_rows(&mut returning);
            if !end.is_empty() {
                conn.execute(end).unwrap();
            }
            if end != "ROLLBACK" {
                committed.extend([id, id + 1]);
            }
            assert_eq!(committed_ids(), committed, "after {stale_sql} {end}");
        }
    });
}

/// Runs the test body in WAL mode and in MVCC mode, each time on a new database
/// with an empty `rows` table.
fn run_in_wal_and_mvcc(body: fn(&Arc<Connection>, &Arc<Connection>)) {
    let wal = SameConnectionWal::new(":memory:wal");
    wal.setup_rows_table();
    body(&wal.conn, &wal.observer);
    let mvcc = SameConnectionMvcc::new(":memory:mvcc");
    mvcc.setup_rows_table();
    body(&mvcc.conn, &mvcc.observer);
}

/// The transaction of a finished MVCC writer stays open while a sibling reads.
#[test]
fn test_mvcc_stale_statement_keeps_rows_of_finished_writer() {
    let env = SameConnectionMvcc::new(":memory:mvcc-stale-statement-finished-writer");
    env.setup_rows_table();
    env.conn
        .execute("INSERT INTO rows VALUES (1, 'a'), (2, 'b')")
        .unwrap();
    let mut stale = env.conn.prepare("SELECT count(*) FROM rows").unwrap();
    env.conn.execute("CREATE TABLE changes_schema(x)").unwrap();
    let mut reader = env.conn.prepare("SELECT id FROM rows ORDER BY id").unwrap();
    assert_eq!(step_returning_id(&mut reader), 1);
    env.conn
        .execute("INSERT INTO rows VALUES (3, 'c')")
        .unwrap();

    assert_eq!(step_returning_id(&mut stale), 3);
    finish_without_rows(&mut stale);
    drain_returning_ids(&mut reader);
    assert_eq!(env.observer_ids(), vec![1, 2, 3]);
}

/// The stale statement must run in the snapshot that the reader uses, also
/// when the shared schema is newer than that snapshot.
#[test]
fn test_mvcc_stale_statement_runs_in_the_snapshot_of_a_sibling_reader() {
    let env = SameConnectionMvcc::new(":memory:mvcc-stale-statement-sibling-reader");
    env.setup_rows_table();
    env.conn
        .execute("INSERT INTO rows VALUES (1, 'a'), (2, 'b')")
        .unwrap();
    let mut stale = env.conn.prepare("SELECT count(*) FROM rows").unwrap();
    env.conn.execute("CREATE TABLE t1(x)").unwrap();
    let mut reader = env.conn.prepare("SELECT id FROM rows ORDER BY id").unwrap();
    assert_eq!(step_returning_id(&mut reader), 1);
    env.observer.execute("CREATE TABLE t2(x)").unwrap();
    env.observer
        .execute("INSERT INTO rows VALUES (3, 'c')")
        .unwrap();

    assert_eq!(step_returning_id(&mut stale), 2);
    finish_without_rows(&mut stale);
    assert_eq!(drain_returning_ids(&mut reader), vec![2]);
    assert_eq!(scalar_i64(&env.conn, "SELECT count(*) FROM rows"), 3);
}

/// Another connection changes the schema of an attached database, and the
/// stale statement reads or writes that database.
#[test]
fn test_wal_stale_attached_statement_keeps_transaction_of_sibling() {
    let dir = tempfile::TempDir::new().unwrap();
    let db = Database::open_file_with_flags(
        Arc::new(turso_core::PlatformIO::new().unwrap()),
        dir.path().join("main.db").to_str().unwrap(),
        OpenFlags::default(),
        DatabaseOpts::new().with_attach(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let aux = dir.path().join("aux.db");
    let [conn, observer] = [(); 2].map(|()| {
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        drive_attach(&conn, aux.to_str().unwrap(), "aux");
        conn
    });
    conn.execute("CREATE TABLE rows(id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("CREATE TABLE aux.a(x)").unwrap();

    let mut stale = conn.prepare("SELECT count(*) FROM aux.a").unwrap();
    observer.execute("CREATE TABLE aux.b(x)").unwrap();
    let mut returning = conn
        .prepare("INSERT INTO rows VALUES (1), (2) RETURNING id")
        .unwrap();
    assert_eq!(step_returning_id(&mut returning), 1);
    assert_eq!(step_returning_id(&mut stale), 0);
    finish_without_rows(&mut stale);
    assert_eq!(drain_returning_ids(&mut returning), vec![2]);
    assert_eq!(ids_from_query(&observer, "SELECT id FROM rows"), vec![1, 2]);

    // A write that cannot be prepared again releases its locks at once.
    let mut stale = conn.prepare("INSERT INTO aux.b VALUES (1)").unwrap();
    observer.execute("DROP TABLE aux.b").unwrap();
    let mut reader = conn.prepare("SELECT id FROM rows ORDER BY id").unwrap();
    assert_eq!(step_returning_id(&mut reader), 1);
    assert!(stale.step().is_err());
    observer.execute("INSERT INTO aux.a VALUES (1)").unwrap();
    observer.execute("INSERT INTO rows VALUES (3)").unwrap();
    assert_eq!(drain_returning_ids(&mut reader), vec![2]);
}

/// A stale write that cannot be prepared again releases the write lock, and
/// the reader that shares its transaction keeps its snapshot.
#[test]
fn test_wal_failed_stale_writer_releases_the_write_lock() {
    let env = SameConnectionWal::new(":memory:wal-failed-stale-writer");
    env.setup_rows_table();
    env.conn
        .execute("INSERT INTO rows VALUES (1, 'a'), (2, 'b')")
        .unwrap();
    env.conn.execute("CREATE TABLE gone(x)").unwrap();
    let mut stale = env.conn.prepare("INSERT INTO gone VALUES (1)").unwrap();
    env.conn.execute("DROP TABLE gone").unwrap();
    let mut reader = env.conn.prepare("SELECT id FROM rows ORDER BY id").unwrap();
    assert_eq!(step_returning_id(&mut reader), 1);

    assert!(matches!(stale.step(), Err(LimboError::UndefinedTable(_))));
    env.observer
        .execute("INSERT INTO rows VALUES (3, 'c')")
        .unwrap();
    assert_eq!(drain_returning_ids(&mut reader), vec![2]);
    env.conn
        .execute("INSERT INTO rows VALUES (4, 'd')")
        .unwrap();
    let ids = ids_from_query(&env.observer, "SELECT id FROM rows ORDER BY id");
    assert_eq!(ids, vec![1, 2, 3, 4]);
}

/// The COMMIT is refused before it writes its record of the captured changes.
#[test]
fn test_cdc_commit_writes_nothing_while_returning_writer_is_active() {
    let env = SameConnectionWal::new(":memory:cdc-commit-returning-writer");
    env.setup_rows_table();
    env.conn
        .execute("PRAGMA capture_data_changes_conn('full')")
        .unwrap();
    env.conn.execute("BEGIN").unwrap();
    let mut returning = env
        .conn
        .prepare("INSERT INTO rows VALUES (1, 'a'), (2, 'b') RETURNING id")
        .unwrap();
    assert_eq!(step_returning_id(&mut returning), 1);
    expect_busy(
        env.conn.execute("COMMIT"),
        "COMMIT while RETURNING is active",
    );
    assert_eq!(step_returning_id(&mut returning), 2);
    finish_without_rows(&mut returning);
    env.conn.execute("COMMIT").unwrap();
    assert_eq!(
        scalar_i64(
            &env.conn,
            "SELECT count(*) FROM turso_cdc WHERE change_type = 2"
        ),
        1
    );
}

#[test]
fn test_plain_insert_done_does_not_commit_while_returning_writer_active() {
    let env = SameConnectionMvcc::new(":memory:plain-insert-waits-for-returning");
    env.setup_rows_table();

    let mut returning = prepare_insert_returning(&env.conn, 1, "one");
    assert_eq!(step_returning_id(&mut returning), 1);
    expect_busy(
        env.conn.execute("INSERT INTO rows VALUES (2, 'plain-two')"),
        "plain INSERT while RETURNING is active",
    );

    assert_eq!(
        env.observer_ids(),
        Vec::<i64>::new(),
        "completed plain INSERT must not commit the shared tx while RETURNING is active"
    );
    drop(returning);
    assert_eq!(env.observer_ids(), vec![1]);
}

#[test]
fn test_same_connection_select_does_not_commit_active_returning_writer() {
    let env = SameConnectionMvcc::new(":memory:select-does-not-commit-returning");
    env.setup_rows_table();

    let mut returning = prepare_insert_returning(&env.conn, 1, "one");
    assert_eq!(step_returning_id(&mut returning), 1);

    assert_eq!(
        scalar_i64(&env.conn, "SELECT COUNT(*) FROM rows"),
        1,
        "the owning connection sees its uncommitted write"
    );
    assert_eq!(
        env.observer_count(),
        0,
        "a read statement must not finalize the active implicit write tx"
    );
    drop(returning);
    assert_eq!(env.observer_ids(), vec![1]);
}

#[test]
fn test_suspended_read_does_not_finish_joined_returning_writer() {
    let env = SameConnectionMvcc::new(":memory:suspended-read-joined-writer");
    env.setup_rows_table();
    env.conn
        .execute("INSERT INTO rows VALUES (10, 'existing')")
        .unwrap();
    env.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let mut reader = env.conn.prepare("SELECT id FROM rows ORDER BY id").unwrap();
    assert_eq!(step_returning_id(&mut reader), 10);
    let mut returning = prepare_insert_returning(&env.conn, 1, "one");
    assert_eq!(step_returning_id(&mut returning), 1);

    drop(reader);
    assert_eq!(
        env.observer_ids(),
        vec![10],
        "dropping the read that opened the transaction must not finish the joined writer"
    );
    drop(returning);
    assert_eq!(env.observer_ids(), vec![1, 10]);
}

#[test]
fn test_completed_writer_waits_for_sibling_mvcc_reader_to_commit() {
    let env = SameConnectionMvcc::new(":memory:completed-writer-waits-for-reader");
    env.setup_rows_table();
    env.conn
        .execute("INSERT INTO rows VALUES (10, 'existing')")
        .unwrap();
    env.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let mut reader = env.conn.prepare("SELECT id FROM rows ORDER BY id").unwrap();
    assert_eq!(step_returning_id(&mut reader), 10);

    let mut returning = prepare_insert_returning(&env.conn, 1, "one");
    assert_eq!(step_returning_id(&mut returning), 1);
    finish_without_rows(&mut returning);
    drop(returning);

    assert_eq!(
        env.observer_ids(),
        vec![10],
        "completed writer must not commit while the reader still holds the shared MVCC transaction"
    );

    finish_without_rows(&mut reader);
    assert_eq!(
        env.observer_ids(),
        vec![1, 10],
        "the last sibling statement should commit the completed writer's changes"
    );
}

#[test]
fn test_suspended_read_does_not_finish_sibling_read_transaction() {
    let env = SameConnectionMvcc::new(":memory:suspended-read-sibling-read");
    env.setup_rows_table();
    env.conn
        .execute("INSERT INTO rows VALUES (10, 'ten'), (20, 'twenty')")
        .unwrap();
    env.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let mut first = env.conn.prepare("SELECT id FROM rows ORDER BY id").unwrap();
    assert_eq!(step_returning_id(&mut first), 10);
    let mut second = env.conn.prepare("SELECT id FROM rows ORDER BY id").unwrap();
    assert_eq!(step_returning_id(&mut second), 10);

    drop(first);
    assert_eq!(
        step_returning_id(&mut second),
        20,
        "dropping one read must not close the transaction under a sibling read"
    );
    finish_without_rows(&mut second);
    assert_eq!(env.conn.get_mv_tx(), None);
    assert_eq!(
        env.conn.get_tx_state(),
        turso_core::connection::TransactionState::None
    );
}

#[test]
fn test_wal_returning_writer_can_commit_while_sibling_reader_is_active() {
    let env = SameConnectionWal::new(":memory:wal-reader-active-writer-commit");
    env.setup_rows_table();
    env.conn
        .execute("INSERT INTO rows VALUES (10, 'ten')")
        .unwrap();
    env.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let mut reader = env.conn.prepare("SELECT id FROM rows ORDER BY id").unwrap();
    assert_eq!(step_returning_id(&mut reader), 10);

    let mut returning = prepare_insert_returning(&env.conn, 1, "one");
    assert_eq!(step_returning_id(&mut returning), 1);
    finish_without_rows(&mut returning);

    assert_eq!(
        ids_from_query(&env.observer, "SELECT id FROM rows ORDER BY id"),
        vec![1, 10],
        "WAL mode follows SQLite's only-active-writer rule: the writer can commit while a reader is still active"
    );
    finish_without_rows(&mut reader);
}

#[test]
fn test_wal_begin_immediate_does_not_count_as_active_writer() {
    let env = SameConnectionWal::new(":memory:wal-begin-immediate-not-active-writer");
    env.setup_rows_table();

    let mut begin = env.conn.prepare("BEGIN IMMEDIATE").unwrap();
    finish_without_rows(&mut begin);

    let mut insert = env
        .conn
        .prepare("INSERT INTO rows VALUES (1, 'one')")
        .unwrap();
    finish_without_rows(&mut insert);
    assert_eq!(
        scalar_i64(&env.observer, "SELECT COUNT(*) FROM rows"),
        0,
        "BEGIN IMMEDIATE opens the transaction, but the INSERT is still uncommitted"
    );

    env.conn.execute("COMMIT").unwrap();
    assert_eq!(
        ids_from_query(&env.observer, "SELECT id FROM rows ORDER BY id"),
        vec![1]
    );
}

#[test]
fn test_wal_dropping_reader_does_not_rollback_active_returning_writer() {
    let env = SameConnectionWal::new(":memory:wal-drop-reader-active-writer");
    env.setup_rows_table();
    env.conn
        .execute("INSERT INTO rows VALUES (10, 'ten')")
        .unwrap();
    env.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let mut reader = env.conn.prepare("SELECT id FROM rows ORDER BY id").unwrap();
    assert_eq!(step_returning_id(&mut reader), 10);
    let mut returning = prepare_insert_returning(&env.conn, 1, "one");
    assert_eq!(step_returning_id(&mut returning), 1);

    drop(reader);
    assert_eq!(
        ids_from_query(&env.observer, "SELECT id FROM rows ORDER BY id"),
        vec![10],
        "dropping the reader must not commit the active writer"
    );

    finish_without_rows(&mut returning);
    assert_eq!(
        ids_from_query(&env.observer, "SELECT id FROM rows ORDER BY id"),
        vec![1, 10]
    );
}

#[test]
fn test_wal_dropping_one_reader_does_not_close_sibling_reader_transaction() {
    let env = SameConnectionWal::new(":memory:wal-sibling-readers");
    env.setup_rows_table();
    env.conn
        .execute("INSERT INTO rows VALUES (10, 'ten'), (20, 'twenty')")
        .unwrap();
    env.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let mut first = env.conn.prepare("SELECT id FROM rows ORDER BY id").unwrap();
    assert_eq!(step_returning_id(&mut first), 10);
    let mut second = env.conn.prepare("SELECT id FROM rows ORDER BY id").unwrap();
    assert_eq!(step_returning_id(&mut second), 10);

    drop(first);
    assert_eq!(
        step_returning_id(&mut second),
        20,
        "dropping one reader must not close the transaction under a sibling reader"
    );
    finish_without_rows(&mut second);
}

#[test]
fn test_wal_dropping_one_attached_reader_keeps_sibling_reader_locked() {
    let io = Arc::new(MemoryIO::new());
    let db = Database::open_file_with_flags(
        io,
        ":memory:wal-attached-sibling-readers",
        OpenFlags::default(),
        DatabaseOpts::new().with_attach(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    drive_attach(&conn, ":memory:wal-attached-sibling-readers-aux", "aux");
    conn.execute("CREATE TABLE aux.rows(id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("INSERT INTO aux.rows VALUES (10), (20)")
        .unwrap();

    let mut first = conn.prepare("SELECT id FROM aux.rows ORDER BY id").unwrap();
    assert_eq!(step_returning_id(&mut first), 10);
    let mut second = conn.prepare("SELECT id FROM aux.rows ORDER BY id").unwrap();
    assert_eq!(step_returning_id(&mut second), 10);

    drop(first);
    let detach_err = conn
        .execute("DETACH aux")
        .expect_err("the sibling reader must keep the attached database locked");
    assert!(
        matches!(detach_err, LimboError::InvalidArgument(ref message) if message == "database aux is locked"),
        "expected attached database lock error, got {detach_err:?}"
    );
    assert_eq!(
        step_returning_id(&mut second),
        20,
        "dropping one attached reader must not close the transaction under its sibling"
    );
    finish_without_rows(&mut second);
    conn.execute("DETACH aux").unwrap();
}

#[test]
fn review_attached_writer_success_is_not_lost_when_sibling_dropped() {
    let io = Arc::new(MemoryIO::new());
    let db = Database::open_file_with_flags(
        io,
        ":memory:review-attached-writer-main",
        OpenFlags::default(),
        DatabaseOpts::new().with_attach(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let aux = ":memory:review-attached-writer-aux";
    drive_attach(&conn, aux, "aux");
    conn.execute("CREATE TABLE rows(id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("INSERT INTO rows VALUES (1), (2)").unwrap();
    conn.execute("CREATE TABLE aux.rows(id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("INSERT INTO aux.rows VALUES (10)").unwrap();

    let mut reader = conn.prepare("SELECT id FROM rows ORDER BY id").unwrap();
    assert_eq!(step_returning_id(&mut reader), 1);
    conn.execute("UPDATE aux.rows SET id = 11").unwrap();
    drop(reader);

    assert_eq!(ids_from_query(&conn, "SELECT id FROM aux.rows"), vec![11]);
}

#[test]
fn review_transactionless_last_sibling_closes_attached_txn() {
    let io = Arc::new(MemoryIO::new());
    let db = Database::open_file_with_flags(
        io,
        ":memory:review-attached-transactionless-main",
        OpenFlags::default(),
        DatabaseOpts::new().with_attach(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let aux = ":memory:review-attached-transactionless-aux";
    drive_attach(&conn, aux, "aux");
    conn.execute("CREATE TABLE aux.rows(id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("INSERT INTO aux.rows VALUES (10), (20)")
        .unwrap();

    let mut literal = conn.prepare("SELECT 1").unwrap();
    assert_eq!(step_returning_id(&mut literal), 1);
    let mut attached = conn.prepare("SELECT id FROM aux.rows ORDER BY id").unwrap();
    assert_eq!(step_returning_id(&mut attached), 10);
    assert_eq!(drain_returning_ids(&mut attached), vec![20]);
    finish_without_rows(&mut literal);

    conn.execute("DETACH aux").unwrap();
}

#[test]
fn test_insert_select_is_busy_while_returning_writer_is_active() {
    let env = SameConnectionMvcc::new(":memory:suspended-insert-select-resume");
    env.setup_rows_and_source_tables();

    let mut returning = prepare_insert_returning(&env.conn, 1, "one");
    assert_eq!(step_returning_id(&mut returning), 1);
    let mut insert_select = env
        .conn
        .prepare("INSERT INTO rows SELECT id, v FROM src")
        .unwrap();
    expect_step_busy(
        &mut insert_select,
        "INSERT SELECT while RETURNING is active",
    );

    drop(insert_select);
    drop(returning);
    assert_eq!(env.observer_ids(), vec![1]);
}

#[test]
fn test_rejected_insert_select_does_not_roll_back_active_returning_writer() {
    let env = SameConnectionMvcc::new(":memory:suspended-insert-select-abandon");
    env.setup_rows_and_source_tables();

    let mut returning = prepare_insert_returning(&env.conn, 1, "one");
    assert_eq!(step_returning_id(&mut returning), 1);
    let mut insert_select = env
        .conn
        .prepare("INSERT INTO rows SELECT id, v FROM src")
        .unwrap();
    expect_step_busy(
        &mut insert_select,
        "INSERT SELECT while RETURNING is active",
    );

    drop(insert_select);
    drop(returning);
    assert_eq!(
        env.observer_ids(),
        vec![1],
        "rejected sibling writer must not roll back the active RETURNING writer"
    );
}

#[test]
fn test_first_writer_without_statement_savepoint_abandon_rolls_back_joined_writer() {
    let env = SameConnectionMvcc::new(":memory:first-writer-without-savepoint-abandon");
    env.setup_rows_and_source_tables();

    let insert_select = prepare_yielding_insert_select(&env);
    let mut returning = prepare_insert_returning(&env.conn, 1, "one");
    expect_step_busy(
        &mut returning,
        "RETURNING writer while INSERT SELECT is active",
    );

    drop(insert_select);
    drop(returning);

    assert_eq!(
        env.observer_ids(),
        Vec::<i64>::new(),
        "abandoning a non-final writer without a local rollback boundary must roll back the shared tx"
    );
}

#[test]
fn test_first_writer_without_statement_savepoint_resume_last_commits_joined_writer() {
    let env = SameConnectionMvcc::new(":memory:first-writer-without-savepoint-resume");
    env.setup_rows_and_source_tables();

    let mut insert_select = prepare_yielding_insert_select(&env);
    let mut returning = prepare_insert_returning(&env.conn, 1, "one");
    expect_step_busy(
        &mut returning,
        "RETURNING writer while INSERT SELECT is active",
    );

    drop(returning);
    finish_without_rows(&mut insert_select);

    assert_eq!(env.observer_ids(), vec![2]);
}

#[test]
fn test_first_writer_without_statement_savepoint_error_rolls_back_joined_writer() {
    let env = SameConnectionMvcc::new(":memory:first-writer-without-savepoint-error");
    env.setup_rows_table();
    env.conn
        .execute("CREATE TABLE src(id INTEGER, v TEXT)")
        .unwrap();
    env.conn
        .execute("INSERT INTO rows VALUES (1, 'existing')")
        .unwrap();
    env.conn
        .execute("INSERT INTO src VALUES (2, 'src-two'), (1, 'duplicate')")
        .unwrap();
    env.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let mut insert_select =
        prepare_yielding_insert_select_sql(&env, "INSERT INTO rows SELECT id, v FROM src");
    let mut returning = prepare_insert_returning(&env.conn, 3, "joined");
    expect_step_busy(
        &mut returning,
        "RETURNING writer while INSERT SELECT is active",
    );

    let err = insert_select
        .step()
        .expect_err("resumed INSERT SELECT should hit duplicate primary key");
    assert!(
        matches!(err, LimboError::Constraint(_)),
        "expected duplicate-key constraint error, got {err:?}"
    );
    drop(insert_select);
    drop(returning);

    assert_eq!(
        env.observer_ids(),
        vec![1],
        "an error from a writer without a local rollback boundary must roll back the whole shared tx"
    );
}

#[test]
fn test_attached_only_returning_writer_defers_shared_auto_txn_commit() {
    let main_dir = tempfile::TempDir::new().unwrap();
    let main_path = main_dir.path().join("main.db");
    let db = open_mvcc_database_with_opts(
        main_path.to_str().unwrap(),
        DatabaseOpts::new().with_attach(true),
    );
    let aux_dir = tempfile::TempDir::new().unwrap();
    let aux_path = aux_dir.path().join("aux.db");
    let aux_path = aux_path.to_str().unwrap();

    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    drive_attach(&conn, aux_path, "aux");
    conn.execute("CREATE TABLE aux.rows(id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();

    let observer = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    drive_attach(&observer, aux_path, "aux");

    let mut returning = conn
        .prepare("INSERT INTO aux.rows VALUES (1, 'one'), (2, 'two') RETURNING id")
        .unwrap();
    assert_eq!(step_returning_id(&mut returning), 1);

    expect_busy(
        conn.execute("INSERT INTO aux.rows VALUES (3, 'plain')"),
        "attached INSERT while attached RETURNING is active",
    );
    assert_eq!(
        ids_from_query(&observer, "SELECT id FROM aux.rows ORDER BY id"),
        Vec::<i64>::new(),
        "rejected attached writer must not commit the active RETURNING writer"
    );

    assert_eq!(drain_returning_ids(&mut returning), vec![2]);
    assert_eq!(
        ids_from_query(&observer, "SELECT id FROM aux.rows ORDER BY id"),
        vec![1, 2]
    );
}

#[test]
fn test_mvcc_explicit_tx_unfinished_writer_poisons_transaction() {
    let env = SameConnectionMvcc::new(":memory:explicit-unfinished-writer-poison");
    env.setup_rows_table();
    env.conn
        .execute("INSERT INTO rows VALUES (10, 'ten'), (20, 'twenty')")
        .unwrap();
    env.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    env.conn.execute("BEGIN").unwrap();

    let older = prepare_yielding_update_all_rows(&env.conn, "older");
    let mut newer = env
        .conn
        .prepare("UPDATE rows SET v = 'newer' RETURNING id")
        .unwrap();
    expect_step_busy(&mut newer, "second UPDATE writer in explicit transaction");

    drop(newer);
    drop(older);
    expect_unfinished_write_commit_error(env.conn.execute("COMMIT"));

    assert_eq!(
        ids_from_query(&env.observer, "SELECT id FROM rows ORDER BY id"),
        vec![10, 20]
    );
    assert_eq!(env.observer_value_for_id(10), "ten");
    assert_eq!(env.observer_value_for_id(20), "twenty");

    env.conn
        .execute("INSERT INTO rows VALUES (30, 'thirty')")
        .unwrap();
    assert_eq!(
        ids_from_query(&env.observer, "SELECT id FROM rows ORDER BY id"),
        vec![10, 20, 30]
    );
}

#[test]
fn test_wal_explicit_tx_unfinished_writer_poisons_transaction() {
    let env = SameConnectionWal::new(":memory:wal-explicit-unfinished-writer-poison");
    env.setup_rows_table();
    env.conn
        .execute("INSERT INTO rows VALUES (10, 'ten'), (20, 'twenty')")
        .unwrap();
    env.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    env.conn.execute("BEGIN").unwrap();

    let writer = prepare_wal_update_yielding_on_table_read(&env, "partial");
    drop(writer);
    expect_unfinished_write_commit_error(env.conn.execute("COMMIT"));

    assert_eq!(
        ids_from_query(&env.observer, "SELECT id FROM rows ORDER BY id"),
        vec![10, 20]
    );
    assert_eq!(
        scalar_text(&env.observer, "SELECT v FROM rows WHERE id = 10"),
        "ten"
    );
    assert_eq!(
        scalar_text(&env.observer, "SELECT v FROM rows WHERE id = 20"),
        "twenty"
    );
}

#[test]
fn test_explicit_tx_rollback_clears_unfinished_writer_poison() {
    let env = SameConnectionMvcc::new(":memory:explicit-unfinished-writer-rollback-clear");
    env.setup_rows_table();
    env.conn
        .execute("INSERT INTO rows VALUES (10, 'ten'), (20, 'twenty')")
        .unwrap();
    env.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    env.conn.execute("BEGIN").unwrap();

    let writer = prepare_yielding_update_all_rows(&env.conn, "partial");
    drop(writer);
    env.conn.execute("ROLLBACK").unwrap();

    env.conn
        .execute("INSERT INTO rows VALUES (30, 'thirty')")
        .unwrap();
    assert_eq!(
        ids_from_query(&env.observer, "SELECT id FROM rows ORDER BY id"),
        vec![10, 20, 30]
    );
}

#[test]
fn test_unfinished_drop_abandon_first_rolls_back_only_drop() {
    let env = SameConnectionMvcc::new(":memory:unfinished-drop-first");
    env.conn
        .execute("CREATE TABLE core(id INTEGER PRIMARY KEY)")
        .unwrap();
    env.setup_rows_table();
    env.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let mut returning = prepare_insert_returning(&env.conn, 1, "one");
    assert_eq!(step_returning_id(&mut returning), 1);
    let mut dropper = env.conn.prepare("DROP TABLE core").unwrap();
    expect_step_busy(&mut dropper, "DROP TABLE while RETURNING is active");

    drop(dropper);
    drop(returning);

    assert_eq!(
        env.observer_ids(),
        vec![1],
        "rejected DROP must not roll back the active RETURNING writer"
    );
    assert_eq!(
        scalar_i64(
            &env.observer,
            "SELECT COUNT(*) FROM sqlite_schema WHERE type = 'table' AND name = 'core'"
        ),
        1
    );
}

#[test]
fn test_update_is_busy_while_returning_writer_is_active() {
    let env = SameConnectionMvcc::new(":memory:unfinished-update-abandon");
    env.setup_rows_table();
    env.conn
        .execute("INSERT INTO rows VALUES (10, 'original')")
        .unwrap();
    env.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let mut returning = prepare_insert_returning(&env.conn, 1, "one");
    assert_eq!(step_returning_id(&mut returning), 1);
    let mut updater = env.conn.prepare("UPDATE rows SET v = 'updated'").unwrap();
    expect_step_busy(&mut updater, "UPDATE while RETURNING is active");

    // The rejection aborts the UPDATE at step time, releasing its root
    // statement slot, so dropping the RETURNING writer commits its own
    // insert instead of deferring to a rejected sibling that will never run.
    drop(returning);
    drop(updater);

    assert_eq!(env.observer_ids(), vec![1, 10]);
    assert_eq!(env.observer_value_for_id(10), "original");
}

#[test]
fn test_delete_is_busy_while_returning_writer_is_active() {
    let env = SameConnectionMvcc::new(":memory:unfinished-delete-abandon");
    env.setup_rows_table();
    env.conn
        .execute("INSERT INTO rows VALUES (10, 'original')")
        .unwrap();
    env.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let mut returning = prepare_insert_returning(&env.conn, 1, "one");
    assert_eq!(step_returning_id(&mut returning), 1);
    let mut deleter = env.conn.prepare("DELETE FROM rows WHERE id = 10").unwrap();
    expect_step_busy(&mut deleter, "DELETE while RETURNING is active");

    // The rejection aborts the DELETE at step time, releasing its root
    // statement slot, so dropping the RETURNING writer commits its own
    // insert instead of deferring to a rejected sibling that will never run.
    drop(returning);
    drop(deleter);

    assert_eq!(env.observer_ids(), vec![1, 10]);
    assert_eq!(env.observer_value_for_id(10), "original");
}

#[test]
fn test_duplicate_insert_is_busy_while_returning_writer_is_active() {
    let env = SameConnectionMvcc::new(":memory:constraint-error-rolls-back-failing");
    env.setup_rows_table();

    let mut returning = prepare_insert_returning(&env.conn, 1, "one");
    assert_eq!(step_returning_id(&mut returning), 1);

    expect_busy(
        env.conn.execute("INSERT INTO rows VALUES (1, 'duplicate')"),
        "duplicate INSERT while RETURNING is active",
    );
    drop(returning);

    assert_eq!(
        env.observer_ids(),
        vec![1],
        "rejected duplicate writer must not roll back the active RETURNING writer"
    );
}

#[test]
fn test_rejected_second_returning_and_drop_do_not_rollback_first_returning() {
    let env = SameConnectionMvcc::new(":memory:two-returning-then-unfinished-drop");
    env.conn
        .execute("CREATE TABLE core(id INTEGER PRIMARY KEY)")
        .unwrap();
    env.setup_rows_table();
    env.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let mut first = prepare_insert_returning(&env.conn, 1, "one");
    assert_eq!(step_returning_id(&mut first), 1);
    let mut second = prepare_insert_returning(&env.conn, 2, "two");
    expect_step_busy(&mut second, "second RETURNING writer");
    let mut dropper = env.conn.prepare("DROP TABLE core").unwrap();
    expect_step_busy(&mut dropper, "DROP TABLE while RETURNING is active");

    drop(second);
    drop(dropper);
    drop(first);

    assert_eq!(env.observer_ids(), vec![1]);
    assert_eq!(
        scalar_i64(
            &env.observer,
            "SELECT COUNT(*) FROM sqlite_schema WHERE type = 'table' AND name = 'core'"
        ),
        1
    );
}

#[test]
fn test_insert_is_busy_while_update_returning_writer_is_active() {
    let env = SameConnectionMvcc::new(":memory:update-returning-plus-insert-returning");
    env.setup_rows_table();
    env.conn
        .execute("INSERT INTO rows VALUES (10, 'original')")
        .unwrap();
    env.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let mut update = env
        .conn
        .prepare("UPDATE rows SET v = 'updated' WHERE id = 10 RETURNING id")
        .unwrap();
    assert_eq!(step_returning_id(&mut update), 10);
    let mut insert = prepare_insert_returning(&env.conn, 1, "one");
    expect_step_busy(&mut insert, "INSERT while UPDATE RETURNING is active");

    drop(insert);
    drop(update);
    assert_eq!(env.observer_ids(), vec![10]);
    assert_eq!(env.observer_value_for_id(10), "updated");
}

#[test]
fn test_insert_is_busy_while_delete_returning_writer_is_active() {
    let env = SameConnectionMvcc::new(":memory:delete-returning-plus-insert-returning");
    env.setup_rows_table();
    env.conn
        .execute("INSERT INTO rows VALUES (10, 'original')")
        .unwrap();
    env.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let mut delete = env
        .conn
        .prepare("DELETE FROM rows WHERE id = 10 RETURNING id")
        .unwrap();
    assert_eq!(step_returning_id(&mut delete), 10);
    let mut insert = prepare_insert_returning(&env.conn, 1, "one");
    expect_step_busy(&mut insert, "INSERT while DELETE RETURNING is active");

    drop(insert);
    drop(delete);
    assert_eq!(env.observer_ids(), Vec::<i64>::new());
}

/// SQLite rejects SAVEPOINT and RELEASE with SQLITE_BUSY while write
/// statements are in progress (vdbe.c, OP_Savepoint), and aborts in-progress
/// statements on ROLLBACK TO. Turso cannot abort a suspended statement, so all
/// three savepoint operations are rejected while a writer is suspended; the
/// writer can then resume and the savepoint stack stays usable.
#[test]
fn test_wal_savepoint_ops_are_busy_while_writer_suspended() {
    let env = SameConnectionWal::new(":memory:wal-savepoint-busy-mid-writer");
    env.setup_rows_table();
    env.conn
        .execute("INSERT INTO rows VALUES (10, 'ten'), (20, 'twenty')")
        .unwrap();
    env.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    env.conn.execute("BEGIN").unwrap();
    env.conn.execute("SAVEPOINT s").unwrap();

    let mut writer = prepare_wal_update_yielding_on_table_read(&env, "updated");
    expect_busy(
        env.conn.execute("SAVEPOINT t"),
        "SAVEPOINT while a writer is suspended",
    );
    expect_busy(
        env.conn.execute("ROLLBACK TO s"),
        "ROLLBACK TO while a writer is suspended",
    );
    expect_busy(
        env.conn.execute("RELEASE s"),
        "RELEASE while a writer is suspended",
    );

    finish_without_rows(&mut writer);
    env.conn.execute("RELEASE s").unwrap();
    env.conn.execute("COMMIT").unwrap();

    assert_eq!(
        scalar_text(&env.observer, "SELECT v FROM rows WHERE id = 10"),
        "updated"
    );
    assert_eq!(
        scalar_text(&env.observer, "SELECT v FROM rows WHERE id = 20"),
        "updated"
    );
}

#[test]
fn test_wal_savepoint_is_busy_while_autocommit_writer_suspended() {
    let env = SameConnectionWal::new(":memory:wal-savepoint-busy-autocommit-writer");
    env.setup_rows_table();
    env.conn
        .execute("INSERT INTO rows VALUES (10, 'ten')")
        .unwrap();
    env.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let mut writer = prepare_wal_update_yielding_on_table_read(&env, "updated");
    expect_busy(
        env.conn.execute("SAVEPOINT s"),
        "SAVEPOINT while an autocommit writer is suspended",
    );

    finish_without_rows(&mut writer);
    assert_eq!(
        scalar_text(&env.observer, "SELECT v FROM rows WHERE id = 10"),
        "updated"
    );
    env.conn.execute("SAVEPOINT s").unwrap();
    env.conn.execute("RELEASE s").unwrap();
}

#[test]
fn test_mvcc_savepoint_is_busy_while_writer_suspended() {
    let env = SameConnectionMvcc::new(":memory:mvcc-savepoint-busy-mid-writer");
    env.setup_rows_table();
    env.conn
        .execute("INSERT INTO rows VALUES (10, 'ten')")
        .unwrap();
    env.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    env.conn.execute("BEGIN").unwrap();

    let mut writer = prepare_yielding_update_all_rows(&env.conn, "updated");
    expect_busy(
        env.conn.execute("SAVEPOINT s"),
        "SAVEPOINT while an MVCC writer is suspended",
    );

    finish_without_rows(&mut writer);
    env.conn.execute("COMMIT").unwrap();
    assert_eq!(env.observer_value_for_id(10), "updated");
}

/// A same-connection rejection must bypass the busy handler: only the
/// application finishing or resetting its own statement can resolve it, so
/// retrying would burn the whole busy_timeout before failing anyway. The
/// rejection is an error (`StatementsInProgress`), not the retryable
/// `StepResult::Busy`, so the armed 600s busy_timeout never engages — if the
/// rejection ever regressed into the retryable path, the step below would
/// surface as StepResult::Sleep and expect_step_busy would catch it.
#[test]
fn test_second_writer_busy_does_not_invoke_busy_handler() {
    let env = SameConnectionMvcc::new(":memory:second-writer-skips-busy-handler");
    env.setup_rows_table();
    env.conn
        .set_busy_timeout(std::time::Duration::from_secs(600));

    let mut first = prepare_insert_returning(&env.conn, 1, "one");
    assert_eq!(step_returning_id(&mut first), 1);
    let mut second = prepare_insert_returning(&env.conn, 2, "two");
    expect_step_busy(&mut second, "second writer with busy_timeout set");

    drop(second);
    drop(first);
    assert_eq!(env.observer_ids(), vec![1]);
}

// The two tests below pin known data-loss gaps in the MVCC deferred-commit
// model; they document current behavior, not desired behavior. A writer that
// finishes while a sibling statement holds the shared implicit MVCC
// transaction open defers its commit to the last sibling, so any path that
// ends that transaction in a rollback silently discards changes whose caller
// already observed success. The durable fix is committing at the writer's own
// halt; see the FIXME in `halt` (core/vdbe/execute.rs).

#[test]
fn test_mvcc_completed_writer_changes_lost_when_last_reader_abandoned() {
    let env = SameConnectionMvcc::new(":memory:completed-writer-lost-reader-abandoned");
    env.setup_rows_table();
    env.conn
        .execute("INSERT INTO rows VALUES (10, 'existing')")
        .unwrap();
    env.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let mut reader = env.conn.prepare("SELECT id FROM rows ORDER BY id").unwrap();
    assert_eq!(step_returning_id(&mut reader), 10);

    let mut returning = prepare_insert_returning(&env.conn, 1, "one");
    assert_eq!(step_returning_id(&mut returning), 1);
    finish_without_rows(&mut returning);
    drop(returning);

    // The reader is abandoned mid-scan instead of finishing, so the shared
    // transaction ends through the rollback path and the completed writer's
    // row is lost. Compare test_completed_writer_waits_for_sibling_mvcc_reader_to_commit,
    // where the reader finishes normally and the writer's row commits.
    drop(reader);

    assert_eq!(
        env.observer_ids(),
        vec![10],
        "pins the deferred-commit gap: an abandoned last reader discards the completed writer's row"
    );
}

#[test]
fn test_mvcc_completed_writer_changes_lost_when_joining_writer_errors() {
    let env = SameConnectionMvcc::new(":memory:completed-writer-lost-joining-writer-error");
    env.setup_rows_table();
    env.conn
        .execute("CREATE TABLE src(id INTEGER, v TEXT)")
        .unwrap();
    env.conn
        .execute("INSERT INTO src VALUES (2, 'two'), (1, 'duplicate')")
        .unwrap();
    env.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let mut reader = env.conn.prepare("SELECT id FROM src ORDER BY id").unwrap();
    assert_eq!(step_returning_id(&mut reader), 1);

    env.conn
        .execute("INSERT INTO rows VALUES (1, 'one')")
        .unwrap();

    // The joining writer changes a row (id 2) before hitting the duplicate,
    // and has no local rollback boundary, so the whole shared transaction is
    // rolled back — including the earlier INSERT that already reported success.
    let err = env
        .conn
        .execute("INSERT INTO rows SELECT id, v FROM src")
        .expect_err("second insert should hit duplicate primary key");
    assert!(
        matches!(err, LimboError::Constraint(_)),
        "expected duplicate-key constraint error, got {err:?}"
    );

    drop(reader);
    assert_eq!(
        env.observer_ids(),
        Vec::<i64>::new(),
        "pins the deferred-commit gap: a failing joined writer discards the completed writer's row"
    );
}

#[cfg(feature = "fts")]
fn open_fts_mvcc_db(path: &str) -> (Arc<Database>, Arc<Connection>, Arc<Connection>) {
    let io = Arc::new(MemoryIO::new());
    let db = Database::open_file_with_flags(
        io,
        path,
        OpenFlags::default(),
        DatabaseOpts::new().with_index_method(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
    let observer = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    (db, conn, observer)
}

/// A writer that finishes while a sibling statement holds the shared implicit
/// MVCC transaction open defers its commit to the last sibling (see
/// test_completed_writer_waits_for_sibling_mvcc_reader_to_commit). Its FTS
/// writes must be deferred with it: once the base row commits, the document
/// must be searchable. The deferred halt path must stage the writer's
/// index-method work or hand its cursor to the connection — otherwise the
/// pending documents die with the statement and the base row commits without
/// its index entries.
#[cfg(feature = "fts")]
#[test]
fn fts_writes_survive_deferred_shared_autocommit() {
    let (_db, conn, observer) = open_fts_mvcc_db(":memory:fts-deferred-shared-autocommit");
    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();
    conn.execute("INSERT INTO docs VALUES (10, 'existing seed')")
        .unwrap();
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

    let mut reader = conn.prepare("SELECT id FROM docs ORDER BY id").unwrap();
    assert_eq!(step_returning_id(&mut reader), 10);

    let mut writer = conn
        .prepare("INSERT INTO docs VALUES (1, 'deferred needle') RETURNING id")
        .unwrap();
    assert_eq!(step_returning_id(&mut writer), 1);
    finish_without_rows(&mut writer);
    drop(writer);

    finish_without_rows(&mut reader);
    drop(reader);

    assert_eq!(
        ids_from_query(&observer, "SELECT id FROM docs ORDER BY id"),
        vec![1, 10],
        "the last sibling statement commits the completed writer's base row"
    );
    assert_eq!(
        ids_from_query(
            &observer,
            "SELECT id FROM docs WHERE fts_match(body, 'needle')"
        ),
        vec![1],
        "the FTS document must commit together with its base row"
    );
}

/// Dropping a connection mid-transaction is how the engine recovers when an
/// application abandons its handle (e.g. after a panic): Connection::drop
/// rolls the transaction back and releases its locks. A transaction-owned
/// index-method cursor registered on the connection holds a context whose
/// Arc points back at that same connection, and the cycle must not keep the
/// connection alive. Otherwise the drop recovery never runs and the MVCC
/// transaction stays active with its rows locked.
#[cfg(feature = "fts")]
#[test]
fn dropping_connection_mid_transaction_releases_its_fts_writes() {
    let (_db, conn, observer) = open_fts_mvcc_db(":memory:fts-conn-drop-mid-tx");
    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();

    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO docs VALUES (1, 'abandoned mid transaction')")
        .unwrap();

    let weak = Arc::downgrade(&conn);
    drop(conn);

    observer
        .execute("INSERT INTO docs VALUES (2, 'after the drop')")
        .expect("dropping the writing connection must release its FTS writes");
    assert!(
        weak.upgrade().is_none(),
        "a dropped connection must be freed; a registered index-method cursor must not keep it alive"
    );
}

/// INSERT OR FAIL keeps the rows changed before the failing one. The
/// constraint error is parked while the kept rows' index-method writes are
/// staged; an interrupt request arriving in that window must not replace the
/// statement's outcome and roll back the rows FAIL promised to keep.
#[cfg(feature = "fts")]
#[test]
fn interrupt_during_fail_staging_keeps_fail_outcome() {
    use turso_core::index_method::IndexMethodYieldPoint;

    let io = Arc::new(MemoryIO::new());
    let db = Database::open_file_with_flags(
        io.clone(),
        ":memory:fts-interrupt-during-fail",
        OpenFlags::default(),
        DatabaseOpts::new().with_index_method(true),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        .unwrap();
    conn.execute("CREATE INDEX docs_fts ON docs USING fts(body)")
        .unwrap();

    conn.set_yield_injector(Some(FixedYieldInjector::new([
        IndexMethodYieldPoint::AfterPrepareStatement.point(),
    ])));
    let mut insert = conn
        .prepare("INSERT OR FAIL INTO docs VALUES (1, 'kept row'), (1, 'duplicate')")
        .unwrap();
    expect_injected_yield(&mut insert, "OR FAIL index-method staging");
    conn.set_yield_injector(None);

    // The statement is suspended between staging the kept row's FTS writes
    // and surfacing the parked constraint error.
    conn.interrupt();

    let err = loop {
        match insert.step() {
            Err(err) => break err,
            Ok(StepResult::IO) => io.step().unwrap(),
            Ok(other) => panic!("OR FAIL must surface its constraint error, got {other:?}"),
        }
    };
    assert!(
        matches!(err, LimboError::Constraint(_)),
        "expected the parked constraint error, got {err:?}"
    );
    drop(insert);

    assert_eq!(
        ids_from_query(&conn, "SELECT id FROM docs ORDER BY id"),
        vec![1],
        "OR FAIL keeps rows changed before the failure"
    );
    assert_eq!(
        ids_from_query(&conn, "SELECT id FROM docs WHERE fts_match(body, 'kept')"),
        vec![1],
        "the kept row's FTS document must survive the interrupt request"
    );
}

static KEEPALIVE_CONTEXT_DESTROYED: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

unsafe extern "C" fn keepalive_destroy_context(_context: usize) {
    KEEPALIVE_CONTEXT_DESTROYED.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
}

unsafe extern "C" fn keepalive_init(_context: usize) -> *mut turso_ext::AggCtx {
    unreachable!("the test never steps the statement")
}

unsafe extern "C" fn keepalive_step(
    _context: usize,
    _ctx: *mut turso_ext::AggCtx,
    _argc: i32,
    _argv: *const turso_ext::Value,
) -> turso_ext::Value {
    unreachable!("the test never steps the statement")
}

unsafe extern "C" fn keepalive_finalize(
    _context: usize,
    _ctx: *mut turso_ext::AggCtx,
) -> turso_ext::Value {
    unreachable!("the test never steps the statement")
}

fn register_keepalive_aggregate(conn: &Arc<Connection>) {
    std::sync::Arc::make_mut(&mut conn.syms.write().functions).insert(
        "keepalive_agg".to_string(),
        Arc::new(
            turso_core::function::ExternalFunc::new_aggregate(
                "keepalive_agg".to_string(),
                1,
                0,
                (keepalive_init, keepalive_step, keepalive_finalize),
                Some(keepalive_destroy_context),
                None,
                None,
            )
            .unwrap(),
        ),
    );
    conn.bump_prepare_context_generation();
}

#[test]
fn external_aggregate_context_lives_while_a_prepared_statement_uses_it() {
    let io = Arc::new(MemoryIO::new());
    let db = Database::open_file_with_flags(
        io,
        ":memory:external-aggregate-context-lifetime",
        OpenFlags::default(),
        DatabaseOpts::new(),
        None,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE t(x)").unwrap();

    register_keepalive_aggregate(&conn);
    let stmt = conn.prepare("SELECT keepalive_agg(x) FROM t").unwrap();
    register_keepalive_aggregate(&conn);
    assert_eq!(
        KEEPALIVE_CONTEXT_DESTROYED.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "the replaced registration is still used by the prepared statement"
    );

    drop(stmt);
    assert_eq!(
        KEEPALIVE_CONTEXT_DESTROYED.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "dropping the last statement releases the replaced registration"
    );
}
