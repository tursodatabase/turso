use rand::{rng, RngCore};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tempfile::TempDir;
use turso_core::{Clock, ConnectOpts, Database, SessionRole, IO};
use turso_pg::Connection;

/// Temp directories holding test databases, deleted when the test process exits.
///
/// A directory cannot be owned by the `TempDatabase` that created it: some tests
/// clone the path, drop the database to close it, and then reopen the file to
/// check what was written. Deleting on drop would pull the file out from under
/// them, so the directories are parked here for the life of the process instead.
static TEMP_DIRS: Mutex<Vec<TempDir>> = Mutex::new(Vec::new());

fn delete_at_process_exit(dir: TempDir) {
    TEMP_DIRS.lock().unwrap().push(dir);
}

#[ctor::dtor]
fn delete_temp_dirs() {
    TEMP_DIRS.lock().unwrap().clear();
}

pub struct TempDatabase {
    pub path: PathBuf,
    #[allow(dead_code)]
    pub io: Arc<dyn IO + Send>,
    pub db: Arc<Database>,
}

#[derive(Debug, Default, Clone)]
pub struct TempDatabaseBuilder {
    db_name: Option<String>,
    opts: Option<turso_core::DatabaseOpts>,
    init_sql: Option<String>,
    enable_views: bool,
}

struct TestIo {
    io: Arc<dyn IO>,
}

#[turso_macros::delegate(to = *self.io)]
impl Clock for TestIo {}

impl IO for TestIo {
    fn sleep(&self, _duration: std::time::Duration) {}

    fn open_file(
        &self,
        path: &str,
        flags: turso_core::OpenFlags,
        direct: bool,
    ) -> turso_core::Result<Arc<dyn turso_core::File>> {
        self.io.open_file(path, flags, direct)
    }

    fn remove_file(&self, path: &str) -> turso_core::Result<()> {
        self.io.remove_file(path)
    }

    fn file_id(&self, path: &str) -> turso_core::Result<turso_core::io::FileId> {
        self.io.file_id(path)
    }

    fn cancel(&self, c: &[turso_core::Completion]) -> turso_core::Result<()> {
        self.io.cancel(c)
    }

    fn drain_completions(&self, completions: &[turso_core::Completion]) -> turso_core::Result<()> {
        self.io.drain_completions(completions)
    }

    fn fill_bytes(&self, dest: &mut [u8]) {
        self.io.fill_bytes(dest);
    }

    fn generate_random_number(&self) -> i64 {
        self.io.generate_random_number()
    }

    fn get_memory_io(&self) -> Arc<turso_core::MemoryIO> {
        self.io.get_memory_io()
    }

    fn register_fixed_buffer(
        &self,
        ptr: std::ptr::NonNull<u8>,
        len: usize,
    ) -> turso_core::Result<u32> {
        self.io.register_fixed_buffer(ptr, len)
    }

    fn step(&self) -> turso_core::Result<()> {
        self.io.step()
    }

    fn wait_for_completion(&self, c: turso_core::Completion) -> turso_core::Result<()> {
        self.io.wait_for_completion(c)
    }

    fn yield_now(&self) {
        self.io.yield_now();
    }
}

impl TempDatabaseBuilder {
    pub const fn new() -> Self {
        Self {
            db_name: None,
            opts: None,
            init_sql: None,
            enable_views: false,
        }
    }

    pub fn with_db_name(mut self, db_name: impl AsRef<str>) -> Self {
        self.db_name = Some(db_name.as_ref().to_string());
        self
    }

    pub fn with_opts(mut self, opts: turso_core::DatabaseOpts) -> Self {
        self.opts = Some(opts);
        self
    }

    #[allow(dead_code)]
    pub fn with_init_sql(mut self, init_sql: impl AsRef<str>) -> Self {
        self.init_sql = Some(init_sql.as_ref().to_string());
        self
    }

    #[allow(dead_code)]
    pub fn with_mvcc(self, _enable: bool) -> Self {
        self
    }

    #[allow(dead_code)]
    pub fn with_views(mut self, enable: bool) -> Self {
        self.enable_views = enable;
        self
    }

    pub fn build(self) -> TempDatabase {
        let mut opts = self
            .opts
            .unwrap_or_else(|| turso_core::DatabaseOpts::new().with_encryption(true));
        opts = opts.with_without_rowid(true);

        if self.enable_views {
            opts = opts.with_views(true);
        }

        let db_name = self
            .db_name
            .unwrap_or_else(|| format!("test-{}.db", rng().next_u32()));
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join(db_name);
        delete_at_process_exit(temp_dir);

        if let Some(init_sql) = &self.init_sql {
            let connection = rusqlite::Connection::open(&db_path).unwrap();
            connection
                .pragma_update(None, "journal_mode", "wal")
                .unwrap();
            connection.execute(init_sql, ()).unwrap();
        }

        let io = Arc::new(TestIo {
            io: Arc::new(turso_core::PlatformIO::new().unwrap()),
        });
        let db = turso_pg::open_database_with_io(
            io.clone(),
            db_path.to_str().unwrap(),
            turso_core::OpenFlags::default(),
            opts,
        )
        .unwrap();

        TempDatabase {
            path: db_path,
            io,
            db,
        }
    }
}

/// The rows of `stmt`, each value as the output function of the type of its
/// column writes it (the text that a client of the server gets), or None
/// for NULL. The embedded API returns the datum of each value, which is not
/// text for a type such as an array, jsonb or aclitem[].
#[allow(dead_code)]
pub(crate) fn output_texts(stmt: &mut turso_pg::Statement) -> Vec<Vec<Option<String>>> {
    let types: Vec<turso_pg::TextType> = (0..stmt.num_columns())
        .map(|index| turso_pg::TextType::of_column(stmt, index))
        .collect();
    let rows = stmt.run_collect_rows().unwrap();
    let connection = stmt.connection().clone();
    rows.iter()
        .map(|row| {
            row.iter()
                .zip(&types)
                .map(|(value, ty)| turso_pg::value_text(value, ty, &connection).unwrap())
                .collect()
        })
        .collect()
}

/// The rows of `sql` on `conn`, as [`output_texts`] gives them.
#[allow(dead_code)]
pub(crate) fn query_output_texts(conn: &Connection, sql: &str) -> Vec<Vec<Option<String>>> {
    output_texts(&mut conn.prepare(sql).unwrap())
}

#[allow(clippy::arc_with_non_send_sync)]
impl TempDatabase {
    pub const fn builder() -> TempDatabaseBuilder {
        TempDatabaseBuilder::new()
    }

    pub fn connect_limbo(&self) -> Arc<turso_core::Connection> {
        self.db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap()
    }

    pub fn connect_postgres(&self) -> Connection {
        Connection::connect(&self.db).unwrap()
    }

    /// Closes the database and opens the same file again.
    #[allow(dead_code)]
    pub fn reopen(self) -> TempDatabase {
        let TempDatabase { path, io, db } = self;
        assert_eq!(
            Arc::strong_count(&db),
            1,
            "close every connection before reopening, or the cached database is reused"
        );
        drop(db);
        let opts = turso_core::DatabaseOpts::new().with_encryption(true);
        let db = turso_pg::open_database_with_io(
            io.clone(),
            path.to_str().unwrap(),
            turso_core::OpenFlags::default(),
            opts,
        )
        .unwrap();
        TempDatabase { path, io, db }
    }
}
