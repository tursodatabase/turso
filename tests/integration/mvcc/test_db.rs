use std::sync::Arc;
use turso_core::alloc::DynAllocator;
use turso_core::io::{MemoryIO, PlatformIO, IO};
use turso_core::mvcc::database::MvStore;
use turso_core::mvcc::MvccClock;
use turso_core::{
    ConnectOpts, Connection, Database, DatabaseOpts, EncryptionKey, EncryptionOpts, OpenFlags,
    SessionRole,
};
use turso_sqlite::SqliteDialect;

/// A file-backed MVCC database that a test can close and open again.
pub struct MvccTestDbNoConn {
    db: Option<Arc<Database>>,
    path: String,
    opts: DatabaseOpts,
    enc_opts: Option<EncryptionOpts>,
    in_memory: bool,
    /// The IO that each open uses, if the test gives one.
    io: Option<Arc<dyn IO>>,
    _temp_dir: tempfile::TempDir,
}

impl MvccTestDbNoConn {
    /// Opens an in-memory database, which cannot be restarted.
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Self::create(DatabaseOpts::new(), None, true)
    }

    pub(super) fn new_with_random_db() -> Self {
        Self::new_with_random_db_with_opts(DatabaseOpts::new())
    }

    /// Opens a database whose automatic checkpoints do not block writers.
    pub(super) fn new_with_random_db_passive() -> Self {
        Self::new_with_random_db_with_opts(
            DatabaseOpts::new().with_experimental_mvcc_passive_checkpoint(true),
        )
    }

    pub(super) fn new_with_random_db_with_opts(opts: DatabaseOpts) -> Self {
        Self::create(opts, None, false)
    }

    /// Opens a database at a random path through `io`, so that a test controls where its
    /// files are and when its IO requests complete.
    pub(super) fn new_with_random_db_and_io(io: Arc<dyn IO>, opts: DatabaseOpts) -> Self {
        Self::create_with_io(opts, None, false, Some(io))
    }

    /// Opens a database that is encrypted with a randomly picked cipher when `encrypted` is true.
    pub(super) fn new_maybe_encrypted(encrypted: bool) -> Self {
        if !encrypted {
            return Self::new_with_random_db();
        }
        const KEY128: &str = "b1bbfda4f589dc9daaf004fe21111e00";
        const KEY256: &str = "b1bbfda4f589dc9daaf004fe21111e00dc00c98237102f5c7002a5669fc76327";
        let ciphers: &[(&str, &str)] = &[
            ("aes128gcm", KEY128),
            ("aes256gcm", KEY256),
            ("aegis128l", KEY128),
            ("aegis128x2", KEY128),
            ("aegis128x4", KEY128),
            ("aegis256", KEY256),
            ("aegis256x2", KEY256),
            ("aegis256x4", KEY256),
        ];
        let (cipher, hexkey) = ciphers[rand::random_range(0..ciphers.len())];
        Self::new_encrypted_with_cipher(hexkey, cipher)
    }

    pub(super) fn new_encrypted(hex_key: &str) -> Self {
        Self::new_encrypted_with_cipher(hex_key, "aes256gcm")
    }

    fn new_encrypted_with_cipher(hex_key: &str, cipher: &str) -> Self {
        Self::create(
            DatabaseOpts::new().with_encryption(true),
            Some(EncryptionOpts {
                cipher: cipher.to_string(),
                hexkey: hex_key.to_string(),
            }),
            false,
        )
    }

    pub(super) fn create(
        opts: DatabaseOpts,
        enc_opts: Option<EncryptionOpts>,
        in_memory: bool,
    ) -> Self {
        Self::create_with_io(opts, enc_opts, in_memory, None)
    }

    fn create_with_io(
        opts: DatabaseOpts,
        enc_opts: Option<EncryptionOpts>,
        in_memory: bool,
        io: Option<Arc<dyn IO>>,
    ) -> Self {
        let temp_dir = tempfile::TempDir::new().unwrap();
        let path = if in_memory {
            ":memory:".to_string()
        } else {
            temp_dir
                .path()
                .join(format!("test_{}", rand::random::<u64>()))
                .to_str()
                .unwrap()
                .to_string()
        };
        let mut db = Self {
            db: None,
            path,
            opts,
            enc_opts,
            in_memory,
            io,
            _temp_dir: temp_dir,
        };
        db.open().unwrap();
        let conn = db.connect();
        conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
        conn.close().unwrap();
        db
    }

    /// Closes the database and opens it again, which recovers it from its files.
    /// The test must have dropped every connection first.
    pub(super) fn restart(&mut self) {
        self.restart_result().unwrap();
    }

    /// Like `restart`, but returns the error of the open instead of panicking.
    pub(super) fn restart_result(&mut self) -> turso_core::Result<()> {
        self.close();
        self.open()
    }

    fn open(&mut self) -> turso_core::Result<()> {
        let io: Arc<dyn IO> = if let Some(io) = &self.io {
            io.clone()
        } else if self.in_memory {
            Arc::new(MemoryIO::new())
        } else {
            Arc::new(PlatformIO::new().unwrap())
        };
        let db = Database::open_file_with_flags(
            io,
            &self.path,
            OpenFlags::default(),
            self.opts,
            self.enc_opts.clone(),
            Arc::new(SqliteDialect),
        )?;
        self.db = Some(db);
        Ok(())
    }

    /// Closes the database without opening it again, so that a test can change its files.
    /// The test must have dropped every connection first.
    pub(super) fn close(&mut self) {
        if let Some(db) = self.db.take() {
            assert_eq!(
                Arc::strong_count(&db),
                1,
                "a connection is still open, so the database would not be closed"
            );
        }
    }

    /// Changes the encryption that the next `restart` opens the database with.
    pub(super) fn set_encryption(&mut self, enc_opts: Option<EncryptionOpts>) {
        self.enc_opts = enc_opts;
    }

    pub fn path(&self) -> &str {
        &self.path
    }

    pub(super) fn get_mvcc_store(&self) -> Arc<MvStore<MvccClock, DynAllocator>> {
        self.get_db().get_mv_store().clone().unwrap()
    }

    pub(super) fn get_db(&self) -> Arc<Database> {
        self.db.as_ref().unwrap().clone()
    }

    pub fn connect(&self) -> Arc<Connection> {
        let enc_key = self
            .enc_opts
            .as_ref()
            .map(|e| EncryptionKey::from_hex_string(&e.hexkey).unwrap());
        self.get_db()
            .connect(ConnectOpts::new(SessionRole::Superuser).with_encryption_key(enc_key))
            .unwrap()
    }
}
