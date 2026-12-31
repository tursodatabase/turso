use crate::sync::Arc;
use std::collections::HashSet;
use std::io::Read;
use std::path::{Path, PathBuf};

use crate::database::{Database, DatabaseKey, RegistryEntry, DATABASE_MANAGER};
use crate::mvcc::persistent_storage::logical_log::LOG_HDR_SIZE;
use crate::storage::encryption::{SQLITE_HEADER, TURSO_HEADER_PREFIX};
use crate::storage::sqlite3_ondisk::Version;
use crate::{alloc::DynAllocator, mvcc, LimboError, MvStore, OpenFlags, Result, IO};

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    strum_macros::EnumString,
    strum_macros::Display,
    strum_macros::IntoStaticStr,
)]
#[strum(ascii_case_insensitive, serialize_all = "snake_case")]
pub enum JournalMode {
    Delete,
    Truncate,
    Persist,
    Memory,
    Wal,
    #[strum(to_string = "mvcc", serialize = "experimental_mvcc")]
    Mvcc,
    Off,
}

impl JournalMode {
    /// Modes that are supported
    #[inline]
    pub(crate) fn supported(&self) -> bool {
        matches!(self, JournalMode::Wal | JournalMode::Mvcc)
    }

    /// As the header file version
    #[inline]
    pub(crate) fn as_version(&self) -> Option<Version> {
        match self {
            JournalMode::Wal => Some(Version::Wal),
            JournalMode::Mvcc => Some(Version::Mvcc),
            _ => None,
        }
    }
}

impl From<Version> for JournalMode {
    fn from(value: Version) -> Self {
        match value {
            Version::Legacy => Self::Delete,
            Version::Wal => Self::Wal,
            Version::Mvcc => Self::Mvcc,
        }
    }
}

pub(crate) fn open_mv_store(
    io: Arc<dyn IO>,
    log_path: &Path,
    flags: OpenFlags,
    durable_storage: Option<Arc<dyn mvcc::persistent_storage::DurableStorage>>,
    encryption_ctx: Option<crate::storage::encryption::EncryptionContext>,
    allocator: DynAllocator,
    experimental_mvcc_passive_checkpoint: bool,
) -> Result<Arc<MvStore>> {
    // `encryption_ctx` encrypts database pages, but a custom DurableStorage
    // writes the MVCC log itself. If the database is encrypted, the custom
    // storage must also have an encryption context so the log is not plaintext
    if let Some(storage) = &durable_storage {
        if encryption_ctx.is_some() && storage.encryption_ctx().is_none() {
            return Err(LimboError::InvalidArgument(
                    "encrypted MVCC requires the custom DurableStorage to be configured with encryption"
                        .to_string(),
                ));
        }
    }
    let builtin_storage = durable_storage.is_none();
    let storage: Arc<dyn mvcc::persistent_storage::DurableStorage> =
        if let Some(storage) = durable_storage {
            storage
        } else {
            let string_path = log_path
                .as_os_str()
                .to_str()
                .expect("path should be valid string");
            let file = io.open_file(string_path, flags, false)?;
            Arc::new(mvcc::persistent_storage::Storage::new(
                file,
                io,
                encryption_ctx,
            ))
        };

    let mut mv_store = MvStore::new_in(
        mvcc::MvccClock::new(),
        storage,
        allocator,
        experimental_mvcc_passive_checkpoint,
    )?;
    if builtin_storage {
        mv_store = mv_store.with_logical_log_path(log_path.to_path_buf());
    }
    Ok(Arc::new(mv_store))
}

/// Returns the path of the MVCC logical log of the database at `db_path` when
/// the database enters MVCC mode: the full file name followed by `-log`, as
/// for the `-wal` file. For `app.db`, the log is `app.db-log`.
pub fn logical_log_path(db_path: impl AsRef<Path>) -> PathBuf {
    sidecar_path(db_path.as_ref(), "-log")
}

/// Returns the path of the MVCC logical log of the database at `db_path`,
/// which is in MVCC mode and which `io` opens with `flags`.
///
/// Older versions named the log `db_path.with_extension("db-log")`. That name
/// replaces the last extension of the database file, so `app.1`, `app.2` and
/// `app.sqlite` all used `app.db-log`. For a `.db` file, the old name and the
/// new name are the same. When the old log has commits and the new log does
/// not exist, the database continues to use the old log. The first open that
/// finds no commits in the old log creates the new log. If another database
/// file in the directory can also have written the old log, the log can hold
/// commits of each of them, and this returns an error.
pub(crate) fn find_logical_log_path(
    io: &dyn IO,
    db_path: impl AsRef<Path>,
    flags: OpenFlags,
) -> Result<PathBuf> {
    let db_path = db_path.as_ref();
    let log_path = logical_log_path(db_path);
    let old_log_path = db_path.with_extension("db-log");
    if old_log_path == log_path {
        return Ok(log_path);
    }
    // The sync engine opens a second `Database` of a file that is open. Both
    // must write to the same log, because the next open reads only one log.
    if let Some(RegisteredDatabase::Open(db)) = registered_database(io, db_path) {
        if let Some(path) = db
            .get_mv_store()
            .as_ref()
            .and_then(|mv_store| mv_store.logical_log_path())
        {
            return Ok(path.to_path_buf());
        }
    }
    let Ok(old_log) = std::fs::metadata(&old_log_path) else {
        // The old log does not exist, or it is in a place that only `io` can
        // open, such as MemoryIO or the browser storage. There, the directory
        // cannot be listed, so the database uses an old log with commits as
        // older versions did. An empty new log does not show that the
        // database used it, because the browser storage creates each file
        // before the database opens.
        let use_old_log =
            io_file_len(io, &old_log_path) > LOG_HDR_SIZE as u64 && io_file_len(io, &log_path) == 0;
        return Ok(if use_old_log { old_log_path } else { log_path });
    };
    if log_path.exists() {
        return Ok(log_path);
    }
    if old_log.len() <= LOG_HDR_SIZE as u64 {
        // A read-only open cannot create the new log.
        if flags.contains(OpenFlags::ReadOnly) {
            return Ok(old_log_path);
        }
        // Do not rename the old log: another process can have it open for a
        // different database. If the directory is not writable, the database
        // can use only the old log, and the check below applies.
        let created = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&log_path);
        if created.is_ok() {
            return Ok(log_path);
        }
    }
    let others = other_old_log_writers(io, db_path, &old_log_path)?;
    if others.is_empty() {
        return Ok(old_log_path);
    }
    Err(LimboError::InvalidArgument(format!(
        "cannot open {}: the MVCC logical log {} can hold commits of this database and of {}, because older versions used the same log name for all of them. Turso cannot tell which database wrote each commit. Move the files of the databases that did not write to this log to a different directory. If more than one database wrote to it, the log mixes their commits, and opening any of them can add rows of the others",
        db_path.display(),
        old_log_path.display(),
        others.join(", "),
    )))
}

/// Returns the size of the file that `io` has at `path`, or 0 if `io` cannot
/// open it.
fn io_file_len(io: &dyn IO, path: &Path) -> u64 {
    let Some(path) = path.to_str() else {
        return 0;
    };
    io.open_file(path, OpenFlags::ReadOnly | OpenFlags::NoLock, false)
        .and_then(|file| file.size())
        .unwrap_or(0)
}

/// Returns true if `path` is a file of one byte or more.
pub(crate) fn file_has_data(path: &Path) -> bool {
    std::fs::metadata(path).is_ok_and(|metadata| metadata.len() > 0)
}

fn sidecar_path(db_path: &Path, suffix: &str) -> PathBuf {
    let mut name = db_path.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}

/// What the first bytes of a file tell about whether an older version could
/// have written commits of that file to an MVCC logical log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DatabaseFileKind {
    /// The file is not a database, or it has no page 1. A database writes
    /// page 1 before its first MVCC commit.
    NoPage1,
    /// A database that is not in MVCC mode, with an empty WAL. Its header is
    /// current, and a database leaves MVCC mode only after a checkpoint has
    /// emptied its log.
    NotMvcc,
    /// A database in MVCC mode, or a database whose WAL can hold a newer
    /// header.
    MaybeMvcc,
    /// The first bytes are not a known database header, for example because
    /// a custom page codec encoded page 1.
    Unknown,
}

fn database_file_kind(path: &Path) -> DatabaseFileKind {
    let mut header = [0u8; 20];
    let Ok(mut file) = std::fs::File::open(path) else {
        return DatabaseFileKind::NoPage1;
    };
    if file.read_exact(&mut header).is_err() {
        return DatabaseFileKind::NoPage1;
    }
    if !header.starts_with(SQLITE_HEADER) && !header.starts_with(TURSO_HEADER_PREFIX) {
        return DatabaseFileKind::Unknown;
    }
    // Bytes 18 and 19 are the write and read versions of the file format. An
    // encrypted database does not encrypt them.
    let mvcc = Version::Mvcc as u8;
    if header[18] == mvcc || header[19] == mvcc || file_has_data(&sidecar_path(path, "-wal")) {
        DatabaseFileKind::MaybeMvcc
    } else {
        DatabaseFileKind::NotMvcc
    }
}

/// Returns the names of the other database files in the directory of
/// `db_path` that an older version could have opened in MVCC mode with the
/// log at `old_log_path`.
fn other_old_log_writers(io: &dyn IO, db_path: &Path, old_log_path: &Path) -> Result<Vec<String>> {
    let dir = match db_path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    let entries = std::fs::read_dir(dir).map_err(|e| {
        LimboError::InternalError(format!(
            "cannot list directory {} to find the owner of the MVCC logical log {}: {e}",
            dir.display(),
            old_log_path.display(),
        ))
    })?;
    let entries = entries.collect::<std::io::Result<Vec<_>>>().map_err(|e| {
        LimboError::InternalError(format!("cannot list directory {}: {e}", dir.display()))
    })?;
    let names: HashSet<String> = entries
        .iter()
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect();
    let db_file_id = db_path.to_str().and_then(|path| io.file_id(path).ok());
    let mut others = Vec::new();
    for entry in entries {
        let path = entry.path();
        // The old log itself is not a writer, and this process can have it open.
        if Some(entry.file_name().as_os_str()) == db_path.file_name()
            || Some(entry.file_name().as_os_str()) == old_log_path.file_name()
            || path.with_extension("db-log").file_name() != old_log_path.file_name()
            || is_sidecar_file(&entry.file_name().to_string_lossy(), &names)
        {
            continue;
        }
        // Older versions put the log next to the target of a symlink, so a
        // symlink is not a writer. An open of a FIFO can wait for ever.
        if !entry.file_type().is_ok_and(|file_type| file_type.is_file()) {
            continue;
        }
        // A hard link to this database is not a different database.
        let file_id = path.to_str().and_then(|path| io.file_id(path).ok());
        if file_id.is_some() && file_id == db_file_id {
            continue;
        }
        // A database that has its own log in the new name does not use the
        // old log.
        let log_path = logical_log_path(&path);
        if log_path.file_name() != old_log_path.file_name() && log_path.exists() {
            continue;
        }
        // Do not read the header of a database that this process has open,
        // because closing a second descriptor of its file would release its
        // lock.
        let maybe_mvcc = match registered_database(io, &path) {
            Some(RegisteredDatabase::Open(db)) => db.mvcc_enabled(),
            // Its mode is not known yet. The caller can try again.
            Some(RegisteredDatabase::Opening) => return Err(LimboError::Busy),
            None => database_file_kind(&path) == DatabaseFileKind::MaybeMvcc,
        };
        if maybe_mvcc {
            others.push(path.display().to_string());
        }
    }
    others.sort();
    Ok(others)
}

/// Returns true if `name` is a file that the database of another file in
/// `names` keeps next to it. The process can have such a file open and locked.
/// A name such as `app.1-copy` is not a sidecar: it can be a database.
fn is_sidecar_file(name: &str, names: &HashSet<String>) -> bool {
    const SUFFIXES: [&str; 8] = [
        "-wal",
        "-shm",
        "-tshm",
        "-log",
        "-journal",
        // The sync engine writes these files.
        "-changes",
        "-info",
        "-replace-base-apply",
    ];
    name.match_indices('-').any(|(at, _)| {
        names.contains(&name[..at]) && SUFFIXES.iter().any(|suffix| name[at..].starts_with(suffix))
    })
}

/// The state of a database file in the database registry of the process.
enum RegisteredDatabase {
    Opening,
    Open(Arc<Database>),
}

/// Returns the state of the database at `path` in the registry, or `None` if
/// this process does not have it open.
fn registered_database(io: &dyn IO, path: &Path) -> Option<RegisteredDatabase> {
    let file_id = io.file_id(path.to_str()?).ok()?;
    let db = {
        let registry = DATABASE_MANAGER.lock();
        match registry.get(&DatabaseKey::File(file_id))? {
            RegistryEntry::Opening => return Some(RegisteredDatabase::Opening),
            RegistryEntry::Ready(db) => db.clone(),
        }
    };
    // Upgrade the reference after the registry is unlocked, because dropping
    // the last reference to a database locks the registry.
    db.upgrade().map(RegisteredDatabase::Open)
}
