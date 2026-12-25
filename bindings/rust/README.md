# turso

The next evolution of SQLite: A high-performance, SQLite-compatible database library for Rust

## Features

- **SQLite Compatible**: Similar interface to rusqlite with familiar API apart from using async Rust
- **High Performance**: Built with Rust for maximum speed and efficiency  
- **Async/Await Support**: Native async operations with tokio support
- **In-Process**: No network overhead, runs directly in your application
- **Cross-Platform**: Supports Linux, macOS, and Windows
- **Transaction Support**: Full ACID transactions with rollback support
- **Prepared Statements**: Optimized query execution with parameter binding
- **Cloud Sync**: Sync with Turso Cloud using `Builder::new_remote()` (optional `sync` feature)

## Installation

Add this to your `Cargo.toml`:

```toml
[dependencies]
turso = "0.4.3"
tokio = { version = "1.0", features = ["full"] }
```

For cloud sync capabilities, enable the `sync` feature:

```toml
[dependencies]
turso = { version = "0.4.3", features = ["sync"] }
tokio = { version = "1.0", features = ["full"] }
```

Sync uses rustls for TLS. The `tls-aws-lc` feature (default) selects the
aws-lc-rs crypto provider. aws-lc-rs builds C code with CMake, which can be
difficult when you cross-compile, for example for Android. To use ring
instead, turn off the default features and enable `tls-ring`:

```toml
turso = { version = "0.4.3", default-features = false, features = ["sync", "tls-ring", "mimalloc", "fts", "simd"] }
```

If the application installs a process-level rustls `CryptoProvider`, sync uses
that provider instead.

## Quick Start

### In-Memory Database

```rust
use turso::Builder;

#[tokio::main]
async fn main() -> turso::Result<()> {
    // Create an in-memory database
    let db = Builder::new_local(":memory:").build().await?;
    let conn = db.connect()?;

    // Create a table
    conn.execute(
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, email TEXT)",
        ()
    ).await?;

    // Insert data
    conn.execute(
        "INSERT INTO users (name, email) VALUES (?1, ?2)",
        ["Alice", "alice@example.com"]
    ).await?;

    conn.execute(
        "INSERT INTO users (name, email) VALUES (?1, ?2)", 
        ["Bob", "bob@example.com"]
    ).await?;

    // Query data
    let mut rows = conn.query("SELECT * FROM users", ()).await?;
    
    while let Some(row) = rows.next().await? {
        let id = row.get_value(0)?;
        let name = row.get_value(1)?;
        let email = row.get_value(2)?;
        println!("User: {} - {} ({})", 
            id.as_integer().unwrap_or(&0), 
            name.as_text().unwrap_or(&"".to_string()), 
            email.as_text().unwrap_or(&"".to_string())
        );
    }

    Ok(())
}
```

### File-Based Database

```rust
use turso::Builder;

#[tokio::main] 
async fn main() -> turso::Result<()> {
    // Create or open a database file
    let db = Builder::new_local("my-database.db").build().await?;
    let conn = db.connect()?;

    // Create a table
    conn.execute(
        r#"CREATE TABLE IF NOT EXISTS posts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            title TEXT NOT NULL,
            content TEXT,
            created_at DATETIME DEFAULT CURRENT_TIMESTAMP
        )"#,
        ()
    ).await?;

    // Insert a post
    let rows_affected = conn.execute(
        "INSERT INTO posts (title, content) VALUES (?1, ?2)",
        ["Hello World", "This is my first blog post!"]
    ).await?;

    println!("Inserted {} rows", rows_affected);

    Ok(())
}
```

### Native MVCC replication

Embedded applications can export a checkpoint and follow it with the encrypted or
plaintext bytes of the native commit log. Open the database with
`turso::local::open_for_replication(builder).await?`. Each call to
`turso::local::connect(&db)?` creates a fresh core connection with the database's
encryption settings. It runs SQL and file operations synchronously.

Run `BEGIN`, application writes, receipt staging, and `COMMIT` or `ROLLBACK` in
order on one core connection. Other connections can read the receipt after commit. Use
a dedicated connection with `PRAGMA synchronous=FULL` and `PRAGMA fullfsync=1`
for snapshots and log reads. Use `db.connect()?` for async SQL on a separate
connection. The checkpoint, cursor, and restore protocol are described in the
[native replication guide](../../core/mvcc/replication/README.md).

### Synced Database

Sync your local database with Turso Cloud:

```rust
use turso::sync::Builder;

#[tokio::main]
async fn main() -> turso::Result<()> {
    // Create a synced database
    let db = Builder::new_remote("local.db")
        .with_remote_url("libsql://your-database.turso.io")
        .with_auth_token("your-token")
        .build()
        .await?;

    let conn = db.connect().await?;

    // Create a table and insert data
    conn.execute(
        "CREATE TABLE IF NOT EXISTS notes (id INTEGER PRIMARY KEY, content TEXT)",
        ()
    ).await?;

    conn.execute(
        "INSERT INTO notes (content) VALUES (?1)",
        ["My first synced note"]
    ).await?;

    // Push local changes to remote
    db.push().await?;

    // Pull remote changes to local
    db.pull().await?;

    Ok(())
}
```

## API Reference

### Builder

Create a new database:

```rust
let db = Builder::new_local(":memory:").build().await?;
let db = Builder::new_local("data.db").build().await?;
```

### Connection

Execute queries and statements:

```rust
// Execute SQL directly
let rows_affected = conn.execute("INSERT INTO users (name) VALUES (?1)", ["Alice"]).await?;

// Query for multiple rows
let mut rows = conn.query("SELECT * FROM users WHERE age > ?1", [18]).await?;

// Prepare statements for reuse
let mut stmt = conn.prepare("SELECT * FROM users WHERE id = ?1").await?;
let mut rows = stmt.query([42]).await?;

// Execute prepared statements
let rows_affected = stmt.execute(["Alice"]).await?;
```

### Working with Results

```rust
use futures_util::TryStreamExt;

let mut rows = conn.query("SELECT name, email FROM users", ()).await?;

while let Some(row) = rows.try_next().await? {
    let name = row.get_value(0)?.as_text().unwrap_or(&"".to_string());
    let email = row.get_value(1)?.as_text().unwrap_or(&"".to_string());
    println!("{}: {}", name, email);
}
```

### Sync API Reference

#### sync::Builder

Create a synced database that synchronizes with Turso Cloud:

```rust
use turso::sync::Builder;

let db = Builder::new_remote("local.db")       // Local database path (or ":memory:")
    .with_remote_url("libsql://db.turso.io")   // Remote URL (https://, http://, or libsql://)
    .with_auth_token("your-token")              // Authorization token
    .bootstrap_if_empty(true)                   // Download schema on first sync (default: true)
    .with_remote_encryption("base64-encoded-key", RemoteEncryptionCipher::Aes256Gcm) // Optional remote encryption
    .build()
    .await?;
```

HTTPS sync uses native root CA certificates. On Android, if native-root discovery
fails, it reads the Conscrypt APEX certificate directory when available and
nonempty, otherwise the system certificate directory. Set `SSL_CERT_FILE` or
`SSL_CERT_DIR` before building the database to use a custom CA store, including
private CAs. These overrides disable the Android directory fallback. This reads system CA
files rather than Android's Java trust manager: per-app network security
configuration and changes in the user's certificate settings are not applied.
If no valid roots can be loaded, `build()` returns an error.

#### sync::Database

Operations for synced databases:

```rust
// Push local changes to remote
db.push().await?;

// Pull remote changes (returns true if changes were applied)
let had_changes = db.pull().await?;

// Force WAL checkpoint
db.checkpoint().await?;

// Get sync statistics
let stats = db.stats().await?;
println!("Received: {} bytes", stats.network_received_bytes);
println!("Sent: {} bytes", stats.network_sent_bytes);
println!("WAL size: {} bytes", stats.main_wal_size);
```

## License

MIT

## Support

- [GitHub Issues](https://github.com/tursodatabase/turso/issues)
- [Discord Community](https://tur.so/discord)
