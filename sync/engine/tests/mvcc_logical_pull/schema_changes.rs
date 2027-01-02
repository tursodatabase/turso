//! The other schema change tests are in `testing/synctest/tests/mvcc-schema-changes.synctest`.
//! The tests here start a new replica from an older checkpoint of the server, or accept a
//! pull that fails, which a `.synctest` file cannot do.

use std::sync::Arc;

use turso_sync_engine::Result;

use crate::harness::{database_opts, InProcessServer, Remote, Replica};

/// A new replica starts from a checkpoint of the server before the change of
/// `redefine-generated-columns-around-regular-column-in-one-transaction` in
/// `mvcc-schema-changes.synctest`, and replays the change from the log. It must
/// be the same as the server.
#[test]
fn new_replica_replays_generated_columns_re_added_around_regular_column() -> Result<()> {
    let setup = [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, k TEXT AS (lower(a)), x TEXT, u TEXT AS (k || '!'))",
        "INSERT INTO t (id, a, x) VALUES (1, 'Aa', 'x1')",
    ];
    let checkpoint = Remote::new(&setup)?;
    let remote = Remote::new(&setup)?;
    // A bootstrap checkpoints the remote, so its log holds only the change.
    remote.bootstrap_replica()?;
    remote.execute_transaction(&[
        "ALTER TABLE t DROP COLUMN u",
        "ALTER TABLE t DROP COLUMN k",
        "ALTER TABLE t ADD COLUMN k TEXT AS (upper(a))",
        "ALTER TABLE t ADD COLUMN u TEXT AS (k || '!')",
    ])?;

    let replica = open_new_replica(&remote, checkpoint)?;
    assert_eq!(replica.snapshot()?, remote.snapshot()?);
    Ok(())
}

const TABLE_WITH_GENERATED_COLUMN_AND_INDEXED_USER: &[&str] = &[
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, k TEXT AS (lower(a)), u TEXT AS (k || '!'))",
    "CREATE INDEX t_u ON t (u)",
    "INSERT INTO t (id, a) VALUES (1, 'Aa')",
];

/// Changes the expression of `k`. Core refuses to drop `k` while `u` uses it,
/// so the remote drops the index of `u` and `u` first, and adds them again
/// last, with the same definitions.
const REDEFINE_GENERATED_COLUMN_AND_ITS_INDEXED_USER: &[&str] = &[
    "DROP INDEX t_u",
    "ALTER TABLE t DROP COLUMN u",
    "ALTER TABLE t DROP COLUMN k",
    "ALTER TABLE t ADD COLUMN k TEXT AS (upper(a))",
    "ALTER TABLE t ADD COLUMN u TEXT AS (k || '!')",
    "CREATE INDEX t_u ON t (u)",
];

/// As `redefine-generated-column-and-its-indexed-user-in-one-transaction` in
/// `mvcc-schema-changes.synctest`, for a new replica that starts from a
/// checkpoint of the server before the change and replays the change from the
/// log.
#[test]
fn new_replica_replays_redefined_generated_column_and_its_indexed_user() -> Result<()> {
    let checkpoint = Remote::new(TABLE_WITH_GENERATED_COLUMN_AND_INDEXED_USER)?;
    let remote = Remote::new(TABLE_WITH_GENERATED_COLUMN_AND_INDEXED_USER)?;
    // A bootstrap checkpoints the remote, so its log holds only the change.
    remote.bootstrap_replica()?;
    remote.execute_transaction(REDEFINE_GENERATED_COLUMN_AND_ITS_INDEXED_USER)?;

    let replica = open_new_replica(&remote, checkpoint)?;
    assert_eq!(replica.snapshot()?, remote.snapshot()?);
    Ok(())
}

/// Opens a new replica that starts from `checkpoint`, a database with the state
/// of the server at its last checkpoint, and replays the log of `remote`.
fn open_new_replica(remote: &Arc<Remote>, checkpoint: Arc<Remote>) -> Result<Replica> {
    Replica::open(
        &Arc::new(tempfile::tempdir()?),
        InProcessServer::with_bootstrap_base(remote.clone(), checkpoint),
        database_opts(),
    )
}

/// The remote renames `wand` to `wand_wood`, and then `house` to `wand`. The
/// replica matches the columns by position, so it takes `house` as dropped,
/// and `motto`, which uses `house`, as renamed to `wand_wood`.
#[test]
fn rename_chain_beside_generated_column_keeps_values() -> Result<()> {
    assert_pulls_keep_values(
        r#"CREATE TABLE "muggles-in-london" (
            id TEXT PRIMARY KEY,
            house TEXT,
            wand TEXT,
            motto TEXT AS (house || '!')
        )"#,
        &[
            r#"ALTER TABLE "muggles-in-london" RENAME COLUMN wand TO wand_wood"#,
            r#"ALTER TABLE "muggles-in-london" RENAME COLUMN house TO wand"#,
        ],
    )
}

/// The remote renames `wand` to `wand_key`, which was a generated column, and
/// then `house` to `wand`. The replica matches the columns by position, so it
/// takes `house` as dropped and keeps the generated `wand_key` where the
/// remote has the regular `wand_key`.
#[test]
fn rename_chain_onto_generated_column_keeps_values() -> Result<()> {
    assert_pulls_keep_values(
        r#"CREATE TABLE "muggles-in-london" (
            id TEXT PRIMARY KEY,
            house TEXT,
            wand TEXT,
            wand_key TEXT AS (id || '-key'),
            motto TEXT AS (upper(house))
        )"#,
        &[
            r#"ALTER TABLE "muggles-in-london" DROP COLUMN motto"#,
            r#"ALTER TABLE "muggles-in-london" DROP COLUMN wand_key"#,
            r#"ALTER TABLE "muggles-in-london" RENAME COLUMN wand TO wand_key"#,
            r#"ALTER TABLE "muggles-in-london" RENAME COLUMN house TO wand"#,
            r#"ALTER TABLE "muggles-in-london" ADD COLUMN motto TEXT AS (upper(wand))"#,
        ],
    )
}

/// The remote drops every column but `id`, and adds `wand` again as a
/// generated column. The replica matches `wand` by name, so it keeps the
/// regular `wand` where the remote has the generated `wand`.
#[test]
fn regular_column_added_again_as_generated_column_keeps_values() -> Result<()> {
    assert_pulls_keep_values(
        r#"CREATE TABLE "muggles-in-london" (
            id TEXT PRIMARY KEY,
            house TEXT,
            wand TEXT,
            motto TEXT AS (upper(house))
        )"#,
        &[
            r#"ALTER TABLE "muggles-in-london" DROP COLUMN motto"#,
            r#"ALTER TABLE "muggles-in-london" DROP COLUMN house"#,
            r#"ALTER TABLE "muggles-in-london" DROP COLUMN wand"#,
            r#"ALTER TABLE "muggles-in-london" ADD COLUMN wand TEXT AS (id || '-wand')"#,
            r#"ALTER TABLE "muggles-in-london" ADD COLUMN motto TEXT AS (id || '!')"#,
        ],
    )
}

/// The remote drops every column but `id`, and adds a new generated column
/// `wand_key`. The replica matches the columns by position, so it takes
/// `house` as renamed to the regular `wand_key`.
#[test]
fn new_generated_column_matched_by_position_keeps_values() -> Result<()> {
    assert_pulls_keep_values(
        r#"CREATE TABLE "muggles-in-london" (
            id TEXT PRIMARY KEY,
            house TEXT,
            wand TEXT,
            motto TEXT AS (upper(wand))
        )"#,
        &[
            r#"ALTER TABLE "muggles-in-london" DROP COLUMN motto"#,
            r#"ALTER TABLE "muggles-in-london" DROP COLUMN wand"#,
            r#"ALTER TABLE "muggles-in-london" DROP COLUMN house"#,
            r#"ALTER TABLE "muggles-in-london" ADD COLUMN wand_key TEXT AS (id || '-key')"#,
            r#"ALTER TABLE "muggles-in-london" ADD COLUMN motto TEXT AS (id || '!')"#,
        ],
    )
}

/// The remote drops `wand`, and renames `house` to `wand`. The replica matches
/// the columns by position, so it takes `house` as dropped and keeps its own
/// `wand`, which has another type than the remote `wand`.
#[test]
fn rename_used_column_to_dropped_name_keeps_values() -> Result<()> {
    assert_pulls_keep_values(
        r#"CREATE TABLE "muggles-in-london" (
            id TEXT PRIMARY KEY,
            house TEXT,
            wand INT,
            motto TEXT AS (house || '!')
        )"#,
        &[
            r#"ALTER TABLE "muggles-in-london" DROP COLUMN wand"#,
            r#"ALTER TABLE "muggles-in-london" RENAME COLUMN house TO wand"#,
        ],
    )
}

/// Bootstraps a replica of a remote that created the table with `create_table`
/// and inserted a row. Then the remote runs `transaction`, and the replica
/// pulls. Then the remote inserts another row, and the replica pulls again.
/// A pull can fail, but after a pull that succeeds the replica must have the
/// schema and the values of the remote.
fn assert_pulls_keep_values(create_table: &str, transaction: &[&str]) -> Result<()> {
    let remote = Remote::new(&[
        create_table,
        r#"INSERT INTO "muggles-in-london" (id, house, wand) VALUES ('a', 'Gryffindor', 'Holly')"#,
    ])?;
    let replica = remote.bootstrap_replica()?;

    remote.execute_transaction(transaction)?;
    if replica.pull().is_ok() {
        assert_eq!(replica.snapshot()?, remote.snapshot()?);
    }
    remote.execute_transaction(&[r#"INSERT INTO "muggles-in-london" (id) VALUES ('b')"#])?;
    if replica.pull().is_ok() {
        assert_eq!(replica.snapshot()?, remote.snapshot()?);
    }
    Ok(())
}

#[test]
fn pull_after_unpushed_drop_table() -> Result<()> {
    let remote = Remote::new(&["CREATE TABLE r (x)", "CREATE TABLE t (x)"])?;
    let replica = remote.bootstrap_replica()?;

    replica.execute("DROP TABLE t")?;
    remote.execute_transaction(&["INSERT INTO r VALUES (1)"])?;
    replica.pull()?;
    replica.pull()?;

    let expected = Remote::new(&["CREATE TABLE r (x)", "INSERT INTO r VALUES (1)"])?;
    assert_eq!(replica.snapshot()?, expected.snapshot()?);
    Ok(())
}

#[test]
fn pull_keeps_unpushed_local_drops() -> Result<()> {
    let remote = Remote::new(&[
        "CREATE TABLE r (x)",
        "CREATE INDEX \"r x\" ON r (x)",
        "CREATE TABLE t (x, \"select\", z)",
        "CREATE TABLE \"order\" (x)",
        "CREATE VIEW \"v-1\" AS SELECT x FROM r",
        "CREATE TRIGGER \"from\" AFTER INSERT ON r BEGIN SELECT new.x; END",
    ])?;
    let replica = remote.bootstrap_replica()?;

    replica.execute("DROP INDEX \"r x\"")?;
    replica.execute("DROP VIEW \"v-1\"")?;
    replica.execute("ALTER TABLE t DROP COLUMN z")?;
    replica.execute("ALTER TABLE t DROP COLUMN \"select\"")?;
    replica.execute("DROP TABLE \"order\"")?;
    replica.execute("DROP TRIGGER \"from\"")?;
    remote.execute_transaction(&["INSERT INTO r VALUES (1)"])?;
    replica.pull()?;
    remote.execute_transaction(&["INSERT INTO r VALUES (2)"])?;
    replica.pull()?;
    replica.pull()?;

    let expected = Remote::new(&[
        "CREATE TABLE r (x)",
        "CREATE TABLE t (x)",
        "INSERT INTO r VALUES (1)",
        "INSERT INTO r VALUES (2)",
    ])?;
    assert_eq!(replica.snapshot()?, expected.snapshot()?);
    Ok(())
}
