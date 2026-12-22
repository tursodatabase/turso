//! A passive MVCC checkpoint writes index entries in the order of the types that its
//! snapshot has. The connection that runs it can have older types.

use super::cross_schema_foreign_keys::{rows, switch_to_mvcc_journal_mode};
use super::descriptions::integrity_check;
use crate::common::TempDatabase;

/// Connection A knows the domain `d` as `old`. Connection B drops `d`, makes it again as
/// `ty` and fills a table with a key of type `d`. Then A runs a passive checkpoint.
fn check_checkpoint_by_connection_with_old_types(old: &str, ty: &str) {
    let db = TempDatabase::builder()
        .with_opts(
            turso_core::DatabaseOpts::new()
                .with_encryption(true)
                .with_experimental_mvcc_passive_checkpoint(true),
        )
        .build();
    switch_to_mvcc_journal_mode(&db);
    let a = db.connect_postgres();
    let b = db.connect_postgres();
    a.inner().disable_mvcc_auto_checkpoint().unwrap();
    b.inner().disable_mvcc_auto_checkpoint().unwrap();
    a.execute(format!("CREATE DOMAIN d AS {old}")).unwrap();
    b.execute("DROP DOMAIN d").unwrap();
    b.execute(format!("CREATE DOMAIN d AS {ty}")).unwrap();
    b.execute("CREATE TABLE t (m d PRIMARY KEY)").unwrap();
    b.execute("INSERT INTO t VALUES (10), (-1)").unwrap();
    a.inner()
        .checkpoint(turso_core::CheckpointMode::Passive {
            upper_bound_inclusive: None,
        })
        .unwrap();
    assert_eq!(rows(&b, "SELECT count(*) FROM t WHERE m = -1"), "1", "{ty}");
    assert_eq!(
        rows(&b, "SELECT m::text AS label FROM t ORDER BY m"),
        "-1 ; 10",
        "{ty}"
    );
    assert_eq!(integrity_check(&b), ["ok"], "{ty}");
}

#[test]
fn passive_checkpoint_orders_a_numeric_domain_that_the_connection_knows_as_text() {
    check_checkpoint_by_connection_with_old_types("text", "numeric");
}

#[test]
fn passive_checkpoint_orders_an_int_domain_that_the_connection_knows_as_numeric() {
    check_checkpoint_by_connection_with_old_types("numeric", "int");
}

/// Connection A has never seen the enum of the table.
#[test]
fn passive_checkpoint_orders_an_enum_that_the_connection_does_not_know() {
    let db = TempDatabase::builder()
        .with_opts(
            turso_core::DatabaseOpts::new()
                .with_encryption(true)
                .with_experimental_mvcc_passive_checkpoint(true),
        )
        .build();
    switch_to_mvcc_journal_mode(&db);
    let a = db.connect_postgres();
    let b = db.connect_postgres();
    a.inner().disable_mvcc_auto_checkpoint().unwrap();
    b.inner().disable_mvcc_auto_checkpoint().unwrap();
    // A loads its schema before B makes the enum.
    assert_eq!(rows(&a, "SELECT 1"), "1");
    b.execute("CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')")
        .unwrap();
    b.execute("CREATE TABLE t (m mood PRIMARY KEY)").unwrap();
    b.execute("INSERT INTO t VALUES ('happy'), ('sad'), ('ok')")
        .unwrap();
    a.inner()
        .checkpoint(turso_core::CheckpointMode::Passive {
            upper_bound_inclusive: None,
        })
        .unwrap();
    assert_eq!(
        rows(&b, "SELECT m::text AS label FROM t ORDER BY m"),
        "sad ; ok ; happy"
    );
    assert_eq!(rows(&b, "SELECT count(*) FROM t WHERE m = 'ok'"), "1");
    assert_eq!(integrity_check(&b), ["ok"]);
}

/// Runs `statements` on a database with the passive checkpoint, then runs two passive
/// checkpoints. Each must succeed, and before and after a reopen the values of `t.m`
/// must come in the order `expected`.
fn check_passive_checkpoint_then_reopen(statements: &[&str], expected: &str) {
    let db = TempDatabase::builder()
        .with_opts(
            turso_core::DatabaseOpts::new()
                .with_encryption(true)
                .with_experimental_mvcc_passive_checkpoint(true),
        )
        .build();
    switch_to_mvcc_journal_mode(&db);
    let conn = db.connect_postgres();
    conn.inner().disable_mvcc_auto_checkpoint().unwrap();
    for sql in statements {
        conn.execute(sql).unwrap();
    }
    for attempt in ["first", "second"] {
        let result = conn
            .inner()
            .checkpoint(turso_core::CheckpointMode::Passive {
                upper_bound_inclusive: None,
            });
        assert!(
            result.is_ok(),
            "{attempt} passive checkpoint after {statements:?}: {result:?}"
        );
    }
    assert_eq!(
        rows(&conn, "SELECT m::text AS label FROM t ORDER BY m"),
        expected
    );
    conn.close().unwrap();
    drop(conn);
    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(
        rows(&conn, "SELECT m::text AS label FROM t ORDER BY m"),
        expected,
        "after the reopen: {statements:?}"
    );
    assert_eq!(integrity_check(&conn), ["ok"], "{statements:?}");
}

/// The checkpoint knows the order of a key that is an expression.
#[test]
fn passive_checkpoint_orders_an_index_on_an_expression() {
    check_passive_checkpoint_then_reopen(
        &[
            "CREATE TABLE t (m numeric)",
            "CREATE INDEX t_m ON t ((m * 2))",
            "INSERT INTO t VALUES (10), (9), (-1), (100)",
        ],
        "-1 ; 9 ; 10 ; 100",
    );
}

/// GRANT ON SCHEMA public stores a row for the built-in schema `public`.
#[test]
fn passive_checkpoint_reads_an_enum_of_public_after_grant_on_public() {
    check_passive_checkpoint_then_reopen(
        &[
            "GRANT USAGE ON SCHEMA public TO PUBLIC",
            "CREATE TYPE mood AS ENUM ('sad', 'ok')",
            "CREATE TABLE t (m mood PRIMARY KEY)",
            "INSERT INTO t VALUES ('ok'), ('sad')",
        ],
        "sad ; ok",
    );
}

#[test]
fn passive_checkpoint_reads_an_enum_of_public_with_grant_after_the_table() {
    check_passive_checkpoint_then_reopen(
        &[
            "CREATE TYPE mood AS ENUM ('sad', 'ok')",
            "CREATE TABLE t (m mood PRIMARY KEY)",
            "INSERT INTO t VALUES ('ok'), ('sad')",
            "GRANT USAGE ON SCHEMA public TO PUBLIC",
        ],
        "sad ; ok",
    );
}

#[test]
fn passive_checkpoint_reads_an_enum_of_public_after_revoke_on_public() {
    check_passive_checkpoint_then_reopen(
        &[
            "REVOKE USAGE ON SCHEMA public FROM PUBLIC",
            "CREATE TYPE mood AS ENUM ('sad', 'ok')",
            "CREATE TABLE t (m mood PRIMARY KEY)",
            "INSERT INTO t VALUES ('ok'), ('sad')",
        ],
        "sad ; ok",
    );
}

#[test]
fn passive_checkpoint_reads_a_domain_of_public_after_grant_on_public() {
    check_passive_checkpoint_then_reopen(
        &[
            "GRANT USAGE ON SCHEMA public TO PUBLIC",
            "CREATE DOMAIN d AS int CHECK (VALUE > 0)",
            "CREATE TABLE t (m d PRIMARY KEY)",
            "INSERT INTO t VALUES (10), (2)",
        ],
        "2 ; 10",
    );
}
