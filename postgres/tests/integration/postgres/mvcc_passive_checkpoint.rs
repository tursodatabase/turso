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
