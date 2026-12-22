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

/// SPIKE: a table with NULL in `sqlite_schema.sql` survives checkpoints that run
/// between changes of its columns, by a connection that never saw those changes.
#[test]
fn tables_of_catalog_rows_survive_checkpoints_and_reopens() {
    use turso_core::CheckpointMode::{Passive, Truncate};
    let upper_bound_inclusive = None;
    for (first, second) in [
        (
            Some(Passive {
                upper_bound_inclusive,
            }),
            Some(Passive {
                upper_bound_inclusive,
            }),
        ),
        (
            Some(Truncate {
                upper_bound_inclusive,
            }),
            Some(Truncate {
                upper_bound_inclusive,
            }),
        ),
        (
            Some(Passive {
                upper_bound_inclusive,
            }),
            Some(Truncate {
                upper_bound_inclusive,
            }),
        ),
        (
            Some(Truncate {
                upper_bound_inclusive,
            }),
            Some(Passive {
                upper_bound_inclusive,
            }),
        ),
        (
            Some(Passive {
                upper_bound_inclusive,
            }),
            None,
        ),
        (
            Some(Truncate {
                upper_bound_inclusive,
            }),
            None,
        ),
        (
            None,
            Some(Passive {
                upper_bound_inclusive,
            }),
        ),
    ] {
        let label = format!("{first:?} then {second:?}");
        let mut db = TempDatabase::builder()
            .with_opts(
                turso_core::DatabaseOpts::new()
                    .with_encryption(true)
                    .with_experimental_mvcc_passive_checkpoint(true),
            )
            .build();
        switch_to_mvcc_journal_mode(&db);
        let ddl = [
            vec![
                "CREATE TYPE mood AS ENUM ('sad', 'ok')",
                "CREATE TABLE t (a int, b text NOT NULL, m mood)",
                "CREATE INDEX t_m ON t (m)",
                "INSERT INTO t VALUES (1, 'x', 'ok'), (2, 'y', 'sad')",
                "CREATE TABLE gone (z int)",
            ],
            vec![
                "ALTER TABLE t DROP COLUMN a",
                "ALTER TABLE t ADD COLUMN c bigint",
                "ALTER TABLE t RENAME COLUMN b TO bb",
                "ALTER TABLE t RENAME TO u",
                "DROP TABLE gone",
                "CREATE TABLE gone (q mood, z text)",
                "INSERT INTO u VALUES ('w', 'ok', 7)",
                "INSERT INTO gone VALUES ('ok', 'new')",
            ],
        ];
        for (statements, mode) in ddl.iter().zip([first, second]) {
            {
                let a = db.connect_postgres();
                let b = db.connect_postgres();
                a.inner().disable_mvcc_auto_checkpoint().unwrap();
                b.inner().disable_mvcc_auto_checkpoint().unwrap();
                assert_eq!(rows(&a, "SELECT 1"), "1");
                for sql in statements {
                    b.execute(sql)
                        .unwrap_or_else(|e| panic!("{label}: {sql}: {e}"));
                }
                if let Some(mode) = mode {
                    a.inner()
                        .checkpoint(mode)
                        .unwrap_or_else(|e| panic!("{label}: {e}"));
                }
                assert_eq!(integrity_check(&b), ["ok"], "{label}");
                a.close().unwrap();
                b.close().unwrap();
            }
            db = db.reopen();
        }
        let conn = db.connect_postgres();
        assert_eq!(
            rows(&conn, "SELECT count(*) FROM u WHERE m = 'ok'"),
            "2",
            "{label}"
        );
        assert_eq!(
            rows(&conn, "SELECT bb FROM u ORDER BY bb"),
            "w ; x ; y",
            "{label}"
        );
        assert_eq!(
            rows(&conn, "SELECT c FROM u WHERE bb = 'w'"),
            "7",
            "{label}"
        );
        assert_eq!(
            rows(&conn, "SELECT z FROM gone WHERE q = 'ok'"),
            "new",
            "{label}"
        );
        assert_eq!(integrity_check(&conn), ["ok"], "{label}");
        for table in ["u", "gone"] {
            let schema = conn.inner().current_schema();
            let table = schema
                .get_btree_table(turso_core::NamespaceId::new(2200), table)
                .unwrap();
            assert!(table.stored_as_rows, "{label}");
        }
    }
}
