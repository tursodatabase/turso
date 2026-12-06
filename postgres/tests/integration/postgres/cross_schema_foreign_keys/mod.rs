//! Foreign keys between tables of different schemas of one database, for
//! example from `public.profiles` to `auth.users`.
//!
//! A PostgreSQL session of tursopg does not check foreign keys yet. That is
//! gap D-01 in `conformance/pg-sqltests/gaps/errors.sqltest`. Gap E-38 in
//! `ddl-catalog.sqltest` is the same gap for a foreign key between schemas.
//! Each test here turns the checks on with `connect_with_foreign_keys`.
//!
//! Each test has three parts. `GIVEN` is the state before the statement under
//! test, `WHEN` is that statement, and `THEN` is its result.
//!
//! A test asserts the PostgreSQL 18 result. A test of an open gap is named
//! `gap_<id>_tursopg_returns_wrong_result_<short_title>` and asserts the
//! current wrong tursopg result. The comment above it gives the gap ID with a
//! title, and then the PostgreSQL result. When you fix a gap, its test fails:
//! change the assert to the PostgreSQL result and remove
//! `tursopg_returns_wrong_result` from the name. See
//! postgres/CONTRIBUTING.md.
//!
//! For some foreign key errors, tursopg gives the PostgreSQL SQLSTATE with
//! the message of SQLite. That is not a gap, because the SQLSTATE decides.
//! Four tests in `child_writes.rs` and `parent_writes.rs` assert the message
//! of tursopg, with the PostgreSQL message in a comment above them. When
//! tursopg gives the PostgreSQL message, these tests fail: change their
//! asserts. The other tests assert only the SQLSTATE of such an error.
//!
//! Run the tests with
//! `cargo test -p turso_pg_tests --test integration_tests cross_schema_foreign_keys::`.

mod catalog;
mod child_writes;
mod connections;
mod declarations;
mod parent_writes;
mod referential_actions;
mod roles_and_row_security;
mod schema_changes;
mod self_references;
mod transactions;

use crate::common::TempDatabase;
use turso_core::Value;
use turso_pg::Connection;

/// A connection that checks foreign keys, to a database where
/// `public.profiles (user_id)` references `auth.users (id)`. The database has
/// users 1 and 2, and profile 10 of user 1.
fn connect_to_users_and_profiles(db: &TempDatabase) -> Connection {
    let conn = connect_with_foreign_keys(db);
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE TABLE auth.users (id int PRIMARY KEY, email text);
         CREATE TABLE profiles (id int PRIMARY KEY, user_id int REFERENCES auth.users (id));
         INSERT INTO auth.users VALUES (1, 'ada@example.com'), (2, 'bob@example.com');
         INSERT INTO profiles VALUES (10, 1);",
    )
    .unwrap();
    conn
}

/// A connection that checks foreign keys. Remove the call that turns the
/// checks on when the PostgreSQL frontend checks foreign keys by default.
pub(super) fn connect_with_foreign_keys(db: &TempDatabase) -> Connection {
    let conn = db.connect_postgres();
    conn.inner().set_foreign_keys_enabled(true);
    conn
}

/// Puts the database in the MVCC journal mode.
pub(super) fn switch_to_mvcc_journal_mode(db: &TempDatabase) {
    let conn = db.connect_postgres();
    conn.inner()
        .pragma_update("journal_mode", "'mvcc'")
        .unwrap();
    assert!(db.db.mvcc_enabled(), "the journal mode is not MVCC");
}

/// The rows that `sql` returns, as text: the rows are joined by ` ; ` and the
/// cells of a row by `|`. NULL is `NULL`.
pub(super) fn rows(conn: &Connection, sql: &str) -> String {
    let rows = conn.prepare(sql).unwrap().run_collect_rows().unwrap();
    rows.iter()
        .map(|row| {
            let cells: Vec<String> = row
                .iter()
                .map(|value| match value {
                    Value::Null => "NULL".to_owned(),
                    value => value.to_string(),
                })
                .collect();
            cells.join("|")
        })
        .collect::<Vec<_>>()
        .join(" ; ")
}
