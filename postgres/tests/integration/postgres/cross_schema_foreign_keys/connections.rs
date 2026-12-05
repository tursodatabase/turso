//! Foreign keys to another schema on a connection that did not create them:
//! after the database is opened again, and on a connection that was open
//! before. Also the checks in the MVCC journal mode.

use super::{connect_to_users_and_profiles, connect_with_foreign_keys, rows};
use crate::common::TempDatabase;

#[turso_macros::test]
fn foreign_key_to_another_schema_is_checked_after_the_database_is_opened_again(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    // The database was closed and opened again.
    let conn = connect_to_users_and_profiles(&db);
    drop(conn);
    let db = db.reopen();
    let conn = connect_with_foreign_keys(&db);

    // WHEN: a profile of user 99, who does not exist, is inserted.
    let error = conn
        .execute("INSERT INTO profiles VALUES (11, 99)")
        .unwrap_err();

    // THEN: the insert fails and names the foreign key and the missing key.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.message,
        r#"insert or update on table "profiles" violates foreign key constraint "profiles_user_id_fkey""#
    );
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (user_id)=(99) is not present in table "users"."#)
    );
}

#[turso_macros::test]
fn on_delete_cascade_into_another_schema_runs_after_the_database_is_opened_again(db: TempDatabase) {
    // GIVEN: a profile in `public` that references user 1 in `auth` with
    // `ON DELETE CASCADE`. The database was closed and opened again.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE TABLE auth.users (id int PRIMARY KEY);
         CREATE TABLE profiles (
             id int PRIMARY KEY,
             user_id int REFERENCES auth.users (id) ON DELETE CASCADE
         );
         INSERT INTO auth.users VALUES (1);
         INSERT INTO profiles VALUES (10, 1);",
    )
    .unwrap();
    drop(conn);
    let db = db.reopen();
    let conn = connect_with_foreign_keys(&db);

    // WHEN: user 1 is deleted.
    conn.execute("DELETE FROM auth.users WHERE id = 1").unwrap();

    // THEN: the profile is gone.
    assert_eq!(rows(&conn, "SELECT count(*) FROM profiles"), "0");
}

#[turso_macros::test]
fn foreign_key_to_another_schema_is_checked_on_a_connection_that_was_open_before_it(
    db: TempDatabase,
) {
    // GIVEN: a connection that was open before another connection created
    // `auth.users` with users 1 and 2, and `profiles` with profile 10 of
    // user 1.
    let early = connect_with_foreign_keys(&db);
    let creator = connect_to_users_and_profiles(&db);

    // WHEN: the first connection inserts a profile of user 99, who does not
    // exist.
    let error = early
        .execute("INSERT INTO profiles VALUES (11, 99)")
        .unwrap_err();

    // THEN: the insert fails and stores no row.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (user_id)=(99) is not present in table "users"."#)
    );
    assert_eq!(rows(&creator, "SELECT id, user_id FROM profiles"), "10|1");
}

#[turso_macros::test]
fn row_that_another_connection_committed_in_another_schema_is_a_parent(db: TempDatabase) {
    // GIVEN: two connections to a database with users 1 and 2 in `auth`.
    // The first connection has inserted user 3.
    let first = connect_to_users_and_profiles(&db);
    let second = connect_with_foreign_keys(&db);
    first
        .execute("INSERT INTO auth.users VALUES (3, 'cy@example.com')")
        .unwrap();

    // WHEN: the second connection inserts a profile of user 3.
    second
        .execute("INSERT INTO profiles VALUES (30, 3)")
        .unwrap();

    // THEN: the profile is stored, and the first connection sees it.
    assert_eq!(
        rows(&first, "SELECT id, user_id FROM profiles ORDER BY id"),
        "10|1 ; 30|3"
    );
}

#[turso_macros::test]
fn foreign_key_to_another_schema_is_checked_in_mvcc_journal_mode(db: TempDatabase) {
    // GIVEN: a database in the MVCC journal mode, with users 1 and 2 in
    // `auth` and profile 10 of user 1 in `public`.
    switch_to_mvcc_journal_mode(&db);
    let conn = connect_to_users_and_profiles(&db);

    // WHEN: a profile of user 99, who does not exist, is inserted.
    let error = conn
        .execute("INSERT INTO profiles VALUES (11, 99)")
        .unwrap_err();

    // THEN: the insert fails and stores no row.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (user_id)=(99) is not present in table "users"."#)
    );
    assert_eq!(rows(&conn, "SELECT id, user_id FROM profiles"), "10|1");
}

#[turso_macros::test]
fn on_delete_cascade_into_another_schema_is_committed_in_mvcc_journal_mode(db: TempDatabase) {
    // GIVEN: a database in the MVCC journal mode. A profile in `public`
    // references user 1 in `auth` with `ON DELETE CASCADE`.
    switch_to_mvcc_journal_mode(&db);
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE TABLE auth.users (id int PRIMARY KEY);
         CREATE TABLE profiles (
             id int PRIMARY KEY,
             user_id int REFERENCES auth.users (id) ON DELETE CASCADE
         );
         INSERT INTO auth.users VALUES (1), (2);
         INSERT INTO profiles VALUES (10, 1);",
    )
    .unwrap();

    // WHEN: one transaction inserts a profile of user 2 and deletes user 1.
    conn.execute(
        "BEGIN;
         INSERT INTO profiles VALUES (12, 2);
         DELETE FROM auth.users WHERE id = 1;
         COMMIT;",
    )
    .unwrap();

    // THEN: the profile of user 1 is gone, and the new profile is stored.
    assert_eq!(rows(&conn, "SELECT id, user_id FROM profiles"), "12|2");
}

/// Puts the database in the MVCC journal mode.
fn switch_to_mvcc_journal_mode(db: &TempDatabase) {
    let conn = db.connect_postgres();
    conn.inner()
        .pragma_update("journal_mode", "'mvcc'")
        .unwrap();
    assert!(db.db.mvcc_enabled(), "the journal mode is not MVCC");
}
