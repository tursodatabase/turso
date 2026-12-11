//! Foreign keys to another schema in transaction blocks.

use super::{connect_to_users_and_profiles, connect_with_foreign_keys, rows};
use crate::common::TempDatabase;

#[turso_macros::test]
fn parent_and_child_of_two_schemas_inserted_in_one_transaction_are_committed(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    let conn = connect_to_users_and_profiles(&db);

    // WHEN: one transaction inserts user 3 and then a profile of user 3.
    conn.execute(
        "BEGIN;
         INSERT INTO auth.users VALUES (3, 'cy@example.com');
         INSERT INTO profiles VALUES (30, 3);
         COMMIT;",
    )
    .unwrap();

    // THEN: the user and the profile are stored.
    assert_eq!(
        rows(&conn, "SELECT id FROM auth.users ORDER BY id"),
        "1 ; 2 ; 3"
    );
    assert_eq!(
        rows(&conn, "SELECT id, user_id FROM profiles ORDER BY id"),
        "10|1 ; 30|3"
    );
}

#[turso_macros::test]
fn child_and_then_parent_deleted_in_one_transaction_are_committed(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    let conn = connect_to_users_and_profiles(&db);

    // WHEN: one transaction deletes the profile of user 1 and then user 1.
    conn.execute(
        "BEGIN;
         DELETE FROM profiles WHERE user_id = 1;
         DELETE FROM auth.users WHERE id = 1;
         COMMIT;",
    )
    .unwrap();

    // THEN: the profile and the user are gone.
    assert_eq!(rows(&conn, "SELECT count(*) FROM profiles"), "0");
    assert_eq!(rows(&conn, "SELECT id FROM auth.users"), "2");
}

#[turso_macros::test]
fn foreign_key_error_aborts_the_transaction_block(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and an open transaction that has
    // inserted user 3.
    let conn = connect_to_users_and_profiles(&db);
    conn.execute(
        "BEGIN;
         INSERT INTO auth.users VALUES (3, 'cy@example.com');",
    )
    .unwrap();

    // WHEN: the transaction inserts a profile of user 99, who does not exist.
    let error = conn
        .execute("INSERT INTO profiles VALUES (11, 99)")
        .unwrap_err();

    // THEN: the insert fails, the transaction refuses the next statement, and
    // the rollback removes user 3.
    assert_eq!(error.sqlstate, "23503");
    let next = conn
        .execute("INSERT INTO profiles VALUES (12, 3)")
        .unwrap_err();
    assert_eq!(next.sqlstate, "25P02");
    conn.execute("ROLLBACK").unwrap();
    assert_eq!(
        rows(&conn, "SELECT id FROM auth.users ORDER BY id"),
        "1 ; 2"
    );
}

#[turso_macros::test]
fn rollback_to_a_savepoint_recovers_from_a_foreign_key_error(db: TempDatabase) {
    // GIVEN: an open transaction that has inserted user 3 and set a
    // savepoint. After the savepoint, an insert of a profile of user 99, who
    // does not exist, has failed.
    let conn = connect_to_users_and_profiles(&db);
    conn.execute(
        "BEGIN;
         INSERT INTO auth.users VALUES (3, 'cy@example.com');
         SAVEPOINT before_profile;",
    )
    .unwrap();
    conn.execute("INSERT INTO profiles VALUES (11, 99)")
        .unwrap_err();

    // WHEN: the transaction rolls back to the savepoint, inserts a profile of
    // user 3, and commits.
    conn.execute(
        "ROLLBACK TO SAVEPOINT before_profile;
         INSERT INTO profiles VALUES (11, 3);
         COMMIT;",
    )
    .unwrap();

    // THEN: user 3 and the profile are stored.
    assert_eq!(
        rows(&conn, "SELECT id, user_id FROM profiles ORDER BY id"),
        "10|1 ; 11|3"
    );
}

#[turso_macros::test]
fn rollback_restores_the_rows_that_a_cascade_deleted_in_another_schema(db: TempDatabase) {
    // GIVEN: a profile in `public` that references user 1 in `auth` with
    // `ON DELETE CASCADE`, and an open transaction that has deleted user 1.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE TABLE auth.users (id int PRIMARY KEY);
         CREATE TABLE profiles (
             id int PRIMARY KEY,
             user_id int REFERENCES auth.users (id) ON DELETE CASCADE
         );
         INSERT INTO auth.users VALUES (1);
         INSERT INTO profiles VALUES (10, 1);
         BEGIN;
         DELETE FROM auth.users WHERE id = 1;",
    )
    .unwrap();

    // WHEN: the transaction rolls back.
    conn.execute("ROLLBACK").unwrap();

    // THEN: the user and the profile are there again.
    assert_eq!(rows(&conn, "SELECT id FROM auth.users"), "1");
    assert_eq!(rows(&conn, "SELECT id, user_id FROM profiles"), "10|1");
}

// E-115: DEFERRABLE foreign key
// tursopg: SQLSTATE 0A000, a DEFERRABLE constraint is not supported.
// PostgreSQL: creates the table. A transaction can then insert a profile
// before its user, and COMMIT checks the foreign key.
#[turso_macros::test]
fn gap_e_115_tursopg_returns_wrong_result_deferrable_foreign_key_to_another_schema(
    db: TempDatabase,
) {
    // GIVEN: a `users` table in `auth`.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE TABLE auth.users (id int PRIMARY KEY);",
    )
    .unwrap();

    // WHEN: a table is created with a foreign key to `auth.users` that is
    // `DEFERRABLE INITIALLY DEFERRED`.
    let error = conn
        .execute(
            "CREATE TABLE profiles (
                 id int PRIMARY KEY,
                 user_id int REFERENCES auth.users (id) DEFERRABLE INITIALLY DEFERRED
             )",
        )
        .unwrap_err();

    // THEN: the statement is refused and creates no table.
    assert_eq!(error.sqlstate, "0A000");
    assert_eq!(
        rows(
            &conn,
            "SELECT count(*) FROM pg_class WHERE relname = 'profiles'"
        ),
        "0"
    );
}
