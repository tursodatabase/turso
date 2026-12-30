//! Foreign keys to another schema in transaction blocks.

use super::{connect_to_users_and_profiles, rows};
use crate::common::TempDatabase;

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

// E-115: DEFERRABLE foreign key
// tursopg: SQLSTATE 0A000, a DEFERRABLE constraint is not supported.
// PostgreSQL: creates the table. A transaction can then insert a profile
// before its user, and COMMIT checks the foreign key.
#[turso_macros::test]
fn gap_e_115_tursopg_returns_wrong_result_deferrable_foreign_key_to_another_schema(
    db: TempDatabase,
) {
    // GIVEN: a `users` table in `auth`.
    let conn = db.connect_postgres();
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
