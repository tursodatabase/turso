//! Foreign keys to another schema on a connection that did not create them:
//! after the database is opened again, and on a connection that was open
//! before. Also the checks in the MVCC journal mode, and two transactions
//! that write the parent and the child table at the same time.

use super::{connect_to_users_and_profiles, rows, switch_to_mvcc_journal_mode};
use crate::common::TempDatabase;
use turso_pg::Connection;

#[turso_macros::test]
fn foreign_key_to_another_schema_is_checked_after_the_database_is_opened_again(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    // The database was closed and opened again.
    let conn = connect_to_users_and_profiles(&db);
    drop(conn);
    let db = db.reopen();
    let conn = db.connect_postgres();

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
    let conn = db.connect_postgres();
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
    let conn = db.connect_postgres();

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
    let early = db.connect_postgres();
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
    let second = db.connect_postgres();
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
    let conn = db.connect_postgres();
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

// D-57: child row inserted after another transaction deleted its parent
// The INSERT fails with SQLSTATE 40001 (serialization_failure), as in
// PostgreSQL (REPEATABLE READ): its check locks user 2 (FOR KEY SHARE in
// PostgreSQL, a row lock in tursopg), and a transaction that committed
// after the snapshot deleted that row. No profile references a missing
// user.
#[turso_macros::test]
fn gap_d_57_child_insert_after_a_concurrent_parent_delete(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth` and profile 10 of user 1 in `public`,
    // and a transaction of a second connection that has its snapshot.
    let (first, second) = connect_with_an_open_snapshot(&db);

    // WHEN: the first connection deletes user 2, who has no profile. Then
    // the transaction of the second connection inserts a profile of user 2.
    first
        .execute("DELETE FROM auth.users WHERE id = 2")
        .unwrap();
    let error = second
        .execute("INSERT INTO profiles VALUES (20, 2)")
        .unwrap_err();

    // THEN: the INSERT fails, and no profile references a missing user.
    assert_eq!(error.sqlstate, "40001");
    assert_eq!(orphan_profiles(&first), "");
}

// D-58: parent row deleted after another transaction inserted its child
// tursopg: the DELETE succeeds, and the COMMIT fails with SQLSTATE 40001
// (serialization_failure). The check of the DELETE looks for profiles in
// the snapshot of its transaction, which does not have profile 20. The
// commit finds the row lock that the INSERT took on user 2.
// PostgreSQL (REPEATABLE READ): the DELETE fails with SQLSTATE 23503,
// because its check also reads the rows that other transactions committed
// after the snapshot. In both, no profile references a missing user.
#[turso_macros::test]
fn gap_d_58_tursopg_returns_wrong_result_parent_delete_after_a_concurrent_child_insert(
    db: TempDatabase,
) {
    // GIVEN: users 1 and 2 in `auth` and profile 10 of user 1 in `public`,
    // and a transaction of a second connection that has its snapshot.
    let (first, second) = connect_with_an_open_snapshot(&db);

    // WHEN: the first connection inserts a profile of user 2. Then the
    // transaction of the second connection deletes user 2 and commits.
    first
        .execute("INSERT INTO profiles VALUES (20, 2)")
        .unwrap();
    second
        .execute("DELETE FROM auth.users WHERE id = 2")
        .unwrap();
    let error = second.execute("COMMIT").unwrap_err();

    // THEN: the COMMIT fails, and no profile references a missing user.
    assert_eq!(error.sqlstate, "40001");
    assert_eq!(orphan_profiles(&first), "");
}

// D-59: child row inserted while the delete of its parent is open
// tursopg: the INSERT succeeds at once, because a row lock does not wait
// for the transaction that deleted the row. Then the COMMIT of the DELETE
// fails with SQLSTATE 40001 (serialization_failure): of two open
// transactions, the one that commits second fails.
// PostgreSQL (REPEATABLE READ): the INSERT waits for the transaction of the
// DELETE. After its COMMIT, the INSERT fails with SQLSTATE 40001, so the
// transaction that deleted first wins. In both, no profile references a
// missing user.
#[turso_macros::test]
fn gap_d_59_tursopg_returns_wrong_result_child_insert_while_a_parent_delete_is_open(
    db: TempDatabase,
) {
    // GIVEN: users 1 and 2 in `auth` and profile 10 of user 1 in `public`,
    // and an open transaction of a second connection that deleted user 2.
    let (first, second) = connect_with_an_open_snapshot(&db);
    second
        .execute("DELETE FROM auth.users WHERE id = 2")
        .unwrap();

    // WHEN: the first connection inserts a profile of user 2. Then the
    // transaction of the second connection commits.
    first
        .execute("INSERT INTO profiles VALUES (20, 2)")
        .unwrap();
    let error = second.execute("COMMIT").unwrap_err();

    // THEN: the profile is stored, the COMMIT of the DELETE fails, and no
    // profile references a missing user.
    assert_eq!(error.sqlstate, "40001");
    assert_eq!(
        rows(&first, "SELECT count(*) FROM profiles WHERE id = 20"),
        "1"
    );
    assert_eq!(orphan_profiles(&first), "");
}

// D-60: parent row deleted while the insert of its child is open
// tursopg: the DELETE succeeds and commits, because a write does not wait
// for a row lock. Then the COMMIT of the INSERT fails with SQLSTATE 40001
// (serialization_failure): of two open transactions, the one that commits
// second fails.
// PostgreSQL (REPEATABLE READ): the DELETE waits for the transaction of the
// INSERT. After its COMMIT, the DELETE fails with SQLSTATE 23503, so the
// transaction that locked first wins. In both, no profile references a
// missing user.
#[turso_macros::test]
fn gap_d_60_tursopg_returns_wrong_result_parent_delete_while_a_child_insert_is_open(
    db: TempDatabase,
) {
    // GIVEN: users 1 and 2 in `auth` and profile 10 of user 1 in `public`,
    // and an open transaction of a second connection that inserted a
    // profile of user 2.
    let (first, second) = connect_with_an_open_snapshot(&db);
    second
        .execute("INSERT INTO profiles VALUES (20, 2)")
        .unwrap();

    // WHEN: the first connection deletes user 2. Then the transaction of
    // the second connection commits.
    first
        .execute("DELETE FROM auth.users WHERE id = 2")
        .unwrap();
    let error = second.execute("COMMIT").unwrap_err();

    // THEN: user 2 is deleted, the COMMIT of the INSERT fails, and no
    // profile references a missing user.
    assert_eq!(error.sqlstate, "40001");
    assert_eq!(
        rows(&first, "SELECT count(*) FROM auth.users WHERE id = 2"),
        "0"
    );
    assert_eq!(orphan_profiles(&first), "");
}

// As in PostgreSQL (REPEATABLE READ), an INSERT that fails with SQLSTATE
// 40001 aborts the transaction block but keeps its savepoints. ROLLBACK TO
// a savepoint from before the INSERT recovers the transaction.
#[turso_macros::test]
fn rollback_to_recovers_the_transaction_after_a_child_insert_failed_with_40001(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth` and profile 10 of user 1 in `public`,
    // and a transaction of a second connection that has its snapshot and a
    // savepoint.
    let (first, second) = connect_with_an_open_snapshot(&db);
    second.execute("SAVEPOINT before_insert").unwrap();

    // WHEN: the first connection deletes user 2. Then the transaction of the
    // second connection inserts a profile of user 2.
    first
        .execute("DELETE FROM auth.users WHERE id = 2")
        .unwrap();
    let error = second
        .execute("INSERT INTO profiles VALUES (20, 2)")
        .unwrap_err();

    // THEN: the INSERT fails, and the block rejects the next statement.
    assert_eq!(error.sqlstate, "40001");
    let error = second
        .execute("INSERT INTO profiles VALUES (11, 1)")
        .unwrap_err();
    assert_eq!(error.sqlstate, "25P02");

    // AND: after ROLLBACK TO, the transaction writes and commits.
    second.execute("ROLLBACK TO before_insert").unwrap();
    second
        .execute("INSERT INTO profiles VALUES (11, 1)")
        .unwrap();
    second.execute("COMMIT").unwrap();
    assert_eq!(
        rows(&first, "SELECT id, user_id FROM profiles ORDER BY id"),
        "10|1 ; 11|1"
    );
}

/// Two connections to a database in the MVCC journal mode, with users 1
/// and 2 in `auth` and profile 10 of user 1 in `public`. The second
/// connection has an open REPEATABLE READ transaction that has read
/// `auth.users`, so it has its snapshot.
fn connect_with_an_open_snapshot(db: &TempDatabase) -> (Connection, Connection) {
    switch_to_mvcc_journal_mode(db);
    let first = connect_to_users_and_profiles(db);
    let second = db.connect_postgres();
    // The second connection checks foreign keys, so the gaps above are
    // about the snapshot and not about a check that does not run.
    let error = second
        .execute("INSERT INTO profiles VALUES (21, 99)")
        .unwrap_err();
    assert_eq!(error.sqlstate, "23503");
    second
        .execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        .unwrap();
    assert_eq!(rows(&second, "SELECT count(*) FROM auth.users"), "2");
    (first, second)
}

/// The profiles whose user does not exist, as `rows` gives them.
fn orphan_profiles(conn: &Connection) -> String {
    rows(
        conn,
        "SELECT p.id, p.user_id FROM profiles p
         WHERE NOT EXISTS (SELECT 1 FROM auth.users u WHERE u.id = p.user_id)",
    )
}
