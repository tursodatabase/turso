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
// tursopg: the INSERT succeeds, and the COMMIT fails with SQLSTATE 40001
// (serialization_failure). The check of the INSERT reads user 2 in the
// snapshot of its transaction, and COMMIT finds that another transaction
// deleted user 2 after that snapshot.
// PostgreSQL (REPEATABLE READ): the INSERT fails with SQLSTATE 40001,
// because its check locks user 2 with FOR KEY SHARE, and a transaction that
// committed after the snapshot deleted that row. In both, no profile
// references a missing user.
#[turso_macros::test]
fn gap_d_57_tursopg_returns_wrong_result_child_insert_after_a_concurrent_parent_delete(
    db: TempDatabase,
) {
    // GIVEN: users 1 and 2 in `auth` and profile 10 of user 1 in `public`,
    // and a transaction of a second connection that has its snapshot.
    let (first, second) = connect_with_an_open_snapshot(&db);

    // WHEN: the first connection deletes user 2, who has no profile. Then
    // the transaction of the second connection inserts a profile of user 2
    // and commits.
    first
        .execute("DELETE FROM auth.users WHERE id = 2")
        .unwrap();
    second
        .execute("INSERT INTO profiles VALUES (20, 2)")
        .unwrap();
    let error = second.execute("COMMIT").unwrap_err();

    // THEN: the COMMIT fails, and no profile references a missing user.
    assert_eq!(error.sqlstate, "40001");
    assert_eq!(
        error.message,
        "could not serialize access due to read/write dependencies among transactions"
    );
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Another transaction changed table "users", which this transaction read."#)
    );
    assert_eq!(orphan_profiles(&first), "");
}

// D-58: parent row deleted after another transaction inserted its child
// tursopg: the DELETE succeeds, and the COMMIT fails with SQLSTATE 40001
// (serialization_failure). The check of the DELETE looks for profiles in
// the snapshot of its transaction, which does not have profile 20. COMMIT
// finds that another transaction inserted profile 20 after that snapshot.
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
// tursopg: the INSERT succeeds at once, because no statement waits for
// another transaction. Then the COMMIT of the DELETE fails with SQLSTATE
// 40001 (serialization_failure): of two transactions that conflict, the
// one that commits second fails.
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
// tursopg: the DELETE succeeds and commits, because no statement waits for
// another transaction. Then the COMMIT of the INSERT fails with SQLSTATE
// 40001 (serialization_failure): of two transactions that conflict, the
// one that commits second fails.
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

// D-61: child row inserted while a TRUNCATE of its parent table is open
// tursopg: the INSERT succeeds at once, because no statement waits for
// another transaction. Then the COMMIT of the TRUNCATE fails with SQLSTATE
// 40001 (serialization_failure): of two transactions that conflict, the one
// that commits second fails.
// PostgreSQL: TRUNCATE takes an ACCESS EXCLUSIVE lock on both tables, so the
// INSERT waits for its transaction. After the COMMIT, the INSERT fails with
// SQLSTATE 23503. In both, no profile references a missing user.
#[turso_macros::test]
fn gap_d_61_tursopg_returns_wrong_result_child_insert_while_a_truncate_is_open(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth` and profile 10 of user 1 in `public`,
    // and an open transaction of a second connection that truncated both
    // tables.
    let (first, second) = connect_with_an_open_snapshot(&db);
    second.execute("TRUNCATE auth.users, profiles").unwrap();

    // WHEN: the first connection inserts a profile of user 2. Then the
    // transaction of the second connection commits.
    first
        .execute("INSERT INTO profiles VALUES (20, 2)")
        .unwrap();
    let error = second.execute("COMMIT").unwrap_err();

    // THEN: the profile is stored, the COMMIT of the TRUNCATE fails, and no
    // profile references a missing user.
    assert_eq!(error.sqlstate, "40001");
    assert_eq!(
        rows(&first, "SELECT id, user_id FROM profiles ORDER BY id"),
        "10|1 ; 20|2"
    );
    assert_eq!(orphan_profiles(&first), "");
}

// The same gap as D-61, for a table that references itself.
#[turso_macros::test]
fn gap_d_61_tursopg_returns_wrong_result_insert_while_a_truncate_of_the_same_table_is_open(
    db: TempDatabase,
) {
    // GIVEN: employee 1, and an open transaction of a second connection that
    // truncated `employees`.
    switch_to_mvcc_journal_mode(&db);
    let first = db.connect_postgres();
    first
        .execute(
            "CREATE TABLE employees (id int PRIMARY KEY, boss int REFERENCES employees (id));
             INSERT INTO employees VALUES (1, NULL);",
        )
        .unwrap();
    let second = db.connect_postgres();
    second.execute("BEGIN; TRUNCATE employees;").unwrap();

    // WHEN: the first connection inserts an employee whose boss is employee
    // 1. Then the transaction of the second connection commits.
    first
        .execute("INSERT INTO employees VALUES (2, 1)")
        .unwrap();
    let error = second.execute("COMMIT").unwrap_err();

    // THEN: the COMMIT of the TRUNCATE fails, and employee 2 has a boss.
    assert_eq!(error.sqlstate, "40001");
    assert_eq!(
        rows(&first, "SELECT id, boss FROM employees ORDER BY id"),
        "1|NULL ; 2|1"
    );
}

#[turso_macros::test]
fn truncate_of_a_parent_table_commits_when_no_child_row_was_added(db: TempDatabase) {
    // GIVEN: a table `notes`, and an open transaction of a second connection
    // that truncated `auth.users` and `profiles`.
    switch_to_mvcc_journal_mode(&db);
    let first = connect_to_users_and_profiles(&db);
    first.execute("CREATE TABLE notes (id int)").unwrap();
    let second = db.connect_postgres();
    second
        .execute("BEGIN; TRUNCATE auth.users, profiles;")
        .unwrap();

    // WHEN: the first connection writes `notes`, and the transaction of the
    // second connection commits.
    first.execute("INSERT INTO notes VALUES (1)").unwrap();
    second.execute("COMMIT").unwrap();

    // THEN: `auth.users` and `profiles` are empty.
    assert_eq!(rows(&first, "SELECT count(*) FROM auth.users"), "0");
    assert_eq!(rows(&first, "SELECT count(*) FROM profiles"), "0");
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
