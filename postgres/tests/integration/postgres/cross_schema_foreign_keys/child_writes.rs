//! Inserts and updates of the child table, whose parent table is in another
//! schema.

use super::{connect_to_users_and_profiles, connect_with_foreign_keys, rows};
use crate::common::TempDatabase;
use std::num::NonZero;
use turso_core::Value;

#[turso_macros::test]
fn insert_of_a_row_whose_parent_is_in_another_schema_is_accepted(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    let conn = connect_to_users_and_profiles(&db);

    // WHEN: a profile of user 2 is inserted.
    conn.execute("INSERT INTO profiles VALUES (11, 2)").unwrap();

    // THEN: the profile is stored.
    assert_eq!(
        rows(&conn, "SELECT id, user_id FROM profiles ORDER BY id"),
        "10|1 ; 11|2"
    );
}

#[turso_macros::test]
fn insert_of_a_row_without_a_parent_in_the_other_schema_fails(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    let conn = connect_to_users_and_profiles(&db);

    // WHEN: a profile of user 99, who does not exist, is inserted.
    let error = conn
        .execute("INSERT INTO profiles VALUES (11, 99)")
        .unwrap_err();

    // THEN: the insert fails, names the foreign key and the missing key, and
    // stores no row.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.message,
        r#"insert or update on table "profiles" violates foreign key constraint "profiles_user_id_fkey""#
    );
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (user_id)=(99) is not present in table "users"."#)
    );
    assert_eq!(rows(&conn, "SELECT id, user_id FROM profiles"), "10|1");
}

#[turso_macros::test]
fn insert_of_a_row_with_a_null_foreign_key_is_accepted(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    let conn = connect_to_users_and_profiles(&db);

    // WHEN: a profile without a user is inserted.
    conn.execute("INSERT INTO profiles VALUES (11, NULL)")
        .unwrap();

    // THEN: the profile is stored.
    assert_eq!(
        rows(&conn, "SELECT id, user_id FROM profiles ORDER BY id"),
        "10|1 ; 11|NULL"
    );
}

#[turso_macros::test]
fn update_of_a_foreign_key_to_another_parent_is_accepted(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    let conn = connect_to_users_and_profiles(&db);

    // WHEN: profile 10 is given to user 2.
    conn.execute("UPDATE profiles SET user_id = 2 WHERE id = 10")
        .unwrap();

    // THEN: the profile references user 2.
    assert_eq!(rows(&conn, "SELECT id, user_id FROM profiles"), "10|2");
}

#[turso_macros::test]
fn update_of_a_foreign_key_to_a_missing_parent_fails(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    let conn = connect_to_users_and_profiles(&db);

    // WHEN: profile 10 is given to user 99, who does not exist.
    let error = conn
        .execute("UPDATE profiles SET user_id = 99 WHERE id = 10")
        .unwrap_err();

    // THEN: the update fails, names the missing key, and changes no row.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.message,
        r#"insert or update on table "profiles" violates foreign key constraint "profiles_user_id_fkey""#
    );
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (user_id)=(99) is not present in table "users"."#)
    );
    assert_eq!(rows(&conn, "SELECT id, user_id FROM profiles"), "10|1");
}

// Not a gap: tursopg gives the PostgreSQL SQLSTATE. It gives the message of
// SQLite and no DETAIL. PostgreSQL gives the message
// insert or update on table "profiles" violates foreign key constraint "profiles_user_id_fkey"
// and the DETAIL
// Key (user_id)=(99) is not present in table "users".
#[turso_macros::test]
fn insert_of_several_rows_with_one_missing_parent_stores_none(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    let conn = connect_to_users_and_profiles(&db);

    // WHEN: three profiles are inserted, and the second is of user 99, who
    // does not exist.
    let error = conn
        .execute("INSERT INTO profiles VALUES (11, 1), (12, 99), (13, 2)")
        .unwrap_err();

    // THEN: the insert fails and stores none of the three rows. The error
    // does not name the foreign key or the missing key.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(error.message, "FOREIGN KEY constraint failed");
    assert_eq!(error.detail, None);
    assert_eq!(rows(&conn, "SELECT id, user_id FROM profiles"), "10|1");
}

// Not a gap: tursopg gives the PostgreSQL SQLSTATE. It gives the message of
// SQLite and no DETAIL. PostgreSQL gives the message
// insert or update on table "profiles" violates foreign key constraint "profiles_user_id_fkey"
// and the DETAIL
// Key (user_id)=(99) is not present in table "users".
#[turso_macros::test]
fn insert_from_a_query_with_one_missing_parent_stores_none(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and a staging table with a profile of
    // user 2 and a profile of user 99, who does not exist.
    let conn = connect_to_users_and_profiles(&db);
    conn.execute(
        "CREATE TABLE staging (id int, user_id int);
         INSERT INTO staging VALUES (11, 2), (12, 99);",
    )
    .unwrap();

    // WHEN: the staging rows are copied into `profiles`.
    let error = conn
        .execute("INSERT INTO profiles SELECT id, user_id FROM staging")
        .unwrap_err();

    // THEN: the insert fails and copies none of the rows. The error does not
    // name the foreign key or the missing key.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(error.message, "FOREIGN KEY constraint failed");
    assert_eq!(error.detail, None);
    assert_eq!(rows(&conn, "SELECT id, user_id FROM profiles"), "10|1");
}

#[turso_macros::test]
fn upsert_that_moves_a_row_to_another_parent_is_accepted(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    let conn = connect_to_users_and_profiles(&db);

    // WHEN: profile 10 is inserted again for user 2, and the conflict updates
    // the row.
    conn.execute(
        "INSERT INTO profiles VALUES (10, 2)
         ON CONFLICT (id) DO UPDATE SET user_id = EXCLUDED.user_id",
    )
    .unwrap();

    // THEN: the profile references user 2.
    assert_eq!(rows(&conn, "SELECT id, user_id FROM profiles"), "10|2");
}

#[turso_macros::test]
fn upsert_that_moves_a_row_to_a_missing_parent_fails(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    let conn = connect_to_users_and_profiles(&db);

    // WHEN: profile 10 is inserted again for user 99, who does not exist, and
    // the conflict updates the row.
    let error = conn
        .execute(
            "INSERT INTO profiles VALUES (10, 99)
             ON CONFLICT (id) DO UPDATE SET user_id = EXCLUDED.user_id",
        )
        .unwrap_err();

    // THEN: the statement fails, names the missing key, and changes no row.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (user_id)=(99) is not present in table "users"."#)
    );
    assert_eq!(rows(&conn, "SELECT id, user_id FROM profiles"), "10|1");
}

#[turso_macros::test]
fn insert_on_conflict_do_nothing_checks_a_row_without_a_conflict(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    let conn = connect_to_users_and_profiles(&db);

    // WHEN: profile 11 of user 99, who does not exist, is inserted with
    // `ON CONFLICT DO NOTHING`. No profile 11 exists.
    let error = conn
        .execute("INSERT INTO profiles VALUES (11, 99) ON CONFLICT (id) DO NOTHING")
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
fn default_of_a_foreign_key_column_is_checked_in_the_other_schema(db: TempDatabase) {
    // GIVEN: projects in `public` whose `tenant_id` has the default 1 and
    // references `org.tenants`, which is empty.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA org;
         CREATE TABLE org.tenants (id int PRIMARY KEY);
         CREATE TABLE projects (
             id int PRIMARY KEY,
             tenant_id int NOT NULL DEFAULT 1 REFERENCES org.tenants (id)
         );",
    )
    .unwrap();

    // WHEN: a project is inserted without a `tenant_id`.
    let error = conn
        .execute("INSERT INTO projects (id) VALUES (10)")
        .unwrap_err();

    // THEN: the insert fails, because tenant 1 does not exist.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (tenant_id)=(1) is not present in table "tenants"."#)
    );
}

#[turso_macros::test]
fn copy_of_rows_whose_parents_are_in_another_schema_is_accepted(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, profile 10 of user 1 in `public`, and
    // a file with a profile of user 2 and a profile without a user.
    let conn = connect_to_users_and_profiles(&db);
    let file = db.path.with_file_name("profiles.tsv");
    std::fs::write(&file, "11\t2\n12\t\\N\n").unwrap();

    // WHEN: the file is copied into `profiles`.
    conn.execute(format!("COPY profiles FROM '{}'", file.display()))
        .unwrap();

    // THEN: the two profiles are stored.
    assert_eq!(
        rows(&conn, "SELECT id, user_id FROM profiles ORDER BY id"),
        "10|1 ; 11|2 ; 12|NULL"
    );
}

#[turso_macros::test]
fn copy_of_rows_with_one_missing_parent_stores_none(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, profile 10 of user 1 in `public`, and
    // a file with a profile of user 2 and a profile of user 99, who does not
    // exist.
    let conn = connect_to_users_and_profiles(&db);
    let file = db.path.with_file_name("profiles.tsv");
    std::fs::write(&file, "11\t2\n12\t99\n").unwrap();

    // WHEN: the file is copied into `profiles`.
    let error = conn
        .execute(format!("COPY profiles FROM '{}'", file.display()))
        .unwrap_err();

    // THEN: the copy fails, names the missing key, and stores no row.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.message,
        r#"insert or update on table "profiles" violates foreign key constraint "profiles_user_id_fkey""#
    );
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (user_id)=(99) is not present in table "users"."#)
    );
    assert_eq!(rows(&conn, "SELECT id, user_id FROM profiles"), "10|1");
}

#[turso_macros::test]
fn prepared_insert_checks_the_parent_on_each_run(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and an insert into `profiles` with two
    // parameters that has stored profile 11 of user 2.
    let conn = connect_to_users_and_profiles(&db);
    let mut insert = conn
        .prepare("INSERT INTO profiles VALUES ($1, $2)")
        .unwrap();
    let first = NonZero::new(1).unwrap();
    let second = NonZero::new(2).unwrap();
    insert.bind_at(first, Value::from_i64(11)).unwrap();
    insert.bind_at(second, Value::from_i64(2)).unwrap();
    insert.run_ignore_rows().unwrap();
    insert.reset().unwrap();

    // WHEN: the same statement runs for profile 12 of user 99, who does not
    // exist.
    insert.bind_at(first, Value::from_i64(12)).unwrap();
    insert.bind_at(second, Value::from_i64(99)).unwrap();
    let error = insert.run_ignore_rows().unwrap_err();

    // THEN: the second run fails and stores no row.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (user_id)=(99) is not present in table "users"."#)
    );
    assert_eq!(
        rows(&conn, "SELECT id, user_id FROM profiles ORDER BY id"),
        "10|1 ; 11|2"
    );
}
