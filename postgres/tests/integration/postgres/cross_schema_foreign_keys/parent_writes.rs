//! Deletes, updates and truncates of the parent table, whose child table is
//! in another schema. The foreign keys here have no `ON DELETE` or
//! `ON UPDATE` action, or the action `RESTRICT`.

use super::{connect_to_users_and_profiles, connect_with_foreign_keys, rows};
use crate::common::TempDatabase;

#[turso_macros::test]
fn delete_of_a_row_that_another_schema_references_fails(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    let conn = connect_to_users_and_profiles(&db);

    // WHEN: user 1 is deleted.
    let error = conn
        .execute("DELETE FROM auth.users WHERE id = 1")
        .unwrap_err();

    // THEN: the delete fails, names the foreign key, the child table and the
    // key, and the user stays.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.message,
        r#"update or delete on table "users" violates foreign key constraint "profiles_user_id_fkey" on table "profiles""#
    );
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (id)=(1) is still referenced from table "profiles"."#)
    );
    assert_eq!(error.table_name.as_deref(), Some("profiles"));
    assert_eq!(
        rows(&conn, "SELECT id FROM auth.users ORDER BY id"),
        "1 ; 2"
    );
}

#[turso_macros::test]
fn delete_of_a_row_that_no_row_references_is_accepted(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    let conn = connect_to_users_and_profiles(&db);

    // WHEN: user 2, who has no profile, is deleted.
    conn.execute("DELETE FROM auth.users WHERE id = 2").unwrap();

    // THEN: the user is gone.
    assert_eq!(rows(&conn, "SELECT id FROM auth.users"), "1");
}

#[turso_macros::test]
fn delete_of_several_rows_with_one_referenced_row_deletes_none(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    let conn = connect_to_users_and_profiles(&db);

    // WHEN: all users are deleted in one statement.
    let error = conn.execute("DELETE FROM auth.users").unwrap_err();

    // THEN: the delete fails, and user 2, who has no profile, stays too.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        rows(&conn, "SELECT id FROM auth.users ORDER BY id"),
        "1 ; 2"
    );
}

#[turso_macros::test]
fn delete_of_a_public_row_that_a_table_of_a_schema_references_fails(db: TempDatabase) {
    // GIVEN: an order in `app` that references customer 1 in `public`.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA app;
         CREATE TABLE customers (id int PRIMARY KEY);
         CREATE TABLE app.orders (id int PRIMARY KEY, customer_id int REFERENCES public.customers (id));
         INSERT INTO customers VALUES (1);
         INSERT INTO app.orders VALUES (100, 1);",
    )
    .unwrap();

    // WHEN: customer 1 is deleted.
    let error = conn
        .execute("DELETE FROM customers WHERE id = 1")
        .unwrap_err();

    // THEN: the delete fails, names the child table by its bare name, and
    // the customer stays.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.message,
        r#"update or delete on table "customers" violates foreign key constraint "orders_customer_id_fkey" on table "orders""#
    );
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (id)=(1) is still referenced from table "orders"."#)
    );
    assert_eq!(error.table_name.as_deref(), Some("orders"));
    assert_eq!(rows(&conn, "SELECT id FROM customers"), "1");
}

#[turso_macros::test]
fn delete_of_a_parent_is_accepted_after_truncate_of_the_child_table(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and a `profiles` table in `public`
    // that was truncated.
    let conn = connect_to_users_and_profiles(&db);
    conn.execute("TRUNCATE profiles").unwrap();

    // WHEN: user 1 is deleted.
    conn.execute("DELETE FROM auth.users WHERE id = 1").unwrap();

    // THEN: the user is gone.
    assert_eq!(rows(&conn, "SELECT id FROM auth.users"), "2");
}

#[turso_macros::test]
fn update_of_a_key_that_another_schema_references_fails(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    let conn = connect_to_users_and_profiles(&db);

    // WHEN: the key of user 1 is changed to 5.
    let error = conn
        .execute("UPDATE auth.users SET id = 5 WHERE id = 1")
        .unwrap_err();

    // THEN: the update fails, names the foreign key, the child table and the
    // OLD key, and the key stays.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.message,
        r#"update or delete on table "users" violates foreign key constraint "profiles_user_id_fkey" on table "profiles""#
    );
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (id)=(1) is still referenced from table "profiles"."#)
    );
    assert_eq!(
        rows(&conn, "SELECT id FROM auth.users ORDER BY id"),
        "1 ; 2"
    );
}

#[turso_macros::test]
fn update_of_a_key_that_no_row_references_is_accepted(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    let conn = connect_to_users_and_profiles(&db);

    // WHEN: the key of user 2, who has no profile, is changed to 6.
    conn.execute("UPDATE auth.users SET id = 6 WHERE id = 2")
        .unwrap();

    // THEN: the user has the new key.
    assert_eq!(
        rows(&conn, "SELECT id FROM auth.users ORDER BY id"),
        "1 ; 6"
    );
}

#[turso_macros::test]
fn update_that_keeps_the_key_of_a_referenced_row_is_accepted(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    let conn = connect_to_users_and_profiles(&db);

    // WHEN: an update sets all columns of user 1 and gives the key the value
    // that it has.
    conn.execute("UPDATE auth.users SET id = 1, email = 'ada@new.example' WHERE id = 1")
        .unwrap();

    // THEN: the user has the new email, and the profile still references it.
    assert_eq!(
        rows(&conn, "SELECT id, email FROM auth.users WHERE id = 1"),
        "1|ada@new.example"
    );
    assert_eq!(rows(&conn, "SELECT id, user_id FROM profiles"), "10|1");
}

#[turso_macros::test]
fn upsert_of_a_referenced_row_that_keeps_its_key_is_accepted(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    let conn = connect_to_users_and_profiles(&db);

    // WHEN: user 1 is inserted again, and the conflict updates the email.
    conn.execute(
        "INSERT INTO auth.users VALUES (1, 'ada@new.example')
         ON CONFLICT (id) DO UPDATE SET email = EXCLUDED.email",
    )
    .unwrap();

    // THEN: the user has the new email, and the profile still references it.
    assert_eq!(
        rows(&conn, "SELECT id, email FROM auth.users WHERE id = 1"),
        "1|ada@new.example"
    );
    assert_eq!(rows(&conn, "SELECT id, user_id FROM profiles"), "10|1");
}

// D-51: delete of a row referenced with ON DELETE RESTRICT
#[turso_macros::test]
fn gap_d_51_delete_of_a_row_referenced_with_on_delete_restrict(db: TempDatabase) {
    // GIVEN: a profile in `public` that references user 1 in `auth` with
    // `ON DELETE RESTRICT`.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE TABLE auth.users (id int PRIMARY KEY);
         CREATE TABLE profiles (
             id int PRIMARY KEY,
             user_id int REFERENCES auth.users (id) ON DELETE RESTRICT
         );
         INSERT INTO auth.users VALUES (1);
         INSERT INTO profiles VALUES (10, 1);",
    )
    .unwrap();

    // WHEN: user 1 is deleted.
    let error = conn
        .execute("DELETE FROM auth.users WHERE id = 1")
        .unwrap_err();

    // THEN: the delete fails with the error of a RESTRICT key, which names
    // the foreign key, the child table and the key, and the user stays.
    assert_eq!(error.sqlstate, "23001");
    assert_eq!(
        error.message,
        r#"update or delete on table "users" violates RESTRICT setting of foreign key constraint "profiles_user_id_fkey" on table "profiles""#
    );
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (id)=(1) is referenced from table "profiles"."#)
    );
    assert_eq!(rows(&conn, "SELECT id FROM auth.users"), "1");
}

#[turso_macros::test]
fn gap_d_52_truncate_of_a_table_that_another_schema_references(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    let conn = connect_to_users_and_profiles(&db);

    // WHEN: `auth.users` is truncated.
    let error = conn.execute("TRUNCATE auth.users").unwrap_err();

    // THEN: the truncate fails with PostgreSQL's error and the users stay.
    assert_eq!(error.sqlstate, "0A000");
    assert_eq!(
        error.message,
        "cannot truncate a table referenced in a foreign key constraint"
    );
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Table "profiles" references "users"."#)
    );
    assert_eq!(
        error.hint.as_deref(),
        Some(r#"Truncate table "profiles" at the same time, or use TRUNCATE ... CASCADE."#)
    );
    assert_eq!(rows(&conn, "SELECT count(*) FROM auth.users"), "2");
}

#[turso_macros::test]
fn truncate_of_parent_and_child_in_one_statement(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    let conn = connect_to_users_and_profiles(&db);

    // WHEN: `auth.users` and `profiles` are truncated in one statement, the
    // parent first.
    conn.execute("TRUNCATE auth.users, profiles").unwrap();

    // THEN: both tables are empty.
    assert_eq!(rows(&conn, "SELECT count(*) FROM auth.users"), "0");
    assert_eq!(rows(&conn, "SELECT count(*) FROM profiles"), "0");
}
