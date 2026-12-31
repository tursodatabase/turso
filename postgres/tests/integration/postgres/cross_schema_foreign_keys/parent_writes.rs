//! Deletes, updates and truncates of the parent table, whose child table is
//! in another schema. The foreign keys here have no `ON DELETE` or
//! `ON UPDATE` action, or the action `RESTRICT`.

use super::{connect_to_users_and_profiles, rows};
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
    let conn = db.connect_postgres();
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

// D-51: delete of a row referenced with ON DELETE RESTRICT
#[turso_macros::test]
fn gap_d_51_delete_of_a_row_referenced_with_on_delete_restrict(db: TempDatabase) {
    // GIVEN: a profile in `public` that references user 1 in `auth` with
    // `ON DELETE RESTRICT`.
    let conn = db.connect_postgres();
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
