//! The `ON DELETE` and `ON UPDATE` actions of a foreign key, where the
//! action changes rows of another schema.

use super::{connect_with_foreign_keys, rows};
use crate::common::TempDatabase;

#[turso_macros::test]
fn on_delete_cascade_deletes_the_rows_of_another_schema(db: TempDatabase) {
    // GIVEN: two profiles of user 1 and one profile of user 2. The profiles
    // are in `public`, the users in `auth`, and the foreign key has
    // `ON DELETE CASCADE`.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE TABLE auth.users (id int PRIMARY KEY);
         CREATE TABLE profiles (
             id int PRIMARY KEY,
             user_id int REFERENCES auth.users (id) ON DELETE CASCADE
         );
         INSERT INTO auth.users VALUES (1), (2);
         INSERT INTO profiles VALUES (10, 1), (11, 1), (12, 2);",
    )
    .unwrap();

    // WHEN: user 1 is deleted.
    conn.execute("DELETE FROM auth.users WHERE id = 1").unwrap();

    // THEN: the profiles of user 1 are gone, and the profile of user 2 stays.
    assert_eq!(rows(&conn, "SELECT id, user_id FROM profiles"), "12|2");
}

#[turso_macros::test]
fn on_delete_cascade_deletes_a_row_that_has_the_key_of_its_parent(db: TempDatabase) {
    // GIVEN: a profile in `public` whose primary key is also a foreign key to
    // a user in `auth`, with `ON DELETE CASCADE`. The keys are UUIDs.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE TABLE auth.users (id uuid PRIMARY KEY);
         CREATE TABLE profiles (
             id uuid PRIMARY KEY REFERENCES auth.users (id) ON DELETE CASCADE,
             username text
         );
         INSERT INTO auth.users VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11');
         INSERT INTO profiles VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 'ada');",
    )
    .unwrap();

    // WHEN: the user is deleted.
    conn.execute("DELETE FROM auth.users WHERE id = 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'")
        .unwrap();

    // THEN: the profile is gone.
    assert_eq!(rows(&conn, "SELECT count(*) FROM profiles"), "0");
}

#[turso_macros::test]
fn on_delete_set_null_clears_the_foreign_keys_in_another_schema(db: TempDatabase) {
    // GIVEN: a profile in `public` that references user 1 in `auth` with
    // `ON DELETE SET NULL`.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE TABLE auth.users (id int PRIMARY KEY);
         CREATE TABLE profiles (
             id int PRIMARY KEY,
             user_id int REFERENCES auth.users (id) ON DELETE SET NULL
         );
         INSERT INTO auth.users VALUES (1);
         INSERT INTO profiles VALUES (10, 1);",
    )
    .unwrap();

    // WHEN: user 1 is deleted.
    conn.execute("DELETE FROM auth.users WHERE id = 1").unwrap();

    // THEN: the profile stays and has no user.
    assert_eq!(rows(&conn, "SELECT id, user_id FROM profiles"), "10|NULL");
}

#[turso_macros::test]
fn on_delete_set_default_moves_the_rows_to_the_default_parent(db: TempDatabase) {
    // GIVEN: a post in `public` by author 1 in `auth`. The foreign key has
    // `ON DELETE SET DEFAULT`, and the default is user 0, who exists.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE TABLE auth.users (id int PRIMARY KEY);
         CREATE TABLE posts (
             id int PRIMARY KEY,
             author_id int DEFAULT 0 REFERENCES auth.users (id) ON DELETE SET DEFAULT
         );
         INSERT INTO auth.users VALUES (0), (1);
         INSERT INTO posts VALUES (10, 1);",
    )
    .unwrap();

    // WHEN: user 1 is deleted.
    conn.execute("DELETE FROM auth.users WHERE id = 1").unwrap();

    // THEN: the post stays, and its author is user 0.
    assert_eq!(rows(&conn, "SELECT id, author_id FROM posts"), "10|0");
}

#[turso_macros::test]
fn on_update_cascade_follows_a_key_of_another_schema(db: TempDatabase) {
    // GIVEN: an address in `public` that references the text code of a
    // country in `ref`, with `ON UPDATE CASCADE`.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA ref;
         CREATE TABLE ref.countries (code text PRIMARY KEY, name text);
         CREATE TABLE addresses (
             id int PRIMARY KEY,
             country text NOT NULL REFERENCES ref.countries (code) ON UPDATE CASCADE
         );
         INSERT INTO ref.countries VALUES ('FI', 'Finland'), ('JP', 'Japan');
         INSERT INTO addresses VALUES (1, 'FI'), (2, 'JP');",
    )
    .unwrap();

    // WHEN: the code of Finland is changed.
    conn.execute("UPDATE ref.countries SET code = 'FIN' WHERE code = 'FI'")
        .unwrap();

    // THEN: the address in Finland has the new code, and the other address
    // is not changed.
    assert_eq!(
        rows(&conn, "SELECT id, country FROM addresses ORDER BY id"),
        "1|FIN ; 2|JP"
    );
}

#[turso_macros::test]
fn on_update_set_null_clears_the_foreign_keys_in_another_schema(db: TempDatabase) {
    // GIVEN: a profile in `public` that references user 1 in `auth` with
    // `ON UPDATE SET NULL`.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE TABLE auth.users (id int PRIMARY KEY);
         CREATE TABLE profiles (
             id int PRIMARY KEY,
             user_id int REFERENCES auth.users (id) ON UPDATE SET NULL
         );
         INSERT INTO auth.users VALUES (1);
         INSERT INTO profiles VALUES (10, 1);",
    )
    .unwrap();

    // WHEN: the key of user 1 is changed.
    conn.execute("UPDATE auth.users SET id = 5 WHERE id = 1")
        .unwrap();

    // THEN: the profile stays and has no user.
    assert_eq!(rows(&conn, "SELECT id, user_id FROM profiles"), "10|NULL");
}

#[turso_macros::test]
fn on_update_cascade_follows_a_composite_key_of_another_schema(db: TempDatabase) {
    // GIVEN: sales lines in `sales` that reference items in `inventory` by
    // two columns, with `ON UPDATE CASCADE`.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA inventory;
         CREATE SCHEMA sales;
         CREATE TABLE inventory.items (warehouse int, sku text, PRIMARY KEY (warehouse, sku));
         CREATE TABLE sales.lines (
             id int PRIMARY KEY,
             warehouse int,
             sku text,
             FOREIGN KEY (warehouse, sku) REFERENCES inventory.items (warehouse, sku)
                 ON UPDATE CASCADE
         );
         INSERT INTO inventory.items VALUES (1, 'bolt'), (1, 'nut');
         INSERT INTO sales.lines VALUES (1, 1, 'bolt'), (2, 1, 'nut');",
    )
    .unwrap();

    // WHEN: one column of the key of an item is changed.
    conn.execute("UPDATE inventory.items SET sku = 'bolt-m8' WHERE sku = 'bolt'")
        .unwrap();

    // THEN: the line of that item has the new key, and the other line is not
    // changed.
    assert_eq!(
        rows(
            &conn,
            "SELECT id, warehouse, sku FROM sales.lines ORDER BY id"
        ),
        "1|1|bolt-m8 ; 2|1|nut"
    );
}

#[turso_macros::test]
fn on_delete_cascade_runs_through_three_schemas(db: TempDatabase) {
    // GIVEN: profiles in `public` that reference users in `auth`, which
    // reference tenants in `org`. The two foreign keys have
    // `ON DELETE CASCADE`. Each of the two tenants has one user with one
    // profile.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA org;
         CREATE SCHEMA auth;
         CREATE TABLE org.tenants (id int PRIMARY KEY);
         CREATE TABLE auth.users (
             id int PRIMARY KEY,
             tenant_id int REFERENCES org.tenants (id) ON DELETE CASCADE
         );
         CREATE TABLE profiles (
             id int PRIMARY KEY,
             user_id int REFERENCES auth.users (id) ON DELETE CASCADE
         );
         INSERT INTO org.tenants VALUES (1), (2);
         INSERT INTO auth.users VALUES (1, 1), (2, 2);
         INSERT INTO profiles VALUES (10, 1), (20, 2);",
    )
    .unwrap();

    // WHEN: tenant 1 is deleted.
    conn.execute("DELETE FROM org.tenants WHERE id = 1")
        .unwrap();

    // THEN: the user and the profile of tenant 1 are gone, and those of
    // tenant 2 stay.
    assert_eq!(rows(&conn, "SELECT id, tenant_id FROM auth.users"), "2|2");
    assert_eq!(rows(&conn, "SELECT id, user_id FROM profiles"), "20|2");
}

#[turso_macros::test]
fn cascade_that_leaves_a_row_of_a_third_schema_without_a_parent_fails(db: TempDatabase) {
    // GIVEN: users in `auth` that reference tenants in `org` with
    // `ON DELETE CASCADE`, and an audit log in `public` that references the
    // users without an action. Tenant 1 has user 1, who has one log row.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA org;
         CREATE SCHEMA auth;
         CREATE TABLE org.tenants (id int PRIMARY KEY);
         CREATE TABLE auth.users (
             id int PRIMARY KEY,
             tenant_id int REFERENCES org.tenants (id) ON DELETE CASCADE
         );
         CREATE TABLE audit_log (id int PRIMARY KEY, user_id int REFERENCES auth.users (id));
         INSERT INTO org.tenants VALUES (1);
         INSERT INTO auth.users VALUES (1, 1);
         INSERT INTO audit_log VALUES (10, 1);",
    )
    .unwrap();

    // WHEN: tenant 1 is deleted.
    let error = conn
        .execute("DELETE FROM org.tenants WHERE id = 1")
        .unwrap_err();

    // THEN: the delete fails, and the tenant, the user and the log row stay.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        rows(
            &conn,
            "SELECT (SELECT count(*) FROM org.tenants), (SELECT count(*) FROM auth.users),
                    (SELECT count(*) FROM audit_log)"
        ),
        "1|1|1"
    );
}

#[turso_macros::test]
fn children_in_two_schemas_follow_their_own_delete_actions(db: TempDatabase) {
    // GIVEN: user 1 in `auth` with a profile in `public` and an invoice in
    // `billing`. The profile has `ON DELETE CASCADE`, and the invoice has
    // `ON DELETE SET NULL`.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE SCHEMA billing;
         CREATE TABLE auth.users (id int PRIMARY KEY);
         CREATE TABLE profiles (
             id int PRIMARY KEY,
             user_id int REFERENCES auth.users (id) ON DELETE CASCADE
         );
         CREATE TABLE billing.invoices (
             id int PRIMARY KEY,
             user_id int REFERENCES auth.users (id) ON DELETE SET NULL
         );
         INSERT INTO auth.users VALUES (1);
         INSERT INTO profiles VALUES (10, 1);
         INSERT INTO billing.invoices VALUES (500, 1);",
    )
    .unwrap();

    // WHEN: user 1 is deleted.
    conn.execute("DELETE FROM auth.users WHERE id = 1").unwrap();

    // THEN: the profile is gone, and the invoice stays without a user.
    assert_eq!(rows(&conn, "SELECT count(*) FROM profiles"), "0");
    assert_eq!(
        rows(&conn, "SELECT id, user_id FROM billing.invoices"),
        "500|NULL"
    );
}
