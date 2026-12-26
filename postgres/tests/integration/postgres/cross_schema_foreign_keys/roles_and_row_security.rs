//! Foreign keys to another schema when the role of the session has no
//! privilege on the other table, or row-level security hides its rows. As in
//! PostgreSQL, the checks and the actions of a foreign key read and change
//! the other table without the privileges and the policies of the role.
//!
//! As in PostgreSQL, alice needs `GRANT USAGE ON SCHEMA auth TO alice` for
//! each statement of hers that names a table of `auth`. The checks and the
//! actions of a foreign key need no USAGE on the schema of the other table.

use super::{connect_to_users_and_profiles, rows};
use crate::common::TempDatabase;

#[turso_macros::test]
fn insert_by_a_role_without_privileges_on_the_parent_is_checked(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    // The role alice can insert into `profiles` and has no privilege on
    // `auth.users`.
    let conn = connect_to_users_and_profiles(&db);
    conn.execute(
        "CREATE ROLE alice;
         GRANT INSERT ON profiles TO alice;
         SET ROLE alice;",
    )
    .unwrap();

    // WHEN: alice inserts a profile of user 99, who does not exist.
    let error = conn
        .execute("INSERT INTO profiles VALUES (11, 99)")
        .unwrap_err();

    // THEN: the insert fails as a foreign key violation, not as a missing
    // privilege, and stores no row.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.message,
        r#"insert or update on table "profiles" violates foreign key constraint "profiles_user_id_fkey""#
    );
    conn.execute("RESET ROLE").unwrap();
    assert_eq!(rows(&conn, "SELECT id, user_id FROM profiles"), "10|1");
}

#[turso_macros::test]
fn delete_by_a_role_without_privileges_on_the_child_is_checked(db: TempDatabase) {
    // GIVEN: an order in `app` that references customer 1 in `public`
    // without an action. The role alice can delete customers and has no
    // privilege on `app.orders`.
    let conn = db.connect_postgres();
    conn.execute(
        "CREATE SCHEMA app;
         CREATE TABLE customers (id int PRIMARY KEY);
         CREATE TABLE app.orders (id int PRIMARY KEY, customer_id int REFERENCES public.customers (id));
         INSERT INTO customers VALUES (1), (2);
         INSERT INTO app.orders VALUES (100, 1);
         CREATE ROLE alice;
         GRANT SELECT, DELETE ON customers TO alice;
         SET ROLE alice;",
    )
    .unwrap();

    // WHEN: alice deletes customer 1.
    let error = conn
        .execute("DELETE FROM customers WHERE id = 1")
        .unwrap_err();

    // THEN: the delete fails as a foreign key violation and the customer
    // stays.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(rows(&conn, "SELECT id FROM customers ORDER BY id"), "1 ; 2");
}

#[turso_macros::test]
fn row_security_on_the_child_does_not_hide_its_rows_from_the_check(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    // `profiles` has row-level security and no policy, so the role alice
    // sees no profile. Alice can delete users.
    let conn = connect_to_users_and_profiles(&db);
    conn.execute(
        "ALTER TABLE profiles ENABLE ROW LEVEL SECURITY;
         CREATE ROLE alice;
         GRANT USAGE ON SCHEMA auth TO alice;
         GRANT SELECT, DELETE ON auth.users TO alice;
         GRANT SELECT ON profiles TO alice;
         SET ROLE alice;",
    )
    .unwrap();
    assert_eq!(rows(&conn, "SELECT count(*) FROM profiles"), "0");

    // WHEN: alice deletes user 1.
    let error = conn
        .execute("DELETE FROM auth.users WHERE id = 1")
        .unwrap_err();

    // THEN: the delete fails, because the profile that alice cannot see
    // still references the user.
    assert_eq!(error.sqlstate, "23503");
    conn.execute("RESET ROLE").unwrap();
    assert_eq!(
        rows(&conn, "SELECT id FROM auth.users ORDER BY id"),
        "1 ; 2"
    );
}
