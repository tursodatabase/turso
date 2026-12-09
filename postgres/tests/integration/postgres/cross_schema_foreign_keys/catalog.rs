//! What the system catalogs say about a foreign key between two schemas.

use super::{connect_with_foreign_keys, rows};
use crate::common::TempDatabase;

#[turso_macros::test]
fn pg_constraint_gives_the_child_and_the_parent_with_their_schemas(db: TempDatabase) {
    // GIVEN: a foreign key from `public.profiles` to `auth.users`.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE TABLE auth.users (id int PRIMARY KEY);
         CREATE TABLE profiles (id int PRIMARY KEY, user_id int REFERENCES auth.users (id));",
    )
    .unwrap();

    // WHEN: the foreign key is read from `pg_constraint`, with the tables and
    // schemas of `conrelid` and `confrelid`.
    let foreign_key = rows(
        &conn,
        "SELECT c.conname, child_schema.nspname, child.relname, parent_schema.nspname, parent.relname
         FROM pg_constraint c
         JOIN pg_class child ON child.oid = c.conrelid
         JOIN pg_namespace child_schema ON child_schema.oid = child.relnamespace
         JOIN pg_class parent ON parent.oid = c.confrelid
         JOIN pg_namespace parent_schema ON parent_schema.oid = parent.relnamespace
         WHERE c.contype = 'f'",
    );

    // THEN: the child is `public.profiles` and the parent is `auth.users`.
    assert_eq!(
        foreign_key,
        "profiles_user_id_fkey|public|profiles|auth|users"
    );
}

#[turso_macros::test]
fn pg_constraint_namespace_of_a_foreign_key_is_the_schema_of_its_table(db: TempDatabase) {
    // GIVEN: a foreign key from `billing.invoices` to `auth.users`.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE SCHEMA billing;
         CREATE TABLE auth.users (id int PRIMARY KEY);
         CREATE TABLE billing.invoices (id int PRIMARY KEY, user_id int REFERENCES auth.users (id));",
    )
    .unwrap();

    // WHEN: the schema of the foreign key is read from `connamespace`.
    let namespace = rows(
        &conn,
        "SELECT c.conname, n.nspname
         FROM pg_constraint c JOIN pg_namespace n ON n.oid = c.connamespace
         WHERE c.contype = 'f'",
    );

    // THEN: the schema is the schema of the child table.
    assert_eq!(namespace, "invoices_user_id_fkey|billing");
}

#[turso_macros::test]
fn pg_constraint_gives_the_actions_of_a_foreign_key_to_another_schema(db: TempDatabase) {
    // GIVEN: a foreign key from `billing.invoices` to `auth.users` with
    // `ON UPDATE CASCADE ON DELETE SET NULL`.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE SCHEMA billing;
         CREATE TABLE auth.users (id int PRIMARY KEY);
         CREATE TABLE billing.invoices (
             id int PRIMARY KEY,
             user_id int REFERENCES auth.users (id) ON UPDATE CASCADE ON DELETE SET NULL
         );",
    )
    .unwrap();

    // WHEN: the actions are read from `pg_constraint`.
    let actions = rows(
        &conn,
        "SELECT confupdtype::text, confdeltype::text FROM pg_constraint WHERE contype = 'f'",
    );

    // THEN: the update action is `c` for CASCADE and the delete action is `n`
    // for SET NULL.
    assert_eq!(actions, "c|n");
}

#[turso_macros::test]
fn pg_get_constraintdef_qualifies_a_parent_that_is_not_on_the_search_path(db: TempDatabase) {
    // GIVEN: a foreign key from `public.profiles` to `auth.users` with
    // `ON DELETE CASCADE`. The search path does not have `auth`.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE TABLE auth.users (id int PRIMARY KEY);
         CREATE TABLE profiles (
             id int PRIMARY KEY,
             user_id int REFERENCES auth.users (id) ON DELETE CASCADE
         );",
    )
    .unwrap();

    // WHEN: the definition of the foreign key is read.
    let definition = rows(
        &conn,
        "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE contype = 'f'",
    );

    // THEN: the definition names the parent with its schema.
    assert_eq!(
        definition,
        "FOREIGN KEY (user_id) REFERENCES auth.users(id) ON DELETE CASCADE"
    );
}

#[turso_macros::test]
fn pg_get_constraintdef_does_not_qualify_a_parent_on_the_search_path(db: TempDatabase) {
    // GIVEN: a foreign key from `billing.payments` to `public.customers`.
    // The search path has `public`.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA billing;
         CREATE TABLE customers (id int PRIMARY KEY);
         CREATE TABLE billing.payments (
             id int PRIMARY KEY,
             customer_id int REFERENCES public.customers (id)
         );",
    )
    .unwrap();

    // WHEN: the definition of the foreign key is read.
    let definition = rows(
        &conn,
        "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE contype = 'f'",
    );

    // THEN: the definition names the parent without its schema.
    assert_eq!(
        definition,
        "FOREIGN KEY (customer_id) REFERENCES customers(id)"
    );
}

#[turso_macros::test]
fn foreign_keys_of_other_schemas_are_found_by_the_regclass_of_the_parent(db: TempDatabase) {
    // GIVEN: `auth.users`, which `public.profiles` and `billing.invoices`
    // reference, and `public.users`, which no table references.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE SCHEMA billing;
         CREATE TABLE auth.users (id int PRIMARY KEY);
         CREATE TABLE users (id int PRIMARY KEY);
         CREATE TABLE profiles (id int PRIMARY KEY, user_id int REFERENCES auth.users (id));
         CREATE TABLE billing.invoices (id int PRIMARY KEY, user_id int REFERENCES auth.users (id));",
    )
    .unwrap();

    // WHEN: `pg_constraint` is searched for the foreign keys to each of the
    // two tables.
    let to_auth_users = rows(
        &conn,
        "SELECT conname FROM pg_constraint
         WHERE contype = 'f' AND confrelid = 'auth.users'::regclass ORDER BY conname",
    );
    let to_public_users = rows(
        &conn,
        "SELECT count(*) FROM pg_constraint
         WHERE contype = 'f' AND confrelid = 'public.users'::regclass",
    );

    // THEN: the two foreign keys are found for `auth.users` only.
    assert_eq!(
        to_auth_users,
        "invoices_user_id_fkey ; profiles_user_id_fkey"
    );
    assert_eq!(to_public_users, "0");
}
