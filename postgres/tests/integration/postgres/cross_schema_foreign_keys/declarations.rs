//! The forms of a foreign key to a table of another schema, and the table
//! that the name of the parent means.

use super::{connect_with_foreign_keys, rows};
use crate::common::TempDatabase;

#[turso_macros::test]
fn foreign_key_of_a_table_of_a_schema_to_a_public_table_is_enforced(db: TempDatabase) {
    // GIVEN: an order in `app` that references a customer in `public`.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA app;
         CREATE TABLE customers (id int PRIMARY KEY);
         CREATE TABLE app.orders (id int PRIMARY KEY, customer_id int REFERENCES public.customers (id));
         INSERT INTO customers VALUES (1);
         INSERT INTO app.orders VALUES (100, 1);",
    )
    .unwrap();

    // WHEN: an order of a customer that does not exist is inserted.
    let error = conn
        .execute("INSERT INTO app.orders VALUES (101, 2)")
        .unwrap_err();

    // THEN: the insert fails and names the foreign key and the parent table.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.message,
        r#"insert or update on table "orders" violates foreign key constraint "orders_customer_id_fkey""#
    );
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (customer_id)=(2) is not present in table "customers"."#)
    );
}

#[turso_macros::test]
fn foreign_key_between_tables_of_two_schemas_is_enforced(db: TempDatabase) {
    // GIVEN: an invoice in `billing` that references a user in `auth`.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE SCHEMA billing;
         CREATE TABLE auth.users (id int PRIMARY KEY);
         CREATE TABLE billing.invoices (id int PRIMARY KEY, user_id int NOT NULL REFERENCES auth.users (id));
         INSERT INTO auth.users VALUES (1);
         INSERT INTO billing.invoices VALUES (500, 1);",
    )
    .unwrap();

    // WHEN: an invoice of a user that does not exist is inserted.
    let error = conn
        .execute("INSERT INTO billing.invoices VALUES (501, 2)")
        .unwrap_err();

    // THEN: the insert fails and names the foreign key and the parent table.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.message,
        r#"insert or update on table "invoices" violates foreign key constraint "invoices_user_id_fkey""#
    );
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (user_id)=(2) is not present in table "users"."#)
    );
}

#[turso_macros::test]
fn named_foreign_key_to_another_schema_is_reported_by_its_name(db: TempDatabase) {
    // GIVEN: a table constraint named `profiles_owner` from `public` to `auth`.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE TABLE auth.users (id int PRIMARY KEY);
         CREATE TABLE profiles (
             id int PRIMARY KEY,
             user_id int,
             CONSTRAINT profiles_owner FOREIGN KEY (user_id) REFERENCES auth.users (id)
         );
         INSERT INTO auth.users VALUES (1);",
    )
    .unwrap();

    // WHEN: a profile of a user that does not exist is inserted.
    let error = conn
        .execute("INSERT INTO profiles VALUES (11, 2)")
        .unwrap_err();

    // THEN: the insert fails and names `profiles_owner`.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.message,
        r#"insert or update on table "profiles" violates foreign key constraint "profiles_owner""#
    );
    assert_eq!(error.constraint_name.as_deref(), Some("profiles_owner"));
}

#[turso_macros::test]
fn foreign_key_without_parent_columns_uses_the_primary_key_of_the_other_schema(db: TempDatabase) {
    // GIVEN: a foreign key to `auth.users` that names no parent column. The
    // parent has a primary key and a unique column.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE TABLE auth.users (id int PRIMARY KEY, code int UNIQUE);
         CREATE TABLE profiles (id int PRIMARY KEY, user_id int REFERENCES auth.users);
         INSERT INTO auth.users VALUES (1, 2);
         INSERT INTO profiles VALUES (10, 1);",
    )
    .unwrap();

    // WHEN: a profile is inserted with a value that is a `code` but not an `id`.
    let error = conn
        .execute("INSERT INTO profiles VALUES (11, 2)")
        .unwrap_err();

    // THEN: the insert fails, because the foreign key checks `id`.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (user_id)=(2) is not present in table "users"."#)
    );
}

#[turso_macros::test]
fn foreign_key_to_a_unique_column_of_another_schema_is_enforced(db: TempDatabase) {
    // GIVEN: a subscription that references the unique `email` of a user in
    // `auth`, which is not the primary key.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE TABLE auth.users (id int PRIMARY KEY, email text UNIQUE);
         CREATE TABLE subscriptions (id int PRIMARY KEY, email text REFERENCES auth.users (email));
         INSERT INTO auth.users VALUES (1, 'ada@example.com');
         INSERT INTO subscriptions VALUES (1, 'ada@example.com');",
    )
    .unwrap();

    // WHEN: a subscription with an email that no user has is inserted.
    let error = conn
        .execute("INSERT INTO subscriptions VALUES (2, 'bob@example.com')")
        .unwrap_err();

    // THEN: the insert fails and gives the email that is missing.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (email)=(bob@example.com) is not present in table "users"."#)
    );
}

#[turso_macros::test]
fn composite_foreign_key_to_another_schema_is_enforced(db: TempDatabase) {
    // GIVEN: a sales line in `sales` that references an item in `inventory`
    // by its two key columns.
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
         );
         INSERT INTO inventory.items VALUES (1, 'bolt');
         INSERT INTO sales.lines VALUES (1, 1, 'bolt');",
    )
    .unwrap();

    // WHEN: a line is inserted that matches an item in one column only.
    let error = conn
        .execute("INSERT INTO sales.lines VALUES (2, 1, 'nut')")
        .unwrap_err();

    // THEN: the insert fails and gives the two values of the key.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.message,
        r#"insert or update on table "lines" violates foreign key constraint "lines_warehouse_sku_fkey""#
    );
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (warehouse, sku)=(1, nut) is not present in table "items"."#)
    );
}

#[turso_macros::test]
fn composite_foreign_key_with_a_null_column_is_not_checked(db: TempDatabase) {
    // GIVEN: a composite foreign key from `sales` to `inventory`, and no item.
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
         );",
    )
    .unwrap();

    // WHEN: lines are inserted with NULL in one of the two key columns.
    conn.execute("INSERT INTO sales.lines VALUES (1, NULL, 'nut'), (2, 9, NULL)")
        .unwrap();

    // THEN: the lines are stored.
    assert_eq!(
        rows(
            &conn,
            "SELECT id, warehouse, sku FROM sales.lines ORDER BY id"
        ),
        "1|NULL|nut ; 2|9|NULL"
    );
}

#[turso_macros::test]
fn foreign_key_of_an_int_column_to_a_bigint_identity_key_of_another_schema_is_enforced(
    db: TempDatabase,
) {
    // GIVEN: users in `auth` with a generated `bigint` key, and a session
    // with an `int` column that references user 1.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE TABLE auth.users (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, email text);
         CREATE TABLE sessions (id int PRIMARY KEY, user_id int REFERENCES auth.users (id));
         INSERT INTO auth.users (email) VALUES ('ada@example.com');
         INSERT INTO sessions VALUES (1, 1);",
    )
    .unwrap();

    // WHEN: a session of a user that does not exist is inserted.
    let error = conn
        .execute("INSERT INTO sessions VALUES (2, 2)")
        .unwrap_err();

    // THEN: the insert fails.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (user_id)=(2) is not present in table "users"."#)
    );
}

#[turso_macros::test]
fn each_foreign_key_of_a_table_checks_its_own_schema(db: TempDatabase) {
    // GIVEN: memberships that reference a user in `auth` and a team in `org`.
    // User 1 and team 7 exist.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE SCHEMA org;
         CREATE TABLE auth.users (id int PRIMARY KEY);
         CREATE TABLE org.teams (id int PRIMARY KEY);
         CREATE TABLE memberships (
             user_id int REFERENCES auth.users (id),
             team_id int REFERENCES org.teams (id),
             PRIMARY KEY (user_id, team_id)
         );
         INSERT INTO auth.users VALUES (1);
         INSERT INTO org.teams VALUES (7);
         INSERT INTO memberships VALUES (1, 7);",
    )
    .unwrap();

    // WHEN: a membership of user 1 in a team that does not exist is inserted.
    let error = conn
        .execute("INSERT INTO memberships VALUES (1, 8)")
        .unwrap_err();

    // THEN: the insert fails and names the foreign key to `org.teams`.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.message,
        r#"insert or update on table "memberships" violates foreign key constraint "memberships_team_id_fkey""#
    );
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (team_id)=(8) is not present in table "teams"."#)
    );
}

#[turso_macros::test]
fn two_foreign_keys_of_a_table_to_one_parent_in_another_schema_are_checked_separately(
    db: TempDatabase,
) {
    // GIVEN: messages in `public` whose sender and recipient reference
    // `auth.users`. Users 1 and 2 exist.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE TABLE auth.users (id int PRIMARY KEY);
         CREATE TABLE messages (
             id int PRIMARY KEY,
             sender_id int REFERENCES auth.users (id),
             recipient_id int REFERENCES auth.users (id)
         );
         INSERT INTO auth.users VALUES (1), (2);
         INSERT INTO messages VALUES (100, 1, 2);",
    )
    .unwrap();

    // WHEN: a message from user 1 to user 3, who does not exist, is inserted.
    let error = conn
        .execute("INSERT INTO messages VALUES (101, 1, 3)")
        .unwrap_err();

    // THEN: the insert fails and names the foreign key of the recipient.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.message,
        r#"insert or update on table "messages" violates foreign key constraint "messages_recipient_id_fkey""#
    );
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (recipient_id)=(3) is not present in table "users"."#)
    );
}

#[turso_macros::test]
fn foreign_key_to_a_quoted_table_of_a_quoted_schema_is_enforced(db: TempDatabase) {
    // GIVEN: a profile that references a user in `"Auth"."Users"`, whose
    // names have capital letters.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        r#"CREATE SCHEMA "Auth";
           CREATE TABLE "Auth"."Users" ("Id" int PRIMARY KEY);
           CREATE TABLE profiles (id int PRIMARY KEY, user_id int REFERENCES "Auth"."Users" ("Id"));
           INSERT INTO "Auth"."Users" VALUES (1);
           INSERT INTO profiles VALUES (10, 1);"#,
    )
    .unwrap();

    // WHEN: a profile of a user that does not exist is inserted.
    let error = conn
        .execute("INSERT INTO profiles VALUES (11, 2)")
        .unwrap_err();

    // THEN: the insert fails and names the parent table as it was written.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (user_id)=(2) is not present in table "Users"."#)
    );
}

#[turso_macros::test]
fn foreign_key_to_a_table_of_a_missing_schema_fails(db: TempDatabase) {
    // GIVEN: a database without a schema `nope`.
    let conn = connect_with_foreign_keys(&db);

    // WHEN: a table is created with a foreign key to `nope.users`.
    let error = conn
        .execute(
            "CREATE TABLE profiles (id int PRIMARY KEY, user_id int REFERENCES nope.users (id))",
        )
        .unwrap_err();

    // THEN: the statement fails and creates no table.
    assert_eq!(error.sqlstate, "3F000");
    assert_eq!(error.message, r#"schema "nope" does not exist"#);
    assert_eq!(
        rows(
            &conn,
            "SELECT count(*) FROM pg_class WHERE relname = 'profiles'"
        ),
        "0"
    );
}

#[turso_macros::test]
fn foreign_key_checks_the_schema_it_names_among_tables_with_one_name(db: TempDatabase) {
    // GIVEN: tables `a.t`, `b.t` and `public.t`, and a foreign key to `b.t`.
    // Key 1 is in `a.t` and in `public.t`, but not in `b.t`.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA a;
         CREATE SCHEMA b;
         CREATE TABLE a.t (id int PRIMARY KEY);
         CREATE TABLE b.t (id int PRIMARY KEY);
         CREATE TABLE t (id int PRIMARY KEY);
         CREATE TABLE c (id int PRIMARY KEY, t_id int REFERENCES b.t (id));
         INSERT INTO a.t VALUES (1);
         INSERT INTO t VALUES (1);
         INSERT INTO b.t VALUES (2);
         INSERT INTO c VALUES (10, 2);",
    )
    .unwrap();

    // WHEN: a row that references key 1 is inserted.
    let error = conn.execute("INSERT INTO c VALUES (11, 1)").unwrap_err();

    // THEN: the insert fails, because `b.t` does not have key 1.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (t_id)=(1) is not present in table "t"."#)
    );
}

#[turso_macros::test]
fn tables_with_the_name_of_the_parent_in_other_schemas_are_not_referenced(db: TempDatabase) {
    // GIVEN: tables `a.t`, `b.t` and `public.t` that all have key 2, and a
    // row that references key 2 of `b.t`.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA a;
         CREATE SCHEMA b;
         CREATE TABLE a.t (id int PRIMARY KEY);
         CREATE TABLE b.t (id int PRIMARY KEY);
         CREATE TABLE t (id int PRIMARY KEY);
         CREATE TABLE c (id int PRIMARY KEY, t_id int REFERENCES b.t (id));
         INSERT INTO a.t VALUES (2);
         INSERT INTO b.t VALUES (2);
         INSERT INTO t VALUES (2);
         INSERT INTO c VALUES (10, 2);",
    )
    .unwrap();

    // WHEN: key 2 is deleted from `a.t` and from `public.t`.
    conn.execute("DELETE FROM a.t WHERE id = 2; DELETE FROM t WHERE id = 2;")
        .unwrap();

    // THEN: the two rows are gone, and the row of `b.t` is still there.
    assert_eq!(
        rows(
            &conn,
            "SELECT (SELECT count(*) FROM a.t), (SELECT count(*) FROM t), (SELECT count(*) FROM b.t)"
        ),
        "0|0|1"
    );
}

#[turso_macros::test]
fn child_and_parent_with_one_name_in_two_schemas_are_two_tables(db: TempDatabase) {
    // GIVEN: `public.accounts`, whose primary key references the key of
    // `auth.accounts`. Account 1 is in the two tables.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE TABLE auth.accounts (id int PRIMARY KEY);
         CREATE TABLE accounts (id int PRIMARY KEY REFERENCES auth.accounts (id), plan text);
         INSERT INTO auth.accounts VALUES (1);
         INSERT INTO accounts VALUES (1, 'free');",
    )
    .unwrap();

    // WHEN: account 2 is inserted into `public.accounts` only.
    let error = conn
        .execute("INSERT INTO accounts VALUES (2, 'pro')")
        .unwrap_err();

    // THEN: the insert fails. The new row is not its own parent, because the
    // parent is the table in `auth`.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (id)=(2) is not present in table "accounts"."#)
    );
}

#[turso_macros::test]
fn unqualified_parent_is_the_table_on_the_search_path_at_create_table(db: TempDatabase) {
    // GIVEN: `auth.users` with user 1 and `public.users` with user 2. A
    // foreign key to `users` is created while `auth` is first on the search
    // path. Then the search path is `public` again.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE TABLE auth.users (id int PRIMARY KEY);
         CREATE TABLE public.users (id int PRIMARY KEY);
         INSERT INTO auth.users VALUES (1);
         INSERT INTO public.users VALUES (2);
         SET search_path = auth, public;
         CREATE TABLE public.profiles (id int PRIMARY KEY, user_id int REFERENCES users (id));
         SET search_path = public;
         INSERT INTO profiles VALUES (10, 1);",
    )
    .unwrap();

    // WHEN: a profile of user 2 is inserted.
    let error = conn
        .execute("INSERT INTO profiles VALUES (11, 2)")
        .unwrap_err();

    // THEN: the insert fails, because the parent is still `auth.users`.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (user_id)=(2) is not present in table "users"."#)
    );
}

#[turso_macros::test]
fn unqualified_parent_of_a_table_of_a_schema_is_not_looked_up_in_that_schema(db: TempDatabase) {
    // GIVEN: `public.customers` with customer 1 and `app.customers` with
    // customer 2. `app.orders` has a foreign key to `customers`, and `app`
    // is not on the search path.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA app;
         CREATE TABLE customers (id int PRIMARY KEY);
         CREATE TABLE app.customers (id int PRIMARY KEY);
         CREATE TABLE app.orders (id int PRIMARY KEY, customer_id int REFERENCES customers (id));
         INSERT INTO customers VALUES (1);
         INSERT INTO app.customers VALUES (2);
         INSERT INTO app.orders VALUES (100, 1);",
    )
    .unwrap();

    // WHEN: an order of customer 2 is inserted.
    let error = conn
        .execute("INSERT INTO app.orders VALUES (101, 2)")
        .unwrap_err();

    // THEN: the insert fails, because the parent is `public.customers`.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (customer_id)=(2) is not present in table "customers"."#)
    );
}
