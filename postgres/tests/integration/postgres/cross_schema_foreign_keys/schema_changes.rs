//! DROP and ALTER statements on the tables and schemas of a foreign key
//! between two schemas.
//!
//! tursopg refuses `ALTER TABLE ... DROP CONSTRAINT`. Gap E-12 in
//! `conformance/pg-sqltests/gaps/ddl-catalog.sqltest` is the test of that.
//! The test of E-10 here adds a foreign key over a row without a parent,
//! which the test of E-10 there does not do.

use super::{connect_to_users_and_profiles, connect_with_foreign_keys, rows};
use crate::common::TempDatabase;

#[turso_macros::test]
fn gap_e_116_drop_of_a_table_that_another_schema_references(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    let conn = connect_to_users_and_profiles(&db);

    // WHEN: `auth.users` is dropped.
    let error = conn.execute("DROP TABLE auth.users").unwrap_err();

    // THEN: the drop fails with PostgreSQL's error and the table stays.
    assert_eq!(error.sqlstate, "2BP01");
    assert_eq!(
        error.message,
        "cannot drop table auth.users because other objects depend on it"
    );
    assert_eq!(
        error.detail.as_deref(),
        Some("constraint profiles_user_id_fkey on table profiles depends on table auth.users")
    );
    assert_eq!(
        error.hint.as_deref(),
        Some("Use DROP ... CASCADE to drop the dependent objects too.")
    );
    assert_eq!(rows(&conn, "SELECT count(*) FROM auth.users"), "2");
}

#[turso_macros::test]
fn gap_e_117_drop_of_a_referenced_table_that_no_row_references(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and a `profiles` table in `public`
    // that references `auth.users` and has no rows.
    let conn = connect_to_users_and_profiles(&db);
    conn.execute("DELETE FROM profiles").unwrap();

    // WHEN: `auth.users` is dropped.
    let error = conn.execute("DROP TABLE auth.users").unwrap_err();

    // THEN: the drop fails, the table stays, and `profiles` accepts a row
    // referencing user 2.
    assert_eq!(error.sqlstate, "2BP01");
    assert_eq!(
        error.message,
        "cannot drop table auth.users because other objects depend on it"
    );
    assert_eq!(
        error.detail.as_deref(),
        Some("constraint profiles_user_id_fkey on table profiles depends on table auth.users")
    );
    assert_eq!(rows(&conn, "SELECT count(*) FROM auth.users"), "2");
    conn.execute("INSERT INTO profiles VALUES (11, 2)").unwrap();
}

// E-118: DROP TABLE CASCADE of a table that a foreign key references
// tursopg: SQLSTATE 0A000, DROP ... CASCADE is not supported when a table
// that stays references the dropped table.
// PostgreSQL: drops `auth.users` and the foreign key. `profiles` keeps its
// rows and then accepts each value of `user_id`.
#[turso_macros::test]
fn gap_e_118_tursopg_returns_wrong_result_drop_cascade_of_a_table_that_another_schema_references(
    db: TempDatabase,
) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    let conn = connect_to_users_and_profiles(&db);

    // WHEN: `auth.users` is dropped with `CASCADE`.
    let error = conn.execute("DROP TABLE auth.users CASCADE").unwrap_err();

    // THEN: the statement is refused, and the table and the foreign key stay.
    assert_eq!(error.sqlstate, "0A000");
    assert_eq!(rows(&conn, "SELECT count(*) FROM auth.users"), "2");
    assert_eq!(
        rows(
            &conn,
            "SELECT count(*) FROM pg_constraint WHERE contype = 'f'"
        ),
        "1"
    );
}

#[turso_macros::test]
fn gap_e_119_drop_of_parent_and_child_in_one_statement(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    let conn = connect_to_users_and_profiles(&db);

    // WHEN: `auth.users` and `profiles` are dropped in one statement, the
    // parent first.
    conn.execute("DROP TABLE auth.users, profiles").unwrap();

    // THEN: the two tables are gone.
    assert_eq!(
        rows(
            &conn,
            "SELECT count(*) FROM pg_class WHERE relname IN ('users', 'profiles')"
        ),
        "0"
    );
}

#[turso_macros::test]
fn drop_of_the_parent_table_is_accepted_after_drop_of_the_child_table(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`. The `profiles` table in `public` that
    // referenced them was dropped.
    let conn = connect_to_users_and_profiles(&db);
    conn.execute("DROP TABLE profiles").unwrap();

    // WHEN: `auth.users` is dropped.
    conn.execute("DROP TABLE auth.users").unwrap();

    // THEN: the table is gone.
    assert_eq!(
        rows(
            &conn,
            "SELECT count(*) FROM pg_class WHERE relname = 'users'"
        ),
        "0"
    );
}

// E-120: DROP SCHEMA CASCADE of the schema of a referenced table
// tursopg: SQLSTATE 0A000, DROP SCHEMA ... CASCADE is not supported when an
// object of another schema depends on an object of the schema: the DROP TABLE
// of `auth.users` is refused because of the foreign key of `profiles`.
// PostgreSQL: drops the foreign key with the table. `profiles` keeps its
// rows, accepts the insert, and `pg_constraint` has no foreign key.
#[turso_macros::test]
fn gap_e_120_tursopg_returns_wrong_result_drop_schema_cascade_of_the_schema_of_the_parent(
    db: TempDatabase,
) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    let conn = connect_to_users_and_profiles(&db);

    // WHEN: the schema `auth` is dropped with `CASCADE`.
    let error = conn.execute("DROP SCHEMA auth CASCADE").unwrap_err();

    // THEN: the statement is refused, and the schema, its table and the
    // foreign key stay.
    assert_eq!(error.sqlstate, "0A000");
    assert_eq!(rows(&conn, "SELECT count(*) FROM auth.users"), "2");
    assert_eq!(rows(&conn, "SELECT id, user_id FROM profiles"), "10|1");
    assert_eq!(
        rows(
            &conn,
            "SELECT count(*) FROM pg_constraint WHERE contype = 'f'"
        ),
        "1"
    );
    conn.execute("INSERT INTO profiles VALUES (11, 2)").unwrap();
}

#[turso_macros::test]
fn drop_schema_cascade_of_the_schema_of_the_child_frees_the_parent(db: TempDatabase) {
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

    // WHEN: the schema `app` is dropped with `CASCADE`.
    conn.execute("DROP SCHEMA app CASCADE").unwrap();

    // THEN: the foreign key is gone, and customer 1 can be deleted.
    assert_eq!(
        rows(
            &conn,
            "SELECT count(*) FROM pg_constraint WHERE contype = 'f'"
        ),
        "0"
    );
    conn.execute("DELETE FROM customers WHERE id = 1").unwrap();
    assert_eq!(rows(&conn, "SELECT count(*) FROM customers"), "0");
}

#[turso_macros::test]
fn drop_schema_cascade_runs_no_foreign_key_action_inside_the_schema(db: TempDatabase) {
    // GIVEN: employee 1 in `org.employees`, who manages employee 1 and
    // employee 2 through a key with ON DELETE RESTRICT, and a review in
    // `org.reviews` of employee 2, also through a key with ON DELETE RESTRICT.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA org;
         CREATE TABLE org.employees (
             id int PRIMARY KEY,
             manager_id int REFERENCES org.employees (id) ON DELETE RESTRICT
         );
         INSERT INTO org.employees VALUES (1, 1), (2, 1);
         CREATE TABLE org.reviews (
             employee_id int REFERENCES org.employees (id) ON DELETE RESTRICT
         );
         INSERT INTO org.reviews VALUES (2);",
    )
    .unwrap();

    // WHEN: the schema `org` is dropped with `CASCADE`.
    conn.execute("DROP SCHEMA org CASCADE").unwrap();

    // THEN: as in PostgreSQL, no key stops the drop, and both tables are gone.
    assert_eq!(
        rows(
            &conn,
            "SELECT count(*) FROM pg_class WHERE relname IN ('employees', 'reviews')"
        ),
        "0"
    );
}

#[turso_macros::test]
fn foreign_key_follows_the_parent_table_when_it_is_renamed(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    // `auth.users` was renamed to `auth.accounts`.
    let conn = connect_to_users_and_profiles(&db);
    conn.execute("ALTER TABLE auth.users RENAME TO accounts")
        .unwrap();

    // WHEN: a profile of user 99, who does not exist, is inserted.
    let error = conn
        .execute("INSERT INTO profiles VALUES (11, 99)")
        .unwrap_err();

    // THEN: the insert fails and names the parent table by its new name.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (user_id)=(99) is not present in table "accounts"."#)
    );
}

#[turso_macros::test]
fn foreign_key_follows_the_parent_column_when_it_is_renamed(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    // The key column `id` of `auth.users` was renamed to `uid`.
    let conn = connect_to_users_and_profiles(&db);
    conn.execute("ALTER TABLE auth.users RENAME COLUMN id TO uid")
        .unwrap();

    // WHEN: user 1, who has a profile, is deleted.
    let error = conn
        .execute("DELETE FROM auth.users WHERE uid = 1")
        .unwrap_err();

    // THEN: the delete fails and the user stays.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        rows(&conn, "SELECT uid FROM auth.users ORDER BY uid"),
        "1 ; 2"
    );
}

// E-121: name of a foreign key after its table is renamed
// tursopg: names the foreign key "members_user_id_fkey", after the new name
// of the table.
// PostgreSQL: the foreign key keeps its name, "profiles_user_id_fkey".
#[turso_macros::test]
fn gap_e_121_tursopg_returns_wrong_result_foreign_key_keeps_its_name_when_the_child_table_is_renamed(
    db: TempDatabase,
) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    // `profiles` was renamed to `members`.
    let conn = connect_to_users_and_profiles(&db);
    conn.execute("ALTER TABLE profiles RENAME TO members")
        .unwrap();

    // WHEN: a member of user 99, who does not exist, is inserted.
    let error = conn
        .execute("INSERT INTO members VALUES (11, 99)")
        .unwrap_err();

    // THEN: the insert fails. The error names the foreign key after the new
    // name of the table.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.constraint_name.as_deref(),
        Some("members_user_id_fkey")
    );
}

#[turso_macros::test]
fn foreign_key_checks_writes_after_add_column_and_reopen(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`. ADD
    // COLUMN wrote the SQL of `profiles` again. Then the test opened the
    // database again.
    let conn = connect_to_users_and_profiles(&db);
    conn.execute("ALTER TABLE profiles ADD COLUMN bio text")
        .unwrap();
    conn.close().unwrap();
    drop(conn);
    let db = db.reopen();
    let conn = connect_with_foreign_keys(&db);

    // WHEN: the test inserts a profile of user 2 and a profile of user 99, who
    // does not exist.
    let inserted = conn.execute("INSERT INTO profiles (id, user_id) VALUES (11, 2)");
    let error = conn
        .execute("INSERT INTO profiles (id, user_id) VALUES (12, 99)")
        .unwrap_err();

    // THEN: the foreign key still references `auth.users`: it accepts the
    // profile of user 2 and refuses the profile of user 99.
    inserted.unwrap();
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (user_id)=(99) is not present in table "users"."#)
    );
}

#[turso_macros::test]
fn foreign_key_follows_the_child_column_when_it_is_renamed(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    // The column `user_id` of `profiles` was renamed to `owner_id`.
    let conn = connect_to_users_and_profiles(&db);
    conn.execute("ALTER TABLE profiles RENAME COLUMN user_id TO owner_id")
        .unwrap();

    // WHEN: a profile of user 99, who does not exist, is inserted.
    let error = conn
        .execute("INSERT INTO profiles VALUES (11, 99)")
        .unwrap_err();

    // THEN: the insert fails and names the column by its new name.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (owner_id)=(99) is not present in table "users"."#)
    );
}

// E-10: ADD CONSTRAINT FOREIGN KEY
// The test of E-10 in gaps/ddl-catalog.sqltest adds a foreign key to a table
// without rows. This test adds it to a table with a row without a parent.
#[turso_macros::test]
fn gap_e_10_add_constraint_foreign_key_over_a_row_without_a_parent(db: TempDatabase) {
    // GIVEN: users in `auth`, and a `profiles` table in `public` without a
    // foreign key. Profile 11 has user 99, who does not exist.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE TABLE auth.users (id int PRIMARY KEY);
         CREATE TABLE profiles (id int PRIMARY KEY, user_id int);
         INSERT INTO auth.users VALUES (1);
         INSERT INTO profiles VALUES (10, 1), (11, 99);",
    )
    .unwrap();

    // WHEN: a foreign key from `profiles` to `auth.users` is added.
    let error = conn
        .execute(
            "ALTER TABLE profiles ADD CONSTRAINT profiles_user_id_fkey
             FOREIGN KEY (user_id) REFERENCES auth.users (id)",
        )
        .unwrap_err();

    // THEN: the statement fails on the row of user 99 and adds no foreign
    // key. After that, `profiles` accepts another profile of user 99.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.message,
        r#"insert or update on table "profiles" violates foreign key constraint "profiles_user_id_fkey""#
    );
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (user_id)=(99) is not present in table "users"."#)
    );
    assert_eq!(
        rows(
            &conn,
            "SELECT count(*) FROM pg_constraint WHERE contype = 'f'"
        ),
        "0"
    );
    conn.execute("INSERT INTO profiles VALUES (12, 99)")
        .unwrap();
}

#[turso_macros::test]
fn foreign_key_added_by_alter_table_checks_later_writes(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and a `profiles` table in `public`
    // without a foreign key. Profile 10 has user 1, and profile 11 has no
    // user.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE TABLE auth.users (id int PRIMARY KEY);
         CREATE TABLE profiles (id int PRIMARY KEY, user_id int);
         INSERT INTO auth.users VALUES (1), (2);
         INSERT INTO profiles VALUES (10, 1), (11, NULL);",
    )
    .unwrap();

    // WHEN: the test adds a foreign key without a name from `profiles` to
    // `auth.users`. Then it inserts a profile of user 99, who does not exist,
    // and deletes user 1.
    conn.execute(
        "ALTER TABLE profiles ADD FOREIGN KEY (user_id) REFERENCES auth.users (id)
         ON DELETE CASCADE",
    )
    .unwrap();
    let error = conn
        .execute("INSERT INTO profiles VALUES (12, 99)")
        .unwrap_err();
    conn.execute("DELETE FROM auth.users WHERE id = 1").unwrap();

    // THEN: the foreign key has the name that PostgreSQL gives it. The insert
    // fails, and the delete of user 1 deletes profile 10.
    assert_eq!(
        rows(
            &conn,
            "SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint WHERE contype = 'f'"
        ),
        "profiles_user_id_fkey|FOREIGN KEY (user_id) REFERENCES auth.users(id) ON DELETE CASCADE"
    );
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (user_id)=(99) is not present in table "users"."#)
    );
    assert_eq!(rows(&conn, "SELECT id FROM profiles ORDER BY id"), "11");
}

// E-122: ADD COLUMN with REFERENCES
// tursopg: SQLSTATE 0A000, a REFERENCES clause in ALTER TABLE ADD COLUMN is
// not supported.
// PostgreSQL: adds the column and the foreign key. After that, an update of
// `user_id` to a user that does not exist fails with SQLSTATE 23503.
#[turso_macros::test]
fn gap_e_122_tursopg_returns_wrong_result_alter_table_adds_a_column_that_references_another_schema(
    db: TempDatabase,
) {
    // GIVEN: users in `auth`, and a `profiles` table in `public` without a
    // `user_id` column.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE TABLE auth.users (id int PRIMARY KEY);
         CREATE TABLE profiles (id int PRIMARY KEY);
         INSERT INTO auth.users VALUES (1);
         INSERT INTO profiles VALUES (10);",
    )
    .unwrap();

    // WHEN: a column that references `auth.users` is added to `profiles`.
    let error = conn
        .execute("ALTER TABLE profiles ADD COLUMN user_id int REFERENCES auth.users (id)")
        .unwrap_err();

    // THEN: the statement is refused and adds no foreign key.
    assert_eq!(error.sqlstate, "0A000");
    assert_eq!(
        rows(
            &conn,
            "SELECT count(*) FROM pg_constraint WHERE contype = 'f'"
        ),
        "0"
    );
}

#[turso_macros::test]
fn drop_of_the_column_of_a_foreign_key_to_another_schema_drops_the_foreign_key(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    let conn = connect_to_users_and_profiles(&db);

    // WHEN: the column `user_id` of `profiles` is dropped.
    conn.execute("ALTER TABLE profiles DROP COLUMN user_id")
        .unwrap();

    // THEN: the column is gone, and user 1 can be deleted.
    assert_eq!(rows(&conn, "SELECT id FROM profiles"), "10");
    conn.execute("DELETE FROM auth.users WHERE id = 1").unwrap();
}

// E-124: ALTER TABLE SET SCHEMA
// tursopg: SQLSTATE 0A000, ALTER TABLE ... SET SCHEMA is not supported.
// PostgreSQL: moves the table to `identity`, and the foreign key follows it.
// After that, a delete of user 1 from `identity.users` fails with SQLSTATE
// 23503.
#[turso_macros::test]
fn gap_e_124_tursopg_returns_wrong_result_move_of_the_parent_table_to_another_schema(
    db: TempDatabase,
) {
    // GIVEN: users 1 and 2 in `auth`, profile 10 of user 1 in `public`, and
    // an empty schema `identity`.
    let conn = connect_to_users_and_profiles(&db);
    conn.execute("CREATE SCHEMA identity").unwrap();

    // WHEN: `auth.users` is moved to the schema `identity`.
    let error = conn
        .execute("ALTER TABLE auth.users SET SCHEMA identity")
        .unwrap_err();

    // THEN: the statement is refused and the table stays in `auth`.
    assert_eq!(error.sqlstate, "0A000");
    assert_eq!(rows(&conn, "SELECT count(*) FROM auth.users"), "2");
}

// E-125: ALTER SCHEMA RENAME
// tursopg: SQLSTATE 0A000, ALTER SCHEMA ... RENAME is not supported.
// PostgreSQL: renames the schema, and the foreign key follows it. After
// that, a delete of user 1 from `identity.users` fails with SQLSTATE 23503.
#[turso_macros::test]
fn gap_e_125_tursopg_returns_wrong_result_rename_of_the_schema_of_the_parent(db: TempDatabase) {
    // GIVEN: users 1 and 2 in `auth`, and profile 10 of user 1 in `public`.
    let conn = connect_to_users_and_profiles(&db);

    // WHEN: the schema `auth` is renamed to `identity`.
    let error = conn
        .execute("ALTER SCHEMA auth RENAME TO identity")
        .unwrap_err();

    // THEN: the statement is refused and the schema keeps its name.
    assert_eq!(error.sqlstate, "0A000");
    assert_eq!(rows(&conn, "SELECT count(*) FROM auth.users"), "2");
}
