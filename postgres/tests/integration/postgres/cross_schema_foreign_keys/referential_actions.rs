//! The `ON DELETE` and `ON UPDATE` actions of a foreign key, where the
//! action changes rows of another schema.

use super::rows;
use crate::common::TempDatabase;

#[turso_macros::test]
fn cascade_that_leaves_a_row_of_a_third_schema_without_a_parent_fails(db: TempDatabase) {
    // GIVEN: users in `auth` that reference tenants in `org` with
    // `ON DELETE CASCADE`, and an audit log in `public` that references the
    // users without an action. Tenant 1 has user 1, who has one log row.
    let conn = db.connect_postgres();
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
fn on_delete_restrict_fails_before_the_cascade_of_a_key_that_is_declared_after_it(
    db: TempDatabase,
) {
    // GIVEN: a membership in `public` that references user 1 in `auth`
    // through two foreign keys. The first key has `ON DELETE RESTRICT`, and
    // the second key has `ON DELETE CASCADE`.
    let conn = db.connect_postgres();
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE TABLE auth.users (id int PRIMARY KEY);
         CREATE TABLE memberships (
             id int PRIMARY KEY,
             owner_id int REFERENCES auth.users (id) ON DELETE RESTRICT,
             member_id int REFERENCES auth.users (id) ON DELETE CASCADE
         );
         INSERT INTO auth.users VALUES (1);
         INSERT INTO memberships VALUES (10, 1, 1);",
    )
    .unwrap();

    // WHEN: user 1 is deleted.
    let error = conn
        .execute("DELETE FROM auth.users WHERE id = 1")
        .unwrap_err();

    // THEN: the delete fails with the error of the RESTRICT key, and the user
    // and the membership stay.
    assert_eq!(error.sqlstate, "23001");
    assert_eq!(
        error.constraint_name.as_deref(),
        Some("memberships_owner_id_fkey")
    );
    assert_eq!(rows(&conn, "SELECT count(*) FROM auth.users"), "1");
    assert_eq!(rows(&conn, "SELECT count(*) FROM memberships"), "1");
}

#[turso_macros::test]
fn on_delete_restrict_fails_when_a_cascade_through_another_table_deletes_the_row(db: TempDatabase) {
    // GIVEN: user 1 in `auth` with profile 10 in `public`, and invoice 500 in
    // `billing` of that user and that profile. The profile follows its user
    // with `ON DELETE CASCADE`. The invoice follows its profile with
    // `ON DELETE CASCADE`, and references its user with `ON DELETE RESTRICT`.
    let conn = db.connect_postgres();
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
             user_id int REFERENCES auth.users (id) ON DELETE RESTRICT,
             profile_id int REFERENCES profiles (id) ON DELETE CASCADE
         );
         INSERT INTO auth.users VALUES (1);
         INSERT INTO profiles VALUES (10, 1);
         INSERT INTO billing.invoices VALUES (500, 1, 10);",
    )
    .unwrap();

    // WHEN: user 1 is deleted.
    let error = conn
        .execute("DELETE FROM auth.users WHERE id = 1")
        .unwrap_err();

    // THEN: the delete fails with the error of the RESTRICT key, and all the
    // rows stay. The delete of the profile would delete the invoice, but
    // PostgreSQL checks the RESTRICT before that second delete.
    assert_eq!(error.sqlstate, "23001");
    assert_eq!(
        error.constraint_name.as_deref(),
        Some("invoices_user_id_fkey")
    );
    assert_eq!(
        rows(
            &conn,
            "SELECT (SELECT count(*) FROM auth.users),
                    (SELECT count(*) FROM profiles),
                    (SELECT count(*) FROM billing.invoices)"
        ),
        "1|1|1"
    );
}

// D-53: ON DELETE RESTRICT after the ON DELETE CASCADE of the same child row
// tursopg: SQLSTATE 23001 with the error of the RESTRICT key. The user and
// the membership stay.
// PostgreSQL: the delete succeeds. The CASCADE of the first key deletes the
// membership before the RESTRICT of the second key looks for it.
#[turso_macros::test]
fn gap_d_53_tursopg_returns_wrong_result_on_delete_restrict_after_a_cascade_of_the_same_row(
    db: TempDatabase,
) {
    // GIVEN: a membership in `public` that references user 1 in `auth`
    // through two foreign keys. The first key has `ON DELETE CASCADE`, and
    // the second key has `ON DELETE RESTRICT`.
    let conn = db.connect_postgres();
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE TABLE auth.users (id int PRIMARY KEY);
         CREATE TABLE memberships (
             id int PRIMARY KEY,
             member_id int REFERENCES auth.users (id) ON DELETE CASCADE,
             owner_id int REFERENCES auth.users (id) ON DELETE RESTRICT
         );
         INSERT INTO auth.users VALUES (1);
         INSERT INTO memberships VALUES (10, 1, 1);",
    )
    .unwrap();

    // WHEN: user 1 is deleted.
    let error = conn
        .execute("DELETE FROM auth.users WHERE id = 1")
        .unwrap_err();

    // THEN: the delete fails, and the user and the membership stay.
    assert_eq!(error.sqlstate, "23001");
    assert_eq!(rows(&conn, "SELECT count(*) FROM auth.users"), "1");
    assert_eq!(rows(&conn, "SELECT count(*) FROM memberships"), "1");
}

#[turso_macros::test]
fn a_table_foreign_key_before_a_column_reference_applies_first(db: TempDatabase) {
    // GIVEN: a profile of user 1 whose table writes
    // `FOREIGN KEY (user_id) REFERENCES auth.users ON DELETE SET DEFAULT`
    // before the column `user_id`, which has
    // `REFERENCES auth.users ON DELETE SET NULL`. The database was closed and
    // opened again, so the keys come from the stored SQL.
    let conn = db.connect_postgres();
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE TABLE auth.users (id int PRIMARY KEY);
         CREATE TABLE profiles (
             id int PRIMARY KEY,
             FOREIGN KEY (user_id) REFERENCES auth.users (id) ON DELETE SET DEFAULT,
             user_id int DEFAULT 2 REFERENCES auth.users (id) ON DELETE SET NULL
         );
         INSERT INTO auth.users VALUES (1), (2);
         INSERT INTO profiles VALUES (10, 1);",
    )
    .unwrap();
    drop(conn);
    let db = db.reopen();
    let conn = db.connect_postgres();

    // WHEN: user 1 is deleted.
    conn.execute("DELETE FROM auth.users WHERE id = 1").unwrap();

    // THEN: the table constraint, which is older, sets the default first,
    // and the key of the column finds no row of user 1.
    assert_eq!(rows(&conn, "SELECT id, user_id FROM profiles"), "10|2");
}

#[turso_macros::test]
fn create_table_accepts_a_column_reference_after_a_table_foreign_key(db: TempDatabase) {
    // GIVEN: a schema `auth` with a table of users.
    let conn = db.connect_postgres();
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE TABLE auth.users (id int PRIMARY KEY);
         INSERT INTO auth.users VALUES (1), (2);",
    )
    .unwrap();

    // WHEN: a table writes `FOREIGN KEY ... REFERENCES auth.users` before a
    // column with `REFERENCES auth.users` (NO ACTION, CASCADE, or RESTRICT
    // before CASCADE).
    conn.execute(
        "CREATE TABLE edges (
             src int,
             FOREIGN KEY (src) REFERENCES auth.users (id),
             dst int REFERENCES auth.users (id)
         );
         CREATE TABLE messages (
             id int PRIMARY KEY,
             sender_id int,
             FOREIGN KEY (sender_id) REFERENCES auth.users (id),
             receiver_id int REFERENCES auth.users (id) ON DELETE CASCADE
         );
         CREATE TABLE memberships (
             id int PRIMARY KEY,
             owner_id int,
             FOREIGN KEY (owner_id) REFERENCES auth.users (id) ON DELETE RESTRICT,
             member_id int REFERENCES auth.users (id) ON DELETE CASCADE
         );
         INSERT INTO edges VALUES (1, 2);
         INSERT INTO messages VALUES (10, 1, 2);
         INSERT INTO memberships VALUES (20, 1, 1);",
    )
    .unwrap();

    // THEN: the tables are created and the foreign keys are enforced, with
    // RESTRICT failing before CASCADE as in PostgreSQL.
    let error = conn
        .execute("INSERT INTO edges VALUES (1, 99)")
        .unwrap_err();
    assert_eq!(error.sqlstate, "23503");
    let restrict_error = conn
        .execute("DELETE FROM auth.users WHERE id = 1")
        .unwrap_err();
    assert_eq!(restrict_error.sqlstate, "23503");
    conn.execute("DELETE FROM auth.users WHERE id = 2")
        .unwrap_err();
    conn.execute("DELETE FROM edges").unwrap();
    conn.execute("DELETE FROM auth.users WHERE id = 2").unwrap();
    assert_eq!(rows(&conn, "SELECT count(*) FROM messages"), "0");
}

#[turso_macros::test]
fn create_table_refuses_a_column_restrict_after_a_table_foreign_key_action(db: TempDatabase) {
    // GIVEN: users in schema `auth` and teams in `public`.
    let conn = db.connect_postgres();
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE TABLE auth.users (id int PRIMARY KEY);
         CREATE TABLE teams (id int PRIMARY KEY);",
    )
    .unwrap();

    // WHEN: a table writes a `FOREIGN KEY` constraint with CASCADE before a
    // column whose `REFERENCES` clause names the same table with RESTRICT for
    // the same event. PostgreSQL applies the CASCADE first, and RESTRICT then
    // finds no child row. tursopg checks RESTRICT before all actions. The
    // last table names `teams` once with its schema and once without.
    let delete_error = conn
        .execute(
            "CREATE TABLE memberships (
                 id int PRIMARY KEY,
                 owner_id int,
                 FOREIGN KEY (owner_id) REFERENCES auth.users (id) ON DELETE CASCADE,
                 member_id int REFERENCES auth.users (id) ON DELETE RESTRICT
             )",
        )
        .unwrap_err();
    let update_error = conn
        .execute(
            "CREATE TABLE posts (
                 id int PRIMARY KEY,
                 FOREIGN KEY (author_id) REFERENCES auth.users (id) ON UPDATE CASCADE,
                 author_id int REFERENCES auth.users (id) ON UPDATE RESTRICT
             )",
        )
        .unwrap_err();
    let qualified_error = conn
        .execute(
            "CREATE TABLE players (
                 id int PRIMARY KEY,
                 FOREIGN KEY (team_id) REFERENCES public.teams (id) ON DELETE CASCADE,
                 team_id int REFERENCES teams (id) ON DELETE RESTRICT
             )",
        )
        .unwrap_err();

    // THEN: tursopg refuses the statements as not supported, naming the
    // parent table without the internal name of its schema, and does not
    // create the tables.
    assert_eq!(delete_error.sqlstate, "0A000");
    assert!(
        delete_error.message.contains("\"users\"") && !delete_error.message.contains("__turso_ns"),
        "unexpected message: {}",
        delete_error.message
    );
    assert_eq!(update_error.sqlstate, "0A000");
    assert_eq!(qualified_error.sqlstate, "0A000");
    assert_eq!(
        rows(
            &conn,
            "SELECT count(*) FROM pg_class
             WHERE relname IN ('memberships', 'posts', 'players')"
        ),
        "0"
    );
}

// D-54: ON UPDATE RESTRICT after the ON UPDATE CASCADE of the same child row
// tursopg: SQLSTATE 23001 with the error of the RESTRICT key. The user keeps
// the old key, and the post too.
// PostgreSQL: the update succeeds. The CASCADE of the first key changes the
// post before the RESTRICT of the second key looks for it.
#[turso_macros::test]
fn gap_d_54_tursopg_returns_wrong_result_on_update_restrict_after_a_cascade_of_the_same_row(
    db: TempDatabase,
) {
    // GIVEN: a post in `public` whose `author_id` references user 1 in `auth`
    // through two foreign keys. The first key has `ON UPDATE CASCADE`, and
    // the second key has `ON UPDATE RESTRICT`.
    let conn = db.connect_postgres();
    conn.execute(
        "CREATE SCHEMA auth;
         CREATE TABLE auth.users (id int PRIMARY KEY);
         CREATE TABLE posts (
             id int PRIMARY KEY,
             author_id int,
             FOREIGN KEY (author_id) REFERENCES auth.users (id) ON UPDATE CASCADE,
             FOREIGN KEY (author_id) REFERENCES auth.users (id) ON UPDATE RESTRICT
         );
         INSERT INTO auth.users VALUES (1);
         INSERT INTO posts VALUES (10, 1);",
    )
    .unwrap();

    // WHEN: user 1 gets the key 2.
    let error = conn
        .execute("UPDATE auth.users SET id = 2 WHERE id = 1")
        .unwrap_err();

    // THEN: the update fails, and the user and the post keep key 1.
    assert_eq!(error.sqlstate, "23001");
    assert_eq!(rows(&conn, "SELECT id FROM auth.users"), "1");
    assert_eq!(rows(&conn, "SELECT id, author_id FROM posts"), "10|1");
}
