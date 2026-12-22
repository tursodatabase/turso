//! A subquery of RETURNING reads a table as it was before the statement. If a foreign key
//! action can change that table, the statement copies it first. The copy is slow for a large
//! table, so these tests read core's plan and check that no other statement makes one.

use crate::common::TempDatabase;
use turso_pg::Connection;

/// Whether `sql` copies a table before it writes.
fn copies_a_table(conn: &Connection, sql: &str) -> bool {
    let mut stmt = conn.inner().prepare(format!("EXPLAIN {sql}")).unwrap();
    stmt.run_collect_rows()
        .unwrap()
        .into_iter()
        .any(|row| row[3].to_string().starts_with("MATERIALIZE"))
}

/// The items of an order are deleted with it, and get its new id.
#[test]
fn a_child_table_is_copied_only_for_a_statement_that_starts_its_action() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE orders (id int PRIMARY KEY, status text)",
        "CREATE TABLE items (order_id int REFERENCES orders (id) \
         ON DELETE CASCADE ON UPDATE CASCADE)",
    ] {
        conn.execute(sql).unwrap();
    }
    for (statement, copies) in [
        ("DELETE FROM orders WHERE id = 1", true),
        ("UPDATE orders SET id = 5 WHERE id = 1", true),
        ("UPDATE orders SET status = 'x' WHERE id = 1", false),
        ("INSERT INTO orders VALUES (3, 'x')", false),
        (
            "INSERT INTO orders VALUES (1, 'x') ON CONFLICT (id) DO NOTHING",
            false,
        ),
        (
            "INSERT INTO orders VALUES (1, 'x') ON CONFLICT (id) DO UPDATE SET status = 'y'",
            false,
        ),
        (
            "INSERT INTO orders VALUES (1, 'x') ON CONFLICT (id) DO UPDATE SET id = 5",
            true,
        ),
    ] {
        let sql = format!("{statement} RETURNING (SELECT count(*) FROM items)");
        assert_eq!(copies_a_table(&conn, &sql), copies, "{sql}");
    }
}

/// DELETE starts only the ON DELETE action, and UPDATE only the ON UPDATE action.
#[test]
fn a_child_table_is_not_copied_for_the_action_of_another_statement() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE p (k int PRIMARY KEY)",
        "CREATE TABLE on_delete (k int REFERENCES p (k) ON DELETE SET NULL)",
        "CREATE TABLE on_update (k int REFERENCES p (k) ON UPDATE SET NULL)",
        "CREATE TABLE no_action (k int REFERENCES p (k))",
    ] {
        conn.execute(sql).unwrap();
    }
    for (statement, child, copies) in [
        ("DELETE FROM p", "on_delete", true),
        ("DELETE FROM p", "on_update", false),
        ("DELETE FROM p", "no_action", false),
        ("UPDATE p SET k = k + 1", "on_delete", false),
        ("UPDATE p SET k = k + 1", "on_update", true),
        ("UPDATE p SET k = k + 1", "no_action", false),
    ] {
        let sql = format!("{statement} RETURNING (SELECT count(*) FROM {child})");
        assert_eq!(copies_a_table(&conn, &sql), copies, "{sql}");
    }
}

/// DELETE sets `child.k` to NULL. That starts the ON UPDATE action of `follows_k`, but no ON
/// DELETE action, and no action of `follows_id`.
#[test]
fn a_grandchild_table_is_copied_when_the_action_on_the_child_starts_its_action() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE p (k int PRIMARY KEY)",
        "CREATE TABLE child (id int PRIMARY KEY, k int UNIQUE REFERENCES p (k) ON DELETE SET NULL)",
        "CREATE TABLE follows_k (k int REFERENCES child (k) ON UPDATE CASCADE)",
        "CREATE TABLE follows_id (id int REFERENCES child (id) ON UPDATE CASCADE)",
        "CREATE TABLE deleted_with_child (k int REFERENCES child (k) ON DELETE CASCADE)",
    ] {
        conn.execute(sql).unwrap();
    }
    for (grandchild, copies) in [
        ("follows_k", true),
        ("follows_id", false),
        ("deleted_with_child", false),
    ] {
        let sql = format!("DELETE FROM p RETURNING (SELECT count(*) FROM {grandchild})");
        assert_eq!(copies_a_table(&conn, &sql), copies, "{sql}");
    }
}
