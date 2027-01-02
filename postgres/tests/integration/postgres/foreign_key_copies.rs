//! A subquery of RETURNING reads the target table as it was before the statement, so the
//! statement copies that table first. Foreign key actions run after the last row, so a table
//! that they change needs no copy. A copy is slow for a large table, so these tests read
//! core's plan and check that no statement copies a child table.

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
fn only_the_target_table_is_copied() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE orders (id int PRIMARY KEY, status text)",
        "CREATE TABLE items (order_id int REFERENCES orders (id) \
         ON DELETE CASCADE ON UPDATE CASCADE)",
    ] {
        conn.execute(sql).unwrap();
    }
    for statement in [
        "DELETE FROM orders WHERE id = 1",
        "UPDATE orders SET id = 5 WHERE id = 1",
        "UPDATE orders SET status = 'x' WHERE id = 1",
        "INSERT INTO orders VALUES (3, 'x')",
        "INSERT INTO orders VALUES (1, 'x') ON CONFLICT (id) DO NOTHING",
        "INSERT INTO orders VALUES (1, 'x') ON CONFLICT (id) DO UPDATE SET status = 'y'",
        "INSERT INTO orders VALUES (1, 'x') ON CONFLICT (id) DO UPDATE SET id = 5",
    ] {
        for (read, copies) in [("items", false), ("orders", true)] {
            let sql = format!("{statement} RETURNING (SELECT count(*) FROM {read})");
            assert_eq!(copies_a_table(&conn, &sql), copies, "{sql}");
        }
    }
}

#[test]
fn a_child_table_is_not_copied_for_any_action() {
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
    for (statement, child) in [
        ("DELETE FROM p", "on_delete"),
        ("DELETE FROM p", "on_update"),
        ("DELETE FROM p", "no_action"),
        ("UPDATE p SET k = k + 1", "on_delete"),
        ("UPDATE p SET k = k + 1", "on_update"),
        ("UPDATE p SET k = k + 1", "no_action"),
    ] {
        let sql = format!("{statement} RETURNING (SELECT count(*) FROM {child})");
        assert!(!copies_a_table(&conn, &sql), "{sql}");
    }
}

/// DELETE sets `child.k` to NULL, and that starts the ON UPDATE action of `follows_k`.
#[test]
fn a_grandchild_table_is_not_copied() {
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
    for grandchild in ["follows_k", "follows_id", "deleted_with_child"] {
        let sql = format!("DELETE FROM p RETURNING (SELECT count(*) FROM {grandchild})");
        assert!(!copies_a_table(&conn, &sql), "{sql}");
    }
}
