//! The names that CREATE TABLE gives to FOREIGN KEY and CHECK constraints
//! without a name, and what a database keeps of them when it is closed and
//! opened again. A name depends on the other constraints of the schema at the
//! time of the statement, so the database must store the name.

use crate::common::TempDatabase;
use turso_pg::Connection;

/// The table and the name of each FOREIGN KEY and CHECK constraint of a
/// table, in the order of the names. The catalog also has the CHECK
/// constraints of the domains of PostgreSQL, which belong to no table.
fn constraint_names(conn: &Connection) -> Vec<String> {
    conn.query(
        "SELECT conrelid::regclass::text || '.' || conname FROM pg_constraint \
         WHERE contype IN ('c', 'f') AND conrelid <> 0 ORDER BY conname",
    )
    .unwrap()
    .unwrap()
    .run_collect_rows()
    .unwrap()
    .into_iter()
    .map(|row| row[0].to_string())
    .collect()
}

#[turso_macros::test]
fn default_constraint_names_stay_the_same_after_a_reopen(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TYPE mood AS ENUM ('sad', 'ok')")
        .unwrap();
    conn.execute("CREATE TABLE p (id int PRIMARY KEY)").unwrap();
    // The stored text gets the type keys and the constraint names. The
    // columns of the type mood are before, between and after the constraints.
    let create_c = "CREATE TABLE c (m mood, a int REFERENCES p CHECK (a > 0), n mood, \
                    FOREIGN KEY (a) REFERENCES p, o mood DEFAULT 'ok')";
    conn.execute(create_c).unwrap();
    conn.execute("ALTER TABLE c RENAME TO c_old").unwrap();
    conn.execute(create_c).unwrap();
    let names = [
        "c_old.c_a_check",
        "c.c_a_check1",
        "c_old.c_a_fkey",
        "c_old.c_a_fkey1",
        "c.c_a_fkey2",
        "c.c_a_fkey3",
    ];
    assert_eq!(constraint_names(&conn), names);

    drop(conn);
    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(constraint_names(&conn), names);
    conn.execute("INSERT INTO p VALUES (1)").unwrap();
    conn.execute("INSERT INTO c (m, a, n) VALUES ('sad', 1, 'ok')")
        .unwrap();
    let error = conn
        .execute("INSERT INTO c (a) VALUES (-1)")
        .unwrap_err()
        .to_string();
    assert!(error.contains("c_a_check1"), "{error}");

    // The stored names do not change when a later statement makes a table
    // whose constraints would take the names that a new translation of the
    // stored text gives.
    conn.execute("ALTER TABLE c_old RENAME TO c_older").unwrap();
    conn.execute("ALTER TABLE c RENAME TO c_old").unwrap();
    conn.execute("CREATE TABLE c (a int REFERENCES p CHECK (a > 0))")
        .unwrap();
    let names = [
        "c_older.c_a_check",
        "c_old.c_a_check1",
        "c.c_a_check2",
        "c_older.c_a_fkey",
        "c_older.c_a_fkey1",
        "c_old.c_a_fkey2",
        "c_old.c_a_fkey3",
        "c.c_a_fkey4",
    ];
    assert_eq!(constraint_names(&conn), names);

    drop(conn);
    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(constraint_names(&conn), names);
}
