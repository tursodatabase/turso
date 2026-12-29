//! The names that CREATE TABLE gives to FOREIGN KEY and CHECK constraints
//! without a name, and what a database keeps of them when it is closed and
//! opened again. A name depends on the other constraints of the schema at the
//! time of the statement, so the database must store the name.
//! The same holds for the name of a NOT NULL constraint, which only its row of
//! pg_constraint has.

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

/// The name and the definition of each NOT NULL constraint of the table `t`,
/// in the order of their oids.
fn not_null_constraints(conn: &Connection) -> Vec<String> {
    conn.query(
        "SELECT conname || ': ' || pg_get_constraintdef(oid) FROM pg_constraint \
         WHERE conrelid = 't'::regclass AND contype = 'n' ORDER BY oid",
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
fn not_null_constraints_stay_the_same_after_a_reopen(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute(
        "CREATE TABLE t (a int CONSTRAINT a_nn NOT NULL PRIMARY KEY, b serial, c int NOT NULL, \
         d int, e serial)",
    )
    .unwrap();
    conn.execute("ALTER TABLE t RENAME COLUMN c TO cc").unwrap();
    conn.execute("ALTER TABLE t ALTER COLUMN d SET NOT NULL")
        .unwrap();
    conn.execute("ALTER TABLE t ALTER COLUMN e DROP NOT NULL")
        .unwrap();
    let mut constraints = vec![
        "a_nn: NOT NULL a",
        "t_b_not_null: NOT NULL b",
        "t_c_not_null: NOT NULL cc",
        "t_d_not_null: NOT NULL d",
    ];
    assert_eq!(not_null_constraints(&conn), constraints);

    drop(conn);
    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(not_null_constraints(&conn), constraints);
    // The schema reads the stored text of the table again. The column with
    // the NOT NULL that has a name is still the primary key.
    let error = conn
        .execute("INSERT INTO t (a, cc) VALUES (NULL, 1)")
        .unwrap_err()
        .to_string();
    assert!(error.contains("not-null constraint"), "{error}");

    // A new default name avoids the name that the stored row has.
    conn.execute("ALTER TABLE t ADD COLUMN c int NOT NULL DEFAULT 0")
        .unwrap();
    constraints.push("t_c_not_null1: NOT NULL c");
    assert_eq!(not_null_constraints(&conn), constraints);
}
