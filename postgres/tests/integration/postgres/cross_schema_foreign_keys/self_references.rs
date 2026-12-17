//! A table of a schema whose foreign key references the table itself.

use super::rows;
use crate::common::TempDatabase;

#[turso_macros::test]
fn delete_of_a_row_that_its_own_table_in_a_schema_references_fails(db: TempDatabase) {
    // GIVEN: employee 1 in `org.employees`, who manages employee 2.
    let conn = db.connect_postgres();
    conn.execute(
        "CREATE SCHEMA org;
         CREATE TABLE org.employees (
             id int PRIMARY KEY,
             manager_id int REFERENCES org.employees (id)
         );
         INSERT INTO org.employees VALUES (1, NULL), (2, 1);",
    )
    .unwrap();

    // WHEN: employee 1 is deleted.
    let error = conn
        .execute("DELETE FROM org.employees WHERE id = 1")
        .unwrap_err();

    // THEN: the delete fails and the two employees stay.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(rows(&conn, "SELECT count(*) FROM org.employees"), "2");
}

/// As in PostgreSQL, TRUNCATE and DROP TABLE run no foreign key action on
/// the rows that they remove, so a key of the table on itself does not stop
/// them, even with RESTRICT. They still fail when a key of another table
/// references the table.
#[turso_macros::test]
fn truncate_and_drop_of_a_self_referencing_table_of_a_schema_are_accepted(db: TempDatabase) {
    // GIVEN: employee 1 in `org.employees`, who manages employee 1 and
    // employee 2 through a key with ON DELETE RESTRICT, and a review in
    // `org.reviews` that references employee 2.
    let conn = db.connect_postgres();
    conn.execute(
        "CREATE SCHEMA org;
         CREATE TABLE org.employees (
             id int PRIMARY KEY,
             manager_id int REFERENCES org.employees (id) ON DELETE RESTRICT
         );
         INSERT INTO org.employees VALUES (1, 1), (2, 1);
         CREATE TABLE org.reviews (employee_id int REFERENCES org.employees (id));
         INSERT INTO org.reviews VALUES (2);",
    )
    .unwrap();

    // WHEN: the employees are truncated, and then dropped, while
    // `org.reviews` references them.
    let truncate_error = conn.execute("TRUNCATE org.employees").unwrap_err();
    let drop_error = conn.execute("DROP TABLE org.employees").unwrap_err();

    // THEN: both statements fail, and the two employees stay.
    assert_eq!(truncate_error.sqlstate, "0A000");
    assert_eq!(drop_error.sqlstate, "2BP01");
    assert_eq!(rows(&conn, "SELECT count(*) FROM org.employees"), "2");

    // WHEN: `org.reviews` is dropped, and the employees are truncated.
    conn.execute("DROP TABLE org.reviews").unwrap();
    conn.execute("TRUNCATE org.employees").unwrap();

    // THEN: no employee is left.
    assert_eq!(rows(&conn, "SELECT count(*) FROM org.employees"), "0");

    // WHEN: the two employees are inserted again, and the table is dropped.
    conn.execute("INSERT INTO org.employees VALUES (1, 1), (2, 1)")
        .unwrap();
    conn.execute("DROP TABLE org.employees").unwrap();

    // THEN: the table is gone.
    assert_eq!(
        rows(
            &conn,
            "SELECT count(*) FROM pg_class WHERE relname = 'employees'"
        ),
        "0"
    );
}
