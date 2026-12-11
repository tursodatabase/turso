//! A table of a schema whose foreign key references the table itself. The
//! parent is the table of that schema, not a table with the same name in
//! another schema.

use super::{connect_with_foreign_keys, rows};
use crate::common::TempDatabase;

#[turso_macros::test]
fn self_reference_in_a_schema_is_not_satisfied_by_a_public_table_with_the_same_name(
    db: TempDatabase,
) {
    // GIVEN: `org.employees`, whose `manager_id` references `org.employees`,
    // and a table `public.employees` that has key 7.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA org;
         CREATE TABLE employees (id int PRIMARY KEY);
         CREATE TABLE org.employees (
             id int PRIMARY KEY,
             manager_id int REFERENCES org.employees (id)
         );
         INSERT INTO employees VALUES (7);",
    )
    .unwrap();

    // WHEN: an employee with manager 7 is inserted into `org.employees`.
    let error = conn
        .execute("INSERT INTO org.employees VALUES (1, 7)")
        .unwrap_err();

    // THEN: the insert fails, because `org.employees` has no key 7.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (manager_id)=(7) is not present in table "employees"."#)
    );
}

#[turso_macros::test]
fn self_reference_in_a_schema_accepts_rows_of_one_statement_that_reference_each_other(
    db: TempDatabase,
) {
    // GIVEN: an empty table `org.employees`, whose `manager_id` references
    // `org.employees`.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA org;
         CREATE TABLE org.employees (
             id int PRIMARY KEY,
             manager_id int REFERENCES org.employees (id)
         );",
    )
    .unwrap();

    // WHEN: one statement inserts two employees that manage each other.
    conn.execute("INSERT INTO org.employees VALUES (5, 6), (6, 5)")
        .unwrap();

    // THEN: the two rows are stored.
    assert_eq!(
        rows(
            &conn,
            "SELECT id, manager_id FROM org.employees ORDER BY id"
        ),
        "5|6 ; 6|5"
    );
}

#[turso_macros::test]
fn delete_of_a_row_that_its_own_table_in_a_schema_references_fails(db: TempDatabase) {
    // GIVEN: employee 1 in `org.employees`, who manages employee 2.
    let conn = connect_with_foreign_keys(&db);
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

#[turso_macros::test]
fn on_delete_cascade_follows_a_self_reference_in_a_schema(db: TempDatabase) {
    // GIVEN: folders in `org.folders` whose `parent_id` references
    // `org.folders` with `ON DELETE CASCADE`. Folder 3 is in folder 2, which
    // is in folder 1. Folder 4 is in no folder.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA org;
         CREATE TABLE org.folders (
             id int PRIMARY KEY,
             parent_id int REFERENCES org.folders (id) ON DELETE CASCADE
         );
         INSERT INTO org.folders VALUES (1, NULL), (2, 1), (3, 2), (4, NULL);",
    )
    .unwrap();

    // WHEN: folder 1 is deleted.
    conn.execute("DELETE FROM org.folders WHERE id = 1")
        .unwrap();

    // THEN: folders 1, 2 and 3 are gone, and folder 4 stays.
    assert_eq!(rows(&conn, "SELECT id FROM org.folders"), "4");
}

#[turso_macros::test]
fn delete_of_all_rows_of_a_self_referencing_table_of_a_schema_is_accepted(db: TempDatabase) {
    // GIVEN: employee 1 in `org.employees`, who manages employee 2, who
    // manages employee 3.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA org;
         CREATE TABLE org.employees (
             id int PRIMARY KEY,
             manager_id int REFERENCES org.employees (id)
         );
         INSERT INTO org.employees VALUES (1, NULL), (2, 1), (3, 2);",
    )
    .unwrap();

    // WHEN: one statement deletes all employees.
    conn.execute("DELETE FROM org.employees").unwrap();

    // THEN: no employee is left. No row is without a parent at the end of
    // the statement.
    assert_eq!(rows(&conn, "SELECT count(*) FROM org.employees"), "0");
}

#[turso_macros::test]
fn update_of_all_keys_of_a_self_referencing_table_of_a_schema_is_accepted(db: TempDatabase) {
    // GIVEN: employee 1 in `org.employees`, who manages employee 2, who
    // manages employee 3.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE SCHEMA org;
         CREATE TABLE org.employees (
             id int PRIMARY KEY,
             manager_id int REFERENCES org.employees (id)
         );
         INSERT INTO org.employees VALUES (1, NULL), (2, 1), (3, 2);",
    )
    .unwrap();

    // WHEN: one statement adds 10 to each key and to each reference.
    conn.execute("UPDATE org.employees SET id = id + 10, manager_id = manager_id + 10")
        .unwrap();

    // THEN: each employee has its new key and still references its manager.
    assert_eq!(
        rows(
            &conn,
            "SELECT id, manager_id FROM org.employees ORDER BY id"
        ),
        "11|NULL ; 12|11 ; 13|12"
    );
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
    let conn = connect_with_foreign_keys(&db);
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
