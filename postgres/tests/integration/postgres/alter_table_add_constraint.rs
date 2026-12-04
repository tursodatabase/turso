//! Tests of ALTER TABLE ... ADD CONSTRAINT of a UNIQUE, FOREIGN KEY or CHECK
//! constraint that a .sqltest file cannot express. These tests use:
//! - a reopen of the database
//! - MVCC
//!
//! The other tests are in
//! `conformance/pg-sqltests/alter-table-add-constraint.sqltest`.

use super::cross_schema_foreign_keys::{
    connect_with_foreign_keys, rows, switch_to_mvcc_journal_mode,
};
use super::descriptions::integrity_check;
use crate::common::TempDatabase;
use turso_pg::Connection;

/// The query that lists the UNIQUE, FOREIGN KEY and CHECK constraints of
/// `pets`.
const PETS_CONSTRAINTS: &str = "SELECT conname, contype::text, pg_get_constraintdef(oid)
    FROM pg_constraint
    WHERE conrelid = 'pets'::regclass AND contype IN ('u', 'f', 'c')
    ORDER BY conname";

#[turso_macros::test]
fn added_constraints_are_kept_after_reopen(db: TempDatabase) {
    check_added_constraints_after_reopen(db, false);
}

#[turso_macros::test]
fn added_constraints_are_kept_after_reopen_in_mvcc(db: TempDatabase) {
    check_added_constraints_after_reopen(db, true);
}

fn check_added_constraints_after_reopen(db: TempDatabase, mvcc: bool) {
    // GIVEN: `pets` with a UNIQUE constraint from CREATE TABLE, and two
    // UNIQUE constraints, a foreign key and a CHECK constraint that ALTER
    // TABLE added.
    let conn = connect(&db, mvcc);
    conn.execute(
        "CREATE TABLE owners (id int PRIMARY KEY);
         CREATE TABLE pets (id int PRIMARY KEY, tag text UNIQUE, owner_id int, name text, age int);
         INSERT INTO owners VALUES (1), (2);
         INSERT INTO pets VALUES (10, 't1', 1, 'rex', 3), (11, 't2', 2, 'tom', 4);
         ALTER TABLE pets ADD UNIQUE (name);
         ALTER TABLE pets ADD CONSTRAINT pets_owner_age_key UNIQUE (owner_id, age);
         ALTER TABLE pets ADD FOREIGN KEY (owner_id) REFERENCES owners;
         ALTER TABLE pets ADD CHECK (age >= 0);",
    )
    .unwrap();
    let constraints = rows(&conn, PETS_CONSTRAINTS);
    conn.close().unwrap();
    drop(conn);

    // WHEN: the test opens the database again.
    let db = db.reopen();
    let conn = connect(&db, mvcc);

    // THEN: pg_constraint shows the same constraints, and each constraint
    // refuses a row that violates it.
    assert_eq!(
        constraints,
        "pets_age_check|c|CHECK ((age >= 0)) ; \
         pets_name_key|u|UNIQUE (name) ; \
         pets_owner_age_key|u|UNIQUE (owner_id, age) ; \
         pets_owner_id_fkey|f|FOREIGN KEY (owner_id) REFERENCES owners(id) ; \
         pets_tag_key|u|UNIQUE (tag)"
    );
    assert_eq!(rows(&conn, PETS_CONSTRAINTS), constraints);
    for (sql, sqlstate, constraint) in [
        (
            "INSERT INTO pets VALUES (12, 't1', 1, 'max', 5)",
            "23505",
            "pets_tag_key",
        ),
        (
            "INSERT INTO pets VALUES (12, 't3', 1, 'rex', 5)",
            "23505",
            "pets_name_key",
        ),
        (
            "INSERT INTO pets VALUES (12, 't3', 1, 'max', 3)",
            "23505",
            "pets_owner_age_key",
        ),
        (
            "INSERT INTO pets VALUES (12, 't3', 99, 'max', 5)",
            "23503",
            "pets_owner_id_fkey",
        ),
        (
            "INSERT INTO pets VALUES (12, 't3', 1, 'max', -1)",
            "23514",
            "pets_age_check",
        ),
    ] {
        let error = conn.execute(sql).unwrap_err();
        assert_eq!(
            (error.sqlstate, error.constraint_name.as_deref()),
            (sqlstate, Some(constraint)),
            "{sql}: {}",
            error.message
        );
    }
    conn.execute("INSERT INTO pets VALUES (12, 't3', 1, 'max', 5)")
        .unwrap();
    assert_eq!(rows(&conn, "SELECT count(*) FROM pets"), "3");
    assert_eq!(integrity_check(&conn), ["ok"]);
}

/// A connection that checks foreign keys, in MVCC mode if `mvcc` is true.
fn connect(db: &TempDatabase, mvcc: bool) -> Connection {
    if mvcc {
        switch_to_mvcc_journal_mode(db);
    }
    connect_with_foreign_keys(db)
}
