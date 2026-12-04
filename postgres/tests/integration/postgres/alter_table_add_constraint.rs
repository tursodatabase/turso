//! ALTER TABLE ... ADD CONSTRAINT of a UNIQUE, FOREIGN KEY or CHECK
//! constraint, in cases that a .sqltest file cannot express: a reopen of the
//! database, MVCC, and a query after a failed statement. The other tests are
//! in `conformance/pg-sqltests/alter-table-add-constraint.sqltest`.

use super::cross_schema_foreign_keys::{
    connect_with_foreign_keys, rows, switch_to_mvcc_journal_mode,
};
use super::descriptions::integrity_check;
use crate::common::TempDatabase;
use turso_pg::Connection;

/// The UNIQUE, FOREIGN KEY and CHECK constraints of `pets`.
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

#[turso_macros::test]
fn added_constraints_fail_in_the_same_order_after_reopen(db: TempDatabase) {
    check_order_of_added_constraints(db, false);
}

#[turso_macros::test]
fn added_constraints_fail_in_the_same_order_after_reopen_in_mvcc(db: TempDatabase) {
    check_order_of_added_constraints(db, true);
}

#[turso_macros::test]
fn failed_add_constraint_leaves_the_table_as_it_was(db: TempDatabase) {
    check_failed_add_constraint(db, false);
}

#[turso_macros::test]
fn failed_add_constraint_leaves_the_table_as_it_was_in_mvcc(db: TempDatabase) {
    check_failed_add_constraint(db, true);
}

#[turso_macros::test]
fn add_unique_on_the_primary_key_column_is_refused(db: TempDatabase) {
    check_add_unique_on_the_primary_key_column(db, false);
}

#[turso_macros::test]
fn add_unique_on_the_primary_key_column_is_refused_in_mvcc(db: TempDatabase) {
    check_add_unique_on_the_primary_key_column(db, true);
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

    // WHEN: the database is opened again.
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

fn check_failed_add_constraint(db: TempDatabase, mvcc: bool) {
    // GIVEN: two rows of `items` with code 'a' and a quantity of 0. The row
    // of item 2 has owner 99, who does not exist.
    let conn = connect(&db, mvcc);
    conn.execute(
        "CREATE TABLE owners (id int PRIMARY KEY);
         CREATE TABLE items (id int PRIMARY KEY, code text, qty int, owner_id int);
         INSERT INTO owners VALUES (1);
         INSERT INTO items VALUES (1, 'a', 0, 1), (2, 'a', 0, 99);",
    )
    .unwrap();

    // WHEN: a UNIQUE constraint on `code`, a CHECK constraint that the
    // quantity is positive and a foreign key to `owners` are added.
    let unique_error = conn
        .execute("ALTER TABLE items ADD UNIQUE (code)")
        .unwrap_err();
    let check_error = conn
        .execute("ALTER TABLE items ADD CHECK (qty > 0)")
        .unwrap_err();
    let foreign_key_error = conn
        .execute("ALTER TABLE items ADD FOREIGN KEY (owner_id) REFERENCES owners")
        .unwrap_err();

    // THEN: the three statements fail as in PostgreSQL. The table has no
    // new constraint and no new index, and it accepts more such rows.
    assert_eq!(unique_error.sqlstate, "23505");
    assert_eq!(
        unique_error.message,
        r#"could not create unique index "items_code_key""#
    );
    assert_eq!(
        unique_error.detail.as_deref(),
        Some("Key (code)=(a) is duplicated.")
    );
    assert_eq!(check_error.sqlstate, "23514");
    assert_eq!(
        check_error.message,
        r#"check constraint "items_qty_check" of relation "items" is violated by some row"#
    );
    assert_eq!(check_error.detail, None);
    assert_eq!(foreign_key_error.sqlstate, "23503");
    assert_eq!(
        foreign_key_error.message,
        r#"insert or update on table "items" violates foreign key constraint "items_owner_id_fkey""#
    );
    assert_eq!(
        foreign_key_error.detail.as_deref(),
        Some(r#"Key (owner_id)=(99) is not present in table "owners"."#)
    );
    assert_eq!(
        rows(
            &conn,
            "SELECT conname FROM pg_constraint WHERE conrelid = 'items'::regclass AND contype <> 'n'"
        ),
        "items_pkey"
    );
    assert_eq!(
        rows(
            &conn,
            "SELECT indexname FROM pg_indexes WHERE tablename = 'items'"
        ),
        "items_pkey"
    );
    conn.execute("INSERT INTO items VALUES (3, 'a', 0, 98)")
        .unwrap();
    assert_eq!(integrity_check(&conn), ["ok"]);

    // The names stay free for constraints that the rows do not violate.
    conn.execute(
        "UPDATE items SET code = 'c' || id, qty = 1, owner_id = 1;
         ALTER TABLE items ADD UNIQUE (code);
         ALTER TABLE items ADD CHECK (qty > 0);
         ALTER TABLE items ADD FOREIGN KEY (owner_id) REFERENCES owners;",
    )
    .unwrap();
    assert_eq!(
        rows(
            &conn,
            "SELECT conname FROM pg_constraint
             WHERE conrelid = 'items'::regclass AND contype IN ('u', 'c', 'f') ORDER BY conname"
        ),
        "items_code_key ; items_owner_id_fkey ; items_qty_check"
    );
    assert_eq!(integrity_check(&conn), ["ok"]);
}

fn check_order_of_added_constraints(db: TempDatabase, mvcc: bool) {
    // GIVEN: a table with column-level and table-level CHECK and UNIQUE
    // constraints from CREATE TABLE, and CHECK and UNIQUE constraints that
    // ALTER TABLE added.
    let conn = connect(&db, mvcc);
    conn.execute(
        "CREATE TABLE scores (
             id int PRIMARY KEY,
             a int CONSTRAINT a_positive CHECK (a > 0),
             b int,
             tag text UNIQUE,
             CONSTRAINT b_positive CHECK (b > 0)
         );
         INSERT INTO scores VALUES (1, 1, 1, 't1');
         ALTER TABLE scores ADD CONSTRAINT a_small CHECK (a < 100);
         ALTER TABLE scores ADD CONSTRAINT b_small CHECK (b < 100);
         ALTER TABLE scores ADD UNIQUE (b);",
    )
    .unwrap();
    // Each row breaks two or more constraints.
    let rows_that_fail = [
        "INSERT INTO scores VALUES (2, -1, -1, 't2')",
        "INSERT INTO scores VALUES (2, 200, 200, 't2')",
        "INSERT INTO scores VALUES (2, -1, 200, 't2')",
        "INSERT INTO scores VALUES (2, 200, 1, 't2')",
        "INSERT INTO scores VALUES (2, 5, 1, 't1')",
    ];
    let failed_constraints = |conn: &Connection| -> Vec<String> {
        rows_that_fail
            .iter()
            .map(|sql| {
                let error = conn.execute(sql).unwrap_err();
                format!("{} {:?}", error.sqlstate, error.constraint_name)
            })
            .collect()
    };
    let before = failed_constraints(&conn);
    conn.close().unwrap();
    drop(conn);

    // WHEN: the database is opened again.
    let db = db.reopen();
    let conn = connect(&db, mvcc);

    // THEN: each row fails with the same constraint as before the reopen,
    // because the schema has the constraints in the order that a load
    // gives them.
    assert_eq!(failed_constraints(&conn), before);
}

fn check_add_unique_on_the_primary_key_column(db: TempDatabase, mvcc: bool) {
    // GIVEN: a table whose int PRIMARY KEY is the rowid. A load of the table
    // text reads the key as a constraint before the type of the key makes it
    // the rowid, and it keeps only one of two constraints on the same
    // columns.
    let conn = connect(&db, mvcc);
    conn.execute(
        "CREATE TABLE r (id int PRIMARY KEY, a int);
         INSERT INTO r VALUES (1, 1);",
    )
    .unwrap();

    // WHEN: a UNIQUE constraint on the key column is added.
    let error = conn.execute("ALTER TABLE r ADD UNIQUE (id)").unwrap_err();
    conn.close().unwrap();
    drop(conn);

    // THEN: the statement fails with SQLSTATE 0A000, and the database opens
    // again with the table as it was.
    assert_eq!(error.sqlstate, "0A000", "{}", error.message);
    let db = db.reopen();
    let conn = connect(&db, mvcc);
    assert_eq!(
        rows(
            &conn,
            "SELECT conname FROM pg_constraint WHERE conrelid = 'r'::regclass AND contype <> 'n'"
        ),
        "r_pkey"
    );
    assert_eq!(rows(&conn, "SELECT id, a FROM r"), "1|1");
    assert_eq!(integrity_check(&conn), ["ok"]);
}

/// A connection that checks foreign keys, in MVCC mode if `mvcc` is set.
fn connect(db: &TempDatabase, mvcc: bool) -> Connection {
    if mvcc {
        switch_to_mvcc_journal_mode(db);
    }
    connect_with_foreign_keys(db)
}
