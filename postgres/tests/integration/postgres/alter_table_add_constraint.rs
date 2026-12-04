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

#[turso_macros::test]
fn unnamed_constraints_keep_free_names_when_prepared_again(db: TempDatabase) {
    check_names_when_prepared_again(db, false);
}

#[turso_macros::test]
fn unnamed_constraints_keep_free_names_when_prepared_again_in_mvcc(db: TempDatabase) {
    check_names_when_prepared_again(db, true);
}

#[turso_macros::test]
fn second_run_of_a_prepared_add_constraint_adds_no_second_name(db: TempDatabase) {
    check_second_run_of_a_prepared_add_constraint(db, false);
}

#[turso_macros::test]
fn second_run_of_a_prepared_add_constraint_adds_no_second_name_in_mvcc(db: TempDatabase) {
    check_second_run_of_a_prepared_add_constraint(db, true);
}

#[turso_macros::test]
fn foreign_keys_to_tables_with_long_names_are_kept_after_reopen(db: TempDatabase) {
    // GIVEN: two parent tables whose names have 60 bytes, one name of ASCII
    // characters and one of two-byte characters, and a child table with a
    // foreign key to each that ALTER TABLE added. The engine stores each
    // parent table under a name with its schema in front, which has more
    // than the 63 bytes that PostgreSQL allows in a name.
    let parents = ["a".repeat(60), "\u{e9}".repeat(30)];
    let conn = connect(&db, false);
    conn.execute("CREATE TABLE c (x text, y text)").unwrap();
    for (parent, column) in parents.iter().zip(["x", "y"]) {
        conn.execute(format!(
            "CREATE TABLE \"{parent}\" (k text PRIMARY KEY);
             INSERT INTO \"{parent}\" VALUES ('present');
             ALTER TABLE c ADD FOREIGN KEY ({column}) REFERENCES \"{parent}\";"
        ))
        .unwrap();
    }
    conn.close().unwrap();
    drop(conn);

    // WHEN: the database is opened again.
    let db = db.reopen();
    let conn = connect(&db, false);

    // THEN: each foreign key refuses a key that its parent table does not
    // have, and the table accepts a row whose keys the parent tables have.
    for row in ["('missing', 'present')", "('present', 'missing')"] {
        let error = conn
            .execute(format!("INSERT INTO c VALUES {row}"))
            .unwrap_err();
        assert_eq!(error.sqlstate, "23503", "{row}: {}", error.message);
    }
    conn.execute("INSERT INTO c VALUES ('present', 'present')")
        .unwrap();
    assert_eq!(rows(&conn, "SELECT x, y FROM c"), "present|present");
    assert_eq!(integrity_check(&conn), ["ok"]);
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

fn check_names_when_prepared_again(db: TempDatabase, mvcc: bool) {
    // GIVEN: `t` with a CHECK and a FOREIGN KEY that have the default names
    // `t_a_check` and `t_a_fkey`, and an index `t_b_key` of another table.
    let conn = connect(&db, mvcc);
    let other = db.connect_postgres();
    for sql in [
        "CREATE TABLE p (id int PRIMARY KEY)",
        "CREATE TABLE t (a int, b int)",
        "CREATE TABLE other_t (x int)",
        "CREATE INDEX t_b_key ON other_t (x)",
        "ALTER TABLE t ADD CHECK (a > 0)",
        "ALTER TABLE t ADD FOREIGN KEY (a) REFERENCES p",
    ] {
        conn.execute(sql).unwrap();
    }

    // WHEN: each statement below is prepared, then another connection changes
    // the schema, so that the statement is prepared again before it runs.
    let statements = [
        "ALTER TABLE t ADD CHECK (a > 1)",
        "ALTER TABLE t ADD FOREIGN KEY (a) REFERENCES p",
        "ALTER TABLE t ADD UNIQUE (b)",
    ];
    for (number, sql) in statements.into_iter().enumerate() {
        let mut stmt = conn.prepare(sql).unwrap();
        other
            .execute(format!("CREATE TABLE z{number} (k int)"))
            .unwrap();
        stmt.run_ignore_rows().unwrap();
        assert_eq!(
            stmt.stmt_status(turso_core::StatementStatusCounter::Reprepare),
            1,
            "{sql}"
        );
    }

    // THEN: each new constraint has the name that PostgreSQL gives it, which
    // no constraint of the table and no relation of the schema has.
    assert_eq!(
        rows(
            &conn,
            "SELECT conname FROM pg_constraint WHERE conrelid = 't'::regclass ORDER BY conname"
        ),
        "t_a_check ; t_a_check1 ; t_a_fkey ; t_a_fkey1 ; t_b_key1"
    );
}

fn check_second_run_of_a_prepared_add_constraint(db: TempDatabase, mvcc: bool) {
    // GIVEN: a table `t`, and two prepared statements that add a CHECK
    // constraint to it. One gives the name `c`, and one gives no name.
    let conn = connect(&db, mvcc);
    conn.execute("CREATE TABLE t (a int)").unwrap();
    let mut named = conn
        .prepare("ALTER TABLE t ADD CONSTRAINT c CHECK (a > 0)")
        .unwrap();
    let mut unnamed = conn.prepare("ALTER TABLE t ADD CHECK (a > 1)").unwrap();

    // WHEN: each statement runs two times. A run changes the schema, so the
    // next run prepares the statement again from its text.
    named.run_ignore_rows().unwrap();
    named.reset().unwrap();
    let named_error = named.run_ignore_rows().unwrap_err();
    unnamed.run_ignore_rows().unwrap();
    unnamed.reset().unwrap();
    let unnamed_error = unnamed.run_ignore_rows().unwrap_err();

    // THEN: the second run of each statement fails, because the first run
    // used the name, and `t` has no two constraints with the same name.
    // PostgreSQL gives the same error for `c`. For the constraint without a
    // name, it chooses the next free name, `t_a_check1`, but here the text
    // of the statement names the constraint after the first prepare.
    assert_eq!(named_error.sqlstate, "42710");
    assert_eq!(
        named_error.message,
        r#"constraint "c" for relation "t" already exists"#
    );
    assert_eq!(unnamed_error.sqlstate, "42710");
    assert_eq!(
        unnamed_error.message,
        r#"constraint "t_a_check" for relation "t" already exists"#
    );
    assert_eq!(
        rows(
            &conn,
            "SELECT conname FROM pg_constraint WHERE conrelid = 't'::regclass ORDER BY conname"
        ),
        "c ; t_a_check"
    );
    assert_eq!(integrity_check(&conn), ["ok"]);
}

/// A connection that checks foreign keys, in MVCC mode if `mvcc` is set.
fn connect(db: &TempDatabase, mvcc: bool) -> Connection {
    if mvcc {
        switch_to_mvcc_journal_mode(db);
    }
    connect_with_foreign_keys(db)
}
