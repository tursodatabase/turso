//! Tests of ALTER TABLE ... ADD CONSTRAINT of a UNIQUE, FOREIGN KEY or CHECK
//! constraint that a .sqltest file cannot express. These tests use:
//! - a reopen of the database
//! - MVCC
//! - a query after a failed statement
//! - a statement that the connection prepares again
//!
//! The other tests are in
//! `conformance/pg-sqltests/alter-table-add-constraint.sqltest`.

use super::cross_schema_foreign_keys::{rows, switch_to_mvcc_journal_mode};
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

#[turso_macros::test]
fn added_constraints_fail_in_the_same_order_after_reopen(db: TempDatabase) {
    check_order_of_added_constraints(db, false);
}

#[turso_macros::test]
fn added_constraints_fail_in_the_same_order_after_reopen_in_mvcc(db: TempDatabase) {
    check_order_of_added_constraints(db, true);
}

#[turso_macros::test]
fn added_unique_and_created_indexes_fail_in_the_same_order_after_reopen(db: TempDatabase) {
    check_order_of_added_unique_and_created_indexes(db, false);
}

#[turso_macros::test]
fn added_unique_and_created_indexes_fail_in_the_same_order_after_reopen_in_mvcc(db: TempDatabase) {
    check_order_of_added_unique_and_created_indexes(db, true);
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
fn unnamed_check_with_a_cast_to_a_type_of_a_schema_is_prepared_again(db: TempDatabase) {
    check_cast_to_a_type_of_a_schema_when_prepared_again(db, false);
}

#[turso_macros::test]
fn unnamed_check_with_a_cast_to_a_type_of_a_schema_is_prepared_again_in_mvcc(db: TempDatabase) {
    check_cast_to_a_type_of_a_schema_when_prepared_again(db, true);
}

#[turso_macros::test]
fn foreign_keys_to_tables_with_long_names_are_kept_after_reopen(db: TempDatabase) {
    // GIVEN: two parent tables with names of 60 bytes. One name has ASCII
    // characters, and the other name has two-byte characters. ALTER TABLE added
    // a foreign key from a child table to each parent table. The engine stores
    // each parent table under a name with its schema in front. That name has
    // more than the 63 bytes that PostgreSQL allows in a name.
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

    // WHEN: the test opens the database again.
    let db = db.reopen();
    let conn = connect(&db, false);

    // THEN: each foreign key refuses a key that its parent table does not have.
    // The child table accepts a row with keys that the parent tables have.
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

    // WHEN: the test adds a UNIQUE constraint on `code`, a CHECK constraint
    // that the quantity is positive, and a foreign key to `owners`.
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

    // WHEN: the test opens the database again.
    let db = db.reopen();
    let conn = connect(&db, mvcc);

    // THEN: each row fails with the same constraint as before the reopen. The
    // schema has the constraints in the order that a load gives them.
    assert_eq!(failed_constraints(&conn), before);
}

fn check_order_of_added_unique_and_created_indexes(db: TempDatabase, mvcc: bool) {
    // GIVEN: `codes` with a UNIQUE constraint on `c` from CREATE TABLE, a
    // unique index on `a` from CREATE INDEX, a UNIQUE constraint on `b` that
    // ALTER TABLE added after that index, and a unique index on `d` from a
    // CREATE INDEX after the ALTER TABLE.
    let conn = connect(&db, mvcc);
    conn.execute(
        "CREATE TABLE codes (a int, b int, c int UNIQUE, d int);
         INSERT INTO codes VALUES (1, 1, 1, 1);
         CREATE UNIQUE INDEX codes_a_idx ON codes (a);
         ALTER TABLE codes ADD UNIQUE (b);
         CREATE UNIQUE INDEX codes_d_idx ON codes (d);",
    )
    .unwrap();
    // Each row breaks two of the four unique keys. Together, the rows compare
    // each two keys.
    let rows_that_fail = [
        "INSERT INTO codes VALUES (1, 1, 2, 2)",
        "INSERT INTO codes VALUES (1, 2, 1, 2)",
        "INSERT INTO codes VALUES (1, 2, 2, 1)",
        "INSERT INTO codes VALUES (2, 1, 1, 2)",
        "INSERT INTO codes VALUES (2, 1, 2, 1)",
        "INSERT INTO codes VALUES (2, 2, 1, 1)",
    ];
    let failed_constraints = |conn: &Connection| -> Vec<String> {
        rows_that_fail
            .iter()
            .map(|sql| {
                let error = conn.execute(sql).unwrap_err();
                assert_eq!(error.sqlstate, "23505", "{sql}: {error}");
                error.constraint_name.clone().unwrap()
            })
            .collect()
    };
    let before = failed_constraints(&conn);
    conn.close().unwrap();
    drop(conn);

    // WHEN: the test opens the database again.
    let db = db.reopen();
    let conn = connect(&db, mvcc);

    // THEN: each row fails with the same unique key as before the reopen.
    assert_eq!(failed_constraints(&conn), before);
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

    // WHEN: `conn` prepares each statement below. Then another connection
    // changes the schema, so `conn` prepares the statement again before it
    // runs.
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

    // THEN: the second run of each statement fails. The first run used the
    // name, and `t` cannot have two constraints with the same name. PostgreSQL
    // gives the same error for `c`. For the constraint without a name,
    // PostgreSQL chooses the next free name, `t_a_check1`. Here, the text of
    // the statement names the constraint after the first prepare.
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

fn check_cast_to_a_type_of_a_schema_when_prepared_again(db: TempDatabase, mvcc: bool) {
    // GIVEN: a table `t` with a column of the enum `color` of the schema `s`.
    let conn = connect(&db, mvcc);
    let other = db.connect_postgres();
    for sql in [
        "CREATE SCHEMA s",
        "CREATE TYPE s.color AS ENUM ('red', 'green')",
        "CREATE TABLE t (c s.color)",
    ] {
        conn.execute(sql).unwrap();
    }

    // WHEN: `conn` prepares an ADD CHECK without a name that casts to
    // `s.color`. Then another connection changes the schema, so `conn`
    // prepares the statement again before it runs. The text that it prepares
    // again has the name of the constraint and the key of `s.color`.
    let mut stmt = conn
        .prepare("ALTER TABLE t ADD CHECK (c <> 'red'::s.color)")
        .unwrap();
    other.execute("CREATE TABLE z (k int)").unwrap();
    stmt.run_ignore_rows().unwrap();
    assert_eq!(
        stmt.stmt_status(turso_core::StatementStatusCounter::Reprepare),
        1
    );

    // THEN: the constraint has the name `t_c_check`, and it refuses `red`.
    assert_eq!(
        rows(
            &conn,
            "SELECT conname FROM pg_constraint WHERE conrelid = 't'::regclass"
        ),
        "t_c_check"
    );
    let error = conn.execute("INSERT INTO t VALUES ('red')").unwrap_err();
    assert_eq!(error.sqlstate, "23514");
}

/// A connection in MVCC mode if `mvcc` is true.
fn connect(db: &TempDatabase, mvcc: bool) -> Connection {
    if mvcc {
        switch_to_mvcc_journal_mode(db);
    }

    db.connect_postgres()
}

#[turso_macros::test]
fn chosen_names_of_foreign_keys_of_create_table_are_kept_after_reopen(db: TempDatabase) {
    // GIVEN: two unnamed foreign keys on `x`, and a CHECK with the name that PostgreSQL would
    // choose for the second key.
    let conn = db.connect_postgres();
    conn.execute(
        "CREATE TABLE zp (a int PRIMARY KEY);
         CREATE TABLE zc (x int REFERENCES zp, CONSTRAINT zc_x_fkey1 CHECK (x > 0),
                          FOREIGN KEY (x) REFERENCES zp);",
    )
    .unwrap();
    let query =
        "SELECT conname FROM pg_constraint WHERE conrelid = 'zc'::regclass ORDER BY conname";
    let names = rows(&conn, query);
    drop(conn);

    // WHEN: the test opens the database again.
    let db = db.reopen();
    let conn = db.connect_postgres();

    // THEN: the keys keep the names that PostgreSQL 18.7 chooses.
    assert_eq!(names, "zc_x_fkey ; zc_x_fkey1 ; zc_x_fkey2");
    assert_eq!(rows(&conn, query), names);
}

#[turso_macros::test]
fn dropped_constraint_is_gone_after_reopen(db: TempDatabase) {
    // GIVEN: a table with a named UNIQUE constraint enforced.
    let conn = db.connect_postgres();
    conn.execute(
        "CREATE TABLE t (a int, b int, CONSTRAINT t_ab_key UNIQUE (a, b));
         INSERT INTO t VALUES (1, 1);",
    )
    .unwrap();
    assert!(conn.execute("INSERT INTO t VALUES (1, 1)").is_err());

    // WHEN: the constraint is dropped, and dropped again with IF EXISTS.
    conn.execute("ALTER TABLE t DROP CONSTRAINT t_ab_key")
        .unwrap();
    conn.execute("ALTER TABLE t DROP CONSTRAINT IF EXISTS t_ab_key")
        .unwrap();
    // THEN: duplicates are allowed, and dropping a missing constraint
    // without IF EXISTS fails.
    conn.execute("INSERT INTO t VALUES (1, 1)").unwrap();
    assert!(conn
        .execute("ALTER TABLE t DROP CONSTRAINT t_ab_key")
        .is_err());
    let query =
        "SELECT conname FROM pg_constraint WHERE conrelid = 't'::regclass AND conname = 't_ab_key'";
    assert_eq!(rows(&conn, query), "");
    drop(conn);

    // WHEN: the database is reopened, THEN: the drop is kept.
    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(rows(&conn, query), "");
    conn.execute("INSERT INTO t VALUES (1, 1)").unwrap();
}

#[turso_macros::test]
fn alter_table_add_and_drop_column_if_exists(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE t (a int)").unwrap();
    // ADD COLUMN IF NOT EXISTS adds once and is then a no-op, as in PostgreSQL.
    conn.execute("ALTER TABLE t ADD COLUMN IF NOT EXISTS b int DEFAULT 7")
        .unwrap();
    conn.execute("ALTER TABLE t ADD COLUMN IF NOT EXISTS b text")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 2)").unwrap();
    // DROP COLUMN IF EXISTS drops once and is then a no-op.
    conn.execute("ALTER TABLE t DROP COLUMN IF EXISTS b")
        .unwrap();
    conn.execute("ALTER TABLE t DROP COLUMN IF EXISTS b")
        .unwrap();
    assert!(conn.execute("ALTER TABLE t DROP COLUMN b").is_err());
    assert!(conn
        .execute("ALTER TABLE t ADD COLUMN b int, ADD COLUMN IF NOT EXISTS c int")
        .is_err());
}

#[turso_macros::test]
fn alter_column_set_and_drop_default(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE t (a int, b int DEFAULT 1)")
        .unwrap();
    // SET DEFAULT replaces the default for later inserts.
    conn.execute("ALTER TABLE t ALTER COLUMN b SET DEFAULT 42")
        .unwrap();
    conn.execute("INSERT INTO t (a) VALUES (1)").unwrap();
    assert_eq!(rows(&conn, "SELECT a, b FROM t"), "1|42");
    // DROP DEFAULT removes it: the column becomes nullable with no default.
    conn.execute("ALTER TABLE t ALTER COLUMN b DROP DEFAULT")
        .unwrap();
    conn.execute("INSERT INTO t (a) VALUES (2)").unwrap();
    assert_eq!(
        rows(&conn, "SELECT a, b IS NULL FROM t ORDER BY a"),
        "1|0 ; 2|1"
    );
    drop(conn);

    // The changes are kept after reopening.
    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(
        rows(&conn, "SELECT a, b IS NULL FROM t ORDER BY a"),
        "1|0 ; 2|1"
    );
    conn.execute("ALTER TABLE t ALTER COLUMN b SET DEFAULT 7")
        .unwrap();
    conn.execute("INSERT INTO t (a) VALUES (3)").unwrap();
    assert_eq!(rows(&conn, "SELECT b FROM t WHERE a = 3"), "7");
    // Two SET DEFAULT subcommands in one statement run in order.
    conn.execute("CREATE TABLE u (x bigint, y int)").unwrap();
    conn.execute("ALTER TABLE u ALTER COLUMN x SET DEFAULT 10, ALTER COLUMN y SET DEFAULT 20")
        .unwrap();
    conn.execute("INSERT INTO u DEFAULT VALUES").unwrap();
    assert_eq!(rows(&conn, "SELECT x, y FROM u"), "10|20");
    // An EXTRACT expression as the default (dbos migration 132's shape).
    conn.execute(
        "ALTER TABLE u ALTER COLUMN x SET DEFAULT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000.0)::bigint",
    )
    .unwrap();
    conn.execute("INSERT INTO u (y) VALUES (1)").unwrap();
    let epoch_ms: i64 = rows(&conn, "SELECT x FROM u WHERE y = 1").parse().unwrap();
    assert!(epoch_ms > 1_000_000_000_000, "epoch ms default: {epoch_ms}");
    // A missing column is still an error.
    assert!(conn
        .execute("ALTER TABLE t ALTER COLUMN nosuch SET DEFAULT 1")
        .is_err());
}
