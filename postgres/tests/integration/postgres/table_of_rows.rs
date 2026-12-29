//! The rows of the catalog say all that the text of a table says. In a
//! debug build, each load of the schema makes each table a second time
//! from its rows, and fails when it is not the table that the text makes.

use crate::common::TempDatabase;

/// A table with each kind of column and each kind of constraint is the
/// same table when its rows make it. The test opens the database again, so
/// the load compares the two tables with the rows and the text of the file.
#[turso_macros::test(mvcc)]
fn the_rows_of_a_table_make_the_table_of_its_text(db: TempDatabase) {
    let conn = db.connect_postgres();
    for sql in [
        "CREATE SCHEMA app",
        "CREATE TYPE app.mood AS ENUM ('sad', 'ok', 'happy')",
        "CREATE DOMAIN positive AS int CHECK (VALUE > 0)",
        "CREATE TABLE app.owners (id int PRIMARY KEY, code text UNIQUE)",
        "CREATE TABLE pets (
            id serial PRIMARY KEY,
            ticket int GENERATED ALWAYS AS IDENTITY,
            owner_id int REFERENCES app.owners,
            owner_code text,
            name varchar(10) COLLATE \"C\" NOT NULL DEFAULT 'x',
            moods app.mood[],
            mood app.mood DEFAULT 'ok',
            weight numeric(6, -3),
            legs positive CHECK (legs < 100),
            name_length int GENERATED ALWAYS AS (length(name)) STORED,
            born timestamptz DEFAULT now(),
            UNIQUE (name, owner_id),
            CONSTRAINT pets_owner_code_fkey FOREIGN KEY (owner_code)
                REFERENCES app.owners (code) ON DELETE CASCADE ON UPDATE SET NULL,
            CONSTRAINT pets_weight CHECK (weight >= 0 OR weight IS NULL)
        )",
        // The statements that change the rows of a table.
        "ALTER TABLE pets ADD COLUMN note text DEFAULT 'none'",
        "ALTER TABLE pets DROP COLUMN born",
        "ALTER TABLE pets RENAME COLUMN note TO remark",
        "ALTER TABLE pets ADD CONSTRAINT pets_remark CHECK (remark <> '')",
        "ALTER TABLE pets RENAME TO animals",
    ] {
        conn.execute(sql).unwrap();
    }
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    conn.execute("INSERT INTO app.owners VALUES (1, 'a')")
        .unwrap();
    conn.execute("INSERT INTO animals (owner_id, legs) VALUES (1, 4)")
        .unwrap();
    let rows = conn
        .query("SELECT id, ticket, name, mood::text, name_length, remark FROM animals")
        .unwrap()
        .unwrap()
        .run_collect_rows()
        .unwrap();
    let row: Vec<String> = rows[0].iter().map(|value| value.to_string()).collect();
    assert_eq!(row, ["1", "1", "x", "ok", "1", "none"]);
}

/// A row that says another thing than the text of its table is corruption.
/// The test changes what a foreign key does when the referenced row is
/// deleted, only in its row of `pg_constraint`.
#[turso_macros::test]
fn a_row_that_does_not_fit_the_text_of_its_table_fails_the_load(db: TempDatabase) {
    // Only a debug build makes each table from its rows at a load.
    if !cfg!(debug_assertions) {
        return;
    }
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE owners (id int PRIMARY KEY)")
        .unwrap();
    conn.execute("CREATE TABLE pets (owner_id int REFERENCES owners (id))")
        .unwrap();
    conn.inner()
        .prepare_engine_schema_statement(
            "UPDATE pg_constraint SET confdeltype = 'c' WHERE conname = 'pets_owner_id_fkey'",
        )
        .unwrap()
        .run_ignore_rows()
        .unwrap();
    let error = conn
        .inner()
        .force_reparse_schema_without_publish()
        .unwrap_err();
    assert!(
        matches!(&error, turso_core::LimboError::Corrupt(message)
            if message.contains("do not make the table \"pets\" that its text makes")
                && message.contains("the foreign keys")),
        "{error:?}"
    );
}

/// The rows of a query, each as the texts of its values.
fn rows(conn: &turso_pg::Connection, sql: &str) -> Vec<Vec<String>> {
    conn.query(sql)
        .unwrap()
        .unwrap()
        .run_collect_rows()
        .unwrap()
        .iter()
        .map(|row| row.iter().map(|value| value.to_string()).collect())
        .collect()
}

/// A table that the rows of the catalog make has the typed tree of each
/// expression, with the columns as numbers, and not the expression as the
/// statement wrote it. The code that reads an expression of a table by the
/// names in it must find the same things in the tree.
#[turso_macros::test(mvcc)]
fn a_table_of_the_rows_does_what_the_table_of_the_text_does(db: TempDatabase) {
    let conn = db.connect_postgres();
    for sql in [
        "CREATE SEQUENCE counter",
        "CREATE TYPE mood AS ENUM ('sad', 'ok')",
        "CREATE TABLE moods (mood mood DEFAULT 'ok', CHECK (mood <> 'sad'))",
        "CREATE TABLE t (
            id int PRIMARY KEY,
            name text,
            name_length int GENERATED ALWAYS AS (length(name)) STORED,
            ticket int DEFAULT nextval('counter'),
            CHECK (name_length < 10)
        )",
        "CREATE ROLE writer",
        "GRANT INSERT, UPDATE, SELECT ON t TO writer",
        "GRANT USAGE ON SEQUENCE counter TO writer",
        "INSERT INTO t (id, name) VALUES (1, 'a')",
    ] {
        conn.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    // An UPDATE of a column computes again the generated column that reads it.
    conn.execute("UPDATE t SET name = 'abc' WHERE id = 1")
        .unwrap();
    assert_eq!(rows(&conn, "SELECT name_length FROM t"), [["3"]]);
    // The CHECK reads the generated column.
    assert!(conn
        .execute("UPDATE t SET name = 'abcdefghijkl' WHERE id = 1")
        .is_err());
    // A label that a default or a CHECK uses keeps its name.
    for label in ["ok", "sad"] {
        let rename = format!("ALTER TYPE mood RENAME VALUE '{label}' TO 'other'");
        assert_eq!(
            conn.execute(&rename).unwrap_err().sqlstate,
            "0A000",
            "{label}"
        );
    }
    // The default of a column uses the sequence, so the sequence stays.
    assert!(conn.execute("DROP SEQUENCE counter").is_err());
    // Another role than the owner uses the default, the generated column
    // and the CHECK.
    conn.execute("SET ROLE writer").unwrap();
    conn.execute("INSERT INTO t (id, name) VALUES (2, 'xy')")
        .unwrap();
    assert_eq!(
        rows(&conn, "SELECT name_length, ticket FROM t WHERE id = 2"),
        [["2", "2"]]
    );
    assert!(conn
        .execute("INSERT INTO t (id, name) VALUES (3, 'abcdefghijkl')")
        .is_err());
}

/// A row that fails two CHECKs names the CHECK whose name comes first, and
/// DROP COLUMN drops a CHECK that uses only that column. PostgreSQL does
/// both. The table of the statement and the table of the rows, after the
/// database opens again, follow the same rules.
#[turso_macros::test(mvcc)]
fn checks_follow_the_rules_of_postgresql(db: TempDatabase) {
    let conn = db.connect_postgres();
    for sql in [
        // `z_first` is written first, and `a_second` comes first by name.
        "CREATE TABLE t (a int, b int, CONSTRAINT z_first CHECK (a > 0), \
         CONSTRAINT a_second CHECK (a > 1), CONSTRAINT m_both CHECK (a < b))",
        "CREATE TABLE u (a int, b int, CONSTRAINT only_b CHECK (b > 0))",
    ] {
        conn.execute(sql).unwrap();
    }
    let checks = |conn: &turso_pg::Connection| {
        rows(
            conn,
            "SELECT conname FROM pg_constraint WHERE contype = 'c' AND conrelid >= 16384 ORDER BY 1",
        )
        .concat()
    };
    let assert_rules = |conn: &turso_pg::Connection| {
        let error = conn
            .execute("INSERT INTO t VALUES (0, 5)")
            .unwrap_err()
            .to_string();
        assert!(error.contains("a_second"), "{error}");
    };
    assert_rules(&conn);
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_rules(&conn);
    // `m_both` also uses the column `a`.
    let refused = conn.execute("ALTER TABLE t DROP COLUMN b").unwrap_err();
    assert_eq!(refused.sqlstate, "0A000");
    // `only_b` was written after the columns, and uses only `b`.
    conn.execute("ALTER TABLE u DROP COLUMN b").unwrap();
    assert_eq!(checks(&conn), ["a_second", "m_both", "z_first"]);
}

/// The schema gives the automatic indexes of a table to its PRIMARY KEY and
/// UNIQUE constraints in the order of the constraints in the text. The rows
/// have the primary key first. So the row of each index says which
/// automatic index it is, and the table of the rows has the constraints in
/// the order of the text.
#[turso_macros::test(mvcc)]
fn a_unique_before_the_primary_key_keeps_its_index(db: TempDatabase) {
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE t (
            a text UNIQUE, b text PRIMARY KEY, c text, d text, e text, UNIQUE (c, d)
        )",
        "ALTER TABLE t ADD CONSTRAINT t_e_key UNIQUE (e)",
        "ALTER TABLE t RENAME TO u",
        "INSERT INTO u VALUES ('a1', 'b1', 'c1', 'd1', 'e1')",
    ] {
        conn.execute(sql).unwrap();
    }
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    let numbers = conn
        .query(
            "SELECT relname, relfilenode FROM pg_class
             WHERE relkind = 'i' AND oid >= 16384 ORDER BY relfilenode",
        )
        .unwrap()
        .unwrap()
        .run_collect_rows()
        .unwrap();
    let numbers: Vec<String> = numbers
        .iter()
        .map(|row| format!("{} {}", row[0], row[1]))
        .collect();
    assert_eq!(
        numbers,
        ["t_a_key 1", "t_pkey 2", "t_c_d_key 3", "t_e_key 4"]
    );
    // Each constraint finds the rows of its own index.
    for (row, constraint) in [
        ("('a1', 'b2', 'c2', 'd2', 'e2')", "t_a_key"),
        ("('a2', 'b1', 'c2', 'd2', 'e2')", "t_pkey"),
        ("('a2', 'b2', 'c1', 'd1', 'e2')", "t_c_d_key"),
        ("('a2', 'b2', 'c2', 'd2', 'e1')", "t_e_key"),
    ] {
        let error = conn
            .execute(format!("INSERT INTO u VALUES {row}"))
            .unwrap_err()
            .to_string();
        assert!(error.contains(constraint), "{row}: {error}");
    }
    conn.execute("INSERT INTO u VALUES ('a2', 'b2', 'c2', 'd2', 'e2')")
        .unwrap();
}

/// A column can own a sequence that is not the sequence of its identity.
/// The table of the rows takes the next value of an identity column from
/// the sequence of the identity.
#[turso_macros::test(mvcc)]
fn an_identity_column_that_owns_a_second_sequence_uses_its_own(db: TempDatabase) {
    let conn = db.connect_postgres();
    for sql in [
        "CREATE SEQUENCE other_seq START 100",
        "CREATE TABLE t (id int GENERATED ALWAYS AS IDENTITY, v int)",
        "ALTER SEQUENCE other_seq OWNED BY t.id",
    ] {
        conn.execute(sql).unwrap();
    }
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    conn.execute("INSERT INTO t (v) VALUES (7)").unwrap();
    let rows = conn
        .query("SELECT id FROM t")
        .unwrap()
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(rows[0][0].to_string(), "1");
}
