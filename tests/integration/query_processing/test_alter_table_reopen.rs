//! Reopen-DB tests for ALTER TABLE schema rewrites.
//!
//! BTreeTable::to_sql() must preserve schema details so that after ALTER TABLE
//! the stored schema in sqlite_schema still matches the table metadata.
//!
//! For table-level UNIQUE (...), sqlite_schema must still match the sqlite_autoindex_* entries.
//! Otherwise reopen triggers populate_indices panic: "all automatic indexes parsed
//! from sqlite_schema should have been consumed, but N remain".
//! See https://github.com/tursodatabase/turso/issues/5616

use crate::common::{ExecRows, TempDatabase};
use asserting::prelude::*;
use tempfile::TempDir;

/// After ALTER TABLE DROP COLUMN on an AUTOINCREMENT table, reopen must parse
/// the persisted schema as AUTOINCREMENT and avoid reusing deleted rowids.
#[test]
fn test_alter_table_drop_column_preserves_autoincrement_reopen() {
    let temp_dir = TempDir::new().unwrap();
    let path = temp_dir
        .path()
        .join("alter_drop_col_autoincrement_reopen.db");

    {
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();
        conn.execute(
            "CREATE TABLE t(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                doomed INT,
                v TEXT
            )",
        )
        .unwrap();
        conn.execute("INSERT INTO t(doomed, v) VALUES (9, 'a'), (8, 'b')")
            .unwrap();
        conn.execute("ALTER TABLE t DROP COLUMN doomed").unwrap();
        conn.execute("INSERT INTO t(v) VALUES ('c')").unwrap();
        conn.close().unwrap();
    }

    {
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();

        let schema: Vec<(i64,)> =
            conn.exec_rows("SELECT sql LIKE '%AUTOINCREMENT%' FROM sqlite_schema WHERE name = 't'");
        assert_eq!(schema, vec![(1,)]);

        let seq_before: Vec<(String, i64)> =
            conn.exec_rows("SELECT name, seq FROM sqlite_sequence WHERE name = 't'");
        assert_eq!(seq_before, vec![("t".into(), 3)]);

        conn.execute("INSERT INTO t(v) VALUES ('d')").unwrap();
        conn.execute("DELETE FROM t WHERE v = 'd'").unwrap();
        conn.execute("INSERT INTO t(v) VALUES ('e')").unwrap();

        let rows: Vec<(i64, String)> = conn.exec_rows("SELECT id, v FROM t ORDER BY id");
        assert_eq!(
            rows,
            vec![
                (1, "a".into()),
                (2, "b".into()),
                (3, "c".into()),
                (5, "e".into()),
            ]
        );

        let seq_after: Vec<(String, i64)> =
            conn.exec_rows("SELECT name, seq FROM sqlite_sequence WHERE name = 't'");
        assert_eq!(seq_after, vec![("t".into(), 5)]);
        conn.close().unwrap();
    }
}

/// After ALTER TABLE ADD COLUMN on a table with UNIQUE(stream_id, version), reopen
/// must succeed (no orphan autoindex) and the unique constraint must still be enforced.
#[test]
fn test_alter_table_add_column_preserves_unique_constraint_reopen() {
    let temp_dir = TempDir::new().unwrap();
    let path = temp_dir.path().join("alter_add_col_unique_reopen.db");

    // Session 1: create table with table-level UNIQUE, add column, close
    {
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();
        conn.execute(
            "CREATE TABLE events (
                id TEXT,
                stream_id TEXT NOT NULL,
                version INTEGER NOT NULL,
                PRIMARY KEY (id),
                UNIQUE (stream_id, version)
            )",
        )
        .unwrap();
        conn.execute("ALTER TABLE events ADD COLUMN extra TEXT")
            .unwrap();
        conn.close().unwrap();
    }

    // Session 2: reopen must not panic; UNIQUE(stream_id, version) must still be enforced
    {
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();

        conn.execute("INSERT INTO events VALUES('e1', 's1', 1, 'x')")
            .unwrap();
        let err = conn.execute("INSERT INTO events VALUES('e2', 's1', 1, 'y')");
        assert!(
            err.is_err(),
            "UNIQUE(stream_id, version) must still be enforced after reopen"
        );

        let rows: Vec<(String, String, i64, String)> =
            conn.exec_rows("SELECT id, stream_id, version, extra FROM events ORDER BY id");
        assert_eq!(rows, vec![("e1".into(), "s1".into(), 1, "x".into())]);
        conn.close().unwrap();
    }
}

/// After ALTER TABLE ADD COLUMN on a table with multiple UNIQUE(a,b) and UNIQUE(b,c),
/// reopen must succeed and both constraints must still be enforced.
#[test]
fn test_alter_table_add_column_preserves_multiple_unique_constraints_reopen() {
    let temp_dir = TempDir::new().unwrap();
    let path = temp_dir.path().join("alter_add_col_multi_unique_reopen.db");

    // Session 1: create table with two table-level UNIQUEs, add column, close
    {
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();
        conn.execute(
            "CREATE TABLE t (
                a TEXT,
                b INTEGER,
                c TEXT,
                UNIQUE (a, b),
                UNIQUE (b, c)
            )",
        )
        .unwrap();
        conn.execute("ALTER TABLE t ADD COLUMN d TEXT").unwrap();
        conn.close().unwrap();
    }

    // Session 2: reopen must not panic; both UNIQUEs must still be enforced
    {
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();

        conn.execute("INSERT INTO t VALUES('x', 1, 'c1', 'd1')")
            .unwrap();
        let err = conn.execute("INSERT INTO t VALUES('x', 1, 'c2', 'd2')");
        assert!(
            err.is_err(),
            "UNIQUE(a, b) must still be enforced after reopen"
        );

        conn.execute("INSERT INTO t VALUES('a2', 2, 'c', 'd2')")
            .unwrap();
        let err = conn.execute("INSERT INTO t VALUES('a3', 2, 'c', 'd3')");
        assert!(
            err.is_err(),
            "UNIQUE(b, c) must still be enforced after reopen"
        );

        let rows: Vec<(String, i64, String, String)> =
            conn.exec_rows("SELECT a, b, c, d FROM t ORDER BY a, b");
        assert_eq!(
            rows,
            vec![
                ("a2".into(), 2, "c".into(), "d2".into()),
                ("x".into(), 1, "c1".into(), "d1".into()),
            ]
        );
        conn.close().unwrap();
    }
}

/// ALTER TABLE ADD COLUMN with a generated expression works with the
/// default database options, and the column is still there after a reopen.
#[test]
fn test_alter_add_generated_column_survives_reopen() {
    let temp_dir = TempDir::new().unwrap();
    let path = temp_dir.path().join("alter_add_generated_column.db");

    {
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();
        conn.execute("CREATE TABLE t(a)").unwrap();
        conn.execute("INSERT INTO t VALUES (5)").unwrap();
        conn.execute("ALTER TABLE t ADD COLUMN b AS (a)").unwrap();

        let rows: Vec<(i64, i64)> = conn.exec_rows("SELECT a, b FROM t");
        assert_eq!(rows, vec![(5, 5)]);
        conn.close().unwrap();
    }

    {
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();
        let rows: Vec<(i64, i64)> = conn.exec_rows("SELECT a, b FROM t");
        assert_eq!(rows, vec![(5, 5)]);
        conn.close().unwrap();
    }
}

/// ALTER TABLE writes a `REFERENCES` clause back into its column and a
/// FOREIGN KEY table constraint back after the columns, so a reopened
/// database drops a column with its `REFERENCES` clause and still refuses to
/// drop a column of a FOREIGN KEY table constraint, as SQLite does.
#[test]
fn test_alter_table_keeps_foreign_key_placement_on_reopen() {
    let temp_dir = TempDir::new().unwrap();
    let path = temp_dir.path().join("alter_table_fk_placement_reopen.db");

    {
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();
        conn.execute("CREATE TABLE p(a PRIMARY KEY)").unwrap();
        conn.execute(
            "CREATE TABLE c(a REFERENCES p(a), b REFERENCES p(a), x, y,
                CONSTRAINT fk_x FOREIGN KEY(x) REFERENCES p(a))",
        )
        .unwrap();
        conn.execute("ALTER TABLE c DROP COLUMN a").unwrap();
        conn.close().unwrap();
    }

    {
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();
        conn.execute("ALTER TABLE c DROP COLUMN b").unwrap();
        let err = conn.execute("ALTER TABLE c DROP COLUMN x").unwrap_err();
        assert_that!(err.to_string()).contains("unknown column \"x\" in foreign key definition");
        conn.execute("PRAGMA foreign_keys = ON").unwrap();
        let err = conn.execute("INSERT INTO c VALUES (1, 2)").unwrap_err();
        assert_that!(err.to_string()).contains("FOREIGN KEY constraint failed");
        conn.close().unwrap();
    }
}

/// Checks that after ALTER COLUMN and ADD COLUMN change `REFERENCES`
/// clauses, `PRAGMA foreign_key_list` gives the same ids, columns and actions
/// before and after a reopen. A .sqltest cannot reopen a database, so this
/// test is in Rust.
#[test]
fn test_alter_table_foreign_keys_match_reopen() {
    type ForeignKeyRow = (i64, String, String, String, String);
    let temp_dir = TempDir::new().unwrap();
    let path = temp_dir.path().join("alter_table_fk_reopen.db");
    let foreign_key_list =
        "SELECT id, \"table\", \"from\", \"to\", on_delete FROM pragma_foreign_key_list('c')";

    let before: Vec<ForeignKeyRow> = {
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();

        for sql in [
            "CREATE TABLE p(id INTEGER PRIMARY KEY)",
            "CREATE TABLE q(id INTEGER PRIMARY KEY)",
            "CREATE TABLE r(id INTEGER PRIMARY KEY)",
            "CREATE TABLE c(a REFERENCES p(id), b REFERENCES q(id), FOREIGN KEY(b) REFERENCES r(id))",
            // `c(a)` names the old column, and ALTER COLUMN renames it to a2.
            "ALTER TABLE c ALTER COLUMN a TO a2 REFERENCES q(id) ON DELETE CASCADE REFERENCES c(a)",
            "ALTER TABLE c ADD COLUMN d REFERENCES p(id)",
        ] {
            conn.execute(sql).unwrap();
        }

        let rows = conn.exec_rows(foreign_key_list);
        conn.close().unwrap();
        rows
    };

    let db = TempDatabase::new_with_existent(&path);
    let conn = db.connect_limbo();
    let after: Vec<ForeignKeyRow> = conn.exec_rows(foreign_key_list);
    assert_eq!(before, after);
    // As in SQLite, the key declared last gets id 0.
    let key = |id, table: &str, from: &str, to: &str, on_delete: &str| -> ForeignKeyRow {
        (id, table.into(), from.into(), to.into(), on_delete.into())
    };
    assert_eq!(
        after,
        vec![
            key(0, "r", "b", "id", "NO ACTION"),
            key(1, "p", "d", "id", "NO ACTION"),
            key(2, "q", "b", "id", "NO ACTION"),
            key(3, "c", "a2", "a2", "NO ACTION"),
            key(4, "q", "a2", "id", "CASCADE"),
        ]
    );
    conn.close().unwrap();
}

#[test]
fn test_alter_table_add_column_preserves_collation_on_reopen() {
    let temp_dir = TempDir::new().unwrap();
    let path = temp_dir
        .path()
        .join("alter_table_add_col_collate_reopen.db");

    // Session 1: create table with collate nocase column, insert value, then add another column
    {
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();
        conn.execute("CREATE TABLE tbl (col1 TEXT COLLATE NOCASE)")
            .unwrap();
        conn.execute("INSERT INTO tbl VALUES ('ABC')").unwrap();
        conn.execute("ALTER TABLE tbl ADD COLUMN extra TEXT")
            .unwrap();
        conn.close().unwrap();
    }

    // Session 2: reopen connection and check if collation property still holds
    {
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();

        let col_schema: Vec<(String,)> =
            conn.exec_rows("SELECT sql FROM sqlite_schema WHERE name = 'tbl'");
        assert_eq!(
            col_schema,
            vec![("CREATE TABLE tbl (col1 TEXT COLLATE NOCASE, extra TEXT)".to_string(),)]
        );

        let check_collate_res: Vec<(i64,)> =
            conn.exec_rows("SELECT count(*) FROM tbl WHERE col1 = 'abc'");
        assert_eq!(check_collate_res, vec![(1,)]);
        conn.close().unwrap();
    }
}

#[test]
fn test_alter_table_add_column_preserves_unique_constraint_collation_on_reopen() {
    let temp_dir = TempDir::new().unwrap();
    let path = temp_dir.path().join("alter_table_unique_collate_reopen.db");

    {
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();
        conn.execute("CREATE TABLE t1 (a, UNIQUE (a COLLATE NOCASE))")
            .unwrap();
        conn.execute("INSERT INTO t1 VALUES ('a')").unwrap();
        conn.execute("ALTER TABLE t1 ADD COLUMN b").unwrap();
        conn.close().unwrap();
    }

    {
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();
        assert_that!(conn.execute("INSERT INTO t1 VALUES ('A', 1)"))
            .is_err()
            .err()
            .display_string()
            .contains("UNIQUE constraint failed: t1.a");
        conn.close().unwrap();
    }
}

#[test]
fn test_alter_table_add_column_preserves_primary_key_constraint_collation_on_reopen() {
    let temp_dir = TempDir::new().unwrap();
    let path = temp_dir
        .path()
        .join("alter_table_primary_key_collate_reopen.db");

    {
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();
        conn.execute("CREATE TABLE t1 (a, PRIMARY KEY (a COLLATE NOCASE))")
            .unwrap();
        conn.execute("INSERT INTO t1 VALUES ('a')").unwrap();
        conn.execute("ALTER TABLE t1 ADD COLUMN b").unwrap();
        conn.close().unwrap();
    }

    {
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();
        assert_that!(conn.execute("INSERT INTO t1 VALUES ('A', 1)"))
            .is_err()
            .err()
            .display_string()
            .contains("UNIQUE constraint failed: t1.a");
        conn.close().unwrap();
    }
}

#[test]
fn test_alter_table_add_column_preserves_unique_constraint_desc_on_reopen() {
    let temp_dir = TempDir::new().unwrap();
    let path = temp_dir.path().join("alter_table_unique_desc_reopen.db");

    {
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();
        conn.execute("CREATE TABLE t1 (a, UNIQUE (a DESC))")
            .unwrap();
        conn.execute("INSERT INTO t1 VALUES ('x'), ('y'), ('z')")
            .unwrap();
        conn.execute("ALTER TABLE t1 ADD COLUMN b").unwrap();
        conn.close().unwrap();
    }

    {
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();
        assert_that!(conn.execute("INSERT INTO t1 VALUES ('x', 1)"))
            .is_err()
            .err()
            .display_string()
            .contains("UNIQUE constraint failed: t1.a");
        conn.close().unwrap();
    }
}

/// ALTER TABLE rewrites the schema from the table metadata. Type names must be
/// written as the user wrote them: the dequoted declared type of `[x] INT` is
/// `x] IN`, which is not valid SQL.
#[test]
fn test_alter_table_keeps_type_names_as_written_on_reopen() {
    let temp_dir = TempDir::new().unwrap();
    let path = temp_dir.path().join("alter_table_type_names_reopen.db");

    {
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();
        conn.execute(
            "CREATE TABLE t (z, e [x] INT, d \"a\"\"b\" INT, b \"BLOB\" INTEGER, a BLOB/*INT*/REAL, g \"\")",
        )
        .unwrap();
        conn.execute("ALTER TABLE t DROP COLUMN z").unwrap();
        conn.execute("ALTER TABLE t ADD COLUMN f \"c\"\"d\" TEXT")
            .unwrap();
        conn.close().unwrap();
    }

    {
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();

        let schema: Vec<(String,)> =
            conn.exec_rows("SELECT sql FROM sqlite_schema WHERE name = 't'");
        assert_eq!(
            schema,
            vec![(
                "CREATE TABLE t (e [x] INT, d \"a\"\"b\" INT, b \"BLOB\" INTEGER, a BLOB/*INT*/REAL, g \"\", f \"c\"\"d\" TEXT)"
                    .to_string(),
            )]
        );

        let declared_types: Vec<(String,)> =
            conn.exec_rows("SELECT type FROM pragma_table_info('t')");
        assert_eq!(
            declared_types,
            vec![
                ("x] IN".to_string(),),
                ("a\"b".to_string(),),
                ("BLOB".to_string(),),
                ("BLOB/*INT*/REAL".to_string(),),
                ("".to_string(),),
                ("c\"d".to_string(),),
            ]
        );

        conn.execute("INSERT INTO t (g) VALUES ('12')").unwrap();
        let stored_types: Vec<(String,)> = conn.exec_rows("SELECT typeof(g) FROM t");
        assert_eq!(stored_types, vec![("integer".to_string(),)]);
        conn.close().unwrap();
    }
}

/// Older Turso versions kept the quotes in `a "INTEGER" PRIMARY KEY`, so the
/// column was not a rowid alias and the table got an automatic index for the
/// primary key. Such a database must still open, and `a` must keep its stored
/// values instead of reading the rowid.
#[test]
fn test_quoted_integer_primary_key_with_automatic_index_reopen() {
    let quoted_types = ["\"INTEGER\"", "'INTEGER'", "`INTEGER`"];
    let column_constraints = ["PRIMARY KEY", "PRIMARY KEY UNIQUE"];
    for (quoted_type, constraints) in quoted_types
        .into_iter()
        .flat_map(|t| column_constraints.map(|c| (t, c)))
    {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().join("quoted_integer_primary_key.db");

        let sqlite = rusqlite::Connection::open(&path).unwrap();
        sqlite
            .execute_batch(&format!(
                "CREATE TABLE t(a INT {constraints}, b TEXT);
                 INSERT INTO t VALUES (10, 'x'), (20, 'y');
                 PRAGMA writable_schema = ON;
                 UPDATE sqlite_schema SET sql = 'CREATE TABLE t(a {} {constraints}, b TEXT)'
                  WHERE name = 't';",
                quoted_type.replace('\'', "''")
            ))
            .unwrap();
        drop(sqlite);

        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();

        let rows: Vec<(i64, i64, String)> = conn.exec_rows("SELECT rowid, a, b FROM t ORDER BY a");
        assert_eq!(rows, vec![(1, 10, "x".into()), (2, 20, "y".into())]);

        assert!(conn.execute("INSERT INTO t VALUES (10, 'z')").is_err());
        conn.execute("INSERT INTO t VALUES (30, 'z')").unwrap();

        let rows: Vec<(i64, String)> = conn.exec_rows("SELECT a, b FROM t WHERE a = 30");
        assert_eq!(rows, vec![(30, "z".into())]);

        conn.execute("ALTER TABLE t ADD COLUMN c").unwrap();
        conn.execute("INSERT INTO t VALUES (40, 'w', 1)").unwrap();
        conn.close().unwrap();
        drop(db);

        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();

        let rows: Vec<(i64, i64, String)> = conn.exec_rows("SELECT rowid, a, b FROM t ORDER BY a");
        assert_eq!(
            rows,
            vec![
                (1, 10, "x".into()),
                (2, 20, "y".into()),
                (3, 30, "z".into()),
                (4, 40, "w".into()),
            ]
        );
        assert!(conn.execute("INSERT INTO t VALUES (40, 'v', 2)").is_err());

        let integrity: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
        assert_eq!(integrity, vec![("ok".to_string(),)]);
        conn.close().unwrap();
    }
}

/// After the database is opened again, ALTER TABLE DROP COLUMN still tests
/// the views in the order of their rows in sqlite_schema, as SQLite does, and
/// the error names the same view. The schema load builds a view after the
/// views that it reads, which is not always the order of the rows.
#[test]
fn test_drop_column_names_the_view_of_sqlite_after_reopen() {
    let cases: &[&str] = &[
        "CREATE TABLE t(a, b);
         CREATE VIEW v1 AS SELECT b FROM t;
         CREATE VIEW v2 AS SELECT b FROM t;",
        // v2 reads v1, but the row of v1 comes after the row of v2.
        "CREATE TABLE t(a, b);
         CREATE VIEW v1 AS SELECT b FROM t;
         CREATE VIEW v2 AS SELECT b FROM v1;
         DROP VIEW v1;
         CREATE VIEW v1 AS SELECT b FROM t;",
    ];
    let drop_column = "ALTER TABLE t DROP COLUMN b";
    for setup in cases {
        let temp_dir = TempDir::new().unwrap();
        let path = temp_dir.path().join("drop_column_view_order.db");

        let sqlite = rusqlite::Connection::open_in_memory().unwrap();
        sqlite.execute_batch(setup).unwrap();
        let sqlite_error = sqlite.execute_batch(drop_column).unwrap_err().to_string();
        // SQLite gives "error in view <name> after drop column: ...".
        let view = sqlite_error
            .strip_prefix("error in view ")
            .and_then(|rest| rest.split(' ').next())
            .unwrap_or_else(|| panic!("unexpected SQLite error: {sqlite_error}"));

        {
            let db = TempDatabase::new_with_existent(&path);
            let conn = db.connect_limbo();
            conn.execute(setup).unwrap();
            conn.close().unwrap();
        }
        let db = TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();
        let error = conn.execute(drop_column).unwrap_err().to_string();
        assert!(
            error
                .to_ascii_lowercase()
                .contains(&format!("view {view}:")),
            "{setup}: turso: {error}, sqlite: {sqlite_error}"
        );
        conn.close().unwrap();
    }
}
