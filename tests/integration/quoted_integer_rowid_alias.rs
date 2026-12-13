use std::path::Path;

use crate::common::{ExecRows, TempDatabase};

#[test]
fn vacuum_into_preserves_both_quoted_integer_layouts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("source.db");
    let copy = dir.path().join("copy.db");
    // Reproduce an older Turso table with a separate primary key index
    // alongside a SQLite table with the same declared type.
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch(
            r#"CREATE TABLE t(a INT PRIMARY KEY, b);
               INSERT INTO t VALUES(10, 1), (NULL, 2), ('text', 3);
               CREATE TABLE u(a "INTEGER" PRIMARY KEY, b);
               INSERT INTO u VALUES(42, 1);
               PRAGMA writable_schema = ON;
               UPDATE sqlite_schema SET sql = 'CREATE TABLE t(a "INTEGER" PRIMARY KEY, b)'
               WHERE name = 't';
               PRAGMA schema_version = 2;"#,
        )
        .unwrap();
    let db = TempDatabase::new_with_existent(&path);
    let dest = copy.to_str().unwrap().replace('\'', "''");
    db.connect_limbo()
        .execute(format!("VACUUM INTO '{dest}'"))
        .unwrap();
    let target = TempDatabase::new_with_existent(&copy);
    let conn = target.connect_limbo();
    let rows: Vec<(String, i64)> = conn.exec_rows("SELECT quote(a), rowid FROM t ORDER BY b");
    assert_eq!(
        rows,
        vec![("10".into(), 1), ("NULL".into(), 2), ("'text'".into(), 3)]
    );
    let aliases: Vec<(i64, i64)> = conn.exec_rows("SELECT a, rowid FROM u");
    assert_eq!(aliases, vec![(42, 42)]);
    let integrity: Vec<(String,)> = conn.exec_rows("PRAGMA integrity_check");
    assert_eq!(integrity, vec![("ok".to_owned(),)]);
}

fn read_rowid_pair(path: &Path) -> Vec<(i64, i64)> {
    let db = TempDatabase::new_with_existent(path);
    db.connect_limbo().exec_rows("SELECT a, rowid FROM t")
}

#[test]
fn sqlite_quoted_integer_primary_key_desc_forms() {
    for (suffix, expected) in [("PRIMARY KEY(a DESC)", 5), ("", 1)] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("quoted-integer-desc.db");
        {
            let sqlite = rusqlite::Connection::open(&path).unwrap();
            let definition = if suffix.is_empty() {
                "a 'INTEGER' PRIMARY KEY DESC, b".to_owned()
            } else {
                format!("a 'INTEGER', b, {suffix}")
            };
            sqlite
                .execute_batch(&format!(
                    "CREATE TABLE t({definition}); INSERT INTO t VALUES(5, 1);"
                ))
                .unwrap();
        }
        assert_eq!(read_rowid_pair(&path), vec![(5, expected)], "{suffix}");
    }
}

#[test]
fn legacy_quoted_integer_with_additional_unique_index_preserves_values() {
    for written in ["\"INTEGER\"", "'INTEGER'", "`INTEGER`"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy-with-unique.db");
        {
            let sqlite = rusqlite::Connection::open(&path).unwrap();
            sqlite.execute_batch("CREATE TABLE t(a INT PRIMARY KEY, b UNIQUE); INSERT INTO t VALUES(5, 1); UPDATE t SET rowid = 7; PRAGMA writable_schema = ON;").unwrap();
            sqlite
                .execute(
                    "UPDATE sqlite_schema SET sql = ?1 WHERE name = 't'",
                    [format!("CREATE TABLE t(a {written} PRIMARY KEY, b UNIQUE)")],
                )
                .unwrap();
            sqlite.execute_batch("PRAGMA schema_version = 2;").unwrap();
        }
        assert_eq!(read_rowid_pair(&path), vec![(5, 7)], "{written}");
    }
}

#[test]
fn turso_created_quoted_integer_primary_key_keeps_rowid_alias_on_reopen() {
    for written in ["\"INTEGER\"", "'INTEGER'", "`INTEGER`", "[INTEGER]"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("turso-quoted-integer.db");
        {
            let db = TempDatabase::new_with_existent(&path);
            let conn = db.connect_limbo();
            conn.execute(format!("CREATE TABLE t(a {written} PRIMARY KEY, b)"))
                .unwrap();
            conn.execute("INSERT INTO t VALUES(5, 1)").unwrap();
        }
        assert_eq!(read_rowid_pair(&path), vec![(5, 5)], "reopen {written}");
    }
}

#[test]
fn sqlite_integer_primary_key_all_quoting_styles() {
    for written in ["\"INTEGER\"", "'INTEGER'", "`INTEGER`", "[INTEGER]"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("quoted-integer.db");
        {
            let sqlite = rusqlite::Connection::open(&path).unwrap();
            sqlite
                .execute_batch(&format!(
                    "CREATE TABLE t(a {written} PRIMARY KEY, b); INSERT INTO t VALUES(5, 1);"
                ))
                .unwrap();
        }
        assert_eq!(read_rowid_pair(&path), vec![(5, 5)], "{written}");
    }
}

#[test]
fn sqlite_quoted_integer_primary_key_keeps_other_unique_indexes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("quoted-integer-with-unique.db");
    {
        let sqlite = rusqlite::Connection::open(&path).unwrap();
        sqlite
            .execute_batch(
                "CREATE TABLE t(a \"INTEGER\" PRIMARY KEY, b UNIQUE); INSERT INTO t VALUES(5, 1);",
            )
            .unwrap();
    }

    assert_eq!(read_rowid_pair(&path), vec![(5, 5)]);
}

#[test]
fn legacy_integer_primary_key_all_quoting_styles_keeps_stored_value() {
    for written in ["\"INTEGER\"", "'INTEGER'", "`INTEGER`"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy-quoted-integer.db");
        {
            let sqlite = rusqlite::Connection::open(&path).unwrap();
            sqlite.execute_batch("CREATE TABLE t(a INT PRIMARY KEY, b); INSERT INTO t VALUES(5, 1); UPDATE t SET rowid = 7; PRAGMA writable_schema = ON;").unwrap();
            sqlite
                .execute(
                    "UPDATE sqlite_schema SET sql = ?1 WHERE name = 't'",
                    [format!("CREATE TABLE t(a {written} PRIMARY KEY, b)")],
                )
                .unwrap();
            sqlite.execute_batch("PRAGMA schema_version = 2;").unwrap();
        }
        assert_eq!(read_rowid_pair(&path), vec![(5, 7)], "{written}");
    }
}

#[test]
fn legacy_quoted_integer_primary_key_survives_incremental_ddl() {
    for ddl in [
        "CREATE TABLE u(x)",
        "CREATE INDEX t_b ON t(b)",
        "CREATE VIEW v AS SELECT a FROM t",
        "CREATE TRIGGER tr AFTER INSERT ON t BEGIN SELECT 1; END",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy-ddl.db");
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch(
                r#"CREATE TABLE t(a INT PRIMARY KEY, b);
                   INSERT INTO t VALUES(5, 1), (7, 2);
                   PRAGMA writable_schema = ON;
                   UPDATE sqlite_schema
                   SET sql = 'CREATE TABLE t(a "INTEGER" PRIMARY KEY, b)'
                   WHERE name = 't';
                   PRAGMA schema_version = 2;"#,
            )
            .unwrap();
        {
            let db = TempDatabase::new_with_existent(&path);
            let conn = db.connect_limbo();
            conn.execute(ddl).unwrap();

            let rows: Vec<(i64, i64)> = conn.exec_rows("SELECT a, rowid FROM t ORDER BY rowid");
            assert_eq!(rows, vec![(5, 1), (7, 2)], "{ddl}");
            conn.execute("INSERT INTO t VALUES(9, 3)").unwrap();
            let inserted: Vec<(i64, i64)> = conn.exec_rows("SELECT a, rowid FROM t WHERE a = 9");
            assert_eq!(inserted, vec![(9, 3)], "{ddl}");
        }
        let db = TempDatabase::new_with_existent(&path);
        let integrity: Vec<(String,)> = db.connect_limbo().exec_rows("PRAGMA integrity_check");
        assert_eq!(integrity, vec![("ok".to_owned(),)], "{ddl}");
    }
}
