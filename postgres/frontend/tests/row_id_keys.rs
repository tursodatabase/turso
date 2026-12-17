//! Which PRIMARY KEY is the row id of its table, and what the table then
//! does with the values of the key.

use turso_core::Value;
use turso_pg::{Connection, DatabaseOpts, OpenFlags};

fn pg_connection() -> Connection {
    let (_io, db) =
        turso_pg::open_database(":memory:", None, OpenFlags::default(), DatabaseOpts::new())
            .unwrap();
    Connection::connect(&db).unwrap()
}

/// Whether the key of the table `table` is the row id of the table. Each
/// test gives its tables names that no other schema has.
fn key_is_row_id(conn: &Connection, table: &str) -> bool {
    conn.inner().with_schema(turso_core::MAIN_DB_ID, |schema| {
        schema
            .namespace_ids()
            .find_map(|namespace| schema.get_btree_table(namespace, table))
            .unwrap_or_else(|| panic!("no table {table}"))
            .get_rowid_alias_column()
            .is_some()
    })
}

fn sqlstate(conn: &Connection, sql: &str) -> String {
    conn.execute(sql)
        .expect_err(&format!("statement must fail: {sql}"))
        .sqlstate
        .to_string()
}

fn rows(conn: &Connection, sql: &str) -> Vec<Vec<Value>> {
    conn.prepare(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .run_collect_rows()
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
}

/// pg_amproc has a btree comparison function with int8 for int2, int4 and
/// int8 only (operator family integer_ops), and the engine orders the stored
/// values of these types as integers. So a key of one of them is the row id.
/// A key of another type has an index: an oid has the stored form of an
/// integer but no comparison with int8, and the stored form of a numeric or
/// of a text is not an integer.
#[test]
fn a_key_of_an_integer_type_is_the_row_id() {
    let conn = pg_connection();
    for (ty, is_row_id, values) in [
        ("smallint", true, Some(("1", "2"))),
        ("integer", true, Some(("1", "2"))),
        ("bigint", true, Some(("1", "2"))),
        ("oid", false, Some(("1", "2"))),
        ("date", false, Some(("'2024-01-01'", "'2024-01-02'"))),
        ("boolean", false, Some(("false", "true"))),
        ("text", false, Some(("'a'", "'b'"))),
        // FIXME(pg-opfamily): an MVCC database keeps no key that only a
        // comparison function of the dialect can order, so this table
        // takes no row.
        ("numeric", false, None),
    ] {
        let table = format!("k_{ty}");
        conn.execute(format!(
            "CREATE TABLE {table} (id {ty} PRIMARY KEY, v text)"
        ))
        .unwrap();
        assert_eq!(key_is_row_id(&conn, &table), is_row_id, "{ty}");
        let Some((first, second)) = values else {
            continue;
        };
        // The table keeps the rule of a primary key in both forms.
        conn.execute(format!(
            "INSERT INTO {table} VALUES ({second}, 'second'), ({first}, 'first')"
        ))
        .unwrap();
        assert_eq!(
            sqlstate(
                &conn,
                &format!("INSERT INTO {table} VALUES ({first}, 'again')")
            ),
            "23505",
            "{ty}"
        );
        assert_eq!(
            sqlstate(&conn, &format!("INSERT INTO {table} VALUES (NULL, 'none')")),
            "23502",
            "{ty}"
        );
        assert_eq!(
            sqlstate(&conn, &format!("INSERT INTO {table} (v) VALUES ('none')")),
            "23502",
            "{ty}"
        );
        assert_eq!(
            sqlstate(&conn, &format!("UPDATE {table} SET id = NULL")),
            "23502",
            "{ty}"
        );
        assert_eq!(
            rows(&conn, &format!("SELECT v FROM {table} WHERE id = {second}")),
            [[Value::build_text("second")]],
            "{ty}"
        );
        assert_eq!(
            rows(&conn, &format!("SELECT v FROM {table} ORDER BY id")),
            [[Value::build_text("first")], [Value::build_text("second")]],
            "{ty}"
        );
    }
}

/// The key of a table constraint and the key of a serial column follow the
/// same rule, and a key of two columns is never the row id.
#[test]
fn the_form_of_the_key_does_not_change_the_rule() {
    let conn = pg_connection();
    conn.execute("CREATE TABLE a (id integer, v text, PRIMARY KEY (id))")
        .unwrap();
    conn.execute("CREATE TABLE b (id text, v text, PRIMARY KEY (id))")
        .unwrap();
    conn.execute("CREATE TABLE c (id integer, n bigint, PRIMARY KEY (id, n))")
        .unwrap();
    assert!(key_is_row_id(&conn, "a"));
    assert!(!key_is_row_id(&conn, "b"));
    assert!(!key_is_row_id(&conn, "c"));
    for sql in [
        "INSERT INTO a VALUES (NULL, 'x')",
        "INSERT INTO b VALUES (NULL, 'x')",
        "INSERT INTO c VALUES (NULL, 1)",
        "INSERT INTO c VALUES (1, NULL)",
        "INSERT INTO c DEFAULT VALUES",
    ] {
        assert_eq!(sqlstate(&conn, sql), "23502", "{sql}");
    }
}

/// A value that is out of the range of the type of the key fails in the
/// conversion to that type, before the table takes it as a row id.
#[test]
fn a_row_id_key_keeps_the_range_and_the_type_of_its_column() {
    let conn = pg_connection();
    conn.execute("CREATE TABLE s (id smallint PRIMARY KEY)")
        .unwrap();
    conn.execute("CREATE TABLE i (id integer PRIMARY KEY)")
        .unwrap();
    conn.execute("INSERT INTO s VALUES (32767), (-32768)")
        .unwrap();
    conn.execute("INSERT INTO i VALUES (2147483647), (-2147483648)")
        .unwrap();
    for sql in [
        "INSERT INTO s VALUES (32768)",
        "INSERT INTO i VALUES (2147483648)",
        "INSERT INTO i VALUES (-2147483649)",
        "UPDATE s SET id = id + 1 WHERE id = 32767",
        "UPDATE i SET id = 2147483648 WHERE id = 1",
        "INSERT INTO i VALUES (2147483647) ON CONFLICT (id) DO UPDATE SET id = 3000000000",
    ] {
        assert_eq!(sqlstate(&conn, sql), "22003", "{sql}");
    }
    // The value that is read is a value of the type of the column: the sum
    // of two smallint values is a smallint, and it is out of range.
    assert_eq!(
        sqlstate(&conn, "SELECT id + id FROM s WHERE id = 32767"),
        "22003"
    );
    assert_eq!(
        rows(&conn, "SELECT pg_typeof(id)::text FROM s LIMIT 1"),
        [[Value::build_text("smallint")]]
    );
    assert_eq!(
        rows(&conn, "SELECT pg_typeof(id)::text FROM i LIMIT 1"),
        [[Value::build_text("integer")]]
    );
}
