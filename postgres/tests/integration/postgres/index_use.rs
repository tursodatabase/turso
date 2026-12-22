//! The planner seeks an index on a column of a PostgreSQL type instead of a full scan.
//! EXPLAIN does not print PostgreSQL's plan, so these tests read core's program.

use crate::common::TempDatabase;
use turso_core::Insn;
use turso_core::Value;
use turso_pg::Connection;

/// Asserts that the program of `sql` seeks `index`, then returns the first column's values.
fn assert_seeks_index(conn: &Connection, sql: &str, index: &str) -> Vec<Value> {
    let (seeks, rows) = seeks_index(conn, sql, index);
    assert!(seeks, "{sql} must seek the index {index}");
    rows
}

/// Whether the program of `sql` starts or ends its read of `index` at a key, and the first
/// column's values.
fn seeks_index(conn: &Connection, sql: &str, index: &str) -> (bool, Vec<Value>) {
    let mut stmt = conn.inner().prepare(sql).unwrap();
    let program = stmt.get_program();
    let cursor_index = |cursor_id: usize| {
        program.cursor_ref[cursor_id]
            .0
            .as_ref()
            .and_then(|key| key.index.as_ref())
            .map(|index| index.name.as_str().to_string())
    };
    let seeks = program.insns.iter().any(|insn| match insn {
        Insn::SeekGE {
            is_index: true,
            cursor_id,
            ..
        }
        | Insn::SeekGT {
            is_index: true,
            cursor_id,
            ..
        }
        | Insn::SeekLE {
            is_index: true,
            cursor_id,
            ..
        }
        | Insn::SeekLT {
            is_index: true,
            cursor_id,
            ..
        }
        | Insn::IdxGE { cursor_id, .. }
        | Insn::IdxGT { cursor_id, .. }
        | Insn::IdxLE { cursor_id, .. }
        | Insn::IdxLT { cursor_id, .. } => cursor_index(*cursor_id).as_deref() == Some(index),
        _ => false,
    });
    let rows = stmt
        .run_collect_rows()
        .unwrap()
        .into_iter()
        .map(|row| row[0].clone())
        .collect();
    (seeks, rows)
}

fn ids(values: &[i64]) -> Vec<Value> {
    values.iter().map(|v| Value::from_i64(*v)).collect()
}

#[test]
fn an_equality_with_a_uuid_seeks_the_index_of_the_uuid_column() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE ux (id int PRIMARY KEY, u uuid)")
        .unwrap();
    conn.execute(
        "INSERT INTO ux VALUES (1, '11111111-1111-1111-1111-111111111111'), \
         (2, '22222222-2222-2222-2222-222222222222')",
    )
    .unwrap();
    conn.execute("CREATE INDEX ux_u ON ux (u)").unwrap();
    let rows = assert_seeks_index(
        &conn,
        "SELECT id FROM ux WHERE u = '22222222-2222-2222-2222-222222222222'::uuid",
        "ux_u",
    );
    assert_eq!(rows, ids(&[2]));
}

#[test]
fn an_equality_with_a_date_seeks_the_index_of_the_date_column() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE dx (id int PRIMARY KEY, d date)")
        .unwrap();
    conn.execute("INSERT INTO dx VALUES (1, '2021-06-14'), (2, '2021-06-15')")
        .unwrap();
    conn.execute("CREATE INDEX dx_d ON dx (d)").unwrap();
    let rows = assert_seeks_index(
        &conn,
        "SELECT id FROM dx WHERE d = '2021-06-15'::date",
        "dx_d",
    );
    assert_eq!(rows, ids(&[2]));
}

#[test]
fn a_comparison_with_a_bytea_seeks_the_index_of_the_bytea_column() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE bx (id int PRIMARY KEY, b bytea)")
        .unwrap();
    conn.execute(r"INSERT INTO bx VALUES (1, '\x01'), (2, '\x02ff'), (3, '\x03')")
        .unwrap();
    conn.execute("CREATE INDEX bx_b ON bx (b)").unwrap();
    for (sql, expected) in [
        (r"SELECT id FROM bx WHERE b = '\x02ff'", ids(&[2])),
        (r"SELECT id FROM bx WHERE b = '\x02ff'::bytea", ids(&[2])),
        (r"SELECT id FROM bx WHERE b > '\x02'", ids(&[2, 3])),
    ] {
        assert_eq!(assert_seeks_index(&conn, sql, "bx_b"), expected, "{sql}");
    }
}

/// `owner = current_user` runs `texteqname`, whose collation is C. PostgreSQL 18.7 seeks the
/// index of a `text COLLATE "C"` column and scans for a default-collation column.
#[test]
fn a_policy_that_compares_a_column_with_the_role_seeks_the_index_of_the_column() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE ROLE policy_role").unwrap();
    for (table, collate, seeks) in [("docs", "COLLATE \"C\"", true), ("docs_default", "", false)] {
        for sql in [
            format!(
                "CREATE TABLE {table} (id int PRIMARY KEY, owner text {collate}, archived boolean)"
            ),
            format!(
                "INSERT INTO {table} VALUES (1, 'policy_role', false), (2, 'other', false), \
                 (3, 'policy_role', true)"
            ),
            format!("CREATE INDEX {table}_owner ON {table} (owner)"),
            format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"),
            format!("CREATE POLICY own ON {table} USING (owner = current_user AND NOT archived)"),
            format!("GRANT SELECT ON {table} TO policy_role"),
        ] {
            conn.execute(sql).unwrap();
        }
        conn.execute("SET ROLE policy_role").unwrap();
        let sql = format!("SELECT id FROM {table}");
        assert_eq!(
            seeks_index(&conn, &sql, &format!("{table}_owner")),
            (seeks, ids(&[1])),
            "{sql}"
        );
        conn.execute("RESET ROLE").unwrap();
    }
}

/// A table with an index on each kind of key expression of the tests below.
fn table_with_expression_keys() -> (TempDatabase, Connection) {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE ex (id int PRIMARY KEY, a int, b int, name text)",
        "INSERT INTO ex VALUES (1, 1, 1, 'A'), (2, 2, 3, 'b'), (3, 4, 1, 'C'), (4, 5, 5, 'B')",
        "CREATE INDEX ex_sum ON ex ((a + b))",
        "CREATE INDEX ex_low ON ex (lower(name)) WHERE b > 1",
        "CREATE INDEX ex_big ON ex ((a::bigint))",
    ] {
        conn.execute(sql).unwrap();
    }
    (db, conn)
}

#[test]
fn an_equality_with_a_key_expression_seeks_the_index_of_the_expression() {
    let (_db, conn) = table_with_expression_keys();
    for sql in [
        "SELECT id FROM ex WHERE a + b = 5",
        "SELECT id FROM ex WHERE 5 = a + b",
    ] {
        assert_eq!(
            assert_seeks_index(&conn, sql, "ex_sum"),
            ids(&[2, 3]),
            "{sql}"
        );
    }
}

#[test]
fn a_range_on_a_key_expression_seeks_the_index_of_the_expression() {
    let (_db, conn) = table_with_expression_keys();
    for (sql, expected) in [
        ("SELECT id FROM ex WHERE a + b > 5", ids(&[4])),
        ("SELECT id FROM ex WHERE 5 <= a + b", ids(&[2, 3, 4])),
        (
            "SELECT id FROM ex WHERE a + b >= 5 AND a + b < 10",
            ids(&[2, 3]),
        ),
    ] {
        assert_eq!(assert_seeks_index(&conn, sql, "ex_sum"), expected, "{sql}");
    }
}

/// A partial index serves only a statement whose WHERE has the index's condition.
#[test]
fn a_key_expression_of_a_partial_index_seeks_when_the_statement_has_its_condition() {
    let (_db, conn) = table_with_expression_keys();
    let sql = "SELECT id FROM ex WHERE lower(name) = 'b' AND b > 1";
    assert_eq!(assert_seeks_index(&conn, sql, "ex_low"), ids(&[2, 4]));
    let sql = "SELECT id FROM ex WHERE lower(name) = 'a'";
    assert_eq!(seeks_index(&conn, sql, "ex_low"), (false, ids(&[1])));
}

/// The key is a cast. The search value has the key's type, or a type that the key's
/// operator family compares with it (int8 and int4).
#[test]
fn a_comparison_with_a_cast_seeks_the_index_of_the_cast() {
    let (_db, conn) = table_with_expression_keys();
    for (sql, expected) in [
        ("SELECT id FROM ex WHERE a::bigint = 4::bigint", ids(&[3])),
        ("SELECT id FROM ex WHERE a::bigint = 4", ids(&[3])),
        ("SELECT id FROM ex WHERE a::bigint > 2", ids(&[3, 4])),
    ] {
        assert_eq!(assert_seeks_index(&conn, sql, "ex_big"), expected, "{sql}");
    }
}

/// An index serves only operators of its key's btree family. `<>` is in none, `~<~` is not
/// in text_ops, and int8 vs numeric casts the key, so none of them seeks.
#[test]
fn an_operator_of_another_family_does_not_seek_the_index_of_the_expression() {
    let (_db, conn) = table_with_expression_keys();
    for (sql, index, expected) in [
        ("SELECT id FROM ex WHERE a + b <> 5", "ex_sum", ids(&[1, 4])),
        (
            "SELECT id FROM ex WHERE lower(name) ~<~ 'b' AND b > 1",
            "ex_low",
            ids(&[]),
        ),
        (
            "SELECT id FROM ex WHERE a::bigint = 4.0",
            "ex_big",
            ids(&[3]),
        ),
        // The expression is not the key: the operands are in another order.
        ("SELECT id FROM ex WHERE b + a = 5", "ex_sum", ids(&[2, 3])),
    ] {
        assert_eq!(seeks_index(&conn, sql, index), (false, expected), "{sql}");
    }
}

/// Text vs name comparisons use the name's collation, C. Indexes of a C text column and of a
/// name column serve them. A default-collation text index does not, as in PostgreSQL.
#[test]
fn a_comparison_of_a_text_with_a_name_seeks_an_index_with_the_collation_of_the_name() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE names (id int PRIMARY KEY, t text, c text COLLATE \"C\", n name)",
        "INSERT INTO names VALUES (1, 'a', 'a', 'a'), (2, 'turso', 'turso', 'turso'), \
         (3, 'z', 'z', 'z'), (4, NULL, NULL, NULL)",
        "CREATE INDEX names_t ON names (t)",
        "CREATE INDEX names_c ON names (c)",
        "CREATE INDEX names_n ON names (n)",
    ] {
        conn.execute(sql).unwrap();
    }
    for (sql, index, expected) in [
        (
            "SELECT id FROM names WHERE c = 'turso'::name",
            "names_c",
            ids(&[2]),
        ),
        (
            "SELECT id FROM names WHERE 'turso'::name = c",
            "names_c",
            ids(&[2]),
        ),
        (
            "SELECT id FROM names WHERE c >= 'turso'::name",
            "names_c",
            ids(&[2, 3]),
        ),
        (
            "SELECT id FROM names WHERE c > 'a'::name AND c < 'z'::name",
            "names_c",
            ids(&[2]),
        ),
        (
            "SELECT id FROM names WHERE n = 'turso'::text",
            "names_n",
            ids(&[2]),
        ),
        (
            "SELECT id FROM names WHERE n >= 'turso'::text",
            "names_n",
            ids(&[2, 3]),
        ),
    ] {
        assert_eq!(assert_seeks_index(&conn, sql, index), expected, "{sql}");
    }
    let sql = "SELECT id FROM names WHERE t = 'turso'::name";
    assert_eq!(seeks_index(&conn, sql, "names_t"), (false, ids(&[2])));
}

/// The typer wraps a varchar column in a RelabelType. The search key is the column under
/// it, as in PostgreSQL 18.7: `Index Cond: ((v)::text = 'k2'::text)`.
#[test]
fn a_comparison_of_a_varchar_column_seeks_the_index_of_the_column() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE vx (id int PRIMARY KEY, v varchar(10))",
        "INSERT INTO vx VALUES (1, 'k1'), (2, 'k2'), (3, 'k3'), (4, NULL)",
        "CREATE INDEX vx_v ON vx (v)",
    ] {
        conn.execute(sql).unwrap();
    }
    for (sql, expected) in [
        ("SELECT id FROM vx WHERE v = 'k2'", ids(&[2])),
        ("SELECT id FROM vx WHERE 'k2' = v", ids(&[2])),
        ("SELECT id FROM vx WHERE v > 'k1' AND v < 'k3'", ids(&[2])),
        ("SELECT id FROM vx WHERE 'k2' < v", ids(&[3])),
    ] {
        assert_eq!(assert_seeks_index(&conn, sql, "vx_v"), expected, "{sql}");
    }
}

/// An enum index is in enum_cmp order, so each operator of its family searches it, as an
/// Index Scan on ex_m does in PostgreSQL 18.7.
#[test]
fn a_comparison_with_an_enum_label_seeks_the_index_of_the_enum_column() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')",
        "CREATE TABLE ex (id int PRIMARY KEY, m mood)",
        "INSERT INTO ex VALUES (1, 'happy'), (2, 'sad'), (3, 'ok'), (4, NULL), (5, 'sad')",
        "CREATE INDEX ex_m ON ex (m)",
    ] {
        conn.execute(sql).unwrap();
    }
    for (sql, expected) in [
        ("SELECT id FROM ex WHERE m > 'sad' ORDER BY m", ids(&[3, 1])),
        (
            "SELECT id FROM ex WHERE m = 'sad' ORDER BY id",
            ids(&[2, 5]),
        ),
        (
            "SELECT id FROM ex WHERE m BETWEEN 'sad' AND 'ok' ORDER BY m, id",
            ids(&[2, 5, 3]),
        ),
        (
            "SELECT id FROM ex WHERE m IN ('sad', 'happy') ORDER BY m, id",
            ids(&[2, 5, 1]),
        ),
    ] {
        assert_eq!(assert_seeks_index(&conn, sql, "ex_m"), expected, "{sql}");
    }
    // The index gives rows in label order, so nothing is sorted (PostgreSQL 18.7: no Sort).
    let sql = "SELECT id FROM ex WHERE m > 'sad' ORDER BY m";
    assert_eq!(sorts(&conn, sql), (false, ids(&[3, 1])), "{sql}");
}

/// Whether the program of `sql` sorts rows, and the first column's values.
fn sorts(conn: &Connection, sql: &str) -> (bool, Vec<Value>) {
    let mut stmt = conn.inner().prepare(sql).unwrap();
    let sorts = stmt
        .get_program()
        .insns
        .iter()
        .any(|insn| matches!(insn, Insn::SorterOpen { .. }));
    let rows = stmt
        .run_collect_rows()
        .unwrap()
        .into_iter()
        .map(|row| row[0].clone())
        .collect();
    (sorts, rows)
}

/// After `b = 5` all rows have the same `b`, so ORDER BY b sorts nothing.
/// PostgreSQL 18.7 has no Sort for the first two statements, and a Sort for the others.
#[test]
fn an_order_by_on_a_column_that_an_equality_fixes_does_not_sort() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE ox (id int PRIMARY KEY, b int, n numeric)",
        "INSERT INTO ox VALUES (1, 5, 5), (2, 4, 4), (3, 5, 5.0), (4, NULL, NULL), (5, 3, 3)",
    ] {
        conn.execute(sql).unwrap();
    }
    for (sql, expected) in [
        (
            "SELECT id FROM ox WHERE b = 5 ORDER BY b",
            (false, ids(&[1, 3])),
        ),
        (
            "SELECT id FROM ox WHERE 5::bigint = b ORDER BY b",
            (false, ids(&[1, 3])),
        ),
        (
            "SELECT id FROM ox WHERE b < 5 ORDER BY b",
            (true, ids(&[5, 2])),
        ),
        (
            "SELECT id FROM ox WHERE b = 5 ORDER BY n, id DESC",
            (true, ids(&[3, 1])),
        ),
    ] {
        assert_eq!(sorts(&conn, sql), expected, "{sql}");
    }
}

/// An index key can be a column under a relabel node too, and a column comparison searches
/// it. PostgreSQL 18.7: `Index Cond: ((v)::text = 'k2'::text)` for each statement.
#[test]
fn a_comparison_of_a_varchar_column_seeks_an_index_of_the_column_as_a_text() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE rx (id int PRIMARY KEY, v varchar(10))",
        "INSERT INTO rx VALUES (1, 'k1'), (2, 'k2'), (3, 'k3'), (4, NULL)",
        "CREATE INDEX rx_v ON rx ((v::text))",
    ] {
        conn.execute(sql).unwrap();
    }
    for (sql, expected) in [
        ("SELECT id FROM rx WHERE v = 'k2'", ids(&[2])),
        ("SELECT id FROM rx WHERE v::text = 'k2'", ids(&[2])),
        ("SELECT id FROM rx WHERE 'k2' < v", ids(&[3])),
    ] {
        assert_eq!(assert_seeks_index(&conn, sql, "rx_v"), expected, "{sql}");
    }
}

/// An IN list seeks the column's index once per value, also for a cidr column under a
/// relabel node. PostgreSQL 18.7 uses `= ANY` index conditions, and a Seq Scan for NOT IN.
#[test]
fn an_in_list_seeks_the_index_of_the_column_for_each_value() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE ix (id int PRIMARY KEY, a int, c cidr)",
        "INSERT INTO ix VALUES (1, 1, '10.1.0.0/24'), (2, 2, '10.2.0.0/24'), \
         (3, 3, '10.3.0.0/24'), (4, NULL, NULL)",
        "CREATE INDEX ix_a ON ix (a)",
        "CREATE INDEX ix_c ON ix (c)",
    ] {
        conn.execute(sql).unwrap();
    }
    for (sql, index, expected) in [
        (
            "SELECT id FROM ix WHERE a IN (1, 3) ORDER BY id",
            "ix_a",
            (true, ids(&[1, 3])),
        ),
        (
            "SELECT id FROM ix \
             WHERE c IN ('10.1.0.0/24'::inet, '10.3.0.0/24'::inet) ORDER BY id",
            "ix_c",
            (true, ids(&[1, 3])),
        ),
        (
            "SELECT id FROM ix WHERE a NOT IN (1, 3) ORDER BY id",
            "ix_a",
            (false, ids(&[2])),
        ),
        // PostgreSQL 18.7 also searches the index here. Core does that only for equality.
        (
            "SELECT id FROM ix WHERE a < ANY (ARRAY[2, 3]) ORDER BY id",
            "ix_a",
            (false, ids(&[1, 2])),
        ),
    ] {
        assert_eq!(seeks_index(&conn, sql, index), expected, "{sql}");
    }
}

/// `oid IN (subquery of int4)` stores the converted values in an ephemeral index once, then
/// searches: the left column's index, or the ephemeral index for NOT IN.
#[test]
fn an_in_subquery_with_a_converted_column_searches_an_index() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE ox (id int PRIMARY KEY, o oid)",
        "INSERT INTO ox VALUES (1, 23), (2, 4294967295), (3, 7), (4, NULL)",
        "CREATE INDEX ox_o ON ox (o)",
        "CREATE TABLE ints (i int)",
        "INSERT INTO ints VALUES (23), (-1), (23)",
    ] {
        conn.execute(sql).unwrap();
    }
    let in_subquery = "SELECT id FROM ox WHERE o IN (SELECT i FROM ints) ORDER BY id";
    assert_eq!(
        seeks_index(&conn, in_subquery, "ox_o"),
        (true, ids(&[1, 2])),
        "{in_subquery}"
    );
    let not_in = "SELECT id FROM ox WHERE o NOT IN (SELECT i FROM ints) ORDER BY id";
    assert_eq!(
        seeks_index(&conn, not_in, "ox_o"),
        (false, ids(&[3])),
        "{not_in}"
    );
    for sql in [in_subquery, not_in] {
        let stmt = conn.inner().prepare(sql).unwrap();
        let insns = &stmt.get_program().insns;
        let count = |test: fn(&Insn) -> bool| insns.iter().filter(|insn| test(insn)).count();
        // One ephemeral index holds the subquery's rows, which run once.
        assert_eq!(
            count(|insn| matches!(
                insn,
                Insn::OpenEphemeral {
                    is_table: false,
                    ..
                }
            )),
            1,
            "{sql}"
        );
        assert_eq!(count(|insn| matches!(insn, Insn::Once { .. })), 1, "{sql}");
    }
    // The probe of NOT IN looks the left value up in the ephemeral index.
    let stmt = conn.inner().prepare(not_in).unwrap();
    assert!(
        stmt.get_program()
            .insns
            .iter()
            .any(|insn| matches!(insn, Insn::NotFound { .. } | Insn::Found { .. })),
        "{not_in}"
    );
}

/// An ephemeral index of numeric values is in numeric_cmp order, so 1.0 matches 1.00 and
/// NaN matches NaN. The rows are PostgreSQL 18.7's.
#[test]
fn an_in_subquery_of_numeric_values_searches_in_the_order_of_numeric() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE na (id int PRIMARY KEY, n numeric)",
        "INSERT INTO na VALUES (1, 1.0), (2, 2.5), (3, NULL), (4, 'NaN'), (5, 0)",
        "CREATE INDEX na_n ON na (n)",
        "CREATE TABLE nb (n numeric)",
        "INSERT INTO nb VALUES (1.00), (9), (-0.000), ('NaN')",
    ] {
        conn.execute(sql).unwrap();
    }
    let in_subquery = "SELECT id FROM na WHERE n IN (SELECT n FROM nb) ORDER BY id";
    assert_eq!(
        seeks_index(&conn, in_subquery, "na_n"),
        (true, ids(&[1, 4, 5])),
        "{in_subquery}"
    );
    let not_in = "SELECT id FROM na WHERE n NOT IN (SELECT n FROM nb) ORDER BY id";
    assert_eq!(
        seeks_index(&conn, not_in, "na_n"),
        (false, ids(&[2])),
        "{not_in}"
    );
}

/// A search value of another type than the key. PostgreSQL 18.7 has an Index Cond for each of
/// these with `enable_seqscan` off, and gives the same rows.
#[test]
fn a_comparison_with_a_value_of_another_type_seeks_the_index_of_the_column() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE cx (id int PRIMARY KEY, d date, ts timestamp, tz timestamptz, f4 float4, \
         f8 float8)",
        "INSERT INTO cx VALUES \
         (1, '2000-01-04', '2000-01-04', '2000-01-04', 1.1, 1.1), \
         (2, '2000-01-05', '2000-01-05', '2000-01-05', 1.5, 1.5), \
         (3, '2000-01-06', '2000-01-05 12:00', '2000-01-05 12:00', 'NaN', 'NaN'), \
         (4, NULL, NULL, NULL, NULL, NULL)",
        "CREATE INDEX cx_d ON cx (d)",
        "CREATE INDEX cx_ts ON cx (ts DESC)",
        "CREATE INDEX cx_tz ON cx (tz)",
        "CREATE INDEX cx_f4 ON cx (f4)",
        "CREATE INDEX cx_f8 ON cx (f8 DESC)",
    ] {
        conn.execute(sql).unwrap();
    }
    for (key, value) in [
        ("d", "'2000-01-05'::timestamp"),
        ("d", "'2000-01-05'::timestamptz"),
        ("ts", "'2000-01-05'::date"),
        ("ts", "'2000-01-05'::timestamptz"),
        ("tz", "'2000-01-05'::date"),
        ("tz", "'2000-01-05'::timestamp"),
        ("f4", "1.5::float8"),
        ("f8", "1.5::float4"),
    ] {
        for (operator, flipped, expected) in [
            ("=", "=", ids(&[2])),
            ("<", ">", ids(&[1])),
            ("<=", ">=", ids(&[1, 2])),
            (">", "<", ids(&[3])),
            (">=", "<=", ids(&[2, 3])),
        ] {
            for condition in [
                format!("{key} {operator} {value}"),
                format!("{value} {flipped} {key}"),
            ] {
                let sql = format!("SELECT id FROM cx WHERE {condition}");
                let mut rows = assert_seeks_index(&conn, &sql, &format!("cx_{key}"));
                rows.sort_by_key(|id| id.as_int());
                assert_eq!(rows, expected, "{sql}");
            }
        }
    }
    // 1.1::float4 is not 1.1::float8.
    let sql = "SELECT id FROM cx WHERE f8 = 1.1::float4";
    assert_eq!(assert_seeks_index(&conn, sql, "cx_f8"), ids(&[]), "{sql}");
    let sql = "SELECT id FROM cx WHERE ts > now()";
    assert_eq!(assert_seeks_index(&conn, sql, "cx_ts"), ids(&[]), "{sql}");
    let sql = "SELECT b.id FROM cx a JOIN cx b ON b.ts = a.d WHERE a.id = 2";
    assert_eq!(assert_seeks_index(&conn, sql, "cx_ts"), ids(&[2]), "{sql}");
}

/// The search finds the rows in the B-tree and the rows that are only in the MVCC store.
#[test]
fn a_search_with_a_value_of_another_type_reads_checkpointed_and_new_rows() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE mx (id int PRIMARY KEY, ts timestamp)",
        "CREATE INDEX mx_ts ON mx (ts)",
        "INSERT INTO mx VALUES (1, '2000-01-04'), (3, '2000-01-05'), (5, '2000-01-06')",
    ] {
        conn.execute(sql).unwrap();
    }
    conn.inner()
        .prepare_sqlite("PRAGMA wal_checkpoint(TRUNCATE)")
        .unwrap()
        .run_ignore_rows()
        .unwrap();
    for sql in [
        "INSERT INTO mx VALUES (2, '2000-01-04 12:00'), (4, '2000-01-05'), (6, '2000-01-07')",
        "DELETE FROM mx WHERE id = 5",
    ] {
        conn.execute(sql).unwrap();
    }
    for value in ["'2000-01-05'::date", "'2000-01-05'::timestamptz"] {
        for (condition, expected) in [
            (format!("ts = {value} ORDER BY id"), ids(&[3, 4])),
            (format!("ts < {value} ORDER BY ts"), ids(&[1, 2])),
            (format!("ts < {value} ORDER BY ts DESC"), ids(&[2, 1])),
            (format!("ts >= {value} ORDER BY ts, id"), ids(&[3, 4, 6])),
            (format!("ts > {value} ORDER BY ts DESC"), ids(&[6])),
        ] {
            let sql = format!("SELECT id FROM mx WHERE {condition}");
            assert_eq!(assert_seeks_index(&conn, &sql, "mx_ts"), expected, "{sql}");
        }
    }
}

/// The probe searches the values of the subquery, so the work grows with the number of left
/// values and not with the product: 300 x 300 calls are 90000.
#[test]
fn an_in_subquery_of_another_type_does_not_read_each_value_for_each_row() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    for (left, right) in [
        ("date", "timestamp"),
        ("timestamp", "date"),
        ("timestamp", "timestamptz"),
        ("timestamptz", "timestamp"),
        ("date", "timestamptz"),
        ("timestamptz", "date"),
    ] {
        let day = "('2000-01-01'::timestamp + n * interval '1 day')";
        in_subquery_steps(&conn, left, right, day);
    }
    in_subquery_steps(&conn, "float4", "float8", "n");
    in_subquery_steps(&conn, "float8", "float4", "n");
}

/// Runs `IN` and `NOT IN` with 300 values of each type and asserts that they take few steps.
/// - `value`: the value of row n.
fn in_subquery_steps(conn: &Connection, left: &str, right: &str, value: &str) {
    for (table, ty) in [("sl", left), ("sr", right)] {
        conn.execute(format!("CREATE TABLE {table} (k {ty})"))
            .unwrap();
        conn.execute(format!(
            "INSERT INTO {table} SELECT {value}::{ty} FROM generate_series(1, 300) n"
        ))
        .unwrap();
    }
    for (operator, expected) in [("IN", 300), ("NOT IN", 0)] {
        let sql = format!("SELECT count(*) FROM sl WHERE k {operator} (SELECT k FROM sr)");
        let mut stmt = conn.inner().prepare(&sql).unwrap();
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            [ids(&[expected])],
            "{sql}"
        );
        let steps = stmt.stmt_status(turso_core::StatementStatusCounter::VmStep);
        assert!(steps < 10_000, "{left} {sql} took {steps} steps");
    }
    conn.execute("DROP TABLE sl, sr").unwrap();
}

/// The checks and actions of a foreign key between two types search the parent key's index and an
/// index on the child column, so a statement for one row takes few steps.
#[turso_macros::test]
fn a_foreign_key_between_two_types_does_not_read_each_row(db: TempDatabase) {
    let conn = db.connect_postgres();
    let day = "'2000-01-01'::date + n";
    for (parent, child, value) in [
        ("timestamp", "date", day),
        ("date", "timestamptz", day),
        ("float4", "float8", "n"),
    ] {
        for index in ["(k)", "(k DESC)"] {
            conn.execute(format!(
                "CREATE TABLE fp (id int, k {parent} PRIMARY KEY);
                 CREATE TABLE fc (id int, k {child} REFERENCES fp (k)
                     ON UPDATE CASCADE ON DELETE SET NULL);
                 CREATE TABLE fr (k {child} REFERENCES fp (k));
                 CREATE INDEX fc_k ON fc {index};
                 CREATE INDEX fr_k ON fr {index};
                 INSERT INTO fp SELECT n, {value} FROM generate_series(1, 400) n;
                 INSERT INTO fc SELECT n, {value} FROM generate_series(1, 300) n;
                 INSERT INTO fr SELECT {value} FROM generate_series(301, 399) n;"
            ))
            .unwrap();
            let key = |n: &str| format!("({})::{parent}", value.replace('n', n));
            for sql in [
                format!("INSERT INTO fc SELECT 0, {}", key("400")),
                format!("UPDATE fc SET k = {} WHERE k = {}", key("7"), key("8")),
                format!("UPDATE fp SET k = {} WHERE k = {}", key("500"), key("9")),
                format!("DELETE FROM fp WHERE k = {}", key("10")),
            ] {
                let mut stmt = conn.inner().prepare(&sql).unwrap();
                stmt.run_ignore_rows().unwrap();
                let steps = stmt.stmt_status(turso_core::StatementStatusCounter::VmStep);
                assert!(steps < 200, "{parent} {child} {sql} took {steps} steps");
            }
            let moved = format!("SELECT id FROM fc WHERE k = {}", key("500"));
            assert_eq!(assert_seeks_index(&conn, &moved, "fc_k"), ids(&[9]));
            conn.execute("DROP TABLE fr, fc, fp").unwrap();
        }
    }
}

/// A set-returning call in a select list runs inside the FROM loops, like ProjectSet. psql's
/// `\d` foreign key query has one in an IN subquery, which runs once into one ephemeral index.
#[test]
fn a_set_returning_call_of_a_select_list_is_the_last_loop() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE parent (id int PRIMARY KEY, n int)",
        "CREATE TABLE child (parent_id int REFERENCES parent (id))",
        "INSERT INTO parent VALUES (1, 2), (2, 0), (3, 1)",
    ] {
        conn.execute(sql).unwrap();
    }
    let for_each_row = "SELECT id, generate_series(1, n) FROM parent";
    let mut stmt = conn.inner().prepare(for_each_row).unwrap();
    let insns = &stmt.get_program().insns;
    let position = |test: fn(&Insn) -> bool| insns.iter().position(test);
    let table_loop = position(|insn| matches!(insn, Insn::Rewind { .. })).unwrap();
    let function_loop = position(|insn| matches!(insn, Insn::VFilter { .. })).unwrap();
    assert!(table_loop < function_loop, "{for_each_row}");
    assert_eq!(
        stmt.run_collect_rows().unwrap(),
        [[1, 1], [1, 2], [3, 1]].map(|row| ids(&row)),
        "{for_each_row}"
    );

    let referenced_by = "SELECT conname FROM pg_catalog.pg_constraint c \
         WHERE confrelid IN (SELECT pg_catalog.pg_partition_ancestors('parent'::regclass) \
                             UNION ALL VALUES ('parent'::pg_catalog.regclass)) \
           AND contype = 'f' AND conparentid = 0 ORDER BY conname";
    let mut stmt = conn.inner().prepare(referenced_by).unwrap();
    let insns = &stmt.get_program().insns;
    let count = |test: fn(&Insn) -> bool| insns.iter().filter(|insn| test(insn)).count();
    assert_eq!(
        count(|insn| matches!(
            insn,
            Insn::OpenEphemeral {
                is_table: false,
                ..
            }
        )),
        1,
        "{referenced_by}"
    );
    assert_eq!(
        count(|insn| matches!(insn, Insn::Once { .. })),
        1,
        "{referenced_by}"
    );
    assert_eq!(
        stmt.run_collect_rows().unwrap(),
        [[Value::build_text("child_parent_id_fkey")]],
        "{referenced_by}"
    );
}
