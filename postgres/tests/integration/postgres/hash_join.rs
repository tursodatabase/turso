//! The planner joins two tables on keys of a PostgreSQL type with a hash
//! table, by the rule of PostgreSQL: the operator can be hashed
//! (pg_operator.oprcanhash), and the key of each row is the result of the
//! hash support function of its type (pg_amop, pg_amproc). EXPLAIN of the
//! PostgreSQL frontend does not print PostgreSQL's plan, so these tests read
//! the engine's program of the prepared statement.

use crate::common::TempDatabase;
use turso_core::Insn;
use turso_core::Value;
use turso_pg::Connection;

/// Whether the program of `sql` builds a hash table and looks keys up in it,
/// and the rows of the statement.
fn hash_joins(conn: &Connection, sql: &str) -> (bool, Vec<Vec<Value>>) {
    let mut stmt = conn.inner().prepare(sql).unwrap();
    let program = stmt.get_program();
    let has = |wanted: fn(&Insn) -> bool| program.insns.iter().any(wanted);
    let hash_joins = has(|insn| matches!(insn, Insn::HashBuild { .. }))
        && has(|insn| matches!(insn, Insn::HashProbe { .. }));
    (hash_joins, stmt.run_collect_rows().unwrap())
}

/// Asserts that the program of `sql` joins with a hash table, and returns
/// the rows of the statement.
fn assert_hash_joins(conn: &Connection, sql: &str) -> Vec<Vec<Value>> {
    let (hash_joins, rows) = hash_joins(conn, sql);
    assert!(hash_joins, "{sql} must join with a hash table");
    rows
}

fn ints(rows: &[&[i64]]) -> Vec<Vec<Value>> {
    rows.iter()
        .map(|row| row.iter().map(|v| Value::from_i64(*v)).collect())
        .collect()
}

fn connect_with_two_tables() -> (TempDatabase, Connection) {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    for table in ["ha", "hb"] {
        conn.execute(format!(
            "CREATE TABLE {table} (id int, i4 int4, i8 int8, n numeric, t text, bt bit(3))"
        ))
        .unwrap();
    }
    conn.execute(
        "INSERT INTO ha VALUES (1, 1, 1, 1.0, 'a', '001'), (2, 2, 2, 2.50, 'b', '010'), \
         (3, NULL, NULL, NULL, NULL, NULL)",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO hb VALUES (10, 1, 1, 1.00, 'a', '001'), (20, 2, 2, 2.5, 'B', '011'), \
         (30, NULL, NULL, NULL, NULL, NULL)",
    )
    .unwrap();
    (db, conn)
}

/// EXPLAIN of PostgreSQL 18.7 gives a Hash Join with the term as its Hash
/// Cond for each of these joins. The rows are those of PostgreSQL 18.7.
#[test]
fn an_equality_of_two_columns_with_no_index_joins_with_a_hash_table() {
    let (_db, conn) = connect_with_two_tables();
    for (on, expected) in [
        ("ha.i4 = hb.i4", ints(&[&[1, 10], &[2, 20]])),
        ("ha.i4 = hb.i8", ints(&[&[1, 10], &[2, 20]])),
        ("ha.i8 = hb.i4", ints(&[&[1, 10], &[2, 20]])),
        // 1.0 and 1.00 have other stored forms and the same hash.
        ("ha.n = hb.n", ints(&[&[1, 10], &[2, 20]])),
        ("ha.t = hb.t", ints(&[&[1, 10]])),
        ("ha.i4 = hb.i8 AND ha.t = hb.t", ints(&[&[1, 10]])),
        ("ha.i4 + 1 = hb.i4", ints(&[&[1, 20]])),
    ] {
        let sql = format!("SELECT ha.id, hb.id FROM ha JOIN hb ON {on} ORDER BY 1, 2");
        assert_eq!(assert_hash_joins(&conn, &sql), expected, "{sql}");
    }
}

/// The hash table gives each pair of rows whose keys have the same hash. The
/// operator then tests the pair, as the executor of PostgreSQL does for each
/// tuple of a bucket. PostgreSQL 18.7 gives the same hash for the two values
/// of each pair below (hashint4, hashtext, hash_numeric), and no row for
/// each join.
#[test]
fn rows_with_the_same_hash_and_other_keys_do_not_join() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    for (ty, left, right) in [
        ("int4", "73621", "284906"),
        ("text", "'78435'", "'233884'"),
        ("numeric", "15992", "372463"),
    ] {
        conn.execute(format!("CREATE TABLE ca_{ty} (id int, k {ty})"))
            .unwrap();
        conn.execute(format!("CREATE TABLE cb_{ty} (id int, k {ty})"))
            .unwrap();
        conn.execute(format!("INSERT INTO ca_{ty} VALUES (1, {left})"))
            .unwrap();
        conn.execute(format!("INSERT INTO cb_{ty} VALUES (2, {right})"))
            .unwrap();
        // The two values do have one hash key: without it this test would
        // not reach the test of the operator.
        let hashes = conn
            .inner()
            .prepare(format!(
                "SELECT (SELECT hash{}(k) FROM ca_{ty}) = (SELECT hash{}(k) FROM cb_{ty})",
                if ty == "numeric" { "_numeric" } else { ty },
                if ty == "numeric" { "_numeric" } else { ty },
            ))
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(hashes, ints(&[&[1]]), "{ty}");
        let inner = format!("SELECT a.id, b.id FROM ca_{ty} a JOIN cb_{ty} b ON a.k = b.k");
        assert_eq!(assert_hash_joins(&conn, &inner), ints(&[]), "{inner}");
        let left =
            format!("SELECT a.id, b.id IS NULL FROM ca_{ty} a LEFT JOIN cb_{ty} b ON a.k = b.k");
        assert_eq!(assert_hash_joins(&conn, &left), ints(&[&[1, 1]]), "{left}");
    }
}

/// The hash join of the engine keeps each left row of a LEFT JOIN. The rows
/// are those of PostgreSQL 18.7.
#[test]
fn a_left_join_joins_with_a_hash_table() {
    let (_db, conn) = connect_with_two_tables();
    let left = "SELECT ha.id, hb.id FROM ha LEFT JOIN hb ON ha.t = hb.t ORDER BY 1";
    assert_eq!(
        assert_hash_joins(&conn, left),
        vec![
            vec![Value::from_i64(1), Value::from_i64(10)],
            vec![Value::from_i64(2), Value::Null],
            vec![Value::from_i64(3), Value::Null],
        ]
    );
}

/// PostgreSQL runs no hash join for an operator without oprcanhash: the `=`
/// of bit is in no hash operator family, and `<` is no equality. It runs
/// none for a term with a volatile function (check_hashjoinable). With
/// enable_nestloop and enable_mergejoin off, EXPLAIN of PostgreSQL 18.7
/// gives a disabled Nested Loop for each of these joins.
#[test]
fn a_term_that_postgresql_cannot_hash_joins_with_no_hash_table() {
    let (_db, conn) = connect_with_two_tables();
    for (on, expected) in [
        ("ha.bt = hb.bt", ints(&[&[1, 10]])),
        ("ha.i4 < hb.i4", ints(&[&[1, 20]])),
        (
            "ha.i4 = hb.i4 + (random() * 0)::int4",
            ints(&[&[1, 10], &[2, 20]]),
        ),
    ] {
        let sql = format!("SELECT ha.id, hb.id FROM ha JOIN hb ON {on} ORDER BY 1, 2");
        let (hash_joins, rows) = hash_joins(&conn, &sql);
        assert!(!hash_joins, "{sql} must not join with a hash table");
        assert_eq!(rows, expected, "{sql}");
    }
}
