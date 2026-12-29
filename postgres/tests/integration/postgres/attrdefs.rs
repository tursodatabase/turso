//! `pg_attrdef`: a stored catalog with a row for each column default and
//! each stored generated column. A reopen loads the rows and checks them
//! against the tables, so the rows that DDL writes must match the tables.

use super::descriptions::integrity_check;
use crate::common::TempDatabase;
use turso_pg::Connection;

/// The rows of `pg_attrdef` of user tables, as
/// `oid|table|adnum|expression`, in the order of the oids. The expression
/// of a serial column is `<serial>`.
fn defaults(conn: &Connection) -> Vec<String> {
    conn.query(
        "SELECT d.oid::bigint, n.nspname || '.' || c.relname, d.adnum, \
         CASE WHEN pg_get_expr(d.adbin, d.adrelid) LIKE '%nextval%' THEN '<serial>' \
         ELSE pg_get_expr(d.adbin, d.adrelid) END \
         FROM pg_attrdef d JOIN pg_class c ON c.oid = d.adrelid \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         ORDER BY d.oid",
    )
    .unwrap()
    .unwrap()
    .run_collect_rows()
    .unwrap()
    .into_iter()
    .map(|row| {
        row.iter()
            .map(|value| value.to_string())
            .collect::<Vec<_>>()
            .join("|")
    })
    .collect()
}

#[turso_macros::test(mvcc)]
fn stored_defaults_keep_their_oids_across_a_reopen_after_ddl(db: TempDatabase) {
    let conn = db.connect_postgres();
    for sql in [
        "CREATE SCHEMA app",
        "CREATE TABLE t (a int DEFAULT 1, b int DEFAULT 2, c serial, \
         d int GENERATED ALWAYS AS (a * 2) STORED, e int GENERATED ALWAYS AS IDENTITY)",
        "CREATE TABLE app.u (x text DEFAULT 'x', y int)",
        "CREATE TABLE gone (z int DEFAULT 9)",
        "CREATE TABLE copied AS SELECT a, b FROM t",
        "ALTER TABLE app.u ADD COLUMN v int DEFAULT 7",
        "ALTER TABLE t DROP COLUMN b",
        "ALTER TABLE t RENAME COLUMN a TO n",
        "DROP TABLE gone",
    ] {
        conn.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        // A reload checks the rows against the tables after each statement.
        conn.inner()
            .force_reparse_schema_without_publish()
            .unwrap_or_else(|e| panic!("reload after {sql}: {e}"));
    }
    let before = defaults(&conn);
    // The default of `t.b` and of `gone.z` are gone, and the columns of `t`
    // after `b` keep their numbers. The identity column and the table that
    // CREATE TABLE AS made have no rows.
    assert_eq!(
        before
            .iter()
            .map(|row| row.split_once('|').unwrap().1)
            .collect::<Vec<_>>(),
        [
            "public.t|1|1",
            // The text of the default of a serial column can change
            // after a reopen, so the test does not compare it.
            "public.t|3|<serial>",
            "public.t|4|(n * 2)",
            "app.u|1|'x'::text",
            "app.u|3|7",
        ]
    );

    drop(conn);
    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(
        defaults(&conn),
        before,
        "the rows and their oids load again"
    );

    // A new default after the reopen gets an oid that no other row has.
    conn.execute("ALTER TABLE t ADD COLUMN f int DEFAULT 6")
        .unwrap();
    let after = defaults(&conn);
    assert_eq!(after.len(), before.len() + 1);
    let new_oid: i64 = after
        .last()
        .unwrap()
        .split('|')
        .next()
        .unwrap()
        .parse()
        .unwrap();
    for row in &before {
        let oid: i64 = row.split('|').next().unwrap().parse().unwrap();
        assert!(
            oid < new_oid,
            "{row} has an oid below the new one {new_oid}"
        );
    }
    assert!(after.last().unwrap().ends_with("|public.t|6|6"));

    drop(conn);
    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(defaults(&conn), after);
}

#[turso_macros::test(mvcc)]
fn alter_column_defaults_and_not_null_are_kept_across_a_reopen(db: TempDatabase) {
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE t (id int PRIMARY KEY, s text UNIQUE, d int DEFAULT 5 CHECK (d > 0), \
         n int DEFAULT 4 NOT NULL, c serial, g int GENERATED ALWAYS AS (id * 2) STORED)",
        "INSERT INTO t (id, s, n) VALUES (1, 'a', 1)",
        "ALTER TABLE t ALTER COLUMN s SET DEFAULT lower('X')",
        "ALTER TABLE t ALTER COLUMN d SET DEFAULT 2.6",
        "ALTER TABLE t ALTER COLUMN s SET NOT NULL",
        "ALTER TABLE t ALTER COLUMN n SET DEFAULT NULL",
        "ALTER TABLE t ALTER COLUMN n DROP NOT NULL",
        "ALTER TABLE t ALTER COLUMN c DROP DEFAULT",
        "ALTER TABLE t ALTER COLUMN id SET NOT NULL",
        "ALTER TABLE t ALTER COLUMN g SET NOT NULL",
        // The row from before ADD COLUMN reads NULL also after SET DEFAULT.
        "ALTER TABLE t ADD COLUMN e int",
        "CREATE INDEX i ON t(e)",
        "ALTER TABLE t ALTER COLUMN e SET DEFAULT 7",
    ] {
        conn.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    // A reload checks the rows against the tables.
    conn.inner()
        .force_reparse_schema_without_publish()
        .expect("the rows that ALTER COLUMN wrote agree with the tables");
    let before = defaults(&conn);
    assert_eq!(
        before
            .iter()
            .map(|row| row.split_once('|').unwrap().1)
            .collect::<Vec<_>>(),
        [
            "public.t|6|(id * 2)",
            "public.t|2|lower('X'::text)",
            "public.t|3|2.6",
            "public.t|4|NULL::integer",
            "public.t|7|7"
        ]
    );

    drop(conn);
    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(
        defaults(&conn),
        before,
        "the rows and their oids load again"
    );
    conn.execute("INSERT INTO t (id, c) VALUES (2, 7)").unwrap();
    let [rows, expected] = [
        "SELECT s, d, n, e FROM t ORDER BY id",
        "VALUES ('a'::text, 5, 1, NULL::int), ('x', 3, NULL, 7)",
    ]
    .map(|sql| conn.query(sql).unwrap().unwrap().run_collect_rows());
    assert_eq!(rows.unwrap(), expected.unwrap());
    assert_eq!(integrity_check(&conn), ["ok"]);
    for sql in [
        "INSERT INTO t (id, s, c) VALUES (3, NULL, 8)",
        // The serial column has no default.
        "INSERT INTO t (id) VALUES (4)",
    ] {
        assert_eq!(conn.execute(sql).unwrap_err().sqlstate, "23502", "{sql}");
    }
}

/// The engine prepares an ALTER COLUMN again when the schema changed: after another
/// connection's ALTER TABLE, and after an ALTER TABLE that failed.
#[turso_macros::test(mvcc)]
fn alter_column_runs_after_a_schema_change(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE t (id int, s text DEFAULT 'a', d int)")
        .unwrap();
    let mut stmt = conn
        .prepare("ALTER TABLE t ALTER COLUMN s SET DEFAULT 'b'")
        .unwrap();
    // The new default goes into the column as it is when the statement runs.
    db.connect_postgres()
        .execute("ALTER TABLE t ALTER COLUMN s SET NOT NULL")
        .unwrap();
    stmt.run_collect_rows().unwrap();
    conn.execute("INSERT INTO t (d) VALUES (NULL)").unwrap();
    for sql in [
        "INSERT INTO t (s) VALUES (NULL)",
        "ALTER TABLE t ALTER COLUMN d SET NOT NULL",
    ] {
        assert_eq!(conn.execute(sql).unwrap_err().sqlstate, "23502", "{sql}");
    }
    conn.execute("ALTER TABLE t ALTER COLUMN d SET DEFAULT 2")
        .unwrap();
    assert_eq!(
        defaults(&conn)
            .iter()
            .map(|row| row.split_once('|').unwrap().1)
            .collect::<Vec<_>>(),
        ["public.t|2|'b'::text", "public.t|3|2"]
    );
}

/// The load of the schema state checks the rows against the tables in both
/// directions. `change` is an engine statement that makes them differ.
fn assert_reload_reports_corruption(setup: &[&str], change: &str, expected: &str) {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    for sql in setup {
        conn.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    conn.inner()
        .force_reparse_schema_without_publish()
        .expect("the rows that DDL wrote agree with the tables");
    conn.inner()
        .prepare_engine_schema_statement(change)
        .unwrap()
        .run_ignore_rows()
        .unwrap();
    let error = conn
        .inner()
        .force_reparse_schema_without_publish()
        .unwrap_err();
    assert!(
        matches!(&error, turso_core::LimboError::Corrupt(message) if message.contains(expected)),
        "{error:?}"
    );
}

#[test]
fn a_default_without_a_row_fails_the_load() {
    assert_reload_reports_corruption(
        &["CREATE TABLE t (a int, b int DEFAULT 2)"],
        "DELETE FROM pg_attrdef",
        "pg_attrdef has no row for the default of column 2 of \"t\"",
    );
}

#[test]
fn a_row_for_a_column_without_a_default_fails_the_load() {
    assert_reload_reports_corruption(
        &["CREATE TABLE t (a int, b int DEFAULT 2)"],
        "UPDATE pg_attrdef SET adnum = 1",
        // The load makes the table from its rows, and finds first that the
        // column with a default has no row.
        "pg_attrdef has no row for the default of column 2 of \"t\"",
    );
}

#[test]
fn a_row_for_a_relation_that_is_not_a_table_fails_the_load() {
    assert_reload_reports_corruption(
        &[
            "CREATE TABLE t (a int, b int DEFAULT 2)",
            "CREATE SEQUENCE sq",
        ],
        "INSERT INTO pg_attrdef SELECT 99999, oid, 2, (SELECT adbin FROM pg_attrdef LIMIT 1) \
         FROM pg_class WHERE relname = 'sq'",
        "pg_attrdef has a row for column 2 of the relation",
    );
}

#[test]
fn a_row_whose_adbin_is_not_a_tree_fails_the_load() {
    assert_reload_reports_corruption(
        &["CREATE TABLE t (a int DEFAULT 1, b int DEFAULT 2)"],
        "UPDATE pg_attrdef SET adbin = '{\"adbin\":1}' WHERE adnum = 2",
        "pg_attrdef has an invalid row",
    );
}

/// `adbin` holds the tree of the expression. The tree has the number of a
/// column and not its name. So the row must stay the same when the column
/// gets a new name, and when the table loses a column that comes before it.
/// `pg_get_expr` must print the new name.
#[test]
fn adbin_holds_a_tree_that_names_each_column_by_its_number() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    let one_text = |sql: &str| -> String {
        let rows = conn
            .query(sql)
            .unwrap()
            .unwrap()
            .run_collect_rows()
            .unwrap();
        rows[0][0].to_string()
    };
    conn.execute("CREATE TABLE t (a int, b int, c int GENERATED ALWAYS AS (b * 2) STORED)")
        .unwrap();
    let adbin = one_text("SELECT adbin::text FROM pg_attrdef WHERE adnum = 3");
    assert!(adbin.starts_with("(1 ["), "{adbin}");
    let printed = "SELECT pg_get_expr(adbin, adrelid) FROM pg_attrdef WHERE adnum = 3";
    assert_eq!(one_text(printed), "(b * 2)");

    conn.execute("ALTER TABLE t DROP COLUMN a").unwrap();
    conn.execute("ALTER TABLE t RENAME COLUMN b TO d").unwrap();

    assert_eq!(
        one_text("SELECT adbin::text FROM pg_attrdef WHERE adnum = 3"),
        adbin
    );
    assert_eq!(one_text(printed), "(d * 2)");
}

/// The engine must take the default of a column from the tree in `adbin`,
/// and not from the SQL text of the table. To see this, the test swaps the
/// trees of two defaults in `adbin`. The SQL text still has the old
/// defaults. After the database opens again, an insert must use the swapped
/// ones.
#[test]
fn the_engine_makes_a_default_from_adbin() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE t (id int, a int DEFAULT 1, b int DEFAULT 2)")
        .unwrap();
    let one_row = |conn: &Connection, sql: &str| -> Vec<String> {
        let rows = conn
            .query(sql)
            .unwrap()
            .unwrap()
            .run_collect_rows()
            .unwrap();
        rows[0].iter().map(|value| value.to_string()).collect()
    };
    let insert = "INSERT INTO t (id) VALUES (1) RETURNING a, b";
    assert_eq!(one_row(&conn, insert), ["1", "2"]);

    let adbin = |adnum: i64| {
        let sql = format!("SELECT adbin::text FROM pg_attrdef WHERE adnum = {adnum}");
        one_row(&conn, &sql).remove(0)
    };
    for (adnum, tree) in [(2, adbin(3)), (3, adbin(2))] {
        let update = format!("UPDATE pg_attrdef SET adbin = '{tree}' WHERE adnum = {adnum}");
        conn.inner()
            .prepare_engine_schema_statement(&update)
            .unwrap()
            .run_ignore_rows()
            .unwrap();
    }
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(one_row(&conn, insert), ["2", "1"]);
}

/// A default and a CHECK with 45 operators in one another are saved, and
/// the database opens again and uses them. The text of a saved tree has a
/// limit on how deep it can be. This test shows that an expression which the
/// parser accepts stays under that limit.
#[turso_macros::test(mvcc)]
fn a_deeply_nested_default_and_check_are_read_back(db: TempDatabase) {
    let conn = db.connect_postgres();
    let terms = 45;
    let sum_of_a = vec!["a"; terms].join(" + ");
    let sum_of_ones = vec!["1"; terms].join(" + ");
    conn.execute(format!(
        "CREATE TABLE t (a int, b int DEFAULT {sum_of_ones}, CHECK ({sum_of_a} > 0))"
    ))
    .unwrap();
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    let rows = conn
        .query("INSERT INTO t (a) VALUES (1) RETURNING b")
        .unwrap()
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(rows[0][0].to_string(), terms.to_string());
    assert!(conn.execute("INSERT INTO t (a) VALUES (0)").is_err());
}

/// A CHECK with 600 terms of OR is saved, and the database opens again and
/// uses it, as PostgreSQL does. In the tree, each term is one level deeper
/// than the term before it. 600 levels are more than the text of a saved
/// tree can have. So the text has the 600 terms as one flat list.
#[turso_macros::test(mvcc)]
fn a_check_with_a_long_chain_of_or_is_read_back(db: TempDatabase) {
    // When the engine compiles the 600 terms, it calls itself one time for
    // each term. In a debug build, a normal test thread has no more stack
    // left at about 300 terms. So the test runs on a thread with more stack.
    let test = move || {
        let conn = db.connect_postgres();
        let terms = (0..600)
            .map(|value| format!("a = {value}"))
            .collect::<Vec<_>>()
            .join(" OR ");
        conn.execute(format!("CREATE TABLE t (a int, CHECK ({terms}))"))
            .unwrap();
        drop(conn);

        let db = db.reopen();
        let conn = db.connect_postgres();
        conn.execute("INSERT INTO t (a) VALUES (599)").unwrap();
        assert!(conn.execute("INSERT INTO t (a) VALUES (600)").is_err());
    };
    std::thread::Builder::new()
        .stack_size(64 << 20)
        .spawn(test)
        .unwrap()
        .join()
        .unwrap();
}

/// `pg_get_expr` gets two things: a saved tree and a relation. The tree
/// brings the type of each column that it reads. The relation gives only the
/// names of the columns, and its types are not used. So the test prints the
/// tree with a relation whose columns have other types. PostgreSQL 18 gives
/// the same texts and the same error.
#[test]
fn pg_get_expr_of_a_stored_tree_names_the_columns_of_the_given_relation() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE t (a int, b text DEFAULT 'x', c text GENERATED ALWAYS AS (lower(b)) STORED, \
         CONSTRAINT k CHECK (length(b) > a))",
        // The columns of `o` have other types than the columns of `t`.
        "CREATE TABLE o (x boolean, y numeric, z date)",
        "CREATE TABLE one (x int)",
    ] {
        conn.execute(sql).unwrap();
    }
    let one_text = |sql: &str| -> String {
        let rows = conn
            .query(sql)
            .unwrap()
            .unwrap()
            .run_collect_rows()
            .unwrap();
        rows[0][0].to_string()
    };
    assert_eq!(
        one_text(
            "SELECT pg_get_expr(conbin, 'o'::regclass) FROM pg_constraint WHERE conname = 'k'"
        ),
        "(length(y) > x)"
    );
    assert_eq!(
        one_text("SELECT pg_get_expr(adbin, 'o'::regclass) FROM pg_attrdef WHERE adnum = 3"),
        "lower(y)"
    );
    let error = conn
        .query("SELECT pg_get_expr(conbin, 'one'::regclass) FROM pg_constraint WHERE conname = 'k'")
        .and_then(|stmt| stmt.unwrap().run_collect_rows())
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("invalid attnum 2 for relation \"one\""),
        "{error}"
    );
}
