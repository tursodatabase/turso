//! Triggers that execute a PL/pgSQL function, which `pg_trigger` stores, where
//! the behavior depends on the journal mode, on more than one connection or on
//! the row count of a statement, and the parts of an error that the sqltest
//! runner does not compare. The SQL behavior that PostgreSQL shares is in
//! `plpgsql/triggers.sqltest`.

use super::descriptions::integrity_check;
use super::functions::sqlstate_of;
use crate::common::{query_output_texts, TempDatabase};
use std::io::Write;
use turso_core::Value;
use turso_pg::PgConnection;

fn query(conn: &PgConnection, sql: &str) -> Vec<Vec<Value>> {
    conn.prepare(sql).unwrap().run_collect_rows().unwrap()
}

/// The name and the number of arguments of each trigger in `pg_trigger`.
fn trigger_rows(conn: &PgConnection) -> Vec<Vec<Value>> {
    query(
        conn,
        "SELECT tgname, tgnargs FROM pg_trigger ORDER BY tgname",
    )
}

/// The rows of `sql` as a client receives them, each row as its values
/// joined with `|`. NULL is empty.
fn rows(conn: &PgConnection, sql: &str) -> Vec<String> {
    query_output_texts(conn, sql)
        .into_iter()
        .map(|row| {
            row.into_iter()
                .map(Option::unwrap_or_default)
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

/// Runs each statement of `sql`.
fn execute_all(conn: &PgConnection, sql: &[&str]) {
    for sql in sql {
        conn.execute(*sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
}

/// The number of rows that `sql` changes, which PostgreSQL gives in the
/// command tag, such as `UPDATE 2`.
fn row_count(conn: &PgConnection, sql: &str) -> i64 {
    let mut stmt = conn.prepare(sql).unwrap();
    stmt.run_ignore_rows().unwrap();
    stmt.n_change()
}

/// CREATE TRIGGER and DROP TRIGGER write `pg_trigger` in each journal mode,
/// and the triggers that they leave load again after a reopen. The sqltest
/// runner cannot open a database with MVCC, so this test is in Rust.
#[turso_macros::test(mvcc)]
fn stored_triggers_load_again_after_a_reopen(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE t (a int)").unwrap();
    conn.execute(
        "CREATE FUNCTION keep_row() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
    )
    .unwrap();
    conn.execute(
        "CREATE TRIGGER keep BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION keep_row('x')",
    )
    .unwrap();
    conn.execute("CREATE TRIGGER skip BEFORE DELETE ON t FOR EACH ROW EXECUTE FUNCTION keep_row()")
        .unwrap();
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(
        trigger_rows(&conn),
        vec![
            vec![Value::build_text("keep"), Value::from_i64(1)],
            vec![Value::build_text("skip"), Value::from_i64(0)],
        ]
    );
    // The triggers run. keep returns NEW, so the INSERT keeps its row. skip
    // also returns NEW, which is NULL in a DELETE trigger, so the DELETE
    // skips the row.
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    conn.execute("DELETE FROM t").unwrap();
    assert_eq!(query(&conn, "SELECT a FROM t"), [[Value::from_i64(1)]]);
    conn.execute("DROP TRIGGER keep ON t").unwrap();
    conn.execute("INSERT INTO t VALUES (1)").unwrap();
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(
        trigger_rows(&conn),
        vec![vec![Value::build_text("skip"), Value::from_i64(0)]]
    );
}

/// PL/pgSQL gives the outermost block of a function the name of the function
/// as its label, so `set_s.tg_op` is TG_OP. The open of a database compiles
/// the stored body again, under the name of the function, also for a name
/// with a schema. The sqltest runner cannot open a database again, so this
/// test is in Rust.
#[test]
fn a_stored_body_reads_the_label_of_its_function_after_a_reopen() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE t (a int, s text)",
        "CREATE FUNCTION set_s() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN set_s.tg_op := 'k'; NEW.s := tg_op; RETURN NEW; END $$",
        "CREATE FUNCTION public.set_a() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN set_a.tg_op := 'j'; NEW.a := length(set_a.tg_op); RETURN NEW; END $$",
        "CREATE TRIGGER t_s BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION set_s()",
        "CREATE TRIGGER t_a BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION set_a()",
    ] {
        conn.execute(sql).unwrap();
    }
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    conn.execute("INSERT INTO t VALUES (7, 'x')").unwrap();
    assert_eq!(
        query(&conn, "SELECT a, s FROM t"),
        [[Value::from_i64(1), Value::build_text("k")]]
    );
}

/// The load of a trigger of UPDATE OF reads the numbers of its columns in
/// tgattr, and finds the names that the columns have now. A dropped column
/// keeps its number, so the number of a column after it is not its position.
#[turso_macros::test(mvcc)]
fn update_of_triggers_load_again_after_a_reopen(db: TempDatabase) {
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE t (a int, b int, c int, g int GENERATED ALWAYS AS (b * 2) STORED)",
        "INSERT INTO t (a, b, c) VALUES (1, 1, 1)",
        "CREATE FUNCTION skip_row() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$",
        "CREATE TRIGGER skip_c BEFORE UPDATE OF c ON t FOR EACH ROW EXECUTE FUNCTION skip_row()",
        "ALTER TABLE t DROP COLUMN a",
        "ALTER TABLE t RENAME COLUMN c TO z",
    ] {
        conn.execute(sql).unwrap();
    }
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(
        query(&conn, "SELECT tgattr::text, pg_get_triggerdef(oid) FROM pg_trigger"),
        [[
            Value::build_text("3"),
            Value::build_text(
                "CREATE TRIGGER skip_c BEFORE UPDATE OF z ON public.t FOR EACH ROW EXECUTE FUNCTION skip_row()"
            ),
        ]]
    );
    assert_eq!(row_count(&conn, "UPDATE t SET b = 2"), 1);
    assert_eq!(row_count(&conn, "UPDATE t SET z = 2"), 0);
    let error = conn.execute("ALTER TABLE t DROP COLUMN z").unwrap_err();
    assert_eq!(error.sqlstate, "2BP01");
    // A generated column in the list fires the trigger for each UPDATE.
    conn.execute(
        "CREATE TRIGGER skip_g BEFORE UPDATE OF g ON t FOR EACH ROW EXECUTE FUNCTION skip_row()",
    )
    .unwrap();
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(row_count(&conn, "UPDATE t SET b = 3"), 0);
    assert_eq!(
        query(&conn, "SELECT b, z, g FROM t"),
        [[Value::from_i64(2), Value::from_i64(1), Value::from_i64(4)]]
    );
}

/// PostgreSQL 18.7 gives the same message, DETAIL and HINT. A .sqltest file
/// compares only the message.
#[test]
fn drop_column_of_update_of_names_the_trigger() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE t (a int, b int)",
        "CREATE FUNCTION keep_row() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
        "CREATE TRIGGER t_keep BEFORE UPDATE OF b ON t FOR EACH ROW EXECUTE FUNCTION keep_row()",
    ] {
        conn.execute(sql).unwrap();
    }
    let error = conn.execute("ALTER TABLE t DROP COLUMN b").unwrap_err();
    assert_eq!(error.sqlstate, "2BP01");
    assert_eq!(
        error.message,
        "cannot drop column b of table t because other objects depend on it"
    );
    assert_eq!(
        error.detail.as_deref(),
        Some("trigger t_keep on table t depends on column b of table t")
    );
    assert_eq!(
        error.hint.as_deref(),
        Some("Use DROP ... CASCADE to drop the dependent objects too.")
    );
}

/// The load of a trigger with a WHEN condition reads tgqual, and finds the
/// names that the columns of the condition have now. A dropped column keeps
/// its number, so the number of a column after it is not its position.
#[turso_macros::test(mvcc)]
fn when_triggers_load_again_after_a_reopen(db: TempDatabase) {
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE t (a int, b int, c int)",
        "INSERT INTO t VALUES (1, 1, 1), (2, 2, 2)",
        "CREATE FUNCTION big(x int) RETURNS boolean LANGUAGE sql AS $$ SELECT x > 1 $$",
        "CREATE FUNCTION skip_row() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$",
        "CREATE TRIGGER skip_big BEFORE UPDATE ON t FOR EACH ROW \
         WHEN (big(OLD.c) AND NEW.b <> OLD.b) EXECUTE FUNCTION skip_row()",
        "ALTER TABLE t DROP COLUMN a",
        "ALTER TABLE t RENAME COLUMN c TO z",
    ] {
        conn.execute(sql).unwrap();
    }
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(
        query(&conn, "SELECT pg_get_triggerdef(oid, true) FROM pg_trigger"),
        [[Value::build_text(
            "CREATE TRIGGER skip_big BEFORE UPDATE ON t FOR EACH ROW \
             WHEN (big(old.z) AND new.b <> old.b) EXECUTE FUNCTION skip_row()"
        )]]
    );
    // The trigger skips the row with z = 2. It does not run for the row
    // with z = 1.
    assert_eq!(row_count(&conn, "UPDATE t SET b = b + 10"), 1);
    assert_eq!(
        query(&conn, "SELECT b, z FROM t ORDER BY z"),
        [
            [Value::from_i64(11), Value::from_i64(1)],
            [Value::from_i64(2), Value::from_i64(2)]
        ]
    );
    let error = conn.execute("ALTER TABLE t DROP COLUMN z").unwrap_err();
    assert_eq!(error.sqlstate, "2BP01");
    let error = conn.execute("DROP FUNCTION big(int)").unwrap_err();
    assert_eq!(error.sqlstate, "2BP01");
    conn.execute("ALTER TABLE t RENAME COLUMN b TO y").unwrap();
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(row_count(&conn, "UPDATE t SET y = y + 10"), 1);
    assert_eq!(
        query(&conn, "SELECT y, z FROM t ORDER BY z"),
        [
            [Value::from_i64(21), Value::from_i64(1)],
            [Value::from_i64(2), Value::from_i64(2)]
        ]
    );
}

/// PostgreSQL 18.7 gives the same message, DETAIL and HINT. A .sqltest file
/// compares only the message.
#[test]
fn errors_of_when_conditions_have_the_detail_and_hint_of_postgresql() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE t (a int, b int, g int GENERATED ALWAYS AS (a * 2) STORED)",
        "CREATE FUNCTION keep_row() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
        "CREATE FUNCTION positive(x int) RETURNS boolean LANGUAGE sql AS $$ SELECT x > 0 $$",
    ] {
        conn.execute(sql).unwrap();
    }
    let create = |when: &str| {
        conn.execute(format!(
            "CREATE TRIGGER t_keep BEFORE UPDATE ON t FOR EACH ROW WHEN ({when}) \
             EXECUTE FUNCTION keep_row()"
        ))
    };
    let error = create("t.a > 0").unwrap_err();
    assert_eq!(error.sqlstate, "42P01");
    assert_eq!(error.detail, None);
    assert_eq!(
        error.hint.as_deref(),
        Some("Perhaps you meant to reference the table alias \"old\".")
    );
    let error = create("public.new.a > 0").unwrap_err();
    assert_eq!(error.sqlstate, "42P01");
    assert_eq!(
        error.detail.as_deref(),
        Some(
            "There is an entry for table \"new\", but it cannot be referenced from this part of \
             the query."
        )
    );
    assert_eq!(error.hint, None);
    let error = create("new.g > 0").unwrap_err();
    assert_eq!(error.sqlstate, "42P17");
    assert_eq!(
        error.detail.as_deref(),
        Some("Column \"g\" is a generated column.")
    );
    let error = create("new.* IS NOT NULL").unwrap_err();
    assert_eq!(error.sqlstate, "42P17");
    assert_eq!(
        error.detail.as_deref(),
        Some("A whole-row reference is used and the table contains generated columns.")
    );

    create("positive(new.b) AND old.a > 0").unwrap();
    let error = conn.execute("ALTER TABLE t DROP COLUMN b").unwrap_err();
    assert_eq!(error.sqlstate, "2BP01");
    assert_eq!(
        error.message,
        "cannot drop column b of table t because other objects depend on it"
    );
    assert_eq!(
        error.detail.as_deref(),
        Some("trigger t_keep on table t depends on column b of table t")
    );
    assert_eq!(
        error.hint.as_deref(),
        Some("Use DROP ... CASCADE to drop the dependent objects too.")
    );
    let error = conn.execute("DROP FUNCTION positive(int)").unwrap_err();
    assert_eq!(error.sqlstate, "2BP01");
    assert_eq!(
        error.message,
        "cannot drop function positive(integer) because other objects depend on it"
    );
    assert_eq!(
        error.detail.as_deref(),
        Some("trigger t_keep on table t depends on function positive(integer)")
    );
}

/// A condition that reads whole rows reads the columns that the table has now,
/// also after a load.
#[turso_macros::test(mvcc)]
fn when_triggers_on_whole_rows_load_again_after_a_reopen(db: TempDatabase) {
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE t (a int, b int)",
        "INSERT INTO t VALUES (1, 1), (2, 2)",
        "CREATE FUNCTION skip_row() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$",
        "CREATE TRIGGER skip_changed BEFORE UPDATE ON t FOR EACH ROW \
         WHEN (OLD.* IS DISTINCT FROM NEW.*) EXECUTE FUNCTION skip_row()",
        "ALTER TABLE t DROP COLUMN a",
        "ALTER TABLE t ADD COLUMN c int",
    ] {
        conn.execute(sql).unwrap();
    }
    drop(conn);

    let db = db.reopen();
    let conn = db.connect_postgres();
    assert_eq!(row_count(&conn, "UPDATE t SET c = 5"), 0);
    assert_eq!(row_count(&conn, "UPDATE t SET b = 1"), 1);
    assert_eq!(
        query(&conn, "SELECT pg_get_triggerdef(oid, true) FROM pg_trigger"),
        [[Value::build_text(
            "CREATE TRIGGER skip_changed BEFORE UPDATE ON t FOR EACH ROW \
             WHEN (old.* IS DISTINCT FROM new.*) EXECUTE FUNCTION skip_row()"
        )]]
    );
}

/// Runs on a database in the MVCC journal mode too.
#[turso_macros::test(mvcc)]
fn a_statement_does_not_count_the_rows_that_a_trigger_skips(db: TempDatabase) {
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE t (a int)",
        "INSERT INTO t VALUES (1), (2)",
        "CREATE FUNCTION keep_new() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
        "CREATE FUNCTION keep_old() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN OLD; END $$",
        "CREATE FUNCTION skip_row() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$",
        // NEW is NULL in a DELETE trigger, so the DELETE skips each row.
        "CREATE TRIGGER t_delete BEFORE DELETE ON t FOR EACH ROW EXECUTE FUNCTION keep_new()",
        "CREATE TRIGGER t_update BEFORE UPDATE ON t FOR EACH ROW EXECUTE FUNCTION skip_row()",
    ] {
        conn.execute(sql).unwrap();
    }
    assert_eq!(row_count(&conn, "UPDATE t SET a = a + 10"), 0);
    assert_eq!(row_count(&conn, "DELETE FROM t"), 0);

    // COPY counts only the rows that it inserts.
    conn.execute("CREATE TABLE c (a int)").unwrap();
    conn.execute(
        "CREATE TRIGGER c_insert BEFORE INSERT ON c FOR EACH ROW EXECUTE FUNCTION skip_row()",
    )
    .unwrap();
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(b"3\n4\n").unwrap();
    let copy = format!("COPY c FROM '{}'", file.path().display());
    assert_eq!(row_count(&conn, &copy), 0);
    conn.execute("DROP TRIGGER c_insert ON c").unwrap();
    assert_eq!(row_count(&conn, &copy), 2);

    // The UPDATE writes the old rows, and counts them.
    conn.execute("DROP TRIGGER t_update ON t").unwrap();
    conn.execute(
        "CREATE TRIGGER t_update BEFORE UPDATE ON t FOR EACH ROW EXECUTE FUNCTION keep_old()",
    )
    .unwrap();
    assert_eq!(row_count(&conn, "UPDATE t SET a = a + 10"), 2);
    assert_eq!(
        query(&conn, "SELECT a FROM t ORDER BY a"),
        [[Value::from_i64(1)], [Value::from_i64(2)]]
    );
}

/// Core keeps the compiled body of a trigger for the statement that fires
/// it. CREATE OR REPLACE FUNCTION keeps the trigger and changes the body
/// of its function, and the next statement that fires the trigger must run
/// the new body.
#[test]
fn a_replaced_trigger_function_changes_the_trigger_on_another_connection() {
    let db = TempDatabase::builder().build();
    let writer = db.connect_postgres();
    let reader = db.connect_postgres();
    for sql in [
        "CREATE TABLE t (a int)",
        "CREATE FUNCTION check_row() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$",
        "CREATE TRIGGER t_check BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION check_row()",
    ] {
        writer.execute(sql).unwrap();
    }
    assert_eq!(row_count(&reader, "INSERT INTO t VALUES (1)"), 0);
    let mut prepared = reader.prepare("INSERT INTO t VALUES (2)").unwrap();

    writer
        .execute(
            "CREATE OR REPLACE FUNCTION check_row() RETURNS trigger LANGUAGE plpgsql \
             AS $$ BEGIN RETURN NEW; END $$",
        )
        .unwrap();

    // A statement that the reader prepared before the change, and a new
    // statement, run the new body.
    prepared.run_ignore_rows().unwrap();
    assert_eq!(row_count(&reader, "INSERT INTO t VALUES (3)"), 1);
    assert_eq!(
        query(&reader, "SELECT a FROM t ORDER BY a"),
        [[Value::from_i64(2)], [Value::from_i64(3)]]
    );
}

/// A BEFORE UPDATE trigger sets a column that SET does not change, and a
/// column that SET changes, from OLD and NEW. The UPDATE changes the indexes
/// of these columns, and checks their UNIQUE constraint. The test is in Rust
/// because it checks the indexes with `PRAGMA integrity_check`, which
/// PostgreSQL does not have.
#[turso_macros::test(mvcc)]
fn an_update_trigger_changes_the_indexes_of_the_columns_that_it_sets(db: TempDatabase) {
    let conn = db.connect_postgres();
    execute_all(
        &conn,
        &[
            "CREATE TABLE t (a int, b int, c text)",
            "CREATE INDEX t_b ON t (b)",
            "CREATE UNIQUE INDEX t_c ON t (c)",
            "INSERT INTO t VALUES (1, 0, 'x'), (2, 0, 'y')",
            "CREATE FUNCTION set_b_and_c() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             NEW.b := NEW.a * 10; NEW.c := OLD.c || NEW.c; RETURN NEW; END $$",
            "CREATE TRIGGER t_set BEFORE UPDATE ON t FOR EACH ROW EXECUTE FUNCTION set_b_and_c()",
            "UPDATE t SET a = a + 1, c = 'z'",
        ],
    );
    assert_eq!(
        rows(&conn, "SELECT a, b, c FROM t ORDER BY a"),
        ["2|20|xz", "3|30|yz"]
    );
    assert_eq!(rows(&conn, "SELECT a FROM t WHERE b = 30"), ["3"]);
    assert_eq!(rows(&conn, "SELECT a FROM t WHERE c = 'xz'"), ["2"]);
    assert_eq!(rows(&conn, "SELECT count(*) FROM t WHERE b = 0"), ["0"]);
    assert_eq!(integrity_check(&conn), ["ok"]);

    conn.execute(
        "CREATE OR REPLACE FUNCTION set_b_and_c() RETURNS trigger LANGUAGE plpgsql \
         AS $$ BEGIN NEW.c := 'same'; RETURN NEW; END $$",
    )
    .unwrap();
    assert_eq!(sqlstate_of(&conn, "UPDATE t SET a = a + 1"), "23505");
    assert_eq!(
        rows(&conn, "SELECT a, b, c FROM t ORDER BY a"),
        ["2|20|xz", "3|30|yz"]
    );
    assert_eq!(integrity_check(&conn), ["ok"]);
}

/// The DO UPDATE of an upsert runs the BEFORE UPDATE triggers. A trigger sets
/// a SET column and a column that SET does not change. The statement changes
/// the index, and checks the constraints of the row that the trigger makes,
/// not of the SET values. The test is in Rust because it checks the index
/// with `PRAGMA integrity_check`, which PostgreSQL does not have.
#[turso_macros::test(mvcc)]
fn an_upsert_runs_the_update_trigger_that_sets_columns(db: TempDatabase) {
    let conn = db.connect_postgres();
    let upsert = "INSERT INTO t VALUES (1, 'z', 5, 0) ON CONFLICT (a) DO UPDATE SET b = 'z'";
    let set = |body: &str| {
        conn.execute(format!(
            "CREATE OR REPLACE FUNCTION set_row() RETURNS trigger LANGUAGE plpgsql \
             AS $$ BEGIN {body} RETURN NEW; END $$"
        ))
        .unwrap();
    };
    execute_all(
        &conn,
        &[
            "CREATE TABLE t (a int PRIMARY KEY, b text, c int NOT NULL, d int CHECK (d >= 0))",
            "CREATE INDEX t_c ON t (c)",
            "INSERT INTO t VALUES (1, 'x', 0, 0)",
            "CREATE FUNCTION set_row() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             NEW.b := NEW.b || '!'; NEW.c := NEW.a * 10; RETURN NEW; END $$",
            "CREATE TRIGGER t_set BEFORE UPDATE ON t FOR EACH ROW EXECUTE FUNCTION set_row()",
            "INSERT INTO t VALUES (1, 'y', 5, 0) ON CONFLICT (a) DO UPDATE SET b = excluded.b",
        ],
    );
    assert_eq!(rows(&conn, "SELECT a, b, c, d FROM t"), ["1|y!|10|0"]);
    assert_eq!(rows(&conn, "SELECT a FROM t WHERE c = 10"), ["1"]);
    assert_eq!(integrity_check(&conn), ["ok"]);

    set("NEW.c := NULL;");
    assert_eq!(sqlstate_of(&conn, upsert), "23502");
    set("NEW.d := -1;");
    assert_eq!(sqlstate_of(&conn, upsert), "23514");
    assert_eq!(rows(&conn, "SELECT a, b, c, d FROM t"), ["1|y!|10|0"]);

    set("NEW.c := 20; NEW.d := 3;");
    conn.execute(
        "INSERT INTO t VALUES (1, 'z', 5, 0) ON CONFLICT (a) DO UPDATE SET c = NULL, d = -1",
    )
    .unwrap();
    assert_eq!(rows(&conn, "SELECT a, b, c, d FROM t"), ["1|y!|20|3"]);
    assert_eq!(rows(&conn, "SELECT a FROM t WHERE c = 20"), ["1"]);
    assert_eq!(integrity_check(&conn), ["ok"]);
}

/// RAISE EXCEPTION gives the DETAIL and the HINT of its options, which the
/// sqltest runner does not compare.
#[test]
fn raise_exception_gives_its_options() {
    let db = TempDatabase::builder().build();
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE t (a int)",
        "CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN \
             RAISE EXCEPTION 'refused %', NEW.a \
                 USING DETAIL = 'a is ' || NEW.a, HINT = 'Insert nothing.'; \
         END $$",
        "CREATE TRIGGER t_refuse BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION refuse()",
    ] {
        conn.execute(sql).unwrap();
    }
    let error = conn.execute("INSERT INTO t VALUES (12)").unwrap_err();
    assert_eq!(error.sqlstate, "P0001");
    assert_eq!(error.message, "refused 12");
    assert_eq!(error.detail.as_deref(), Some("a is 12"));
    assert_eq!(error.hint.as_deref(), Some("Insert nothing."));
}

/// A statement that a RAISE EXCEPTION in a branch of a trigger function fails
/// keeps none of its rows, also the rows before the row that failed, in each
/// journal mode.
#[turso_macros::test(mvcc)]
fn raise_exception_in_a_branch_undoes_the_statement(db: TempDatabase) {
    let conn = db.connect_postgres();
    for sql in [
        "CREATE TABLE t (a int)",
        "CREATE FUNCTION refuse_negative() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN \
             IF NEW.a < 0 THEN \
                 RAISE EXCEPTION 'negative %', NEW.a; \
             END IF; \
             RETURN NEW; \
         END $$",
        "CREATE TRIGGER t_refuse BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION refuse_negative()",
    ] {
        conn.execute(sql).unwrap();
    }
    let error = conn
        .execute("INSERT INTO t VALUES (10), (11), (-12), (13)")
        .unwrap_err();
    assert_eq!(error.sqlstate, "P0001");
    assert_eq!(error.message, "negative -12");
    assert_eq!(
        query(&conn, "SELECT count(*) FROM t"),
        [[Value::from_i64(0)]]
    );
    conn.execute("INSERT INTO t VALUES (10), (11)").unwrap();
    assert_eq!(
        query(&conn, "SELECT count(*) FROM t"),
        [[Value::from_i64(2)]]
    );
}
