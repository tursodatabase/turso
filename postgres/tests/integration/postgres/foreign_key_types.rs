//! Foreign keys whose key columns have PostgreSQL types.
//!
//! PostgreSQL compares a date with a timestamp as the timestamp at midnight
//! of the date, so a date child key finds the parent row at that midnight,
//! and a timestamp child key finds a date parent row only at midnight.
//!
//! An ON DELETE or ON UPDATE action gets the parent key as parameters. Each
//! parameter has the type of its key value, so that the action reads a
//! stored date, time, timestamp or float8 key as a value of its type.
//!
//! A PostgreSQL session of tursopg does not check foreign keys yet. That is
//! gap D-01 in `conformance/pg-sqltests/gaps/errors.sqltest`. Each test here
//! turns the checks on with `connect_with_foreign_keys`, and turns them off
//! with `connect_without_foreign_keys` to insert child rows without parents.
//!
//! Run the tests with
//! `cargo test -p turso_pg_tests --test integration_tests foreign_key_types::`.

use crate::common::TempDatabase;
use turso_pg::Connection;

/// A connection that checks foreign keys. Remove the call that turns the
/// checks on when the PostgreSQL frontend checks foreign keys by default.
fn connect_with_foreign_keys(db: &TempDatabase) -> Connection {
    let conn = db.connect_postgres();
    conn.inner().set_foreign_keys_enabled(true);
    conn
}

/// A connection that does not check foreign keys, which can insert a child
/// row whose parent row does not exist.
fn connect_without_foreign_keys(db: &TempDatabase) -> Connection {
    let conn = db.connect_postgres();
    conn.inner().set_foreign_keys_enabled(false);
    conn
}

/// The first column of each row of `sql`, as stored. Select `x::text` to see
/// a date or a timestamp as text.
fn texts(conn: &Connection, sql: &str) -> Vec<String> {
    conn.prepare(sql)
        .unwrap()
        .run_collect_rows()
        .unwrap()
        .into_iter()
        .map(|row| row[0].to_string())
        .collect()
}

#[turso_macros::test]
fn date_child_row_finds_its_timestamp_parent_row(db: TempDatabase) {
    // GIVEN: a timestamp parent key at midnight of 2024-01-01.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (ts timestamp PRIMARY KEY);
         CREATE TABLE c (d date REFERENCES p (ts));
         INSERT INTO p VALUES ('2024-01-01 00:00:00');",
    )
    .unwrap();

    // WHEN: a child row of that date is inserted.
    conn.execute("INSERT INTO c VALUES ('2024-01-01')").unwrap();

    // THEN: the row is stored.
    assert_eq!(texts(&conn, "SELECT d::text FROM c"), ["2024-01-01"]);
}

#[turso_macros::test]
fn date_child_row_without_a_parent_at_its_midnight_is_refused(db: TempDatabase) {
    // GIVEN: a timestamp parent key at noon of 2024-01-02.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (ts timestamp PRIMARY KEY);
         CREATE TABLE c (d date REFERENCES p (ts));
         INSERT INTO p VALUES ('2024-01-01 00:00:00'), ('2024-01-02 12:00:00');",
    )
    .unwrap();

    // WHEN: a child row of 2024-01-02 is inserted, and a row is updated to it.
    let insert_error = conn
        .execute("INSERT INTO c VALUES ('2024-01-02')")
        .unwrap_err();
    conn.execute("INSERT INTO c VALUES ('2024-01-01')").unwrap();
    let update_error = conn.execute("UPDATE c SET d = '2024-01-02'").unwrap_err();

    // THEN: both fail, because no parent key is at midnight of that day.
    assert_eq!(insert_error.sqlstate, "23503");
    assert_eq!(
        insert_error.detail.as_deref(),
        Some(r#"Key (d)=(2024-01-02) is not present in table "p"."#)
    );
    assert_eq!(update_error.sqlstate, "23503");
    assert_eq!(texts(&conn, "SELECT d::text FROM c"), ["2024-01-01"]);
}

#[turso_macros::test]
fn update_that_moves_one_date_key_away_and_another_onto_a_parent_is_refused(db: TempDatabase) {
    // GIVEN: two date child rows of the timestamp parent key at 2024-01-01.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (ts timestamp PRIMARY KEY);
         CREATE TABLE c (id int PRIMARY KEY, d date REFERENCES p (ts));
         INSERT INTO p VALUES ('2024-01-01 00:00:00'), ('2024-01-05 00:00:00');
         INSERT INTO c VALUES (1, '2024-01-01'), (2, '2024-01-01');",
    )
    .unwrap();

    // WHEN: one UPDATE moves row 1 to a day without a parent and row 2 to a
    // day with a parent. The statement counts the violation of row 1, and
    // row 2 must not take that count back: its old key had a parent.
    let error = conn
        .execute(
            "UPDATE c SET d = CASE id WHEN 1 THEN '2024-01-09'::date ELSE '2024-01-05'::date END",
        )
        .unwrap_err();

    // THEN: the update fails and changes no row.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        texts(&conn, "SELECT id || ' ' || d::text FROM c ORDER BY id"),
        ["1 2024-01-01", "2 2024-01-01"]
    );
}

#[turso_macros::test]
fn timestamp_parent_row_that_a_date_child_row_references_is_kept(db: TempDatabase) {
    // GIVEN: a date child row of the timestamp parent key at its midnight.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (ts timestamp PRIMARY KEY);
         CREATE TABLE c (d date REFERENCES p (ts));
         INSERT INTO p VALUES ('2024-01-01 00:00:00'), ('2024-01-02 00:00:00');
         INSERT INTO c VALUES ('2024-01-01');",
    )
    .unwrap();

    // WHEN: the parent rows are deleted.
    let error = conn.execute("DELETE FROM p").unwrap_err();
    conn.execute("DELETE FROM p WHERE ts = '2024-01-02 00:00:00'")
        .unwrap();

    // THEN: the referenced row stays, and the other row goes.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (ts)=(2024-01-01 00:00:00) is still referenced from table "c"."#)
    );
    assert_eq!(
        texts(&conn, "SELECT ts::text FROM p"),
        ["2024-01-01 00:00:00"]
    );
}

#[turso_macros::test]
fn cascade_from_a_timestamp_parent_row_reaches_its_date_child_rows(db: TempDatabase) {
    // GIVEN: date child rows that cascade from their timestamp parent rows.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (ts timestamp PRIMARY KEY);
         CREATE TABLE c (id int PRIMARY KEY,
                         d date REFERENCES p (ts) ON DELETE CASCADE ON UPDATE CASCADE);
         INSERT INTO p VALUES ('2024-01-01 00:00:00'), ('2024-01-02 00:00:00');
         INSERT INTO c VALUES (1, '2024-01-01'), (2, '2024-01-02');",
    )
    .unwrap();

    // WHEN: one parent key moves to another midnight, and the other parent
    // row is deleted.
    conn.execute("UPDATE p SET ts = '2024-01-05 00:00:00' WHERE ts = '2024-01-01 00:00:00'")
        .unwrap();
    conn.execute("DELETE FROM p WHERE ts = '2024-01-02 00:00:00'")
        .unwrap();

    // THEN: the child row of the moved key has the new date, and the child
    // row of the deleted key is gone.
    assert_eq!(
        texts(&conn, "SELECT id || ' ' || d FROM c ORDER BY id"),
        ["1 2024-01-05"]
    );
}

#[turso_macros::test]
fn cascade_of_a_timestamp_key_to_a_time_after_midnight_is_refused(db: TempDatabase) {
    // GIVEN: a date child row that cascades from its timestamp parent row.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (ts timestamp PRIMARY KEY);
         CREATE TABLE c (d date REFERENCES p (ts) ON UPDATE CASCADE);
         INSERT INTO p VALUES ('2024-01-01 00:00:00');
         INSERT INTO c VALUES ('2024-01-01');",
    )
    .unwrap();

    // WHEN: the parent key moves to 06:00 of another day.
    let error = conn
        .execute("UPDATE p SET ts = '2024-01-04 06:00:00'")
        .unwrap_err();

    // THEN: the update fails, as in PostgreSQL: the child row gets the date
    // 2024-01-04, which is not at a parent key.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(texts(&conn, "SELECT d::text FROM c"), ["2024-01-01"]);
}

#[turso_macros::test]
fn cascade_from_a_date_parent_after_the_last_timestamp_finds_no_child_row(db: TempDatabase) {
    // GIVEN: a date parent key past the last timestamp, and a timestamp child
    // row of another parent key that cascades on delete.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (d date PRIMARY KEY);
         CREATE TABLE c (ts timestamp REFERENCES p (d) ON DELETE CASCADE);
         INSERT INTO p VALUES ('2024-01-01'), ('300000-01-01');
         INSERT INTO c VALUES ('2024-01-01 00:00:00');",
    )
    .unwrap();

    // WHEN: the parent row past the last timestamp is deleted.
    conn.execute("DELETE FROM p WHERE d = '300000-01-01'")
        .unwrap();

    // THEN: no timestamp is equal to that date, so the cascade deletes no
    // child row and does not fail, as in PostgreSQL.
    assert_eq!(texts(&conn, "SELECT d::text FROM p"), ["2024-01-01"]);
    assert_eq!(
        texts(&conn, "SELECT ts::text FROM c"),
        ["2024-01-01 00:00:00"]
    );
}

#[turso_macros::test]
fn timestamp_child_row_finds_a_date_parent_row_only_at_midnight(db: TempDatabase) {
    // GIVEN: a date parent key and a timestamptz child key.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (d date PRIMARY KEY);
         CREATE TABLE c (ts timestamptz REFERENCES p (d));
         INSERT INTO p VALUES ('2024-01-01');",
    )
    .unwrap();

    // WHEN: child rows at midnight and at one minute after are inserted.
    conn.execute("INSERT INTO c VALUES ('2024-01-01 00:00:00+00')")
        .unwrap();
    let error = conn
        .execute("INSERT INTO c VALUES ('2024-01-01 00:01:00+00')")
        .unwrap_err();
    let delete_error = conn.execute("DELETE FROM p").unwrap_err();

    // THEN: only the row at midnight is stored, and it keeps its parent.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(delete_error.sqlstate, "23503");
    assert_eq!(
        texts(&conn, "SELECT ts::text FROM c"),
        ["2024-01-01 00:00:00+00"]
    );
}

#[turso_macros::test]
fn date_key_of_a_row_that_references_its_own_timestamp_key(db: TempDatabase) {
    // GIVEN: a table whose date column references its own timestamp key.
    let conn = connect_with_foreign_keys(&db);
    conn.execute("CREATE TABLE s (ts timestamp PRIMARY KEY, d date REFERENCES s (ts))")
        .unwrap();

    // WHEN: a row that references itself is inserted, and its key changes,
    // first alone and then with the reference. Then a row is inserted whose
    // date (2024-01-01, 8766 days) and timestamp (8766 microseconds after
    // 2000-01-01) have the same stored number but are not equal.
    conn.execute("INSERT INTO s VALUES ('2024-01-01 00:00:00', '2024-01-01')")
        .unwrap();
    let update_error = conn
        .execute("UPDATE s SET ts = '2024-01-02 00:00:00'")
        .unwrap_err();
    conn.execute("UPDATE s SET ts = '2024-01-02 00:00:00', d = '2024-01-02'")
        .unwrap();
    let insert_error = conn
        .execute("INSERT INTO s VALUES ('2000-01-01 00:00:00.008766', '2024-01-01')")
        .unwrap_err();

    // THEN: the key cannot change while the row still references it, the
    // row that follows its key is stored, and the last row is refused.
    assert_eq!(update_error.sqlstate, "23503");
    assert_eq!(insert_error.sqlstate, "23503");
    assert_eq!(
        insert_error.detail.as_deref(),
        Some(r#"Key (d)=(2024-01-01) is not present in table "s"."#)
    );
    assert_eq!(
        texts(&conn, "SELECT ts::text || ' ' || d::text FROM s"),
        ["2024-01-02 00:00:00 2024-01-02"]
    );
}

#[turso_macros::test]
fn timestamp_assigned_to_a_date_domain_key_finds_the_parent_of_its_date(db: TempDatabase) {
    // GIVEN: a child key of a domain over date that references a timestamp.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE DOMAIN dd AS date;
         CREATE TABLE p (ts timestamp PRIMARY KEY);
         CREATE TABLE c (d dd REFERENCES p (ts));
         INSERT INTO p VALUES ('2024-01-01 00:00:00');",
    )
    .unwrap();

    // WHEN: timestamps are inserted into the child key.
    conn.execute("INSERT INTO c VALUES ('2024-01-01'::timestamp)")
        .unwrap();
    let error = conn
        .execute("INSERT INTO c VALUES ('2024-01-02'::timestamp)")
        .unwrap_err();

    // THEN: as in PostgreSQL, the domain stores the date of the timestamp,
    // which finds the parent row at its midnight, or fails without one.
    assert_eq!(texts(&conn, "SELECT d::text FROM c"), ["2024-01-01"]);
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (d)=(2024-01-02) is not present in table "p"."#)
    );
}

#[turso_macros::test]
fn added_foreign_key_from_date_to_timestamp_checks_rows_at_midnight(db: TempDatabase) {
    // GIVEN: two date child tables. The row of `c1` has a parent key at its
    // midnight, and the row of `c2` has a parent key only at noon of its day.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (ts timestamp PRIMARY KEY);
         CREATE TABLE c1 (d date);
         CREATE TABLE c2 (d date);
         INSERT INTO p VALUES ('2024-01-01 00:00:00'), ('2024-01-02 12:00:00');
         INSERT INTO c1 VALUES ('2024-01-01');
         INSERT INTO c2 VALUES ('2024-01-02');",
    )
    .unwrap();

    // WHEN: a foreign key to `p` is added to each table.
    conn.execute("ALTER TABLE c1 ADD FOREIGN KEY (d) REFERENCES p (ts)")
        .unwrap();
    let error = conn
        .execute("ALTER TABLE c2 ADD FOREIGN KEY (d) REFERENCES p (ts)")
        .unwrap_err();

    // THEN: the key of `c1` is added, and the key of `c2` is refused.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (d)=(2024-01-02) is not present in table "p"."#)
    );
}

#[turso_macros::test]
fn cascades_reach_child_rows_of_date_time_and_timestamp_keys(db: TempDatabase) {
    let conn = connect_with_foreign_keys(&db);
    for (ty, old, new) in [
        ("date", "2024-01-01", "2024-02-02"),
        ("time", "10:00:00", "11:00:00"),
        ("timestamp", "2024-01-01 10:00:00", "2024-02-02 11:00:00"),
        (
            "timestamptz",
            "2024-01-01 10:00:00+00",
            "2024-02-02 11:00:00+00",
        ),
    ] {
        // GIVEN: a child row of a parent key of the type, which tursopg
        // stores as a number.
        conn.execute(format!(
            "CREATE TABLE p_{ty} (k {ty} PRIMARY KEY);
             CREATE TABLE c_{ty} (k {ty} REFERENCES p_{ty} ON UPDATE CASCADE ON DELETE CASCADE);
             INSERT INTO p_{ty} VALUES ('{old}');
             INSERT INTO c_{ty} VALUES ('{old}');"
        ))
        .unwrap();

        // WHEN: the parent key is updated, and then deleted.
        conn.execute(format!("UPDATE p_{ty} SET k = '{new}'"))
            .unwrap();
        let after_update = texts(&conn, &format!("SELECT k::text FROM c_{ty}"));
        conn.execute(format!("DELETE FROM p_{ty}")).unwrap();

        // THEN: the update moves the child key, and the delete removes the
        // child row, as in PostgreSQL.
        assert_eq!(after_update, [new], "{ty}");
        assert!(
            texts(&conn, &format!("SELECT k FROM c_{ty}")).is_empty(),
            "{ty}"
        );
    }
}

#[turso_macros::test]
fn set_null_and_set_default_reach_child_rows_of_timestamptz_and_date_keys(db: TempDatabase) {
    // GIVEN: a timestamptz key with ON DELETE SET NULL, and a date key with
    // ON DELETE SET DEFAULT, each with one child row.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p1 (k timestamptz PRIMARY KEY);
         CREATE TABLE c1 (k timestamptz REFERENCES p1 ON DELETE SET NULL);
         INSERT INTO p1 VALUES ('2024-01-01 10:00:00+00');
         INSERT INTO c1 VALUES ('2024-01-01 10:00:00+00');
         CREATE TABLE p2 (k date PRIMARY KEY);
         CREATE TABLE c2 (k date DEFAULT '2000-01-01' REFERENCES p2 ON DELETE SET DEFAULT);
         INSERT INTO p2 VALUES ('2000-01-01'), ('2024-01-01');
         INSERT INTO c2 VALUES ('2024-01-01');",
    )
    .unwrap();

    // WHEN: the referenced parent rows are deleted.
    conn.execute("DELETE FROM p1").unwrap();
    conn.execute("DELETE FROM p2 WHERE k = '2024-01-01'")
        .unwrap();

    // THEN: the child keys become NULL and the default.
    assert_eq!(
        texts(&conn, "SELECT coalesce(k::text, 'NULL') FROM c1"),
        ["NULL"]
    );
    assert_eq!(texts(&conn, "SELECT k::text FROM c2"), ["2000-01-01"]);
}

#[turso_macros::test]
fn actions_from_a_numeric_parent_key_reach_int_and_bigint_child_rows(db: TempDatabase) {
    // GIVEN: int and bigint child keys of numeric parent keys. They compare
    // in the order of numeric, which is not a collation that SQL can name.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p1 (k numeric PRIMARY KEY);
         CREATE TABLE c1 (k int REFERENCES p1 ON UPDATE CASCADE);
         INSERT INTO p1 VALUES (1);
         INSERT INTO c1 VALUES (1);
         CREATE TABLE p2 (k numeric PRIMARY KEY);
         CREATE TABLE c2 (k int REFERENCES p2 ON DELETE SET NULL);
         INSERT INTO p2 VALUES (1);
         INSERT INTO c2 VALUES (1);
         CREATE TABLE p3 (k numeric PRIMARY KEY);
         CREATE TABLE c3 (k bigint REFERENCES p3 ON DELETE CASCADE);
         INSERT INTO p3 VALUES (5), (6);
         INSERT INTO c3 VALUES (5), (6);",
    )
    .unwrap();

    // WHEN: the actions run, and a cascade moves an int key to 2.5.
    conn.execute("UPDATE p1 SET k = 2").unwrap();
    conn.execute("DELETE FROM p2").unwrap();
    conn.execute("DELETE FROM p3 WHERE k = 5").unwrap();
    let error = conn.execute("UPDATE p1 SET k = 2.5").unwrap_err();

    // THEN: each action changes its child rows. The assignment to int rounds
    // 2.5 to 3, which no parent key has, so that cascade fails.
    assert_eq!(texts(&conn, "SELECT k FROM c1"), ["2"]);
    assert_eq!(
        texts(&conn, "SELECT coalesce(k::text, 'NULL') FROM c2"),
        ["NULL"]
    );
    assert_eq!(texts(&conn, "SELECT k FROM c3"), ["6"]);
    assert_eq!(error.sqlstate, "23503");
}

#[turso_macros::test]
fn set_null_from_a_char_parent_row_reaches_its_varchar_child_rows(db: TempDatabase) {
    // GIVEN: varchar(5) child rows of the char(5) key 'ab'. They compare in
    // the order of bpchar, which is not a collation that SQL can name.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (k char(5) PRIMARY KEY);
         CREATE TABLE c (id int PRIMARY KEY, k varchar(5) REFERENCES p (k) ON DELETE SET NULL);
         INSERT INTO p VALUES ('ab'), ('cd');
         INSERT INTO c VALUES (1, 'ab'), (2, 'ab  '), (3, 'cd');",
    )
    .unwrap();

    // WHEN: the parent row 'ab' is deleted.
    conn.execute("DELETE FROM p WHERE k = 'ab'").unwrap();

    // THEN: both of its child rows lose their key.
    assert_eq!(
        texts(
            &conn,
            "SELECT id || ' ' || coalesce(k, 'NULL') FROM c ORDER BY id"
        ),
        ["1 NULL", "2 NULL", "3 cd"]
    );
}

#[turso_macros::test]
fn cascade_from_a_float8_parent_key_assigns_the_new_key_to_an_int_child_key(db: TempDatabase) {
    // GIVEN: an int child key of a float8 parent key.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (k float8 PRIMARY KEY);
         CREATE TABLE c (k int REFERENCES p ON UPDATE CASCADE);
         INSERT INTO p VALUES (1);
         INSERT INTO c VALUES (1);",
    )
    .unwrap();

    // WHEN: the parent key is updated.
    conn.execute("UPDATE p SET k = 2").unwrap();

    // THEN: the new float8 key goes to the int column with the cast of an
    // assignment, and not as text that the input function of int reads.
    assert_eq!(texts(&conn, "SELECT k FROM c"), ["2"]);
}

#[turso_macros::test]
fn actions_on_a_key_with_a_converted_and_an_unconverted_column(db: TempDatabase) {
    // GIVEN: a key (d, d2) whose column d is a date child of a date parent,
    // and whose column d2 is a date child of a timestamp parent.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (d date, ts timestamp, PRIMARY KEY (d, ts));
         CREATE TABLE c (d date, d2 date,
             FOREIGN KEY (d, d2) REFERENCES p (d, ts) ON DELETE CASCADE ON UPDATE CASCADE);
         INSERT INTO p VALUES ('2024-01-01', '2024-01-01 00:00'), ('2024-03-03', '2024-03-03 00:00');
         INSERT INTO c VALUES ('2024-01-01', '2024-01-01'), ('2024-03-03', '2024-03-03');",
    )
    .unwrap();

    // WHEN: one parent key is updated, and the other parent row is deleted.
    conn.execute("UPDATE p SET d = '2024-02-02', ts = '2024-02-02 00:00' WHERE d = '2024-01-01'")
        .unwrap();
    conn.execute("DELETE FROM p WHERE d = '2024-03-03'")
        .unwrap();

    // THEN: the action gets the OLD value of d with the parent type and the
    // OLD value of d2 with the child type, and finds both child rows.
    assert_eq!(
        texts(&conn, "SELECT d::text || '|' || d2::text FROM c"),
        ["2024-02-02|2024-02-02"]
    );
}

#[turso_macros::test]
fn date_child_row_finds_a_timestamptz_parent_row_only_at_midnight(db: TempDatabase) {
    // GIVEN: timestamptz parent keys at midnight and at noon, and a date
    // child key that cascades from them.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (ts timestamptz PRIMARY KEY);
         CREATE TABLE c (d date REFERENCES p (ts) ON DELETE CASCADE);
         INSERT INTO p VALUES ('2024-01-01 00:00:00+00'), ('2024-01-02 12:00:00+00');",
    )
    .unwrap();

    // WHEN: a child row of each date is inserted, and the midnight key is
    // deleted.
    conn.execute("INSERT INTO c VALUES ('2024-01-01')").unwrap();
    let error = conn
        .execute("INSERT INTO c VALUES ('2024-01-02')")
        .unwrap_err();
    conn.execute("DELETE FROM p WHERE ts = '2024-01-01 00:00:00+00'")
        .unwrap();

    // THEN: only the date of the midnight key finds a parent, and its row
    // goes with the parent.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(texts(&conn, "SELECT count(*) FROM c"), ["0"]);
}

#[turso_macros::test]
fn indexed_date_child_key_finds_its_timestamp_parent_rows(db: TempDatabase) {
    // GIVEN: indexes on date child keys of timestamp parent keys, one key
    // without an action and one with ON DELETE CASCADE. The parent-side
    // searches convert the parent key to a date and seek the indexes.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p1 (ts timestamp PRIMARY KEY);
         CREATE TABLE c1 (d date REFERENCES p1 (ts));
         CREATE INDEX c1_d ON c1 (d);
         INSERT INTO p1 VALUES ('2024-01-01 00:00:00');
         INSERT INTO c1 VALUES ('2024-01-01');
         CREATE TABLE p2 (ts timestamp PRIMARY KEY);
         CREATE TABLE c2 (d date REFERENCES p2 (ts) ON DELETE CASCADE);
         CREATE INDEX c2_d ON c2 (d);
         INSERT INTO p2 VALUES ('2024-01-01 00:00:00'), ('2024-01-02 00:00:00');
         INSERT INTO c2 VALUES ('2024-01-01'), ('2024-01-02');",
    )
    .unwrap();

    // WHEN: the parent rows are deleted.
    let error = conn.execute("DELETE FROM p1").unwrap_err();
    conn.execute("DELETE FROM p2 WHERE ts = '2024-01-01 00:00:00'")
        .unwrap();

    // THEN: the referenced parent row stays, and the cascade deletes only the
    // child row of the deleted key.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(texts(&conn, "SELECT count(*) FROM p1"), ["1"]);
    assert_eq!(texts(&conn, "SELECT d::text FROM c2"), ["2024-01-02"]);
}

#[turso_macros::test]
fn set_null_reaches_the_date_child_rows_of_a_timestamp_parent_row(db: TempDatabase) {
    // GIVEN: a date child row of a timestamp parent key with ON DELETE SET
    // NULL.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (ts timestamp PRIMARY KEY);
         CREATE TABLE c (id int, d date REFERENCES p (ts) ON DELETE SET NULL);
         INSERT INTO p VALUES ('2024-01-01 00:00:00');
         INSERT INTO c VALUES (1, '2024-01-01');",
    )
    .unwrap();

    // WHEN: the parent row is deleted.
    conn.execute("DELETE FROM p").unwrap();

    // THEN: the child key is NULL.
    assert_eq!(
        texts(
            &conn,
            "SELECT id || ':' || coalesce(d::text, 'NULL') FROM c"
        ),
        ["1:NULL"]
    );
}

#[turso_macros::test]
fn parent_row_with_a_null_key_of_a_converted_key_reaches_no_child_row(db: TempDatabase) {
    // GIVEN: a parent row whose nullable unique timestamp key is NULL, and a
    // date child row whose key is NULL.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (id int PRIMARY KEY, ts timestamp UNIQUE);
         CREATE TABLE c (id int, d date REFERENCES p (ts) ON DELETE CASCADE);
         INSERT INTO p VALUES (1, NULL);
         INSERT INTO c VALUES (1, NULL);",
    )
    .unwrap();

    // WHEN: the parent row is deleted.
    conn.execute("DELETE FROM p").unwrap();

    // THEN: the cascade finds no child row, because a NULL key matches no row.
    assert_eq!(texts(&conn, "SELECT id FROM c"), ["1"]);
}

#[turso_macros::test]
fn timestamp_parent_row_after_midnight_has_no_date_child_rows(db: TempDatabase) {
    // GIVEN: timestamp parent keys at noon, and date child rows of their
    // dates, which no parent key is equal to. The child rows are inserted
    // while the checks are off.
    let setup = connect_without_foreign_keys(&db);
    setup
        .execute(
            "CREATE TABLE p1 (ts timestamp PRIMARY KEY);
             CREATE TABLE c1 (d date REFERENCES p1 (ts));
             INSERT INTO p1 VALUES ('2024-01-02 12:00:00');
             INSERT INTO c1 VALUES ('2024-01-02');
             CREATE TABLE p2 (ts timestamp PRIMARY KEY);
             CREATE TABLE c2 (d date REFERENCES p2 (ts) ON DELETE CASCADE);
             INSERT INTO p2 VALUES ('2024-01-02 12:00:00');
             INSERT INTO c2 VALUES ('2024-01-02');",
        )
        .unwrap();
    let conn = connect_with_foreign_keys(&db);

    // WHEN: the parent rows are deleted.
    conn.execute("DELETE FROM p1").unwrap();
    conn.execute("DELETE FROM p2").unwrap();

    // THEN: as in PostgreSQL, no child row references a parent key after
    // midnight: the delete without an action succeeds, and the cascade keeps
    // the child row.
    assert_eq!(texts(&conn, "SELECT count(*) FROM p1"), ["0"]);
    assert_eq!(texts(&conn, "SELECT d::text FROM c2"), ["2024-01-02"]);
}
