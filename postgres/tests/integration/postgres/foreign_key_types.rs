//! Foreign keys between a date column and a timestamp or timestamptz column.
//! PostgreSQL compares a date with a timestamp as the timestamp at midnight
//! of the date, so a date child key finds the parent row at that midnight,
//! and a timestamp child key finds a date parent row only at midnight.
//!
//! A PostgreSQL session of tursopg does not check foreign keys yet. That is
//! gap D-01 in `conformance/pg-sqltests/gaps/errors.sqltest`. Each test here
//! turns the checks on with `connect_with_foreign_keys`.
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
