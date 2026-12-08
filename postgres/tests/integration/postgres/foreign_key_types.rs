//! Foreign keys between key columns of two types that store equal values
//! differently.
//!
//! PostgreSQL compares a date with a timestamp as the timestamp at midnight
//! of the date, so a date child key finds the parent row at that midnight,
//! and a timestamp child key finds a date parent row only at midnight.
//!
//! PostgreSQL compares a char(n) child key with a text or varchar parent key
//! as text: the cast to text removes the spaces at the end of the char(n)
//! value, which tursopg stores. So a char(n) child key finds the parent text
//! without those spaces, and a parent text with a space at the end has no
//! char(n) child row.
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

#[turso_macros::test]
fn char_child_row_finds_its_text_parent_row(db: TempDatabase) {
    // GIVEN: text parent keys, and a char(5) child key that stores the
    // spaces it is padded with.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (k text PRIMARY KEY);
         CREATE TABLE c (k char(5) REFERENCES p (k));
         INSERT INTO p VALUES ('ab'), ('');",
    )
    .unwrap();

    // WHEN: child rows with and without a parent are inserted, and a row is
    // updated to a key without a parent.
    conn.execute("INSERT INTO c VALUES ('ab'), ('')").unwrap();
    let insert_error = conn.execute("INSERT INTO c VALUES ('zz')").unwrap_err();
    let update_error = conn
        .execute("UPDATE c SET k = 'zz' WHERE k = 'ab'")
        .unwrap_err();

    // THEN: the rows with a parent are stored with their spaces, and the
    // others are refused.
    assert_eq!(
        texts(
            &conn,
            "SELECT '[' || k::text || ']' || octet_length(k) FROM c ORDER BY k"
        ),
        ["[]5", "[ab]5"]
    );
    assert_eq!(insert_error.sqlstate, "23503");
    assert_eq!(
        insert_error.detail.as_deref(),
        Some(r#"Key (k)=(zz   ) is not present in table "p"."#)
    );
    assert_eq!(update_error.sqlstate, "23503");
}

#[turso_macros::test]
fn char_child_row_finds_its_varchar_parent_row(db: TempDatabase) {
    // GIVEN: a varchar parent key.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (k varchar(5) PRIMARY KEY);
         CREATE TABLE c (k char(5) REFERENCES p (k));
         INSERT INTO p VALUES ('ab');",
    )
    .unwrap();

    // WHEN: a char(5) child row of that key is inserted.
    conn.execute("INSERT INTO c VALUES ('ab')").unwrap();

    // THEN: the row is stored.
    assert_eq!(texts(&conn, "SELECT k::text FROM c"), ["ab"]);
}

#[turso_macros::test]
fn text_parent_row_that_a_char_child_row_references_is_kept(db: TempDatabase) {
    // GIVEN: a char(5) child row of the text key 'ab', and a text key 'ab '
    // that no char(5) value is equal to.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (k text PRIMARY KEY);
         CREATE TABLE c (k char(5) REFERENCES p (k));
         INSERT INTO p VALUES ('ab'), ('ab ');
         INSERT INTO c VALUES ('ab');",
    )
    .unwrap();

    // WHEN: the parent rows are deleted.
    let error = conn.execute("DELETE FROM p WHERE k = 'ab'").unwrap_err();
    conn.execute("DELETE FROM p WHERE k = 'ab '").unwrap();

    // THEN: the referenced row stays, and the other row goes.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (k)=(ab) is still referenced from table "c"."#)
    );
    assert_eq!(texts(&conn, "SELECT '[' || k || ']' FROM p"), ["[ab]"]);
}

#[turso_macros::test]
fn text_parent_row_that_an_indexed_char_child_key_references_is_kept(db: TempDatabase) {
    // GIVEN: a char(5) child key with an index, which the parent-side check
    // can seek in the order of bpchar, and a child row of the text key 'ab'.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (k text PRIMARY KEY);
         CREATE TABLE c (k char(5) REFERENCES p (k));
         CREATE INDEX c_k ON c (k);
         INSERT INTO p VALUES ('ab'), ('cd');
         INSERT INTO c VALUES ('ab');",
    )
    .unwrap();

    // WHEN: the parent rows are deleted.
    let error = conn.execute("DELETE FROM p WHERE k = 'ab'").unwrap_err();
    conn.execute("DELETE FROM p WHERE k = 'cd'").unwrap();

    // THEN: the referenced row stays, and the other row goes.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(texts(&conn, "SELECT k FROM p"), ["ab"]);
}

#[turso_macros::test]
fn cascade_from_a_text_parent_row_reaches_its_char_child_rows(db: TempDatabase) {
    // GIVEN: char(5) child rows that cascade from their text parent rows, and
    // a text key 'ab ' that no char(5) value is equal to.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (k text PRIMARY KEY);
         CREATE TABLE c (id int PRIMARY KEY,
                         k char(5) REFERENCES p (k) ON DELETE CASCADE ON UPDATE CASCADE);
         INSERT INTO p VALUES ('ab'), ('ab '), ('cd');
         INSERT INTO c VALUES (1, 'ab'), (2, 'cd');",
    )
    .unwrap();

    // WHEN: the key 'ab ' is deleted, a parent key moves to a longer key and
    // to a key that is too long for char(5), and the key 'cd' is deleted.
    conn.execute("DELETE FROM p WHERE k = 'ab '").unwrap();
    conn.execute("UPDATE p SET k = 'xyz' WHERE k = 'ab'")
        .unwrap();
    let error = conn
        .execute("UPDATE p SET k = 'toolong' WHERE k = 'xyz'")
        .unwrap_err();
    conn.execute("DELETE FROM p WHERE k = 'cd'").unwrap();

    // THEN: the child row of the moved key has the new key padded to five
    // characters, the key that is too long is refused, and the child row
    // of the deleted key is gone.
    assert_eq!(error.sqlstate, "22001");
    assert_eq!(
        texts(
            &conn,
            "SELECT id || ' [' || k::text || ']' || octet_length(k) FROM c"
        ),
        ["1 [xyz]5"]
    );
}

#[turso_macros::test]
fn bpchar_child_key_without_a_length_keeps_its_spaces_and_finds_its_parent(db: TempDatabase) {
    // GIVEN: a bpchar child key without a length, which is not padded and
    // keeps the spaces that it is written with.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (k text PRIMARY KEY);
         CREATE TABLE c (k bpchar REFERENCES p (k));
         INSERT INTO p VALUES ('ab'), ('ab ');",
    )
    .unwrap();

    // WHEN: child rows of 'ab' with spaces at the end are inserted, and then
    // the parent keys are deleted.
    conn.execute("INSERT INTO c VALUES ('ab '), ('ab  ')")
        .unwrap();
    conn.execute("DELETE FROM p WHERE k = 'ab '").unwrap();
    let error = conn.execute("DELETE FROM p WHERE k = 'ab'").unwrap_err();

    // THEN: the rows keep their spaces, both reference 'ab', and none
    // references 'ab '.
    assert_eq!(
        texts(&conn, "SELECT octet_length(k) FROM c ORDER BY 1"),
        ["3", "4"]
    );
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(texts(&conn, "SELECT k FROM p"), ["ab"]);
}

#[turso_macros::test]
fn char_column_of_a_composite_key_finds_its_text_parent_column(db: TempDatabase) {
    // GIVEN: a two-column key whose char(5) column comes after an int column,
    // in a child table whose key does not start at its first column.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (id int, k text, PRIMARY KEY (id, k));
         CREATE TABLE c (x int, id int, k char(5),
                         FOREIGN KEY (id, k) REFERENCES p (id, k));
         INSERT INTO p VALUES (1, 'ab'), (1, 'ab '), (2, 'ab ');
         INSERT INTO c VALUES (0, 1, 'ab');",
    )
    .unwrap();

    // WHEN: a child row without a parent is inserted, the referenced parent
    // key is updated, and the parent rows are deleted.
    let insert_error = conn
        .execute("INSERT INTO c VALUES (0, 2, 'ab')")
        .unwrap_err();
    let update_error = conn
        .execute("UPDATE p SET k = 'cd' WHERE id = 1 AND k = 'ab'")
        .unwrap_err();
    conn.execute("DELETE FROM p WHERE k = 'ab '").unwrap();
    let delete_error = conn.execute("DELETE FROM p").unwrap_err();

    // THEN: the child row is refused, the referenced parent row stays as it
    // was, and the other rows go.
    assert_eq!(insert_error.sqlstate, "23503");
    assert_eq!(
        insert_error.detail.as_deref(),
        Some(r#"Key (id, k)=(2, ab   ) is not present in table "p"."#)
    );
    assert_eq!(update_error.sqlstate, "23503");
    assert_eq!(delete_error.sqlstate, "23503");
    assert_eq!(
        texts(&conn, "SELECT id || ' [' || k || ']' FROM p"),
        ["1 [ab]"]
    );
}

#[turso_macros::test]
fn added_foreign_key_from_char_to_text_checks_rows_without_their_spaces(db: TempDatabase) {
    // GIVEN: two char(5) child tables. The row of `c1` has a parent key, and
    // the row of `c2` has a parent key only with a space at the end.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (k text PRIMARY KEY);
         CREATE TABLE c1 (k char(5));
         CREATE TABLE c2 (k char(5));
         INSERT INTO p VALUES ('ab'), ('cd ');
         INSERT INTO c1 VALUES ('ab');
         INSERT INTO c2 VALUES ('cd');",
    )
    .unwrap();

    // WHEN: a foreign key to `p` is added to each table.
    conn.execute("ALTER TABLE c1 ADD FOREIGN KEY (k) REFERENCES p (k)")
        .unwrap();
    let error = conn
        .execute("ALTER TABLE c2 ADD FOREIGN KEY (k) REFERENCES p (k)")
        .unwrap_err();

    // THEN: the key of `c1` is added, and the key of `c2` is refused.
    assert_eq!(error.sqlstate, "23503");
    assert_eq!(
        error.detail.as_deref(),
        Some(r#"Key (k)=(cd   ) is not present in table "p"."#)
    );
}

#[turso_macros::test]
fn char_key_of_a_row_that_references_its_own_text_key(db: TempDatabase) {
    // GIVEN: a table whose char(5) key references its own text key.
    let conn = connect_with_foreign_keys(&db);
    conn.execute("CREATE TABLE t (k text PRIMARY KEY, r char(5) REFERENCES t (k));")
        .unwrap();

    // WHEN: a row that references itself is inserted, and a row whose key
    // has a space at the end references itself.
    conn.execute("INSERT INTO t VALUES ('ab', 'ab')").unwrap();
    let error = conn
        .execute("INSERT INTO t VALUES ('cd ', 'cd')")
        .unwrap_err();

    // THEN: the first row is stored, and the second is refused.
    assert_eq!(texts(&conn, "SELECT k FROM t"), ["ab"]);
    assert_eq!(error.sqlstate, "23503");
}

#[turso_macros::test]
fn delete_cascade_from_a_char_parent_row_reaches_its_text_child_rows(db: TempDatabase) {
    // GIVEN: text child rows of the char(5) key 'ab', one with a space at
    // the end, which PostgreSQL compares as a bpchar.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (k char(5) PRIMARY KEY);
         CREATE TABLE c (id int PRIMARY KEY, k text REFERENCES p (k) ON DELETE CASCADE);
         INSERT INTO p VALUES ('ab'), ('cd');
         INSERT INTO c VALUES (1, 'ab'), (2, 'ab '), (3, 'cd');",
    )
    .unwrap();

    // WHEN: the parent row 'ab' is deleted.
    conn.execute("DELETE FROM p WHERE k = 'ab'").unwrap();

    // THEN: both of its child rows are gone.
    assert_eq!(texts(&conn, "SELECT id FROM c"), ["3"]);
}

#[turso_macros::test]
fn set_null_from_a_char_parent_row_reaches_its_varchar_child_rows(db: TempDatabase) {
    // GIVEN: varchar(5) child rows of the char(5) key 'ab'.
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
fn update_cascade_from_a_char_parent_row_gives_its_text_child_rows_the_new_text(db: TempDatabase) {
    // GIVEN: text child rows of the char(5) key 'ab'.
    let conn = connect_with_foreign_keys(&db);
    conn.execute(
        "CREATE TABLE p (k char(5) PRIMARY KEY);
         CREATE TABLE c (id int PRIMARY KEY, k text REFERENCES p (k) ON UPDATE CASCADE);
         INSERT INTO p VALUES ('ab'), ('cd');
         INSERT INTO c VALUES (1, 'ab'), (2, 'ab '), (3, 'cd');",
    )
    .unwrap();

    // WHEN: the parent key 'ab' moves to 'xy'.
    conn.execute("UPDATE p SET k = 'xy' WHERE k = 'ab'")
        .unwrap();

    // THEN: both child rows get 'xy' without the spaces of the char(5)
    // value, as the cast of a bpchar to text removes them.
    assert_eq!(
        texts(
            &conn,
            "SELECT id || ' [' || k || ']' || octet_length(k) FROM c ORDER BY id"
        ),
        ["1 [xy]2", "2 [xy]2", "3 [cd]2"]
    );
}

#[turso_macros::test]
fn delete_cascade_from_a_char_parent_row_keeps_a_longer_text_child_row(db: TempDatabase) {
    // GIVEN: a char(5) parent key 'abcde', its text child row, and a text
    // child row 'abcdefg' that references no parent row. The rows are
    // inserted before the checks are on.
    let conn = db.connect_postgres();
    conn.inner().set_foreign_keys_enabled(false);
    conn.execute(
        "CREATE TABLE p (k char(5) PRIMARY KEY);
         CREATE TABLE c (id int PRIMARY KEY, k text REFERENCES p (k) ON DELETE CASCADE);
         INSERT INTO p VALUES ('abcde');
         INSERT INTO c VALUES (1, 'abcde'), (2, 'abcdefg');",
    )
    .unwrap();
    conn.inner().set_foreign_keys_enabled(true);

    // WHEN: the parent row is deleted.
    conn.execute("DELETE FROM p WHERE k = 'abcde'").unwrap();

    // THEN: only the child row of 'abcde' is gone, as in PostgreSQL, which
    // compares 'abcdefg'::bpchar and does not cut it to five characters.
    assert_eq!(texts(&conn, "SELECT id FROM c"), ["2"]);
}
