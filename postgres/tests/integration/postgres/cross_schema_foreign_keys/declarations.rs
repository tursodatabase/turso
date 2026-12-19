//! A foreign key to a table of a schema that does not exist.

use super::rows;
use crate::common::TempDatabase;

#[turso_macros::test]
fn foreign_key_to_a_table_of_a_missing_schema_fails(db: TempDatabase) {
    // GIVEN: a database without a schema `nope`.
    let conn = db.connect_postgres();

    // WHEN: a table is created with a foreign key to `nope.users`.
    let error = conn
        .execute(
            "CREATE TABLE profiles (id int PRIMARY KEY, user_id int REFERENCES nope.users (id))",
        )
        .unwrap_err();

    // THEN: the statement fails and creates no table.
    assert_eq!(error.sqlstate, "3F000");
    assert_eq!(error.message, r#"schema "nope" does not exist"#);
    assert_eq!(
        rows(
            &conn,
            "SELECT count(*) FROM pg_class WHERE relname = 'profiles'"
        ),
        "0"
    );
}
