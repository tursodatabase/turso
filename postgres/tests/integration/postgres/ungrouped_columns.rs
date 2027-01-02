//! Checks the DETAIL of the error for an ungrouped column, which a .sqltest file cannot do. The
//! other tests are in `conformance/pg-sqltests/ungrouped-columns.sqltest`.

use crate::common::TempDatabase;

/// PostgreSQL adds a DETAIL if a direct argument reads the column. It adds none if a subquery in
/// the argument reads it, as in `percentile_cont((SELECT u.b / 10.0))`.
#[turso_macros::test]
fn ungrouped_direct_argument_has_a_detail(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE u (a int, b int)").unwrap();
    let detail = "Direct arguments of an ordered-set aggregate must use only grouped columns.";
    for (sql, expected) in [
        (
            "SELECT percentile_cont(b / 10.0) WITHIN GROUP (ORDER BY a) FROM u",
            Some(detail),
        ),
        (
            "SELECT percentile_cont((SELECT u.b / 10.0)) WITHIN GROUP (ORDER BY a) FROM u",
            None,
        ),
        ("SELECT b, count(*) FROM u", None),
    ] {
        let error = conn.execute(sql).unwrap_err();
        assert_eq!(error.sqlstate, "42803", "{sql}");
        assert_eq!(error.detail.as_deref(), expected, "{sql}");
    }
}
