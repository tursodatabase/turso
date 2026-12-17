use crate::{Connection, DatabaseOpts, OpenFlags, TypingMode};

fn open() -> Connection {
    let (_, db) = crate::open_database_with_typing(
        ":memory:",
        None,
        OpenFlags::default(),
        DatabaseOpts::new(),
        TypingMode::Strict,
    )
    .unwrap();
    Connection::connect(&db).unwrap()
}

type Signature = Result<(Vec<u32>, Vec<u32>), String>;

fn analyze(conn: &Connection, sql: &str) -> Signature {
    let (columns, slots) = conn.analyze(sql).map_err(|e| e.sqlstate.to_owned())?;
    // OID zero is InvalidOid. Keep unknown positions in the signature so
    // neither a missing type nor a missing parameter can compare equal.
    Ok((
        columns
            .into_iter()
            .map(|ty| ty.map_or(0, |t| t.id.0))
            .collect(),
        vec![0; slots],
    ))
}

#[test]
fn bound_signatures() {
    let conn = open();
    conn.execute("CREATE TABLE ty(i integer, b bigint)")
        .unwrap();
    for sql in [
        "SELECT i,b FROM ty",
        "INSERT INTO ty VALUES (1,2) RETURNING i,b",
        "UPDATE ty SET i=1 RETURNING i,b",
        "DELETE FROM ty RETURNING i,b",
    ] {
        assert_eq!(analyze(&conn, sql), Ok((vec![23, 20], vec![])), "{sql}");
    }
    assert_eq!(analyze(&conn, "SELECT 1+2"), Ok((vec![23], vec![])));
    assert_eq!(
        analyze(&conn, "SELECT i FROM nosuchtable"),
        Err("42P01".into())
    );
}
