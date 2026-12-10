//! A fixed statement list through the PostgreSQL mode's engines and checks.
//!
//! Skips when `PG_DSN` is unset. Run it with:
//!
//!   postgres/conformance/with-postgres.sh \
//!       cargo test -p differential-fuzzer pg_scripted_smoke -- --nocapture

use differential_fuzzer::GeneratedStatement;
use differential_fuzzer::pg::{History, Outcome, PgSession, TxState, Verdict};
use sql_gen::{AvoidedGaps, FkAction};

/// How the fuzzer treats a statement after it runs.
#[derive(Clone, Copy)]
enum Kind {
    Ddl,
    Write,
    Read,
    /// ROLLBACK, ROLLBACK TO and COMMIT, which can undo changes.
    Undo,
    Other,
}

/// What PostgreSQL must report for a statement.
enum Expect {
    Ok(TxState),
    Error(&'static str, TxState),
}

fn statement(sql: &str, kind: Kind) -> GeneratedStatement {
    let (is_ddl, mutates_data) = match kind {
        Kind::Ddl | Kind::Undo => (true, true),
        Kind::Write => (false, true),
        Kind::Read | Kind::Other => (false, false),
    };
    GeneratedStatement {
        sql: sql.to_string(),
        is_ddl,
        mutates_data,
        has_unordered_limit: false,
        unordered_limit_reason: None,
        check_unnesting_invariant: false,
        written_table: None,
    }
}

const SCRIPT: &[(&str, Kind, Expect)] = &[
    (
        "CREATE TABLE auth.users (id bigint PRIMARY KEY, code text UNIQUE, tag text)",
        Kind::Ddl,
        Expect::Ok(TxState::Idle),
    ),
    // Cross-schema foreign keys, one CASCADE and one RESTRICT on the same
    // parent, and a child that has the parent's unqualified name.
    (
        "CREATE TABLE public.profiles (id int PRIMARY KEY, \
         user_id int REFERENCES auth.users (id) ON DELETE CASCADE ON UPDATE CASCADE, tag text)",
        Kind::Ddl,
        Expect::Ok(TxState::Idle),
    ),
    (
        "CREATE TABLE billing.invoices (id int PRIMARY KEY, \
         user_id smallint REFERENCES auth.users (id) ON DELETE RESTRICT, note text)",
        Kind::Ddl,
        Expect::Ok(TxState::Idle),
    ),
    (
        "CREATE TABLE billing.users (id int PRIMARY KEY, \
         user_id int REFERENCES auth.users (id) ON DELETE CASCADE)",
        Kind::Ddl,
        Expect::Ok(TxState::Idle),
    ),
    (
        "INSERT INTO auth.users VALUES (1, 'c1', 'a'), (2, 'c2', 'b'), (3, 'c3', 'c')",
        Kind::Write,
        Expect::Ok(TxState::Idle),
    ),
    (
        "INSERT INTO public.profiles VALUES (1, 1, 'a'), (2, 2, 'b'), (3, 3, 'c')",
        Kind::Write,
        Expect::Ok(TxState::Idle),
    ),
    (
        "INSERT INTO billing.invoices VALUES (1, 2, 'x')",
        Kind::Write,
        Expect::Ok(TxState::Idle),
    ),
    (
        "INSERT INTO billing.users VALUES (1, 1), (2, 3)",
        Kind::Write,
        Expect::Ok(TxState::Idle),
    ),
    // CASCADE into two schemas.
    (
        "DELETE FROM auth.users WHERE id = 1",
        Kind::Write,
        Expect::Ok(TxState::Idle),
    ),
    // RESTRICT: PostgreSQL reports 23001, tursopg may report 23503 (D-51).
    (
        "DELETE FROM auth.users WHERE id = 2",
        Kind::Write,
        Expect::Error("23001", TxState::Idle),
    ),
    (
        "INSERT INTO public.profiles (id, user_id, tag) VALUES (2, 3, 'z') \
         ON CONFLICT (id) DO UPDATE SET user_id = EXCLUDED.user_id, tag = EXCLUDED.tag",
        Kind::Write,
        Expect::Ok(TxState::Idle),
    ),
    (
        "SELECT id, user_id, tag FROM public.profiles",
        Kind::Read,
        Expect::Ok(TxState::Idle),
    ),
    ("BEGIN", Kind::Other, Expect::Ok(TxState::Active)),
    ("SAVEPOINT sp0", Kind::Other, Expect::Ok(TxState::Active)),
    (
        "INSERT INTO public.profiles VALUES (9, 99, 'missing parent')",
        Kind::Write,
        Expect::Error("23503", TxState::Aborted),
    ),
    (
        "INSERT INTO public.profiles VALUES (9, 3, 'ignored')",
        Kind::Write,
        Expect::Error("25P02", TxState::Aborted),
    ),
    (
        "ROLLBACK TO SAVEPOINT sp0",
        Kind::Undo,
        Expect::Ok(TxState::Active),
    ),
    (
        "INSERT INTO public.profiles VALUES (9, 3, 'kept')",
        Kind::Write,
        Expect::Ok(TxState::Active),
    ),
    ("COMMIT", Kind::Undo, Expect::Ok(TxState::Idle)),
    // Drop a child in another schema and create it again with the same name
    // and a different foreign key.
    (
        "DROP TABLE billing.users",
        Kind::Ddl,
        Expect::Ok(TxState::Idle),
    ),
    (
        "CREATE TABLE billing.users (id int PRIMARY KEY, \
         user_code text REFERENCES auth.users (code) ON DELETE SET NULL)",
        Kind::Ddl,
        Expect::Ok(TxState::Idle),
    ),
    (
        "INSERT INTO billing.users VALUES (1, 'c3')",
        Kind::Write,
        Expect::Ok(TxState::Idle),
    ),
    (
        "DELETE FROM auth.users WHERE id = 3",
        Kind::Write,
        Expect::Ok(TxState::Idle),
    ),
];

#[test]
fn pg_scripted_smoke() {
    let Ok(dsn) = std::env::var("PG_DSN") else {
        eprintln!("PG_DSN is not set; skipping the PostgreSQL mode smoke test");
        return;
    };
    let mut history = History::empty();
    let database = format!("dfz_smoke_{}", std::process::id());
    let mut session = PgSession::start(&dsn, &database, AvoidedGaps::all(), &mut history).unwrap();
    assert_eq!(session.schema().attached_databases, vec!["auth", "billing"]);
    assert!(session.schema().tables.is_empty());

    for (sql, kind, expect) in SCRIPT {
        let report = session.step(&statement(sql, *kind), &mut history).unwrap();
        println!(
            "{sql}\n  postgres: {:?}\n  tursopg:  {:?}\n  verdict:  {:?}",
            report.postgres, report.turso, report.verdict
        );
        assert!(
            matches!(report.verdict, Verdict::Match | Verdict::KnownGap(_)),
            "{sql}: {:?}",
            report.verdict
        );
        match expect {
            Expect::Ok(tx) => {
                assert!(
                    !matches!(report.postgres.outcome, Outcome::Error { .. }),
                    "{sql}: {:?}",
                    report.postgres
                );
                assert_eq!(report.postgres.tx, *tx, "{sql}");
            }
            Expect::Error(sqlstate, tx) => {
                let Outcome::Error {
                    sqlstate: actual, ..
                } = &report.postgres.outcome
                else {
                    panic!("{sql}: expected {sqlstate}, got {:?}", report.postgres);
                };
                assert_eq!(actual, sqlstate, "{sql}");
                assert_eq!(report.postgres.tx, *tx, "{sql}");
            }
        }
        assert_eq!(session.tx(), report.postgres.tx);
        // Only the statement in the aborted transaction did not run, so only
        // it does not count as a write for the foreign key shape coverage.
        assert_eq!(
            report.ignored,
            matches!(expect, Expect::Error("25P02", _)),
            "{sql}"
        );
    }

    // The schema that the generator gets after the DDL.
    let schema = session.schema();
    let table = |database: Option<&str>, name: &str| {
        schema
            .tables
            .iter()
            .find(|t| t.database.as_deref() == database && t.name == name)
            .unwrap_or_else(|| panic!("{database:?}.{name} is missing from {schema:?}"))
    };
    let users = table(Some("auth"), "users");
    assert_eq!(
        users.unique_keys,
        vec![vec!["id".to_string()], vec!["code".to_string()]]
    );
    assert!(users.columns[0].primary_key && users.columns[1].unique);

    let billing_users = table(Some("billing"), "users");
    assert_eq!(billing_users.foreign_keys.len(), 1);
    let fk = &billing_users.foreign_keys[0];
    assert_eq!(fk.columns, vec!["user_code"]);
    assert_eq!(fk.parent_database.as_deref(), Some("auth"));
    assert_eq!(fk.parent_table, "users");
    assert_eq!(fk.parent_columns, vec!["code"]);
    assert_eq!(fk.on_delete, FkAction::SetNull);

    let profiles = table(None, "profiles");
    assert_eq!(profiles.foreign_keys[0].on_delete, FkAction::Cascade);
    assert_eq!(profiles.foreign_keys[0].on_update, FkAction::Cascade);
    let invoices = table(Some("billing"), "invoices");
    assert_eq!(invoices.foreign_keys[0].on_delete, FkAction::Restrict);
    assert_eq!(schema.tables.len(), 4);
}
