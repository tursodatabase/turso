//! A fixed statement list through the PostgreSQL mode's engines and checks.
//!
//! Skips when `PG_DSN` is unset. Run it with:
//!
//!   postgres/conformance/with-postgres.sh \
//!       cargo test -p differential-fuzzer pg_scripted_smoke -- --nocapture

use differential_fuzzer::GeneratedStatement;
use differential_fuzzer::fk_coverage::FkCoverage;
use differential_fuzzer::pg::{History, Outcome, PgSession, TxState, Verdict};
use sql_gen::{AvoidedGaps, Dialect, FkAction, FkShape};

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
        turso_overflow_gap: None,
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
    // RESTRICT reports 23001 (restrict_violation).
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
        let report = session
            .step(&statement(sql, *kind), &mut history, None)
            .unwrap();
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

#[test]
fn pg_writes_count_toward_shape_coverage_only_when_they_run() {
    let Ok(dsn) = std::env::var("PG_DSN") else {
        eprintln!("PG_DSN is not set; skipping the PostgreSQL mode coverage test");
        return;
    };
    let mut history = History::empty();
    let database = format!("dfz_coverage_{}", std::process::id());
    let mut session = PgSession::start(&dsn, &database, AvoidedGaps::all(), &mut history).unwrap();
    let ddl = statement(
        "CREATE TABLE t (id bigint PRIMARY KEY, up bigint REFERENCES t (id))",
        Kind::Ddl,
    );
    session.step(&ddl, &mut history, None).unwrap();

    let mut coverage = FkCoverage::new(Dialect::Postgres);
    // Each statement, the SQLSTATE that PostgreSQL reports for it (empty
    // when it succeeds), and the count of writes to `t` after it.
    let steps = [
        ("BEGIN", Kind::Other, "", 0),
        // This write fails on the foreign key, but it runs, and it aborts
        // the transaction.
        ("INSERT INTO t VALUES (1, 99)", Kind::Write, "23503", 1),
        // PostgreSQL does not run a write in an aborted transaction.
        ("INSERT INTO t VALUES (1, NULL)", Kind::Write, "25P02", 1),
        ("ROLLBACK", Kind::Undo, "", 1),
        ("INSERT INTO t VALUES (1, NULL)", Kind::Write, "", 2),
    ];
    for (sql, kind, sqlstate, writes) in steps {
        let written_table = matches!(kind, Kind::Write).then(|| "t".to_string());
        let stmt = GeneratedStatement {
            written_table,
            ..statement(sql, kind)
        };
        let report = session
            .step(&stmt, &mut history, Some(&mut coverage))
            .unwrap();
        assert!(
            matches!(report.verdict, Verdict::Match),
            "{sql}: {:?}",
            report.verdict
        );
        let actual = match &report.postgres.outcome {
            Outcome::Error { sqlstate, .. } => sqlstate.as_str(),
            Outcome::Rows(_) | Outcome::Command => "",
        };
        assert_eq!(actual, sqlstate, "{sql}");
        assert_eq!(coverage.touches()[&FkShape::SelfReference], writes, "{sql}");
    }
}

/// The shrinker and the findings work in PostgreSQL mode: a long statement
/// whose only failure is a division by zero that PostgreSQL does not
/// evaluate becomes a short script, and its finding says that the
/// expression fails in both engines by itself.
#[test]
fn pg_failure_is_shrunk_to_the_error_of_a_skipped_expression() {
    use std::time::Duration;

    use differential_fuzzer::findings::{Findings, Origin};
    use differential_fuzzer::pg::{PgLab, PgSimConfig};
    use differential_fuzzer::shrinker::{Lab, Repro};

    let Ok(dsn) = std::env::var("PG_DSN") else {
        eprintln!("PG_DSN is not set; skipping the PostgreSQL mode shrinking test");
        return;
    };
    let repro = Repro::from_script(
        "CREATE TABLE tbl_a (col_1 bigint, col_2 text);\n\
         INSERT INTO tbl_a VALUES (7, 'x');\n\
         SELECT col_2, CASE WHEN TRUE THEN NULL ELSE EXISTS (SELECT WHERE col_1 IN (0 / 0)) END \
         FROM tbl_a WHERE col_1 > 3 ORDER BY col_2;\n",
    )
    .unwrap();
    let mut lab = PgLab::new(&PgSimConfig::new(1, 0, dsn));
    let Some(failure) = lab.failure(&repro) else {
        // The engines agree: the difference that this test needs is gone.
        return;
    };
    let mut findings = Findings::new(Duration::from_secs(60), Duration::from_secs(60));
    let origin = Origin {
        seed: 1,
        statement: 2,
        sql: repro.statement.clone(),
    };
    let finding = findings.record(
        &mut lab,
        std::slice::from_ref(&repro),
        &failure,
        "postgres",
        origin,
    );
    let text = finding.file_text();
    assert!(
        text.contains("from an expression that fails in both engines by itself and that the result does not need"),
        "{text}"
    );
    assert!(text.contains("0 / 0"), "{text}");
    // The failure needs no table and no row.
    assert!(finding.repro.setup.is_empty(), "{text}");
    assert!(
        finding.repro.statement.len() < repro.statement.len(),
        "{text}"
    );
}

/// PostgreSQL returns an updated row last and Turso does not. For a LIMIT
/// without an ORDER BY, each engine then chooses another row, and both
/// results are correct.
#[test]
fn pg_replay_accepts_the_rows_of_a_limit_without_an_order() {
    use differential_fuzzer::pg::{PgLab, PgSimConfig};
    use differential_fuzzer::shrinker::{Lab, Repro};

    let Ok(dsn) = std::env::var("PG_DSN") else {
        eprintln!("PG_DSN is not set; skipping the PostgreSQL mode replay test");
        return;
    };
    let script = |query: &str| {
        Repro::from_script(&format!(
            "CREATE TABLE t (a integer);\n\
             INSERT INTO t VALUES (1), (2);\n\
             UPDATE t SET a = a + 10 WHERE a = 1;\n\
             {query};\n"
        ))
        .unwrap()
    };
    let mut lab = PgLab::new(&PgSimConfig::new(1, 0, dsn));
    let failure = lab.failure(&script("SELECT a FROM t LIMIT 1"));
    assert!(failure.is_none(), "{failure:?}");
    // With a LIMIT that takes each row, the engines return the same rows.
    let failure = lab.failure(&script("SELECT a FROM t LIMIT 2"));
    assert!(failure.is_none(), "{failure:?}");
}
