//! Differential foreign-key fuzzer against a real PostgreSQL server.
//!
//! Generates cross-schema FK graphs with mixed referential actions
//! (RESTRICT + CASCADE, SET NULL, SET DEFAULT, NO ACTION), cross-type key
//! columns, composite keys, self-references, UPSERTs, child DROP/CREATE TABLE,
//! and nested SAVEPOINT rollbacks. Compares statement outcomes, transaction
//! state, table contents, and explicit orphan checks between PostgreSQL and
//! embedded `turso_pg` with foreign keys enabled.
//!
//! Skips when `PG_DSN` is unset:
//!
//!   ./postgres/conformance/with-postgres.sh \
//!       cargo test -p turso_pg_server --test fk_differential -- --nocapture
//!
//! Set `SEED=<n>`, `OUTER_ITERS=<n>`, or `STEPS=<n>` to reproduce or scale runs.

mod common;

use common::{pick_seed, Lcg, Outcome};
use turso_pg::{value_text, OpenFlags, PgConnection, TextType, TransactionState};
use turso_pg_client::{BackendEvent, ConnParams, PgConn};

const SAVEPOINTS: &[&str] = &["sp0", "sp1", "sp2"];
const TAGS: &[&str] = &["a", "b", "c", "d"];
const CODES: &[&str] = &["'c0'", "'c1'", "'c2'", "'c3'", "'c4'", "'missing'"];
const NON_DEFAULT_ACTIONS: &[&str] = &["CASCADE", "RESTRICT", "SET NULL", "NO ACTION"];
const ALL_ACTIONS: &[&str] = &[
    "CASCADE",
    "RESTRICT",
    "SET NULL",
    "SET DEFAULT",
    "NO ACTION",
];

const VERIFY_TABLES: &[(&str, &str)] = &[
    (
        "auth.users",
        "SELECT id, code, tag FROM auth.users ORDER BY id",
    ),
    (
        "public.profiles",
        "SELECT id, user_id, tag FROM public.profiles ORDER BY id",
    ),
    (
        "billing.invoices",
        "SELECT id, user_id, note FROM billing.invoices ORDER BY id",
    ),
    (
        "billing.items",
        "SELECT id, profile_id FROM billing.items ORDER BY id",
    ),
    (
        "public.prefs",
        "SELECT id, user_code FROM public.prefs ORDER BY id",
    ),
    (
        "auth.folders",
        "SELECT id, parent_id FROM auth.folders ORDER BY id",
    ),
    (
        "auth.tenants",
        "SELECT org, code, label FROM auth.tenants ORDER BY org, code",
    ),
    (
        "billing.seats",
        "SELECT id, org, code FROM billing.seats ORDER BY id",
    ),
];

const ORPHAN_CHECKS: &[(&str, &str)] = &[
    (
        "public.profiles -> auth.users",
        "SELECT count(*) FROM public.profiles c LEFT JOIN auth.users p ON c.user_id = p.id \
         WHERE c.user_id IS NOT NULL AND p.id IS NULL",
    ),
    (
        "billing.invoices -> auth.users",
        "SELECT count(*) FROM billing.invoices c LEFT JOIN auth.users p ON c.user_id = p.id \
         WHERE c.user_id IS NOT NULL AND p.id IS NULL",
    ),
    (
        "billing.items -> public.profiles",
        "SELECT count(*) FROM billing.items c LEFT JOIN public.profiles p ON c.profile_id = p.id \
         WHERE c.profile_id IS NOT NULL AND p.id IS NULL",
    ),
    (
        "public.prefs -> auth.users(code)",
        "SELECT count(*) FROM public.prefs c LEFT JOIN auth.users p ON c.user_code = p.code \
         WHERE c.user_code IS NOT NULL AND p.code IS NULL",
    ),
    (
        "auth.folders -> auth.folders",
        "SELECT count(*) FROM auth.folders c LEFT JOIN auth.folders p ON c.parent_id = p.id \
         WHERE c.parent_id IS NOT NULL AND p.id IS NULL",
    ),
    (
        "billing.seats -> auth.tenants",
        "SELECT count(*) FROM billing.seats c \
         LEFT JOIN auth.tenants p ON c.org = p.org AND c.code = p.code \
         WHERE c.org IS NOT NULL AND c.code IS NOT NULL AND p.org IS NULL",
    ),
];

// Shares the unqualified name `users` with `auth.users` to test cross-schema
// disambiguation alongside child DROP TABLE / CREATE TABLE.
const SCRATCH_DDL: &str = "CREATE TABLE IF NOT EXISTS billing.users (
    id int PRIMARY KEY,
    user_id int REFERENCES auth.users (id) ON DELETE CASCADE ON UPDATE CASCADE
)";

const SCRATCH_EXISTS_QUERY: &str = "SELECT count(*) FROM pg_class c \
     JOIN pg_namespace n ON n.oid = c.relnamespace \
     WHERE n.nspname = 'billing' AND c.relname = 'users' AND c.relkind = 'r'";

const SCRATCH_QUERY: &str = "SELECT id, user_id FROM billing.users ORDER BY id";

const SCRATCH_ORPHAN_CHECK: &str =
    "SELECT count(*) FROM billing.users c LEFT JOIN auth.users p ON c.user_id = p.id \
     WHERE c.user_id IS NOT NULL AND p.id IS NULL";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TxStatus {
    Idle,
    Active,
    Aborted,
}

#[derive(Debug)]
struct StepResult {
    outcome: Outcome,
    tx: TxStatus,
}

#[test]
fn pg_fk_differential_fuzz() {
    let Ok(dsn) = std::env::var("PG_DSN") else {
        eprintln!("PG_DSN not set; skipping PostgreSQL FK differential fuzzer");
        return;
    };

    let seed = pick_seed();
    let outer_iters = env_usize("OUTER_ITERS", 6);
    let steps = env_usize("STEPS", 200);
    println!(
        "seed: {seed}\nrerun: SEED={seed} OUTER_ITERS={outer_iters} STEPS={steps} \
         ./postgres/conformance/with-postgres.sh \
         cargo test -p turso_pg_server --test fk_differential -- --nocapture"
    );

    let mut params = ConnParams::parse(&dsn).unwrap();
    let mut admin = PgConn::connect(&params, &[]).unwrap();
    let _ = pg_exec(&mut admin, "DROP DATABASE IF EXISTS fk_diff_fuzz");
    let created = pg_exec(&mut admin, "CREATE DATABASE fk_diff_fuzz");
    assert_eq!(
        created.outcome,
        Outcome::Ok,
        "could not create scratch database"
    );
    params.database = "fk_diff_fuzz".to_string();

    let mut rng = Lcg(seed);

    for outer in 0..outer_iters {
        let mut pg = PgConn::connect(&params, &[]).unwrap();
        let (_io, db) = turso_pg::open_database(
            ":memory:",
            None,
            OpenFlags::default(),
            turso_pg::tursopg_database_opts(),
        )
        .unwrap();
        let turso = PgConnection::connect(&db).unwrap();
        turso.inner().set_foreign_keys_enabled(true);

        let mut history = Vec::with_capacity(steps + 64);
        let ctx = |step: usize| format!("seed={seed} outer={} step={step}", outer + 1);

        reset_pg_schemas(&mut pg);

        for ddl in build_schema(&mut rng) {
            exec_setup(&mut pg, &turso, &mut history, &ddl, &ctx(0));
        }
        for seed_stmt in seed_statements() {
            exec_setup(&mut pg, &turso, &mut history, seed_stmt, &ctx(0));
        }

        verify_state(&mut pg, &turso, &history, &ctx(0), "initial seed");

        let mut tx = TxStatus::Idle;
        for step in 1..=steps {
            let stmt = generate_stmt(&mut rng, tx);
            history.push(stmt.clone());

            let pg_res = pg_exec(&mut pg, &stmt);
            let turso_res = turso_exec(&turso, &stmt);

            if !outcomes_compatible(&pg_res.outcome, &turso_res.outcome)
                || pg_res.tx != turso_res.tx
            {
                panic!(
                    "PG FK mismatch\n{}\npostgres: {:?} (tx={:?})\ntursopg:  {:?} (tx={:?})",
                    failure_context(&ctx(step), &stmt, &history),
                    pg_res.outcome,
                    pg_res.tx,
                    turso_res.outcome,
                    turso_res.tx,
                );
            }

            tx = pg_res.tx;
            if tx != TxStatus::Aborted {
                verify_state(&mut pg, &turso, &history, &ctx(step), &stmt);
            }
        }
    }
}

fn reset_pg_schemas(pg: &mut PgConn) {
    for stmt in [
        "DROP SCHEMA IF EXISTS auth CASCADE",
        "DROP SCHEMA IF EXISTS billing CASCADE",
        "DROP SCHEMA IF EXISTS public CASCADE",
        "CREATE SCHEMA public",
    ] {
        let res = pg_exec(pg, stmt);
        assert_eq!(
            res.outcome,
            Outcome::Ok,
            "failed to reset PG schema: {stmt}"
        );
    }
}

fn build_schema(rng: &mut Lcg) -> Vec<String> {
    // Pair CASCADE on public.profiles with RESTRICT on billing.invoices on most
    // runs so conflicting actions on auth.users happen often.
    let inv_del = pick_restrict_weighted(rng);
    let inv_upd = pick_restrict_weighted(rng);
    let item_del = rng.pick(NON_DEFAULT_ACTIONS);
    let item_upd = rng.pick(NON_DEFAULT_ACTIONS);
    let pref_del = rng.pick(ALL_ACTIONS);
    let pref_upd = rng.pick(NON_DEFAULT_ACTIONS);
    let self_del = rng.pick(NON_DEFAULT_ACTIONS);
    let self_upd = rng.pick(NON_DEFAULT_ACTIONS);

    let profiles_ddl = "CREATE TABLE public.profiles (
            id int PRIMARY KEY,
            user_id int REFERENCES auth.users (id) ON DELETE CASCADE ON UPDATE CASCADE,
            tag text
        )"
    .to_string();
    let invoices_ddl = format!(
        "CREATE TABLE billing.invoices (
            id int PRIMARY KEY,
            user_id smallint REFERENCES auth.users (id) ON DELETE {inv_del} ON UPDATE {inv_upd},
            note text
        )"
    );

    let mut ddl = vec![
        "CREATE SCHEMA auth".to_string(),
        "CREATE SCHEMA billing".to_string(),
        "CREATE TABLE auth.users (
            id bigint PRIMARY KEY,
            code text UNIQUE,
            tag text
        )"
        .to_string(),
    ];
    // Randomize CASCADE vs RESTRICT declaration order on auth.users.
    if rng.chance(1, 2) {
        ddl.push(profiles_ddl);
        ddl.push(invoices_ddl);
    } else {
        ddl.push(invoices_ddl);
        ddl.push(profiles_ddl);
    }
    ddl.extend([
        format!(
            "CREATE TABLE billing.items (
                id int PRIMARY KEY,
                profile_id bigint REFERENCES public.profiles (id) ON DELETE {item_del} ON UPDATE {item_upd}
            )"
        ),
        format!(
            "CREATE TABLE public.prefs (
                id int PRIMARY KEY,
                user_code varchar(16) DEFAULT 'c0'
                    REFERENCES auth.users (code) ON DELETE {pref_del} ON UPDATE {pref_upd}
            )"
        ),
        format!(
            "CREATE TABLE auth.folders (
                id int PRIMARY KEY,
                parent_id int REFERENCES auth.folders (id) ON DELETE {self_del} ON UPDATE {self_upd}
            )"
        ),
        "CREATE TABLE auth.tenants (
            org int,
            code text,
            label text,
            PRIMARY KEY (org, code)
        )"
        .to_string(),
        "CREATE TABLE billing.seats (
            id int PRIMARY KEY,
            org bigint,
            code varchar(16),
            FOREIGN KEY (org, code) REFERENCES auth.tenants (org, code)
                ON DELETE CASCADE ON UPDATE CASCADE
        )"
        .to_string(),
        SCRATCH_DDL.to_string(),
    ]);
    ddl
}

fn seed_statements() -> &'static [&'static str] {
    &[
        "INSERT INTO auth.users VALUES (0, 'c0', 'def'), (1, 'c1', 'a'), (2, 'c2', 'b'), (3, 'c3', 'c'), (4, 'c4', 'd')",
        "INSERT INTO public.profiles VALUES (1, 1, 'a'), (2, 2, 'b'), (3, 3, 'c'), (4, NULL, 'd')",
        "INSERT INTO billing.invoices VALUES (1, 1, 'a'), (2, 2, 'b'), (3, NULL, 'c')",
        "INSERT INTO billing.items VALUES (1, 1), (2, 2), (3, 3)",
        "INSERT INTO public.prefs VALUES (1, 'c1'), (2, 'c2'), (3, 'c3')",
        "INSERT INTO auth.folders VALUES (1, NULL), (2, 1), (3, 2), (4, NULL)",
        "INSERT INTO auth.tenants VALUES (1, 'c1', 't1'), (1, 'c2', 't2'), (2, 'c1', 't3')",
        "INSERT INTO billing.seats VALUES (1, 1, 'c1'), (2, 1, 'c2'), (3, 2, NULL)",
        "INSERT INTO billing.users VALUES (1, 1), (2, 2)",
    ]
}

fn generate_stmt(rng: &mut Lcg, tx: TxStatus) -> String {
    if tx == TxStatus::Aborted && rng.chance(4, 5) {
        // Recover on most steps, but still issue DML sometimes to check 25P02.
        return gen_tx_or_savepoint(rng, tx);
    }
    match rng.range(100) {
        0..=15 => gen_parent_dml(rng),
        16..=35 => gen_child_dml(rng),
        36..=53 => gen_upsert(rng),
        54..=63 => gen_self_ref_dml(rng),
        64..=73 => gen_composite_dml(rng),
        74..=93 => gen_tx_or_savepoint(rng, tx),
        _ => gen_scratch_ddl_or_dml(rng),
    }
}

fn gen_parent_dml(rng: &mut Lcg) -> String {
    let id = rng.range(6);
    let new_id = rng.range(7);
    let code = rng.pick(CODES);
    let tag = rng.pick(TAGS);
    match rng.range(6) {
        0 => format!("INSERT INTO auth.users (id, code, tag) VALUES ({id}, {code}, '{tag}')"),
        1 => format!("UPDATE auth.users SET id = {new_id}, tag = '{tag}' WHERE id = {id}"),
        2 => format!("UPDATE auth.users SET code = {code}, tag = '{tag}' WHERE id = {id}"),
        3 => format!("DELETE FROM auth.users WHERE id = {id}"),
        4 => "DELETE FROM auth.users WHERE id BETWEEN 1 AND 2".to_string(),
        _ => format!("UPDATE auth.users SET tag = '{tag}' WHERE id = {id}"),
    }
}

fn gen_child_dml(rng: &mut Lcg) -> String {
    let id = 1 + rng.range(7);
    let uid = random_nullable_id(rng, 7);
    let tag = rng.pick(TAGS);
    match rng.range(8) {
        0 => {
            format!("INSERT INTO public.profiles (id, user_id, tag) VALUES ({id}, {uid}, '{tag}')")
        }
        1 => format!("UPDATE public.profiles SET user_id = {uid}, tag = '{tag}' WHERE id = {id}"),
        2 => format!("DELETE FROM public.profiles WHERE id = {id}"),
        3 => format!(
            "INSERT INTO billing.invoices (id, user_id, note) VALUES ({id}, {uid}, '{tag}')"
        ),
        4 => format!("UPDATE billing.invoices SET user_id = {uid}, note = '{tag}' WHERE id = {id}"),
        5 => format!("DELETE FROM billing.invoices WHERE id = {id}"),
        6 => {
            let pid = random_nullable_id(rng, 7);
            if rng.chance(1, 2) {
                format!("INSERT INTO billing.items (id, profile_id) VALUES ({id}, {pid})")
            } else {
                format!("UPDATE billing.items SET profile_id = {pid} WHERE id = {id}")
            }
        }
        _ => {
            let code = random_nullable_code(rng);
            if rng.chance(1, 2) {
                format!("INSERT INTO public.prefs (id, user_code) VALUES ({id}, {code})")
            } else {
                format!("UPDATE public.prefs SET user_code = {code} WHERE id = {id}")
            }
        }
    }
}

fn gen_upsert(rng: &mut Lcg) -> String {
    let id = 1 + rng.range(6);
    let uid = random_nullable_id(rng, 7);
    let code = rng.pick(CODES);
    let tag = rng.pick(TAGS);
    match rng.range(6) {
        0 => format!(
            "INSERT INTO auth.users (id, code, tag) VALUES ({id}, {code}, '{tag}') \
             ON CONFLICT (id) DO UPDATE SET code = EXCLUDED.code, tag = EXCLUDED.tag"
        ),
        1 => format!(
            "INSERT INTO auth.users (id, code, tag) VALUES ({}, {code}, '{tag}') \
             ON CONFLICT (code) DO UPDATE SET id = EXCLUDED.id, tag = EXCLUDED.tag",
            rng.range(7)
        ),
        2 => format!(
            "INSERT INTO public.profiles (id, user_id, tag) VALUES ({id}, {uid}, '{tag}') \
             ON CONFLICT (id) DO UPDATE SET user_id = EXCLUDED.user_id, tag = EXCLUDED.tag"
        ),
        3 => format!(
            "INSERT INTO billing.invoices (id, user_id, note) VALUES ({id}, {uid}, '{tag}') \
             ON CONFLICT (id) DO UPDATE SET user_id = EXCLUDED.user_id, note = EXCLUDED.note"
        ),
        4 => format!(
            "INSERT INTO public.prefs (id, user_code) VALUES ({id}, {}) \
             ON CONFLICT (id) DO UPDATE SET user_code = EXCLUDED.user_code",
            random_nullable_code(rng)
        ),
        _ => format!(
            "INSERT INTO public.profiles (id, user_id, tag) VALUES ({id}, {uid}, '{tag}') \
             ON CONFLICT (id) DO NOTHING"
        ),
    }
}

fn gen_self_ref_dml(rng: &mut Lcg) -> String {
    let id = 1 + rng.range(6);
    let pid = random_nullable_id(rng, 7);
    match rng.range(5) {
        0 => format!("INSERT INTO auth.folders (id, parent_id) VALUES ({id}, {pid})"),
        1 => format!(
            "INSERT INTO auth.folders (id, parent_id) VALUES ({id}, {pid}) \
             ON CONFLICT (id) DO UPDATE SET parent_id = EXCLUDED.parent_id"
        ),
        2 => format!(
            "UPDATE auth.folders SET id = {} WHERE id = {id}",
            1 + rng.range(6)
        ),
        3 => format!("UPDATE auth.folders SET parent_id = {pid} WHERE id = {id}"),
        _ => format!("DELETE FROM auth.folders WHERE id = {id}"),
    }
}

fn gen_composite_dml(rng: &mut Lcg) -> String {
    let id = 1 + rng.range(6);
    let org = 1 + rng.range(3);
    let code = rng.pick(CODES);
    let label = rng.pick(TAGS);
    match rng.range(6) {
        0 => {
            format!("INSERT INTO auth.tenants (org, code, label) VALUES ({org}, {code}, '{label}')")
        }
        1 => format!(
            "UPDATE auth.tenants SET org = {}, code = {} WHERE org = {org} AND code = {code}",
            1 + rng.range(3),
            rng.pick(CODES),
        ),
        2 => format!("DELETE FROM auth.tenants WHERE org = {org} AND code = {code}"),
        3 => {
            let s_org = random_nullable_id(rng, 4);
            let s_code = random_nullable_code(rng);
            format!("INSERT INTO billing.seats (id, org, code) VALUES ({id}, {s_org}, {s_code})")
        }
        4 => {
            let s_org = random_nullable_id(rng, 4);
            let s_code = random_nullable_code(rng);
            format!(
                "INSERT INTO billing.seats (id, org, code) VALUES ({id}, {s_org}, {s_code}) \
                 ON CONFLICT (id) DO UPDATE SET org = EXCLUDED.org, code = EXCLUDED.code"
            )
        }
        _ => format!("DELETE FROM billing.seats WHERE id = {id}"),
    }
}

fn gen_tx_or_savepoint(rng: &mut Lcg, tx: TxStatus) -> String {
    let sp = rng.pick(SAVEPOINTS);
    match tx {
        TxStatus::Idle => "BEGIN".to_string(),
        TxStatus::Active => match rng.range(7) {
            0..=2 => format!("SAVEPOINT {sp}"),
            3 => format!("RELEASE SAVEPOINT {sp}"),
            4 => format!("ROLLBACK TO SAVEPOINT {sp}"),
            5 => "COMMIT".to_string(),
            _ => "ROLLBACK".to_string(),
        },
        TxStatus::Aborted => match rng.range(4) {
            0..=1 => format!("ROLLBACK TO SAVEPOINT {sp}"),
            2 => "ROLLBACK".to_string(),
            _ => "COMMIT".to_string(),
        },
    }
}

fn gen_scratch_ddl_or_dml(rng: &mut Lcg) -> String {
    let id = 1 + rng.range(5);
    let uid = random_nullable_id(rng, 6);
    match rng.range(4) {
        0 => "DROP TABLE IF EXISTS billing.users".to_string(),
        1 => SCRATCH_DDL.to_string(),
        2 => format!(
            "INSERT INTO billing.users (id, user_id) VALUES ({id}, {uid}) \
             ON CONFLICT (id) DO UPDATE SET user_id = EXCLUDED.user_id"
        ),
        _ => format!("DELETE FROM billing.users WHERE id = {id}"),
    }
}

fn pick_restrict_weighted(rng: &mut Lcg) -> &'static str {
    if rng.chance(2, 3) {
        "RESTRICT"
    } else {
        rng.pick(NON_DEFAULT_ACTIONS)
    }
}

fn random_nullable_id(rng: &mut Lcg, upper_exclusive: usize) -> String {
    if rng.chance(1, 5) {
        "NULL".to_string()
    } else {
        rng.range(upper_exclusive).to_string()
    }
}

fn random_nullable_code(rng: &mut Lcg) -> &'static str {
    if rng.chance(1, 5) {
        "NULL"
    } else {
        rng.pick(CODES)
    }
}

fn outcomes_compatible(pg: &Outcome, turso: &Outcome) -> bool {
    match (pg, turso) {
        (Outcome::Ok, Outcome::Ok) => true,
        (
            Outcome::Error {
                sqlstate: pg_code, ..
            },
            Outcome::Error {
                sqlstate: turso_code,
                ..
            },
        ) => {
            // Require exact SQLSTATE parity except for two known tursopg gaps:
            // - RESTRICT reports 23503 instead of 23001 (gap D-51).
            // - UPDATE/UPSERT checks FK/RESTRICT before UNIQUE when one
            //   statement violates both (23505 vs 23503/23001).
            pg_code == turso_code
                || matches!(
                    (pg_code.as_str(), turso_code.as_str()),
                    ("23001", "23503") | ("23505", "23503") | ("23505", "23001")
                )
        }
        _ => false,
    }
}

fn exec_setup(
    pg: &mut PgConn,
    turso: &PgConnection,
    history: &mut Vec<String>,
    sql: &str,
    ctx: &str,
) {
    history.push(sql.to_string());
    let pg_res = pg_exec(pg, sql);
    let turso_res = turso_exec(turso, sql);
    assert_eq!(
        pg_res.outcome,
        Outcome::Ok,
        "PG setup failed ({ctx}): {sql}\n{pg_res:?}",
    );
    assert_eq!(
        turso_res.outcome,
        Outcome::Ok,
        "tursopg setup failed ({ctx}): {sql}\n{turso_res:?}",
    );
}

fn verify_state(
    pg: &mut PgConn,
    turso: &PgConnection,
    history: &[String],
    ctx: &str,
    last_stmt: &str,
) {
    for (name, query) in VERIFY_TABLES {
        assert_table_eq(pg, turso, name, query, history, ctx, last_stmt);
    }
    for (edge, query) in ORPHAN_CHECKS {
        assert_no_orphans(turso, edge, query, history, ctx, last_stmt);
    }

    // Check catalog visibility instead of querying billing.users directly,
    // because a failed SELECT on a dropped table aborts an active PG transaction.
    let pg_exists = pg_query_rows(pg, SCRATCH_EXISTS_QUERY);
    let turso_exists = turso_query_rows(turso, SCRATCH_EXISTS_QUERY);
    assert_eq!(
        turso_exists,
        pg_exists,
        "billing.users existence mismatch\n{}",
        failure_context(ctx, last_stmt, history),
    );
    if pg_exists == vec![vec![Some("1".to_string())]] {
        assert_table_eq(
            pg,
            turso,
            "billing.users",
            SCRATCH_QUERY,
            history,
            ctx,
            last_stmt,
        );
        assert_no_orphans(
            turso,
            "billing.users -> auth.users",
            SCRATCH_ORPHAN_CHECK,
            history,
            ctx,
            last_stmt,
        );
    }
}

fn assert_table_eq(
    pg: &mut PgConn,
    turso: &PgConnection,
    name: &str,
    query: &str,
    history: &[String],
    ctx: &str,
    last_stmt: &str,
) {
    let pg_rows = pg_query_rows(pg, query);
    let turso_rows = turso_query_rows(turso, query);
    assert_eq!(
        turso_rows,
        pg_rows,
        "table `{name}` mismatch\n{}",
        failure_context(ctx, last_stmt, history),
    );
}

fn assert_no_orphans(
    turso: &PgConnection,
    edge: &str,
    query: &str,
    history: &[String],
    ctx: &str,
    last_stmt: &str,
) {
    let orphans = turso_query_rows(turso, query);
    assert_eq!(
        orphans,
        vec![vec![Some("0".to_string())]],
        "silent orphan detected on {edge}\n{}",
        failure_context(ctx, last_stmt, history),
    );
}

fn pg_exec(conn: &mut PgConn, sql: &str) -> StepResult {
    let events = conn.simple_query(sql).unwrap();
    let mut outcome = Outcome::Ok;
    let mut tx = TxStatus::Idle;
    for event in events {
        match event {
            BackendEvent::ErrorResponse(fields) => {
                outcome = Outcome::Error {
                    sqlstate: fields.get(&b'C').cloned().unwrap_or_default(),
                    message: fields.get(&b'M').cloned().unwrap_or_default(),
                };
            }
            BackendEvent::ReadyForQuery(byte) => {
                tx = match byte {
                    b'I' => TxStatus::Idle,
                    b'T' => TxStatus::Active,
                    b'E' => TxStatus::Aborted,
                    other => panic!("unexpected ReadyForQuery byte: {other}"),
                };
            }
            _ => {}
        }
    }
    StepResult { outcome, tx }
}

fn turso_exec(conn: &PgConnection, sql: &str) -> StepResult {
    let outcome = match conn.execute(sql) {
        Ok(()) => Outcome::Ok,
        Err(e) => Outcome::Error {
            sqlstate: e.sqlstate.to_string(),
            message: e.message.clone(),
        },
    };
    let tx = match conn.transaction_state() {
        TransactionState::Idle => TxStatus::Idle,
        TransactionState::Active => TxStatus::Active,
        TransactionState::Aborted => TxStatus::Aborted,
    };
    StepResult { outcome, tx }
}

fn pg_query_rows(conn: &mut PgConn, sql: &str) -> Vec<Vec<Option<String>>> {
    let events = conn
        .simple_query(sql)
        .unwrap_or_else(|e| panic!("PG query `{sql}` transport error: {e:?}"));
    let mut rows = Vec::new();
    for event in events {
        match event {
            BackendEvent::DataRow(row) => rows.push(row),
            BackendEvent::ErrorResponse(fields) => {
                panic!(
                    "PG query `{sql}` failed: {}: {}",
                    fields.get(&b'C').cloned().unwrap_or_default(),
                    fields.get(&b'M').cloned().unwrap_or_default(),
                );
            }
            _ => {}
        }
    }
    rows
}

fn turso_query_rows(conn: &PgConnection, sql: &str) -> Vec<Vec<Option<String>>> {
    let mut stmt = conn
        .prepare(sql)
        .unwrap_or_else(|e| panic!("tursopg prepare `{sql}` failed: {e}"));
    let text_types: Vec<TextType> = (0..stmt.num_columns())
        .map(|i| TextType::of_column(&stmt, i))
        .collect();
    let raw_rows = stmt
        .run_collect_rows()
        .unwrap_or_else(|e| panic!("tursopg query `{sql}` failed: {e}"));
    raw_rows
        .iter()
        .map(|row| {
            row.iter()
                .zip(&text_types)
                .map(|(v, tt)| value_text(v, tt, conn.inner()).map(|c| c.into_owned()))
                .collect()
        })
        .collect()
}

fn failure_context(ctx: &str, stmt: &str, history: &[String]) -> String {
    format!(
        "{ctx}\nstmt: {stmt}\nrecent statements:\n{}",
        history_tail(history, 60),
    )
}

fn history_tail(history: &[String], max_lines: usize) -> String {
    let start = history.len().saturating_sub(max_lines);
    history[start..]
        .iter()
        .enumerate()
        .map(|(i, stmt)| format!("{:04}: {stmt};", start + i + 1))
        .collect::<Vec<_>>()
        .join("\n")
}

fn env_usize(name: &str, default: usize) -> usize {
    match std::env::var(name) {
        Ok(val) => val
            .parse()
            .unwrap_or_else(|_| panic!("{name} must be a positive integer")),
        Err(_) => default,
    }
}
