#[cfg(test)]
mod foreign_keys_tests {
    use std::collections::HashSet;
    use std::panic::AssertUnwindSafe;
    use std::sync::Arc;

    use rand::seq::IndexedRandom;
    use rand::Rng;
    use rand_chacha::ChaCha8Rng;
    use rusqlite::{params, types::Value};
    use turso_core::Connection;

    use crate::helpers;
    use core_tester::common::{
        limbo_exec_rows, limbo_exec_rows_fallible, sqlite_exec_rows, TempDatabase,
    };

    const SAVEPOINTS: &[&str] = &["sp0", "sp1", "sp2", "sp3"];
    const TAGS: &[&str] = &["a", "b", "c", "d"];
    const REF_ACTIONS: &[&str] = &[
        "CASCADE",
        "RESTRICT",
        "SET NULL",
        "SET DEFAULT",
        "NO ACTION",
    ];
    const NON_DEFAULT_ACTIONS: &[&str] = &["CASCADE", "RESTRICT", "SET NULL", "NO ACTION"];
    const TEXT_KEYS: &[&str] = &["'1'", "'2'", "'3'", "'4'", "'a'", "'b'"];
    const CROSS_VALUES: &[&str] = &[
        "NULL", "1", "2", "3", "9", "'1'", "'2'", "'01'", "'1.0'", "'a'", "1.0", "2.0", "2.5",
    ];
    const TRIGGER_POOL: &[&str] = &[
        "CREATE TRIGGER tr_p_after_del AFTER DELETE ON p BEGIN
            INSERT INTO trig_log VALUES ('after_del', 'p', OLD.id);
         END",
        "CREATE TRIGGER tr_c_cas_before_del BEFORE DELETE ON c_cas BEGIN
            INSERT INTO trig_log VALUES ('before_del', 'c_cas', OLD.id);
         END",
        "CREATE TRIGGER tr_c_cas_after_upd AFTER UPDATE ON c_cas BEGIN
            INSERT INTO trig_log VALUES ('after_upd', 'c_cas', NEW.pid);
         END",
        "CREATE TRIGGER tr_p_before_upd BEFORE UPDATE ON p WHEN NEW.u = 99 BEGIN
            SELECT RAISE(ABORT, 'blocked u=99');
         END",
        "CREATE TRIGGER tr_p_before_del_clean_def BEFORE DELETE ON p WHEN OLD.id = 2 BEGIN
            DELETE FROM c_def WHERE pid = OLD.id;
         END",
        "CREATE TRIGGER tr_c_def_after_ins AFTER INSERT ON c_def WHEN NEW.pid = 7 BEGIN
            INSERT OR IGNORE INTO p(id, u, tag) VALUES (7, 70, 'trig');
         END",
    ];

    const FK_TABLES: &[(&str, &str)] = &[
        ("p", "SELECT id, u, tag FROM p ORDER BY id, u, tag"),
        ("p_txt", "SELECT k, tag FROM p_txt ORDER BY k, tag"),
        ("c_cas", "SELECT id, pid, tag FROM c_cas ORDER BY id, pid, tag"),
        ("c_res", "SELECT id, pid, tag FROM c_res ORDER BY id, pid, tag"),
        ("c_def", "SELECT id, pid, tag FROM c_def ORDER BY id, pid, tag"),
        ("c_uniq", "SELECT id, pu, tag FROM c_uniq ORDER BY id, pu, tag"),
        ("gc", "SELECT id, cid, tag FROM gc ORDER BY id, cid, tag"),
        (
            "c_xtype",
            "SELECT id, pid_txt, pid_real, ptxt_int FROM c_xtype ORDER BY id, pid_txt, pid_real, ptxt_int",
        ),
        (
            "self_ref",
            "SELECT id, pid, tag FROM self_ref ORDER BY id, pid, tag",
        ),
        (
            "trig_log",
            "SELECT ev, tbl, k FROM trig_log ORDER BY ev, tbl, k",
        ),
    ];

    struct SchemaDefs {
        ddl: Vec<(&'static str, String)>,
        triggers: Vec<&'static str>,
    }

    #[turso_macros::test(mvcc)]
    pub fn fk_ddl_upsert_triggers_savepoints_cross_type_fuzz(db: TempDatabase) {
        const STEPS_PER_ITER: usize = 250;

        let (mut rng, seed) =
            helpers::init_fuzz_test("fk_ddl_upsert_triggers_savepoints_cross_type_fuzz");
        let builder = helpers::builder_from_db(&db);
        let sqlite_builder = helpers::sqlite_builder_from_db(&db);
        let outer_iters = helpers::fuzz_iterations(12);

        for outer in 0..outer_iters {
            helpers::log_progress(
                "fk_ddl_upsert_triggers_savepoints_cross_type_fuzz",
                outer,
                outer_iters,
                6,
            );

            let limbo_db = builder.clone().build();
            let sqlite_db = sqlite_builder.clone().build();
            let limbo = limbo_db.connect_limbo();
            let sqlite = rusqlite::Connection::open(&sqlite_db.path).unwrap();

            let mut history = Vec::with_capacity(STEPS_PER_ITER + 64);
            let ctx = |step: usize| format!("seed={seed} outer={} step={step}", outer + 1);

            exec_setup(
                &limbo,
                &sqlite,
                &mut history,
                "PRAGMA foreign_keys = ON",
                &ctx(0),
            );

            let schema = build_random_schema(&mut rng);
            for (_, ddl) in &schema.ddl {
                exec_setup(&limbo, &sqlite, &mut history, ddl, &ctx(0));
            }
            for trig in &schema.triggers {
                exec_setup(&limbo, &sqlite, &mut history, trig, &ctx(0));
            }

            seed_initial_rows(&limbo, &sqlite, &mut history, &ctx(0));
            verify_state(&limbo, &sqlite, &history, &ctx(0), "initial seed");

            for step in 1..=STEPS_PER_ITER {
                let stmt = generate_stmt(&mut rng, &schema);
                history.push(stmt.clone());

                let sqlite_res = sqlite.execute(&stmt, params![]);
                let limbo_res = run_limbo_fallible(&limbo_db, &limbo, &stmt, &history, &ctx(step));

                if sqlite_res.is_ok() != limbo_res.is_ok() {
                    panic!(
                        "FK outcome mismatch\n{}\nsqlite: {sqlite_res:?}\nturso: {limbo_res:?}",
                        failure_context(&ctx(step), &stmt, &history),
                    );
                }

                verify_state(&limbo, &sqlite, &history, &ctx(step), &stmt);
            }
        }
    }

    fn build_random_schema(rng: &mut ChaCha8Rng) -> SchemaDefs {
        // Weight one child toward RESTRICT alongside CASCADE so conflicts on the
        // same parent happen on most runs.
        let res_del = pick_restrict_weighted(rng);
        let res_upd = pick_restrict_weighted(rng);
        let res_defer = if rng.random_bool(0.35) {
            " DEFERRABLE INITIALLY DEFERRED"
        } else {
            ""
        };
        let uniq_del = pick(rng, NON_DEFAULT_ACTIONS);
        let uniq_upd = pick(rng, NON_DEFAULT_ACTIONS);
        let gc_del = pick(rng, NON_DEFAULT_ACTIONS);
        let gc_upd = pick(rng, NON_DEFAULT_ACTIONS);
        let def_del = pick(rng, &["NO ACTION", "SET NULL"]);
        let xtype_del = pick(rng, NON_DEFAULT_ACTIONS);
        let xtype_upd = pick(rng, NON_DEFAULT_ACTIONS);
        let self_del = pick(rng, NON_DEFAULT_ACTIONS);
        let self_upd = pick(rng, NON_DEFAULT_ACTIONS);

        let c_cas_def = (
            "c_cas",
            "CREATE TABLE IF NOT EXISTS c_cas (
                id INTEGER PRIMARY KEY,
                pid INT REFERENCES p(id) ON DELETE CASCADE ON UPDATE CASCADE,
                tag TEXT
            )"
            .to_string(),
        );
        let c_res_def = (
            "c_res",
            format!(
                "CREATE TABLE IF NOT EXISTS c_res (
                    id INTEGER PRIMARY KEY,
                    pid INT DEFAULT 1 REFERENCES p(id) ON DELETE {res_del} ON UPDATE {res_upd}{res_defer},
                    tag TEXT
                )"
            ),
        );

        let mut ddl = vec![
            (
                "trig_log",
                "CREATE TABLE IF NOT EXISTS trig_log (ev TEXT, tbl TEXT, k INT)".to_string(),
            ),
            (
                "p",
                "CREATE TABLE IF NOT EXISTS p (id INTEGER PRIMARY KEY, u INT UNIQUE, tag TEXT)"
                    .to_string(),
            ),
            (
                "p_txt",
                "CREATE TABLE IF NOT EXISTS p_txt (k TEXT PRIMARY KEY, tag TEXT)".to_string(),
            ),
        ];
        // Randomize CASCADE vs RESTRICT declaration order to test both action orders.
        if rng.random_bool(0.5) {
            ddl.push(c_cas_def);
            ddl.push(c_res_def);
        } else {
            ddl.push(c_res_def);
            ddl.push(c_cas_def);
        }
        ddl.extend([
            (
                "c_def",
                format!(
                    "CREATE TABLE IF NOT EXISTS c_def (
                        id INTEGER PRIMARY KEY,
                        pid INT REFERENCES p(id) ON DELETE {def_del} DEFERRABLE INITIALLY DEFERRED,
                        tag TEXT
                    )"
                ),
            ),
            (
                "c_uniq",
                format!(
                    "CREATE TABLE IF NOT EXISTS c_uniq (
                        id INTEGER PRIMARY KEY,
                        pu INT REFERENCES p(u) ON DELETE {uniq_del} ON UPDATE {uniq_upd},
                        tag TEXT
                    )"
                ),
            ),
            (
                "gc",
                format!(
                    "CREATE TABLE IF NOT EXISTS gc (
                        id INTEGER PRIMARY KEY,
                        cid INT REFERENCES c_cas(id) ON DELETE {gc_del} ON UPDATE {gc_upd},
                        tag TEXT
                    )"
                ),
            ),
            (
                "c_xtype",
                format!(
                    "CREATE TABLE IF NOT EXISTS c_xtype (
                        id INTEGER PRIMARY KEY,
                        pid_txt TEXT REFERENCES p(id) ON DELETE {xtype_del} ON UPDATE {xtype_upd},
                        pid_real REAL REFERENCES p(id) ON DELETE {xtype_del} ON UPDATE {xtype_upd},
                        ptxt_int INTEGER REFERENCES p_txt(k) ON DELETE {xtype_del} ON UPDATE {xtype_upd}
                    )"
                ),
            ),
            (
                "self_ref",
                format!(
                    "CREATE TABLE IF NOT EXISTS self_ref (
                        id INTEGER PRIMARY KEY,
                        pid INT REFERENCES self_ref(id) ON DELETE {self_del} ON UPDATE {self_upd},
                        tag TEXT
                    )"
                ),
            ),
        ]);

        let trigger_count = rng.random_range(0..=2);
        let triggers = TRIGGER_POOL
            .choose_multiple(rng, trigger_count)
            .copied()
            .collect();

        SchemaDefs { ddl, triggers }
    }

    fn seed_initial_rows(
        limbo: &Arc<Connection>,
        sqlite: &rusqlite::Connection,
        history: &mut Vec<String>,
        ctx: &str,
    ) {
        let mut seed_stmts = Vec::new();
        for id in 1..=6 {
            let tag = TAGS[id % TAGS.len()];
            seed_stmts.push(format!(
                "INSERT INTO p(id, u, tag) VALUES ({id}, {}, '{tag}')",
                id * 10
            ));
        }
        // Use canonical numeric strings in p_txt (no '01' alongside '1'):
        // SQLite omits the statement journal on ON DELETE CASCADE, so deleting
        // an alias like '01' while a child references '1' through INT affinity
        // aborts in SQLite without rolling back the delete.
        for key in ["1", "2", "3", "4", "a"] {
            seed_stmts.push(format!(
                "INSERT INTO p_txt(k, tag) VALUES ('{key}', 'init')"
            ));
        }
        for id in 1..=6 {
            let pid = (id % 5) + 1;
            seed_stmts.push(format!(
                "INSERT INTO c_cas(id, pid, tag) VALUES ({id}, {pid}, 's')"
            ));
            seed_stmts.push(format!(
                "INSERT INTO c_res(id, pid, tag) VALUES ({id}, {pid}, 's')"
            ));
            seed_stmts.push(format!(
                "INSERT INTO c_def(id, pid, tag) VALUES ({id}, {pid}, 's')"
            ));
            seed_stmts.push(format!(
                "INSERT INTO c_uniq(id, pu, tag) VALUES ({id}, {}, 's')",
                pid * 10
            ));
            seed_stmts.push(format!(
                "INSERT INTO gc(id, cid, tag) VALUES ({id}, {id}, 's')"
            ));
        }
        seed_stmts.push(
            "INSERT INTO c_xtype(id, pid_txt, pid_real, ptxt_int) VALUES
             (1, '1', 1.0, 1), (2, '2', 2.0, 2), (3, NULL, 3.0, NULL)"
                .to_string(),
        );
        seed_stmts.push(
            "INSERT INTO self_ref(id, pid, tag) VALUES (1, NULL, 'r'), (2, 1, 'r'), (3, 2, 'r')"
                .to_string(),
        );

        for stmt in seed_stmts {
            exec_setup(limbo, sqlite, history, &stmt, ctx);
        }
    }

    fn generate_stmt(rng: &mut ChaCha8Rng, schema: &SchemaDefs) -> String {
        match rng.random_range(0..100) {
            0..=11 => gen_parent_dml(rng),
            12..=27 => gen_child_dml(rng),
            28..=41 => gen_upsert(rng),
            42..=55 => gen_cross_type_dml(rng),
            56..=63 => gen_self_ref_dml(rng),
            64..=89 => gen_tx_or_savepoint(rng),
            _ => gen_drop_or_recreate(rng, schema),
        }
    }

    fn gen_parent_dml(rng: &mut ChaCha8Rng) -> String {
        let id = rng.random_range(1..=8);
        let u = random_parent_u(rng);
        let tag = pick(rng, TAGS);
        match rng.random_range(0..7) {
            0 => format!("INSERT INTO p(id, u, tag) VALUES ({id}, {u}, '{tag}')"),
            1 => format!("INSERT OR REPLACE INTO p(id, u, tag) VALUES ({id}, {u}, '{tag}')"),
            2 => format!(
                "UPDATE p SET id = {}, u = {u} WHERE id = {id}",
                rng.random_range(1..=8)
            ),
            3 => format!("UPDATE p SET u = {u}, tag = '{tag}' WHERE id = {id}"),
            4 => format!("DELETE FROM p WHERE id = {id}"),
            5 => "DELETE FROM p WHERE id <= 3".to_string(),
            6 => format!("DELETE FROM p_txt WHERE k = {}", pick(rng, TEXT_KEYS)),
            _ => unreachable!(),
        }
    }

    fn gen_child_dml(rng: &mut ChaCha8Rng) -> String {
        let tbl = pick(rng, &["c_cas", "c_res", "c_def", "c_uniq", "gc"]);
        let (fk_col, fk) = match tbl {
            "gc" => ("cid", random_scaled_key(rng, 1)),
            "c_uniq" => ("pu", random_scaled_key(rng, 10)),
            _ => ("pid", random_scaled_key(rng, 1)),
        };
        let id = rng.random_range(1..=10);
        let tag = pick(rng, TAGS);
        match rng.random_range(0..6) {
            0 => format!("INSERT INTO {tbl}(id, {fk_col}, tag) VALUES ({id}, {fk}, '{tag}')"),
            1 => format!(
                "INSERT OR REPLACE INTO {tbl}(id, {fk_col}, tag) VALUES ({id}, {fk}, '{tag}')"
            ),
            2 => format!(
                "INSERT OR IGNORE INTO {tbl}(id, {fk_col}, tag) VALUES ({id}, {fk}, '{tag}')"
            ),
            3 => format!("UPDATE {tbl} SET {fk_col} = {fk}, tag = '{tag}' WHERE id = {id}"),
            4 => format!("DELETE FROM {tbl} WHERE id = {id}"),
            5 => format!("DELETE FROM {tbl} WHERE {fk_col} = {fk}"),
            _ => unreachable!(),
        }
    }

    fn gen_upsert(rng: &mut ChaCha8Rng) -> String {
        let id = rng.random_range(1..=8);
        let tag = pick(rng, TAGS);
        match rng.random_range(0..6) {
            0 => {
                let u = random_parent_u(rng);
                format!(
                    "INSERT INTO p(id, u, tag) VALUES ({id}, {u}, '{tag}') \
                     ON CONFLICT(id) DO UPDATE SET u = excluded.u, tag = excluded.tag"
                )
            }
            // Conflict on UNIQUE(u) to update the parent PK and fire ON UPDATE actions.
            1 => {
                let u = rng.random_range(1..=6) * 10;
                let new_id = rng.random_range(1..=8);
                format!(
                    "INSERT INTO p(id, u, tag) VALUES ({new_id}, {u}, '{tag}') \
                     ON CONFLICT(u) DO UPDATE SET id = excluded.id, tag = excluded.tag"
                )
            }
            2 => {
                let u = random_parent_u(rng);
                format!(
                    "INSERT INTO p(id, u, tag) VALUES ({id}, {u}, '{tag}') \
                     ON CONFLICT(id) DO NOTHING"
                )
            }
            3 => {
                let tbl = pick(rng, &["c_cas", "c_res", "c_def"]);
                let pid = random_scaled_key(rng, 1);
                format!(
                    "INSERT INTO {tbl}(id, pid, tag) VALUES ({id}, {pid}, '{tag}') \
                     ON CONFLICT(id) DO UPDATE SET pid = excluded.pid, tag = excluded.tag"
                )
            }
            4 => {
                let id2 = rng.random_range(1..=8);
                let pid1 = random_scaled_key(rng, 1);
                let pid2 = random_scaled_key(rng, 1);
                format!(
                    "INSERT INTO c_def(id, pid, tag) VALUES ({id}, {pid1}, '{tag}'), ({id2}, {pid2}, '{tag}') \
                     ON CONFLICT(id) DO UPDATE SET pid = excluded.pid"
                )
            }
            5 => {
                let tbl = pick(rng, &["c_cas", "c_res", "c_def"]);
                let pid = random_scaled_key(rng, 1);
                format!(
                    "INSERT INTO {tbl}(id, pid, tag) VALUES ({id}, {pid}, '{tag}') \
                     ON CONFLICT(id) DO NOTHING"
                )
            }
            _ => unreachable!(),
        }
    }

    fn gen_cross_type_dml(rng: &mut ChaCha8Rng) -> String {
        let id = rng.random_range(1..=8);
        let pid_txt = pick(rng, CROSS_VALUES);
        let pid_real = pick(rng, CROSS_VALUES);
        let ptxt_int = pick(rng, CROSS_VALUES);
        match rng.random_range(0..6) {
            0 => format!(
                "INSERT INTO c_xtype(id, pid_txt, pid_real, ptxt_int) \
                 VALUES ({id}, {pid_txt}, {pid_real}, {ptxt_int})"
            ),
            1 => format!(
                "INSERT INTO c_xtype(id, pid_txt, pid_real, ptxt_int) \
                 VALUES ({id}, {pid_txt}, {pid_real}, {ptxt_int}) \
                 ON CONFLICT(id) DO UPDATE SET \
                 pid_txt = excluded.pid_txt, pid_real = excluded.pid_real, ptxt_int = excluded.ptxt_int"
            ),
            2 => format!(
                "UPDATE c_xtype SET pid_txt = {pid_txt}, pid_real = {pid_real}, ptxt_int = {ptxt_int} \
                 WHERE id = {id}"
            ),
            3 => format!("DELETE FROM c_xtype WHERE id = {id}"),
            4 => {
                let k = pick(rng, TEXT_KEYS);
                let tag = pick(rng, TAGS);
                format!("INSERT OR REPLACE INTO p_txt(k, tag) VALUES ({k}, '{tag}')")
            }
            5 => {
                let old_k = pick(rng, TEXT_KEYS);
                let new_k = pick(rng, TEXT_KEYS);
                format!("UPDATE p_txt SET k = {new_k} WHERE k = {old_k}")
            }
            _ => unreachable!(),
        }
    }

    fn gen_self_ref_dml(rng: &mut ChaCha8Rng) -> String {
        let id = rng.random_range(1..=6);
        let pid = helpers::random_nullable_int(rng, 1..=7, 0.25);
        let tag = pick(rng, TAGS);
        match rng.random_range(0..5) {
            0 => format!("INSERT INTO self_ref(id, pid, tag) VALUES ({id}, {pid}, '{tag}')"),
            1 => format!(
                "INSERT INTO self_ref(id, pid, tag) VALUES ({id}, {pid}, '{tag}') \
                 ON CONFLICT(id) DO UPDATE SET pid = excluded.pid, tag = excluded.tag"
            ),
            2 => format!(
                "UPDATE self_ref SET id = {}, tag = '{tag}' WHERE id = {id}",
                rng.random_range(1..=6)
            ),
            3 => format!("UPDATE self_ref SET pid = {pid} WHERE id = {id}"),
            4 => format!("DELETE FROM self_ref WHERE id = {id}"),
            _ => unreachable!(),
        }
    }

    fn gen_tx_or_savepoint(rng: &mut ChaCha8Rng) -> String {
        let sp = pick(rng, SAVEPOINTS);
        match rng.random_range(0..10) {
            0..=1 => "BEGIN".to_string(),
            2 => "COMMIT".to_string(),
            3 => "ROLLBACK".to_string(),
            4..=5 => format!("SAVEPOINT {sp}"),
            6..=7 => format!("RELEASE SAVEPOINT {sp}"),
            8..=9 => format!("ROLLBACK TO SAVEPOINT {sp}"),
            _ => unreachable!(),
        }
    }

    fn gen_drop_or_recreate(rng: &mut ChaCha8Rng, schema: &SchemaDefs) -> String {
        // Index 0 is trig_log; keep it so triggers on other tables still have a target.
        let (name, ddl) = &schema.ddl[rng.random_range(1..schema.ddl.len())];
        if rng.random_bool(0.55) {
            if rng.random_bool(0.5) {
                format!("DROP TABLE {name}")
            } else {
                format!("DROP TABLE IF EXISTS {name}")
            }
        } else {
            ddl.clone()
        }
    }

    fn pick_restrict_weighted(rng: &mut ChaCha8Rng) -> &'static str {
        if rng.random_bool(0.65) {
            "RESTRICT"
        } else {
            pick(rng, REF_ACTIONS)
        }
    }

    fn pick<'a>(rng: &mut ChaCha8Rng, items: &[&'a str]) -> &'a str {
        items.choose(rng).unwrap()
    }

    fn random_scaled_key(rng: &mut ChaCha8Rng, scale: i64) -> String {
        match rng.random_range(0..10) {
            0..=1 => "NULL".to_string(),
            2..=7 => (rng.random_range(1..=6) * scale).to_string(),
            8..=9 => (rng.random_range(7..=9) * scale).to_string(),
            _ => unreachable!(),
        }
    }

    fn random_parent_u(rng: &mut ChaCha8Rng) -> i64 {
        if rng.random_bool(0.15) {
            99
        } else {
            rng.random_range(1..=10) * 10
        }
    }

    fn exec_setup(
        limbo: &Arc<Connection>,
        sqlite: &rusqlite::Connection,
        history: &mut Vec<String>,
        stmt: &str,
        ctx: &str,
    ) {
        history.push(stmt.to_string());
        helpers::execute_on_both(limbo, sqlite, stmt, ctx);
    }

    fn run_limbo_fallible(
        db: &TempDatabase,
        conn: &Arc<Connection>,
        stmt: &str,
        history: &[String],
        ctx: &str,
    ) -> turso_core::Result<Vec<Vec<Value>>> {
        match std::panic::catch_unwind(AssertUnwindSafe(|| {
            limbo_exec_rows_fallible(db, conn, stmt)
        })) {
            Ok(res) => res,
            Err(_) => panic!(
                "turso panicked executing statement\n{}",
                failure_context(ctx, stmt, history),
            ),
        }
    }

    fn verify_state(
        limbo: &Arc<Connection>,
        sqlite: &rusqlite::Connection,
        history: &[String],
        ctx: &str,
        last_stmt: &str,
    ) {
        let schema_q = "SELECT type, name FROM sqlite_schema \
                        WHERE name NOT LIKE 'sqlite_%' AND name NOT LIKE '__turso_internal_%' \
                        ORDER BY type, name";
        let sqlite_schema = sqlite_exec_rows(sqlite, schema_q);
        let limbo_schema = query_limbo(limbo, schema_q, history, ctx, last_stmt);
        assert_eq!(
            limbo_schema,
            sqlite_schema,
            "schema mismatch\n{}",
            failure_context(ctx, last_stmt, history),
        );

        let live_tables: HashSet<&str> = sqlite_schema
            .iter()
            .filter_map(|row| match (row.first(), row.get(1)) {
                (Some(Value::Text(ty)), Some(Value::Text(name))) if ty == "table" => {
                    Some(name.as_str())
                }
                _ => None,
            })
            .collect();

        for (name, query) in FK_TABLES {
            if !live_tables.contains(name) {
                continue;
            }
            let sqlite_rows = sqlite_exec_rows(sqlite, query);
            let limbo_rows = query_limbo(limbo, query, history, ctx, last_stmt);
            assert_eq!(
                limbo_rows,
                sqlite_rows,
                "table `{name}` mismatch\n{}",
                failure_context(ctx, last_stmt, history),
            );
        }

        let mut sqlite_fk = sqlite_exec_rows(sqlite, "PRAGMA foreign_key_check");
        let mut limbo_fk = query_limbo(limbo, "PRAGMA foreign_key_check", history, ctx, last_stmt);
        sort_value_rows(&mut sqlite_fk);
        sort_value_rows(&mut limbo_fk);
        assert_eq!(
            limbo_fk,
            sqlite_fk,
            "PRAGMA foreign_key_check mismatch (possible silent orphan)\n{}",
            failure_context(ctx, last_stmt, history),
        );
    }

    fn query_limbo(
        conn: &Arc<Connection>,
        query: &str,
        history: &[String],
        ctx: &str,
        last_stmt: &str,
    ) -> Vec<Vec<Value>> {
        match std::panic::catch_unwind(AssertUnwindSafe(|| limbo_exec_rows(conn, query))) {
            Ok(rows) => rows,
            Err(_) => panic!(
                "turso panicked during verify ({query})\n{}",
                failure_context(ctx, last_stmt, history),
            ),
        }
    }

    fn sort_value_rows(rows: &mut [Vec<Value>]) {
        rows.sort_by(|a, b| {
            let ka: Vec<String> = a.iter().map(|v| format!("{v:?}")).collect();
            let kb: Vec<String> = b.iter().map(|v| format!("{v:?}")).collect();
            ka.cmp(&kb)
        });
    }

    fn failure_context(ctx: &str, stmt: &str, history: &[String]) -> String {
        format!(
            "{ctx}\nstmt: {stmt}\nrecent statements:\n{}",
            helpers::history_tail(history, 60),
        )
    }
}
