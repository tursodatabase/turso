use rand_chacha::ChaCha8Rng;
use rand_chacha::rand_core::SeedableRng;
use std::sync::Arc;
use turso_core::{ConnectOpts, Database, DatabaseOpts, IO, OpenFlags, SessionRole, Statement};
use turso_sqlite::SqliteDialect;
use turso_whopper::{IOFaultConfig, SimulatorIO};

fn run_to_done(stmt: &mut Statement, io: &SimulatorIO) {
    loop {
        match stmt.step().expect("step") {
            turso_core::StepResult::Done => return,
            turso_core::StepResult::IO => io.step().expect("io step"),
            _ => {}
        }
    }
}

/// Regression test for MVCC concurrent commit yield-spin deadlock.
///
/// Under round-robin cooperative scheduling, when two BEGIN CONCURRENT
/// transactions commit simultaneously, the VDBE must yield (return
/// StepResult::IO) when pager_commit_lock is held by the other connection.
///
/// Before the fix in core/vdbe/mod.rs, Completion::new_yield() had
/// finished()==true, so the VDBE inner loop retried without ever returning
/// and both commits could starve.
#[test]
fn test_concurrent_commit_no_yield_spin() {
    let io_rng = ChaCha8Rng::seed_from_u64(42);
    let fault_config = IOFaultConfig {
        cosmic_ray_probability: 0.0,
    };
    let io = Arc::new(SimulatorIO::new(false, io_rng, fault_config));

    let db_path = format!("test-yield-spin-{}.db", std::process::id());
    let db = Database::open_file_with_flags(
        io.clone(),
        &db_path,
        OpenFlags::default(),
        DatabaseOpts::new(),
        None,
        Arc::new(SqliteDialect),
    )
    .expect("open db");

    let setup = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .expect("setup conn");
    setup
        .execute("PRAGMA journal_mode = 'mvcc'")
        .expect("enable mvcc");
    setup
        .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .expect("create table");
    setup.close().expect("close setup");

    let conn1 = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .expect("conn1");
    let conn2 = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .expect("conn2");

    let mut stmt = conn1.prepare("BEGIN CONCURRENT").expect("prepare");
    run_to_done(&mut stmt, &io);
    let mut stmt = conn2.prepare("BEGIN CONCURRENT").expect("prepare");
    run_to_done(&mut stmt, &io);

    let mut stmt = conn1
        .prepare("INSERT INTO t VALUES (1, 'a')")
        .expect("prepare");
    run_to_done(&mut stmt, &io);
    let mut stmt = conn2
        .prepare("INSERT INTO t VALUES (2, 'b')")
        .expect("prepare");
    run_to_done(&mut stmt, &io);

    let mut commit1 = conn1.prepare("COMMIT").expect("prepare commit1");
    let mut commit2 = conn2.prepare("COMMIT").expect("prepare commit2");

    let mut done1 = false;
    let mut done2 = false;
    let max_steps = 10_000;

    for step in 0..max_steps {
        if done1 && done2 {
            break;
        }

        if !done1 {
            match commit1.step().expect("commit1 step") {
                turso_core::StepResult::Done => done1 = true,
                turso_core::StepResult::IO => {}
                _ => {}
            }
        }
        io.step().expect("io step");

        if !done2 {
            match commit2.step().expect("commit2 step") {
                turso_core::StepResult::Done => done2 = true,
                turso_core::StepResult::IO => {}
                _ => {}
            }
        }
        io.step().expect("io step");

        assert!(
            step < max_steps - 1,
            "concurrent commits did not complete within {max_steps} steps: done1={done1}, done2={done2}"
        );
    }

    assert!(done1, "commit1 should have completed");
    assert!(done2, "commit2 should have completed");

    let verify = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .expect("verify conn");
    let mut stmt = verify.prepare("SELECT COUNT(*) FROM t").expect("prepare");
    let mut count = 0i64;
    loop {
        match stmt.step().expect("step") {
            turso_core::StepResult::Row => {
                if let Some(row) = stmt.row() {
                    count = row
                        .get_values()
                        .next()
                        .expect("count value")
                        .as_int()
                        .expect("count int");
                }
            }
            turso_core::StepResult::Done => break,
            turso_core::StepResult::IO => io.step().expect("io"),
            _ => {}
        }
    }
    assert_eq!(count, 2, "both inserts should be visible");
}

/// End-to-end coverage for checkpoints racing suspended statements: with the
/// probe probability at 1.0, every simulation step that leaves a statement
/// suspended mid-execution fires a same-connection checkpoint attempt
/// (PRAGMA wal_checkpoint or the Connection::checkpoint API) and the run
/// fails unless the engine rejects it with StatementsInProgress/TableLocked.
/// On unguarded builds the checkpoint runs and the suspended statement
/// panics on resume, loses its write, or silently returns wrong rows.
#[test]
fn test_checkpoint_probe_rejects_checkpoints_while_statements_are_suspended() {
    use turso_whopper::properties::{IntegrityCheckProperty, Property};
    use turso_whopper::workloads::{
        BeginWorkload, CommitWorkload, InsertWorkload, IntegrityCheckWorkload, RollbackWorkload,
        SelectWorkload, UpdateWorkload, WalCheckpointWorkload, Workload,
    };
    use turso_whopper::{Whopper, WhopperOpts};

    let workloads: Vec<(u32, Box<dyn Workload>)> = vec![
        (30, Box::new(InsertWorkload)),
        (20, Box::new(UpdateWorkload)),
        (15, Box::new(SelectWorkload)),
        (10, Box::new(BeginWorkload)),
        (8, Box::new(CommitWorkload)),
        (4, Box::new(RollbackWorkload)),
        (5, Box::new(IntegrityCheckWorkload)),
        (
            5,
            Box::new(WalCheckpointWorkload {
                allow_passive: true,
            }),
        ),
    ];
    let properties: Vec<Box<dyn Property>> = vec![Box::new(IntegrityCheckProperty)];

    let opts = WhopperOpts {
        seed: Some(0xC0FFEE),
        max_connections: 3,
        max_steps: 5_000,
        workloads,
        properties,
        checkpoint_probe_probability: 1.0,
        ..WhopperOpts::default()
    };
    let mut whopper = Whopper::new(opts).expect("create whopper");
    whopper
        .run()
        .expect("simulation must complete without contract violations");
    assert!(
        whopper.stats.checkpoint_probes > 0,
        "the run never left a statement suspended, so the probe tested nothing"
    );
}

/// While a COMMIT was suspended inside its post-commit auto-checkpoint, a
/// failed statement on the same connection (a rejected checkpoint probe) was
/// dropped. Its teardown decided it was the last active statement — a failed
/// statement leaves the active count on its step error, so the count held
/// only the suspended sibling — and "rolled back" the connection: it reset
/// the pager's in-flight commit and checkpoint state and closed the shared
/// attached write transaction. The resumed COMMIT then started over and
/// panicked releasing a WAL write lock it no longer held.
///
/// The seed replays a CI failure of the btree-rebalance whopper profile; the
/// panic fired around step 14700.
#[test]
fn test_dropped_failed_statement_keeps_suspended_sibling_commit_intact() {
    use rand::Rng;
    use turso_whopper::chaotic_btree::BtreeRebalanceProfile;
    use turso_whopper::chaotic_elle::ChaoticWorkloadProfile;
    use turso_whopper::properties::{IntegrityCheckProperty, Property};
    use turso_whopper::workloads::{IntegrityCheckWorkload, WalCheckpointWorkload, Workload};
    use turso_whopper::{Whopper, WhopperOpts};

    let workloads: Vec<(u32, Box<dyn Workload>)> = vec![
        (20, Box::new(IntegrityCheckWorkload)),
        (
            5,
            Box::new(WalCheckpointWorkload {
                allow_passive: false,
            }),
        ),
    ];
    let properties: Vec<Box<dyn Property>> = vec![Box::new(IntegrityCheckProperty)];
    let chaotic: Vec<(f64, &'static str, Box<dyn ChaoticWorkloadProfile>)> = vec![(
        1.0,
        "btree-rebalance",
        Box::new(BtreeRebalanceProfile::default()),
    )];

    let opts = WhopperOpts::btree_rebalance()
        .with_seed(16427142037514425436)
        .with_max_steps(20_000)
        .with_max_connections(4)
        .with_workloads(workloads)
        .with_properties(properties)
        .with_chaotic_profiles(chaotic)
        .with_allocation_fault_probability(0.0);
    let mut whopper = Whopper::new(opts).expect("create whopper");
    // Mirror main.rs's run_inprocess loop instead of Whopper::run: the CLI
    // burns one rng draw per step on its reopen check, and this seed replays
    // a CLI failure, so the draw must stay in the stream for the schedule to
    // match.
    while !whopper.is_done() {
        let _ = whopper.rng.random_bool(0.0);
        match whopper.step() {
            Ok(_) => {}
            Err(e) => panic!("statement teardown must not clobber a suspended commit: {e}"),
        }
    }
}

/// FTS workloads must use the index rather than scan the table.
/// Two runs with the same seed must produce the same database file bytes.
/// The simulator uses the seed to generate segment and index IDs.
/// Before the fix, two runs with the same seed had different MVCC log paths
/// for every `fts2/chunk/<uuid>` entry.
#[test]
fn test_fts_workloads_use_the_index_and_replay_with_the_seed() {
    use turso_whopper::operations::Operation;
    use turso_whopper::properties::{
        FtsResultComparisonProperty, IntegrityCheckProperty, Property,
    };
    use turso_whopper::workloads::{
        BeginWorkload, CommitWorkload, FtsDeleteWorkload, FtsInsertWorkload, FtsMatchWorkload,
        FtsOptimizeWorkload, FtsUpdateWorkload, RollbackWorkload, Workload, fts_sim_schema,
    };
    use turso_whopper::{Stats, Whopper, WhopperOpts};

    fn run(seed: u64) -> (Stats, Vec<(String, Vec<u8>)>) {
        let workloads: Vec<(u32, Box<dyn Workload>)> = vec![
            (20, Box::new(FtsInsertWorkload)),
            (8, Box::new(FtsUpdateWorkload)),
            (6, Box::new(FtsDeleteWorkload)),
            (12, Box::new(FtsMatchWorkload)),
            (2, Box::new(FtsOptimizeWorkload)),
            (10, Box::new(BeginWorkload)),
            (8, Box::new(CommitWorkload)),
            (3, Box::new(RollbackWorkload)),
        ];
        let properties: Vec<Box<dyn Property>> = vec![
            Box::new(IntegrityCheckProperty),
            Box::new(FtsResultComparisonProperty),
        ];
        let opts = WhopperOpts {
            seed: Some(seed),
            max_connections: 3,
            max_steps: 4_000,
            enable_mvcc: true,
            elle_tables: fts_sim_schema(),
            workloads,
            properties,
            ..WhopperOpts::default()
        };
        let mut whopper = Whopper::new(opts).expect("create whopper");
        whopper
            .run()
            .expect("FTS workloads failed a result comparison");
        (whopper.stats.clone(), whopper.db_file_bytes())
    }

    let (first_stats, first_files) = run(0xF75);
    assert!(
        first_stats.fts_checks > 0,
        "no FTS result comparison completed"
    );

    let (second_stats, second_files) = run(0xF75);
    assert_eq!(first_stats.fts_checks, second_stats.fts_checks);
    assert!(!first_files.is_empty());
    assert_eq!(first_files.len(), second_files.len());
    for ((name, first), (other_name, second)) in first_files.iter().zip(&second_files) {
        assert_eq!(name, other_name);
        assert!(
            first == second,
            "{name} differs between two runs with the same seed. \
             FTS segment and index IDs must come from the simulator's seeded random generator"
        );
    }

    // The FTS search must use the index. Otherwise, both queries scan the table.
    let io = Arc::new(SimulatorIO::new(
        false,
        ChaCha8Rng::seed_from_u64(7),
        IOFaultConfig {
            cosmic_ray_probability: 0.0,
        },
    ));
    let db_path = format!("test-fts-plan-{}.db", std::process::id());
    let db = Database::open_file_with_flags(
        io.clone(),
        &db_path,
        OpenFlags::default(),
        DatabaseOpts::new().with_index_method(true),
        None,
        Arc::new(SqliteDialect),
    )
    .expect("open db");
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .expect("connect");
    for (_, sql) in fts_sim_schema() {
        conn.execute(&sql).expect("create the FTS table and index");
    }
    let comparison_sql = Operation::CompareFtsResults {
        word: "alpha".to_string(),
    }
    .sql();
    let mut stmt = conn
        .prepare(format!("EXPLAIN {comparison_sql}"))
        .expect("prepare explain");
    let mut opcodes = Vec::new();
    loop {
        match stmt.step().expect("step explain") {
            turso_core::StepResult::Row => {
                let row = stmt.row().expect("explain row");
                opcodes.push(row.get::<&str>(1).expect("opcode column").to_string());
            }
            turso_core::StepResult::IO => io.step().expect("io step"),
            turso_core::StepResult::Done => break,
            other => panic!("unexpected step result {other:?}"),
        }
    }
    assert!(
        opcodes.iter().any(|opcode| opcode == "IndexMethodQuery"),
        "the FTS search does not use the index: {opcodes:?}"
    );
}

/// `--swarm` picks the workloads, the connection count and the fault
/// probabilities from the seed. Two runs with the same seed and flags must
/// print the same output, so that a seed that fails in CI fails again locally.
#[test]
fn test_swarm_runs_repeat_with_the_seed() {
    fn run(seed: u64) -> String {
        let directory = tempfile::tempdir().expect("create a directory for the run");
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_turso_whopper"))
            .args(["--mode", "fast", "--swarm", "--max-steps", "2000"])
            .env("SEED", seed.to_string())
            .env_remove("RUST_LOG")
            .current_dir(directory.path())
            .output()
            .expect("start turso_whopper");
        let stdout = String::from_utf8(output.stdout).expect("the output is UTF-8");
        assert!(
            output.status.success(),
            "seed {seed} failed:\n{stdout}{}",
            String::from_utf8_lossy(&output.stderr)
        );
        stdout
    }

    fn swarm_lines(output: &str) -> Vec<&str> {
        output
            .lines()
            .filter(|line| line.starts_with("swarm:"))
            .collect()
    }

    let first = run(11);
    assert_eq!(swarm_lines(&first).len(), 3, "{first}");
    assert_eq!(first, run(11));
    assert_ne!(swarm_lines(&first), swarm_lines(&run(12)));
}

/// Seed 7705886949262960907 with allocation faults off reads k6 as [] after
/// append 19 already committed. Elle reports G-single-item and incompatible-order.
#[test]
fn test_elle_passive_seed_keeps_committed_text_pk_on_unique_lookup() {
    use rand::Rng;
    use std::sync::atomic::AtomicI64;
    use turso_whopper::chaotic_elle::{ChaoticElleProfile, ChaoticWorkloadProfile, ElleModelKind};
    use turso_whopper::properties::ElleHistoryRecorder;
    use turso_whopper::workloads::{
        BeginWorkload, CommitWorkload, ElleAppendWorkload, ElleReadWorkload, RollbackWorkload,
        Workload,
    };
    use turso_whopper::{StepResult, Whopper, WhopperOpts};

    let history_path = std::env::temp_dir().join(format!(
        "elle-passive-unique-miss-{}.edn",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&history_path);
    let elle_counter = Arc::new(AtomicI64::new(1));
    let workloads: Vec<(u32, Box<dyn Workload>)> = vec![
        (
            40,
            Box::new(ElleAppendWorkload::with_counter(elle_counter.clone())),
        ),
        (30, Box::new(ElleReadWorkload)),
        (30, Box::new(BeginWorkload)),
        (15, Box::new(CommitWorkload)),
        (5, Box::new(RollbackWorkload)),
    ];
    let chaotic: Vec<(f64, &'static str, Box<dyn ChaoticWorkloadProfile>)> = vec![(
        0.3,
        "chaotic-elle",
        Box::new(ChaoticElleProfile::new(
            "elle_lists".to_string(),
            ElleModelKind::ListAppend,
            elle_counter,
            true,
        )),
    )];
    let opts = WhopperOpts::fast()
        .with_seed(7705886949262960907)
        .with_max_steps(100_000)
        .with_max_connections(4)
        .with_enable_mvcc(true)
        .with_experimental_mvcc_passive_checkpoint(true)
        .with_mvcc_checkpoint_threshold(Some(1024))
        .with_allocation_fault_probability(0.0)
        .with_elle_tables(vec![(
            "elle_lists".to_string(),
            "CREATE TABLE IF NOT EXISTS elle_lists (key TEXT PRIMARY KEY, vals TEXT DEFAULT '')"
                .to_string(),
        )])
        .with_workloads(workloads)
        .with_properties(vec![Box::new(ElleHistoryRecorder::new(
            history_path.clone(),
        ))])
        .with_chaotic_profiles(chaotic);
    let mut whopper = Whopper::new(opts).expect("create whopper");
    while !whopper.is_done() {
        let _ = whopper.rng.random_bool(0.0);
        match whopper.step() {
            Ok(StepResult::Ok) => {}
            Ok(StepResult::WalSizeLimitExceeded) => break,
            Err(e) => panic!("elle passive seed must keep running: {e}"),
        }
    }
    whopper.finalize_properties().expect("export elle history");
    let history = std::fs::read_to_string(&history_path).expect("read elle history");
    let _ = std::fs::remove_file(&history_path);
    if let Some((key, index, created_at)) = first_empty_read_of_committed_key(&history) {
        panic!("unique lookup missed committed {key} at event {index} (created at {created_at})");
    }
}

fn first_empty_read_of_committed_key(history: &str) -> Option<(String, u64, u64)> {
    let mut created: std::collections::HashMap<String, u64> = std::collections::HashMap::new();
    let mut invoke_time: std::collections::HashMap<u64, u64> = std::collections::HashMap::new();
    for line in history.lines() {
        let process = edn_field_u64(line, ":process")?;
        let time = edn_field_u64(line, ":time")?;
        let index = edn_field_u64(line, ":index")?;
        if line.contains(":type :invoke") {
            invoke_time.insert(process, time);
            continue;
        }
        if !line.contains(":type :ok") {
            if line.contains(":type :fail") || line.contains(":type :info") {
                invoke_time.remove(&process);
            }
            continue;
        }
        let snapshot = invoke_time.remove(&process).unwrap_or(time);
        let mut rest = line;
        while let Some(at) = rest.find("[:") {
            let slice = &rest[at..];
            if let Some((key, value)) = parse_edn_append(slice) {
                created.entry(key).or_insert(time);
                rest = value;
                continue;
            }
            if let Some((key, empty, next)) = parse_edn_read(slice) {
                if empty {
                    if let Some(&created_at) = created.get(&key) {
                        if snapshot > created_at {
                            return Some((key, index, created_at));
                        }
                    }
                }
                rest = next;
                continue;
            }
            rest = &slice[2..];
        }
    }
    None
}

fn edn_field_u64(line: &str, field: &str) -> Option<u64> {
    let after = line.split_once(field)?.1;
    let digits = after
        .trim_start_matches(|c: char| !c.is_ascii_digit())
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect::<String>();
    digits.parse().ok()
}

fn parse_edn_append(slice: &str) -> Option<(String, &str)> {
    let rest = slice.strip_prefix("[:append \"")?;
    let (key, rest) = rest.split_once('"')?;
    Some((key.to_string(), rest))
}

fn parse_edn_read(slice: &str) -> Option<(String, bool, &str)> {
    let rest = slice.strip_prefix("[:r \"")?;
    let (key, rest) = rest.split_once('"')?;
    let rest = rest.trim_start();
    if rest.starts_with("[]") {
        return Some((key.to_string(), true, rest));
    }
    Some((key.to_string(), false, rest))
}

/// Regression test for #8067 under Whopper's MVCC checkpoint + integrity-check loop.
#[test]
fn test_mvcc_checkpointed_upsert_changing_ipk() {
    use turso_whopper::properties::IntegrityCheckProperty;
    use turso_whopper::workloads::{
        BeginWorkload, CommitWorkload, IntegrityCheckWorkload, RollbackWorkload,
        TruncateCheckpointWorkload, UpsertRowidWorkload, Workload, upsert_sim_schema,
    };
    use turso_whopper::{StepResult, Whopper, WhopperOpts};

    let workloads: Vec<(u32, Box<dyn Workload>)> = vec![
        (35, Box::new(UpsertRowidWorkload)),
        (10, Box::new(TruncateCheckpointWorkload)),
        (10, Box::new(IntegrityCheckWorkload)),
        (20, Box::new(BeginWorkload)),
        (15, Box::new(CommitWorkload)),
        (5, Box::new(RollbackWorkload)),
    ];
    let opts = WhopperOpts::fast()
        .with_seed(8067)
        .with_max_steps(2_500)
        .with_max_connections(3)
        .with_enable_mvcc(true)
        .with_allocation_fault_probability(0.0)
        .with_elle_tables(upsert_sim_schema())
        .with_workloads(workloads)
        .with_properties(vec![Box::new(IntegrityCheckProperty)]);

    let mut whopper = Whopper::new(opts).expect("create whopper");
    while !whopper.is_done() {
        match whopper.step() {
            Ok(StepResult::Ok) => {}
            Ok(StepResult::WalSizeLimitExceeded) => break,
            Err(e) => panic!("mvcc upsert changing ipk simulation failed: {e}"),
        }
    }
    whopper.finalize_properties().expect("finalize properties");
}

/// A WAL run with foreign keys goes through each foreign key path, and no Elle row
/// references a missing parent. In WAL mode, one transaction writes at a time, so the
/// foreign key checks of a statement see all committed rows.
#[test]
fn test_elle_foreign_keys_hold_in_wal_mode() {
    use std::sync::atomic::AtomicI64;
    use turso_whopper::chaotic_elle::{ChaoticElleProfile, ChaoticWorkloadProfile, ElleModelKind};
    use turso_whopper::elle::elle_table_sql;
    use turso_whopper::properties::{ElleForeignKeysHold, ElleHistoryRecorder};
    use turso_whopper::workloads::{
        BeginWorkload, CommitWorkload, ElleAppendWorkload, ElleDeleteParentWorkload,
        ElleFindOrphansWorkload, ElleInsertParentWorkload, ElleReadWorkload, RollbackWorkload,
        Workload,
    };
    use turso_whopper::{Operation, StepResult, Whopper, WhopperOpts};

    let history_path =
        std::env::temp_dir().join(format!("elle-foreign-keys-{}.edn", std::process::id()));
    let _ = std::fs::remove_file(&history_path);
    let elle_counter = Arc::new(AtomicI64::new(1));
    let workloads: Vec<(u32, Box<dyn Workload>)> = vec![
        (
            40,
            Box::new(
                ElleAppendWorkload::with_counter(elle_counter.clone()).with_foreign_keys(true),
            ),
        ),
        (30, Box::new(ElleReadWorkload)),
        (30, Box::new(BeginWorkload)),
        (15, Box::new(CommitWorkload)),
        (5, Box::new(RollbackWorkload)),
        (6, Box::new(ElleInsertParentWorkload)),
        (6, Box::new(ElleDeleteParentWorkload)),
        (10, Box::new(ElleFindOrphansWorkload)),
    ];
    let chaotic: Vec<(f64, &'static str, Box<dyn ChaoticWorkloadProfile>)> = vec![(
        0.3,
        "chaotic-elle",
        Box::new(
            ChaoticElleProfile::new(
                "elle_lists".to_string(),
                ElleModelKind::ListAppend,
                elle_counter,
                false,
            )
            .with_foreign_keys(true),
        ),
    )];
    let columns = "key TEXT PRIMARY KEY, vals TEXT DEFAULT ''";
    let opts = WhopperOpts::fast()
        .with_seed(1)
        .with_max_steps(30_000)
        .with_max_connections(4)
        .with_elle_tables(vec![(
            "elle_lists".to_string(),
            elle_table_sql("elle_lists", columns, true),
        )])
        .with_foreign_keys(true)
        .with_workloads(workloads)
        .with_properties(vec![
            Box::new(ElleHistoryRecorder::new(history_path.clone())),
            Box::new(ElleForeignKeysHold),
        ])
        .with_chaotic_profiles(chaotic);
    let mut whopper = Whopper::new(opts).expect("create whopper");
    while !whopper.is_done() {
        match whopper.step() {
            Ok(StepResult::Ok) => {}
            Ok(StepResult::WalSizeLimitExceeded) => break,
            Err(e) => panic!("elle foreign key simulation failed: {e}"),
        }
    }
    let searches = [false, true].map(|pragma| Operation::ElleFindOrphans {
        table_name: "elle_lists".to_string(),
        pragma,
    });
    whopper
        .reopen_and_run(&searches)
        .expect("no row references a missing parent");
    whopper.finalize_properties().expect("export elle history");
    let history = std::fs::read_to_string(&history_path).expect("read elle history");
    let _ = std::fs::remove_file(&history_path);

    let stats = &whopper.stats;
    assert!(stats.elle_fk_errors > 0, "{stats:?}");
    assert!(stats.elle_parent_deletes > 0, "{stats:?}");
    assert!(stats.elle_parent_inserts > 0, "{stats:?}");
    assert!(stats.elle_orphan_checks > 2, "{stats:?}");
    // A write that fails with a foreign key error in an open transaction gets a failed
    // transaction of its own, on a process that the fibers do not use.
    assert!(
        history
            .lines()
            .any(|line| line.starts_with("{:type :fail") && line.contains(":process 100000")),
        "no failed write of an open transaction in the history"
    );
}
