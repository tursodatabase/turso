use std::{fs, path::Path, process::Command};

#[test]
fn differential_plan_creates_triggers() {
    let directory = tempfile::tempdir().unwrap();
    let profile = directory.path().join("triggers.json");
    fs::write(
        &profile,
        r#"{
            "max_connections": 1,
            "io": {"enable": false},
            "query": {
                "create_trigger_weight": 80,
                "create_table_weight": 15,
                "create_sequence_weight": 0,
                "select_weight": 5
            }
        }"#,
    )
    .unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_limbo_sim"))
        .args([
            "--differential",
            "--disable-bugbase",
            "--keep-files",
            "--io-backend",
            "memory",
            "--minimum-tests",
            "100",
            "--maximum-tests",
            "100",
            "--seed",
            "11",
            "--profile",
        ])
        .arg(profile)
        .env_remove("RUST_LOG")
        .current_dir(directory.path())
        .output()
        .unwrap();
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(
        output.status.success(),
        "{stdout}{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let path = stdout
        .lines()
        .find_map(|line| line.strip_prefix("path: "))
        .expect("the simulator prints its output directory");
    let plan = fs::read_to_string(directory.path().join(Path::new(path)).join("diff.sql")).unwrap();
    let triggers: Vec<_> = plan
        .lines()
        .filter(|line| line.contains("CREATE TRIGGER "))
        .collect();
    for (event, row) in [("INSERT", "NEW"), ("UPDATE", "NEW"), ("DELETE", "OLD")] {
        assert!(
            triggers.iter().any(|sql| {
                sql.contains(&format!("AFTER {event} ON"))
                    && sql.contains(&format!("SELECT {row}.rowid"))
            }),
            "expected an AFTER {event} trigger in {triggers:?}"
        );
    }
}
