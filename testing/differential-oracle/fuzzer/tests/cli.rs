//! The command line of `differential_fuzzer`.

use std::process::Command;

#[test]
fn a_known_gap_that_cannot_show_in_the_run_is_refused() {
    // A run writes its files to the working directory.
    let dir = std::env::temp_dir().join(format!("differential-fuzzer-cli-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let runs: [&[&str]; 2] = [
        // A gap of the PostgreSQL frontend, in a SQLite run.
        &[
            "--no-avoid-known-gap",
            "TursopgRefusesDropOfLastKeyOrderIndex",
        ],
        // A gap that shows only in MVCC mode, without --mvcc.
        &["--no-avoid-known-gap", "MvccAssignsOtherRowids"],
    ];
    for args in runs {
        let output = Command::new(env!("CARGO_BIN_EXE_differential_fuzzer"))
            .args(args)
            .args(["--seed", "1", "-n", "1"])
            .current_dir(&dir)
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && stderr.contains("cannot show in this run"),
            "{args:?}: {stderr}"
        );
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_run_is_refused_while_a_known_failure_does_not_fail() {
    let dir = std::env::temp_dir().join(format!(
        "differential-fuzzer-cli-stale-{}",
        std::process::id()
    ));
    let known = dir.join("known");
    std::fs::create_dir_all(&known).unwrap();
    // Both engines give 1, so this file is stale.
    std::fs::write(
        known.join("dfz-0000000000.sql"),
        "-- id: dfz-0000000000\n-- status: #1\nSELECT 1;\n",
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_differential_fuzzer"))
        .arg("--known-failures")
        .arg(&known)
        .args(["--seed", "1", "-n", "1"])
        .current_dir(&dir)
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success()
            && stderr.contains("dfz-0000000000 is STALE: its script does not fail any more"),
        "{stderr}"
    );
    assert!(
        !dir.join("simulator-output").exists(),
        "the run must stop before it executes a statement"
    );
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn shrink_replays_a_finding_file_in_the_mode_of_its_header() {
    let dir = std::env::temp_dir().join(format!(
        "differential-fuzzer-cli-mode-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let script = dir.join("finding.sql");
    let shrink = |text: &str| {
        std::fs::write(&script, text).unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_differential_fuzzer"))
            .arg("shrink")
            .arg(&script)
            .current_dir(&dir)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout).into_owned()
    };
    let plain = shrink("SELECT X'' || X'';\n");
    let mvcc = shrink("-- mode: mvcc\nSELECT X'' || X'';\n");
    assert!(!plain.contains("-- mode:"), "{plain}");
    assert!(mvcc.contains("-- mode: mvcc\n"), "{mvcc}");
    // The mode is a part of the id.
    assert_ne!(plain.lines().next(), mvcc.lines().next());

    // No run has the mode `postgresql`. The engines of the default mode
    // must not run its script.
    std::fs::write(&script, "-- mode: postgresql\nSELECT X'' || X'';\n").unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_differential_fuzzer"))
        .arg("shrink")
        .arg(&script)
        .current_dir(&dir)
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(stderr.contains("the mode `postgresql`"), "{stderr}");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// SQLite itself reports the row of this script in its integrity check, so
/// the script fails for as long as the fuzzer runs that check.
#[test]
fn the_flags_of_a_run_do_not_make_a_known_failure_stale() {
    let dir = std::env::temp_dir().join(format!(
        "differential-fuzzer-cli-flags-{}",
        std::process::id()
    ));
    let known = dir.join("known");
    std::fs::create_dir_all(&known).unwrap();
    let script = dir.join("script.sql");
    std::fs::write(
        &script,
        "CREATE TABLE t0(c0 CHECK (0));\n\
         PRAGMA ignore_check_constraints = ON;\n\
         INSERT INTO t0 VALUES (0);\n",
    )
    .unwrap();
    let fuzzer = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_differential_fuzzer"))
            .arg("--known-failures")
            .arg(&known)
            .args(args)
            .current_dir(&dir)
            .output()
            .unwrap()
    };
    let shrunk = fuzzer(&["shrink", "script.sql"]);
    let output = String::from_utf8_lossy(&shrunk.stdout);
    // The finding file follows the log lines.
    let text = &output[output.find("-- id: ").expect("a finding file")..];
    assert!(
        text.contains("-- difference: integrity check fails"),
        "{text}"
    );
    let id = text.lines().next().unwrap().trim_start_matches("-- id: ");
    std::fs::write(
        known.join(format!("{id}.sql")),
        text.replacen('\n', "\n-- status: #1\n", 1),
    )
    .unwrap();

    // Each of these flags turns the integrity check of the run off.
    for flag in ["--no-integrity-check", "--mvcc"] {
        let output = fuzzer(&[flag, "--seed", "1", "-n", "1"]);
        assert!(
            output.status.success(),
            "{flag}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    std::fs::remove_dir_all(&dir).unwrap();
}
