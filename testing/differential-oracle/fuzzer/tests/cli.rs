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
