//! The files of `testing/differential-oracle/known-failures`.

use std::path::Path;
use std::process::Command;

/// Each known failure must still fail, and with its id. A fuzzer run accepts
/// a finding with the id of a file, so a file that stays after its fix
/// would hide the next bug that has the same script.
///
/// A file with `-- mode: postgres` needs a PostgreSQL server. Without
/// `PG_DSN` the command reports it as not checked.
#[test]
fn known_failures_still_fail() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../known-failures");
    let files = std::fs::read_dir(&dir)
        .unwrap()
        .filter(|entry| {
            let path = entry.as_ref().unwrap().path();
            path.extension().is_some_and(|extension| extension == "sql")
        })
        .count();
    assert!(files > 0, "{} has no known failure", dir.display());

    let output = Command::new(env!("CARGO_BIN_EXE_differential_fuzzer"))
        .arg("--known-failures")
        .arg(&dir)
        .arg("check-known")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        stdout.contains(&format!("{files} known failure(s), 0 stale")),
        "{stdout}"
    );
}
