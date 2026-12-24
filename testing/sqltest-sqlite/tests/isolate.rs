//! `sqltest run --isolate` runs each file in a child process. A crash or a hang
//! of one file fails the tests of that file and does not stop the run.

use std::process::Command;

const PASSES: &str = r#"
@database :memory:

test passes-1 {
    SELECT 1;
}
expect {
    1
}

test passes-2 {
    SELECT 2;
}
expect {
    2
}
"#;

const ABORTS: &str = r#"
@database :memory:

test aborts {
    SELECT 'sqltest-debug-abort';
}
expect {
    sqltest-debug-abort
}
"#;

const HANGS: &str = r#"
@database :memory:

test hangs {
    SELECT 'sqltest-debug-hang';
}
expect {
    sqltest-debug-hang
}
"#;

#[cfg(unix)]
#[test]
fn isolate_fails_the_tests_of_a_crashed_or_hung_file_and_runs_the_other_files() {
    let dir = tempfile::TempDir::new().unwrap();
    std::fs::write(dir.path().join("passes.sqltest"), PASSES).unwrap();
    std::fs::write(dir.path().join("aborts.sqltest"), ABORTS).unwrap();
    std::fs::write(dir.path().join("hangs.sqltest"), HANGS).unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_sqltest"))
        .args(["run", "--isolate", "--timeout", "2", "-o", "json"])
        .arg(dir.path())
        .env("SQLTEST_DEBUG_FAULTS", "1")
        .output()
        .unwrap();

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert_eq!(output.status.code(), Some(1), "stdout:\n{stdout}");
    let report: serde_json::Value = serde_json::from_str(&stdout).unwrap();
    let summary = &report["summary"];
    assert_eq!(summary["total"], 4, "{summary}");
    assert_eq!(summary["passed"], 2, "{summary}");
    assert_eq!(summary["failed"], 2, "{summary}");

    let result = |name: &str| {
        report["files"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|file| file["results"].as_array().unwrap())
            .find(|result| result["name"] == name)
            .unwrap_or_else(|| panic!("no result for {name}: {report}"))
            .clone()
    };
    assert_eq!(result("passes-1")["outcome"], "passed");
    assert_eq!(result("passes-2")["outcome"], "passed");
    let aborts = result("aborts");
    assert_eq!(aborts["outcome"], "failed");
    assert!(
        aborts["reason"]
            .as_str()
            .unwrap()
            .starts_with("process killed by signal 6"),
        "{aborts}"
    );
    let hangs = result("hangs");
    assert_eq!(hangs["outcome"], "failed");
    assert!(
        hangs["reason"]
            .as_str()
            .unwrap()
            .starts_with("timeout after 2s"),
        "{hangs}"
    );
}
