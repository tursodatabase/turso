use std::process::Command;
use turso::Builder;

const CHILD_ENV: &str = "TURSO_ISSUE_13330_DB";

// Issue #13330: when this passes, remove the marker and move the test to tests/.
// The defect aborts the process, so the read runs in a child process that runs
// this test again with CHILD_ENV set.
#[tokio::test]
#[should_panic(expected = "issue #13330: the process aborts on a panic in TursoStatement::drop")]
async fn failed_query_does_not_abort_process() {
    if let Ok(path) = std::env::var(CHILD_ENV) {
        let db = Builder::new_local(&path)
            .read_only(true)
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        let _ = conn.execute("SELECT count(*) FROM t", ()).await;
        return;
    }

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("drop.db");
    let path = path.to_str().unwrap().to_string();
    {
        let db = Builder::new_local(&path).build().await.unwrap();
        let conn = db.connect().unwrap();
        conn.execute("PRAGMA journal_mode = 'mvcc'", ())
            .await
            .unwrap();
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)", ())
            .await
            .unwrap();
        conn.execute("INSERT INTO t (v) VALUES ('alpha')", ())
            .await
            .unwrap();
    }
    std::fs::remove_file(format!("{path}-wal")).unwrap();

    let output = Command::new(std::env::current_exe().unwrap())
        .args([
            "issue_13330::failed_query_does_not_abort_process",
            "--exact",
            "--nocapture",
        ])
        .env(CHILD_ENV, &path)
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !stderr.contains("panic in a destructor"),
        "issue #13330: the process aborts on a panic in TursoStatement::drop: {stderr}"
    );
}
