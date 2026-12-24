package turso

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
)

// Issue #11217: when this passes, remove issueRepro and move the test to a regular test file.
func TestIssue11217(t *testing.T) {
	dir := t.TempDir()
	issueRepro(t, 11217, "issue #11217: a write after the engine rollback is committed", func(t testing.TB) {
		ctx := context.Background()
		db, err := sql.Open("turso", filepath.Join(dir, "mvcc.db"))
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer db.Close()
		mustExec := func(c *sql.Conn, q string) {
			if _, err := c.ExecContext(ctx, q); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
		}
		a, err := db.Conn(ctx)
		if err != nil {
			t.Fatalf("conn a: %v", err)
		}
		defer a.Close()
		b, err := db.Conn(ctx)
		if err != nil {
			t.Fatalf("conn b: %v", err)
		}
		defer b.Close()

		mustExec(a, "PRAGMA journal_mode = 'mvcc'")
		mustExec(a, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)")
		mustExec(a, "INSERT INTO t VALUES (1, 0), (2, 0)")

		mustExec(a, "BEGIN CONCURRENT")
		mustExec(a, "UPDATE t SET v = v + 1 WHERE id = 1")
		mustExec(b, "BEGIN CONCURRENT")
		if _, err := b.ExecContext(ctx, "UPDATE t SET v = v + 1 WHERE id = 1"); err == nil {
			t.Fatalf("the update of b must fail with a write-write conflict")
		}
		mustExec(a, "COMMIT")
		_, _ = b.ExecContext(ctx, "UPDATE t SET v = 42 WHERE id = 2")
		_, _ = b.ExecContext(ctx, "COMMIT")

		var v int
		if err := a.QueryRowContext(ctx, "SELECT v FROM t WHERE id = 2").Scan(&v); err != nil {
			t.Fatalf("select: %v", err)
		}
		if v != 0 {
			t.Fatalf("issue #11217: a write after the engine rollback is committed: v = %d, want 0", v)
		}
	})
}
