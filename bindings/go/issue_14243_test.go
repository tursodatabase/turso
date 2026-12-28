package turso

import (
	"database/sql"
	"testing"
)

// Issue #14243: when this passes, remove issueRepro and move the test to a regular test file.
func TestIssue14243(t *testing.T) {
	issueRepro(t, 14243, "issue #14243: _busy_timeout=10s is accepted", func(t testing.TB) {
		db, err := sql.Open("turso", ":memory:?_busy_timeout=10s")
		if err != nil {
			return
		}
		defer db.Close()
		if err := db.Ping(); err == nil {
			t.Fatalf("issue #14243: _busy_timeout=10s is accepted, but it is not a whole number of milliseconds")
		}
	})
}
