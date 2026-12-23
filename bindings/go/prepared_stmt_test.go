package turso

import (
	"context"
	"database/sql"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

// This test wraps package-level C function pointers and must not run in parallel.
func TestPingClosesItsStatement(t *testing.T) {
	c := openRawConn(t)
	origDeinit := c_turso_statement_deinit
	t.Cleanup(func() { c_turso_statement_deinit = origDeinit })
	var deinits atomic.Int64
	c_turso_statement_deinit = func(self TursoStatement) {
		deinits.Add(1)
		origDeinit(self)
	}
	require.NoError(t, c.Ping(context.Background()))
	require.Equal(t, int64(1), deinits.Load())
}

// SQL that contains no statement is valid for Exec and does nothing.
func TestExecWithoutStatement(t *testing.T) {
	db := openMemSingleConn(t)
	for _, query := range []string{"", " ", ";", "-- comment", "/* comment */"} {
		res, err := db.Exec(query)
		require.NoError(t, err, query)
		affected, err := res.RowsAffected()
		require.NoError(t, err)
		require.Zero(t, affected)
	}
}

func openMemSingleConn(t *testing.T) *sql.DB {
	t.Helper()
	db := openMem(t)
	db.SetMaxOpenConns(1)
	return db
}

func openRawConn(t *testing.T) *tursoDbConnection {
	t.Helper()
	c := openRawConnManual(t)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func openRawConnManual(t *testing.T) *tursoDbConnection {
	t.Helper()
	d := &tursoDbDriver{}
	rawConn, err := d.Open(":memory:")
	require.NoError(t, err)
	return rawConn.(*tursoDbConnection)
}
