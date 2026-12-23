package turso

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPreparedStmtClosedAndDirectDriverEdgeCases(t *testing.T) {
	ctx := context.Background()

	t.Run("conn_close_while_rows_open_both_close_orders", func(t *testing.T) {
		for _, order := range []string{"rows_then_stmt", "stmt_then_rows"} {
			t.Run(order, func(t *testing.T) {
				c := openRawConnManual(t)
				mustExecRaw(t, c, "CREATE TABLE t (x INTEGER)")
				mustExecRaw(t, c, "INSERT INTO t (x) VALUES (1), (2)")

				rawStmt, err := c.PrepareContext(ctx, "SELECT x FROM t ORDER BY x")
				require.NoError(t, err)
				s := rawStmt.(*tursoDbStatement)

				rows, err := s.QueryContext(ctx, nil)
				require.NoError(t, err)
				dest := make([]driver.Value, 1)
				require.NoError(t, rows.Next(dest))
				require.Equal(t, int64(1), dest[0])

				require.NoError(t, c.Close())
				require.ErrorIs(t, rows.Next(dest), ErrTursoConnClosed)

				if order == "rows_then_stmt" {
					require.NoError(t, rows.Close())
					require.NoError(t, s.Close())
				} else {
					require.NoError(t, s.Close())
					require.NoError(t, rows.Close())
				}
			})
		}
	})

	t.Run("rows_columns_after_close_and_conn_close", func(t *testing.T) {
		c := openRawConnManual(t)
		mustExecRaw(t, c, "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
		mustExecRaw(t, c, "INSERT INTO items (id, name) VALUES (1, 'first')")

		rawStmt, err := c.PrepareContext(ctx, "SELECT id, name FROM items")
		require.NoError(t, err)
		s := rawStmt.(*tursoDbStatement)

		rUncached, err := s.QueryContext(ctx, nil)
		require.NoError(t, err)
		require.NoError(t, rUncached.Close())
		require.Nil(t, rUncached.Columns())

		rCached, err := s.QueryContext(ctx, nil)
		require.NoError(t, err)
		require.Equal(t, []string{"id", "name"}, rCached.Columns())
		require.NoError(t, rCached.Close())
		require.Equal(t, []string{"id", "name"}, rCached.Columns())

		rConnClosedUncached, err := s.QueryContext(ctx, nil)
		require.NoError(t, err)
		rConnClosedCached, err := s.QueryContext(ctx, nil)
		require.NoError(t, err)
		require.Equal(t, []string{"id", "name"}, rConnClosedCached.Columns())

		require.NoError(t, c.Close())
		require.Nil(t, rConnClosedUncached.Columns())
		require.Equal(t, []string{"id", "name"}, rConnClosedCached.Columns())

		require.NoError(t, rConnClosedUncached.Close())
		require.NoError(t, rConnClosedCached.Close())
		require.NoError(t, s.Close())
	})
}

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

func TestPreparedStmtConcurrent(t *testing.T) {
	t.Run("direct_driver_concurrent_access", func(t *testing.T) {
		ctx := context.Background()
		c := openRawConn(t)
		mustExecRaw(t, c, "CREATE TABLE items (id INTEGER PRIMARY KEY, val INTEGER)")

		rawIns, err := c.PrepareContext(ctx, "INSERT INTO items (id, val) VALUES (?, ?)")
		require.NoError(t, err)
		defer rawIns.Close()
		ins := rawIns.(*tursoDbStatement)

		rawSel, err := c.PrepareContext(ctx, "SELECT val FROM items WHERE id = ?")
		require.NoError(t, err)
		defer rawSel.Close()
		sel := rawSel.(*tursoDbStatement)

		const workers, perWorker = 6, 15
		var wg sync.WaitGroup
		errCh := make(chan error, workers)
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(workerID int) {
				defer wg.Done()
				dest := make([]driver.Value, 1)
				for i := 0; i < perWorker; i++ {
					id := int64(workerID*perWorker + i + 1)
					want := id * 7
					if _, err := ins.ExecContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: id}, {Ordinal: 2, Value: want}}); err != nil {
						errCh <- fmt.Errorf("worker %d exec id=%d: %w", workerID, id, err)
						return
					}
					rows, err := sel.QueryContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: id}})
					if err != nil {
						errCh <- fmt.Errorf("worker %d query id=%d: %w", workerID, id, err)
						return
					}
					err = rows.Next(dest)
					closeErr := rows.Close()
					if err != nil {
						errCh <- fmt.Errorf("worker %d next id=%d: %w", workerID, id, err)
						return
					}
					if dest[0] != want {
						errCh <- fmt.Errorf("worker %d next id=%d: got %v, want %d", workerID, id, dest[0], want)
						return
					}
					if closeErr != nil {
						errCh <- fmt.Errorf("worker %d close id=%d: %w", workerID, id, closeErr)
						return
					}
				}
			}(w)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			require.NoError(t, err)
		}

		verifyRows, err := c.QueryContext(ctx, "SELECT COUNT(*) FROM items", nil)
		require.NoError(t, err)
		defer verifyRows.Close()
		dest := make([]driver.Value, 1)
		require.NoError(t, verifyRows.Next(dest))
		require.Equal(t, int64(workers*perWorker), dest[0])
	})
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

func mustExecRaw(t *testing.T, c *tursoDbConnection, query string) {
	t.Helper()
	_, err := c.ExecContext(context.Background(), query, nil)
	require.NoError(t, err)
}
