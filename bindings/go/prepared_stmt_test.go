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

func TestPreparedStmtCloseWhileRowsOpen(t *testing.T) {
	t.Run("deferred_close_select_aborts_via_reset_not_finalize", func(t *testing.T) {
		origReset := c_turso_statement_reset
		origFinalize := c_turso_statement_finalize
		t.Cleanup(func() {
			c_turso_statement_reset = origReset
			c_turso_statement_finalize = origFinalize
		})

		ctx := context.Background()
		c := openRawConn(t)
		mustExecRaw(t, c, "CREATE TABLE nums (n INTEGER PRIMARY KEY)")
		mustExecRaw(t, c, "INSERT INTO nums (n) VALUES (1), (2), (3), (4), (5)")

		rawStmt, err := c.PrepareContext(ctx, "SELECT n FROM nums ORDER BY n")
		require.NoError(t, err)
		s := rawStmt.(*tursoDbStatement)

		rows, err := s.QueryContext(ctx, nil)
		require.NoError(t, err)
		dest := make([]driver.Value, 1)
		require.NoError(t, rows.Next(dest))
		require.Equal(t, int64(1), dest[0])

		var resetCalls, finalizeCalls atomic.Int64
		c_turso_statement_reset = func(self TursoStatement, errorOptOut **byte) turso_status_code_t {
			resetCalls.Add(1)
			return origReset(self, errorOptOut)
		}
		c_turso_statement_finalize = func(self TursoStatement, errorOptOut **byte) turso_status_code_t {
			finalizeCalls.Add(1)
			return origFinalize(self, errorOptOut)
		}

		require.NoError(t, s.Close())
		require.Equal(t, int64(0), resetCalls.Load())
		require.Equal(t, int64(0), finalizeCalls.Load())

		require.NoError(t, rows.Close())
		require.Equal(t, int64(1), resetCalls.Load(), "deferred close must abort SELECT via reset")
		require.Equal(t, int64(0), finalizeCalls.Load(), "deferred close must not call finalize")
	})
}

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

func TestClosingUnexhaustedAutocommitRowsInsideExplicitTx(t *testing.T) {
	ctx := context.Background()

	runInsertCase := func(t *testing.T, prepared, callNext bool, beginSQL, endSQL string) {
		t.Helper()
		db := openMemSingleConn(t)
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		_, err = conn.ExecContext(ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY)")
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, "INSERT INTO t VALUES (1), (2)")
		require.NoError(t, err)

		var rows *sql.Rows
		if prepared {
			stmt, err := conn.PrepareContext(ctx, "SELECT id FROM t ORDER BY id")
			require.NoError(t, err)
			defer stmt.Close()
			rows, err = stmt.QueryContext(ctx)
			require.NoError(t, err)
		} else {
			rows, err = conn.QueryContext(ctx, "SELECT id FROM t ORDER BY id")
			require.NoError(t, err)
		}

		// The autocommit SELECT stays open with rows left to read.
		if callNext {
			require.True(t, rows.Next())
			var firstID int
			require.NoError(t, rows.Scan(&firstID))
			require.Equal(t, 1, firstID)
		}

		_, err = conn.ExecContext(ctx, beginSQL)
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, "INSERT INTO t VALUES (3)")
		require.NoError(t, err)

		// Closing the unexhausted SELECT must not roll back the explicit transaction.
		require.NoError(t, rows.Close())

		_, err = conn.ExecContext(ctx, endSQL)
		require.NoError(t, err)

		var count int
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM t").Scan(&count))
		require.Equal(t, 3, count)
	}

	t.Run("prepared_begin_commit", func(t *testing.T) {
		runInsertCase(t, true, true, "BEGIN", "COMMIT")
	})

	t.Run("prepared_begin_immediate_commit", func(t *testing.T) {
		runInsertCase(t, true, true, "BEGIN IMMEDIATE", "COMMIT")
	})

	t.Run("prepared_savepoint_release", func(t *testing.T) {
		runInsertCase(t, true, true, "SAVEPOINT sp", "RELEASE sp")
	})

	t.Run("prepared_begin_create_table_commit", func(t *testing.T) {
		db := openMemSingleConn(t)
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		_, err = conn.ExecContext(ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY)")
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, "INSERT INTO t VALUES (1), (2)")
		require.NoError(t, err)

		stmt, err := conn.PrepareContext(ctx, "SELECT id FROM t ORDER BY id")
		require.NoError(t, err)
		defer stmt.Close()

		rows, err := stmt.QueryContext(ctx)
		require.NoError(t, err)
		require.True(t, rows.Next())
		var firstID int
		require.NoError(t, rows.Scan(&firstID))
		require.Equal(t, 1, firstID)

		_, err = conn.ExecContext(ctx, "BEGIN")
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, "CREATE TABLE created_in_tx (x INTEGER)")
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, "INSERT INTO created_in_tx VALUES (42)")
		require.NoError(t, err)

		require.NoError(t, rows.Close())

		_, err = conn.ExecContext(ctx, "COMMIT")
		require.NoError(t, err)

		var x int
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT x FROM created_in_tx").Scan(&x))
		require.Equal(t, 42, x)
	})

	// Query already started the SELECT, so rows without a Next call are open too.
	t.Run("prepared_without_next_begin_commit", func(t *testing.T) {
		runInsertCase(t, true, false, "BEGIN", "COMMIT")
	})

	t.Run("unprepared_begin_commit", func(t *testing.T) {
		runInsertCase(t, false, true, "BEGIN", "COMMIT")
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
