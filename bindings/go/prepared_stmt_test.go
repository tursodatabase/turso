package turso

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"io"
	"math"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPreparedStmtErrorRecovery(t *testing.T) {
	t.Run("query_constraint_error", func(t *testing.T) {
		db := openMemSingleConn(t)
		mustExec(t, db, "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT UNIQUE NOT NULL)")

		stmt, err := db.Prepare("INSERT INTO users (id, email) VALUES (?, ?) RETURNING id, email")
		require.NoError(t, err)
		defer stmt.Close()

		var id int
		var email string
		require.NoError(t, stmt.QueryRow(1, "alice@example.com").Scan(&id, &email))
		require.Equal(t, 1, id)
		require.Equal(t, "alice@example.com", email)

		_, err = stmt.Query(2, "alice@example.com")
		require.ErrorIs(t, err, ErrTursoConstraint)
		_, err = db.Query("INSERT INTO users (id, email) VALUES (2, 'alice@example.com') RETURNING id")
		require.ErrorIs(t, err, ErrTursoConstraint)

		require.NoError(t, stmt.QueryRow(2, "bob@example.com").Scan(&id, &email))
		require.Equal(t, 2, id)
		require.Equal(t, "bob@example.com", email)
	})
}

func TestPreparedStmtEarlyRowsClose(t *testing.T) {
	t.Run("select_read_zero_and_partial_then_reuse", func(t *testing.T) {
		db := openMemSingleConn(t)
		mustExec(t, db, "CREATE TABLE nums (n INTEGER PRIMARY KEY)")
		mustExec(t, db, "INSERT INTO nums (n) VALUES (1), (2), (3), (4), (5)")

		stmt, err := db.Prepare("SELECT n FROM nums WHERE n >= ? ORDER BY n")
		require.NoError(t, err)
		defer stmt.Close()

		// Read 0 rows and close immediately.
		rows, err := stmt.Query(1)
		require.NoError(t, err)
		require.NoError(t, rows.Close())

		// Read 1 of 5 rows and close early.
		rows, err = stmt.Query(1)
		require.NoError(t, err)
		require.True(t, rows.Next())
		var first int
		require.NoError(t, rows.Scan(&first))
		require.Equal(t, 1, first)
		require.NoError(t, rows.Close())

		// Reuse and read all rows.
		rows, err = stmt.Query(2)
		require.NoError(t, err)
		require.Equal(t, []int{2, 3, 4, 5}, drainInts(t, rows))
	})

	// Query runs the statement to its first row, so a write takes effect one time,
	// also when the caller reads only the metadata, or reads all the rows.
	t.Run("query_runs_write_once_with_and_without_next", func(t *testing.T) {
		db := openMemSingleConn(t)
		mustExec(t, db, "CREATE TABLE counter (x INTEGER)")
		mustExec(t, db, "INSERT INTO counter (x) VALUES (0)")
		mustExec(t, db, "CREATE TABLE log (tag TEXT)")

		const updSQL = "UPDATE counter SET x = x + ?"
		const insSQL = "INSERT INTO log (tag) VALUES (?), (?) RETURNING rowid AS id, tag"
		upd, err := db.Prepare(updSQL)
		require.NoError(t, err)
		defer upd.Close()
		ins, err := db.Prepare(insSQL)
		require.NoError(t, err)
		defer ins.Close()

		wantX, wantRows := 0, 0
		for _, prepared := range []bool{true, false} {
			for _, readAll := range []bool{true, false} {
				t.Run(fmt.Sprintf("prepared=%t/read_all=%t", prepared, readAll), func(t *testing.T) {
					query := func(st *sql.Stmt, sqlText string, args ...any) *sql.Rows {
						var rows *sql.Rows
						var err error
						if prepared {
							rows, err = st.Query(args...)
						} else {
							rows, err = db.Query(sqlText, args...)
						}
						require.NoError(t, err)
						return rows
					}

					rows := query(upd, updSQL, 10)
					cols, err := rows.Columns()
					require.NoError(t, err)
					require.Empty(t, cols)
					if readAll {
						require.False(t, rows.Next())
						require.NoError(t, rows.Err())
					}
					require.NoError(t, rows.Close())
					wantX += 10
					var x int
					require.NoError(t, db.QueryRow("SELECT x FROM counter").Scan(&x))
					require.Equal(t, wantX, x)

					rows = query(ins, insSQL, "a", "b")
					cols, err = rows.Columns()
					require.NoError(t, err)
					require.Equal(t, []string{"id", "tag"}, cols)
					types, err := rows.ColumnTypes()
					require.NoError(t, err)
					require.Len(t, types, 2)
					if readAll {
						require.Equal(t, []string{
							fmt.Sprintf("%d:a", wantRows+1),
							fmt.Sprintf("%d:b", wantRows+2),
						}, drainIDNames(t, rows))
					}
					require.NoError(t, rows.Close())
					wantRows += 2
					var count int
					require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM log").Scan(&count))
					require.Equal(t, wantRows, count)
				})
			}
		}
	})

	t.Run("insert_returning_partial_read_commits_and_reuses", func(t *testing.T) {
		db := openMemSingleConn(t)
		mustExec(t, db, "CREATE TABLE log (id INTEGER PRIMARY KEY AUTOINCREMENT, tag TEXT)")

		stmt, err := db.Prepare("INSERT INTO log (tag) VALUES (?), (?) RETURNING id, tag")
		require.NoError(t, err)
		defer stmt.Close()

		// Prepared: read 1 of 2 returned rows, then close early -> both rows commit.
		rows, err := stmt.Query("a1", "a2")
		require.NoError(t, err)
		require.True(t, rows.Next())
		var id int
		var tag string
		require.NoError(t, rows.Scan(&id, &tag))
		require.Equal(t, "a1", tag)
		require.NoError(t, rows.Close())

		verify, err := db.Query("SELECT tag FROM log ORDER BY id")
		require.NoError(t, err)
		require.Equal(t, []string{"a1", "a2"}, drainStrings(t, verify))

		// Reuse prepared statement and read all rows.
		rows, err = stmt.Query("b1", "b2")
		require.NoError(t, err)
		var tags []string
		for rows.Next() {
			require.NoError(t, rows.Scan(&id, &tag))
			tags = append(tags, tag)
		}
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())
		require.Equal(t, []string{"b1", "b2"}, tags)

		// Unprepared: read 1 of 2 returned rows, then close early -> both rows commit.
		rows, err = db.Query("INSERT INTO log (tag) VALUES (?), (?) RETURNING id, tag", "u1", "u2")
		require.NoError(t, err)
		require.True(t, rows.Next())
		require.NoError(t, rows.Scan(&id, &tag))
		require.Equal(t, "u1", tag)
		require.NoError(t, rows.Close())

		verify, err = db.Query("SELECT tag FROM log ORDER BY id")
		require.NoError(t, err)
		require.Equal(t, []string{"a1", "a2", "b1", "b2", "u1", "u2"}, drainStrings(t, verify))
	})
}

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

	t.Run("direct_driver_wrong_dest_len_preserves_row", func(t *testing.T) {
		for _, callColsFirst := range []bool{true, false} {
			name := "without_columns"
			if callColsFirst {
				name = "after_columns"
			}
			t.Run(name, func(t *testing.T) {
				c := openRawConn(t)
				mustExecRaw(t, c, "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
				mustExecRaw(t, c, "INSERT INTO items (id, name) VALUES (1, 'first'), (2, 'second')")

				rawStmt, err := c.PrepareContext(ctx, "SELECT id, name FROM items ORDER BY id")
				require.NoError(t, err)
				defer rawStmt.Close()
				s := rawStmt.(*tursoDbStatement)

				rows, err := s.QueryContext(ctx, nil)
				require.NoError(t, err)
				defer rows.Close()

				if callColsFirst {
					require.Equal(t, []string{"id", "name"}, rows.Columns())
				}
				require.ErrorContains(t, rows.Next(make([]driver.Value, 1)), "expected 2 dests, got 1")
				if !callColsFirst {
					require.Equal(t, []string{"id", "name"}, rows.Columns())
				}

				// Row 1 must still be intact on retry with the right-sized dest.
				rightDest := make([]driver.Value, 2)
				require.NoError(t, rows.Next(rightDest))
				require.Equal(t, []driver.Value{int64(1), "first"}, rightDest)
				require.NoError(t, rows.Next(rightDest))
				require.Equal(t, []driver.Value{int64(2), "second"}, rightDest)
				require.ErrorIs(t, rows.Next(rightDest), io.EOF)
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

func TestPreparedStmtSchemaChange(t *testing.T) {
	t.Run("explicit_columns_add_column", func(t *testing.T) {
		db := openMemSingleConn(t)
		mustExec(t, db, "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
		mustExec(t, db, "INSERT INTO items (id, name) VALUES (1, 'alpha'), (2, 'beta')")

		stmt, err := db.Prepare("SELECT id, name FROM items WHERE id = ?")
		require.NoError(t, err)
		defer stmt.Close()

		var id int
		var name string
		require.NoError(t, stmt.QueryRow(1).Scan(&id, &name))
		require.Equal(t, 1, id)
		require.Equal(t, "alpha", name)

		mustExec(t, db, "ALTER TABLE items ADD COLUMN extra TEXT DEFAULT 'default_val'")
		require.NoError(t, stmt.QueryRow(2).Scan(&id, &name))
		require.Equal(t, 2, id)
		require.Equal(t, "beta", name)
	})

	t.Run("text_to_datetime_decltype_refreshed", func(t *testing.T) {
		db := openMemSingleConn(t)
		mustExec(t, db, "CREATE TABLE events (id INTEGER PRIMARY KEY, ts TEXT)")
		mustExec(t, db, "INSERT INTO events (id, ts) VALUES (1, '2026-01-15 10:20:30')")

		stmt, err := db.Prepare("SELECT ts FROM events WHERE id = ?")
		require.NoError(t, err)
		defer stmt.Close()

		var rawBefore any
		require.NoError(t, stmt.QueryRow(1).Scan(&rawBefore))
		require.Equal(t, "2026-01-15 10:20:30", rawBefore)

		mustExec(t, db, "DROP TABLE events")
		mustExec(t, db, "CREATE TABLE events (id INTEGER PRIMARY KEY, ts DATETIME)")
		mustExec(t, db, "INSERT INTO events (id, ts) VALUES (2, '2026-06-20 14:30:45')")

		var decoded time.Time
		require.NoError(t, stmt.QueryRow(2).Scan(&decoded))
		require.Equal(t, time.Date(2026, 6, 20, 14, 30, 45, 0, time.UTC), decoded)
	})

	t.Run("select_star_add_column", func(t *testing.T) {
		db := openMemSingleConn(t)
		mustExec(t, db, "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
		mustExec(t, db, "INSERT INTO items (id, name) VALUES (1, 'alpha'), (2, 'beta')")

		stmt, err := db.Prepare("SELECT * FROM items WHERE id = ?")
		require.NoError(t, err)
		defer stmt.Close()

		var id int
		var name string
		require.NoError(t, stmt.QueryRow(1).Scan(&id, &name))

		mustExec(t, db, "ALTER TABLE items ADD COLUMN created_at DATETIME DEFAULT '2026-06-20 14:30:45'")

		// 0 matching rows still reports all 3 refreshed columns.
		emptyRows, err := stmt.Query(999)
		require.NoError(t, err)
		cols, err := emptyRows.Columns()
		require.NoError(t, err)
		require.Equal(t, []string{"id", "name", "created_at"}, cols)
		require.False(t, emptyRows.Next())
		require.NoError(t, emptyRows.Err())
		require.NoError(t, emptyRows.Close())

		// Matching row returns all 3 refreshed columns with time.Time decoding.
		rows, err := stmt.Query(2)
		require.NoError(t, err)
		cols, err = rows.Columns()
		require.NoError(t, err)
		require.Equal(t, []string{"id", "name", "created_at"}, cols)
		require.True(t, rows.Next())
		var createdAt time.Time
		require.NoError(t, rows.Scan(&id, &name, &createdAt))
		require.Equal(t, 2, id)
		require.Equal(t, "beta", name)
		require.Equal(t, time.Date(2026, 6, 20, 14, 30, 45, 0, time.UTC), createdAt)
		require.False(t, rows.Next())
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())

		// QueryRow also sees all 3 columns cleanly.
		require.NoError(t, stmt.QueryRow(1).Scan(&id, &name, &createdAt))
		require.Equal(t, 1, id)
		require.Equal(t, "alpha", name)
		require.Equal(t, time.Date(2026, 6, 20, 14, 30, 45, 0, time.UTC), createdAt)
	})

	t.Run("select_star_rename_and_drop_recreate", func(t *testing.T) {
		db := openMemSingleConn(t)
		mustExec(t, db, "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
		mustExec(t, db, "INSERT INTO items (id, name) VALUES (1, 'alpha')")

		stmt, err := db.Prepare("SELECT * FROM items WHERE id = ?")
		require.NoError(t, err)
		defer stmt.Close()

		var id int
		var val string
		require.NoError(t, stmt.QueryRow(1).Scan(&id, &val))

		// RENAME COLUMN: verify both 0-row and matching-row queries see renamed column.
		mustExec(t, db, "ALTER TABLE items RENAME COLUMN name TO title")
		for _, qid := range []int{999, 1} {
			rows, err := stmt.Query(qid)
			require.NoError(t, err)
			cols, err := rows.Columns()
			require.NoError(t, err)
			require.Equal(t, []string{"id", "title"}, cols)
			if qid == 1 {
				require.True(t, rows.Next())
				require.NoError(t, rows.Scan(&id, &val))
				require.Equal(t, 1, id)
				require.Equal(t, "alpha", val)
			}
			require.False(t, rows.Next())
			require.NoError(t, rows.Err())
			require.NoError(t, rows.Close())
		}

		// DROP + CREATE with different columns: verify both 0-row and matching-row queries.
		mustExec(t, db, "DROP TABLE items")
		mustExec(t, db, "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT, qty INTEGER)")
		mustExec(t, db, "INSERT INTO items (id, label, qty) VALUES (2, 'after', 42)")
		for _, qid := range []int{999, 2} {
			rows, err := stmt.Query(qid)
			require.NoError(t, err)
			cols, err := rows.Columns()
			require.NoError(t, err)
			require.Equal(t, []string{"id", "label", "qty"}, cols)
			if qid == 2 {
				require.True(t, rows.Next())
				var label string
				var qty int
				require.NoError(t, rows.Scan(&id, &label, &qty))
				require.Equal(t, 2, id)
				require.Equal(t, "after", label)
				require.Equal(t, 42, qty)
			}
			require.False(t, rows.Next())
			require.NoError(t, rows.Err())
			require.NoError(t, rows.Close())
		}
	})

	t.Run("repeated_columns_and_direct_driver_next_before_columns", func(t *testing.T) {
		// Repeated Columns() before Next() must not skip row 1.
		db := openMemSingleConn(t)
		mustExec(t, db, "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
		mustExec(t, db, "INSERT INTO items (id, name) VALUES (1, 'first'), (2, 'second')")

		stmt, err := db.Prepare("SELECT * FROM items ORDER BY id")
		require.NoError(t, err)
		defer stmt.Close()

		rows, err := stmt.Query()
		require.NoError(t, err)
		for i := 0; i < 3; i++ {
			cols, err := rows.Columns()
			require.NoError(t, err)
			require.Equal(t, []string{"id", "name"}, cols)
		}
		require.Equal(t, []string{"1:first", "2:second"}, drainIDNames(t, rows))

		// Direct-driver Next() before Columns() after ALTER TABLE, for both non-empty and 0-row queries.
		ctx := context.Background()
		c := openRawConn(t)
		mustExecRaw(t, c, "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
		mustExecRaw(t, c, "INSERT INTO items (id, name) VALUES (1, 'first'), (2, 'second')")

		rawStmt, err := c.PrepareContext(ctx, "SELECT * FROM items WHERE id >= ? ORDER BY id")
		require.NoError(t, err)
		defer rawStmt.Close()
		s := rawStmt.(*tursoDbStatement)

		warmRows, err := s.QueryContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: int64(1)}})
		require.NoError(t, err)
		require.NoError(t, warmRows.Close())

		mustExecRaw(t, c, "ALTER TABLE items ADD COLUMN extra TEXT DEFAULT 'ok'")

		drvRows, err := s.QueryContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: int64(1)}})
		require.NoError(t, err)
		dest := make([]driver.Value, 3)
		require.NoError(t, drvRows.Next(dest))
		require.Equal(t, []driver.Value{int64(1), "first", "ok"}, dest)
		require.Equal(t, []string{"id", "name", "extra"}, drvRows.Columns())
		require.NoError(t, drvRows.Next(dest))
		require.Equal(t, []driver.Value{int64(2), "second", "ok"}, dest)
		require.ErrorIs(t, drvRows.Next(dest), io.EOF)
		require.ErrorIs(t, drvRows.Next(dest), io.EOF)
		require.NoError(t, drvRows.Close())

		emptyRows, err := s.QueryContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: int64(999)}})
		require.NoError(t, err)
		require.ErrorIs(t, emptyRows.Next(dest), io.EOF)
		require.Equal(t, []string{"id", "name", "extra"}, emptyRows.Columns())
		require.ErrorIs(t, emptyRows.Next(dest), io.EOF)
		require.NoError(t, emptyRows.Close())
	})

	t.Run("cross_connection_select_star_add_column", func(t *testing.T) {
		db, err := sql.Open("turso", filepath.Join(t.TempDir(), "cross_conn_schema.db"))
		require.NoError(t, err)
		defer db.Close()
		db.SetMaxOpenConns(2)

		mustExec(t, db, "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
		mustExec(t, db, "INSERT INTO items (id, name) VALUES (1, 'alpha')")

		ctx := context.Background()
		connA, err := db.Conn(ctx)
		require.NoError(t, err)
		defer connA.Close()
		connB, err := db.Conn(ctx)
		require.NoError(t, err)
		defer connB.Close()

		stmt, err := connA.PrepareContext(ctx, "SELECT * FROM items WHERE id = ?")
		require.NoError(t, err)
		defer stmt.Close()

		_, err = connB.ExecContext(ctx, "ALTER TABLE items ADD COLUMN extra TEXT DEFAULT 'cross'")
		require.NoError(t, err)

		// Verify Columns() + Close() without Next() already reflects the new column.
		r, err := stmt.QueryContext(ctx, 1)
		require.NoError(t, err)
		cols, err := r.Columns()
		require.NoError(t, err)
		require.Equal(t, []string{"id", "name", "extra"}, cols)
		require.NoError(t, r.Close())

		var id int
		var name, extra string
		require.NoError(t, stmt.QueryRowContext(ctx, 1).Scan(&id, &name, &extra))
		require.Equal(t, 1, id)
		require.Equal(t, "alpha", name)
		require.Equal(t, "cross", extra)
	})

	t.Run("explicit_columns_drop_column_missing", func(t *testing.T) {
		db := openMemSingleConn(t)
		mustExec(t, db, "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
		mustExec(t, db, "INSERT INTO items (id, name) VALUES (1, 'alpha')")

		stmt, err := db.Prepare("SELECT id, name FROM items WHERE id = ?")
		require.NoError(t, err)
		defer stmt.Close()

		var id int
		var name string
		require.NoError(t, stmt.QueryRow(1).Scan(&id, &name))
		require.Equal(t, 1, id)
		require.Equal(t, "alpha", name)

		mustExec(t, db, "ALTER TABLE items DROP COLUMN name")

		_, err = stmt.Query(1)
		require.ErrorContains(t, err, "no such column")
		require.ErrorContains(t, stmt.QueryRow(1).Scan(&id, &name), "no such column")

		// Re-adding the column allows the prepared statement to recover.
		mustExec(t, db, "ALTER TABLE items ADD COLUMN name TEXT DEFAULT 'restored'")
		require.NoError(t, stmt.QueryRow(1).Scan(&id, &name))
		require.Equal(t, 1, id)
		require.Equal(t, "restored", name)
	})

	t.Run("insert_returning_star_dest_mismatch_keeps_row", func(t *testing.T) {
		ctx := context.Background()
		c := openRawConn(t)
		mustExecRaw(t, c, "CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT)")

		rawStmt, err := c.PrepareContext(ctx, "INSERT INTO items (name) VALUES (?) RETURNING *")
		require.NoError(t, err)
		defer rawStmt.Close()

		mustExecRaw(t, c, "ALTER TABLE items ADD COLUMN extra TEXT DEFAULT 'ok'")

		// A destination of the old length is an error, but it must not lose the
		// row or run the INSERT again.
		rows, err := rawStmt.(*tursoDbStatement).QueryContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: "alice"}})
		require.NoError(t, err)
		require.ErrorContains(t, rows.Next(make([]driver.Value, 2)), "expected 3 dests, got 2")
		dest := make([]driver.Value, 3)
		require.NoError(t, rows.Next(dest))
		require.Equal(t, []driver.Value{int64(1), "alice", "ok"}, dest)
		require.ErrorIs(t, rows.Next(dest), io.EOF)
		require.NoError(t, rows.Close())

		countRows, err := c.QueryContext(ctx, "SELECT COUNT(*) FROM items", nil)
		require.NoError(t, err)
		defer countRows.Close()
		require.Equal(t, []int64{1}, drainDriverInt64s(t, countRows))
	})

	// The columns must describe the rows even when the schema changes between
	// Query and Columns.
	t.Run("schema_change_between_query_and_columns", func(t *testing.T) {
		ctx := context.Background()
		db, err := sql.Open("turso", filepath.Join(t.TempDir(), "open_rows_schema.db"))
		require.NoError(t, err)
		defer db.Close()
		mustExec(t, db, "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
		mustExec(t, db, "INSERT INTO items (id, name) VALUES (1, 'alpha'), (2, 'beta')")

		reader, err := db.Conn(ctx)
		require.NoError(t, err)
		defer reader.Close()
		writer, err := db.Conn(ctx)
		require.NoError(t, err)
		defer writer.Close()
		stmt, err := reader.PrepareContext(ctx, "SELECT * FROM items ORDER BY id")
		require.NoError(t, err)
		defer stmt.Close()

		rows, err := stmt.QueryContext(ctx)
		require.NoError(t, err)
		_, err = writer.ExecContext(ctx, "ALTER TABLE items ADD COLUMN extra TEXT DEFAULT 'x'")
		require.NoError(t, err)
		cols, err := rows.Columns()
		require.NoError(t, err)
		require.Equal(t, []string{"id", "name"}, cols)
		require.Equal(t, []string{"1:alpha", "2:beta"}, drainIDNames(t, rows))

		rows, err = stmt.QueryContext(ctx)
		require.NoError(t, err)
		defer rows.Close()
		cols, err = rows.Columns()
		require.NoError(t, err)
		require.Equal(t, []string{"id", "name", "extra"}, cols)
	})
}

// This test wraps package-level C function pointers and must not run in parallel.
func TestQueryFirstStepErrorReleasesStatement(t *testing.T) {
	ctx := context.Background()
	c := openRawConn(t)
	origDeinit := c_turso_statement_deinit
	t.Cleanup(func() { c_turso_statement_deinit = origDeinit })
	var deinits atomic.Int64
	c_turso_statement_deinit = func(self TursoStatement) {
		deinits.Add(1)
		origDeinit(self)
	}

	const query = "SELECT abs(?)"
	_, err := c.QueryContext(ctx, query, []driver.NamedValue{{Ordinal: 1, Value: int64(math.MinInt64)}})
	require.ErrorContains(t, err, "integer overflow")
	require.Equal(t, int64(1), deinits.Load())

	rows, err := c.QueryContext(ctx, query, []driver.NamedValue{{Ordinal: 1, Value: int64(-1)}})
	require.NoError(t, err)
	require.Equal(t, []int64{1}, drainDriverInt64s(t, rows))
	require.NoError(t, rows.Close())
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

func drainInts(t *testing.T, rows *sql.Rows) []int {
	t.Helper()
	defer rows.Close()
	var got []int
	for rows.Next() {
		var x int
		require.NoError(t, rows.Scan(&x))
		got = append(got, x)
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	return got
}

func drainStrings(t *testing.T, rows *sql.Rows) []string {
	t.Helper()
	defer rows.Close()
	var got []string
	for rows.Next() {
		var s string
		require.NoError(t, rows.Scan(&s))
		got = append(got, s)
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	return got
}

func drainIDNames(t *testing.T, rows *sql.Rows) []string {
	t.Helper()
	defer rows.Close()
	var got []string
	for rows.Next() {
		var id int
		var name string
		require.NoError(t, rows.Scan(&id, &name))
		got = append(got, fmt.Sprintf("%d:%s", id, name))
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	return got
}

func drainDriverInt64s(t *testing.T, r driver.Rows) []int64 {
	t.Helper()
	dest := make([]driver.Value, 1)
	var got []int64
	for {
		err := r.Next(dest)
		if err == io.EOF {
			return got
		}
		require.NoError(t, err)
		got = append(got, dest[0].(int64))
	}
}
