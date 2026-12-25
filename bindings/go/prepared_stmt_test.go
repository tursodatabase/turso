package turso

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"io"
	"math"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestPreparedStmtNoRecompile verifies that preparing a statement once and
// executing or querying it repeatedly does not recompile the SQL on every call
// (regression test for GitHub issue #13304).
//
// This test wraps package-level C function pointers and must not run in parallel.
func TestPreparedStmtNoRecompile(t *testing.T) {
	origPrepareSingle := c_turso_connection_prepare_single
	origPrepareFirst := c_turso_connection_prepare_first
	origReset := c_turso_statement_reset
	origDeinit := c_turso_statement_deinit
	t.Cleanup(func() {
		c_turso_connection_prepare_single = origPrepareSingle
		c_turso_connection_prepare_first = origPrepareFirst
		c_turso_statement_reset = origReset
		c_turso_statement_deinit = origDeinit
	})

	var prepareSingleCalls, prepareFirstCalls, resetCalls, deinitCalls atomic.Int64

	c_turso_connection_prepare_single = func(self TursoConnection, sqlStr string, statement **turso_statement_t, errorOptOut **byte) turso_status_code_t {
		prepareSingleCalls.Add(1)
		return origPrepareSingle(self, sqlStr, statement, errorOptOut)
	}
	c_turso_connection_prepare_first = func(self TursoConnection, sqlStr string, statement **turso_statement_t, tailIdx *uintptr, errorOptOut **byte) turso_status_code_t {
		prepareFirstCalls.Add(1)
		return origPrepareFirst(self, sqlStr, statement, tailIdx, errorOptOut)
	}
	c_turso_statement_reset = func(self TursoStatement, errorOptOut **byte) turso_status_code_t {
		resetCalls.Add(1)
		return origReset(self, errorOptOut)
	}
	c_turso_statement_deinit = func(self TursoStatement) {
		deinitCalls.Add(1)
		origDeinit(self)
	}

	totalPrepares := func() int64 { return prepareSingleCalls.Load() + prepareFirstCalls.Load() }
	resetCounts := func() {
		prepareSingleCalls.Store(0)
		prepareFirstCalls.Store(0)
		resetCalls.Store(0)
		deinitCalls.Store(0)
	}

	t.Run("Exec", func(t *testing.T) {
		db := openMemSingleConn(t)
		mustExec(t, db, "CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT)")

		resetCounts()
		stmt, err := db.Prepare("INSERT INTO items (name) VALUES (?)")
		require.NoError(t, err)
		defer stmt.Close()

		require.Equal(t, int64(1), totalPrepares(), "Prepare should compile the SQL exactly once")
		require.Equal(t, int64(0), resetCalls.Load(), "freshly prepared statement must not reset before execution")

		for i := 0; i < 5; i++ {
			res, err := stmt.Exec(fmt.Sprintf("item-%d", i))
			require.NoError(t, err)
			lastID, err := res.LastInsertId()
			require.NoError(t, err)
			require.Equal(t, int64(i+1), lastID)
			affected, err := res.RowsAffected()
			require.NoError(t, err)
			require.Equal(t, int64(1), affected)
		}
		require.Equal(t, int64(1), totalPrepares(), "repeated stmt.Exec calls must not recompile SQL")
		require.Equal(t, int64(5), resetCalls.Load(), "each normal stmt.Exec must reset once, not twice")

		rows, err := db.Query("SELECT id, name FROM items ORDER BY id")
		require.NoError(t, err)
		require.Equal(t, []string{"1:item-0", "2:item-1", "3:item-2", "4:item-3", "5:item-4"}, drainIDNames(t, rows))
	})

	t.Run("Query", func(t *testing.T) {
		db := openMemSingleConn(t)
		mustExec(t, db, "CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT)")
		for i := 0; i < 5; i++ {
			mustExec(t, db, "INSERT INTO items (name) VALUES (?)", fmt.Sprintf("item-%d", i))
		}

		resetCounts()
		stmt, err := db.Prepare("SELECT id, name FROM items WHERE id = ?")
		require.NoError(t, err)
		defer stmt.Close()

		require.Equal(t, int64(1), totalPrepares(), "Prepare should compile the SQL exactly once")
		require.Equal(t, int64(0), resetCalls.Load(), "freshly prepared statement must not reset before execution")

		for i := 1; i <= 5; i++ {
			rows, err := stmt.Query(i)
			require.NoError(t, err)
			require.Equal(t, []string{fmt.Sprintf("%d:item-%d", i, i-1)}, drainIDNames(t, rows))
		}
		require.Equal(t, int64(1), totalPrepares(), "repeated stmt.Query calls must not recompile SQL")
		require.Equal(t, int64(5), resetCalls.Load(), "each normal stmt.Query+rows.Close must reset once, not twice")
	})

	t.Run("OverlappingRowsFallback", func(t *testing.T) {
		ctx := context.Background()
		c := openRawConn(t)
		mustExecRaw(t, c, "CREATE TABLE t (x INTEGER)")
		mustExecRaw(t, c, "INSERT INTO t (x) VALUES (10), (20), (30)")

		// 1. Overlapping QueryContext compiles one standalone fallback without
		//    truncating rows1; deferred Stmt.Close works in both close orders.
		for _, order := range []string{"rows1_then_rows2", "rows2_then_rows1"} {
			t.Run(order, func(t *testing.T) {
				resetCounts()
				rawStmt, err := c.PrepareContext(ctx, "SELECT x FROM t WHERE x >= ? ORDER BY x")
				require.NoError(t, err)
				s := rawStmt.(*tursoDbStatement)

				rows1, err := s.QueryContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: int64(10)}})
				require.NoError(t, err)
				require.Equal(t, int64(1), totalPrepares())
				require.Equal(t, int64(0), resetCalls.Load(), "first QueryContext on fresh stmt needs no pre-bind reset")

				dest := make([]driver.Value, 1)
				require.NoError(t, rows1.Next(dest))
				require.Equal(t, int64(10), dest[0])

				rows2, err := s.QueryContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: int64(20)}})
				require.NoError(t, err)
				require.Equal(t, int64(2), totalPrepares(), "overlapping QueryContext must prepare 1 standalone fallback statement")
				require.Equal(t, int64(0), resetCalls.Load(), "overlapping fallback must not reset active rows1")

				require.NoError(t, s.Close())
				require.Equal(t, int64(0), deinitCalls.Load(), "stmt.Close must defer deinit while rows1 is active")

				first, second := rows1, rows2
				if order == "rows2_then_rows1" {
					first, second = rows2, rows1
				}
				require.Equal(t, []int64{20, 30}, drainDriverInt64s(t, first))
				require.NoError(t, first.Close())
				require.Equal(t, int64(1), resetCalls.Load())
				require.Equal(t, int64(1), deinitCalls.Load())

				require.Equal(t, []int64{20, 30}, drainDriverInt64s(t, second))
				require.NoError(t, second.Close())
				require.Equal(t, int64(2), resetCalls.Load())
				require.Equal(t, int64(2), deinitCalls.Load())
			})
		}

		// 2. After rows1 closes (while rows2 stays open), next QueryContext reuses s.stmt.
		resetCounts()
		rawStmt, err := c.PrepareContext(ctx, "SELECT x FROM t WHERE x >= ? ORDER BY x")
		require.NoError(t, err)
		defer rawStmt.Close()
		s := rawStmt.(*tursoDbStatement)

		dest := make([]driver.Value, 1)
		rows1, err := s.QueryContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: int64(10)}})
		require.NoError(t, err)
		require.NoError(t, rows1.Next(dest))
		require.Equal(t, int64(10), dest[0])

		rows2, err := s.QueryContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: int64(20)}})
		require.NoError(t, err)
		require.Equal(t, int64(2), totalPrepares())

		require.NoError(t, rows1.Close())
		rows3, err := s.QueryContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: int64(30)}})
		require.NoError(t, err)
		require.Equal(t, int64(2), totalPrepares(), "reusing s after rows1 closes must not recompile")

		require.Equal(t, []int64{30}, drainDriverInt64s(t, rows3))
		require.NoError(t, rows3.Close())
		require.Equal(t, []int64{20, 30}, drainDriverInt64s(t, rows2))
		require.NoError(t, rows2.Close())

		// 3. ExecContext while rows1 is open uses a standalone fallback and preserves rows1.
		resetCounts()
		selRaw, err := c.PrepareContext(ctx, "SELECT x FROM t WHERE x >= ? ORDER BY x")
		require.NoError(t, err)
		defer selRaw.Close()
		selStmt := selRaw.(*tursoDbStatement)

		r1, err := selStmt.QueryContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: int64(10)}})
		require.NoError(t, err)
		require.NoError(t, r1.Next(dest))
		require.Equal(t, int64(10), dest[0])

		_, err = selStmt.ExecContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: int64(20)}})
		require.NoError(t, err)
		require.Equal(t, int64(2), totalPrepares(), "ExecContext over open rows must use standalone fallback")
		require.Equal(t, int64(1), resetCalls.Load(), "standalone ExecContext must reset its fallback handle once")
		require.Equal(t, int64(1), deinitCalls.Load(), "standalone ExecContext must deinit its fallback handle once")

		require.Equal(t, []int64{20, 30}, drainDriverInt64s(t, r1))
		require.NoError(t, r1.Close())
	})

	t.Run("SingleStmtWithTrailingAndLeadingSyntax", func(t *testing.T) {
		cases := []struct {
			name string
			sql  string
		}{
			{"trailing_semicolon", "INSERT INTO items (val) VALUES (?);"},
			{"trailing_whitespace", "INSERT INTO items (val) VALUES (?)   \n\t "},
			{"trailing_line_comment", "INSERT INTO items (val) VALUES (?); -- trailing comment"},
			{"trailing_block_comment", "INSERT INTO items (val) VALUES (?); /* block comment */"},
			{"trailing_utf8_comment", "INSERT INTO items (val) VALUES (?); -- 🦀"},
			{"leading_semicolons", ";;; INSERT INTO items (val) VALUES (?)"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				db := openMemSingleConn(t)
				mustExec(t, db, "CREATE TABLE items (val INTEGER)")

				resetCounts()
				stmt, err := db.Prepare(tc.sql)
				require.NoError(t, err)
				defer stmt.Close()

				require.Equal(t, int64(1), totalPrepares(), "Prepare should compile once")
				for _, v := range []int{10, 20, 30} {
					_, err := stmt.Exec(v)
					require.NoError(t, err)
				}
				require.Equal(t, int64(1), totalPrepares(), "single statement must stay on cached path")

				rows, err := db.Query("SELECT val FROM items ORDER BY val")
				require.NoError(t, err)
				require.Equal(t, []int{10, 20, 30}, drainInts(t, rows))
			})
		}
	})
}

func TestPreparedStmtMultiStatementAndEmptySQL(t *testing.T) {
	t.Run("multi_statement_ddl", func(t *testing.T) {
		db := openMemSingleConn(t)
		stmt, err := db.Prepare("CREATE TABLE a(x INTEGER); CREATE TABLE b(y INTEGER)")
		require.NoError(t, err)

		_, err = stmt.Exec()
		require.NoError(t, err)
		require.NoError(t, stmt.Close())

		mustExec(t, db, "INSERT INTO a VALUES (1)")
		mustExec(t, db, "INSERT INTO b VALUES (2)")
		var x, y int
		require.NoError(t, db.QueryRow("SELECT x FROM a").Scan(&x))
		require.NoError(t, db.QueryRow("SELECT y FROM b").Scan(&y))
		require.Equal(t, 1, x)
		require.Equal(t, 2, y)
	})

	t.Run("multi_statement_dependent_create_and_insert", func(t *testing.T) {
		db := openMemSingleConn(t)
		stmt, err := db.Prepare("CREATE TABLE a(x INTEGER); INSERT INTO a VALUES (1)")
		require.NoError(t, err)
		defer stmt.Close()

		res, err := stmt.Exec()
		require.NoError(t, err)
		affected, err := res.RowsAffected()
		require.NoError(t, err)
		require.Equal(t, int64(1), affected)

		var x int
		require.NoError(t, db.QueryRow("SELECT x FROM a").Scan(&x))
		require.Equal(t, 1, x)
	})

	t.Run("multi_statement_with_params_repeated_exec", func(t *testing.T) {
		db := openMemSingleConn(t)
		mustExec(t, db, "CREATE TABLE t (x INTEGER)")

		stmt, err := db.Prepare("INSERT INTO t VALUES (?); INSERT INTO t VALUES (99)")
		require.NoError(t, err)
		defer stmt.Close()

		for _, arg := range []int{10, 20} {
			res, err := stmt.Exec(arg)
			require.NoError(t, err)
			affected, err := res.RowsAffected()
			require.NoError(t, err)
			require.Equal(t, int64(2), affected)
		}

		rows, err := db.Query("SELECT x FROM t ORDER BY rowid")
		require.NoError(t, err)
		require.Equal(t, []int{10, 99, 20, 99}, drainInts(t, rows))
	})

	t.Run("multi_statement_query_runs_first_statement", func(t *testing.T) {
		db := openMemSingleConn(t)
		stmt, err := db.Prepare("SELECT 1; SELECT 2")
		require.NoError(t, err)
		defer stmt.Close()

		rows, err := stmt.Query()
		require.NoError(t, err)
		require.Equal(t, []int{1}, drainInts(t, rows))
	})

	t.Run("multi_statement_utf8", func(t *testing.T) {
		db := openMemSingleConn(t)
		mustExec(t, db, "CREATE TABLE u (s TEXT)")

		stmt, err := db.Prepare("INSERT INTO u VALUES ('é'); INSERT INTO u VALUES ('ü')")
		require.NoError(t, err)
		defer stmt.Close()

		res, err := stmt.Exec()
		require.NoError(t, err)
		affected, err := res.RowsAffected()
		require.NoError(t, err)
		require.Equal(t, int64(2), affected)

		rows, err := db.Query("SELECT s FROM u ORDER BY rowid")
		require.NoError(t, err)
		require.Equal(t, []string{"é", "ü"}, drainStrings(t, rows))
	})

	t.Run("multi_statement_close_idempotent_and_closed_exec_errors", func(t *testing.T) {
		db := openMemSingleConn(t)
		stmt, err := db.Prepare("SELECT 1; SELECT 2")
		require.NoError(t, err)
		require.NoError(t, stmt.Close())
		require.NoError(t, stmt.Close(), "second Close() must be idempotent")
		_, err = stmt.Exec()
		require.Error(t, err)

		ctx := context.Background()
		c := openRawConn(t)
		rawStmt, err := c.PrepareContext(ctx, "SELECT 1; SELECT 2")
		require.NoError(t, err)
		s := rawStmt.(*tursoDbStatement)
		require.Nil(t, s.stmt)
		require.NoError(t, s.Close())
		require.NoError(t, s.Close())
		_, err = s.ExecContext(ctx, nil)
		require.ErrorIs(t, err, ErrTursoStmtClosed)
		_, err = s.QueryContext(ctx, nil)
		require.ErrorIs(t, err, ErrTursoStmtClosed)
	})

	t.Run("multi_statement_second_statement_error", func(t *testing.T) {
		db := openMemSingleConn(t)
		stmt, err := db.Prepare("CREATE TABLE a(x INTEGER); SELECT * FROM missing_table")
		require.NoError(t, err)
		defer stmt.Close()

		_, err = stmt.Exec()
		require.ErrorContains(t, err, "no such table")

		// First statement ran and connection remains healthy.
		mustExec(t, db, "INSERT INTO a VALUES (42)")
		var x int
		require.NoError(t, db.QueryRow("SELECT x FROM a").Scan(&x))
		require.Equal(t, 42, x)
	})

	t.Run("empty_whitespace_comment_semicolon_only_prepare_error", func(t *testing.T) {
		db := openMemSingleConn(t)
		cases := []struct {
			name string
			sql  string
		}{
			{"empty", ""},
			{"whitespace", "   \n\t  "},
			{"line_comment", "-- just a comment"},
			{"block_comment", "/* just a comment */"},
			{"semicolons", ";;;"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := db.Prepare(tc.sql)
				require.ErrorContains(t, err, "contains no statements")
			})
		}
	})
}

func TestPreparedStmtOverlappingUsage(t *testing.T) {
	setupTable := func(t *testing.T) *sql.DB {
		t.Helper()
		db := openMemSingleConn(t)
		mustExec(t, db, "CREATE TABLE t (x INTEGER)")
		mustExec(t, db, "INSERT INTO t (x) VALUES (10), (20), (30)")
		return db
	}

	assertSimultaneous := func(t *testing.T, st *sql.Stmt) {
		t.Helper()
		r1, err := st.Query(10)
		require.NoError(t, err)
		r2, err := st.Query(20)
		require.NoError(t, err)
		require.Equal(t, []int{10, 20, 30}, drainInts(t, r1))
		require.Equal(t, []int{20, 30}, drainInts(t, r2))
	}

	t.Run("tx_simultaneous_queries", func(t *testing.T) {
		db := setupTable(t)
		tx, err := db.Begin()
		require.NoError(t, err)
		defer tx.Rollback()
		st, err := tx.Prepare("SELECT x FROM t WHERE x >= ? ORDER BY x")
		require.NoError(t, err)
		defer st.Close()

		assertSimultaneous(t, st)
		require.NoError(t, tx.Commit())
	})

	t.Run("tx_nested_query_row_and_exec_inside_rows_loop", func(t *testing.T) {
		db := setupTable(t)
		tx, err := db.Begin()
		require.NoError(t, err)
		defer tx.Rollback()
		st, err := tx.Prepare("SELECT x FROM t WHERE x >= ? ORDER BY x")
		require.NoError(t, err)
		defer st.Close()

		r1, err := st.Query(10)
		require.NoError(t, err)
		var outer, inner []int
		for r1.Next() {
			var x, y int
			require.NoError(t, r1.Scan(&x))
			outer = append(outer, x)
			require.NoError(t, st.QueryRow(x).Scan(&y))
			inner = append(inner, y)
			_, err := st.Exec(x)
			require.NoError(t, err)
		}
		require.NoError(t, r1.Err())
		require.NoError(t, r1.Close())
		require.Equal(t, []int{10, 20, 30}, outer)
		require.Equal(t, []int{10, 20, 30}, inner)
		require.NoError(t, tx.Commit())
	})

	t.Run("conn_overlapping_queries", func(t *testing.T) {
		db := setupTable(t)
		ctx := context.Background()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		st, err := conn.PrepareContext(ctx, "SELECT x FROM t WHERE x >= ? ORDER BY x")
		require.NoError(t, err)
		defer st.Close()

		assertSimultaneous(t, st)
	})

	t.Run("tx_stmt_overlapping_queries", func(t *testing.T) {
		db := setupTable(t)
		dbStmt, err := db.Prepare("SELECT x FROM t WHERE x >= ? ORDER BY x")
		require.NoError(t, err)
		defer dbStmt.Close()
		tx, err := db.Begin()
		require.NoError(t, err)
		defer tx.Rollback()
		txStmt := tx.Stmt(dbStmt)
		defer txStmt.Close()

		assertSimultaneous(t, txStmt)
		require.NoError(t, txStmt.Close())
		require.NoError(t, tx.Commit())
	})
}

func TestPreparedStmtBindingsAndCounters(t *testing.T) {
	t.Run("positional_and_null_rebinding", func(t *testing.T) {
		db := openMemSingleConn(t)
		mustExec(t, db, "CREATE TABLE kv (id INTEGER PRIMARY KEY AUTOINCREMENT, k TEXT, v TEXT, b BLOB)")

		ins, err := db.Prepare("INSERT INTO kv (k, v, b) VALUES (?, ?, ?)")
		require.NoError(t, err)
		defer ins.Close()

		inputs := [][]any{
			{"first", "val1", []byte("blob1")},
			{"second", nil, nil},
			{"third", "val3", []byte("blob3")},
		}
		for i, args := range inputs {
			res, err := ins.Exec(args...)
			require.NoError(t, err)
			id, err := res.LastInsertId()
			require.NoError(t, err)
			affected, err := res.RowsAffected()
			require.NoError(t, err)
			require.Equal(t, int64(i+1), id)
			require.Equal(t, int64(1), affected)
		}

		sel, err := db.Prepare("SELECT k, v, b FROM kv WHERE id = ?")
		require.NoError(t, err)
		defer sel.Close()

		var k string
		var v sql.NullString
		var b []byte

		require.NoError(t, sel.QueryRow(1).Scan(&k, &v, &b))
		require.Equal(t, "first", k)
		require.Equal(t, sql.NullString{String: "val1", Valid: true}, v)
		require.Equal(t, []byte("blob1"), b)

		b = []byte("non-nil-sentinel")
		require.NoError(t, sel.QueryRow(2).Scan(&k, &v, &b))
		require.Equal(t, "second", k)
		require.False(t, v.Valid)
		require.Nil(t, b)

		require.NoError(t, sel.QueryRow(3).Scan(&k, &v, &b))
		require.Equal(t, "third", k)
		require.Equal(t, sql.NullString{String: "val3", Valid: true}, v)
		require.Equal(t, []byte("blob3"), b)
	})

	t.Run("named_args_and_rows_affected", func(t *testing.T) {
		db := openMemSingleConn(t)
		mustExec(t, db, "CREATE TABLE kv (id INTEGER PRIMARY KEY AUTOINCREMENT, k TEXT, v TEXT)")
		mustExec(t, db, "INSERT INTO kv (k, v) VALUES ('first', 'initial'), ('second', 'other')")

		upd, err := db.Prepare("UPDATE kv SET v = :val WHERE k = :key")
		require.NoError(t, err)
		defer upd.Close()

		execAffected := func(args ...any) int64 {
			t.Helper()
			res, err := upd.Exec(args...)
			require.NoError(t, err)
			n, err := res.RowsAffected()
			require.NoError(t, err)
			return n
		}

		require.Equal(t, int64(1), execAffected(sql.Named("key", "first"), sql.Named("val", "updated")))
		var v sql.NullString
		require.NoError(t, db.QueryRow("SELECT v FROM kv WHERE k = ?", "first").Scan(&v))
		require.Equal(t, sql.NullString{String: "updated", Valid: true}, v)

		require.Equal(t, int64(0), execAffected(sql.Named("key", "missing"), sql.Named("val", "nope")))

		// Rebind named param to NULL.
		require.Equal(t, int64(1), execAffected(sql.Named("key", "first"), sql.Named("val", nil)))
		require.NoError(t, db.QueryRow("SELECT v FROM kv WHERE k = ?", "first").Scan(&v))
		require.False(t, v.Valid)
	})

	t.Run("binding_and_statement_kind_variety", func(t *testing.T) {
		db := openMemSingleConn(t)
		mustExec(t, db, "CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, a ANY, b TEXT)")

		// @name and $name prefixes.
		atDollarStmt, err := db.Prepare("INSERT INTO items (a, b) VALUES (@val, $label)")
		require.NoError(t, err)
		defer atDollarStmt.Close()
		_, err = atDollarStmt.Exec(sql.Named("label", "lbl1"), sql.Named("val", 101))
		require.NoError(t, err)
		_, err = atDollarStmt.Exec(sql.Named("val", 202), sql.Named("label", "lbl2"))
		require.NoError(t, err)

		var gotA int64
		var gotB string
		require.NoError(t, db.QueryRow("SELECT a, b FROM items WHERE b = 'lbl1'").Scan(&gotA, &gotB))
		require.Equal(t, int64(101), gotA)
		require.NoError(t, db.QueryRow("SELECT a, b FROM items WHERE b = 'lbl2'").Scan(&gotA, &gotB))
		require.Equal(t, int64(202), gotA)

		// Repeated named placeholder (:x used twice) and mixed positional + named.
		repeatStmt, err := db.Prepare("SELECT :x, :x + 1")
		require.NoError(t, err)
		defer repeatStmt.Close()
		var r1, r2 int64
		for _, x := range []int64{7, 41} {
			require.NoError(t, repeatStmt.QueryRow(sql.Named("x", x)).Scan(&r1, &r2))
			require.Equal(t, x, r1)
			require.Equal(t, x+1, r2)
		}

		mixedStmt, err := db.Prepare("SELECT ?, :tag")
		require.NoError(t, err)
		defer mixedStmt.Close()
		var p1 int64
		var p2 string
		require.NoError(t, mixedStmt.QueryRow(10, sql.Named("tag", "alpha")).Scan(&p1, &p2))
		require.Equal(t, int64(10), p1)
		require.Equal(t, "alpha", p2)
		require.NoError(t, mixedStmt.QueryRow(20, sql.Named("tag", "beta")).Scan(&p1, &p2))
		require.Equal(t, int64(20), p1)
		require.Equal(t, "beta", p2)

		// Changing bound Go types across executions on the same prepared statement.
		typeStmt, err := db.Prepare("SELECT ?")
		require.NoError(t, err)
		defer typeStmt.Close()
		now := time.Date(2026, 5, 1, 12, 34, 56, 0, time.UTC)
		for _, tc := range []struct{ in, want any }{
			{int64(42), int64(42)},
			{3.5, 3.5},
			{"hello", "hello"},
			{[]byte{1, 2, 3}, []byte{1, 2, 3}},
			{now, now.Format(time.RFC3339Nano)},
			{nil, nil},
		} {
			var out any
			require.NoError(t, typeStmt.QueryRow(tc.in).Scan(&out))
			require.Equal(t, tc.want, out)
		}

		// Empty result sets interleaved with non-empty results.
		emptyStmt, err := db.Prepare("SELECT b FROM items WHERE b = ?")
		require.NoError(t, err)
		defer emptyStmt.Close()
		rows, err := emptyStmt.Query("does-not-exist")
		require.NoError(t, err)
		require.Empty(t, drainStrings(t, rows))
		require.NoError(t, emptyStmt.QueryRow("lbl1").Scan(&gotB))
		require.Equal(t, "lbl1", gotB)
		rows, err = emptyStmt.Query("still-missing")
		require.NoError(t, err)
		require.Empty(t, drainStrings(t, rows))

		// SELECT via stmt.Exec().
		selExecStmt, err := db.Prepare("SELECT a, b FROM items WHERE b = ?")
		require.NoError(t, err)
		defer selExecStmt.Close()
		for _, lbl := range []string{"lbl1", "lbl2"} {
			res, err := selExecStmt.Exec(lbl)
			require.NoError(t, err)
			n, err := res.RowsAffected()
			require.NoError(t, err)
			require.Equal(t, int64(0), n)
		}

		// UPDATE and DELETE via stmt.Query().
		updQueryStmt, err := db.Prepare("UPDATE items SET b = ? WHERE b = ?")
		require.NoError(t, err)
		defer updQueryStmt.Close()
		for _, pair := range [][2]string{{"lbl1-updated", "lbl1"}, {"lbl2-updated", "lbl2"}} {
			rows, err := updQueryStmt.Query(pair[0], pair[1])
			require.NoError(t, err)
			require.False(t, rows.Next())
			require.NoError(t, rows.Err())
			require.NoError(t, rows.Close())
		}

		var cnt int
		require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM items WHERE b IN ('lbl1-updated', 'lbl2-updated')").Scan(&cnt))
		require.Equal(t, 2, cnt)

		delQueryStmt, err := db.Prepare("DELETE FROM items WHERE b = ?")
		require.NoError(t, err)
		defer delQueryStmt.Close()
		for _, lbl := range []string{"lbl1-updated", "lbl2-updated"} {
			rows, err := delQueryStmt.Query(lbl)
			require.NoError(t, err)
			require.False(t, rows.Next())
			require.NoError(t, rows.Err())
			require.NoError(t, rows.Close())
		}
		require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM items").Scan(&cnt))
		require.Equal(t, 0, cnt)
	})

	t.Run("more_than_16_params_heap_fallback", func(t *testing.T) {
		db := openMemSingleConn(t)

		const nParams = 20 // exceeds the 16-slot stack posBuf in resolveArgPositions
		colDefs := make([]string, nParams)
		colNames := make([]string, nParams)
		placeholders := make([]string, nParams)
		firstArgs := make([]any, nParams)
		secondArgs := make([]any, nParams)
		for i := 0; i < nParams; i++ {
			colNames[i] = fmt.Sprintf("c%d", i+1)
			colDefs[i] = fmt.Sprintf("c%d INTEGER", i+1)
			placeholders[i] = "?"
			firstArgs[i] = int64(100 + i)
			secondArgs[i] = int64(200 + i)
		}
		mustExec(t, db, fmt.Sprintf("CREATE TABLE wide (%s)", strings.Join(colDefs, ", ")))

		insStmt, err := db.Prepare(fmt.Sprintf(
			"INSERT INTO wide (%s) VALUES (%s)",
			strings.Join(colNames, ", "), strings.Join(placeholders, ", "),
		))
		require.NoError(t, err)
		defer insStmt.Close()

		for _, args := range [][]any{firstArgs, secondArgs} {
			res, err := insStmt.Exec(args...)
			require.NoError(t, err)
			n, err := res.RowsAffected()
			require.NoError(t, err)
			require.Equal(t, int64(1), n)
		}

		rows, err := db.Query(fmt.Sprintf("SELECT %s FROM wide ORDER BY c1", strings.Join(colNames, ", ")))
		require.NoError(t, err)
		defer rows.Close()
		for _, wantArgs := range [][]any{firstArgs, secondArgs} {
			require.True(t, rows.Next())
			got := make([]int64, nParams)
			dest := make([]any, nParams)
			for i := range got {
				dest[i] = &got[i]
			}
			require.NoError(t, rows.Scan(dest...))
			for i := 0; i < nParams; i++ {
				require.Equal(t, wantArgs[i], got[i])
			}
		}
		require.False(t, rows.Next())
		require.NoError(t, rows.Err())

		selStmt, err := db.Prepare("SELECT " + strings.Join(placeholders, ", "))
		require.NoError(t, err)
		defer selStmt.Close()
		for _, wantArgs := range [][]any{firstArgs, secondArgs} {
			got := make([]int64, nParams)
			dest := make([]any, nParams)
			for i := range got {
				dest[i] = &got[i]
			}
			require.NoError(t, selStmt.QueryRow(wantArgs...).Scan(dest...))
			for i := 0; i < nParams; i++ {
				require.Equal(t, wantArgs[i], got[i])
			}
		}
	})
}

func TestPreparedStmtErrorRecovery(t *testing.T) {
	t.Run("exec_constraint_error", func(t *testing.T) {
		db := openMemSingleConn(t)
		mustExec(t, db, "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT UNIQUE NOT NULL)")

		stmt, err := db.Prepare("INSERT INTO users (id, email) VALUES (?, ?)")
		require.NoError(t, err)
		defer stmt.Close()

		_, err = stmt.Exec(1, "alice@example.com")
		require.NoError(t, err)
		_, err = stmt.Exec(2, "alice@example.com")
		require.ErrorIs(t, err, ErrTursoConstraint)

		res, err := stmt.Exec(2, "bob@example.com")
		require.NoError(t, err)
		n, err := res.RowsAffected()
		require.NoError(t, err)
		require.Equal(t, int64(1), n)

		var email string
		require.NoError(t, db.QueryRow("SELECT email FROM users WHERE id = 2").Scan(&email))
		require.Equal(t, "bob@example.com", email)
	})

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

	t.Run("bind_validation_and_active_rows_preservation", func(t *testing.T) {
		ctx := context.Background()
		c := openRawConn(t)
		mustExecRaw(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)")
		mustExecRaw(t, c, "INSERT INTO t (id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c')")

		rawStmt, err := c.PrepareContext(ctx, "SELECT id, name FROM t WHERE id >= :min AND name != :skip ORDER BY id")
		require.NoError(t, err)
		defer rawStmt.Close()
		s := rawStmt.(*tursoDbStatement)

		rows, err := s.QueryContext(ctx, []driver.NamedValue{
			{Name: "min", Value: int64(1)},
			{Name: "skip", Value: "none"},
		})
		require.NoError(t, err)
		dest := make([]driver.Value, 2)
		require.NoError(t, rows.Next(dest))
		require.Equal(t, []driver.Value{int64(1), "a"}, dest)

		_, err = s.QueryContext(ctx, []driver.NamedValue{{Name: "min", Value: int64(2)}, {Name: "unknown", Value: "x"}})
		require.ErrorContains(t, err, "unknown named parameter")
		_, err = s.QueryContext(ctx, []driver.NamedValue{{Name: "min", Value: int64(2)}})
		require.ErrorContains(t, err, "got 1 args, want 2")

		// Active open rows must NOT have been truncated or detached.
		require.NoError(t, rows.Next(dest))
		require.Equal(t, []driver.Value{int64(2), "b"}, dest)
		require.NoError(t, rows.Next(dest))
		require.Equal(t, []driver.Value{int64(3), "c"}, dest)
		require.ErrorIs(t, rows.Next(dest), io.EOF)
		require.NoError(t, rows.Close())

		rows2, err := s.QueryContext(ctx, []driver.NamedValue{{Name: "min", Value: int64(2)}, {Name: "skip", Value: "b"}})
		require.NoError(t, err)
		require.NoError(t, rows2.Next(dest))
		require.Equal(t, []driver.Value{int64(3), "c"}, dest)
		require.ErrorIs(t, rows2.Next(dest), io.EOF)
		require.NoError(t, rows2.Close())
	})

	t.Run("mid_bind_error_resets_and_prevents_arg_leak", func(t *testing.T) {
		origBindText := c_turso_statement_bind_positional_text
		origReset := c_turso_statement_reset
		origDeinit := c_turso_statement_deinit
		t.Cleanup(func() {
			c_turso_statement_bind_positional_text = origBindText
			c_turso_statement_reset = origReset
			c_turso_statement_deinit = origDeinit
		})

		ctx := context.Background()
		c := openRawConn(t)
		mustExecRaw(t, c, "CREATE TABLE kv (k TEXT, v TEXT)")

		rawStmt, err := c.PrepareContext(ctx, "INSERT INTO kv (k, v) VALUES (?, ?)")
		require.NoError(t, err)
		defer rawStmt.Close()
		s := rawStmt.(*tursoDbStatement)

		var failPos2 atomic.Bool
		var resetCalls, deinitCalls atomic.Int64
		failPos2.Store(true)
		c_turso_statement_bind_positional_text = func(self TursoStatement, position uintptr, value *byte, length uintptr) turso_status_code_t {
			if failPos2.Load() && position == 2 {
				return turso_status_code_t(TURSO_ERROR)
			}
			return origBindText(self, position, value, length)
		}
		c_turso_statement_reset = func(self TursoStatement, errorOptOut **byte) turso_status_code_t {
			resetCalls.Add(1)
			return origReset(self, errorOptOut)
		}
		c_turso_statement_deinit = func(self TursoStatement) {
			deinitCalls.Add(1)
			origDeinit(self)
		}

		// Reused ExecContext mid-bind error resets and clears needsReset.
		_, err = s.ExecContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: "leaked"}, {Ordinal: 2, Value: "fail"}})
		require.Error(t, err)
		require.False(t, s.needsReset)
		require.Equal(t, int64(1), resetCalls.Load())

		failPos2.Store(false)
		res, err := s.ExecContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: nil}, {Ordinal: 2, Value: "clean"}})
		require.NoError(t, err)
		n, err := res.RowsAffected()
		require.NoError(t, err)
		require.Equal(t, int64(1), n)

		qRows, err := c.QueryContext(ctx, "SELECT k, v FROM kv", nil)
		require.NoError(t, err)
		defer qRows.Close()
		dest := make([]driver.Value, 2)
		require.NoError(t, qRows.Next(dest))
		require.Nil(t, dest[0])
		require.Equal(t, "clean", dest[1])
		require.ErrorIs(t, qRows.Next(dest), io.EOF)

		// Reused QueryContext mid-bind error resets and leaves activeRows nil.
		rawSel, err := c.PrepareContext(ctx, "SELECT k, v FROM kv WHERE coalesce(k, '') = ? AND v = ?")
		require.NoError(t, err)
		defer rawSel.Close()
		sel := rawSel.(*tursoDbStatement)

		failPos2.Store(true)
		resetCalls.Store(0)
		_, err = sel.QueryContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: "leaked"}, {Ordinal: 2, Value: "fail"}})
		require.Error(t, err)
		require.Nil(t, sel.activeRows)
		require.False(t, sel.needsReset)
		require.Equal(t, int64(1), resetCalls.Load())

		failPos2.Store(false)
		selRows, err := sel.QueryContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: ""}, {Ordinal: 2, Value: "clean"}})
		require.NoError(t, err)
		require.NoError(t, selRows.Next(dest))
		require.Nil(t, dest[0])
		require.Equal(t, "clean", dest[1])

		// Standalone fallback mid-bind error on QueryContext and ExecContext while selRows is open
		// must reset and deinit the fallback without disturbing selRows.
		failPos2.Store(true)
		resetCalls.Store(0)
		deinitCalls.Store(0)
		_, err = sel.QueryContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: ""}, {Ordinal: 2, Value: "clean"}})
		require.Error(t, err)
		require.Equal(t, int64(1), resetCalls.Load())
		require.Equal(t, int64(1), deinitCalls.Load())
		require.Same(t, selRows, sel.activeRows)

		_, err = sel.ExecContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: ""}, {Ordinal: 2, Value: "clean"}})
		require.Error(t, err)
		require.Equal(t, int64(2), resetCalls.Load())
		require.Equal(t, int64(2), deinitCalls.Load())
		require.Same(t, selRows, sel.activeRows)

		failPos2.Store(false)
		require.ErrorIs(t, selRows.Next(dest), io.EOF)
		require.NoError(t, selRows.Close())

		// Unsupported Go type via database/sql leaves statement reusable.
		db := openMemSingleConn(t)
		mustExec(t, db, "CREATE TABLE items (a TEXT, b TEXT)")
		dbStmt, err := db.Prepare("INSERT INTO items (a, b) VALUES (?, ?)")
		require.NoError(t, err)
		defer dbStmt.Close()
		_, err = dbStmt.Exec("first", struct{ x int }{1})
		require.Error(t, err)
		_, err = dbStmt.Exec(nil, "second")
		require.NoError(t, err)
		var a sql.NullString
		var b string
		require.NoError(t, db.QueryRow("SELECT a, b FROM items").Scan(&a, &b))
		require.False(t, a.Valid)
		require.Equal(t, "second", b)
	})

	t.Run("reset_error_propagates_and_retries", func(t *testing.T) {
		origReset := c_turso_statement_reset
		t.Cleanup(func() { c_turso_statement_reset = origReset })

		ctx := context.Background()
		c := openRawConn(t)
		mustExecRaw(t, c, "CREATE TABLE t (x INTEGER)")
		mustExecRaw(t, c, "INSERT INTO t (x) VALUES (10), (20)")

		rawStmt, err := c.PrepareContext(ctx, "SELECT x FROM t WHERE x = ?")
		require.NoError(t, err)
		defer rawStmt.Close()
		s := rawStmt.(*tursoDbStatement)

		rows, err := s.QueryContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: int64(10)}})
		require.NoError(t, err)
		dest := make([]driver.Value, 1)
		require.NoError(t, rows.Next(dest))
		require.Equal(t, int64(10), dest[0])

		var failNextReset atomic.Bool
		var resetAttempts atomic.Int64
		failNextReset.Store(true)
		c_turso_statement_reset = func(self TursoStatement, errorOptOut **byte) turso_status_code_t {
			resetAttempts.Add(1)
			if failNextReset.Swap(false) {
				return turso_status_code_t(TURSO_ERROR)
			}
			return origReset(self, errorOptOut)
		}

		require.Error(t, rows.Close(), "rows.Close() must propagate turso_statement_reset error")
		require.True(t, s.needsReset, "needsReset must remain true after reset error")

		rows2, err := s.QueryContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: int64(20)}})
		require.NoError(t, err)
		require.Equal(t, int64(2), resetAttempts.Load(), "next QueryContext must retry reset")
		require.Equal(t, []int64{20}, drainDriverInt64s(t, rows2))
		require.NoError(t, rows2.Close())
		require.False(t, s.needsReset)

		insRaw, err := c.PrepareContext(ctx, "INSERT INTO t (x) VALUES (?)")
		require.NoError(t, err)
		defer insRaw.Close()
		ins := insRaw.(*tursoDbStatement)

		failNextReset.Store(true)
		resetAttempts.Store(0)
		_, err = ins.ExecContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: int64(30)}})
		require.Error(t, err, "ExecContext must propagate post-exec reset error when exec succeeded")
		require.True(t, ins.needsReset)

		res, err := ins.ExecContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: int64(40)}})
		require.NoError(t, err)
		n, err := res.RowsAffected()
		require.NoError(t, err)
		require.Equal(t, int64(1), n)
		require.False(t, ins.needsReset)
		require.Equal(t, int64(3), resetAttempts.Load(), "failed post-exec + pre-exec retry + post-exec reset")
	})

	t.Run("context_cancellation_recovery", func(t *testing.T) {
		liveCtx := context.Background()
		canceledCtx, cancel := context.WithCancel(liveCtx)
		cancel()

		// database/sql path.
		db := openMemSingleConn(t)
		mustExec(t, db, "CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
		_, err := db.PrepareContext(canceledCtx, "INSERT INTO t (id, val) VALUES (?, ?)")
		require.ErrorIs(t, err, context.Canceled)

		ins, err := db.PrepareContext(liveCtx, "INSERT INTO t (id, val) VALUES (?, ?)")
		require.NoError(t, err)
		defer ins.Close()
		_, err = ins.ExecContext(canceledCtx, 1, "canceled")
		require.ErrorIs(t, err, context.Canceled)
		_, err = ins.ExecContext(liveCtx, 1, "ok")
		require.NoError(t, err)

		sel, err := db.PrepareContext(liveCtx, "SELECT val FROM t WHERE id = ?")
		require.NoError(t, err)
		defer sel.Close()
		_, err = sel.QueryContext(canceledCtx, 1)
		require.ErrorIs(t, err, context.Canceled)
		var val string
		require.NoError(t, sel.QueryRowContext(liveCtx, 1).Scan(&val))
		require.Equal(t, "ok", val)

		// Direct-driver guards: canceled calls must not detach activeRows or mutate needsReset.
		c := openRawConn(t)
		mustExecRaw(t, c, "CREATE TABLE dt (id INTEGER PRIMARY KEY, val TEXT)")
		mustExecRaw(t, c, "INSERT INTO dt (id, val) VALUES (1, 'a'), (2, 'b')")

		_, err = c.PrepareContext(canceledCtx, "INSERT INTO dt (id, val) VALUES (?, ?)")
		require.ErrorIs(t, err, context.Canceled)

		rawIns, err := c.PrepareContext(liveCtx, "INSERT INTO dt (id, val) VALUES (?, ?)")
		require.NoError(t, err)
		defer rawIns.Close()
		drvIns := rawIns.(*tursoDbStatement)
		_, err = drvIns.ExecContext(canceledCtx, []driver.NamedValue{{Ordinal: 1, Value: int64(3)}, {Ordinal: 2, Value: "canceled"}})
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, drvIns.needsReset)
		_, err = drvIns.ExecContext(liveCtx, []driver.NamedValue{{Ordinal: 1, Value: int64(3)}, {Ordinal: 2, Value: "c"}})
		require.NoError(t, err)

		rawSel, err := c.PrepareContext(liveCtx, "SELECT id, val FROM dt WHERE id >= ? ORDER BY id")
		require.NoError(t, err)
		defer rawSel.Close()
		drvSel := rawSel.(*tursoDbStatement)

		rows, err := drvSel.QueryContext(liveCtx, []driver.NamedValue{{Ordinal: 1, Value: int64(1)}})
		require.NoError(t, err)
		dest := make([]driver.Value, 2)
		require.NoError(t, rows.Next(dest))
		require.Equal(t, []driver.Value{int64(1), "a"}, dest)

		_, err = drvSel.QueryContext(canceledCtx, []driver.NamedValue{{Ordinal: 1, Value: int64(2)}})
		require.ErrorIs(t, err, context.Canceled)
		require.Same(t, rows, drvSel.activeRows)
		require.True(t, drvSel.needsReset)

		_, err = drvSel.ExecContext(canceledCtx, []driver.NamedValue{{Ordinal: 1, Value: int64(2)}})
		require.ErrorIs(t, err, context.Canceled)
		require.Same(t, rows, drvSel.activeRows)
		require.True(t, drvSel.needsReset)

		require.NoError(t, rows.Next(dest))
		require.Equal(t, []driver.Value{int64(2), "b"}, dest)
		require.NoError(t, rows.Next(dest))
		require.Equal(t, []driver.Value{int64(3), "c"}, dest)
		require.ErrorIs(t, rows.Next(dest), io.EOF)
		require.NoError(t, rows.Close())
		require.Nil(t, drvSel.activeRows)
		require.False(t, drvSel.needsReset)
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
	t.Run("tx_prepare", func(t *testing.T) {
		db := openMemSingleConn(t)
		mustExec(t, db, "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
		mustExec(t, db, "INSERT INTO items (id, name) VALUES (1, 'one'), (2, 'two'), (3, 'three')")

		tx, err := db.Begin()
		require.NoError(t, err)
		defer tx.Rollback()
		stmt, err := tx.Prepare("SELECT id, name FROM items WHERE id >= ? ORDER BY id")
		require.NoError(t, err)

		rows, err := stmt.Query(1)
		require.NoError(t, err)
		require.NoError(t, stmt.Close())
		require.Equal(t, []string{"1:one", "2:two", "3:three"}, drainIDNames(t, rows))
		require.NoError(t, tx.Commit())
	})

	t.Run("conn_prepare_context", func(t *testing.T) {
		db := openMemSingleConn(t)
		mustExec(t, db, "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
		mustExec(t, db, "INSERT INTO items (id, name) VALUES (1, 'one'), (2, 'two'), (3, 'three')")

		ctx := context.Background()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		stmt, err := conn.PrepareContext(ctx, "SELECT id, name FROM items WHERE id >= ? ORDER BY id")
		require.NoError(t, err)

		rows, err := stmt.QueryContext(ctx, 2)
		require.NoError(t, err)
		require.NoError(t, stmt.Close())
		require.Equal(t, []string{"2:two", "3:three"}, drainIDNames(t, rows))
	})

	t.Run("deferred_close_insert_returning_partial_read_commits", func(t *testing.T) {
		db := openMemSingleConn(t)
		mustExec(t, db, "CREATE TABLE log (id INTEGER PRIMARY KEY AUTOINCREMENT, tag TEXT)")

		ctx := context.Background()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		stmt, err := conn.PrepareContext(ctx, "INSERT INTO log (tag) VALUES (?), (?) RETURNING id, tag")
		require.NoError(t, err)

		rows, err := stmt.QueryContext(ctx, "a1", "a2")
		require.NoError(t, err)
		require.True(t, rows.Next())
		var id int
		var tag string
		require.NoError(t, rows.Scan(&id, &tag))
		require.Equal(t, "a1", tag)

		require.NoError(t, stmt.Close())
		require.NoError(t, rows.Close())

		verify, err := conn.QueryContext(ctx, "SELECT tag FROM log ORDER BY id")
		require.NoError(t, err)
		require.Equal(t, []string{"a1", "a2"}, drainStrings(t, verify))
	})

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

func TestPreparedStmtTxStmtReuse(t *testing.T) {
	db := openMemSingleConn(t)
	mustExec(t, db, "CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)")

	dbStmt, err := db.Prepare("INSERT INTO items (id, val) VALUES (?, ?)")
	require.NoError(t, err)
	defer dbStmt.Close()

	tx1, err := db.Begin()
	require.NoError(t, err)
	txStmt1 := tx1.Stmt(dbStmt)
	_, err = txStmt1.Exec(1, "committed")
	require.NoError(t, err)
	require.NoError(t, txStmt1.Close())
	require.NoError(t, tx1.Commit())

	tx2, err := db.Begin()
	require.NoError(t, err)
	txStmt2 := tx2.Stmt(dbStmt)
	_, err = txStmt2.Exec(2, "rolled-back")
	require.NoError(t, err)
	require.NoError(t, txStmt2.Close())
	require.NoError(t, tx2.Rollback())

	_, err = dbStmt.Exec(3, "direct-after-tx")
	require.NoError(t, err)

	rows, err := db.Query("SELECT id, val FROM items ORDER BY id")
	require.NoError(t, err)
	require.Equal(t, []string{"1:committed", "3:direct-after-tx"}, drainIDNames(t, rows))
}

func TestPreparedStmtClosedAndDirectDriverEdgeCases(t *testing.T) {
	ctx := context.Background()

	t.Run("idempotent_close_and_closed_stmt_errors", func(t *testing.T) {
		c := openRawConn(t)
		mustExecRaw(t, c, "CREATE TABLE t (x INTEGER)")
		rawStmt, err := c.PrepareContext(ctx, "INSERT INTO t (x) VALUES (?)")
		require.NoError(t, err)
		s := rawStmt.(*tursoDbStatement)

		require.NoError(t, s.Close())
		require.NoError(t, s.Close(), "second Close() must be idempotent")
		_, err = s.ExecContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: int64(1)}})
		require.ErrorIs(t, err, ErrTursoStmtClosed)
		_, err = s.QueryContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: int64(1)}})
		require.ErrorIs(t, err, ErrTursoStmtClosed)
	})

	t.Run("conn_close_before_stmt_close", func(t *testing.T) {
		c := openRawConnManual(t)
		mustExecRaw(t, c, "CREATE TABLE t (x INTEGER)")
		rawStmt, err := c.PrepareContext(ctx, "SELECT x FROM t WHERE x = ?")
		require.NoError(t, err)
		s := rawStmt.(*tursoDbStatement)

		require.NoError(t, c.Close())
		_, err = s.ExecContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: int64(1)}})
		require.ErrorIs(t, err, ErrTursoConnClosed)
		_, err = s.QueryContext(ctx, []driver.NamedValue{{Ordinal: 1, Value: int64(1)}})
		require.ErrorIs(t, err, ErrTursoConnClosed)
		require.NoError(t, s.Close())
	})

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

	t.Run("select_star_drop_table_missing", func(t *testing.T) {
		db := openMemSingleConn(t)
		mustExec(t, db, "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
		mustExec(t, db, "INSERT INTO items (id, name) VALUES (1, 'alpha')")

		stmt, err := db.Prepare("SELECT * FROM items WHERE id = ?")
		require.NoError(t, err)
		defer stmt.Close()

		var id int
		var name string
		require.NoError(t, stmt.QueryRow(1).Scan(&id, &name))

		mustExec(t, db, "DROP TABLE items")

		_, err = stmt.Query(1)
		require.ErrorContains(t, err, "no such table")
		require.ErrorContains(t, stmt.QueryRow(1).Scan(&id, &name), "no such table")

		// The error leaves the statement idle, and it works again when the table is back.
		ctx := context.Background()
		c := openRawConn(t)
		mustExecRaw(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY)")
		rawStmt, err := c.PrepareContext(ctx, "SELECT * FROM t")
		require.NoError(t, err)
		defer rawStmt.Close()
		s := rawStmt.(*tursoDbStatement)

		mustExecRaw(t, c, "DROP TABLE t")
		for i := 0; i < 2; i++ {
			_, err = s.QueryContext(ctx, nil)
			require.ErrorContains(t, err, "no such table")
			require.False(t, s.needsReset)
			require.Nil(t, s.activeRows)
		}

		mustExecRaw(t, c, "CREATE TABLE t (id INTEGER PRIMARY KEY, extra TEXT)")
		mustExecRaw(t, c, "INSERT INTO t (id, extra) VALUES (7, 'back')")
		drvRows, err := s.QueryContext(ctx, nil)
		require.NoError(t, err)
		require.Equal(t, []string{"id", "extra"}, drvRows.Columns())
		dest := make([]driver.Value, 2)
		require.NoError(t, drvRows.Next(dest))
		require.Equal(t, []driver.Value{int64(7), "back"}, dest)
		require.ErrorIs(t, drvRows.Next(dest), io.EOF)
		require.NoError(t, drvRows.Close())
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
	origDeinit := c_turso_statement_deinit
	t.Cleanup(func() { c_turso_statement_deinit = origDeinit })

	const query = "SELECT abs(?)"
	good := []driver.NamedValue{{Ordinal: 1, Value: int64(-1)}}
	overflow := []driver.NamedValue{{Ordinal: 1, Value: int64(math.MinInt64)}}
	for _, mode := range []string{"unprepared", "prepared", "standalone"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			c := openRawConn(t)
			rawStmt, err := c.PrepareContext(ctx, query)
			require.NoError(t, err)
			defer rawStmt.Close()
			s := rawStmt.(*tursoDbStatement)

			var open driver.Rows
			if mode == "standalone" {
				// Open rows on s make the next call compile its own statement.
				open, err = s.QueryContext(ctx, good)
				require.NoError(t, err)
			}

			var deinits atomic.Int64
			c_turso_statement_deinit = func(self TursoStatement) {
				deinits.Add(1)
				origDeinit(self)
			}
			if mode == "unprepared" {
				_, err = c.QueryContext(ctx, query, overflow)
			} else {
				_, err = s.QueryContext(ctx, overflow)
			}
			c_turso_statement_deinit = origDeinit
			require.ErrorContains(t, err, "integer overflow")
			if mode == "prepared" {
				require.Zero(t, deinits.Load())
			} else {
				require.Equal(t, int64(1), deinits.Load())
			}
			if open != nil {
				require.Same(t, open, s.activeRows)
				require.Equal(t, []int64{1}, drainDriverInt64s(t, open))
				require.NoError(t, open.Close())
			}
			require.Nil(t, s.activeRows)
			require.False(t, s.needsReset)

			rows, err := s.QueryContext(ctx, good)
			require.NoError(t, err)
			require.Equal(t, []int64{1}, drainDriverInt64s(t, rows))
			require.NoError(t, rows.Close())
		})
	}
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
	t.Run("single_conn_pool", func(t *testing.T) {
		runConcurrentPoolTest(t, openMemSingleConn(t), 8, 25, 10)
	})

	t.Run("multi_conn_file_backed", func(t *testing.T) {
		db, err := sql.Open("turso", filepath.Join(t.TempDir(), "concurrent.db"))
		require.NoError(t, err)
		defer db.Close()
		db.SetMaxOpenConns(4)

		runConcurrentPoolTest(t, db, 4, 20, 100)
		var total int
		require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM items").Scan(&total))
		require.Equal(t, 80, total)
	})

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

func runConcurrentPoolTest(t *testing.T, db *sql.DB, workers, perWorker, mult int) {
	t.Helper()
	mustExec(t, db, "CREATE TABLE items (id INTEGER PRIMARY KEY, val INTEGER)")

	insStmt, err := db.Prepare("INSERT INTO items (id, val) VALUES (?, ?)")
	require.NoError(t, err)
	defer insStmt.Close()
	selStmt, err := db.Prepare("SELECT val FROM items WHERE id = ?")
	require.NoError(t, err)
	defer selStmt.Close()

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				id := workerID*perWorker + i + 1
				want := id * mult
				if _, err := insStmt.Exec(id, want); err != nil {
					errCh <- fmt.Errorf("worker %d exec id=%d: %w", workerID, id, err)
					return
				}
				var got int
				if err := selStmt.QueryRow(id).Scan(&got); err != nil {
					errCh <- fmt.Errorf("worker %d query id=%d: %w", workerID, id, err)
					return
				}
				if got != want {
					errCh <- fmt.Errorf("worker %d id=%d: got %d, want %d", workerID, id, got, want)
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
}
