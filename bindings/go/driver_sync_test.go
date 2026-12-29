package turso

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// --- Busy Timeout DSN Parsing Tests (no server required) ---

func TestSyncDSNParsing(t *testing.T) {
	tests := []struct {
		name            string
		dsn             string
		expectedPath    string
		expectedTimeout int
	}{
		{
			name:            "simple path",
			dsn:             "mydb.db",
			expectedPath:    "mydb.db",
			expectedTimeout: 0,
		},
		{
			name:            "path with busy timeout",
			dsn:             "mydb.db?_busy_timeout=10000",
			expectedPath:    "mydb.db",
			expectedTimeout: 10000,
		},
		{
			name:            "path with negative busy timeout",
			dsn:             "mydb.db?_busy_timeout=-1",
			expectedPath:    "mydb.db",
			expectedTimeout: -1,
		},
		{
			name:            "memory db with timeout",
			dsn:             ":memory:?_busy_timeout=5000",
			expectedPath:    ":memory:",
			expectedTimeout: 5000,
		},
		{
			name:            "path with other options",
			dsn:             "/path/to/db.db?other=value&_busy_timeout=3000",
			expectedPath:    "/path/to/db.db",
			expectedTimeout: 3000,
		},
		{
			name:            "path with zero timeout",
			dsn:             "test.db?_busy_timeout=0",
			expectedPath:    "test.db",
			expectedTimeout: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path, opts := parseSyncDSN(tt.dsn)
			require.Equal(t, tt.expectedPath, path)
			require.Equal(t, tt.expectedTimeout, opts.BusyTimeout)
		})
	}
}

func TestSyncNormalizeUrl(t *testing.T) {
	require.Equal(t, "https://db.turso.io", normalizeUrl("libsql://db.turso.io"))
	require.Equal(t, "https://db.turso.io", normalizeUrl("turso://db.turso.io"))
	require.Equal(t, "https://db.turso.io", normalizeUrl("https://db.turso.io"))
	require.Equal(t, "http://localhost:8080", normalizeUrl("http://localhost:8080"))
}

func TestSyncBusyTimeoutConfigPrecedence(t *testing.T) {
	// Test that explicit BusyTimeout in config takes precedence over DSN
	t.Run("config overrides DSN", func(t *testing.T) {
		// This test verifies the logic without actually creating a database
		config := TursoSyncDbConfig{
			Path:        "test.db?_busy_timeout=1000",
			BusyTimeout: 5000, // Explicit config should win
		}

		// Parse DSN like NewTursoSyncDb does
		_, dsnOpts := parseSyncDSN(config.Path)
		busyTimeout := config.BusyTimeout
		if busyTimeout == 0 {
			if dsnOpts.BusyTimeout != 0 {
				busyTimeout = dsnOpts.BusyTimeout
			}
		}

		// Explicit config should take precedence
		require.Equal(t, 5000, busyTimeout)
	})

	t.Run("DSN used when config not set", func(t *testing.T) {
		config := TursoSyncDbConfig{
			Path:        "test.db?_busy_timeout=3000",
			BusyTimeout: 0, // Not set
		}

		_, dsnOpts := parseSyncDSN(config.Path)
		busyTimeout := config.BusyTimeout
		if busyTimeout == 0 {
			if dsnOpts.BusyTimeout != 0 {
				busyTimeout = dsnOpts.BusyTimeout
			}
		}

		// DSN timeout should be used
		require.Equal(t, 3000, busyTimeout)
	})

	t.Run("default used when neither set", func(t *testing.T) {
		config := TursoSyncDbConfig{
			Path:        "test.db",
			BusyTimeout: 0,
		}

		_, dsnOpts := parseSyncDSN(config.Path)
		busyTimeout := config.BusyTimeout
		if busyTimeout == 0 {
			if dsnOpts.BusyTimeout != 0 {
				busyTimeout = dsnOpts.BusyTimeout
			}
		}

		// Should be 0 at this point, default applied in Connect()
		require.Equal(t, 0, busyTimeout)
	})
}

func randomString() string {
	return fmt.Sprintf("r-%v", rand.Intn(1000_000_000))
}

var (
	AdminUrl = "http://localhost:8081"
	UserUrl  = "http://localhost:8080"
)

type TursoServer struct {
	DbUrl   string
	userUrl string
	host    string
	server  *os.Process
}

// getFreePort asks the OS for a free port by binding to port 0.
func getFreePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	return port, nil
}

func NewTursoServer() (*TursoServer, error) {
	if localSyncServer, ok := os.LookupEnv("LOCAL_SYNC_SERVER"); ok {
		const maxRetries = 5
		var lastErr error
		for attempt := 0; attempt < maxRetries; attempt++ {
			port, err := getFreePort()
			if err != nil {
				lastErr = err
				continue
			}
			turso, err := startLocalServer(localSyncServer, port)
			if err != nil {
				lastErr = err
				continue
			}
			return turso, nil
		}
		return nil, fmt.Errorf("failed to start server after %d attempts: %v", maxRetries, lastErr)
	} else {
		name := randomString()
		err := handleResponse(http.Post(fmt.Sprintf("%v/v1/tenants/%v", AdminUrl, name), "application/json", nil))
		if err != nil {
			return nil, err
		}
		err = handleResponse(http.Post(fmt.Sprintf("%v/v1/tenants/%v/groups/%v", AdminUrl, name, name), "application/json", nil))
		if err != nil {
			return nil, err
		}
		err = handleResponse(http.Post(fmt.Sprintf("%v/v1/tenants/%v/groups/%v/databases/%v", AdminUrl, name, name, name), "application/json", nil))
		if err != nil {
			return nil, err
		}
		userUrl := strings.Split(UserUrl, "://")
		turso := &TursoServer{
			userUrl: UserUrl,
			DbUrl:   fmt.Sprintf("%v://%v--%v--%v.%v", userUrl[0], name, name, name, userUrl[1]),
			host:    fmt.Sprintf("%v--%v--%v.localhost", name, name, name),
		}
		return turso, nil
	}
}

func startLocalServer(localSyncServer string, port int) (*TursoServer, error) {
	server, err := os.StartProcess(
		localSyncServer,
		[]string{localSyncServer, "--sync-server", fmt.Sprintf("0.0.0.0:%v", port)},
		&os.ProcAttr{Files: []*os.File{
			os.Stdin,
			os.Stdout,
			os.Stderr,
		}},
	)
	if err != nil {
		return nil, err
	}
	turso := &TursoServer{
		userUrl: fmt.Sprintf("http://localhost:%v", port),
		DbUrl:   fmt.Sprintf("http://localhost:%v", port),
		host:    "",
		server:  server,
	}
	// Wait for server to become ready, with timeout and process health check.
	deadline := time.Now().Add(30 * time.Second)
	exitCh := make(chan error, 1)
	go func() {
		_, err := server.Wait()
		exitCh <- err
	}()
	for {
		select {
		case exitErr := <-exitCh:
			return nil, fmt.Errorf("server process exited before becoming ready: %v", exitErr)
		default:
		}
		if time.Now().After(deadline) {
			server.Kill()
			return nil, fmt.Errorf("timed out waiting for server to become ready on port %d", port)
		}
		resp, err := http.Get(turso.userUrl)
		if err == nil {
			resp.Body.Close()
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	return turso, nil
}

func (s *TursoServer) Close() {
	if s.server != nil {
		s.server.Kill()
		s.server.Wait()
	}
}

func handleResponse(response *http.Response, err error) error {
	if err != nil {
		return err
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		return err
	}
	text := string(body)
	if response.StatusCode == 200 || response.StatusCode == 400 && strings.Contains(text, "already exists") {
		return nil
	}
	return fmt.Errorf("http failed: %v %v", response.StatusCode, text)
}

func (s *TursoServer) DbSql(sql string) ([][]any, error) {
	data := map[string]any{
		"requests": []map[string]any{
			{"type": "execute", "stmt": map[string]any{"sql": sql}},
		},
	}
	payload, err := json.Marshal(data)
	if err != nil {
		return nil, err
	}
	r, err := http.NewRequest("POST", fmt.Sprintf("%v/v2/pipeline", s.userUrl), bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	r.Host = s.host

	response, err := http.DefaultClient.Do(r)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		return nil, fmt.Errorf("bad response: %v", response.StatusCode)
	}

	body, err := io.ReadAll(response.Body)
	if err != nil {
		return nil, err
	}
	var result map[string]any
	err = json.Unmarshal(body, &result)
	if err != nil {
		return nil, err
	}
	if result["results"].([]any)[0].(map[string]any)["type"] != "ok" {
		return nil, fmt.Errorf("bad response: %+v", result)
	}

	inner := result["results"].([]any)[0].(map[string]any)["response"].(map[string]any)["result"].(map[string]any)["rows"].([]any)
	rows := make([][]any, 0)
	for _, innerRow := range inner {
		row := make([]any, 0)
		for _, cell := range innerRow.([]any) {
			row = append(row, cell.(map[string]any)["value"])
		}
		rows = append(rows, row)
	}
	return rows, nil
}

var (
	SYNC_TEST_RUN = os.Getenv("SYNC_TEST_RUN") == "true"
)

func TestSyncBootstrap(t *testing.T) {
	server, err := NewTursoServer()
	require.Nil(t, err)
	t.Cleanup(func() { server.Close() })

	_, err = server.DbSql("CREATE TABLE t(x)")
	require.Nil(t, err)
	_, err = server.DbSql("INSERT INTO t VALUES ('hello'), ('turso'), ('sync-go')")
	require.Nil(t, err)

	db, err := NewTursoSyncDb(context.Background(), TursoSyncDbConfig{
		Path:       ":memory:",
		ClientName: "turso-sync-go",
		RemoteUrl:  server.DbUrl,
	})
	require.Nil(t, err)
	conn, err := db.Connect(context.Background())
	require.Nil(t, err)
	rows, err := conn.QueryContext(context.Background(), "SELECT * FROM t")
	require.Nil(t, err)
	values := make([]string, 0)
	for rows.Next() {
		var value string
		require.Nil(t, rows.Scan(&value))
		values = append(values, value)
	}
	require.Equal(t, values, []string{"hello", "turso", "sync-go"})
}

// TestSyncRollbackReadTxnAfterCommit reproduces https://github.com/tursodatabase/turso/issues/7677
// through the sync SDK, using the reporter's setup verbatim: a purely local sync database
// (no remote server, BootstrapIfEmpty=false). The sync engine enables change-data-capture on
// every connection, so with CDC v2 a committed transaction emits a CDC commit record. For an
// empty/read-only transaction that record used to be written without establishing a write
// transaction, leaking a dirty page that the commit path never cleared; a subsequent
// read-only transaction that rolled back then panicked in the pager with "dirty pages should
// be empty for read txn".
func TestSyncRollbackReadTxnAfterCommit(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	bootstrapIfEmpty := false
	sdb, err := NewTursoSyncDb(ctx, TursoSyncDbConfig{
		Path:             path.Join(dir, "shared.db"),
		BootstrapIfEmpty: &bootstrapIfEmpty,
	})
	require.Nil(t, err)
	db, err := sdb.Connect(ctx)
	require.Nil(t, err)
	t.Cleanup(func() { _ = db.Close() })
	// Single connection so the committed and rolled-back transactions share a pager.
	db.SetMaxOpenConns(1)

	_, err = db.ExecContext(ctx, "CREATE TABLE lists (id INTEGER PRIMARY KEY, version INTEGER NOT NULL)")
	require.Nil(t, err)
	_, err = db.ExecContext(ctx, "INSERT INTO lists VALUES (1, 3)")
	require.Nil(t, err)

	// lookup runs a read-only transaction: it commits when the row exists and rolls back
	// (mirroring the reporter's `function`) when it does not.
	lookup := func(id int) (version int, found bool) {
		tx, err := db.BeginTx(ctx, nil)
		require.Nil(t, err)
		err = tx.QueryRowContext(ctx, "SELECT version FROM lists WHERE id = ?", id).Scan(&version)
		if errors.Is(err, sql.ErrNoRows) {
			require.Nil(t, tx.Rollback()) // used to panic in the pager
			return 0, false
		}
		require.Nil(t, err)
		require.Nil(t, tx.Commit())
		return version, true
	}

	// First lookup finds the row and commits.
	version, found := lookup(1)
	require.True(t, found)
	require.Equal(t, 3, version)

	// Second lookup finds nothing and rolls back the read-only transaction.
	_, found = lookup(999)
	require.False(t, found)

	// The connection is still usable afterwards.
	_, err = db.ExecContext(ctx, "INSERT INTO lists VALUES (2, 5)")
	require.Nil(t, err)
}

func TestSyncConfigPersistence(t *testing.T) {
	server, err := NewTursoServer()
	require.Nil(t, err)
	t.Cleanup(func() { server.Close() })

	_, err = server.DbSql("CREATE TABLE t(x)")
	require.Nil(t, err)
	_, err = server.DbSql("INSERT INTO t VALUES (42)")
	require.Nil(t, err)

	dir := t.TempDir()
	local := path.Join(dir, "local.db")

	db1, err := NewTursoSyncDb(context.Background(), TursoSyncDbConfig{
		Path:       local,
		ClientName: "turso-sync-go",
		RemoteUrl:  server.DbUrl,
	})
	require.Nil(t, err)
	conn, err := db1.Connect(context.Background())
	require.Nil(t, err)
	rows, err := conn.QueryContext(context.Background(), "SELECT * FROM t")
	require.Nil(t, err)
	values := make([]int64, 0)
	for rows.Next() {
		var value int64
		require.Nil(t, rows.Scan(&value))
		values = append(values, value)
	}
	require.Equal(t, values, []int64{42})
	rows.Close()
	conn.Close()

	_, err = server.DbSql("INSERT INTO t VALUES (41)")
	require.Nil(t, err)

	db2, err := NewTursoSyncDb(context.Background(), TursoSyncDbConfig{
		Path:      local,
		RemoteUrl: server.DbUrl,
	})
	require.Nil(t, err)

	_, err = db2.Pull(context.Background())
	require.Nil(t, err)

	conn, err = db2.Connect(context.Background())
	require.Nil(t, err)
	rows, err = conn.QueryContext(context.Background(), "SELECT * FROM t")
	require.Nil(t, err)
	values = make([]int64, 0)
	for rows.Next() {
		var value int64
		require.Nil(t, rows.Scan(&value))
		values = append(values, value)
	}
	require.Equal(t, values, []int64{42, 41})
}

func TestSyncBootstrapPersistent(t *testing.T) {
	server, err := NewTursoServer()
	require.Nil(t, err)
	t.Cleanup(func() { server.Close() })

	_, err = server.DbSql("CREATE TABLE t(x)")
	require.Nil(t, err)
	_, err = server.DbSql("INSERT INTO t VALUES ('hello'), ('turso'), ('sync-go')")
	require.Nil(t, err)

	dir, err := os.MkdirTemp(".", "test-sync-")
	require.Nil(t, err)
	t.Cleanup(func() { os.RemoveAll(dir) })

	db, err := NewTursoSyncDb(context.Background(), TursoSyncDbConfig{
		Path:      filepath.Join(dir, "local.db"),
		RemoteUrl: server.DbUrl,
	})
	require.Nil(t, err)
	conn, err := db.Connect(context.Background())
	require.Nil(t, err)
	rows, err := conn.QueryContext(context.Background(), "SELECT * FROM t")
	require.Nil(t, err)
	values := make([]string, 0)
	for rows.Next() {
		var value string
		require.Nil(t, rows.Scan(&value))
		values = append(values, value)
	}
	require.Equal(t, values, []string{"hello", "turso", "sync-go"})
}

func TestSyncPull(t *testing.T) {
	server, err := NewTursoServer()
	require.Nil(t, err)
	t.Cleanup(func() { server.Close() })

	_, err = server.DbSql("CREATE TABLE t(x)")
	require.Nil(t, err)
	_, err = server.DbSql("INSERT INTO t VALUES ('hello'), ('turso'), ('sync-go')")
	require.Nil(t, err)

	db, err := NewTursoSyncDb(context.Background(), TursoSyncDbConfig{
		Path:       ":memory:",
		ClientName: "turso-sync-go",
		RemoteUrl:  server.DbUrl,
	})
	require.Nil(t, err)
	conn, err := db.Connect(context.Background())
	require.Nil(t, err)

	_, err = server.DbSql("INSERT INTO t VALUES ('pull-works')")
	require.Nil(t, err)

	rows, err := conn.QueryContext(context.Background(), "SELECT * FROM t")
	require.Nil(t, err)
	values := make([]string, 0)
	for rows.Next() {
		var value string
		require.Nil(t, rows.Scan(&value))
		values = append(values, value)
	}
	require.Equal(t, values, []string{"hello", "turso", "sync-go"})
	rows.Close()

	changes, err := db.Pull(context.Background())
	require.Nil(t, err)
	require.True(t, changes)

	changes, err = db.Pull(context.Background())
	require.Nil(t, err)
	require.False(t, changes)

	rows, err = conn.QueryContext(context.Background(), "SELECT * FROM t")
	require.Nil(t, err)
	values = make([]string, 0)
	for rows.Next() {
		var value string
		require.Nil(t, rows.Scan(&value))
		values = append(values, value)
	}
	require.Equal(t, values, []string{"hello", "turso", "sync-go", "pull-works"})
	rows.Close()
}

func TestSyncPullDoNotPush(t *testing.T) {
	server, err := NewTursoServer()
	require.Nil(t, err)
	t.Cleanup(func() { server.Close() })

	_, err = server.DbSql("CREATE TABLE t(x)")
	require.Nil(t, err)
	_, err = server.DbSql("INSERT INTO t VALUES ('hello'), ('turso'), ('sync-go')")
	require.Nil(t, err)

	db, err := NewTursoSyncDb(context.Background(), TursoSyncDbConfig{
		Path:       ":memory:",
		ClientName: "turso-sync-go",
		RemoteUrl:  server.DbUrl,
	})
	require.Nil(t, err)
	conn, err := db.Connect(context.Background())
	require.Nil(t, err)

	_, err = server.DbSql("INSERT INTO t VALUES ('pull-works')")
	require.Nil(t, err)

	rows, err := conn.QueryContext(context.Background(), "SELECT * FROM t")
	require.Nil(t, err)
	values := make([]string, 0)
	for rows.Next() {
		var value string
		require.Nil(t, rows.Scan(&value))
		values = append(values, value)
	}
	require.Equal(t, values, []string{"hello", "turso", "sync-go"})
	rows.Close()

	_, err = conn.Exec("INSERT INTO t VALUES ('push-is-local')")
	require.Nil(t, err)

	changes, err := db.Pull(context.Background())
	require.Nil(t, err)
	require.True(t, changes)

	changes, err = db.Pull(context.Background())
	require.Nil(t, err)
	require.False(t, changes)

	rows, err = conn.QueryContext(context.Background(), "SELECT * FROM t")
	require.Nil(t, err)
	values = make([]string, 0)
	for rows.Next() {
		var value string
		require.Nil(t, rows.Scan(&value))
		values = append(values, value)
	}
	require.Equal(t, values, []string{"hello", "turso", "sync-go", "pull-works", "push-is-local"})
	rows.Close()

	remote, err := server.DbSql("SELECT * FROM t")
	require.Nil(t, err)
	require.Equal(t, remote, [][]any{{"hello"}, {"turso"}, {"sync-go"}, {"pull-works"}})
}

func TestSyncPush(t *testing.T) {
	server, err := NewTursoServer()
	require.Nil(t, err)
	t.Cleanup(func() { server.Close() })

	_, err = server.DbSql("CREATE TABLE t(x)")
	require.Nil(t, err)
	_, err = server.DbSql("INSERT INTO t VALUES ('hello'), ('turso'), ('sync-go')")
	require.Nil(t, err)

	db, err := NewTursoSyncDb(context.Background(), TursoSyncDbConfig{
		Path:       ":memory:",
		ClientName: "turso-sync-go",
		RemoteUrl:  server.DbUrl,
	})
	require.Nil(t, err)
	conn, err := db.Connect(context.Background())
	require.Nil(t, err)

	_, err = conn.Exec("INSERT INTO t VALUES ('push-works')")
	require.Nil(t, err)

	rows, err := server.DbSql("SELECT * FROM t")
	require.Nil(t, err)
	require.Equal(t, rows, [][]any{{"hello"}, {"turso"}, {"sync-go"}})

	require.Nil(t, db.Push(context.Background()))

	rows, err = server.DbSql("SELECT * FROM t")
	require.Nil(t, err)
	require.Equal(t, rows, [][]any{{"hello"}, {"turso"}, {"sync-go"}, {"push-works"}})
}

func TestSyncCheckpoint(t *testing.T) {
	server, err := NewTursoServer()
	require.Nil(t, err)
	t.Cleanup(func() { server.Close() })

	db, err := NewTursoSyncDb(context.Background(), TursoSyncDbConfig{
		Path:       ":memory:",
		ClientName: "turso-sync-go",
		RemoteUrl:  server.DbUrl,
	})
	require.Nil(t, err)
	conn, err := db.Connect(context.Background())
	require.Nil(t, err)

	_, err = conn.Exec("CREATE TABLE t(x)")
	require.Nil(t, err)

	for i := 0; i < 1024; i++ {
		_, err = conn.Exec(fmt.Sprintf("INSERT INTO t VALUES (%v)", i))
		require.Nil(t, err)
	}

	stats1, err := db.Stats(context.Background())
	require.Nil(t, err)
	require.Nil(t, db.Checkpoint(context.Background()))
	stats2, err := db.Stats(context.Background())
	require.Nil(t, err)

	require.Greater(t, stats1.MainWalSize, int64(1024*1024))
	require.Equal(t, stats1.RevertWalSize, int64(0))

	require.Equal(t, stats2.MainWalSize, int64(0))
	require.Less(t, stats2.RevertWalSize, int64(8*1024))

	require.Nil(t, db.Push(context.Background()))

	rows, err := server.DbSql("SELECT SUM(x) FROM t")
	require.Nil(t, err)
	require.Equal(t, rows, [][]any{{fmt.Sprintf("%v", 1024*1023/2)}})
}

// A query whose context ends while a page is loaded from the remote must return
// and leave the connection usable.
// This test wraps package-level C function pointers and must not run in parallel.
func TestSyncPartialQueryCanceledDuringIo(t *testing.T) {
	server, err := NewTursoServer()
	require.NoError(t, err)
	t.Cleanup(func() { server.Close() })
	_, err = server.DbSql("CREATE TABLE t(x)")
	require.NoError(t, err)
	_, err = server.DbSql("INSERT INTO t SELECT randomblob(1024) FROM generate_series(1, 1024)")
	require.NoError(t, err)

	origStep := c_turso_statement_step
	t.Cleanup(func() { c_turso_statement_step = origStep })

	const query = "SELECT SUM(LENGTH(x)) FROM t"
	for _, prepared := range []bool{false, true} {
		t.Run(fmt.Sprintf("prepared=%t", prepared), func(t *testing.T) {
			syncDb, err := NewTursoSyncDb(context.Background(), TursoSyncDbConfig{
				Path:       ":memory:",
				ClientName: "turso-sync-go",
				RemoteUrl:  server.DbUrl,
				PartialSyncExperimental: TursoPartialSyncConfig{
					BootstrapStrategyPrefix: 128 * 1024,
				},
			})
			require.NoError(t, err)
			db, err := syncDb.Connect(context.Background())
			require.NoError(t, err)
			db.SetMaxOpenConns(1)
			stmt, err := db.Prepare(query)
			require.NoError(t, err)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var ios atomic.Int64
			c_turso_statement_step = func(self TursoStatement, errorOptOut **byte) turso_status_code_t {
				status := origStep(self, errorOptOut)
				if status == turso_status_code_t(TURSO_IO) {
					ios.Add(1)
					cancel()
				}
				return status
			}
			done := make(chan struct{})
			go func() {
				defer close(done)
				// The query can finish before database/sql sees the canceled
				// context, so its result is not fixed.
				var sum int
				if prepared {
					_ = stmt.QueryRowContext(ctx).Scan(&sum)
				} else {
					_ = db.QueryRowContext(ctx, query).Scan(&sum)
				}
			}()
			select {
			case <-done:
			case <-time.After(30 * time.Second):
				t.Fatal("canceled query did not return")
			}
			c_turso_statement_step = origStep
			require.Positive(t, ios.Load())

			var sum int
			require.NoError(t, db.QueryRow(query).Scan(&sum))
			require.Equal(t, 1024*1024, sum)
			require.NoError(t, stmt.Close())
			require.NoError(t, db.Close())
		})
	}
}

func TestSyncPartial(t *testing.T) {
	server, err := NewTursoServer()
	require.Nil(t, err)
	t.Cleanup(func() { server.Close() })

	_, err = server.DbSql("CREATE TABLE t(x)")
	require.Nil(t, err)
	_, err = server.DbSql("INSERT INTO t SELECT randomblob(1024) FROM generate_series(1, 1024)")
	require.Nil(t, err)

	db, err := NewTursoSyncDb(context.Background(), TursoSyncDbConfig{
		Path:       ":memory:",
		ClientName: "turso-sync-go",
		RemoteUrl:  server.DbUrl,
		PartialSyncExperimental: TursoPartialSyncConfig{
			BootstrapStrategyPrefix: 128 * 1024,
		},
	})
	require.Nil(t, err)
	conn, err := db.Connect(context.Background())
	require.Nil(t, err)

	rows, err := conn.QueryContext(context.Background(), "SELECT LENGTH(x) FROM t LIMIT 1")
	require.Nil(t, err)
	values := make([]int, 0)
	for rows.Next() {
		var value int
		require.Nil(t, rows.Scan(&value))
		values = append(values, value)
	}
	require.Equal(t, values, []int{1024})
	rows.Close()

	stats1, err := db.Stats(context.Background())
	require.Nil(t, err)
	require.Less(t, stats1.NetworkReceivedBytes, int64(256*1024))

	rows, err = conn.QueryContext(context.Background(), "SELECT SUM(LENGTH(x)) FROM t")
	require.Nil(t, err)
	values = make([]int, 0)
	for rows.Next() {
		var value int
		require.Nil(t, rows.Scan(&value))
		values = append(values, value)
	}
	require.Equal(t, values, []int{1024 * 1024})
	rows.Close()

	stats2, err := db.Stats(context.Background())
	require.Nil(t, err)
	require.Greater(t, stats2.NetworkReceivedBytes, int64(1024*1024))
}

// TestSyncLargeSchema tests syncing a database where the schema table spans multiple pages.
// This reproduces a bug where make_from_btree does blocking IO during database opening,
// but the caller (sync engine) has no way to spin the external IO loop to fetch
// overflow pages that aren't loaded yet.
func TestSyncLargeSchema(t *testing.T) {
	server, err := NewTursoServer()
	require.Nil(t, err)
	t.Cleanup(func() { server.Close() })

	// Create many tables with long column definitions to make sqlite_schema span multiple pages.
	// Each CREATE TABLE statement will be stored in the schema table.
	// SQLite page usable space is ~4000 bytes, so creating tables with ~500 byte definitions
	// means we need ~8+ tables to overflow to another page.
	numTables := 50
	for i := 0; i < numTables; i++ {
		// Create a table with many columns to make a long CREATE statement (~1KB each)
		columns := ""
		for j := 0; j < 20; j++ {
			if j > 0 {
				columns += ", "
			}
			columns += fmt.Sprintf("column_%d_%d_with_a_very_long_name_to_increase_size INTEGER DEFAULT 0", i, j)
		}
		sql := fmt.Sprintf("CREATE TABLE large_schema_table_%d (%s)", i, columns)
		_, err = server.DbSql(sql)
		require.Nil(t, err)
	}

	// Insert some data into the first table
	_, err = server.DbSql("INSERT INTO large_schema_table_0 (column_0_0_with_a_very_long_name_to_increase_size) VALUES (42)")
	require.Nil(t, err)

	// Use partial sync with a small bootstrap prefix to ensure not all schema pages are fetched upfront.
	// The bug manifests when opening the database: make_from_btree needs to read the full schema,
	// but overflow pages for the schema table aren't loaded yet, and blocking IO can't be driven
	// by the sync engine's coroutine-based IO loop.
	db, err := NewTursoSyncDb(context.Background(), TursoSyncDbConfig{
		Path:       ":memory:",
		ClientName: "turso-sync-go",
		RemoteUrl:  server.DbUrl,
		PartialSyncExperimental: TursoPartialSyncConfig{
			// Use a small prefix to ensure we don't fetch all schema pages upfront
			BootstrapStrategyPrefix: 8 * 1024,
		},
	})
	require.Nil(t, err)

	conn, err := db.Connect(context.Background())
	require.Nil(t, err)

	// Verify we can query one of the tables created with the large schema
	rows, err := conn.QueryContext(context.Background(), "SELECT column_0_0_with_a_very_long_name_to_increase_size FROM large_schema_table_0")
	require.Nil(t, err)
	values := make([]int, 0)
	for rows.Next() {
		var value int
		require.Nil(t, rows.Scan(&value))
		values = append(values, value)
	}
	require.Equal(t, values, []int{42})
	rows.Close()

	// Also verify that all tables are accessible in the schema
	rows, err = conn.QueryContext(context.Background(), "SELECT COUNT(*) FROM sqlite_schema WHERE type='table' AND name LIKE 'large_schema_table_%'")
	require.Nil(t, err)
	var count int
	require.True(t, rows.Next())
	require.Nil(t, rows.Scan(&count))
	require.Equal(t, count, numTables)
	rows.Close()
}

// newCountingProxy starts a transparent reverse proxy in front of upstream that
// counts every POST request whose path ends with pathSuffix. It is used to
// observe how the sync engine splits its HTTP traffic into batches.
func newCountingProxy(t *testing.T, upstream, pathSuffix string, counter *atomic.Int64) *httptest.Server {
	t.Helper()
	target, err := url.Parse(upstream)
	require.Nil(t, err)
	proxy := httputil.NewSingleHostReverseProxy(target)
	director := proxy.Director
	proxy.Director = func(req *http.Request) {
		director(req)
		// preserve the host the upstream expects (matters for cloud subdomains,
		// harmless for the local sync server)
		req.Host = target.Host
	}
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, pathSuffix) {
			counter.Add(1)
		}
		proxy.ServeHTTP(w, r)
	}))
}

// TestSyncPullBytesThreshold verifies that the PullBytesThreshold setting is
// propagated to the sync engine: when set, the bootstrap download is split into
// multiple /pull-updates HTTP requests instead of a single round-trip.
func TestSyncPullBytesThreshold(t *testing.T) {
	server, err := NewTursoServer()
	require.Nil(t, err)
	t.Cleanup(func() { server.Close() })

	// Seed a remote with enough data to span many 4KB pages.
	_, err = server.DbSql("CREATE TABLE big(x INTEGER PRIMARY KEY, y BLOB)")
	require.Nil(t, err)
	_, err = server.DbSql("INSERT INTO big SELECT value, randomblob(1024) FROM generate_series(1, 50)")
	require.Nil(t, err)

	// bootstrap fetches the seeded db into a fresh in-memory client through a
	// counting proxy and returns how many /pull-updates requests it issued.
	bootstrap := func(threshold int) int64 {
		var pullUpdates atomic.Int64
		proxy := newCountingProxy(t, server.DbUrl, "/pull-updates", &pullUpdates)
		defer proxy.Close()

		db, err := NewTursoSyncDb(context.Background(), TursoSyncDbConfig{
			Path:               ":memory:",
			ClientName:         "turso-sync-go",
			RemoteUrl:          proxy.URL,
			PullBytesThreshold: threshold,
		})
		require.Nil(t, err)

		// bootstrapped data must be intact regardless of chunking
		conn, err := db.Connect(context.Background())
		require.Nil(t, err)
		rows, err := conn.QueryContext(context.Background(), "SELECT COUNT(*) FROM big")
		require.Nil(t, err)
		var count int
		require.True(t, rows.Next())
		require.Nil(t, rows.Scan(&count))
		require.Equal(t, 50, count)
		rows.Close()
		conn.Close()

		return pullUpdates.Load()
	}

	// Default bootstrap is a single round-trip; an 8KB threshold (2 pages per
	// chunk) over a multi-page db must split into strictly more requests. If the
	// setting were not propagated both runs would issue the same count.
	withoutThreshold := bootstrap(0)
	withThreshold := bootstrap(8192)
	require.Greater(t, withThreshold, withoutThreshold)
	require.Greater(t, withThreshold, int64(1))
}

// TestSyncPullAfterCanceledPull verifies that a Pull aborted by its context
// does not leave the sync engine locked: once the remote answers again, the
// next Pull must reach it instead of blocking forever.
func TestSyncPullAfterCanceledPull(t *testing.T) {
	var hang atomic.Bool
	hang.Store(true)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hang.Load() {
			<-r.Context().Done()
			return
		}
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	t.Cleanup(server.Close)

	bootstrapIfEmpty := false
	db, err := NewTursoSyncDb(context.Background(), TursoSyncDbConfig{
		Path:             ":memory:",
		RemoteUrl:        server.URL,
		BootstrapIfEmpty: &bootstrapIfEmpty,
	})
	require.Nil(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err = db.Pull(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	hang.Store(false)
	done := make(chan error, 1)
	go func() {
		_, err := db.Pull(context.Background())
		done <- err
	}()
	select {
	case err := <-done:
		require.ErrorContains(t, err, "status=503")
	case <-time.After(5 * time.Second):
		t.Fatal("Pull blocked after a previous Pull was canceled")
	}
}

func TestSyncCipherRejectsNULBeforeOpening(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	for _, cipher := range []string{"aes256gcm\x00suffix", "AES-256-GCM\x00", "aegis_256x4\x00suffix"} {
		t.Run(cipher, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			path := filepath.Join(t.TempDir(), "replica.db")
			noBootstrap := false
			replica, err := NewTursoSyncDb(ctx, TursoSyncDbConfig{
				Path: path, RemoteUrl: server.URL, BootstrapIfEmpty: &noBootstrap,
				ExperimentalFeatures:   "encryption,sync_encryption",
				RemoteEncryptionCipher: cipher,
				RemoteEncryptionKey:    base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{11}, 32)),
			})
			if replica != nil {
				turso_sync_database_deinit(replica.db)
				replica.client.CloseIdleConnections()
			}
			require.ErrorContains(t, err, "NUL")
			require.NoFileExists(t, path)
			require.Zero(t, requests.Load())
		})
	}
}

func TestSyncEncryptionRedirects(t *testing.T) {
	for _, tc := range []struct {
		name      string
		encrypted bool
		tls       bool
		redirect  func(string, string) string
		allowed   bool
		loop      bool
	}{
		{name: "same origin", encrypted: true, redirect: func(source, _ string) string { return source + "/redirected" }, allowed: true},
		{name: "different hostname", encrypted: true, redirect: func(source, _ string) string {
			return strings.Replace(source, "127.0.0.1", "localhost", 1) + "/redirected"
		}},
		{name: "different port", encrypted: true, redirect: func(_, target string) string { return target }},
		{name: "HTTPS to HTTP", encrypted: true, tls: true, redirect: func(_, target string) string { return target }},
		{name: "plaintext cross origin", redirect: func(_, target string) string { return target }, allowed: true},
		{name: "redirect limit", encrypted: true, redirect: func(source, _ string) string { return source + "/pull-updates" }, loop: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			cloudKey := ""
			if tc.encrypted {
				cloudKey = base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{11}, 32))
			}
			received := make(chan http.Header, 1)
			targetHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				received <- r.Header.Clone()
				w.WriteHeader(http.StatusServiceUnavailable)
			})
			target := httptest.NewServer(targetHandler)
			defer target.Close()
			var destination string
			var sourceRequests atomic.Int32
			var sourceKeyMatches atomic.Bool
			source := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/redirected" {
					targetHandler.ServeHTTP(w, r)
					return
				}
				sourceRequests.Add(1)
				sourceKeyMatches.Store(r.Header.Get("x-turso-encryption-key") == cloudKey)
				http.Redirect(w, r, destination, http.StatusTemporaryRedirect)
			}))
			if tc.tls {
				source.StartTLS()
			} else {
				source.Start()
			}
			defer source.Close()
			destination = tc.redirect(source.URL, target.URL)
			noBootstrap := false
			config := TursoSyncDbConfig{
				Path: filepath.Join(t.TempDir(), "replica.db"), RemoteUrl: source.URL,
				BootstrapIfEmpty: &noBootstrap, RemoteEncryptionKey: cloudKey,
			}
			if tc.encrypted {
				config.RemoteEncryptionCipher = "aes256gcm"
			}
			replica, err := NewTursoSyncDb(ctx, config)
			require.NoError(t, err)
			defer turso_sync_database_deinit(replica.db)
			if tc.tls {
				replica.client.Transport = source.Client().Transport
			}
			defer replica.client.CloseIdleConnections()
			_, err = replica.Pull(ctx)
			require.True(t, sourceKeyMatches.Load())
			if tc.loop {
				require.ErrorContains(t, err, "stopped after 10 redirects")
				require.EqualValues(t, 10, sourceRequests.Load())
				require.Empty(t, received)
				return
			}
			require.EqualValues(t, 1, sourceRequests.Load())
			if tc.allowed {
				require.ErrorContains(t, err, "status=503")
				require.Len(t, received, 1)
				require.Equal(t, cloudKey, (<-received).Get("x-turso-encryption-key"))
			} else {
				require.ErrorContains(t, err, "refusing encrypted sync redirect to a different origin")
				require.Empty(t, received)
			}
		})
	}
}

func TestSyncEncryptionRedirectOrigins(t *testing.T) {
	for _, tc := range []struct {
		name    string
		from    string
		to      string
		allowed bool
	}{
		{name: "default HTTPS port", from: "https://db.example", to: "https://db.example:443/path", allowed: true},
		{name: "default HTTP port", from: "http://db.example:80", to: "http://db.example/path", allowed: true},
		{name: "hostname case", from: "https://DB.example", to: "https://db.example/path", allowed: true},
		{name: "downgrade on same port", from: "https://db.example:443", to: "http://db.example:443/path"},
		{name: "subdomain", from: "https://db.example", to: "https://other.db.example/path"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			initial, err := http.NewRequest(http.MethodPost, tc.from, nil)
			require.NoError(t, err)
			initial.Header.Set("x-turso-encryption-key", "test-key")
			redirect, err := http.NewRequest(http.MethodPost, tc.to, nil)
			require.NoError(t, err)
			err = checkSyncRedirect(redirect, []*http.Request{initial})
			if tc.allowed {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "refusing encrypted sync redirect to a different origin")
			}
		})
	}
}

func TestSyncEncryptionCipherAliasesReserveNativeMetadata(t *testing.T) {
	for _, tc := range []struct {
		cipher string
		bytes  int
	}{
		{"aes-256-gcm", 28},
		{"AES_128_GCM", 28},
		{"aegis-128x2", 32},
		{"AEGIS_256X4", 48},
	} {
		t.Run(tc.cipher, func(t *testing.T) {
			require.Equal(t, tc.bytes, syncEncryptionReservedBytes(tc.cipher))

			file := filepath.Join(t.TempDir(), "replica.db")
			noBootstrap := false
			ctx := context.Background()
			replica, err := NewTursoSyncDb(ctx, TursoSyncDbConfig{
				Path: file, BootstrapIfEmpty: &noBootstrap,
				RemoteEncryptionCipher: tc.cipher,
			})
			require.NoError(t, err)
			defer turso_sync_database_deinit(replica.db)
			conn, err := replica.Connect(ctx)
			require.NoError(t, err)
			defer conn.Close()
			_, err = conn.Exec("CREATE TABLE reserved(value INTEGER)")
			require.NoError(t, err)
			require.NoError(t, replica.Checkpoint(ctx))
			header, err := os.ReadFile(file)
			require.NoError(t, err)
			require.Greater(t, len(header), 20)
			require.Equal(t, byte(tc.bytes), header[20])
		})
	}
}

func TestSyncEncryptionRequiresExperimentalFeature(t *testing.T) {
	for _, features := range []string{"", "encryption", "sync_encryption_extra"} {
		t.Run(features, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "replica.db")
			_, err := NewTursoSyncDb(context.Background(), TursoSyncDbConfig{
				Path: file, RemoteUrl: "http://127.0.0.1:1", ExperimentalFeatures: features,
				RemoteEncryptionCipher: "aes256gcm", RemoteEncryptionKey: "CwsLCwsLCwsLCwsLCwsLCwsLCwsLCwsLCwsLCwsLCws=",
				LocalEncryptionKey: strings.Repeat("16", 32),
			})
			require.ErrorContains(t, err, "sync_encryption")
			_, statErr := os.Stat(file)
			require.True(t, os.IsNotExist(statErr))
			_, statErr = os.Stat(file + "-info")
			require.True(t, os.IsNotExist(statErr))
		})
	}
}

func TestSyncEncryptionRealIncrementalRoundtrip(t *testing.T) {
	for _, cipher := range []string{"aes256gcm", "aes128gcm", "aegis128l"} {
		t.Run(cipher, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			size := 16
			if cipher == "aes256gcm" {
				size = 32
			}
			cloud := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{11}, size))
			local := strings.Repeat("16", size)
			key := filepath.Join(dir, "key.hex")
			require.NoError(t, os.WriteFile(key, []byte(strings.Repeat("0b", size)), 0600))
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			address := listener.Addr().String()
			require.NoError(t, listener.Close())
			executable := os.Getenv("LOCAL_SYNC_SERVER")
			if executable == "" {
				executable = "../../target/debug/tursodb"
				if runtime.GOOS == "windows" {
					executable += ".exe"
				}
			}
			log, err := os.Create(filepath.Join(dir, "server.log"))
			require.NoError(t, err)
			process := exec.Command(executable, "--sync-server", address, "--sync-encryption-cipher", cipher,
				"--sync-encryption-key-file", key, filepath.Join(dir, "source.db"))
			process.Stdout, process.Stderr = log, log
			require.NoError(t, process.Start())
			t.Cleanup(func() { _ = process.Process.Kill(); _ = process.Wait(); _ = log.Close() })
			require.Eventually(t, func() bool {
				conn, err := net.DialTimeout("tcp", address, 100*time.Millisecond)
				if err != nil {
					return false
				}
				_ = conn.Close()
				return true
			}, 10*time.Second, 25*time.Millisecond)
			url := "http://" + address
			remoteSQL := func(sql string) {
				body, err := json.Marshal(map[string]any{"requests": []any{map[string]any{"type": "execute", "stmt": map[string]any{"sql": sql}}}})
				require.NoError(t, err)
				request, err := http.NewRequestWithContext(ctx, "POST", url+"/v2/pipeline", bytes.NewReader(body))
				require.NoError(t, err)
				request.Header.Set("x-turso-encryption-key", cloud)
				request.Header.Set("x-turso-encryption-cipher", cipher)
				response, err := (&http.Client{Timeout: 10 * time.Second}).Do(request)
				require.NoError(t, err)
				defer response.Body.Close()
				var result struct{ Results []struct{ Type string } }
				require.NoError(t, json.NewDecoder(response.Body).Decode(&result))
				require.Equal(t, http.StatusOK, response.StatusCode)
				require.Len(t, result.Results, 1)
				require.Equal(t, "ok", result.Results[0].Type)
			}
			remoteSQL("PRAGMA journal_mode=mvcc")
			remoteSQL("CREATE TABLE items(id INTEGER PRIMARY KEY, value TEXT)")
			remoteSQL("INSERT INTO items VALUES (1, 'nonempty bootstrap')")
			config := TursoSyncDbConfig{Path: filepath.Join(dir, "replica.db"), RemoteUrl: url,
				ExperimentalFeatures: "sync_encryption", RemoteEncryptionCipher: cipher, RemoteEncryptionKey: cloud, LocalEncryptionKey: local}
			replica, err := NewTursoSyncDb(ctx, config)
			require.NoError(t, err)
			conn, err := replica.Connect(ctx)
			require.NoError(t, err)
			var value string
			require.NoError(t, conn.QueryRow("SELECT value FROM items WHERE id=1").Scan(&value))
			require.Equal(t, "nonempty bootstrap", value)
			_, err = conn.Exec("INSERT INTO items VALUES (2, 'go local marker')")
			require.NoError(t, err)
			require.NoError(t, replica.Push(ctx))
			// Updating the remote copy proves that push installed row 2.
			remoteSQL("UPDATE items SET value='pushed' WHERE id=2")
			remoteSQL("INSERT INTO items VALUES (3, hex(zeroblob(40000)))")
			_, err = replica.Pull(ctx)
			require.NoError(t, err)
			require.NoError(t, conn.QueryRow("SELECT value FROM items WHERE id=2").Scan(&value))
			require.Equal(t, "pushed", value)
			var length int
			require.NoError(t, conn.QueryRow("SELECT length(value) FROM items WHERE id=3").Scan(&length))
			require.Equal(t, 80000, length)
			require.NoError(t, replica.Checkpoint(ctx))
			require.NoError(t, conn.Close())
			turso_sync_database_deinit(replica.db)
			noBootstrap := false
			config.BootstrapIfEmpty, config.RemoteUrl, config.RemoteEncryptionKey = &noBootstrap, "", ""
			replica, err = NewTursoSyncDb(ctx, config)
			require.NoError(t, err)
			conn, err = replica.Connect(ctx)
			require.NoError(t, err)
			var count int
			require.NoError(t, conn.QueryRow("SELECT count(*) FROM items").Scan(&count))
			require.Equal(t, 3, count)
			require.NoError(t, conn.Close())
			turso_sync_database_deinit(replica.db)
		})
	}
}

func TestSyncEncryptionBootstrapOfflineReopen(t *testing.T) {
	ctx := context.Background()
	cloudKey := "CwsLCwsLCwsLCwsLCwsLCwsLCwsLCwsLCwsLCwsLCws="
	localKey := strings.Repeat("16", 32)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, cloudKey, r.Header.Get("x-turso-encryption-key"))
		require.Equal(t, "aes256gcm", r.Header.Get("x-turso-encryption-cipher"))
		require.NotContains(t, fmt.Sprint(r.Header), localKey)
		_, _ = w.Write([]byte{9, 10, 3, 114, 101, 118, 26, 0, 64, 1})
	}))
	defer server.Close()
	file := filepath.Join(t.TempDir(), "replica.db")
	config := TursoSyncDbConfig{Path: file, RemoteUrl: server.URL,
		ExperimentalFeatures: "sync_encryption", RemoteEncryptionCipher: "aes256gcm", RemoteEncryptionKey: cloudKey, LocalEncryptionKey: localKey}
	replica, err := NewTursoSyncDb(ctx, config)
	require.NoError(t, err)
	conn, err := replica.Connect(ctx)
	require.NoError(t, err)
	_, err = conn.Exec("CREATE TABLE t(value TEXT)")
	require.NoError(t, err)
	_, err = conn.Exec("INSERT INTO t VALUES ('binding private marker')")
	require.NoError(t, err)
	require.NoError(t, replica.Checkpoint(ctx))
	require.NoError(t, conn.Close())
	turso_sync_database_deinit(replica.db)
	meta, err := os.ReadFile(file + "-info")
	require.NoError(t, err)
	require.True(t, bytes.HasPrefix(meta, []byte("TSYNMETA")))
	data, err := os.ReadFile(file)
	require.NoError(t, err)
	require.NotContains(t, string(data), "binding private marker")
	noBootstrap := false
	config.BootstrapIfEmpty = &noBootstrap
	config.RemoteUrl = ""
	config.RemoteEncryptionKey = ""
	replica, err = NewTursoSyncDb(ctx, config)
	require.NoError(t, err)
	conn, err = replica.Connect(ctx)
	require.NoError(t, err)
	var value string
	require.NoError(t, conn.QueryRow("SELECT value FROM t").Scan(&value))
	require.Equal(t, "binding private marker", value)
	require.NoError(t, conn.Close())
	turso_sync_database_deinit(replica.db)
	config.LocalEncryptionKey = strings.Repeat("17", 32)
	_, err = NewTursoSyncDb(ctx, config)
	require.Error(t, err)
}
