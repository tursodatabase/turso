// Command synctest-go-driver runs synctest client steps with the Go sync SDK.
// testing/synctest/drivers/PROTOCOL.md describes the protocol.
package main

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"time"

	turso_libs "github.com/tursodatabase/turso-go-platform-libs"
	turso "turso.tech/database/tursogo"
)

type request struct {
	ID         json.RawMessage `json:"id"`
	Cmd        string          `json:"cmd"`
	Path       string          `json:"path"`
	URL        string          `json:"url"`
	ClientName string          `json:"client_name"`
	Ungated    bool            `json:"ungated"`
	Conn       string          `json:"conn"`
	Stmts      []string        `json:"stmts"`
	Task       string          `json:"task"`
	Op         *request        `json:"op"`
}

type response struct {
	ID    json.RawMessage `json:"id"`
	Ok    bool            `json:"ok"`
	Rows  [][]any         `json:"rows,omitempty"`
	Error string          `json:"error,omitempty"`
}

type driver struct {
	ctx    context.Context
	config turso.TursoSyncDbConfig

	// mu guards db, pool, conns and tasks.
	mu    sync.Mutex
	db    *turso.TursoSyncDb
	pool  *sql.DB
	conns map[string]*sql.Conn
	tasks map[string]chan response

	outMu sync.Mutex
	out   *bufio.Writer
}

func main() {
	initLibrary()
	d := &driver{
		ctx:   context.Background(),
		conns: map[string]*sql.Conn{},
		tasks: map[string]chan response{},
		out:   bufio.NewWriter(os.Stdout),
	}
	in := bufio.NewScanner(os.Stdin)
	in.Buffer(make([]byte, 1<<20), 1<<30)
	for in.Scan() {
		line := in.Bytes()
		if len(line) == 0 {
			continue
		}
		var req request
		if err := json.Unmarshal(line, &req); err != nil {
			fmt.Fprintf(os.Stderr, "synctest-go-driver: bad request %q: %v\n", line, err)
			os.Exit(1)
		}
		d.write(d.handle(&req))
	}
	if err := in.Err(); err != nil {
		fmt.Fprintf(os.Stderr, "synctest-go-driver: read stdin: %v\n", err)
		os.Exit(1)
	}
	d.mu.Lock()
	d.closeAll()
	d.mu.Unlock()
}

// initLibrary loads the native library of the local build, not the library embedded in
// the Go module: the driver tests the code of this repository. If DYLD_LIBRARY_PATH
// (LD_LIBRARY_PATH on Linux, PATH on Windows) does not contain the library, the driver
// also looks in target/debug next to its own binary (target/synctest-go-driver).
func initLibrary() {
	envVar, name, sep := "LD_LIBRARY_PATH", "libturso_sync_sdk_kit.so", ":"
	switch runtime.GOOS {
	case "darwin":
		envVar, name = "DYLD_LIBRARY_PATH", "libturso_sync_sdk_kit.dylib"
	case "windows":
		envVar, name, sep = "PATH", "turso_sync_sdk_kit.dll", ";"
	}
	if exe, err := os.Executable(); err == nil {
		dir := filepath.Join(filepath.Dir(exe), "debug")
		if _, err := os.Stat(filepath.Join(dir, name)); err == nil {
			cur := os.Getenv(envVar)
			if cur == "" {
				os.Setenv(envVar, dir)
			} else {
				os.Setenv(envVar, cur+sep+dir)
			}
		}
	}
	turso.InitLibrary(turso_libs.LoadTursoLibraryConfig{LoadStrategy: turso_libs.SystemLibraryLoadStrategy})
}

func (d *driver) write(resp response) {
	data, err := json.Marshal(resp)
	if err != nil {
		data, _ = json.Marshal(response{ID: resp.ID, Error: "encode response: " + err.Error()})
	}
	d.outMu.Lock()
	defer d.outMu.Unlock()
	d.out.Write(data)
	d.out.WriteByte('\n')
	d.out.Flush()
}

func (d *driver) handle(req *request) response {
	switch req.Cmd {
	case "spawn":
		if req.Op == nil {
			return fail(req.ID, errors.New("spawn without op"))
		}
		switch req.Op.Cmd {
		case "open", "spawn", "wait":
			return fail(req.ID, fmt.Errorf("spawn of %q is not allowed", req.Op.Cmd))
		}
		done := make(chan response, 1)
		d.mu.Lock()
		if _, ok := d.tasks[req.Task]; ok {
			d.mu.Unlock()
			return fail(req.ID, fmt.Errorf("task %q already exists", req.Task))
		}
		d.tasks[req.Task] = done
		d.mu.Unlock()
		op := req.Op
		go func() { done <- d.run(op) }()
		return response{ID: req.ID, Ok: true}
	case "wait":
		d.mu.Lock()
		done, ok := d.tasks[req.Task]
		delete(d.tasks, req.Task)
		d.mu.Unlock()
		if !ok {
			return fail(req.ID, fmt.Errorf("unknown task %q", req.Task))
		}
		resp := <-done
		resp.ID = req.ID
		return resp
	default:
		return d.run(req)
	}
}

func (d *driver) run(req *request) response {
	rows, err := d.dispatch(req)
	if err != nil {
		return fail(req.ID, err)
	}
	return response{ID: req.ID, Ok: true, Rows: rows}
}

func fail(id json.RawMessage, err error) response {
	return response{ID: id, Ok: false, Error: err.Error()}
}

func (d *driver) dispatch(req *request) ([][]any, error) {
	switch req.Cmd {
	case "open":
		d.config = turso.TursoSyncDbConfig{
			Path:       req.Path,
			RemoteUrl:  req.URL,
			ClientName: req.ClientName,
		}
		return nil, d.open()
	case "exec":
		return d.exec(req.Conn, req.Stmts)
	case "pull":
		return d.pull()
	case "push":
		db, err := d.database()
		if err != nil {
			return nil, err
		}
		return nil, db.Push(d.ctx)
	case "sync":
		db, err := d.database()
		if err != nil {
			return nil, err
		}
		if err := db.Push(d.ctx); err != nil {
			return nil, err
		}
		return d.pull()
	case "checkpoint":
		db, err := d.database()
		if err != nil {
			return nil, err
		}
		return nil, db.Checkpoint(d.ctx)
	case "reopen":
		d.mu.Lock()
		d.closeAll()
		d.mu.Unlock()
		return nil, d.open()
	case "close":
		name := connName(req.Conn)
		d.mu.Lock()
		conn, ok := d.conns[name]
		delete(d.conns, name)
		d.mu.Unlock()
		if !ok {
			return nil, nil
		}
		return nil, conn.Close()
	default:
		return nil, fmt.Errorf("unknown command %q", req.Cmd)
	}
}

func (d *driver) open() error {
	db, err := turso.NewTursoSyncDb(d.ctx, d.config)
	if err != nil {
		return err
	}
	pool, err := db.Connect(d.ctx)
	if err != nil {
		return err
	}
	// A closed *sql.Conn returns its connection to the pool. Without idle connections the
	// pool closes it, so an open transaction does not stay on a pooled connection.
	pool.SetMaxIdleConns(0)
	d.mu.Lock()
	d.db, d.pool = db, pool
	d.mu.Unlock()
	return nil
}

// closeAll closes all connections and the pool. The caller holds d.mu. The Go SDK has
// no function that closes a TursoSyncDb, so the driver only drops it.
func (d *driver) closeAll() {
	for name, conn := range d.conns {
		conn.Close()
		delete(d.conns, name)
	}
	if d.pool != nil {
		d.pool.Close()
	}
	d.db, d.pool = nil, nil
}

func (d *driver) database() (*turso.TursoSyncDb, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.db == nil {
		return nil, errors.New("database is not open")
	}
	return d.db, nil
}

func (d *driver) pull() ([][]any, error) {
	db, err := d.database()
	if err != nil {
		return nil, err
	}
	changed, err := db.Pull(d.ctx)
	if err != nil {
		return nil, err
	}
	return [][]any{{changed}}, nil
}

func connName(name string) string {
	if name == "" {
		return "main"
	}
	return name
}

// connection returns the dedicated connection with this name and opens it at its first
// use. Each name has its own *sql.Conn, because a transaction must stay on one connection.
func (d *driver) connection(name string) (*sql.Conn, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if conn, ok := d.conns[name]; ok {
		return conn, nil
	}
	if d.pool == nil {
		return nil, errors.New("database is not open")
	}
	conn, err := d.pool.Conn(d.ctx)
	if err != nil {
		return nil, err
	}
	d.conns[name] = conn
	return conn, nil
}

func (d *driver) exec(name string, stmts []string) ([][]any, error) {
	conn, err := d.connection(connName(name))
	if err != nil {
		return nil, err
	}
	out := [][]any{}
	for _, stmt := range stmts {
		rows, err := query(d.ctx, conn, stmt)
		if err != nil {
			return nil, err
		}
		out = append(out, rows...)
	}
	return out, nil
}

func query(ctx context.Context, conn *sql.Conn, stmt string) ([][]any, error) {
	rows, err := conn.QueryContext(ctx, stmt)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	out := [][]any{}
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		row := make([]any, len(cols))
		for i, v := range vals {
			row[i] = encode(v)
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func encode(v any) any {
	switch v := v.(type) {
	case nil:
		return nil
	case int64:
		return map[string]string{"i": strconv.FormatInt(v, 10)}
	case float64:
		return map[string]float64{"f": v}
	case string:
		return map[string]string{"t": v}
	case []byte:
		return map[string]string{"b": base64.StdEncoding.EncodeToString(v)}
	case bool:
		return v
	case time.Time:
		// The SDK converts text in DATE/TIME columns to time.Time.
		return map[string]string{"t": v.Format(time.RFC3339Nano)}
	default:
		return map[string]string{"t": fmt.Sprint(v)}
	}
}
