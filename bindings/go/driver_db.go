package turso

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"strings"
	"sync"
	"time"

	turso_libs "github.com/tursodatabase/turso-go-platform-libs"
)

// define all package level errors here
var (
	ErrTursoStmtClosed = errors.New("turso: statement closed")
	ErrTursoConnClosed = errors.New("turso: connection closed")
	ErrTursoRowsClosed = errors.New("turso: rows closed")
	ErrTursoTxDone     = errors.New("turso: transaction done")
)

// define all package level structs here

type tursoDbDriver struct{}

type tursoDbConnection struct {
	db      TursoDatabase
	conn    TursoConnection
	extraIo func() error

	mu          sync.Mutex
	closed      bool
	busyTimeout int // current busy timeout in milliseconds
	// keep flags for configuration if needed
	async bool
}

type tursoDbStatement struct {
	conn       *tursoDbConnection
	stmt       TursoStatement
	sql        string
	numInputs  int
	nameMap    map[string]int
	activeRows *tursoDbRows
	needsReset bool
	closed     bool
}

type tursoDbRows struct {
	conn      *tursoDbConnection
	stmt      TursoStatement
	owner     *tursoDbStatement
	columns   []string
	decltypes []string
	// hasRow is true while the statement is on a row that Next has not returned.
	// QueryContext takes the first step, so this is the case for the first row.
	hasRow bool
	done   bool

	closed bool
}

type tursoDbResult struct {
	lastInsertId int64
	rowsAffected int64
}

type tursoDbTx struct {
	conn *tursoDbConnection
	done bool
}

// register driver
func init() {
	sql.Register("turso", &tursoDbDriver{})
}

// Extra constructor for *tursoDbConnection instance which can be used to intergrate with turso Db driver
// extr_io parameter is the arbitrary IO function which will be executed together with turso_statement_run_io
func NewConnection(conn TursoConnection, extraIo func() error) *tursoDbConnection {
	return &tursoDbConnection{
		conn:    conn,
		extraIo: extraIo,
	}
}

// Optional helper to run global setup (logger and log level).
func Setup(config TursoConfig) error {
	InitLibrary(turso_libs.LoadTursoLibraryConfig{})
	return turso_setup(config)
}

// Implement sql.Driver methods
func (d *tursoDbDriver) Open(dsn string) (driver.Conn, error) {
	InitLibrary(turso_libs.LoadTursoLibraryConfig{})
	config, err := parseDSN(dsn)
	if err != nil {
		return nil, err
	}
	db, err := turso_database_new(config)
	if err != nil {
		return nil, err
	}
	if err := turso_database_open(db); err != nil {
		turso_database_deinit(db)
		return nil, err
	}
	c, err := turso_database_connect(db)
	if err != nil {
		turso_database_deinit(db)
		return nil, err
	}
	// Apply busy timeout - use default if not explicitly set
	// A value of -1 in config means explicitly disabled (no timeout)
	// A value of 0 means use the default timeout
	// A positive value is used as-is
	timeout := config.BusyTimeout
	if timeout == 0 {
		timeout = DefaultBusyTimeout // Apply sensible default
	} else if timeout < 0 {
		timeout = 0 // -1 means explicitly disable
	}
	if timeout > 0 {
		turso_connection_set_busy_timeout_ms(c, int64(timeout))
	}
	return &tursoDbConnection{
		db:          db,
		conn:        c,
		busyTimeout: timeout,
		async:       config.AsyncIO,
	}, nil
}

// --- driver.Conn and friends ---

// Ensure tursoDbConnection implements required interfaces.
var (
	_ driver.Conn               = (*tursoDbConnection)(nil)
	_ driver.ConnPrepareContext = (*tursoDbConnection)(nil)
	_ driver.ExecerContext      = (*tursoDbConnection)(nil)
	_ driver.QueryerContext     = (*tursoDbConnection)(nil)
	_ driver.Pinger             = (*tursoDbConnection)(nil)
	_ driver.ConnBeginTx        = (*tursoDbConnection)(nil)
)

func (c *tursoDbConnection) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *tursoDbConnection) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkOpenLocked(); err != nil {
		return nil, err
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	stmt, tail, err := turso_connection_prepare_first(c.conn, query)
	if err != nil {
		return nil, err
	}
	if stmt == nil {
		return nil, statusToError(TURSO_ERROR, "The supplied SQL string contains no statements")
	}
	num := int(turso_statement_parameters_count(stmt))
	cLen := len(query)
	if nul := strings.IndexByte(query, 0); nul >= 0 {
		cLen = nul
	}
	if tail < cLen {
		// Multi-statement SQL cannot reuse a single compiled handle;
		// keep stmt nil so executions run through execLocked/queryLocked.
		turso_statement_deinit(stmt)
		return &tursoDbStatement{
			conn:      c,
			sql:       query,
			numInputs: num,
		}, nil
	}
	nameMap := buildParamNameMap(stmt, num)

	return &tursoDbStatement{
		conn:      c,
		stmt:      stmt,
		sql:       query,
		numInputs: num,
		nameMap:   nameMap,
	}, nil
}

func (c *tursoDbConnection) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	// Close connection and deinit resources
	if c.conn != nil {
		_ = turso_connection_close(c.conn)
		turso_connection_deinit(c.conn)
		c.conn = nil
	}
	if c.db != nil {
		turso_database_deinit(c.db)
		c.db = nil
	}
	c.closed = true
	return nil
}

func (c *tursoDbConnection) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *tursoDbConnection) BeginTx(ctx context.Context, _ driver.TxOptions) (driver.Tx, error) {
	if err := c.checkOpen(); err != nil {
		return nil, err
	}
	// Use BEGIN (snapshot isolation)
	_, err := c.ExecContext(ctx, "BEGIN", nil)
	if err != nil {
		return nil, err
	}
	return &tursoDbTx{conn: c}, nil
}

func (c *tursoDbConnection) Ping(ctx context.Context) error {
	if err := c.checkOpen(); err != nil {
		return err
	}
	// trivial ping: simple select constant
	rows, err := c.QueryContext(ctx, "SELECT 1", nil)
	if err != nil {
		return err
	}
	return rows.Close()
}

func (c *tursoDbConnection) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkOpenLocked(); err != nil {
		return nil, err
	}
	return c.execLocked(ctx, query, args)
}

func (c *tursoDbConnection) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkOpenLocked(); err != nil {
		return nil, err
	}
	return c.queryLocked(ctx, query, args)
}

// SetBusyTimeout sets the busy timeout for this connection in milliseconds.
// Pass 0 to disable the busy handler (immediate SQLITE_BUSY on contention).
// This method is thread-safe.
func (c *tursoDbConnection) SetBusyTimeout(timeoutMs int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.checkOpenLocked(); err != nil {
		return err
	}
	if timeoutMs < 0 {
		timeoutMs = 0
	}
	turso_connection_set_busy_timeout_ms(c.conn, int64(timeoutMs))
	c.busyTimeout = timeoutMs
	return nil
}

// GetBusyTimeout returns the current busy timeout in milliseconds.
// Returns 0 if the busy handler is disabled.
func (c *tursoDbConnection) GetBusyTimeout() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.busyTimeout
}

func (c *tursoDbConnection) checkOpen() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.checkOpenLocked()
}

func (c *tursoDbConnection) checkOpenLocked() error {
	if c.closed || c.conn == nil {
		return ErrTursoConnClosed
	}
	return nil
}

// --- Connector Pattern ---

// ConnectorOption configures a TursoConnector.
type ConnectorOption func(*TursoConnector)

// WithBusyTimeout sets the busy timeout in milliseconds.
// Use 0 to disable the busy handler, -1 to use the default (5000ms).
func WithBusyTimeout(ms int) ConnectorOption {
	return func(c *TursoConnector) {
		c.busyTimeout = ms
	}
}

// TursoConnector implements driver.Connector for programmatic configuration.
type TursoConnector struct {
	dsn         string
	busyTimeout int // -1 = use default, 0 = disabled, >0 = custom
}

// NewConnector creates a new TursoConnector with the given DSN and options.
// By default, uses the DefaultBusyTimeout (5000ms).
func NewConnector(dsn string, opts ...ConnectorOption) (*TursoConnector, error) {
	c := &TursoConnector{
		dsn:         dsn,
		busyTimeout: -1, // -1 means use default
	}
	for _, opt := range opts {
		opt(c)
	}
	return c, nil
}

// Connect implements driver.Connector.
func (c *TursoConnector) Connect(ctx context.Context) (driver.Conn, error) {
	InitLibrary(turso_libs.LoadTursoLibraryConfig{})
	config, err := parseDSN(c.dsn)
	if err != nil {
		return nil, err
	}
	// Override busy timeout from connector if set
	if c.busyTimeout >= 0 {
		// If connector explicitly sets 0, that means disabled
		// We use -1 internally to signal "disabled" to Open logic
		if c.busyTimeout == 0 {
			config.BusyTimeout = -1 // Will be converted to 0 in Open
		} else {
			config.BusyTimeout = c.busyTimeout
		}
	}
	// If busyTimeout is -1 (use default) and DSN didn't set one, leave it as 0
	// which will trigger the default in Open()

	db, err := turso_database_new(config)
	if err != nil {
		return nil, err
	}
	if err := turso_database_open(db); err != nil {
		turso_database_deinit(db)
		return nil, err
	}
	conn, err := turso_database_connect(db)
	if err != nil {
		turso_database_deinit(db)
		return nil, err
	}

	// Apply busy timeout - same logic as Open()
	timeout := config.BusyTimeout
	if timeout == 0 {
		timeout = DefaultBusyTimeout
	} else if timeout < 0 {
		timeout = 0
	}
	if timeout > 0 {
		turso_connection_set_busy_timeout_ms(conn, int64(timeout))
	}

	return &tursoDbConnection{
		db:          db,
		conn:        conn,
		busyTimeout: timeout,
		async:       config.AsyncIO,
	}, nil
}

// Driver implements driver.Connector.
func (c *TursoConnector) Driver() driver.Driver {
	return &tursoDbDriver{}
}

// Ensure TursoConnector implements driver.Connector
var _ driver.Connector = (*TursoConnector)(nil)

// --- driver.Stmt and friends ---

// Ensure tursoDbStatement implements required interfaces.
var (
	_ driver.Stmt             = (*tursoDbStatement)(nil)
	_ driver.StmtExecContext  = (*tursoDbStatement)(nil)
	_ driver.StmtQueryContext = (*tursoDbStatement)(nil)
)

func (s *tursoDbStatement) Close() error {
	s.conn.mu.Lock()
	defer s.conn.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	// Defer reset/deinit to rows.Close if rows are still open on this statement.
	if s.activeRows != nil {
		return nil
	}
	if s.stmt != nil {
		stmt := s.stmt
		s.stmt = nil
		return resetAndDeinitStmt(stmt, s.needsReset && !s.conn.closed)
	}
	return nil
}

func (s *tursoDbStatement) NumInput() int {
	return s.numInputs
}

func (s *tursoDbStatement) Exec(args []driver.Value) (driver.Result, error) {
	named := make([]driver.NamedValue, len(args))
	for i, v := range args {
		named[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return s.ExecContext(context.Background(), named)
}

func (s *tursoDbStatement) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	s.conn.mu.Lock()
	defer s.conn.mu.Unlock()
	if err := s.conn.checkOpenLocked(); err != nil {
		return nil, err
	}
	if s.closed {
		return nil, ErrTursoStmtClosed
	}
	if s.stmt == nil {
		return s.conn.execLocked(ctx, s.sql, args)
	}
	stmt, standalone, err := s.prepareExecLocked(ctx, args)
	if err != nil {
		return nil, err
	}
	affected, err := s.conn.executeFully(ctx, stmt)
	var res tursoDbResult
	if err == nil {
		// Record result before resetting the statement.
		res.recordStatement(s.conn.conn, affected)
	}
	var resetErr error
	if standalone {
		resetErr = resetAndDeinitStmt(stmt, !s.conn.closed)
	} else if !s.conn.closed {
		resetErr = s.resetStmtLocked()
	}
	if err != nil {
		return nil, err
	}
	if resetErr != nil {
		return nil, resetErr
	}
	return &res, nil
}

func (s *tursoDbStatement) Query(args []driver.Value) (driver.Rows, error) {
	named := make([]driver.NamedValue, len(args))
	for i, v := range args {
		named[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return s.QueryContext(context.Background(), named)
}

func (s *tursoDbStatement) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	s.conn.mu.Lock()
	defer s.conn.mu.Unlock()
	if err := s.conn.checkOpenLocked(); err != nil {
		return nil, err
	}
	if s.closed {
		return nil, ErrTursoStmtClosed
	}
	if s.stmt == nil {
		return s.conn.queryLocked(ctx, s.sql, args)
	}
	stmt, standalone, err := s.prepareExecLocked(ctx, args)
	if err != nil {
		return nil, err
	}
	rows, err := s.conn.startRowsLocked(stmt)
	if err != nil {
		if standalone {
			_ = resetAndDeinitStmt(stmt, true)
		} else {
			_ = s.resetStmtLocked()
		}
		return nil, err
	}
	if !standalone {
		rows.owner = s
		s.activeRows = rows
	}
	return rows, nil
}

// prepareExecLocked validates state and arguments, then resets/binds s.stmt or
// compiles a standalone fallback statement when activeRows is open.
// Caller must hold s.conn.mu.
func (s *tursoDbStatement) prepareExecLocked(ctx context.Context, args []driver.NamedValue) (TursoStatement, bool, error) {
	if err := s.conn.checkOpenLocked(); err != nil {
		return nil, false, err
	}
	if s.closed || s.stmt == nil {
		return nil, false, ErrTursoStmtClosed
	}
	if ctx.Err() != nil {
		return nil, false, ctx.Err()
	}
	var posBuf [16]int
	positions, err := resolveArgPositions(posBuf[:0], args, s.numInputs, s.nameMap)
	if err != nil {
		return nil, false, err
	}
	if s.activeRows != nil {
		// Another Rows iterator is still using s.stmt; compile an independent
		// handle so the open iterator is not truncated or disturbed.
		stmt, err := turso_connection_prepare_single(s.conn.conn, s.sql)
		if err != nil {
			return nil, false, err
		}
		if err := bindResolvedArgs(stmt, positions, args); err != nil {
			_ = resetAndDeinitStmt(stmt, true)
			return nil, false, err
		}
		return stmt, true, nil
	}
	if s.needsReset {
		if err := s.resetStmtLocked(); err != nil {
			return nil, false, err
		}
	}
	s.needsReset = true
	if err := bindResolvedArgs(s.stmt, positions, args); err != nil {
		_ = s.resetStmtLocked()
		return nil, false, err
	}
	return s.stmt, false, nil
}

// resetStmtLocked resets s.stmt and clears needsReset on success.
// Caller must hold s.conn.mu.
func (s *tursoDbStatement) resetStmtLocked() error {
	if err := turso_statement_reset(s.stmt); err != nil {
		return err
	}
	s.needsReset = false
	return nil
}

// execLocked runs one or more SQL statements on c.
// Caller must hold c.mu and have checked that c is open.
func (c *tursoDbConnection) execLocked(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	// Multi-statement support for Exec-family
	var res tursoDbResult
	offset := 0
	first := true
	for {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		rest := query[offset:]
		if strings.TrimSpace(rest) == "" {
			break
		}
		stmt, tail, err := turso_connection_prepare_first(c.conn, rest)
		if err != nil {
			return nil, err
		}
		if stmt == nil {
			break
		}
		// Calculate absolute offset advance
		offset += tail

		// Bind only for the first statement
		if first {
			if err := bindArgs(stmt, args); err != nil {
				_ = turso_statement_finalize(stmt)
				turso_statement_deinit(stmt)
				return nil, err
			}
		}
		// Execute statement fully
		affected, err := c.executeFully(ctx, stmt)
		if err == nil {
			res.recordStatement(c.conn, affected)
		}
		// finalize and deinit regardless of status
		_ = turso_statement_finalize(stmt)
		turso_statement_deinit(stmt)
		if err != nil {
			return nil, err
		}
		first = false
		// continue with the rest of the query string
	}
	return &res, nil
}

// queryLocked prepares, binds and starts a query statement on c.
// Caller must hold c.mu and have checked that c is open.
func (c *tursoDbConnection) queryLocked(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	// Only single-statement queries supported here
	stmt, err := turso_connection_prepare_single(c.conn, query)
	if err != nil {
		return nil, err
	}
	if err := bindArgs(stmt, args); err != nil {
		_ = turso_statement_finalize(stmt)
		turso_statement_deinit(stmt)
		return nil, err
	}
	rows, err := c.startRowsLocked(stmt)
	if err != nil {
		_ = resetAndDeinitStmt(stmt, true)
		return nil, err
	}
	return rows, nil
}

// startRowsLocked takes the first step of a bound statement. The step compiles
// the statement again if the schema changed. database/sql allocates the
// destination of Next from Columns, so the step must come before Columns.
// On error the caller still owns stmt.
// Caller must hold c.mu.
func (c *tursoDbConnection) startRowsLocked(stmt TursoStatement) (*tursoDbRows, error) {
	hasRow, err := c.stepLocked(stmt)
	if err != nil {
		return nil, err
	}
	return &tursoDbRows{
		conn:   c,
		stmt:   stmt,
		hasRow: hasRow,
		done:   !hasRow,
	}, nil
}

// --- driver.Rows ---

// Ensure tursoDbRows implements the required interface.
var _ driver.Rows = (*tursoDbRows)(nil)

func (r *tursoDbRows) Columns() []string {
	r.conn.mu.Lock()
	defer r.conn.mu.Unlock()
	if r.columns != nil {
		return r.columns
	}
	if r.closed || r.stmt == nil || r.conn.checkOpenLocked() != nil {
		return nil
	}
	n := int(turso_statement_column_count(r.stmt))
	cols := make([]string, n)
	for i := 0; i < n; i++ {
		cols[i] = turso_statement_column_name(r.stmt, i)
	}
	r.columns = cols
	return cols
}

func (r *tursoDbRows) Close() error {
	r.conn.mu.Lock()
	defer r.conn.mu.Unlock()
	if r.closed || r.stmt == nil {
		r.closed = true
		r.stmt = nil
		return nil
	}
	stmt := r.stmt
	r.stmt = nil
	r.closed = true
	if r.owner != nil {
		if r.owner.activeRows == r {
			r.owner.activeRows = nil
		}
		if r.owner.closed {
			r.owner.stmt = nil
			return resetAndDeinitStmt(stmt, !r.conn.closed)
		}
		if !r.conn.closed {
			return r.owner.resetStmtLocked()
		}
		return nil
	}
	return resetAndDeinitStmt(stmt, !r.conn.closed)
}

func (r *tursoDbRows) Next(dest []driver.Value) error {
	r.conn.mu.Lock()
	defer r.conn.mu.Unlock()
	if r.closed || r.stmt == nil {
		return io.EOF
	}
	if err := r.conn.checkOpenLocked(); err != nil {
		return err
	}
	if r.done {
		return io.EOF
	}
	if !r.hasRow {
		hasRow, err := r.conn.stepLocked(r.stmt)
		if err != nil {
			return err
		}
		r.hasRow = hasRow
		r.done = !hasRow
		if r.done {
			return io.EOF
		}
	}
	n := int(turso_statement_column_count(r.stmt))
	if len(dest) != n {
		// Keep hasRow, so that a call with the correct length returns this row.
		return fmt.Errorf("turso: expected %d dests, got %d", n, len(dest))
	}
	if r.decltypes == nil {
		decltypes := make([]string, n)
		for i := 0; i < n; i++ {
			decltypes[i] = turso_statement_column_decltype(r.stmt, i)
		}
		r.decltypes = decltypes
	}
	for i := 0; i < n; i++ {
		switch turso_statement_row_value_kind(r.stmt, i) {
		case TURSO_TYPE_NULL:
			dest[i] = nil
		case TURSO_TYPE_INTEGER:
			dest[i] = turso_statement_row_value_int(r.stmt, i)
		case TURSO_TYPE_REAL:
			dest[i] = turso_statement_row_value_double(r.stmt, i)
		case TURSO_TYPE_TEXT:
			text := turso_statement_row_value_text(r.stmt, i)
			// Check if column type indicates a time value
			if isTimeColumn(r.decltypes[i]) {
				if t, err := parseTimeString(text); err == nil {
					dest[i] = t
				} else {
					dest[i] = text
				}
			} else {
				dest[i] = text
			}
		case TURSO_TYPE_BLOB:
			dest[i] = turso_statement_row_value_bytes(r.stmt, i)
		default:
			dest[i] = nil
		}
	}
	r.hasRow = false
	return nil
}

// stepLocked steps stmt to its next row and runs the IO that it needs.
// It returns false when the statement is done.
// It does not take a context, because it must not stop while IO is pending: a
// reset waits for that IO, and on a partially synced database only extraIo can
// complete it.
// Caller must hold c.mu.
func (c *tursoDbConnection) stepLocked(stmt TursoStatement) (bool, error) {
	for {
		status, err := turso_statement_step(stmt)
		if err != nil {
			return false, err
		}
		switch status {
		case TURSO_ROW:
			return true, nil
		case TURSO_DONE:
			return false, nil
		case TURSO_IO:
			if c.extraIo != nil {
				if err := c.extraIo(); err != nil {
					return false, err
				}
			}
			if err := turso_statement_run_io(stmt); err != nil {
				return false, err
			}
		case TURSO_OK:
			// Continue stepping
		default:
			return false, ErrTursoGeneric
		}
	}
}

// --- driver.Result ---

var _ driver.Result = (*tursoDbResult)(nil)

func (r *tursoDbResult) LastInsertId() (int64, error) {
	return r.lastInsertId, nil
}

func (r *tursoDbResult) RowsAffected() (int64, error) {
	return r.rowsAffected, nil
}

func (r *tursoDbResult) recordStatement(conn TursoConnection, affected uint64) {
	if affected > uint64(math.MaxInt64-r.rowsAffected) {
		r.rowsAffected = math.MaxInt64
	} else {
		r.rowsAffected += int64(affected)
	}
	r.lastInsertId = turso_connection_last_insert_rowid(conn)
}

// --- driver.Tx ---

var _ driver.Tx = (*tursoDbTx)(nil)

func (tx *tursoDbTx) Commit() error {
	if tx.done {
		return ErrTursoTxDone
	}
	_, err := tx.conn.ExecContext(context.Background(), "COMMIT", nil)
	tx.done = true
	return err
}

func (tx *tursoDbTx) Rollback() error {
	if tx.done {
		return ErrTursoTxDone
	}
	_, err := tx.conn.ExecContext(context.Background(), "ROLLBACK", nil)
	tx.done = true
	return err
}

// Helpers

// parseDSN supports format: <path>[?experimental=<string>&async=0|1&vfs=<string>&encryption_cipher=<string>&encryption_hexkey=<string>&_busy_timeout=<int>]
func parseDSN(dsn string) (TursoDatabaseConfig, error) {
	config := TursoDatabaseConfig{Path: dsn}
	qMark := strings.IndexByte(dsn, '?')
	if qMark >= 0 {
		config.Path = dsn[:qMark]
		rawQuery := dsn[qMark+1:]
		vals, err := url.ParseQuery(rawQuery)
		if err != nil {
			return TursoDatabaseConfig{}, err
		}
		if v := vals.Get("experimental"); v != "" {
			config.ExperimentalFeatures = v
		}
		if v := vals.Get("async"); v != "" {
			config.AsyncIO = v == "1" || strings.EqualFold(v, "true") || strings.EqualFold(v, "yes")
		}
		if v := vals.Get("vfs"); v != "" {
			config.Vfs = v
		}
		if v := vals.Get("encryption_cipher"); v != "" {
			config.Encryption.Cipher = v
		}
		if v := vals.Get("encryption_hexkey"); v != "" {
			config.Encryption.Hexkey = v
		}
		if v := vals.Get("_busy_timeout"); v != "" {
			var timeout int
			if _, err := fmt.Sscanf(v, "%d", &timeout); err == nil {
				config.BusyTimeout = timeout
			}
		}
	}
	return config, nil
}

func (c *tursoDbConnection) executeFully(ctx context.Context, stmt TursoStatement) (uint64, error) {
	var latest uint64
	for {
		if ctx != nil && ctx.Err() != nil {
			return 0, ctx.Err()
		}
		status, changes, err := turso_statement_execute(stmt)
		if err != nil {
			return 0, err
		}
		latest = changes
		switch status {
		case TURSO_DONE:
			return latest, nil
		case TURSO_IO:
			// perform one IO iteration and retry
			if c.extraIo != nil {
				if err := c.extraIo(); err != nil {
					return 0, err
				}
			}
			if err := turso_statement_run_io(stmt); err != nil {
				return 0, err
			}
			continue
		case TURSO_ROW:
			// Exhaust rows until DONE
			for {
				if ctx != nil && ctx.Err() != nil {
					return 0, ctx.Err()
				}
				st, err := turso_statement_step(stmt)
				if err != nil {
					return 0, err
				}
				if st == TURSO_ROW {
					continue
				}
				if st == TURSO_DONE {
					return latest, nil
				}
				if st == TURSO_IO {
					if c.extraIo != nil {
						if err := c.extraIo(); err != nil {
							return 0, err
						}
					}
					if err := turso_statement_run_io(stmt); err != nil {
						return 0, err
					}
					continue
				}
				// Continue on OK or others
			}
		case TURSO_OK:
			// keep going; step to progress
			st, err := turso_statement_step(stmt)
			if err != nil {
				return 0, err
			}
			if st == TURSO_DONE {
				return latest, nil
			}
			if st == TURSO_IO {
				if c.extraIo != nil {
					if err := c.extraIo(); err != nil {
						return 0, err
					}
				}
				if err := turso_statement_run_io(stmt); err != nil {
					return 0, err
				}
			}
			// and loop again
		default:
			return 0, statusToError(status, "")
		}
	}
}

// resetAndDeinitStmt optionally resets stmt before freeing its C handle.
func resetAndDeinitStmt(stmt TursoStatement, shouldReset bool) error {
	var resetErr error
	if shouldReset {
		resetErr = turso_statement_reset(stmt)
	}
	turso_statement_deinit(stmt)
	return resetErr
}

// bindArgs binds ordered and named values to a statement.
// Named values are resolved via turso_statement_parameter_name, otherwise ordinal positions are used (1-based).
func bindArgs(stmt TursoStatement, args []driver.NamedValue) error {
	paramCount := int(turso_statement_parameters_count(stmt))
	var nameMap map[string]int
	for _, nv := range args {
		if nv.Name != "" {
			nameMap = buildParamNameMap(stmt, paramCount)
			break
		}
	}
	var posBuf [16]int
	positions, err := resolveArgPositions(posBuf[:0], args, paramCount, nameMap)
	if err != nil {
		return err
	}
	return bindResolvedArgs(stmt, positions, args)
}

// buildParamNameMap builds a bare-name -> 1-based position map from statement metadata.
// Go's database/sql strips the SQL prefix from named parameters:
// sql.Named("a", v) arrives as Name="a", but the statement knows
// the full name (e.g. ":a", "@a", "$a").
func buildParamNameMap(stmt TursoStatement, paramCount int) map[string]int {
	if paramCount <= 0 {
		return nil
	}
	var nameMap map[string]int
	for i := 1; i <= paramCount; i++ {
		pname := turso_statement_parameter_name(stmt, i)
		if pname == "" {
			continue
		}
		bare := strings.TrimLeft(pname, ":@$")
		if bare != "" {
			if nameMap == nil {
				nameMap = make(map[string]int, paramCount)
			}
			nameMap[bare] = i
		}
	}
	return nameMap
}

// resolveArgPositions validates argument count and resolves named parameters
// to 1-based positions before mutating statement state.
func resolveArgPositions(dst []int, args []driver.NamedValue, paramCount int, nameMap map[string]int) ([]int, error) {
	if paramCount >= 0 && len(args) != paramCount {
		return nil, fmt.Errorf("turso: got %d args, want %d", len(args), paramCount)
	}
	if len(args) == 0 {
		return nil, nil
	}
	var positions []int
	if len(args) <= cap(dst) {
		positions = dst[:len(args)]
	} else {
		positions = make([]int, len(args))
	}
	for idx, nv := range args {
		pos := idx + 1
		if nv.Name != "" {
			p, ok := nameMap[nv.Name]
			if !ok {
				return nil, fmt.Errorf("turso: unknown named parameter %q", nv.Name)
			}
			pos = p
		} else if nv.Ordinal > 0 {
			pos = nv.Ordinal
		}
		positions[idx] = pos
	}
	return positions, nil
}

func bindResolvedArgs(stmt TursoStatement, positions []int, args []driver.NamedValue) error {
	for idx, nv := range args {
		if err := bindOne(stmt, positions[idx], nv.Value); err != nil {
			return err
		}
	}
	return nil
}

func bindOne(stmt TursoStatement, position int, v any) error {
	if v == nil {
		return turso_statement_bind_positional_null(stmt, position)
	}
	switch x := v.(type) {
	case int:
		return turso_statement_bind_positional_int(stmt, position, int64(x))
	case int8:
		return turso_statement_bind_positional_int(stmt, position, int64(x))
	case int16:
		return turso_statement_bind_positional_int(stmt, position, int64(x))
	case int32:
		return turso_statement_bind_positional_int(stmt, position, int64(x))
	case int64:
		return turso_statement_bind_positional_int(stmt, position, x)
	case uint:
		return turso_statement_bind_positional_int(stmt, position, int64(x))
	case uint8:
		return turso_statement_bind_positional_int(stmt, position, int64(x))
	case uint16:
		return turso_statement_bind_positional_int(stmt, position, int64(x))
	case uint32:
		return turso_statement_bind_positional_int(stmt, position, int64(x))
	case uint64:
		// cap at MaxInt64 to avoid overflow
		i := int64(0)
		if x > uint64(math.MaxInt64) {
			i = math.MaxInt64
		} else {
			i = int64(x)
		}
		return turso_statement_bind_positional_int(stmt, position, i)
	case float32:
		return turso_statement_bind_positional_double(stmt, position, float64(x))
	case float64:
		return turso_statement_bind_positional_double(stmt, position, x)
	case bool:
		if x {
			return turso_statement_bind_positional_int(stmt, position, 1)
		}
		return turso_statement_bind_positional_int(stmt, position, 0)
	case []byte:
		return turso_statement_bind_positional_blob(stmt, position, x)
	case string:
		return turso_statement_bind_positional_text(stmt, position, x)
	case time.Time:
		// encode as RFC3339Nano string
		return turso_statement_bind_positional_text(stmt, position, x.Format(time.RFC3339Nano))
	default:
		// Fallback to fmt to string
		return turso_statement_bind_positional_text(stmt, position, fmt.Sprint(v))
	}
}

// isTimeColumn checks if the column declared type indicates a time/date column.
// This matches the behavior of github.com/mattn/go-sqlite3.
func isTimeColumn(decltype string) bool {
	if decltype == "" {
		return false
	}
	// Case-insensitive exact match for TIMESTAMP, DATETIME, DATE
	// Matches go-sqlite3 behavior: https://github.com/mattn/go-sqlite3/blob/master/sqlite3_type.go
	upper := strings.ToUpper(decltype)
	return upper == "TIMESTAMP" || upper == "DATETIME" || upper == "DATE"
}

// SQLiteTimestampFormats are the timestamp formats supported by go-sqlite3.
// https://github.com/mattn/go-sqlite3/blob/master/sqlite3.go
var SQLiteTimestampFormats = []string{
	"2006-01-02 15:04:05.999999999-07:00",
	"2006-01-02T15:04:05.999999999-07:00",
	"2006-01-02 15:04:05.999999999",
	"2006-01-02T15:04:05.999999999",
	"2006-01-02 15:04:05",
	"2006-01-02T15:04:05",
	"2006-01-02 15:04",
	"2006-01-02T15:04",
	"2006-01-02",
}

// parseTimeString attempts to parse a string as a time.Time value.
// This matches the behavior of github.com/mattn/go-sqlite3.
func parseTimeString(s string) (time.Time, error) {
	// Strip trailing "Z" suffix before parsing (go-sqlite3 behavior)
	s = strings.TrimSuffix(s, "Z")
	for _, format := range SQLiteTimestampFormats {
		if t, err := time.ParseInLocation(format, s, time.UTC); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("cannot parse %q as time", s)
}
