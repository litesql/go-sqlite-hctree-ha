package sqliteha

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/litesql/go-ha"
	"github.com/litesql/sqlite"
	sqlite3 "github.com/litesql/sqlite/lib"
)

const defaultHctBusyTimeout = 5 * time.Second

type ConnHooksRegister interface {
	RegisterPreUpdateHook(sqlite.PreUpdateHookFn)
	RegisterCommitHook(sqlite.CommitHookFn)
	RegisterRollbackHook(sqlite.RollbackHookFn)
}

type SQLiteConn interface {
	driver.Conn
	driver.ConnBeginTx
	driver.ConnPrepareContext
	sqlite.ExecQuerierContext
	sqlite.HookRegisterer
	NewBackup(string) (*sqlite.Backup, error)
	Serialize() ([]byte, error)
	Deserialize([]byte) error
}

type moderncConn struct {
	SQLiteConn
	adapter           *hooksAdapter
	connector         *ha.Connector
	filename          string
	hasExplicitTxLock bool

	hctChecked  bool
	isHct       bool
	busyTimeout time.Duration
	inTx        bool
	rawTx       bool

	mu               sync.Mutex
	cb               *ha.HookCallbacks
	bufferPreUpdates bool
	bufferedChanges  []ha.Change
	suppressRollback bool
	commitHookCalled bool
	commitHookErr    error
}

func (c *moderncConn) Deserialize(b []byte, _ string) error {
	return c.SQLiteConn.Deserialize(b)
}

func (c *moderncConn) UnwrapSQLiteConn() driver.Conn {
	return c.SQLiteConn
}

func (c *moderncConn) ResetSession(ctx context.Context) error {
	c.inTx = false
	c.rawTx = false
	if rs, ok := c.SQLiteConn.(driver.SessionResetter); ok {
		return rs.ResetSession(ctx)
	}
	return nil
}

func (c *moderncConn) IsValid() bool {
	if v, ok := c.SQLiteConn.(driver.Validator); ok {
		return v.IsValid()
	}
	return true
}

func (c *moderncConn) Ping(ctx context.Context) error {
	if p, ok := c.SQLiteConn.(driver.Pinger); ok {
		return p.Ping(ctx)
	}
	return nil
}

func (c *moderncConn) CheckNamedValue(nv *driver.NamedValue) error {
	if checker, ok := c.SQLiteConn.(driver.NamedValueChecker); ok {
		return checker.CheckNamedValue(nv)
	}
	return driver.ErrSkip
}

func (c *moderncConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *moderncConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	isHct, _, err := c.ensureHct(ctx)
	if err != nil {
		return nil, err
	}
	if !isHct {
		return c.SQLiteConn.BeginTx(ctx, opts)
	}
	if !opts.ReadOnly && !c.hasExplicitTxLock {
		if _, err := c.SQLiteConn.ExecContext(ctx, "BEGIN CONCURRENT", nil); err != nil {
			return nil, err
		}
		c.inTx = true
		return &hctManagedTx{c: c, ctx: ctx}, nil
	}
	tx, err := c.SQLiteConn.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	c.inTx = true
	return &trackedTx{Tx: tx, c: c}, nil
}

func (c *moderncConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if c.inTx {
		return c.SQLiteConn.ExecContext(ctx, query, args)
	}
	isHct, busyTimeout, err := c.ensureHct(ctx)
	if err != nil {
		return nil, err
	}
	if !isHct {
		return c.SQLiteConn.ExecContext(ctx, query, args)
	}
	stmts, parseErr := ha.Parse(ctx, query)
	if parseErr != nil {
		return c.SQLiteConn.ExecContext(ctx, query, args)
	}
	wrap, hasDDL, rawTxDelta := classifyAutocommitStatements(stmts)
	if rawTxDelta != 0 {
		res, execErr := c.SQLiteConn.ExecContext(ctx, query, args)
		if execErr == nil {
			c.rawTx = rawTxDelta > 0
		}
		return res, execErr
	}
	if c.rawTx || !wrap {
		return c.SQLiteConn.ExecContext(ctx, query, args)
	}
	return c.execHctConcurrentAutocommit(ctx, busyTimeout, hasDDL, func(execCtx context.Context) (driver.Result, error) {
		return c.SQLiteConn.ExecContext(execCtx, query, args)
	})
}

func (c *moderncConn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *moderncConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	baseStmt, err := c.SQLiteConn.PrepareContext(ctx, query)
	if err != nil {
		return nil, err
	}
	isHct, busyTimeout, hctErr := c.ensureHct(ctx)
	if hctErr != nil || !isHct {
		return baseStmt, nil
	}
	stmts, parseErr := ha.Parse(ctx, query)
	if parseErr != nil {
		return baseStmt, nil
	}
	wrap, hasDDL, rawTxDelta := classifyAutocommitStatements(stmts)
	if !wrap || rawTxDelta != 0 {
		return baseStmt, nil
	}
	return &hctStmt{
		Stmt:        baseStmt,
		c:           c,
		busyTimeout: busyTimeout,
		hasDDL:      hasDDL,
	}, nil
}

func (c *moderncConn) ensureHct(ctx context.Context) (bool, time.Duration, error) {
	if c.hctChecked {
		return c.isHct, c.busyTimeout, nil
	}
	isHct, err := isHctMainDatabase(ctx, c.SQLiteConn)
	if err != nil {
		return false, 0, err
	}
	busyTimeout := defaultHctBusyTimeout
	if isHct {
		if configured, qErr := queryBusyTimeout(ctx, c.SQLiteConn); qErr == nil && configured > 0 {
			busyTimeout = configured
		}
	}
	c.hctChecked = true
	c.isHct = isHct
	c.busyTimeout = busyTimeout
	return isHct, busyTimeout, nil
}

func (c *moderncConn) hasActivePublisher() bool {
	if c.connector == nil {
		return false
	}
	if c.connector.CDCPublisher() != nil {
		return true
	}
	pub := c.connector.Publisher()
	if pub == nil {
		return false
	}
	_, isNoop := pub.(*ha.NoopPublisher)
	return !isNoop
}

func (c *moderncConn) execHctConcurrentAutocommit(
	ctx context.Context,
	busyTimeout time.Duration,
	hasDDL bool,
	run func(context.Context) (driver.Result, error),
) (driver.Result, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	c.mu.Lock()
	serializeHooked := c.cb != nil && c.hasActivePublisher()
	c.mu.Unlock()

	if serializeHooked && c.adapter != nil && c.adapter.writeSem != nil {
		select {
		case c.adapter.writeSem <- struct{}{}:
			defer func() { <-c.adapter.writeSem }()
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	if busyTimeout <= 0 {
		busyTimeout = defaultHctBusyTimeout
	}
	deadline := time.Now().Add(busyTimeout)
	delay := time.Millisecond

	defer func() {
		c.mu.Lock()
		c.bufferPreUpdates = false
		c.suppressRollback = false
		c.bufferedChanges = nil
		c.commitHookCalled = false
		c.commitHookErr = nil
		c.mu.Unlock()
	}()

	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		c.mu.Lock()
		hasHooks := c.cb != nil
		c.bufferPreUpdates = hasHooks
		c.bufferedChanges = c.bufferedChanges[:0]
		c.suppressRollback = true
		c.commitHookCalled = false
		c.commitHookErr = nil
		c.mu.Unlock()

		if _, beginErr := c.SQLiteConn.ExecContext(ctx, "BEGIN CONCURRENT", nil); beginErr != nil {
			if c.shouldRetryHctAutocommit(ctx, beginErr, deadline, hasDDL, false) {
				if sleepErr := sleepContext(ctx, clampRetryDelay(delay, deadline)); sleepErr != nil {
					c.cleanupFailedAutocommit(false)
					return nil, sleepErr
				}
				delay = nextRetryDelay(delay)
				continue
			}
			c.cleanupFailedAutocommit(false)
			return nil, beginErr
		}

		res, execErr := run(ctx)
		if execErr != nil {
			_, _ = c.SQLiteConn.ExecContext(context.Background(), "ROLLBACK", nil)
			if c.shouldRetryHctAutocommit(ctx, execErr, deadline, hasDDL, false) {
				if sleepErr := sleepContext(ctx, clampRetryDelay(delay, deadline)); sleepErr != nil {
					c.cleanupFailedAutocommit(false)
					return nil, sleepErr
				}
				delay = nextRetryDelay(delay)
				continue
			}
			c.cleanupFailedAutocommit(false)
			return nil, execErr
		}

		c.flushBufferedPreUpdates()

		_, commitErr := c.SQLiteConn.ExecContext(ctx, "COMMIT", nil)
		if commitErr == nil {
			return res, nil
		}

		_, _ = c.SQLiteConn.ExecContext(context.Background(), "ROLLBACK", nil)

		c.mu.Lock()
		commitHookPublished := hasHooks && c.commitHookCalled && c.commitHookErr == nil
		c.mu.Unlock()

		if c.shouldRetryHctAutocommit(ctx, commitErr, deadline, hasDDL, commitHookPublished) {
			if sleepErr := sleepContext(ctx, clampRetryDelay(delay, deadline)); sleepErr != nil {
				c.cleanupFailedAutocommit(commitHookPublished)
				return nil, sleepErr
			}
			delay = nextRetryDelay(delay)
			continue
		}
		c.cleanupFailedAutocommit(commitHookPublished)
		return nil, commitErr
	}
}

func (c *moderncConn) flushBufferedPreUpdates() {
	c.mu.Lock()
	cb := c.cb
	var pending []ha.Change
	if len(c.bufferedChanges) > 0 {
		pending = append([]ha.Change(nil), c.bufferedChanges...)
		c.bufferedChanges = c.bufferedChanges[:0]
	}
	c.bufferPreUpdates = false
	c.mu.Unlock()

	if cb != nil && cb.OnPreUpdate != nil {
		for _, ch := range pending {
			cb.OnPreUpdate(ch)
		}
	}
}

func (c *moderncConn) cleanupFailedAutocommit(commitHookPublished bool) {
	c.mu.Lock()
	var cb *ha.HookCallbacks
	if !commitHookPublished {
		cb = c.cb
	}
	c.bufferPreUpdates = false
	c.suppressRollback = false
	c.bufferedChanges = nil
	c.mu.Unlock()

	if cb != nil && cb.OnRollback != nil {
		cb.OnRollback()
	}
}

func (c *moderncConn) shouldRetryHctAutocommit(
	ctx context.Context,
	err error,
	deadline time.Time,
	hasDDL bool,
	commitHookPublished bool,
) bool {
	if ctx.Err() != nil {
		return false
	}
	if !isTransientBackupErr(err) {
		return false
	}
	if !time.Now().Before(deadline) {
		return false
	}
	if commitHookPublished && (hasDDL || c.hasActivePublisher()) {
		return false
	}
	return true
}

func (c *moderncConn) registerHooksLocked(cb ha.HookCallbacks) {
	c.SQLiteConn.RegisterPreUpdateHook(func(d sqlite.SQLitePreUpdateData) {
		if d.TableName == ha.TwoPhaseCommitDecisionTable || d.TableName == ha.OutboxTable {
			return
		}
		change, ok := getChange(&d)
		if !ok {
			return
		}
		c.mu.Lock()
		if c.bufferPreUpdates {
			c.bufferedChanges = append(c.bufferedChanges, change)
			c.mu.Unlock()
			return
		}
		activeCB := c.cb
		c.mu.Unlock()
		if activeCB != nil && activeCB.OnPreUpdate != nil {
			activeCB.OnPreUpdate(change)
		}
	})
	c.SQLiteConn.RegisterCommitHook(func() int32 {
		c.mu.Lock()
		activeCB := c.cb
		c.commitHookCalled = true
		c.commitHookErr = nil
		c.mu.Unlock()

		if activeCB == nil || activeCB.OnCommit == nil {
			return 0
		}
		if err := activeCB.OnCommit(); err != nil {
			c.mu.Lock()
			c.commitHookErr = err
			c.mu.Unlock()
			return 1
		}
		return 0
	})
	c.SQLiteConn.RegisterRollbackHook(func() {
		c.mu.Lock()
		if c.suppressRollback {
			c.bufferedChanges = c.bufferedChanges[:0]
			c.mu.Unlock()
			return
		}
		activeCB := c.cb
		c.mu.Unlock()
		if activeCB != nil && activeCB.OnRollback != nil {
			activeCB.OnRollback()
		}
	})
}

func (c *moderncConn) unregisterHooksLocked() {
	c.SQLiteConn.RegisterPreUpdateHook(nil)
	c.SQLiteConn.RegisterCommitHook(nil)
	c.SQLiteConn.RegisterRollbackHook(nil)
}

func (c *moderncConn) suspendHooks() func() {
	c.mu.Lock()
	hadHooks := c.cb != nil
	if hadHooks {
		c.unregisterHooksLocked()
	}
	c.mu.Unlock()
	if !hadHooks {
		return func() {}
	}
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.cb != nil {
			c.registerHooksLocked(*c.cb)
		}
	}
}

type trackedTx struct {
	driver.Tx
	c *moderncConn
}

func (t *trackedTx) Commit() error {
	t.c.inTx = false
	return t.Tx.Commit()
}

func (t *trackedTx) Rollback() error {
	t.c.inTx = false
	return t.Tx.Rollback()
}

type hctManagedTx struct {
	c   *moderncConn
	ctx context.Context
}

func (t *hctManagedTx) Commit() error {
	t.c.inTx = false
	ctx := t.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	_, err := t.c.SQLiteConn.ExecContext(ctx, "COMMIT", nil)
	if err != nil {
		_, _ = t.c.SQLiteConn.ExecContext(context.Background(), "ROLLBACK", nil)
		return err
	}
	return nil
}

func (t *hctManagedTx) Rollback() error {
	t.c.inTx = false
	_, err := t.c.SQLiteConn.ExecContext(context.Background(), "ROLLBACK", nil)
	return err
}

type hctStmt struct {
	driver.Stmt
	c           *moderncConn
	busyTimeout time.Duration
	hasDDL      bool
}

func (s *hctStmt) Exec(args []driver.Value) (driver.Result, error) {
	named := make([]driver.NamedValue, len(args))
	for i, v := range args {
		named[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return s.ExecContext(context.Background(), named)
}

func (s *hctStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	if s.c.inTx || s.c.rawTx {
		return execDriverStmt(ctx, s.Stmt, args)
	}
	return s.c.execHctConcurrentAutocommit(ctx, s.busyTimeout, s.hasDDL, func(execCtx context.Context) (driver.Result, error) {
		return execDriverStmt(execCtx, s.Stmt, args)
	})
}

func (s *hctStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	if sq, ok := s.Stmt.(driver.StmtQueryContext); ok {
		return sq.QueryContext(ctx, args)
	}
	vals := make([]driver.Value, len(args))
	for i, arg := range args {
		vals[i] = arg.Value
	}
	return s.Stmt.Query(vals)
}

func (s *hctStmt) CheckNamedValue(nv *driver.NamedValue) error {
	if checker, ok := s.Stmt.(driver.NamedValueChecker); ok {
		return checker.CheckNamedValue(nv)
	}
	return driver.ErrSkip
}

func execDriverStmt(ctx context.Context, stmt driver.Stmt, args []driver.NamedValue) (driver.Result, error) {
	if se, ok := stmt.(driver.StmtExecContext); ok {
		return se.ExecContext(ctx, args)
	}
	vals := make([]driver.Value, len(args))
	for i, arg := range args {
		vals[i] = arg.Value
	}
	return stmt.Exec(vals)
}

var _ driver.Connector = &noHooksConnector{}

type noHooksConnector struct {
	dsn     string
	drv     driver.Driver
	adapter *hooksAdapter
}

func (n *noHooksConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := n.drv.Open(n.dsn)
	if err != nil {
		return nil, err
	}
	sqliteConn, ok := conn.(SQLiteConn)
	if !ok {
		return nil, fmt.Errorf("not a sqlite connection: %T", conn)
	}
	return &moderncConn{
		SQLiteConn:        sqliteConn,
		adapter:           n.adapter,
		connector:         nil,
		filename:          parseFilenameFromDSN(n.dsn),
		hasExplicitTxLock: hasDSNQueryParam(n.dsn, "_txlock"),
	}, nil
}

func (n *noHooksConnector) Driver() driver.Driver {
	return n.drv
}

type hooksAdapter struct {
	dsn      string
	drv      driver.Driver
	writeSem chan struct{}
}

func newHooksAdapter(dsn string, drv driver.Driver) *hooksAdapter {
	return &hooksAdapter{
		dsn:      dsn,
		drv:      drv,
		writeSem: make(chan struct{}, 1),
	}
}

func (a *hooksAdapter) NoHooksConnector(dsn string) (driver.Connector, error) {
	return &noHooksConnector{
		dsn:     dsn,
		drv:     a.drv,
		adapter: a,
	}, nil
}

func (a *hooksAdapter) WrapConn(c driver.Conn, connector *ha.Connector) (ha.SQLiteConn, error) {
	sqliteConn, ok := c.(SQLiteConn)
	if !ok {
		return nil, fmt.Errorf("not a sqlite connection: %T", c)
	}
	return &moderncConn{
		SQLiteConn:        sqliteConn,
		adapter:           a,
		connector:         connector,
		filename:          parseFilenameFromDSN(a.dsn),
		hasExplicitTxLock: hasDSNQueryParam(a.dsn, "_txlock"),
	}, nil
}

func (a *hooksAdapter) EnableHooks(conn ha.SQLiteConn, cb ha.HookCallbacks) {
	mc := conn.(*moderncConn)
	mc.mu.Lock()
	defer mc.mu.Unlock()
	cbCopy := cb
	mc.cb = &cbCopy
	mc.registerHooksLocked(cbCopy)
}

func (a *hooksAdapter) DisableHooks(conn ha.SQLiteConn) {
	mc := conn.(*moderncConn)
	mc.mu.Lock()
	defer mc.mu.Unlock()
	mc.cb = nil
	mc.unregisterHooksLocked()
}

func classifyAutocommitStatements(stmts []*ha.Statement) (wrap bool, hasDDL bool, rawTxDelta int) {
	if len(stmts) == 0 {
		return false, false, 0
	}
	if len(stmts) == 1 {
		switch stmts[0].Type() {
		case ha.TypeBegin:
			return false, false, 1
		case ha.TypeCommit, ha.TypeRollback:
			return false, false, -1
		}
	}

	modifies := false
	for _, stmt := range stmts {
		if stmt == nil {
			return false, false, 0
		}
		if stmt.DDL() {
			hasDDL = true
		}
		if stmt.ModifiesDatabase() {
			modifies = true
		}
		switch stmt.Type() {
		case ha.TypeSelect,
			ha.TypeInsert,
			ha.TypeUpdate,
			ha.TypeDelete,
			ha.TypeCreateTable,
			ha.TypeCreateIndex,
			ha.TypeCreateView,
			ha.TypeCreateTrigger,
			ha.TypeAlterTable,
			ha.TypeDrop:
		default:
			return false, hasDDL, 0
		}
	}
	return modifies, hasDDL, 0
}

func queryBusyTimeout(ctx context.Context, conn SQLiteConn) (time.Duration, error) {
	rows, err := conn.QueryContext(ctx, "PRAGMA busy_timeout", nil)
	if err != nil {
		return 0, err
	}
	defer rows.Close()

	vals := make([]driver.Value, 1)
	if err := rows.Next(vals); err != nil {
		if errors.Is(err, io.EOF) {
			return 0, nil
		}
		return 0, err
	}
	switch v := vals[0].(type) {
	case int64:
		return time.Duration(v) * time.Millisecond, nil
	case string:
		ms, parseErr := strconv.ParseInt(v, 10, 64)
		if parseErr != nil {
			return 0, parseErr
		}
		return time.Duration(ms) * time.Millisecond, nil
	case []byte:
		ms, parseErr := strconv.ParseInt(string(v), 10, 64)
		if parseErr != nil {
			return 0, parseErr
		}
		return time.Duration(ms) * time.Millisecond, nil
	default:
		return 0, nil
	}
}

func clampRetryDelay(delay time.Duration, deadline time.Time) time.Duration {
	rem := time.Until(deadline)
	if rem <= 0 {
		return time.Millisecond
	}
	if delay > rem {
		return rem
	}
	return delay
}

func nextRetryDelay(cur time.Duration) time.Duration {
	next := cur * 2
	if next > 20*time.Millisecond {
		return 20 * time.Millisecond
	}
	return next
}

func hasDSNQueryParam(dsn, key string) bool {
	i := strings.IndexByte(dsn, '?')
	if i < 0 {
		return false
	}
	query := dsn[i+1:]
	if hash := strings.IndexByte(query, '#'); hash >= 0 {
		query = query[:hash]
	}
	q, err := url.ParseQuery(query)
	if err != nil {
		return false
	}
	return q.Get(key) != ""
}

func parseFilenameFromDSN(dsn string) string {
	if dsn == "" || dsn == ":memory:" {
		return ""
	}
	pathPart := dsn
	if !strings.HasPrefix(dsn, "file:") {
		if i := strings.IndexByte(pathPart, '?'); i >= 0 {
			pathPart = pathPart[:i]
		}
		if pathPart == "" || pathPart == ":memory:" {
			return ""
		}
		if abs, err := filepath.Abs(pathPart); err == nil {
			return abs
		}
		return pathPart
	}

	rest := strings.TrimPrefix(dsn, "file:")
	if i := strings.IndexByte(rest, '#'); i >= 0 {
		rest = rest[:i]
	}
	var query string
	if i := strings.IndexByte(rest, '?'); i >= 0 {
		query = rest[i+1:]
		rest = rest[:i]
	}
	if query != "" {
		if q, err := url.ParseQuery(query); err == nil {
			if strings.EqualFold(q.Get("mode"), "memory") || q.Get("vfs") == "memdb" {
				return ""
			}
		}
	}
	switch {
	case strings.HasPrefix(rest, "//localhost/"):
		rest = rest[len("//localhost"):]
	case strings.HasPrefix(rest, "///"):
		rest = rest[2:]
	case strings.HasPrefix(rest, "//"):
		return ""
	}
	if unescaped, err := url.PathUnescape(rest); err == nil {
		rest = unescaped
	}
	if rest == "" || rest == ":memory:" {
		return ""
	}
	rest = filepath.FromSlash(rest)
	if abs, err := filepath.Abs(rest); err == nil {
		return abs
	}
	return rest
}

func getChange(d *sqlite.SQLitePreUpdateData) (c ha.Change, ok bool) {
	ok = true
	c = ha.Change{
		Database: d.DatabaseName,
		Table:    d.TableName,
		OldRowID: d.OldRowID,
		NewRowID: d.NewRowID,
	}
	count := d.Count()
	switch d.Op {
	case sqlite3.SQLITE_UPDATE:
		c.Operation = "UPDATE"
		c.OldValues = make([]any, count)
		c.NewValues = make([]any, count)
		for i := range count {
			c.OldValues[i] = &c.OldValues[i]
			c.NewValues[i] = &c.NewValues[i]
		}
		d.Old(c.OldValues...)
		d.New(c.NewValues...)
	case sqlite3.SQLITE_INSERT:
		c.Operation = "INSERT"
		c.NewValues = make([]any, count)
		for i := range count {
			c.NewValues[i] = &c.NewValues[i]
		}
		d.New(c.NewValues...)
	case sqlite3.SQLITE_DELETE:
		c.Operation = "DELETE"
		c.OldValues = make([]any, count)
		for i := range count {
			c.OldValues[i] = &c.OldValues[i]
		}
		d.Old(c.OldValues...)
	default:
		c.Operation = fmt.Sprintf("UNKNOWN - %d", d.Op)
	}

	return
}
