package sqliteha

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"github.com/litesql/go-ha"
	sqlite3 "github.com/litesql/sqlite/lib"
)

const defaultBackupPagesPerStep int32 = 128 // ~512 KiB batch (page_size=4096)

type BackupOption func(*backupConfig)

type backupConfig struct {
	pagesPerStep int32
	stepPause    time.Duration
	retryDelay   time.Duration
	destVFS      string
	copyOut      func(dst io.Writer, src io.Reader) (int64, error)
}

func WithBackupPagesPerStep(pages int32) BackupOption {
	return func(c *backupConfig) {
		if pages != 0 {
			c.pagesPerStep = pages
		}
	}
}

func WithBackupStepPause(d time.Duration) BackupOption {
	return func(c *backupConfig) { c.stepPause = d }
}

func WithBackupDestVFS(vfsName string) BackupOption {
	return func(c *backupConfig) { c.destVFS = vfsName }
}

func WithBackupOutputCopy(fn func(dst io.Writer, src io.Reader) (int64, error)) BackupOption {
	return func(c *backupConfig) { c.copyOut = fn }
}

func Backup(ctx context.Context, db *sql.DB, w io.Writer) error {
	return NewBackupFn()(ctx, db, w)
}

func NewBackupFn(opts ...BackupOption) ha.BackupFn {
	cfg := backupConfig{
		pagesPerStep: defaultBackupPagesPerStep,
		retryDelay:   10 * time.Millisecond,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	return func(ctx context.Context, db *sql.DB, w io.Writer) error {
		if db == nil {
			return errors.New("nil database")
		}
		proxyDB := sql.OpenDB(&backupConnConnector{db: db})
		proxyDB.SetMaxIdleConns(0)
		defer proxyDB.Close()

		return ha.BackupWithAdapterCopy(
			ctx,
			proxyDB,
			w,
			func(bconn *backupSourceConn) ([]byte, error) {
				return bconn.rawConn.Serialize()
			},
			func(ctx context.Context, bconn *backupSourceConn, destName string) error {
				if bconn.isHct {
					return backupHctToFile(ctx, bconn, destName, cfg)
				}
				return backupStockToFile(ctx, bconn.rawConn, destName, cfg)
			},
			cfg.copyOut,
		)
	}
}

func backupStockToFile(ctx context.Context, sqliteSrcConn SQLiteConn, destName string, cfg backupConfig) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	destURI := buildBackupDestURI(destName, cfg.destVFS)
	bkp, err := sqliteSrcConn.NewBackup(destURI)
	if err != nil {
		return err
	}
	finished := false
	defer func() {
		if !finished {
			_ = bkp.Finish()
		}
	}()

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		more, stepErr := bkp.Step(cfg.pagesPerStep)
		if stepErr != nil {
			if isTransientBackupErr(stepErr) {
				if err := sleepContext(ctx, cfg.retryDelay); err != nil {
					return err
				}
				continue
			}
			return fmt.Errorf("backup step error: %w", stepErr)
		}
		if !more {
			break
		}
		if cfg.stepPause > 0 {
			if err := sleepContext(ctx, cfg.stepPause); err != nil {
				return err
			}
		}
	}

	finished = true
	if err := bkp.Finish(); err != nil {
		return fmt.Errorf("backup finish error: %w", err)
	}
	return nil
}

func backupHctToFile(ctx context.Context, bconn *backupSourceConn, destName string, cfg backupConfig) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	destURI := buildBackupDestURI(destName, cfg.destVFS)
	defer cleanupTempSidecars(destName)

	if bconn.mc != nil {
		restoreHooks := bconn.mc.suspendHooks()
		defer func() {
			if !bconn.invalidate {
				restoreHooks()
			}
		}()
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		_, err := bconn.rawConn.ExecContext(ctx, "VACUUM main INTO ?", []driver.NamedValue{
			{Ordinal: 1, Value: destURI},
		})
		if err == nil {
			return nil
		}
		if isInterruptErr(err) {
			bconn.invalidate = true
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			bconn.invalidate = true
			return ctxErr
		}
		if isTransientBackupErr(err) {
			_ = os.Truncate(destName, 0)
			cleanupTempSidecars(destName)
			if sleepErr := sleepContext(ctx, cfg.retryDelay); sleepErr != nil {
				return sleepErr
			}
			continue
		}
		return fmt.Errorf("backup vacuum into error: %w", err)
	}
}

func cleanupTempSidecars(destPath string) {
	_ = os.Remove(destPath + "-journal")
	_ = os.Remove(destPath + "-wal")
	_ = os.Remove(destPath + "-shm")
}

type backupProxyDriver struct{}

func (backupProxyDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("backupProxyDriver.Open is unsupported")
}

type backupConnConnector struct {
	db *sql.DB
}

func (c *backupConnConnector) Connect(ctx context.Context) (driver.Conn, error) {
	srcConn, err := c.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	rawConn, err := ha.ExtractRawConn[SQLiteConn](srcConn)
	if err != nil {
		_ = srcConn.Close()
		return nil, err
	}
	mc, _ := ha.ExtractRawConn[*moderncConn](srcConn)
	var fallbackFilename string
	if mc != nil {
		fallbackFilename = mc.filename
	}
	isHct, filename, err := inspectMainDatabase(ctx, rawConn, fallbackFilename)
	if err != nil {
		if isInterruptErr(err) || ctx.Err() != nil {
			_ = srcConn.Raw(func(any) error { return driver.ErrBadConn })
		}
		_ = srcConn.Close()
		return nil, err
	}
	return &backupSourceConn{
		srcConn:  srcConn,
		rawConn:  rawConn,
		mc:       mc,
		filename: filename,
		isHct:    isHct,
	}, nil
}

func (c *backupConnConnector) Driver() driver.Driver {
	return backupProxyDriver{}
}

type backupSourceConn struct {
	srcConn    *sql.Conn
	rawConn    SQLiteConn
	mc         *moderncConn
	filename   string
	isHct      bool
	invalidate bool
}

func (c *backupSourceConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unsupported operation on backup source connection")
}

func (c *backupSourceConn) Begin() (driver.Tx, error) {
	return nil, errors.New("unsupported operation on backup source connection")
}

func (c *backupSourceConn) Close() error {
	if c.srcConn == nil {
		return nil
	}
	if c.invalidate {
		_ = c.srcConn.Raw(func(any) error { return driver.ErrBadConn })
	}
	err := c.srcConn.Close()
	c.srcConn = nil
	return err
}

func (c *backupSourceConn) GetFilename(string) string {
	return c.filename
}

func inspectMainDatabase(ctx context.Context, conn SQLiteConn, fallbackFilename string) (bool, string, error) {
	isHct, err := isHctMainDatabase(ctx, conn)
	if err != nil {
		return false, "", err
	}
	if isHct {
		return true, resolveHctTempFilename(fallbackFilename), nil
	}
	filename, err := queryMainDatabaseFilename(ctx, conn, fallbackFilename)
	if err != nil {
		return false, "", err
	}
	return false, filename, nil
}

func isHctMainDatabase(ctx context.Context, conn SQLiteConn) (bool, error) {
	rows, err := conn.QueryContext(ctx, "PRAGMA main.hct_try_before_unevict", nil)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return false, ctxErr
		}
		return false, err
	}
	defer rows.Close()

	cols := rows.Columns()
	if len(cols) == 0 {
		return false, nil
	}
	vals := make([]driver.Value, len(cols))
	if err := rows.Next(vals); err != nil {
		if errors.Is(err, io.EOF) {
			return false, nil
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return false, ctxErr
		}
		return false, err
	}
	return true, nil
}

func queryMainDatabaseFilename(ctx context.Context, conn SQLiteConn, fallbackFilename string) (string, error) {
	rows, err := conn.QueryContext(ctx, "SELECT file FROM pragma_database_list WHERE name = 'main'", nil)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", ctxErr
		}
		return "", err
	}
	defer rows.Close()

	vals := make([]driver.Value, 1)
	if err := rows.Next(vals); err != nil {
		if errors.Is(err, io.EOF) {
			return "", nil
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", ctxErr
		}
		return "", err
	}
	switch v := vals[0].(type) {
	case string:
		return v, nil
	case []byte:
		return string(v), nil
	case nil:
		return fallbackFilename, nil
	default:
		return fmt.Sprint(v), nil
	}
}

func resolveHctTempFilename(dsnFilename string) string {
	if dsnFilename != "" {
		dir := filepath.Dir(dsnFilename)
		if info, err := os.Stat(dir); err == nil && info.IsDir() {
			return dsnFilename
		}
	}
	return filepath.Join(os.TempDir(), "hctree.db")
}

func buildBackupDestURI(destPath, vfsName string) string {
	if vfsName == "" {
		return destPath
	}
	u := url.URL{Scheme: "file", Path: destPath}
	q := u.Query()
	q.Set("vfs", vfsName)
	u.RawQuery = q.Encode()
	return u.String()
}

func isTransientBackupErr(err error) bool {
	var coder interface{ Code() int }
	if errors.As(err, &coder) {
		base := coder.Code() & 0xff
		return base == sqlite3.SQLITE_BUSY || base == sqlite3.SQLITE_LOCKED
	}
	return false
}

func isInterruptErr(err error) bool {
	var coder interface{ Code() int }
	if errors.As(err, &coder) {
		return coder.Code()&0xff == sqlite3.SQLITE_INTERRUPT
	}
	return false
}

func sleepContext(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
