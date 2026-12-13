package sqliteha_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/litesql/go-ha"
	sqliteha "github.com/litesql/go-sqlite-hctree-ha"
	"github.com/nats-io/nats-server/v2/server"
)

type recordingPublisher struct {
	mu      sync.Mutex
	changes [][]ha.Change
	seq     atomic.Uint64
}

func (p *recordingPublisher) Publish(_ context.Context, cs *ha.ChangeSet) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	copied := append([]ha.Change(nil), cs.Changes...)
	p.changes = append(p.changes, copied)
	p.seq.Add(1)
	return nil
}

func (p *recordingPublisher) Sequence() uint64 {
	return p.seq.Load()
}

func (p *recordingPublisher) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.changes)
}

func verifyBackupBytes(t *testing.T, data []byte) *sql.DB {
	t.Helper()
	if len(data) == 0 {
		t.Fatal("backup produced empty output")
	}
	restoredPath := filepath.Join(t.TempDir(), "restored.db")
	if err := os.WriteFile(restoredPath, data, 0o600); err != nil {
		t.Fatalf("write restored db: %v", err)
	}
	db, err := sql.Open("sqlite-hctree", restoredPath)
	if err != nil {
		t.Fatalf("open restored db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	var check string
	if err := db.QueryRow("PRAGMA integrity_check").Scan(&check); err != nil {
		t.Fatalf("integrity_check query failed: %v", err)
	}
	if check != "ok" {
		t.Fatalf("integrity_check = %q, want ok", check)
	}
	return db
}

func TestBackupHCTreeDatabase(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "hct.db")
	dsn := fmt.Sprintf("file:%s?hctree=1&_txlock=concurrent&_pragma=busy_timeout(5000)", dbPath)

	pub := &recordingPublisher{}
	connector, err := sqliteha.NewConnector(dsn, ha.WithReplicationPublisher(pub))
	if err != nil {
		t.Fatalf("NewConnector: %v", err)
	}
	defer connector.Close()

	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(1)
	defer db.Close()

	_, err = db.ExecContext(ctx, `
		CREATE TABLE items (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			name TEXT NOT NULL,
			payload BLOB
		);
		CREATE INDEX idx_items_name ON items(name);
		CREATE TABLE kv (
			k TEXT PRIMARY KEY,
			v INTEGER
		) WITHOUT ROWID;
		CREATE TABLE audit_log (
			id INTEGER PRIMARY KEY,
			item_name TEXT
		);
		CREATE VIEW item_names AS SELECT id, name FROM items;
		CREATE TRIGGER tr_items_audit AFTER INSERT ON items BEGIN
			INSERT INTO audit_log(item_name) VALUES (NEW.name);
		END;
		PRAGMA user_version = 77;
		PRAGMA application_id = 4242;
	`)
	if err != nil {
		t.Fatalf("setup schema: %v", err)
	}

	largePayload := bytes.Repeat([]byte("hctree-backup-payload-"), 400)
	for i := 1; i <= 25; i++ {
		if _, err := db.ExecContext(ctx, "INSERT INTO items(name, payload) VALUES(?, ?)", fmt.Sprintf("item-%02d", i), largePayload); err != nil {
			t.Fatalf("insert item %d: %v", i, err)
		}
		if _, err := db.ExecContext(ctx, "INSERT INTO kv(k, v) VALUES(?, ?)", fmt.Sprintf("key-%02d", i), i*10); err != nil {
			t.Fatalf("insert kv %d: %v", i, err)
		}
	}
	if _, err := db.ExecContext(ctx, "DELETE FROM items WHERE id > 20"); err != nil {
		t.Fatalf("delete tail items: %v", err)
	}

	if _, err := os.Stat(dbPath + "-pagemap"); err != nil {
		t.Fatalf("expected hctree pagemap file to exist: %v", err)
	}

	beforePubCount := pub.count()

	var buf bytes.Buffer
	if err := connector.Backup(ctx, &buf); err != nil {
		t.Fatalf("connector.Backup failed: %v", err)
	}

	if got := pub.count(); got != beforePubCount {
		t.Fatalf("backup published %d spurious changesets (before=%d, after=%d)", got-beforePubCount, beforePubCount, got)
	}

	// Ensure CDC hooks remain active on the pooled connection after Backup finishes.
	if _, err := db.ExecContext(ctx, "INSERT INTO items(name, payload) VALUES('after-backup', zeroblob(16))"); err != nil {
		t.Fatalf("insert after backup: %v", err)
	}
	if got := pub.count(); got != beforePubCount+1 {
		t.Fatalf("expected CDC hook to publish 1 changeset after backup, got %d", got-beforePubCount)
	}

	// Ensure no temporary backup files were left behind in the database directory.
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("readdir: %v", err)
	}
	for _, entry := range entries {
		if len(entry.Name()) >= 3 && entry.Name()[:3] == "ha-" {
			t.Fatalf("leftover temporary backup file %q", entry.Name())
		}
	}

	restored := verifyBackupBytes(t, buf.Bytes())

	var itemCount, kvCount, auditCount, viewCount int
	if err := restored.QueryRow("SELECT COUNT(*) FROM items").Scan(&itemCount); err != nil {
		t.Fatalf("count items: %v", err)
	}
	if itemCount != 20 {
		t.Fatalf("items count = %d, want 20", itemCount)
	}
	if err := restored.QueryRow("SELECT COUNT(*) FROM kv").Scan(&kvCount); err != nil {
		t.Fatalf("count kv: %v", err)
	}
	if kvCount != 25 {
		t.Fatalf("kv count = %d, want 25", kvCount)
	}
	if err := restored.QueryRow("SELECT COUNT(*) FROM audit_log").Scan(&auditCount); err != nil {
		t.Fatalf("count audit_log: %v", err)
	}
	if auditCount != 25 {
		t.Fatalf("audit_log count = %d, want 25", auditCount)
	}
	if err := restored.QueryRow("SELECT COUNT(*) FROM item_names").Scan(&viewCount); err != nil {
		t.Fatalf("count item_names view: %v", err)
	}
	if viewCount != 20 {
		t.Fatalf("item_names count = %d, want 20", viewCount)
	}

	var seq int
	if err := restored.QueryRow("SELECT seq FROM sqlite_sequence WHERE name = 'items'").Scan(&seq); err != nil {
		t.Fatalf("query sqlite_sequence: %v", err)
	}
	if seq != 25 {
		t.Fatalf("sqlite_sequence seq = %d, want 25", seq)
	}

	var userVersion, appID int
	if err := restored.QueryRow("PRAGMA user_version").Scan(&userVersion); err != nil {
		t.Fatalf("query user_version: %v", err)
	}
	if err := restored.QueryRow("PRAGMA application_id").Scan(&appID); err != nil {
		t.Fatalf("query application_id: %v", err)
	}
	if userVersion != 77 || appID != 4242 {
		t.Fatalf("got user_version=%d application_id=%d, want 77 and 4242", userVersion, appID)
	}

	var gotPayload []byte
	if err := restored.QueryRow("SELECT payload FROM items WHERE id = 1").Scan(&gotPayload); err != nil {
		t.Fatalf("query payload: %v", err)
	}
	if !bytes.Equal(gotPayload, largePayload) {
		t.Fatalf("restored payload mismatch: len=%d want=%d", len(gotPayload), len(largePayload))
	}
}

func TestBackupHCTreeReopenedWithoutParamAndRawDB(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "reopen.db")

	// Create as hctree=1 first.
	func() {
		db, err := sql.Open("sqlite-ha", fmt.Sprintf("file:%s?hctree=1", dbPath))
		if err != nil {
			t.Fatalf("open hctree db: %v", err)
		}
		defer db.Close()
		if _, err := db.ExecContext(ctx, "CREATE TABLE t(id INTEGER PRIMARY KEY, val TEXT); INSERT INTO t(val) VALUES('persisted');"); err != nil {
			t.Fatalf("populate: %v", err)
		}
	}()

	// Reopen via sqlite-ha WITHOUT hctree=1 query parameter (still hctree because -pagemap exists).
	t.Run("ReopenedWithoutHCTreeParam", func(t *testing.T) {
		db, err := sql.Open("sqlite-ha", dbPath)
		if err != nil {
			t.Fatalf("reopen via sqlite-ha: %v", err)
		}
		defer db.Close()

		var buf bytes.Buffer
		if err := sqliteha.Backup(ctx, db, &buf); err != nil {
			t.Fatalf("Backup on reopened hctree db: %v", err)
		}
		restored := verifyBackupBytes(t, buf.Bytes())
		var val string
		if err := restored.QueryRow("SELECT val FROM t WHERE id = 1").Scan(&val); err != nil {
			t.Fatalf("select from restored: %v", err)
		}
		if val != "persisted" {
			t.Fatalf("got %q, want %q", val, "persisted")
		}
	})

	// Also test calling sqliteha.Backup on a raw *sql.DB opened with driver "sqlite-hctree".
	t.Run("RawSQLiteHCTreeDriverDB", func(t *testing.T) {
		rawDB, err := sql.Open("sqlite-hctree", fmt.Sprintf("file:%s?hctree=1", dbPath))
		if err != nil {
			t.Fatalf("open raw sqlite-hctree: %v", err)
		}
		defer rawDB.Close()

		var copiedBytes int64
		bkpFn := sqliteha.NewBackupFn(sqliteha.WithBackupOutputCopy(func(dst io.Writer, src io.Reader) (int64, error) {
			n, copyErr := io.Copy(dst, src)
			copiedBytes = n
			return n, copyErr
		}))

		var buf bytes.Buffer
		if err := bkpFn(ctx, rawDB, &buf); err != nil {
			t.Fatalf("NewBackupFn on raw sqlite-hctree db: %v", err)
		}
		if copiedBytes == 0 || int(copiedBytes) != buf.Len() {
			t.Fatalf("custom copyOut bytes = %d, buf.Len() = %d", copiedBytes, buf.Len())
		}
		verifyBackupBytes(t, buf.Bytes())
	})
}

func TestBackupEmptyHCTreeDatabase(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "empty.db")

	db, err := sql.Open("sqlite-ha", fmt.Sprintf("file:%s?hctree=1", dbPath))
	if err != nil {
		t.Fatalf("open empty hctree db: %v", err)
	}
	defer db.Close()

	var buf bytes.Buffer
	if err := sqliteha.Backup(ctx, db, &buf); err != nil {
		t.Fatalf("Backup empty hctree db: %v", err)
	}
	verifyBackupBytes(t, buf.Bytes())
}

func TestBackupHCTreeConcurrentWritesAndCancellation(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "concurrent.db")
	dsn := fmt.Sprintf("file:%s?hctree=1&_txlock=concurrent&_pragma=busy_timeout(5000)", dbPath)

	db, err := sql.Open("sqlite-ha", dsn)
	if err != nil {
		t.Fatalf("open concurrent hctree db: %v", err)
	}
	defer db.Close()

	if _, err := db.ExecContext(ctx, "CREATE TABLE events(id INTEGER PRIMARY KEY AUTOINCREMENT, worker INT, seq INT)"); err != nil {
		t.Fatalf("create table: %v", err)
	}

	// Verify canceled context returns context.Canceled and keeps connection pool healthy.
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	var canceledBuf bytes.Buffer
	if err := sqliteha.Backup(canceledCtx, db, &canceledBuf); !errors.Is(err, context.Canceled) {
		t.Fatalf("Backup with canceled ctx = %v, want context.Canceled", err)
	}

	writeCtx, stopWriters := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for w := range 3 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for seq := 0; ; seq++ {
				select {
				case <-writeCtx.Done():
					return
				default:
				}
				_, _ = db.ExecContext(writeCtx, "INSERT INTO events(worker, seq) VALUES(?, ?)", worker, seq)
			}
		}(w)
	}

	for i := range 5 {
		var buf bytes.Buffer
		if err := sqliteha.Backup(ctx, db, &buf); err != nil {
			stopWriters()
			wg.Wait()
			t.Fatalf("concurrent Backup iteration %d failed: %v", i, err)
		}
		verifyBackupBytes(t, buf.Bytes())
	}

	stopWriters()
	wg.Wait()
}

func TestBackupHCTreeNATSSnapshot(t *testing.T) {
	ns, err := server.NewServer(&server.Options{
		ServerName: "hctree-snapshot-test",
		Host:       "127.0.0.1",
		Port:       -1,
		JetStream:  true,
		StoreDir:   t.TempDir(),
		NoLog:      true,
		NoSigs:     true,
	})
	if err != nil {
		t.Fatalf("new NATS server: %v", err)
	}
	go ns.Start()
	if !ns.ReadyForConnections(10 * time.Second) {
		ns.Shutdown()
		t.Fatal("NATS server not ready")
	}
	defer func() {
		ns.Shutdown()
		ns.WaitForShutdown()
	}()

	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "node1.db")
	dsn := fmt.Sprintf("file:%s?hctree=1&_txlock=concurrent&_pragma=busy_timeout(5000)", dbPath)

	connector, err := sqliteha.NewConnector(dsn,
		ha.WithName("node1"),
		ha.WithReplicationURL(ns.ClientURL()),
		ha.WithReplicationStream("hctree_snap_stream"),
	)
	if err != nil {
		t.Fatalf("NewConnector with NATS: %v", err)
	}
	defer connector.Close()

	db := sql.OpenDB(connector)
	defer db.Close()

	if _, err := db.ExecContext(ctx, `
		CREATE TABLE snap_users(id INTEGER PRIMARY KEY, name TEXT);
		INSERT INTO snap_users(name) VALUES('alice'), ('bob');
	`); err != nil {
		t.Fatalf("setup snap_users: %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for (connector.LatestSeq() < 1 || connector.LatestSeq() < connector.PubSeq()) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if connector.LatestSeq() < 1 || connector.LatestSeq() < connector.PubSeq() {
		t.Fatalf("subscriber did not catch up: latest=%d pub=%d", connector.LatestSeq(), connector.PubSeq())
	}

	seq, err := connector.TakeSnapshot(ctx)
	if err != nil {
		t.Fatalf("TakeSnapshot failed: %v", err)
	}
	if seq == 0 {
		t.Fatalf("expected non-zero snapshot sequence, got %d", seq)
	}

	gotSeq, reader, err := connector.LatestSnapshot(ctx)
	if err != nil {
		t.Fatalf("LatestSnapshot failed: %v", err)
	}
	defer reader.Close()
	if gotSeq != seq {
		t.Fatalf("LatestSnapshot seq = %d, want %d", gotSeq, seq)
	}

	snapBytes, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read snapshot: %v", err)
	}
	restored := verifyBackupBytes(t, snapBytes)
	var count int
	if err := restored.QueryRow("SELECT COUNT(*) FROM snap_users").Scan(&count); err != nil {
		t.Fatalf("count snap_users: %v", err)
	}
	if count != 2 {
		t.Fatalf("snap_users count = %d, want 2", count)
	}
}

func TestHCTreeConcurrentNATSReplication(t *testing.T) {
	ns, err := server.NewServer(&server.Options{
		ServerName: "hctree-concurrent-repl-test",
		Host:       "127.0.0.1",
		Port:       -1,
		JetStream:  true,
		StoreDir:   t.TempDir(),
		NoLog:      true,
		NoSigs:     true,
	})
	if err != nil {
		t.Fatalf("new NATS server: %v", err)
	}
	go ns.Start()
	if !ns.ReadyForConnections(10 * time.Second) {
		ns.Shutdown()
		t.Fatal("NATS server not ready")
	}
	defer func() {
		ns.Shutdown()
		ns.WaitForShutdown()
	}()

	ctx := context.Background()
	const streamName = "hctree_conc_repl_stream"
	const replID = "shared_hct.db"

	// Open node1 WITHOUT _txlock=concurrent to verify automatic HCTree concurrent wrapping.
	node1Path := filepath.Join(t.TempDir(), "node1.db")
	conn1, err := sqliteha.NewConnector(fmt.Sprintf("file:%s?hctree=1&_pragma=busy_timeout(5000)", node1Path),
		ha.WithName("node1"),
		ha.WithReplicationID(replID),
		ha.WithReplicationURL(ns.ClientURL()),
		ha.WithReplicationStream(streamName),
	)
	if err != nil {
		t.Fatalf("NewConnector node1: %v", err)
	}
	defer conn1.Close()

	node2Path := filepath.Join(t.TempDir(), "node2.db")
	conn2, err := sqliteha.NewConnector(fmt.Sprintf("file:%s?hctree=1&_pragma=busy_timeout(5000)", node2Path),
		ha.WithName("node2"),
		ha.WithReplicationID(replID),
		ha.WithReplicationURL(ns.ClientURL()),
		ha.WithReplicationStream(streamName),
	)
	if err != nil {
		t.Fatalf("NewConnector node2: %v", err)
	}
	defer conn2.Close()

	db1 := sql.OpenDB(conn1)
	defer db1.Close()
	db2 := sql.OpenDB(conn2)
	defer db2.Close()

	if _, err := db1.ExecContext(ctx, `
		CREATE TABLE events(id INTEGER PRIMARY KEY AUTOINCREMENT, worker INT, seq INT);
		INSERT INTO events(worker, seq) VALUES(-1, 0);
	`); err != nil {
		t.Fatalf("initial DDL+DML setup failed: %v", err)
	}

	stmt, err := db1.PrepareContext(ctx, "INSERT INTO events(worker, seq) VALUES(?, ?)")
	if err != nil {
		t.Fatalf("prepare insert: %v", err)
	}
	defer stmt.Close()

	const workers = 4
	const perWorker = 15
	errCh := make(chan error, workers*perWorker)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for s := range perWorker {
				var opErr error
				if s%2 == 0 {
					_, opErr = db1.ExecContext(ctx, "INSERT INTO events(worker, seq) VALUES(?, ?)", worker, s)
				} else {
					_, opErr = stmt.ExecContext(ctx, worker, s)
				}
				if opErr != nil {
					errCh <- fmt.Errorf("worker %d seq %d: %w", worker, s, opErr)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for opErr := range errCh {
		t.Fatal(opErr)
	}

	wantRows := 1 + workers*perWorker
	pubSeq := conn1.PubSeq()
	deadline := time.Now().Add(10 * time.Second)
	for (conn1.LatestSeq() < pubSeq || conn2.LatestSeq() < pubSeq) && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	if conn1.LatestSeq() < pubSeq || conn2.LatestSeq() < pubSeq {
		t.Fatalf("replication lag: pub=%d node1=%d node2=%d", pubSeq, conn1.LatestSeq(), conn2.LatestSeq())
	}

	var count1, count2 int
	if err := db1.QueryRowContext(ctx, "SELECT COUNT(*) FROM events").Scan(&count1); err != nil {
		t.Fatalf("count db1: %v", err)
	}
	if err := db2.QueryRowContext(ctx, "SELECT COUNT(*) FROM events").Scan(&count2); err != nil {
		t.Fatalf("count db2: %v", err)
	}
	if count1 != wantRows || count2 != wantRows {
		t.Fatalf("row counts db1=%d db2=%d, want %d", count1, count2, wantRows)
	}
}

func TestBackupStockDatabasesStillWork(t *testing.T) {
	ctx := context.Background()

	t.Run("StockFileDB", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "stock.db")
		db, err := sql.Open("sqlite-ha", fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)", dbPath))
		if err != nil {
			t.Fatalf("open stock db: %v", err)
		}
		defer db.Close()

		if _, err := db.ExecContext(ctx, "CREATE TABLE t(x INT); INSERT INTO t VALUES(1), (2), (3);"); err != nil {
			t.Fatalf("populate stock db: %v", err)
		}

		var buf bytes.Buffer
		bkpFn := sqliteha.NewBackupFn(sqliteha.WithBackupPagesPerStep(1), sqliteha.WithBackupStepPause(time.Millisecond))
		if err := bkpFn(ctx, db, &buf); err != nil {
			t.Fatalf("Backup stock file db: %v", err)
		}
		restored := verifyBackupBytes(t, buf.Bytes())
		var count int
		if err := restored.QueryRow("SELECT COUNT(*) FROM t").Scan(&count); err != nil || count != 3 {
			t.Fatalf("count = %d, err = %v; want 3", count, err)
		}
	})

	t.Run("StockMemDB", func(t *testing.T) {
		db, err := sql.Open("sqlite-ha", "file:/stock-mem.db?vfs=memdb")
		if err != nil {
			t.Fatalf("open memdb: %v", err)
		}
		defer db.Close()

		if _, err := db.ExecContext(ctx, "CREATE TABLE t(x TEXT); INSERT INTO t VALUES('in-memory');"); err != nil {
			t.Fatalf("populate memdb: %v", err)
		}

		var buf bytes.Buffer
		if err := sqliteha.Backup(ctx, db, &buf); err != nil {
			t.Fatalf("Backup memdb: %v", err)
		}
		restored := verifyBackupBytes(t, buf.Bytes())
		var x string
		if err := restored.QueryRow("SELECT x FROM t").Scan(&x); err != nil || x != "in-memory" {
			t.Fatalf("got %q, err = %v; want 'in-memory'", x, err)
		}
	})
}
