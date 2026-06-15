package batchlite_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/marco6/batchlite"
	_ "modernc.org/sqlite"
)

func testConfig() batchlite.Config {
	return batchlite.Config{
		TargetLatencyDrop: 0.1,
		EWMAAlpha:         0.1,
		InitialLatency:    time.Millisecond,
	}
}

// dsnConnector is a minimal driver.Connector shim for drivers that do not
// implement driver.DriverContext (e.g. modernc.org/sqlite).
type dsnConnector struct {
	dsn    string
	driver driver.Driver
}

func (c dsnConnector) Connect(_ context.Context) (driver.Conn, error) {
	return c.driver.Open(c.dsn)
}
func (c dsnConnector) Driver() driver.Driver { return c.driver }

// sqliteConnector returns a driver.Connector for the modernc sqlite driver.
func sqliteConnector(dsn string) driver.Connector {
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		panic(fmt.Sprintf("sqliteConnector: %v", err))
	}
	drv := db.Driver()
	_ = db.Close()
	return dsnConnector{dsn: dsn, driver: drv}
}

// newTestDB opens an in-memory SQLite database wrapped by a BatchConnector
// with the given config.
func newTestDB(t *testing.T, cfg batchlite.Config) (*sql.DB, *batchlite.Connector) {
	t.Helper()

	// Each test gets its own named in-memory DB so they are isolated.
	dsn := fmt.Sprintf("file:%s?mode=memory&cache=shared", t.Name())
	connector := sqliteConnector(dsn)

	bc, err := batchlite.New(connector, cfg)
	if err != nil {
		t.Fatalf("batchlite.New: %v", err)
	}

	db := sql.OpenDB(bc)
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("db close: %v", err)
		}
		if err := bc.Close(); err != nil {
			t.Errorf("db close: %v", err)
		}
	})

	// Force a single connection so all operations share the dispatcher.
	db.SetMaxOpenConns(1)

	return db, bc
}

func setup(t *testing.T, db *sql.DB) {
	t.Helper()
	_, err := db.Exec(`CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, val TEXT)`)
	if err != nil {
		t.Fatalf("create table: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Basic write / read
// ---------------------------------------------------------------------------

func TestSingleWriter(t *testing.T) {
	db, _ := newTestDB(t, testConfig())
	setup(t, db)

	_, err := db.Exec(`INSERT INTO items (val) VALUES (?)`, "hello")
	if err != nil {
		t.Fatalf("insert: %v", err)
	}

	var val string
	if err := db.QueryRow(`SELECT val FROM items WHERE val = 'hello'`).Scan(&val); err != nil {
		t.Fatalf("query: %v", err)
	}
	if val != "hello" {
		t.Fatalf("expected 'hello', got %q", val)
	}
}

func TestCommitPersistsData(t *testing.T) {
	cfg := testConfig()
	cfg.TargetLatencyDrop = 0.10
	db, _ := newTestDB(t, cfg)
	setup(t, db)

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	_, err = tx.Exec(`INSERT INTO items (val) VALUES (?)`, "committed")
	if err != nil {
		t.Fatalf("insert: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}

	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM items WHERE val = 'committed'`).Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 1 {
		t.Fatalf("expected 1 committed row, got %d", count)
	}
}

// ---------------------------------------------------------------------------
// Rollback
// ---------------------------------------------------------------------------

func TestRollbackDoesNotPersist(t *testing.T) {
	db, _ := newTestDB(t, testConfig())
	setup(t, db)

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	_, err = tx.Exec(`INSERT INTO items (val) VALUES (?)`, "rolled-back")
	if err != nil {
		t.Fatalf("insert: %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback: %v", err)
	}

	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM items WHERE val = 'rolled-back'`).Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 0 {
		t.Fatalf("expected 0 rows after rollback, got %d", count)
	}
}

// ---------------------------------------------------------------------------
// Concurrent writers
// ---------------------------------------------------------------------------

func TestConcurrentWriters(t *testing.T) {
	cfg := testConfig()
	cfg.TargetLatencyDrop = 0.25
	db, _ := newTestDB(t, cfg)
	setup(t, db)
	// Allow multiple virtual connections
	db.SetMaxOpenConns(8)

	const n = 50
	var wg sync.WaitGroup
	errs := make(chan error, n)

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := db.Exec(`INSERT INTO items (val) VALUES (?)`, fmt.Sprintf("item-%d", i))
			if err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Errorf("concurrent insert error: %v", err)
	}

	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != n {
		t.Fatalf("expected %d rows, got %d", n, count)
	}
}

// ---------------------------------------------------------------------------
// Prepared statements
// ---------------------------------------------------------------------------

func TestPreparedStatement(t *testing.T) {
	db, _ := newTestDB(t, testConfig())
	setup(t, db)

	stmt, err := db.Prepare(`INSERT INTO items (val) VALUES (?)`)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	defer stmt.Close()

	for i := 0; i < 5; i++ {
		if _, err := stmt.Exec(fmt.Sprintf("val-%d", i)); err != nil {
			t.Fatalf("stmt exec %d: %v", i, err)
		}
	}

	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 5 {
		t.Fatalf("expected 5 rows, got %d", count)
	}
}

// ---------------------------------------------------------------------------
// Shutdown drains in-flight work
// ---------------------------------------------------------------------------

func TestShutdownDrainsWork(t *testing.T) {
	cfg := testConfig()
	cfg.TargetLatencyDrop = 0
	db, bc := newTestDB(t, cfg)
	setup(t, db)

	const n = 20
	for i := 0; i < n; i++ {
		if _, err := db.Exec(`INSERT INTO items (val) VALUES (?)`, fmt.Sprintf("shutdown-%d", i)); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}

	// Close the batcher (flushes remaining work).
	if err := bc.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// We can't query after Close (connection is gone), but if we got here
	// without a deadlock or panic the drain logic works.
}

func TestConnectorCloseIsIdempotent(t *testing.T) {
	db, bc := newTestDB(t, testConfig())
	setup(t, db)

	if _, err := db.Exec(`INSERT INTO items (val) VALUES (?)`, "double-close"); err != nil {
		t.Fatalf("insert: %v", err)
	}

	if err := bc.Close(); err != nil {
		t.Fatalf("first close: %v", err)
	}
	if err := bc.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Context cancellation
// ---------------------------------------------------------------------------

func TestContextCancellation(t *testing.T) {
	db, _ := newTestDB(t, testConfig())
	setup(t, db)

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel immediately

	_, err := db.ExecContext(ctx, `INSERT INTO items (val) VALUES (?)`, "cancelled")
	if err == nil {
		t.Fatal("expected error on cancelled context, got nil")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Zero drop target still works
// ---------------------------------------------------------------------------

func TestZeroDropTarget(t *testing.T) {
	cfg := testConfig()
	cfg.TargetLatencyDrop = 0
	db, _ := newTestDB(t, cfg)
	setup(t, db)

	for i := 0; i < 10; i++ {
		if _, err := db.Exec(`INSERT INTO items (val) VALUES (?)`, fmt.Sprintf("zero-%d", i)); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}

	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 10 {
		t.Fatalf("expected 10, got %d", count)
	}
}

// ---------------------------------------------------------------------------
// High drop target accumulates batches
// ---------------------------------------------------------------------------

func TestHighDropTargetBatches(t *testing.T) {
	cfg := testConfig()
	cfg.TargetLatencyDrop = 0.50
	db, _ := newTestDB(t, cfg)
	setup(t, db)
	db.SetMaxOpenConns(4)

	const n = 40
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := db.Exec(`INSERT INTO items (val) VALUES (?)`, fmt.Sprintf("batch-%d", i))
			if err != nil {
				t.Errorf("insert %d: %v", i, err)
			}
		}(i)
	}
	wg.Wait()

	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != n {
		t.Fatalf("expected %d rows, got %d", n, count)
	}
}

// ---------------------------------------------------------------------------
// Config validation
// ---------------------------------------------------------------------------

func TestConfigValidation(t *testing.T) {
	connector := sqliteConnector(":memory:")
	cfg := testConfig()

	cfg.TargetLatencyDrop = -1
	_, err := batchlite.New(connector, cfg)
	if err == nil {
		t.Fatal("expected error for negative TargetLatencyDrop")
	}

	cfg = testConfig()
	cfg.TargetLatencyDrop = 1
	_, err = batchlite.New(connector, cfg)
	if err == nil {
		t.Fatal("expected error for TargetLatencyDrop == 1")
	}

	cfg = testConfig()
	cfg.EWMAAlpha = 0
	_, err = batchlite.New(connector, cfg)
	if err == nil {
		t.Fatal("expected error for EWMAAlpha == 0")
	}

	cfg = testConfig()
	cfg.EWMAAlpha = 1.1
	_, err = batchlite.New(connector, cfg)
	if err == nil {
		t.Fatal("expected error for EWMAAlpha > 1")
	}

	cfg = testConfig()
	cfg.InitialLatency = 0
	_, err = batchlite.New(connector, cfg)
	if err == nil {
		t.Fatal("expected error for InitialLatency == 0")
	}
}
