package batchlite_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/marco6/batchlite"
	_ "modernc.org/sqlite"
)

// benchConnector returns a file-backed sqlite connector for benchmarks.
func benchConnector(path string) driver.Connector {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		panic(fmt.Sprintf("benchConnector: %v", err))
	}
	drv := db.Driver()
	_ = db.Close()
	return dsnConnector{dsn: path, driver: drv}
}

// newBenchDB creates an on-disk SQLite database for benchmarking.
func newBenchDB(b *testing.B, cfg batchlite.Config) (*sql.DB, func()) {
	b.Helper()
	path := b.TempDir() + "/bench.sqlite"

	if cfg.EWMAAlpha == 0 {
		cfg.EWMAAlpha = 0.1
	}
	if cfg.InitialLatency == 0 {
		cfg.InitialLatency = time.Millisecond
	}

	bc, err := batchlite.New(benchConnector(path), cfg)
	if err != nil {
		b.Fatalf("batchlite.New: %v", err)
	}
	db := sql.OpenDB(bc)
	db.SetMaxOpenConns(0)

	_, err = db.Exec(`CREATE TABLE IF NOT EXISTS bench (id INTEGER PRIMARY KEY, val TEXT)`)
	if err != nil {
		b.Fatalf("create table: %v", err)
	}

	return db, func() {
		db.Close()
		bc.Close()
	}
}

// newBaselineDB creates a plain (non-batched) *sql.DB for comparison.
func newBaselineDB(b *testing.B) (*sql.DB, func()) {
	b.Helper()
	path := b.TempDir() + "/baseline.sqlite"
	db := sql.OpenDB(benchConnector(path))
	db.SetMaxOpenConns(1) // SQLite needs serialised writes
	_, _ = db.Exec(`CREATE TABLE IF NOT EXISTS bench (id INTEGER PRIMARY KEY, val TEXT)`)
	return db, func() { db.Close() }
}

// dropPcts are the TargetLatencyDrop values exercised in parameterised benchmarks.
var dropPcts = []float64{0, 0.10, 0.25, 0.50}

// ---------------------------------------------------------------------------
// BenchmarkSingleWriter — sequential inserts, 1 goroutine
// ---------------------------------------------------------------------------

func BenchmarkSingleWriter(b *testing.B) {
	for _, pct := range dropPcts {
		pct := pct
		b.Run(fmt.Sprintf("drop=%.0f%%", pct*100), func(b *testing.B) {
			db, cleanup := newBenchDB(b, batchlite.Config{TargetLatencyDrop: pct})
			defer cleanup()

			conn, err := db.Conn(context.Background())
			if err != nil {
				b.Fatalf("db.Conn: %v", err)
			}
			defer conn.Close()
			stmt, err := conn.PrepareContext(context.Background(), `INSERT INTO bench (val) VALUES (random())`)
			if err != nil {
				b.Fatalf("prepare: %v", err)
			}
			defer stmt.Close()

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := stmt.Exec(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkSingleWriter_Baseline(b *testing.B) {
	db, cleanup := newBaselineDB(b)
	defer cleanup()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := db.Exec(`INSERT INTO bench (val) VALUES (random())`); err != nil {
			b.Fatal(err)
		}
	}
}

// ---------------------------------------------------------------------------
// BenchmarkConcurrentWriters — N goroutines each doing M inserts
// ---------------------------------------------------------------------------

func BenchmarkConcurrentWriters(b *testing.B) {
	for _, pct := range dropPcts {
		pct := pct
		b.Run(fmt.Sprintf("drop=%.0f%%", pct*100), func(b *testing.B) {
			db, cleanup := newBenchDB(b, batchlite.Config{TargetLatencyDrop: pct})
			defer cleanup()

			b.ResetTimer()
			b.SetParallelism(64)
			b.RunParallel(func(pb *testing.PB) {
				conn, err := db.Conn(context.Background())
				if err != nil {
					b.Errorf("db.Conn: %v", err)
					return
				}
				defer conn.Close()
				stmt, err := conn.PrepareContext(context.Background(), `INSERT INTO bench (val) VALUES (random())`)
				if err != nil {
					b.Errorf("prepare: %v", err)
					return
				}
				defer stmt.Close()
				i := 0
				for pb.Next() {
					if _, err := stmt.Exec(); err != nil {
						b.Error(err)
					}
					i++
				}
			})
		})
	}
}

func BenchmarkConcurrentWriters_Baseline(b *testing.B) {
	db, cleanup := newBaselineDB(b)
	defer cleanup()

	b.ResetTimer()
	b.SetParallelism(64)
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			if _, err := db.Exec(`INSERT INTO bench (val) VALUES (random())`); err != nil {
				b.Error(err)
			}
			i++
		}
	})
}

// ---------------------------------------------------------------------------
// BenchmarkReadWriteMix — 80% reads, 20% writes
// ---------------------------------------------------------------------------

func BenchmarkReadWriteMix(b *testing.B) {
	for _, pct := range dropPcts {
		b.Run(fmt.Sprintf("drop=%.0f%%", pct*100), func(b *testing.B) {
			db, cleanup := newBenchDB(b, batchlite.Config{TargetLatencyDrop: pct})
			defer cleanup()

			// Seed some data so reads return rows.
			for i := 0; i < 100; i++ {
				_, _ = db.Exec(`INSERT INTO bench (val) VALUES (random())`)
			}

			b.ResetTimer()

			var writeCount atomic.Int64

			b.SetParallelism(64)
			b.RunParallel(func(pb *testing.PB) {
				conn, err := db.Conn(context.Background())
				if err != nil {
					b.Errorf("db.Conn: %v", err)
					return
				}
				defer conn.Close()
				writeStmt, err := conn.PrepareContext(context.Background(), `INSERT INTO bench (val) VALUES (random())`)
				if err != nil {
					b.Errorf("prepare write: %v", err)
					return
				}
				defer writeStmt.Close()
				readStmt, err := conn.PrepareContext(context.Background(), `SELECT val FROM bench LIMIT 10`)
				if err != nil {
					b.Errorf("prepare read: %v", err)
					return
				}
				defer readStmt.Close()

				for pb.Next() {
					count := writeCount.Add(1)
					isWrite := count%5 == 0 // 1 in 5 = 20% writes

					if isWrite {
						_, _ = writeStmt.Exec()
					} else {
						rows, err := readStmt.Query()
						if err == nil {
							for rows.Next() {
								var v string
								_ = rows.Scan(&v)
							}
							rows.Close()
						}
					}
				}
			})
		})
	}
}

func BenchmarkReadWriteMix_Baseline(b *testing.B) {
	db, cleanup := newBaselineDB(b)
	defer cleanup()

	for i := 0; i < 100; i++ {
		_, _ = db.Exec(`INSERT INTO bench (val) VALUES (random())`)
	}

	b.ResetTimer()

	var writeCount atomic.Int64

	b.SetParallelism(64)
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			count := writeCount.Add(1)
			isWrite := count%5 == 0

			if isWrite {
				_, _ = db.Exec(`INSERT INTO bench (val) VALUES (random())`)
			} else {
				rows, err := db.Query(`SELECT val FROM bench LIMIT 10`)
				if err == nil {
					for rows.Next() {
						var v string
						_ = rows.Scan(&v)
					}
					rows.Close()
				}
			}
			i++
		}
	})
}

// ---------------------------------------------------------------------------
// BenchmarkTransaction — explicit multi-row transactions
// ---------------------------------------------------------------------------

func BenchmarkTransaction(b *testing.B) {
	for _, pct := range dropPcts {
		b.Run(fmt.Sprintf("drop=%.0f%%", pct*100), func(b *testing.B) {
			db, cleanup := newBenchDB(b, batchlite.Config{TargetLatencyDrop: pct})
			defer cleanup()

			conn, err := db.Conn(context.Background())
			if err != nil {
				b.Fatalf("db.Conn: %v", err)
			}
			defer conn.Close()
			stmt, err := conn.PrepareContext(context.Background(), `INSERT INTO bench (val) VALUES (random())`)
			if err != nil {
				b.Fatalf("prepare: %v", err)
			}
			defer stmt.Close()

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				tx, err := conn.BeginTx(context.Background(), nil)
				if err != nil {
					b.Fatal(err)
				}
				txStmt := tx.Stmt(stmt)
				for j := 0; j < 10; j++ {
					if _, err := txStmt.Exec(); err != nil {
						b.Fatal(err)
					}
				}
				txStmt.Close()
				if err := tx.Commit(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkConcurrentTransaction(b *testing.B) {
	for _, pct := range dropPcts {
		b.Run(fmt.Sprintf("drop=%.0f%%", pct*100), func(b *testing.B) {
			db, cleanup := newBenchDB(b, batchlite.Config{TargetLatencyDrop: pct})
			defer cleanup()

			b.SetParallelism(64)
			b.RunParallel(func(pb *testing.PB) {
				conn, err := db.Conn(context.Background())
				if err != nil {
					b.Errorf("db.Conn: %v", err)
					return
				}
				defer conn.Close()

				for pb.Next() {
					tx, err := conn.BeginTx(context.Background(), nil)
					if err != nil {
						b.Error(err)
						return
					}
					txStmt, err := tx.PrepareContext(context.Background(), `INSERT INTO bench (val) VALUES (random())`)
					if err != nil {
						b.Error(err)
						_ = tx.Rollback()
						return
					}
					for j := 0; j < 10; j++ {
						if _, err := txStmt.Exec(); err != nil {
							b.Error(err)
							_ = txStmt.Close()
							_ = tx.Rollback()
							return
						}
					}
					_ = txStmt.Close()
					if err := tx.Commit(); err != nil {
						b.Error(err)
						return
					}
				}
			})
		})
	}
}

func BenchmarkTransaction_Baseline(b *testing.B) {
	db, cleanup := newBaselineDB(b)
	defer cleanup()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := db.Begin()
		if err != nil {
			b.Fatal(err)
		}
		for j := 0; j < 10; j++ {
			if _, err := tx.Exec(`INSERT INTO bench (val) VALUES (random())`); err != nil {
				b.Fatal(err)
			}
		}
		if err := tx.Commit(); err != nil {
			b.Fatal(err)
		}
	}
}
