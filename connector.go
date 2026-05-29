package batchlite

import (
	"context"
	"database/sql/driver"
	"fmt"
	"time"
)

const (
	defaultEWMAAlpha      = 0.1
	defaultInitialLatency = time.Millisecond
)

// Config controls the behaviour of a BatchConnector.
type Config struct {
	// TargetLatencyDrop is the fraction of the estimated commit latency to
	// wait before flushing a batch. Must be in [0, 1).
	//
	//   0  — flush as soon as possible (still batches work queued during commit)
	//   0.1 — wait 10% of estimated commit latency before flushing
	//   0.5 — wait 50% of estimated commit latency before flushing
	//
	// Higher values sacrifice more per-transaction latency for greater
	// throughput under sustained write load.
	TargetLatencyDrop float64

	// EWMAAlpha is the smoothing factor for the commit-latency estimator.
	// Values closer to 1 give more weight to recent observations.
	// Default: 0.1. Must be in (0, 1].
	EWMAAlpha float64

	// InitialLatency seeds the EWMA before any real commits have been
	// observed. Default: 1ms.
	InitialLatency time.Duration
}

func (c *Config) withDefaults() Config {
	out := *c
	if out.EWMAAlpha <= 0 || out.EWMAAlpha > 1 {
		out.EWMAAlpha = defaultEWMAAlpha
	}
	if out.InitialLatency <= 0 {
		out.InitialLatency = defaultInitialLatency
	}
	return out
}

// Connector wraps a driver.Connector and batches writes through a single
// shared real connection. It implements driver.Connector and can be passed
// directly to sql.OpenDB.
type Connector struct {
	underlying driver.Connector
	sc         *sharedConn
	cfg        Config
}

// New wraps connector with a write-batching layer.
//
// The returned Connector opens a single real connection immediately and
// keeps an outer BEGIN DEFERRED transaction open at all times. Call Close when
// done to commit any pending batch and release the connection.
func New(connector driver.Connector, cfg Config) (*Connector, error) {
	if cfg.TargetLatencyDrop < 0 || cfg.TargetLatencyDrop >= 1 {
		return nil, fmt.Errorf("batchlite: TargetLatencyDrop must be in [0, 1), got %v", cfg.TargetLatencyDrop)
	}
	cfg = cfg.withDefaults()

	estimator := newLatencyEstimator(latencyEstimatorConfig{
		Alpha:   cfg.EWMAAlpha,
		Initial: cfg.InitialLatency,
	})

	conn, err := connector.Connect(context.Background())
	if err != nil {
		return nil, fmt.Errorf("batchlite: open real connection: %w", err)
	}

	sc, err := newSharedConn(conn, estimator, connConfig{
		TargetLatencyDrop: cfg.TargetLatencyDrop,
	})
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("batchlite: open initial transaction: %w", err)
	}

	return &Connector{
		underlying: connector,
		sc:         sc,
		cfg:        cfg,
	}, nil
}

// Connect returns a new virtual connection. The virtual connection is
// lightweight: it holds no real database connection of its own.
//
// Connect implements driver.Connector.
func (b *Connector) Connect(_ context.Context) (driver.Conn, error) {
	return newVirtualConn(b.sc), nil
}

// Driver returns a driver.Driver that opens new BatchConnectors backed by the
// same underlying connector.
//
// Driver implements driver.Connector.
func (b *Connector) Driver() driver.Driver {
	return &batchDriver{connector: b.underlying, cfg: b.cfg}
}

// Close commits any pending batch, closes the real connection, and marks all
// virtual connections as done. It blocks until any in-progress operation has
// finished. After Close returns it is safe to close the underlying *sql.DB.
func (b *Connector) Close() error {
	return b.sc.Close()
}

// ---------------------------------------------------------------------------
// batchDriver — thin driver.Driver wrapper
// ---------------------------------------------------------------------------

type batchDriver struct {
	connector driver.Connector
	cfg       Config
}

func (d *batchDriver) Open(name string) (driver.Conn, error) {
	if dc, ok := d.connector.(interface {
		OpenConnector(name string) (driver.Connector, error)
	}); ok {
		conn, err := dc.OpenConnector(name)
		if err != nil {
			return nil, err
		}
		bc, err := New(conn, d.cfg)
		if err != nil {
			return nil, err
		}
		return bc.Connect(context.Background())
	}
	return nil, fmt.Errorf("batchlite: underlying driver does not implement DriverContext")
}
