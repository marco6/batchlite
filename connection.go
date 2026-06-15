package batchlite

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"time"
)

// ---------------------------------------------------------------------------
// batch
// ---------------------------------------------------------------------------

// batch represents a transaction outcome. It signals completion via done channel
// and stores the associated error. Multiple readers can wait on the same batch
// to learn the transaction result.
type batch struct {
	done chan struct{}
	err  error
}

func newBatch() *batch { return &batch{done: make(chan struct{})} }

// complete signals the batch outcome. Must be called exactly once.
func (b *batch) complete(err error) {
	b.err = err
	close(b.done)
}

// wait blocks until the batch is done and returns the commit error.
// Safe to call concurrently and multiple times.
func (b *batch) wait() error {
	<-b.done
	return b.err
}

// ---------------------------------------------------------------------------
// sharedConn
// ---------------------------------------------------------------------------

// connIface is the combined interface required of the real driver connection.
type connIface interface {
	driver.Conn
	driver.ExecerContext
	driver.QueryerContext
	driver.ConnPrepareContext
}

// execStmtIface is the interface required of prepared internal statements
// (BEGIN, COMMIT, SAVEPOINT, RELEASE, ROLLBACK TO).
type execStmtIface interface {
	driver.Stmt
	driver.StmtExecContext
}

func prepareInternalStmt(conn connIface, query string) (execStmtIface, error) {
	s, err := conn.Prepare(query)
	if err != nil {
		return nil, err
	}
	es, ok := s.(execStmtIface)
	if !ok {
		closeErr := s.Close()
		if closeErr != nil {
			return nil, fmt.Errorf("batchlite: prepared statement does not implement StmtExecContext (also failed to close statement: %w)", closeErr)
		}
		return nil, fmt.Errorf("batchlite: prepared statement does not implement StmtExecContext")
	}
	return es, nil
}

// connConfig holds the sharedConn-specific configuration, extracted from the
// public Config. Owned by value so sharedConn has no dependency on the outer
// API shape.
type connConfig struct {
	TargetLatencyDrop float64
}

// sharedConn owns one real driver.Conn and serialises all access to it via a
// channel-based mutex (ch). Virtual connections borrow it by calling lock/unlock.
//
// There is exactly one commit path: a goroutine started by markWork sleeps for
// the configured window, then acquires the lock and calls doCommit. This means:
//   - No timerFired flag needed.
//   - No activeSavepoints counter needed (the lock covers it).
//   - Close just sets closed, releases the lock, and waits for the batch.
type sharedConn struct {
	conn      connIface
	estimator *latencyEstimator
	cfg       connConfig

	// ch is a capacity-1 channel used as a mutex. Taking the token = locking;
	// returning it = unlocking. All fields below are accessed only by the
	// goroutine holding the token.
	ch      chan struct{}
	closed  bool
	current *batch // nil until the first write in this outer tx

	// Prepared statements for internal use. Reused across every commit cycle.
	// saveptName is randomised once at creation so it never clashes with
	// user-created savepoints while still being deterministic per connection.
	saveptName     string
	stmtBegin      execStmtIface
	stmtCommit     execStmtIface
	stmtSavepoint  execStmtIface
	stmtRelease    execStmtIface
	stmtRollbackTo execStmtIface

	// commitReqCh serialises delayed commit requests into a single worker
	// goroutine that remains pinned to one OS thread.
	commitReqCh chan *batch
}

var errConnAlreadyClosed = errors.New("batchlite: connection already closed")

func newSharedConn(conn driver.Conn, estimator *latencyEstimator, cfg connConfig) (*sharedConn, error) {
	c, ok := conn.(connIface)
	if !ok {
		return nil, fmt.Errorf("batchlite: driver connection does not implement ExecerContext, QueryerContext or ConnPrepareContext")
	}

	// #nosec G404 -- Savepoint name is not a secret; only uniqueness is required.
	saveptName := fmt.Sprintf("sp_%016x", rand.Uint64())

	stmtBegin, err := prepareInternalStmt(c, "BEGIN")
	if err != nil {
		return nil, err
	}
	stmtCommit, err := prepareInternalStmt(c, "COMMIT")
	if err != nil {
		return nil, err
	}
	stmtSavepoint, err := prepareInternalStmt(c, "SAVEPOINT "+saveptName)
	if err != nil {
		return nil, err
	}
	stmtRelease, err := prepareInternalStmt(c, "RELEASE SAVEPOINT "+saveptName)
	if err != nil {
		return nil, err
	}
	stmtRollbackTo, err := prepareInternalStmt(c, "ROLLBACK TO SAVEPOINT "+saveptName)
	if err != nil {
		return nil, err
	}

	ch := make(chan struct{}, 1)
	ch <- struct{}{} // start unlocked
	sc := &sharedConn{
		conn:           c,
		estimator:      estimator,
		cfg:            cfg,
		ch:             ch,
		saveptName:     saveptName,
		stmtBegin:      stmtBegin,
		stmtCommit:     stmtCommit,
		stmtSavepoint:  stmtSavepoint,
		stmtRelease:    stmtRelease,
		stmtRollbackTo: stmtRollbackTo,
		commitReqCh:    make(chan *batch, 1),
	}
	if err := sc.beginBatch(); err != nil {
		return nil, err
	}
	go sc.runCommitWorker()
	return sc, nil
}

func (c *sharedConn) runCommitWorker() {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	for b := range c.commitReqCh {
		wait := time.Duration(float64(c.estimator.Estimate()) * c.cfg.TargetLatencyDrop)
		time.Sleep(wait)
		c.commitBatch(b)
	}
}

// lock acquires the token. Returns driver.ErrBadConn if the connection is closed.
func (c *sharedConn) lock(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	select {
	case <-c.ch:
	case <-ctx.Done():
		return ctx.Err()
	}
	if c.closed {
		c.ch <- struct{}{}
		return driver.ErrBadConn
	}
	return nil
}

func (c *sharedConn) unlock() { c.ch <- struct{}{} }

// markWork records the first write in this outer tx and starts the commit
// timer. Subsequent calls within the same batch are no-ops.
// Must be called while the token is held.
func (c *sharedConn) markWork() {
	if c.current != nil {
		return
	}
	b := newBatch()
	c.current = b
	c.commitReqCh <- b
}

// markClosed atomically marks the connection as closed and returns the pending
// batch (if any). Returns errConnAlreadyClosed if already closed.
// Uses defer for panic safety.
func (c *sharedConn) markClosed() (*batch, error) {
	<-c.ch
	defer c.unlock()
	if c.closed {
		return nil, errConnAlreadyClosed
	}
	c.closed = true
	return c.current, nil
}

// Close waits for the current borrow (if any) to finish, then commits the
// pending batch and closes the real connection. Future lock calls return
// driver.ErrBadConn. Safe to call once.
func (c *sharedConn) Close() error {
	var closeErr []error
	b, err := c.markClosed()
	if errors.Is(err, errConnAlreadyClosed) {
		return nil
	}
	if err != nil {
		return err
	}
	// Release happened inside markClosed; the commit worker can now acquire the
	// lock, commit, and complete b.
	if b != nil {
		closeErr = append(closeErr, b.wait())
	}
	close(c.commitReqCh)
	closeErr = append(closeErr, c.stmtBegin.Close())
	closeErr = append(closeErr, c.stmtCommit.Close())
	closeErr = append(closeErr, c.stmtSavepoint.Close())
	closeErr = append(closeErr, c.stmtRelease.Close())
	closeErr = append(closeErr, c.stmtRollbackTo.Close())
	closeErr = append(closeErr, c.conn.Close())
	return errors.Join(closeErr...)
}

func (c *sharedConn) beginBatch() error {
	_, err := c.stmtBegin.ExecContext(context.Background(), nil)
	return err
}

// commitBatch acquires the lock and issues COMMIT, updates the EWMA, reopens the
// outer transaction, and signals the batch. On any failure the connection is
// marked bad — a failed COMMIT or a failed re-open both leave the state
// unrecoverable. If the connection was already closed, the batch is completed
// with the lock error so that Close's wait() call unblocks.
func (c *sharedConn) commitBatch(b *batch) {
	<-c.ch
	defer c.unlock()

	c.current = nil

	start := time.Now()
	_, err := c.stmtCommit.ExecContext(context.Background(), nil)
	if err == nil {
		c.estimator.Record(time.Since(start))
		if !c.closed {
			if beginErr := c.beginBatch(); beginErr != nil {
				c.closed = true
				err = beginErr
			}
		}
	} else {
		c.closed = true
	}
	b.complete(err)
}

func (c *sharedConn) beginInner() error {
	_, err := c.stmtSavepoint.ExecContext(context.Background(), nil)
	return err
}

func (c *sharedConn) commitInner() error {
	_, err := c.stmtRelease.ExecContext(context.Background(), nil)
	return err
}

func (c *sharedConn) rollbackInner() error {
	_, err := c.stmtRollbackTo.ExecContext(context.Background(), nil)
	return err
}

// ---------------------------------------------------------------------------
// virtualConn
// ---------------------------------------------------------------------------

// stmtIface is the combined interface required of prepared statements.
type stmtIface interface {
	driver.Stmt
	driver.StmtExecContext
	driver.StmtQueryContext
}

// virtualConn is a lightweight connection handle returned by BatchConnector.Connect.
// All operations are serialised through the shared sharedConn via its token.
//
// Outside a transaction: each operation acquires the token, executes, releases it.
// Inside a transaction: BeginTx acquires the token and keeps it held through all
// statements; Commit/Rollback releases it, allowing the pending timer to fire.
type virtualConn struct {
	sc       *sharedConn
	txActive bool // true while this conn holds the token via a SAVEPOINT transaction
}

func newVirtualConn(sc *sharedConn) *virtualConn {
	return &virtualConn{sc: sc}
}

// --- driver.Conn ---

func (c *virtualConn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *virtualConn) Close() error { return nil }

func (c *virtualConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

// --- driver.ConnBeginTx ---

func (c *virtualConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if err := c.sc.lock(ctx); err != nil {
		return nil, err
	}

	if err := c.sc.beginInner(); err != nil {
		c.sc.unlock()
		return nil, err
	}
	// TODO: we might want to defer the markWork call until the first statement execution so that
	// we give the transaction some more time to bulk the changes.
	c.sc.markWork()
	c.txActive = true
	return &virtualTx{conn: c}, nil
}

// --- driver.ExecerContext ---

// ExecContext returns driver.ErrSkip when a transaction is active so that
// database/sql falls back to the Prepare+Stmt path.
func (c *virtualConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if c.txActive {
		return nil, driver.ErrSkip
	}
	if err := c.sc.lock(ctx); err != nil {
		return nil, err
	}
	c.sc.markWork()
	res, err := c.sc.conn.ExecContext(ctx, query, args)
	batch := c.sc.current
	c.sc.unlock()
	// No need to wait if the statement failed: there is nothing to commit.
	if err != nil {
		return nil, err
	}
	if err := batch.wait(); err != nil {
		return nil, err
	}
	return res, nil
}

// --- driver.QueryerContext ---

// QueryContext returns driver.ErrSkip when a transaction is active so that
// database/sql falls back to the Prepare+Stmt path.
func (c *virtualConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if c.txActive {
		return nil, driver.ErrSkip
	}
	if err := c.sc.lock(ctx); err != nil {
		return nil, err
	}
	rows, err := c.sc.conn.QueryContext(ctx, query, args)
	if err != nil {
		c.sc.unlock()
		return nil, err
	}
	return &virtualRows{Rows: rows, sc: c.sc}, nil
}

// --- driver.ConnPrepareContext ---

func (c *virtualConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	if !c.txActive {
		if err := c.sc.lock(ctx); err != nil {
			return nil, err
		}
		defer c.sc.unlock()
	}
	// Preparing a statement is metadata; don't mark it as work.
	stmt, err := c.sc.conn.PrepareContext(ctx, query)
	if err != nil {
		return nil, err
	}
	s, ok := stmt.(stmtIface)
	if !ok {
		err = fmt.Errorf("batchlite: driver statement does not implement StmtExecContext and StmtQueryContext")
		closeErr := stmt.Close()
		if closeErr != nil {
			return nil, errors.Join(err, closeErr)
		}
		return nil, err
	}
	return &virtualStmt{conn: c, stmt: s}, nil
}

// ---------------------------------------------------------------------------
// virtualTx
// ---------------------------------------------------------------------------

type virtualTx struct {
	conn *virtualConn
}

func (t *virtualTx) Commit() error {
	if err := t.conn.sc.commitInner(); err != nil {
		return err
	}
	batch := t.conn.sc.current
	t.conn.txActive = false
	t.conn.sc.unlock()
	return batch.wait()
}

func (t *virtualTx) Rollback() error {
	defer func() {
		t.conn.txActive = false
		t.conn.sc.unlock()
	}()
	if err := t.conn.sc.rollbackInner(); err != nil {
		return err
	}
	return t.conn.sc.commitInner()
}

// ---------------------------------------------------------------------------
// virtualStmt
// ---------------------------------------------------------------------------

type virtualStmt struct {
	conn *virtualConn
	stmt stmtIface
}

func (s *virtualStmt) Close() error {
	if !s.conn.txActive {
		if err := s.conn.sc.lock(context.Background()); err != nil {
			return err
		}
		defer s.conn.sc.unlock()
	}
	return s.stmt.Close()
}

func (s *virtualStmt) NumInput() int { return s.stmt.NumInput() }

func (s *virtualStmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.ExecContext(context.Background(), valuesToNamed(args))
}

func (s *virtualStmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.QueryContext(context.Background(), valuesToNamed(args))
}

func (s *virtualStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	if !s.conn.txActive {
		if err := s.conn.sc.lock(ctx); err != nil {
			return nil, err
		}
	}
	s.conn.sc.markWork()
	res, err := s.stmt.ExecContext(ctx, args)
	if !s.conn.txActive {
		batch := s.conn.sc.current
		s.conn.sc.unlock()
		// No need to wait if the statement failed: there is nothing to commit.
		if err != nil {
			return nil, err
		}
		if err := batch.wait(); err != nil {
			return nil, err
		}
	}
	return res, nil
}

func (s *virtualStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	if !s.conn.txActive {
		if err := s.conn.sc.lock(ctx); err != nil {
			return nil, err
		}
		s.conn.sc.markWork()
		rows, err := s.stmt.QueryContext(ctx, args)
		if err != nil {
			s.conn.sc.unlock()
			return nil, err
		}
		return &virtualRows{Rows: rows, sc: s.conn.sc}, nil
	}
	s.conn.sc.markWork()
	rows, err := s.stmt.QueryContext(ctx, args)
	if err != nil {
		return nil, err
	}
	return &virtualRows{Rows: rows, sc: nil}, nil
}

func valuesToNamed(vals []driver.Value) []driver.NamedValue {
	named := make([]driver.NamedValue, len(vals))
	for i, v := range vals {
		named[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return named
}

// virtualRows wraps a live driver.Rows cursor and holds the sharedConn lock
// until Close is called. This prevents any write (or commit) from racing with
// an open read cursor on the same connection.
//
// sc is nil when the query was issued inside a transaction (the tx itself owns
// the lock and will release it on Commit/Rollback).
type virtualRows struct {
	driver.Rows
	sc     *sharedConn // non-nil if this rows instance owns the lock
	closed bool
}

// Close releases the cursor and, if this rows instance owns the lock, unlocks
// the sharedConn. Safe to call multiple times.
func (r *virtualRows) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	err := r.Rows.Close()

	// If the query was issued outside a transaction, this rows holds the lock
	// and must release it. Moreover, in the case it *wasn't* part of the transaction
	// we might have read data from uncommitted work, so we need a way to tell
	// the user if the data they read was in the end valid or not. We do this by
	// waiting for the batch to complete and returning its error (if any) from Close.
	if r.sc == nil {
		return err
	}
	batch := r.sc.current
	r.sc.unlock()
	if err != nil {
		return err
	}
	if batch == nil {
		return nil
	}
	return batch.wait()
}
