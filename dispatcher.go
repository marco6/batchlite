package batchlite

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// workKind identifies what a workItem asks the dispatcher to do.
type workKind int

const (
	workExec        workKind = iota // execute a statement (write or read)
	workQuery                       // execute a query, return rows
	workBeginTx                     // issue SAVEPOINT
	workCommitTx                    // RELEASE SAVEPOINT
	workRollbackTx                  // ROLLBACK TO SAVEPOINT + RELEASE
	workStmtPrepare                 // prepare a statement on the real conn
	workStmtExec                    // execute a previously prepared stmt
	workStmtQuery                   // query via a previously prepared stmt
	workStmtClose                   // close a prepared stmt
	workRowsNext                    // advance a rows cursor by one row
	workRowsClose                   // close a rows cursor
)

// workItem is a single unit of work sent from a virtualConn to the dispatcher.
type workItem struct {
	kind   workKind
	query  string // SQL text for Exec/Query/Prepare
	savept string // savepoint name for BeginTx/CommitTx/RollbackTx
	args   []driver.NamedValue
	stmt   driver.Stmt    // set for workStmt* kinds
	rows   driver.Rows    // set for workRows* kinds
	dest   []driver.Value // set for workRowsNext (pre-allocated by caller)
	result chan<- workResult
}

// workResult carries the result of a workItem back to the caller.
type workResult struct {
	rows       driver.Rows
	result     driver.Result
	stmt       driver.Stmt
	generation uint64 // outer-transaction generation at time of execution
	err        error
}

// generationWaiter is closed by the dispatcher when a generation commits or rolls back.
type generationWaiter struct {
	done chan struct{}
	err  error // set before done is closed
}

// dispatcher owns the single real driver.Conn and serialises all work from
// all virtual connections.
type dispatcher struct {
	conn driver.Conn
	conf dispatcherConfig

	workCh   chan workItem
	stopCh   chan struct{}
	stopOnce sync.Once
	stopWg   sync.WaitGroup

	// activeSavepoints counts open SAVEPOINTs. The outer transaction must not be
	// committed while this is non-zero. Accessed only from the dispatcher goroutine.
	activeSavepoints int

	// current outer-transaction generation (monotonically increasing)
	genCounter atomic.Uint64

	mu         sync.Mutex
	genWaiters map[uint64]*generationWaiter
}

type dispatcherConfig struct {
	latencyEstimator     *latencyEstimator
	targetLatencyDropPct float64
}

func newDispatcher(conn driver.Conn, conf dispatcherConfig) *dispatcher {
	d := &dispatcher{
		conn:       conn,
		conf:       conf,
		workCh:     make(chan workItem, 256),
		stopCh:     make(chan struct{}),
		genWaiters: make(map[uint64]*generationWaiter),
	}
	return d
}

// start opens the initial outer transaction and launches the dispatcher goroutine.
func (d *dispatcher) start() error {
	if err := d.beginOuter(); err != nil {
		return fmt.Errorf("batchlite: open initial transaction: %w", err)
	}
	d.stopWg.Add(1)
	go d.run()
	return nil
}

// stop signals the dispatcher to finish and waits for it to exit.
// Safe to call multiple times.
func (d *dispatcher) stop() {
	d.stopOnce.Do(func() { close(d.stopCh) })
	d.stopWg.Wait()
}

// submit enqueues a workItem. Returns false if the dispatcher has been stopped.
func (d *dispatcher) submit(item workItem) bool {
	select {
	case d.workCh <- item:
		return true
	case <-d.stopCh:
		return false
	}
}

// currentGenWaiter returns the generationWaiter for the current generation,
// creating it if it doesn't exist yet. Must be called from the dispatcher goroutine.
func (d *dispatcher) currentGenWaiter() (uint64, *generationWaiter) {
	gen := d.genCounter.Load()
	d.mu.Lock()
	w, ok := d.genWaiters[gen]
	if !ok {
		w = &generationWaiter{done: make(chan struct{})}
		d.genWaiters[gen] = w
	}
	d.mu.Unlock()
	return gen, w
}

func (d *dispatcher) beginOuter() error {
	_, err := d.execOnConn(context.Background(), "BEGIN DEFERRED", nil)
	return err
}

// execOnConn runs a raw SQL statement on the real connection.
func (d *dispatcher) execOnConn(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if execer, ok := d.conn.(driver.ExecerContext); ok {
		return execer.ExecContext(ctx, query, args)
	}
	stmt, err := d.conn.Prepare(query)
	if err != nil {
		return nil, err
	}
	defer stmt.Close()
	if execer, ok := stmt.(driver.StmtExecContext); ok {
		return execer.ExecContext(ctx, args)
	}
	vals, _ := namedToValues(args)
	return stmt.Exec(vals) //nolint:staticcheck
}

// queryOnConn runs a raw SQL query on the real connection.
func (d *dispatcher) queryOnConn(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if queryer, ok := d.conn.(driver.QueryerContext); ok {
		return queryer.QueryContext(ctx, query, args)
	}
	stmt, err := d.conn.Prepare(query)
	if err != nil {
		return nil, err
	}
	defer stmt.Close()
	if queryer, ok := stmt.(driver.StmtQueryContext); ok {
		return queryer.QueryContext(ctx, args)
	}
	vals, _ := namedToValues(args)
	return stmt.Query(vals) //nolint:staticcheck
}

func (d *dispatcher) run() {
	defer d.stopWg.Done()

	for {
		// Block until the first work item arrives or a stop is requested.
		var first workItem
		select {
		case first = <-d.workCh:
		case <-d.stopCh:
			d.flushAndCommit()
			return
		}

		d.processItem(first)

		// Arm the batching window: wait for ewma * (drop% / 100) before committing.
		wait := time.Duration(float64(d.conf.latencyEstimator.Estimate()) * d.conf.targetLatencyDropPct / 100.0)
		if wait > 0 {
			timer := time.NewTimer(wait)
			d.drainUntilTimer(timer.C)
			timer.Stop()
		} else {
			// Drop target is 0: drain whatever is already queued right now, then commit.
			d.drainQueued()
		}

		d.commitAndReopen()
	}
}

// drainUntilTimer drains the work queue until the timer fires AND all open
// SAVEPOINTs have been settled (committed or rolled back).
func (d *dispatcher) drainUntilTimer(timer <-chan time.Time) {
	timerFired := false
	for {
		select {
		case item := <-d.workCh:
			d.processItem(item)
		case <-timer:
			timerFired = true
			timer = nil // prevent re-selecting this case
		}
		if timerFired && d.activeSavepoints == 0 {
			return
		}
	}
}

// drainQueued drains work until the queue is empty AND all open SAVEPOINTs
// have been settled. Blocks waiting for SAVEPOINT close if needed.
func (d *dispatcher) drainQueued() {
	for {
		select {
		case item := <-d.workCh:
			d.processItem(item)
		default:
			if d.activeSavepoints == 0 {
				return
			}
			// There are still open SAVEPOINTs but no work yet; block until more arrives.
			item := <-d.workCh
			d.processItem(item)
		}
	}
}

// flushAndCommit drains all remaining queued work and commits. Used on shutdown.
func (d *dispatcher) flushAndCommit() {
	d.drainQueued()
	d.commitAndReopen()
}

func (d *dispatcher) commitAndReopen() {
	gen := d.genCounter.Load()

	start := time.Now()
	_, commitErr := d.execOnConn(context.Background(), "COMMIT", nil)
	elapsed := time.Since(start)

	// All SAVEPOINTs are gone after a COMMIT or ROLLBACK.
	d.activeSavepoints = 0

	if commitErr == nil {
		d.conf.latencyEstimator.Record(elapsed)
	} else {
		// Roll back so the connection is clean for the next generation.
		_, _ = d.execOnConn(context.Background(), "ROLLBACK", nil)
	}

	// Notify all waiters for this generation.
	d.mu.Lock()
	w := d.genWaiters[gen]
	delete(d.genWaiters, gen)
	d.mu.Unlock()

	if w != nil {
		w.err = commitErr
		close(w.done)
	}

	d.genCounter.Add(1)
	_ = d.beginOuter() // best-effort; errors here are non-recoverable
}

func (d *dispatcher) processItem(item workItem) {
	gen, _ := d.currentGenWaiter()
	ctx := context.Background()

	switch item.kind {
	case workExec:
		res, err := d.execOnConn(ctx, item.query, item.args)
		item.result <- workResult{result: res, generation: gen, err: err}

	case workQuery:
		rows, err := d.queryOnConn(ctx, item.query, item.args)
		item.result <- workResult{rows: rows, generation: gen, err: err}

	case workBeginTx:
		_, err := d.execOnConn(ctx, "SAVEPOINT "+item.savept, nil)
		if err == nil {
			d.activeSavepoints++
		}
		item.result <- workResult{generation: gen, err: err}

	case workCommitTx:
		_, err := d.execOnConn(ctx, "RELEASE SAVEPOINT "+item.savept, nil)
		if err == nil {
			d.activeSavepoints--
		}
		item.result <- workResult{generation: gen, err: err}

	case workRollbackTx:
		_, err := d.execOnConn(ctx, "ROLLBACK TO SAVEPOINT "+item.savept, nil)
		if err == nil {
			_, err = d.execOnConn(ctx, "RELEASE SAVEPOINT "+item.savept, nil)
		}
		if err == nil {
			d.activeSavepoints--
		}
		item.result <- workResult{generation: gen, err: err}

	case workStmtPrepare:
		stmt, err := d.conn.Prepare(item.query)
		item.result <- workResult{stmt: stmt, generation: gen, err: err}

	case workStmtExec:
		res, err := d.stmtExec(ctx, item.stmt, item.args)
		item.result <- workResult{result: res, generation: gen, err: err}

	case workStmtQuery:
		rows, err := d.stmtQuery(ctx, item.stmt, item.args)
		item.result <- workResult{rows: rows, generation: gen, err: err}

	case workStmtClose:
		err := item.stmt.Close()
		item.result <- workResult{generation: gen, err: err}

	case workRowsNext:
		err := item.rows.Next(item.dest)
		item.result <- workResult{generation: gen, err: err}

	case workRowsClose:
		err := item.rows.Close()
		item.result <- workResult{generation: gen, err: err}
	}
}

func (d *dispatcher) stmtExec(ctx context.Context, stmt driver.Stmt, args []driver.NamedValue) (driver.Result, error) {
	if execer, ok := stmt.(driver.StmtExecContext); ok {
		return execer.ExecContext(ctx, args)
	}
	vals, _ := namedToValues(args)
	return stmt.Exec(vals) //nolint:staticcheck
}

func (d *dispatcher) stmtQuery(ctx context.Context, stmt driver.Stmt, args []driver.NamedValue) (driver.Rows, error) {
	if queryer, ok := stmt.(driver.StmtQueryContext); ok {
		return queryer.QueryContext(ctx, args)
	}
	vals, _ := namedToValues(args)
	return stmt.Query(vals) //nolint:staticcheck
}

// waitForGeneration blocks until the outer transaction for gen has completed,
// returning its commit error.
func (d *dispatcher) waitForGeneration(gen uint64) error {
	d.mu.Lock()
	w, ok := d.genWaiters[gen]
	d.mu.Unlock()
	if !ok {
		return nil // already committed
	}
	<-w.done
	return w.err
}

// ErrStopped is returned when work is submitted to a stopped dispatcher.
var ErrStopped = errors.New("batchlite: dispatcher stopped")

func namedToValues(named []driver.NamedValue) ([]driver.Value, error) {
	vals := make([]driver.Value, len(named))
	for i, nv := range named {
		vals[i] = nv.Value
	}
	return vals, nil
}
