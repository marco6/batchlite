package batchlite

import (
	"sync/atomic"
	"time"
)

// latencyEstimator tracks a rolling estimate of commit latency.
// All methods are safe for concurrent use.
type latencyEstimator struct {
	// nanoseconds stored as int64 for atomic access
	valueNs atomic.Int64
	alpha   float64
}

type latencyEstimatorConfig struct {
	Alpha   float64       // Smoothing factor for the estimator (0 <= alpha <= 1; 0 leaves the estimate unchanged)
	Initial time.Duration // Initial latency estimate
}

func newLatencyEstimator(conf latencyEstimatorConfig) *latencyEstimator {
	e := &latencyEstimator{alpha: conf.Alpha}
	e.valueNs.Store(conf.Initial.Nanoseconds())
	return e
}

// Record updates the estimate with a new observed latency sample.
func (e *latencyEstimator) Record(d time.Duration) {
	sample := float64(d.Nanoseconds())
	for {
		old := e.valueNs.Load()
		updated := int64(e.alpha*sample + (1-e.alpha)*float64(old))
		if e.valueNs.CompareAndSwap(old, updated) {
			return
		}
	}
}

// Estimate returns the current latency estimate.
func (e *latencyEstimator) Estimate() time.Duration {
	return time.Duration(e.valueNs.Load())
}
