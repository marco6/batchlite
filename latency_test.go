package batchlite

import (
	"math"
	"testing"
	"time"
)

func TestLatencyEstimator_InitialValue(t *testing.T) {
	e := newLatencyEstimator(latencyEstimatorConfig{
		Alpha:   0.1,
		Initial: 5 * time.Millisecond,
	})
	if e.Estimate() != 5*time.Millisecond {
		t.Fatalf("expected initial estimate 5ms, got %v", e.Estimate())
	}
}

func TestLatencyEstimator_ConvergesUp(t *testing.T) {
	e := newLatencyEstimator(latencyEstimatorConfig{
		Alpha:   0.5,
		Initial: time.Millisecond,
	})
	for i := 0; i < 100; i++ {
		e.Record(10 * time.Millisecond)
	}
	// After many samples at 10ms with alpha=0.5, estimate should be very close to 10ms.
	got := e.Estimate()
	if math.Abs(float64(got-10*time.Millisecond)) > float64(10*time.Microsecond) {
		t.Fatalf("expected ~10ms after convergence, got %v", got)
	}
}

func TestLatencyEstimator_ConvergesDown(t *testing.T) {
	e := newLatencyEstimator(latencyEstimatorConfig{
		Alpha:   0.5,
		Initial: 10 * time.Millisecond,
	})
	for i := 0; i < 100; i++ {
		e.Record(time.Millisecond)
	}
	got := e.Estimate()
	if math.Abs(float64(got-time.Millisecond)) > float64(10*time.Microsecond) {
		t.Fatalf("expected ~1ms after convergence, got %v", got)
	}
}

func TestLatencyEstimator_AlphaZero(t *testing.T) {
	// alpha=0: estimate never changes
	e := newLatencyEstimator(latencyEstimatorConfig{
		Alpha:   0,
		Initial: 3 * time.Millisecond,
	})
	e.Record(100 * time.Millisecond)
	if e.Estimate() != 3*time.Millisecond {
		t.Fatalf("alpha=0 should never update estimate, got %v", e.Estimate())
	}
}

func TestLatencyEstimator_AlphaOne(t *testing.T) {
	// alpha=1: estimate always equals latest sample
	e := newLatencyEstimator(latencyEstimatorConfig{
		Alpha:   1,
		Initial: 3 * time.Millisecond,
	})
	e.Record(7 * time.Millisecond)
	if e.Estimate() != 7*time.Millisecond {
		t.Fatalf("alpha=1 should track latest sample exactly, got %v", e.Estimate())
	}
}

func TestLatencyEstimator_ConcurrentSafe(t *testing.T) {
	e := newLatencyEstimator(latencyEstimatorConfig{
		Alpha:   0.1,
		Initial: time.Millisecond,
	})
	done := make(chan struct{})
	for i := 0; i < 8; i++ {
		go func() {
			for j := 0; j < 1000; j++ {
				e.Record(time.Duration(j) * time.Microsecond)
				_ = e.Estimate()
			}
			done <- struct{}{}
		}()
	}
	for i := 0; i < 8; i++ {
		<-done
	}
	// If we get here without a race, the test passes.
}
