// Package timing implements cancellable minimum-duration software guards.
// These guards do not provide a scheduler latency or hardware timing guarantee.
package timing

import (
	"context"
	"math/bits"
	"sync"
	"time"
)

type Mode string

const (
	ModeMonotonic Mode = "monotonic"
	ModeTSC       Mode = "tsc"
)

// Wait waits at least delay using Go's monotonic clock and returns elapsed time.
// A nonpositive delay is a no-op, including with an already canceled context.
func Wait(ctx context.Context, delay time.Duration) (time.Duration, error) {
	start := time.Now()
	return waitMonotonic(ctx, start, delay)
}

func sleepGuard(ctx context.Context, start time.Time, delay time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if delay > 2*time.Millisecond {
		remaining := delay - time.Since(start) - 1500*time.Microsecond
		if remaining > 0 {
			timer := time.NewTimer(remaining)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
	return ctx.Err()
}

func waitMonotonic(ctx context.Context, start time.Time, delay time.Duration) (time.Duration, error) {
	if delay <= 0 {
		return time.Since(start), nil
	}
	if err := sleepGuard(ctx, start, delay); err != nil {
		return time.Since(start), err
	}
	for polls := uint64(0); ; polls++ {
		elapsed := time.Since(start)
		if elapsed >= delay {
			return elapsed, nil
		}
		if polls&63 == 63 {
			if err := ctx.Err(); err != nil {
				return time.Since(start), err
			}
		}
	}
}

// ticksFor rounds up, so integer conversion never shortens a guard.
func ticksFor(delay time.Duration, hz uint64) (uint64, bool) {
	if delay <= 0 {
		return 0, true
	}
	hi, lo := bits.Mul64(uint64(delay), hz)
	if hi >= uint64(time.Second) {
		return 0, false
	}
	q, r := bits.Div64(hi, lo, uint64(time.Second))
	if r != 0 {
		if q == ^uint64(0) {
			return 0, false
		}
		q++
	}
	return q, true
}

type counterReading struct {
	ticks uint64
	cpu   uint32
}
type tscClock struct {
	hz   uint64
	read func() counterReading
}

var startupClock = sync.OnceValue(platformClock)

// Prepare performs the opt-in startup calibration. False means WaitWithMode
// will use the portable monotonic implementation instead.
func Prepare(mode Mode) bool { return mode == ModeTSC && startupClock().hz != 0 }

// WaitWithMode selects the calibrated TSC path when available. Unknown modes
// and unsupported platforms use Wait. The zero mode is also monotonic.
func WaitWithMode(ctx context.Context, delay time.Duration, mode Mode) (time.Duration, error) {
	if mode != ModeTSC || delay <= 0 {
		return Wait(ctx, delay)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return waitWithClock(ctx, delay, startupClock())
}

func waitWithClock(ctx context.Context, delay time.Duration, clock tscClock) (time.Duration, error) {
	if clock.hz == 0 || clock.read == nil {
		return Wait(ctx, delay)
	}
	start := time.Now()
	if err := sleepGuard(ctx, start, delay); err != nil {
		return time.Since(start), err
	}
	remaining := delay - time.Since(start)
	target, ok := ticksFor(remaining, clock.hz)
	if !ok {
		return waitMonotonic(ctx, start, delay)
	}
	first := clock.read()
	for polls := uint64(0); ; polls++ {
		now := clock.read()
		if now.cpu != first.cpu || now.ticks < first.ticks {
			break
		}
		if now.ticks-first.ticks >= target {
			break
		}
		if polls&255 == 255 {
			if time.Since(start) >= delay {
				break
			}
			if err := ctx.Err(); err != nil {
				return time.Since(start), err
			}
		}
	}
	// Calibration and VM/core behavior can change. Enforce the requested floor
	// against Go's monotonic clock even after a successful counter wait.
	return waitMonotonic(ctx, start, delay)
}

func calibratedFrequency(samples []float64) uint64 {
	if len(samples) < 3 {
		return 0
	}
	low, high := samples[0], samples[0]
	for _, hz := range samples {
		if !(hz > 0 && hz <= 1e12) {
			return 0
		}
		low, high = min(low, hz), max(high, hz)
	}
	if (high-low)/low >= 0.001 {
		return 0
	}
	return uint64(high) + 1
}
