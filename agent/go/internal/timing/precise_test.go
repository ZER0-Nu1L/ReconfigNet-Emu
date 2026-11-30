package timing

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"
)

func TestWaitDurations(t *testing.T) {
	for _, mode := range []Mode{ModeMonotonic, ModeTSC, "unknown"} {
		for _, delay := range []time.Duration{0, 200 * time.Nanosecond, 500 * time.Nanosecond, 200 * time.Microsecond, 5 * time.Millisecond} {
			t.Run(string(mode)+"/"+delay.String(), func(t *testing.T) {
				start := time.Now()
				elapsed, err := WaitWithMode(t.Context(), delay, mode)
				if err != nil || elapsed < delay || time.Since(start) < elapsed {
					t.Fatalf("elapsed=%v delay=%v err=%v", elapsed, delay, err)
				}
			})
		}
	}
}

func TestWaitCancellation(t *testing.T) {
	for _, mode := range []Mode{ModeMonotonic, ModeTSC} {
		t.Run(string(mode), func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if _, err := WaitWithMode(ctx, 0, mode); err != nil {
				t.Fatal(err)
			}
			for _, delay := range []time.Duration{200 * time.Nanosecond, 200 * time.Microsecond, 5 * time.Millisecond} {
				if _, err := WaitWithMode(ctx, delay, mode); !errors.Is(err, context.Canceled) {
					t.Fatalf("delay=%v: %v", delay, err)
				}
			}
			ctx, cancel = context.WithCancel(t.Context())
			defer cancel()
			timer := time.AfterFunc(time.Millisecond, cancel)
			defer timer.Stop()
			start := time.Now()
			elapsed, err := WaitWithMode(ctx, time.Second, mode)
			if !errors.Is(err, context.Canceled) || time.Since(start) > 500*time.Millisecond || elapsed >= time.Second {
				t.Fatalf("mid-sleep: elapsed=%v err=%v", elapsed, err)
			}
		})
	}
}

func TestCalibrationDrift(t *testing.T) {
	for _, sample := range [][]float64{nil, {1, 1}, {0, 1, 1}, {1e9, 1e9, 1.002e9}, {math.Inf(1), 1, 1}, {math.NaN(), 1, 1}} {
		if hz := calibratedFrequency(sample); hz != 0 {
			t.Fatalf("accepted %v: %d", sample, hz)
		}
	}
	if hz := calibratedFrequency([]float64{1e9, 1.0005e9, 1e9}); hz == 0 {
		t.Fatal("rejected stable counter")
	}
}

func TestTickCeiling(t *testing.T) {
	for _, tt := range []struct {
		delay    time.Duration
		hz, want uint64
	}{{200, 2_400_000_001, 481}, {500, 2_400_000_000, 1200}, {1, 1, 1}, {0, 1, 0}} {
		got, ok := ticksFor(tt.delay, tt.hz)
		if !ok || got != tt.want {
			t.Fatalf("%+v: %d %v", tt, got, ok)
		}
	}
	if _, ok := ticksFor(time.Duration(math.MaxInt64), math.MaxUint64); ok {
		t.Fatal("accepted overflow")
	}
}

func TestCounterFallbacks(t *testing.T) {
	for _, clock := range []tscClock{
		{},
		{hz: 1},
		{hz: 1e9, read: func() counterReading { return counterReading{ticks: 100} }},
		// Counter runs too fast: final monotonic check must still enforce floor.
		{hz: 1, read: func() counterReading { return counterReading{ticks: uint64(time.Now().UnixNano())} }},
		// Migration or counter regression also falls back to monotonic waiting.
		{hz: 1e9, read: func() func() counterReading {
			var n uint32
			return func() counterReading { n++; return counterReading{ticks: 100, cpu: n} }
		}()},
		{hz: 1e9, read: func() func() counterReading {
			n := uint64(100)
			return func() counterReading { n--; return counterReading{ticks: n} }
		}()},
	} {
		elapsed, err := waitWithClock(t.Context(), 200*time.Microsecond, clock)
		if err != nil || elapsed < 200*time.Microsecond {
			t.Fatalf("fallback: %v %v", elapsed, err)
		}
	}
	t.Logf("startup TSC calibration available: %v", Prepare(ModeTSC))
}

func TestTSCCancellationDuringSpin(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	reads := 0
	clock := tscClock{hz: 1e12, read: func() counterReading {
		reads++
		if reads == 2 {
			cancel()
		}
		return counterReading{ticks: uint64(reads)}
	}}
	_, err := waitWithClock(ctx, 2*time.Millisecond, clock)
	if !errors.Is(err, context.Canceled) || reads != 257 {
		t.Fatalf("poll cancellation: reads=%d err=%v", reads, err)
	}
}
