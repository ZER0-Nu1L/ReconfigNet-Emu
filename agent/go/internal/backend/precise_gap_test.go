package backend

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
)

func TestWaitPreciseGapZero(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := waitPreciseGap(ctx, 0); err != nil {
		t.Fatal(err)
	}
}

func TestWaitPreciseGap200(t *testing.T) {
	values := make([]time.Duration, 50)
	for i := range values {
		start := time.Now()
		if err := waitPreciseGap(t.Context(), 200); err != nil {
			t.Fatal(err)
		}
		values[i] = time.Since(start)
		if values[i] < 200*time.Microsecond {
			t.Fatalf("guard returned early: %v", values[i])
		}
	}
	slices.Sort(values)
	median := (values[24] + values[25]) / 2
	p95 := values[47]
	t.Logf("50 x 200us: min=%v median=%v p95=%v max=%v p95_overshoot=%v", values[0], median, p95, values[49], p95-200*time.Microsecond)
	if median < 200*time.Microsecond || median > 250*time.Microsecond {
		t.Errorf("median out of range: %v", median)
	}
	if p95-200*time.Microsecond > 50*time.Microsecond {
		t.Errorf("p95 overshoot exceeds 50us: %v", p95-200*time.Microsecond)
	}
}

func TestWaitPreciseGap5000(t *testing.T) {
	start := time.Now()
	if err := waitPreciseGap(t.Context(), 5000); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed < 5*time.Millisecond {
		t.Fatalf("guard returned early: %v", elapsed)
	}
}

func TestWaitPreciseGapCanceled(t *testing.T) {
	for _, gap := range []uint64{200, 5000} {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := waitPreciseGap(ctx, gap); !errors.Is(err, context.Canceled) {
			t.Fatalf("gap=%d: got %v", gap, err)
		}
	}
}

func TestWaitPreciseGapCancelDuringSleep(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	timer := time.AfterFunc(200*time.Microsecond, cancel)
	defer timer.Stop()
	start := time.Now()
	if err := waitPreciseGap(ctx, 5000000); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("cancellation took %v", elapsed)
	}
}

func TestWaitPreciseGapCancelDuringSpin(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	timer := time.AfterFunc(100*time.Microsecond, cancel)
	defer timer.Stop()
	// Repeat short spin guards until asynchronous cancellation is observed.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if err := waitPreciseGap(ctx, 2000); errors.Is(err, context.Canceled) {
			return
		} else if err != nil {
			t.Fatal(err)
		}
	}
	t.Fatal("spin guard failed to observe cancellation")
}
