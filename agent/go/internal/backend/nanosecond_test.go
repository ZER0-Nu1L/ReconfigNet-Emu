package backend

import (
	"context"
	backendv1 "github.com/ZER0-Nu1L/ReconfigNet-Emu/agent/go/gen/backendv1"
	"google.golang.org/grpc"
	"math"
	"testing"
	"time"
)

func TestResolveGap(t *testing.T) {
	for _, tt := range []struct {
		us, ns, want uint64
		invalid      bool
	}{
		{0, 200, 200, false}, {math.MaxUint64, 500, 500, false},
		{200, 0, 200000, false}, {1000000, 0, MaxGuardNS, false},
		{0, MaxGuardNS, MaxGuardNS, false}, {0, MaxGuardNS + 1, 0, true},
		{1000001, 0, 0, true}, {math.MaxUint64, 0, 0, true},
	} {
		got, err := ResolveGap(tt.us, tt.ns)
		if (err != nil) != tt.invalid || got != tt.want {
			t.Fatalf("%+v: %d %v", tt, got, err)
		}
	}
}

func TestDirectNanosecondGap(t *testing.T) {
	for _, consistency := range []string{"CACHED_ACK", "CACHED_SYNC", "STRICT_DEVICE"} {
		for _, transport := range []string{"SEQUENTIAL", "NATIVE_BATCH"} {
			f := &pairFake{pairs: oldPairs()}
			d := directForTest(f, consistency)
			tt, err := d.ApplyNS(t.Context(), oldPairs(), newPairs(), "DELTA", transport, math.MaxUint64, 200)
			if err != nil {
				t.Fatal(err)
			}
			if tt.RequestedGapNS != 200 || tt.RequestedGapUS != 0 || tt.ActualGapNS < 200 {
				t.Fatal(tt)
			}
			for _, pair := range [][2]uint64{{tt.ActualGapUS, tt.ActualGapNS}, {tt.DeleteCommitUS, tt.DeleteCommitNS}, {tt.InstallCommitUS, tt.InstallCommitNS}, {tt.ProgrammingTotalUS, tt.ProgrammingTotalNS}} {
				if pair[0] != pair[1]/1000 {
					t.Fatal("floor mismatch", pair)
				}
			}
			if tt.ProgrammingTotalNS < tt.ActualGapNS+tt.DeleteCommitNS+tt.InstallCommitNS {
				t.Fatal("total omits phases", tt)
			}
			if f.writes < 2 {
				t.Fatal("positive ns guard collapsed into single write")
			}
		}
	}
}

func TestDirectLegacyGap(t *testing.T) {
	f := &pairFake{pairs: oldPairs()}
	d := directForTest(f, "CACHED_ACK")
	tt, err := d.Apply(t.Context(), oldPairs(), newPairs(), "FULL", "NATIVE_BATCH", 200)
	if err != nil || tt.RequestedGapUS != 200 || tt.RequestedGapNS != 200000 || tt.ActualGapUS < 200 {
		t.Fatal(tt, err)
	}
}

func TestDirectInvalidGapDoesNotWrite(t *testing.T) {
	f := &pairFake{pairs: oldPairs()}
	d := directForTest(f, "CACHED_ACK")
	if _, err := d.ApplyNS(t.Context(), oldPairs(), newPairs(), "FULL", "NATIVE_BATCH", 0, MaxGuardNS+1); err == nil || f.writes != 0 {
		t.Fatal("invalid guard accepted", err)
	}
}

// fakeGapWorker models both old workers (unknown additive fields) and new ones.
type fakeGapWorker struct {
	backendv1.DeviceBackendClient
	request *backendv1.ApplyTransitionRequest
	precise bool
}

func (w *fakeGapWorker) ApplyTransition(_ context.Context, req *backendv1.ApplyTransitionRequest, _ ...grpc.CallOption) (*backendv1.ApplyTransitionResponse, error) {
	w.request = req
	tt := &backendv1.OperationTiming{RequestedGapUs: req.DelayUs, ActualGapUs: req.DelayUs, DeleteCommitUs: 2, InstallCommitUs: 3, ProgrammingTotalUs: 6}
	if w.precise {
		tt = &backendv1.OperationTiming{RequestedGapNs: 200, ActualGapNs: 500, DeleteCommitNs: 100, InstallCommitNs: 200, ProgrammingTotalNs: 800}
	}
	return &backendv1.ApplyTransitionResponse{Success: true, CacheStatus: "READY", Timing: tt}, nil
}

func TestClientNanosecondAndLegacyWorker(t *testing.T) {
	for _, precise := range []bool{false, true} {
		w := &fakeGapWorker{precise: precise}
		c := &Client{client: w, timeout: time.Second}
		tt, err := c.ApplyNS(t.Context(), oldPairs(), newPairs(), "DELTA", "NATIVE_BATCH", math.MaxUint64, 200)
		if err != nil {
			t.Fatal(err)
		}
		if w.request.GuardDelayNs != 200 || w.request.DelayUs != 1 || tt.RequestedGapNS != 200 || tt.RequestedGapUS != 0 {
			t.Fatal(w.request, tt)
		}
		want := uint64(1000)
		if precise {
			want = 500
		}
		if tt.ActualGapNS != want || tt.ActualGapUS != want/1000 {
			t.Fatal(tt)
		}
	}
	w := &fakeGapWorker{}
	c := &Client{client: w, timeout: time.Second}
	tt, err := c.Apply(t.Context(), oldPairs(), newPairs(), "FULL", "SEQUENTIAL", 200)
	if err != nil || w.request.DelayUs != 200 || w.request.GuardDelayNs != 0 || tt.ActualGapUS != 200 {
		t.Fatal(w.request, tt, err)
	}
}
