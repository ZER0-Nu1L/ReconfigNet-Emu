package backend_test

import (
	"context"
	"net"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	ocsv1 "github.com/ZER0-Nu1L/ReconfigNet-Emu/agent/go/gen/ocsv1"
	"github.com/ZER0-Nu1L/ReconfigNet-Emu/agent/go/internal/agent"
	"github.com/ZER0-Nu1L/ReconfigNet-Emu/agent/go/internal/backend"
	"github.com/ZER0-Nu1L/ReconfigNet-Emu/agent/go/internal/config"
	"github.com/ZER0-Nu1L/ReconfigNet-Emu/agent/go/internal/model"
	"github.com/ZER0-Nu1L/ReconfigNet-Emu/agent/go/internal/server"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

type handlerTiming struct {
	method  string
	elapsed time.Duration
}

type slowPairs struct {
	delay   atomic.Bool
	reads   atomic.Int64
	entered chan struct{}
}

func (f *slowPairs) ReadPairs(ctx context.Context) ([][2]int, error) {
	f.reads.Add(1)
	if f.delay.Load() {
		f.entered <- struct{}{}
		select {
		case <-time.After(350 * time.Millisecond):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return [][2]int{{1, 2}, {2, 1}, {3, 4}, {4, 3}}, nil
}
func (*slowPairs) WriteAtomic(context.Context, [][2]int, [][2]int) error { return nil }
func (*slowPairs) Close() error                                          { return nil }

func setup(t *testing.T, interval time.Duration) (*slowPairs, *backend.Direct, *agent.Agent, ocsv1.OcsOperationsClient, chan handlerTiming) {
	t.Helper()
	f := &slowPairs{entered: make(chan struct{}, 8)}
	d := backend.NewDirectForTest(f)
	inv, err := model.NewInventory([]model.Port{{Name: "port-1", Index: 1}, {Name: "port-2", Index: 2}, {Name: "port-3", Index: 3}, {Name: "port-4", Index: 4}})
	if err != nil {
		t.Fatal(err)
	}
	initial, err := model.FromPermutation(inv, []uint32{2, 1, 4, 3})
	if err != nil {
		t.Fatal(err)
	}
	a, err := agent.New(t.Context(), inv, initial, d, "test", "CACHED_ACK", time.Second, interval, "REQUIRE_MATCH")
	if err != nil {
		t.Fatal(err)
	}
	listener := bufconn.Listen(1 << 20)
	timings := make(chan handlerTiming, 128)
	srv := server.NewGRPC(a, config.CapabilityProfile{}, grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		response, err := handler(ctx, req)
		timings <- handlerTiming{info.FullMethod, time.Since(start)}
		return response, err
	}))
	go func() { _ = srv.Serve(listener) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///test", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return f, d, a, ocsv1.NewOcsOperationsClient(conn), timings
}

func TestDirectReconcileDoesNotBlockStateOrRPCs(t *testing.T) {
	f, d, a, client, timings := setup(t, time.Hour)
	// Warm the in-memory channel before timing the RPC handlers.
	for range 4 {
		if _, err := client.GetPermutation(t.Context(), &ocsv1.Empty{}); err != nil {
			t.Fatal(err)
		}
		_, _ = client.GetControlState(t.Context(), &ocsv1.Empty{})
	}
	for len(timings) > 0 {
		<-timings
	}
	f.delay.Store(true)
	done := make(chan error, 1)
	started := time.Now()
	go func() { _, err := a.ReconcileDeviceState(t.Context()); done <- err }()
	<-f.entered
	maxima := map[string]time.Duration{}
	checks := map[string]func(){
		"DeviceState": func() {
			if d.DeviceState().CacheStatus != "READY" {
				t.Fatal("lost published state")
			}
		},
		"Snapshot": func() {
			if a.Snapshot().Status != "ready" {
				t.Fatal("lost runtime state")
			}
		},
		"GetPermutation": func() {
			r, err := client.GetPermutation(t.Context(), &ocsv1.Empty{})
			if err != nil || !slices.Equal(r.GetPermutation().GetPi(), []uint32{2, 1, 4, 3}) {
				t.Fatalf("permutation: %v %v", r, err)
			}
		},
		"GetControlState": func() {
			r, err := client.GetControlState(t.Context(), &ocsv1.Empty{})
			if err != nil || r.Active {
				t.Fatalf("control: %v %v", r, err)
			}
		},
	}
	for range 16 {
		for name, check := range checks {
			select {
			case <-done:
				t.Fatal("reconcile completed before read checks")
			default:
			}
			start := time.Now()
			check()
			elapsed := time.Since(start)
			if name == "GetPermutation" || name == "GetControlState" {
				// Measure actual handler duration, excluding race-instrumented gRPC
				// codec/scheduler overhead. Field sampling separately measures wire RTT.
				timing := <-timings
				elapsed = timing.elapsed
			}
			maxima[name] = max(maxima[name], elapsed)
			if elapsed >= time.Millisecond {
				t.Fatalf("%s took %s, want <1ms", name, elapsed)
			}
		}
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if time.Since(started) < 350*time.Millisecond {
		t.Fatal("missing simulated BFRT delay")
	}
	if d.DeviceState().LastReconcileUnixNS == 0 || a.Snapshot().DeviceState.LastReconcileUnixNS == 0 {
		t.Fatal("reconcile state not published")
	}
	t.Logf("350ms Direct.Reconcile; max read latencies: %v", maxima)
}

func TestReconcileLoopDefersForLeaseAndResumesAfterReleaseOrExpiry(t *testing.T) {
	for _, expiry := range []bool{false, true} {
		t.Run(map[bool]string{false: "release", true: "expiry"}[expiry], func(t *testing.T) {
			f, _, a, _, _ := setup(t, 10*time.Millisecond)
			lease, err := a.AcquireControl("test", 0)
			if err != nil {
				t.Fatal(err)
			}
			baseline := f.reads.Load()
			select {
			case <-time.After(80 * time.Millisecond):
			case <-t.Context().Done():
				t.Fatal("cancelled")
			}
			if f.reads.Load() != baseline {
				t.Fatal("hardware reconcile ran during lease")
			}
			if !expiry {
				if _, err := a.ReleaseControl(lease.LeaseToken); err != nil {
					t.Fatal(err)
				}
			}
			deadline := time.Now().Add(2 * time.Second)
			for f.reads.Load() == baseline && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if f.reads.Load() == baseline {
				t.Fatal("idle reconcile did not resume")
			}
			if a.ControlState().Active {
				t.Fatal("lease remained active")
			}
		})
	}
}

func TestLeaseGrantWaitsForAlreadyAdmittedReconcile(t *testing.T) {
	f, _, a, _, _ := setup(t, time.Hour)
	f.delay.Store(true)
	reconciled := make(chan error, 1)
	go func() { _, err := a.ReconcileDeviceState(t.Context()); reconciled <- err }()
	<-f.entered
	acquired := make(chan agent.ControlLease, 1)
	go func() {
		lease, err := a.AcquireControl("test", 0)
		if err != nil {
			t.Error(err)
		}
		acquired <- lease
	}()
	select {
	case <-acquired:
		t.Fatal("lease granted during hardware reconcile")
	case <-time.After(30 * time.Millisecond):
	}
	if err := <-reconciled; err != nil {
		t.Fatal(err)
	}
	lease := <-acquired
	if _, err := a.ReleaseControl(lease.LeaseToken); err != nil {
		t.Fatal(err)
	}
}
