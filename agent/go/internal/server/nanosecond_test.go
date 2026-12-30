package server

import (
	"context"
	"encoding/binary"
	"maps"
	"net"
	"testing"
	"time"

	ocsv1 "github.com/ZER0-Nu1L/ReconfigNet-Emu/agent/go/gen/ocsv1"
	"github.com/ZER0-Nu1L/ReconfigNet-Emu/agent/go/internal/agent"
	"github.com/ZER0-Nu1L/ReconfigNet-Emu/agent/go/internal/backend"
	"github.com/ZER0-Nu1L/ReconfigNet-Emu/agent/go/internal/config"
	"github.com/ZER0-Nu1L/ReconfigNet-Emu/agent/go/internal/framed"
	"github.com/ZER0-Nu1L/ReconfigNet-Emu/agent/go/internal/model"
	"github.com/ZER0-Nu1L/ReconfigNet-Emu/agent/go/internal/timing"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

type gapDevice struct {
	backend.Device
	entries map[model.Pair]struct{}
}

func (d *gapDevice) Capabilities() backend.Capabilities {
	return backend.Capabilities{Transports: []string{"SEQUENTIAL", "NATIVE_BATCH"}}
}
func (d *gapDevice) DeviceState() backend.DeviceState {
	return backend.DeviceState{CacheStatus: "READY"}
}
func (d *gapDevice) Read(context.Context) (map[model.Pair]struct{}, error) {
	return maps.Clone(d.entries), nil
}
func (d *gapDevice) ApplyNS(ctx context.Context, previous, target map[model.Pair]struct{}, strategy, transport string, us, ns uint64) (backend.Timing, error) {
	gap, err := backend.ResolveGap(us, ns)
	if err != nil {
		return backend.Timing{}, err
	}
	elapsed, err := timing.Wait(ctx, time.Duration(gap))
	d.entries = maps.Clone(target)
	return backend.Timing{RequestedGapNS: gap, RequestedGapUS: gap / 1000, ActualGapNS: uint64(elapsed), ActualGapUS: uint64(elapsed) / 1000}, err
}

func newGapAgent(t *testing.T) *agent.Agent {
	t.Helper()
	inv, err := model.NewInventory([]model.Port{{Name: "port-1", Index: 1}, {Name: "port-2", Index: 2}, {Name: "port-3", Index: 3}, {Name: "port-4", Index: 4}})
	if err != nil {
		t.Fatal(err)
	}
	initial, err := model.FromPermutation(inv, []uint32{2, 1, 4, 3})
	if err != nil {
		t.Fatal(err)
	}
	a, err := agent.New(t.Context(), inv, initial, &gapDevice{entries: initial.Pairs()}, "test", "CACHED_ACK", time.Minute, time.Hour, "REQUIRE_MATCH")
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func TestNanosecondTransportRoundTrip(t *testing.T) {
	for _, transport := range []string{"grpc", "framed"} {
		t.Run(transport, func(t *testing.T) {
			a := newGapAgent(t)
			lease, err := a.AcquireControl("gap-test", 30)
			if err != nil {
				t.Fatal(err)
			}
			listener := bufconn.Listen(1 << 20)
			defer listener.Close()
			var call func(*ocsv1.ApplyBatchRequest) (*ocsv1.OperationReply, error)
			if transport == "grpc" {
				s := NewGRPC(a, config.CapabilityProfile{})
				defer s.Stop()
				go s.Serve(listener)
				conn, err := grpc.NewClient("passthrough:///in-memory", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
				if err != nil {
					t.Fatal(err)
				}
				defer conn.Close()
				client := ocsv1.NewOcsOperationsClient(conn)
				ctx := metadata.AppendToOutgoingContext(t.Context(), "x-ocs-control-lease", lease.LeaseToken)
				call = func(req *ocsv1.ApplyBatchRequest) (*ocsv1.OperationReply, error) { return client.ApplyBatch(ctx, req) }
			} else {
				go ServeFramed(t.Context(), listener, a)
				conn, err := listener.DialContext(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				defer conn.Close()
				call = func(req *ocsv1.ApplyBatchRequest) (*ocsv1.OperationReply, error) {
					payload, err := proto.Marshal(req)
					if err != nil {
						return nil, err
					}
					body, err := framed.Encode(framed.Call{ID: 1, Method: ocsv1.OcsOperations_ApplyBatch_FullMethodName, Lease: lease.LeaseToken, Payload: payload})
					if err != nil {
						return nil, err
					}
					conn.SetDeadline(time.Now().Add(time.Second))
					if err := framed.Write(conn, body); err != nil {
						return nil, err
					}
					response, err := framed.Read(conn)
					if err != nil {
						return nil, err
					}
					if len(response) < 16 {
						t.Fatal("short framed reply")
					}
					size := int(binary.BigEndian.Uint32(response[12:16]))
					reply := &ocsv1.OperationReply{}
					err = proto.Unmarshal(response[16+size:], reply)
					return reply, err
				}
			}
			revision := lease.Revision
			for i, guard := range []struct{ us, ns, want uint64 }{{9999999, 200, 200}, {2, 0, 2000}} {
				pi := []uint32{3, 4, 1, 2}
				if i == 1 {
					pi = []uint32{2, 1, 4, 3}
				}
				req := &ocsv1.ApplyBatchRequest{Intent: &ocsv1.ApplyBatchRequest_Permutation{Permutation: &ocsv1.Permutation{Pi: pi}}, HasExpectedRevision: true, ExpectedRevision: revision, DelayUs: guard.us, GuardDelayNs: guard.ns}
				reply, err := call(req)
				if err != nil {
					t.Fatal(err)
				}
				tt := reply.GetTiming()
				if reply.GetResult() != "updated" || tt.GetRequestedGapNs() != guard.want || tt.GetActualGapNs() < guard.want || tt.GetRequestedGapUs() != guard.want/1000 || tt.GetActualGapUs() != tt.GetActualGapNs()/1000 {
					t.Fatalf("round trip: %v", reply)
				}
				revision = reply.GetState().GetRevision()
			}
		})
	}
}
