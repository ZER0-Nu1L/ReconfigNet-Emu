package agent

import (
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ZER0-Nu1L/ReconfigNet-Emu/agent/go/internal/apierr"
	"github.com/ZER0-Nu1L/ReconfigNet-Emu/agent/go/internal/backend"
	"github.com/ZER0-Nu1L/ReconfigNet-Emu/agent/go/internal/model"
	"google.golang.org/grpc/codes"
)

func snapshotTestAgent(t *testing.T) *Agent {
	t.Helper()
	inventory, err := model.NewInventory([]model.Port{
		{Name: "port-1", Index: 1}, {Name: "port-2", Index: 2},
		{Name: "port-3", Index: 3}, {Name: "port-4", Index: 4},
	})
	if err != nil {
		t.Fatal(err)
	}
	connections, err := model.FromPermutation(inventory, []uint32{2, 1, 4, 3})
	if err != nil {
		t.Fatal(err)
	}
	a := &Agent{
		inventory: inventory, backend: &backend.Client{},
		capabilities: backend.Capabilities{
			Transports:         []string{"SEQUENTIAL"},
			WriteVerifications: []string{"SOFTWARE_READBACK"},
			ReadbackSources:    []string{"TEST"},
		},
		state: runtimeState{
			connections: connections, mode: "ocs", status: "ready",
			lastTiming: &Timing{Strategy: "FULL"},
		},
	}
	a.publishReadSnapshotLocked()
	return a
}

func TestPublishedReadsWhileAgentLockHeld(t *testing.T) {
	a := snapshotTestAgent(t)
	a.mu.Lock()
	defer a.mu.Unlock()
	for range 64 {
		start := time.Now()
		_, _, err := a.PermutationSnapshot()
		_ = a.Snapshot()
		_ = a.ControlState()
		if err != nil || time.Since(start) >= time.Millisecond {
			t.Fatalf("published reads blocked: %v", err)
		}
	}
}

func TestPublishedPermutationAndRuntimeStayConsistent(t *testing.T) {
	a := snapshotTestAgent(t)
	permutations := [][]uint32{{2, 1, 4, 3}, {3, 4, 1, 2}}
	sets := make([]model.ConnectionSet, len(permutations))
	for i, permutation := range permutations {
		var err error
		sets[i], err = model.FromPermutation(a.inventory, permutation)
		if err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		for revision := uint64(1); revision <= 500; revision++ {
			a.mu.Lock()
			a.state.connections = sets[revision%2]
			a.state.revision = revision
			a.unlockState()
		}
	})
	for range 4 {
		wg.Go(func() {
			var previous uint64
			for range 500 {
				permutation, snapshot, err := a.PermutationSnapshot()
				if err != nil || !slices.Equal(permutation, permutations[snapshot.Revision%2]) ||
					snapshot.Revision < previous || snapshot.ControlState.Revision != snapshot.Revision {
					t.Errorf("inconsistent publication: pi=%v snapshot=%+v err=%v", permutation, snapshot, err)
					return
				}
				previous = snapshot.Revision
				// Mutate every reference-bearing part returned to a caller. Other
				// readers and the writer must remain isolated under -race.
				permutation[0] = 0
				snapshot.Connections[0].Name = "caller-owned"
				snapshot.LastTiming.Strategy = "caller-owned"
				snapshot.BackendCapabilities.Transports[0] = "caller-owned"
				snapshot.BackendCapabilities.WriteVerifications[0] = "caller-owned"
				snapshot.BackendCapabilities.ReadbackSources[0] = "caller-owned"
			}
		})
	}
	wg.Wait()
	snapshot := a.Snapshot()
	if snapshot.Revision != 500 || snapshot.LastTiming.Strategy != "FULL" ||
		snapshot.BackendCapabilities.Transports[0] != "SEQUENTIAL" {
		t.Fatalf("published state was mutated: %+v", snapshot)
	}
}

func TestPublishedSnapshotLeaseExpiryAndPermutationErrors(t *testing.T) {
	a := snapshotTestAgent(t)
	a.mu.Lock()
	a.state.leaseToken = "synthetic-test-token"
	a.state.leaseClientID = "test"
	a.state.leaseEpoch = 1
	a.state.leaseExpires = time.Now().Add(50 * time.Millisecond)
	expires := a.state.leaseExpires
	a.unlockState()
	if !a.ControlState().Active {
		t.Fatal("unexpired published lease is inactive")
	}
	timer := time.NewTimer(time.Until(expires))
	<-timer.C
	if state := a.Snapshot().ControlState; state.Active || state.ClientID != "" || state.ExpiresUnixNS != 0 || state.LeaseEpoch != 1 {
		t.Fatalf("expired published lease = %+v", state)
	}
	if a.ControlState().Active {
		t.Fatal("ControlState reports an expired lease as active")
	}
	// Expiry reads must not mutate the underlying runtime state.
	if a.state.leaseToken == "" {
		t.Fatal("read path mutated lease state")
	}
	a.mu.Lock()
	a.state.mode = "debug"
	a.unlockState()
	if _, err := a.Permutation(); err == nil || apierr.As(err).Code != codes.FailedPrecondition {
		t.Fatalf("debug permutation error = %v", err)
	}
	if a.Snapshot().ActiveEntries != 12 {
		t.Fatal("incorrect debug active entry count")
	}
	sparse, err := model.NewConnectionSet(a.inventory, nil)
	if err != nil {
		t.Fatal(err)
	}
	a.mu.Lock()
	a.state.mode = "ocs"
	a.state.connections = sparse
	a.unlockState()
	_, err = a.Permutation()
	if err == nil || apierr.As(err).Code != codes.FailedPrecondition {
		t.Fatalf("sparse permutation error = %v", err)
	}
	apierr.As(err).Details["total_ports"] = 99
	_, err = a.Permutation()
	if apierr.As(err).Details["total_ports"] != 4 {
		t.Fatal("caller mutated published error details")
	}
}
