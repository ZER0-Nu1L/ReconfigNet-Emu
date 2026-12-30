package agent

import (
	"slices"
	"time"

	"github.com/ZER0-Nu1L/ReconfigNet-Emu/agent/go/internal/apierr"
	"google.golang.org/grpc/codes"
)

// readSnapshot is immutable after publication. It describes the last published
// logical state, not a fresh device read. While programming is in progress it
// retains the previous permutation/revision with status "updating".
type readSnapshot struct {
	runtime          Snapshot
	permutation      []uint32
	permutationError string
}

// publishReadSnapshotLocked runs under mu's write lock (or during construction).
// Keeping publication inside that lock prevents an older revision from replacing
// a newer one. The commit gate and all write preconditions remain unchanged.
func (a *Agent) publishReadSnapshotLocked() {
	view := &readSnapshot{runtime: a.snapshotLocked()}
	if view.runtime.Mode == "ocs" {
		var err error
		view.permutation, err = a.state.connections.Permutation()
		if err != nil {
			view.permutationError = err.Error()
		}
	}
	a.read.Store(view)
}

// PermutationSnapshot reads both parts from one publication, so the RPC cannot
// pair a permutation with the revision or mode of a different commit.
func (a *Agent) PermutationSnapshot() ([]uint32, Snapshot, error) {
	view := a.read.Load()
	permutation, err := view.permutationCopy(a.inventory.Len())
	if err != nil {
		return nil, Snapshot{}, err
	}
	return permutation, cloneSnapshot(view.runtime), nil
}

func (view *readSnapshot) permutationCopy(totalPorts int) ([]uint32, error) {
	if view.runtime.Mode != "ocs" {
		return nil, apierr.New(codes.FailedPrecondition,
			"permutation is unavailable while debug mode is active", nil)
	}
	if view.permutationError != "" {
		// Errors and their detail maps belong to the caller, too.
		return nil, apierr.New(codes.FailedPrecondition, view.permutationError, map[string]any{
			"connected_ports": len(view.runtime.Connections) * 2,
			"total_ports":     totalPorts,
		})
	}
	return slices.Clone(view.permutation), nil
}

func cloneSnapshot(snapshot Snapshot) Snapshot {
	snapshot.Connections = slices.Clone(snapshot.Connections)
	if snapshot.LastTiming != nil {
		copy := *snapshot.LastTiming
		snapshot.LastTiming = &copy
	}
	snapshot.BackendCapabilities.Transports = slices.Clone(snapshot.BackendCapabilities.Transports)
	snapshot.BackendCapabilities.WriteVerifications = slices.Clone(snapshot.BackendCapabilities.WriteVerifications)
	snapshot.BackendCapabilities.ReadbackSources = slices.Clone(snapshot.BackendCapabilities.ReadbackSources)
	snapshot.ControlState = unexpiredControlState(snapshot.ControlState)
	return snapshot
}

func unexpiredControlState(state ControlState) ControlState {
	if state.Active && uint64(time.Now().UnixNano()) >= state.ExpiresUnixNS {
		state.Active = false
		state.ClientID = ""
		state.ExpiresUnixNS = 0
	}
	return state
}
