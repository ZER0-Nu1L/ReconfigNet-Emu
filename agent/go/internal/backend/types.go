package backend

import "fmt"

type Capabilities struct {
	Backend            string   `json:"backend"`
	Readback           bool     `json:"readback"`
	NativeBatch        bool     `json:"native_batch"`
	DataplaneAtomic    bool     `json:"dataplane_atomic"`
	Transports         []string `json:"transports"`
	WriteVerifications []string `json:"write_verifications"`
	ReadbackSources    []string `json:"readback_sources"`
	Medium             string   `json:"medium,omitempty"`
	Optical            bool     `json:"optical,omitzero"`
	Telemetry          bool     `json:"telemetry,omitzero"`
	Presets            bool     `json:"presets,omitzero"`
}

type Timing struct {
	RequestedGapNS         uint64
	ActualGapNS            uint64
	DeleteCommitNS         uint64
	InstallCommitNS        uint64
	ProgrammingTotalNS     uint64
	Strategy               string
	Transport              string
	PlanningUS             uint64
	DeleteCommitUS         uint64
	RequestedGapUS         uint64
	ActualGapUS            uint64
	InstallCommitUS        uint64
	ReadbackUS             uint64
	RollbackUS             uint64
	ProgrammingTotalUS     uint64
	DeleteEntries          uint32
	InsertEntries          uint32
	UnchangedEntries       uint32
	ActiveEntries          uint32
	DeviceWriteRequests    uint32
	AutofocusRetries       uint32 `json:",omitzero"`
	DeviceWorkerRPCUS      uint64
	DeviceWorkerTotalUS    uint64
	PreconditionReadbackUS uint64
	CachePreconditionUS    uint64
	SouthboundQueueWaitUS  uint64
	WriteVerification      string
	ReadbackSource         string
}

type DeviceState struct {
	Generation          uint64 `json:"generation"`
	CacheStatus         string `json:"cache_status"`
	LastVerifiedUnixNS  uint64 `json:"last_verified_unix_ns"`
	LastReconcileUnixNS uint64 `json:"last_reconcile_unix_ns"`
	DriftCount          uint64 `json:"drift_count"`
	WriteVerification   string `json:"write_verification"`
	ReadbackSource      string `json:"readback_source"`
	LastWriteAckUnixNS  uint64 `json:"last_write_ack_unix_ns"`
}

type TransitionError struct {
	Message       string
	RollbackError string
	Restored      bool
	Code          string
	Timing        Timing
}

func (e *TransitionError) Error() string {
	if e.RollbackError != "" {
		return fmt.Sprintf("%s; %s", e.Message, e.RollbackError)
	}
	return e.Message
}
