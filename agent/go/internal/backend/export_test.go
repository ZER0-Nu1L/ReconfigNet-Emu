package backend

import "time"

// NewDirectForTest injects a PairDevice without binding a BFRT session.
func NewDirectForTest(client PairDevice) *Direct {
	return &Direct{client: client, timeout: time.Second, consistency: "CACHED_ACK", state: DeviceState{CacheStatus: "UNKNOWN", ReadbackSource: "BFRT_HARDWARE"}}
}
