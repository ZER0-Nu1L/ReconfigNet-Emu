package backend

import (
	"context"

	"github.com/reconfig-net-sim/ocs-go-agent/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// SiPhStub is the portable integration point for a silicon-photonics vendor
// SDK. It deliberately has no emulated state and reports Unimplemented until a
// driver is attached by a deployment-specific build.
type SiPhStub struct{ reason string }

type SiliconPhotonicStub = SiPhStub

func NewSiPhStub(_ context.Context, reason string) (*SiPhStub, error) {
	if reason == "" {
		reason = "no silicon-photonics vendor SDK driver is attached"
	}
	return &SiPhStub{reason: reason}, nil
}

func NewSiliconPhotonicStub(ctx context.Context, reason string) (*SiPhStub, error) {
	return NewSiPhStub(ctx, reason)
}
func (s *SiPhStub) Close() error { return nil }
func (*SiPhStub) Capabilities() Capabilities {
	return Capabilities{Backend: "siph_stub", Medium: "optical", Optical: true, Telemetry: true, Presets: true, Readback: false}
}
func (*SiPhStub) DeviceState() DeviceState {
	return DeviceState{CacheStatus: "UNKNOWN", ReadbackSource: "VENDOR_SDK"}
}
func (s *SiPhStub) unsupported() error { return status.Error(codes.Unimplemented, s.reason) }
func (s *SiPhStub) Read(context.Context) (map[model.Pair]struct{}, error) {
	return nil, s.unsupported()
}
func (s *SiPhStub) Apply(context.Context, map[model.Pair]struct{}, map[model.Pair]struct{}, string, string, uint64) (Timing, error) {
	return Timing{}, s.unsupported()
}
func (s *SiPhStub) Reconcile(context.Context, map[model.Pair]struct{}) (DeviceState, map[model.Pair]struct{}, error) {
	return s.DeviceState(), nil, s.unsupported()
}
func (s *SiPhStub) Recover(context.Context, map[model.Pair]struct{}, string, string, uint64) (Timing, error) {
	return Timing{}, s.unsupported()
}
func (s *SiPhStub) ReadOpticalTelemetry(context.Context) ([]OpticalPortTelemetry, error) {
	return nil, s.unsupported()
}
func (s *SiPhStub) SavePreset(context.Context, string) error { return s.unsupported() }
func (s *SiPhStub) RecallPreset(context.Context, string) (Timing, error) {
	return Timing{}, s.unsupported()
}
func (s *SiPhStub) ListPresets(context.Context) ([]string, error) { return nil, s.unsupported() }
