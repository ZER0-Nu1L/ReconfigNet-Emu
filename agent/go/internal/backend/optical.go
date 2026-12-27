package backend

import "context"

// OpticalPortTelemetry is a vendor-neutral snapshot of one optical port.
type OpticalPortTelemetry struct {
	Port             string  `json:"port"`
	LogicalPort      int     `json:"logical_port"`
	InputPowerDBm    float64 `json:"input_power_dbm"`
	OutputPowerDBm   float64 `json:"output_power_dbm"`
	InsertionLossDB  float64 `json:"insertion_loss_db"`
	Alarm            string  `json:"alarm"`
	OperationalState string  `json:"operational_state"`
}

type OpticalTelemetryProvider interface {
	ReadOpticalTelemetry(context.Context) ([]OpticalPortTelemetry, error)
}

type PresetRecaller interface {
	SavePreset(context.Context, string) error
	RecallPreset(context.Context, string) (Timing, error)
	ListPresets(context.Context) ([]string, error)
}
