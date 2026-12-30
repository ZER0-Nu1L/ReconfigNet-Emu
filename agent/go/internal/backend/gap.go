package backend

import (
	"context"
	"fmt"

	"github.com/ZER0-Nu1L/ReconfigNet-Emu/agent/go/internal/model"
)

const MaxGuardNS uint64 = 1_000_000_000

// ResolveGap validates before multiplying, including when delayUS would overflow.
// A positive nanosecond override takes precedence over the legacy value.
func ResolveGap(delayUS, guardNS uint64) (uint64, error) {
	if guardNS > 0 {
		if guardNS > MaxGuardNS {
			return 0, fmt.Errorf("guard_delay_ns must be at most %d", MaxGuardNS)
		}
		return guardNS, nil
	}
	if delayUS > MaxGuardNS/1000 {
		return 0, fmt.Errorf("delay_us must be at most %d", MaxGuardNS/1000)
	}
	return delayUS * 1000, nil
}

// NanosecondDevice is additive: existing Device implementations remain valid.
type NanosecondDevice interface {
	ApplyNS(context.Context, map[model.Pair]struct{}, map[model.Pair]struct{}, string, string, uint64, uint64) (Timing, error)
}

func ApplyWithGap(ctx context.Context, device Device, previous, target map[model.Pair]struct{}, strategy, transport string, delayUS, guardNS uint64) (Timing, error) {
	gap, err := ResolveGap(delayUS, guardNS)
	if err != nil {
		return Timing{}, err
	}
	if precise, ok := device.(NanosecondDevice); ok {
		return precise.ApplyNS(ctx, previous, target, strategy, transport, delayUS, guardNS)
	}
	if gap%1000 != 0 {
		return Timing{}, fmt.Errorf("backend does not support nanosecond guards")
	}
	return device.Apply(ctx, previous, target, strategy, transport, gap/1000)
}
