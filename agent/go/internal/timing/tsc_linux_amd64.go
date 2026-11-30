//go:build linux && amd64

package timing

import (
	"runtime"
	"time"
)

func cpuid(leaf uint32) (a, b, c, d uint32)
func rdtscp() (ticks uint64, aux uint32)

func readCounter() counterReading {
	ticks, cpu := rdtscp()
	return counterReading{ticks, cpu}
}

func platformClock() tscClock {
	maxLeaf, _, _, _ := cpuid(0x80000000)
	if maxLeaf < 0x80000007 {
		return tscClock{}
	}
	_, _, _, features := cpuid(0x80000001)
	_, _, _, power := cpuid(0x80000007)
	if features&(1<<27) == 0 || power&(1<<8) == 0 {
		return tscClock{}
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	const window = 10 * time.Millisecond
	samples := make([]float64, 0, 3)
	for attempts := 0; len(samples) < 3 && attempts < 10; attempts++ {
		start := time.Now()
		first := readCounter()
		for time.Since(start) < window {
		}
		last := readCounter()
		elapsed := time.Since(start)
		if last.cpu != first.cpu || last.ticks <= first.ticks || elapsed <= 0 {
			continue
		}
		samples = append(samples, float64(last.ticks-first.ticks)/elapsed.Seconds())
	}
	if len(samples) < 3 {
		return tscClock{}
	}
	return tscClock{hz: calibratedFrequency(samples), read: readCounter}
}
