# Guard-Delay Timing Accuracy and Capability Boundaries

> **Summary**: With monotonic spin-wait optimization, ReconfigNet-Emu's Go control plane achieves sub-microsecond software guard waits (**~270 ns median at a 200 ns target**). However, software wait accuracy is distinct from end-to-end reconfiguration time: rewriting switch forwarding entries itself takes roughly **690–779 μs (~0.7 ms)**—more than three orders of magnitude longer—and must be accounted for separately.

---

## 1. Separating Three Distinct Time Components

When evaluating reconfiguration overhead in ReconfigNet-Emu, three separate quantities must not be conflated:

1. **Software guard wait (`guard_delay` / `actual_gap_ns`)**
   - The intentional delay inserted between deleting old forwarding entries and installing new ones to emulate an optical dead-time window.
   - **This document characterizes the lower-bound accuracy of this software primitive.**
2. **Control-plane table programming (`delete_commit_ns` + `install_commit_ns`)**
   - The inherent RPC and ASIC programming latency required to delete old entries and write new ones.
   - On an embedded switch control CPU, two-phase delete + install takes roughly **690–779 μs**; a single atomic write (`g = 0`) still takes **~438–443 μs**.
3. **Physical optical switching time (`P`)**
   - The physical actuation and signal-settling time of real MEMS, silicon-photonics, or liquid-crystal switches. ReconfigNet-Emu emulates topology changes on packet switches and **does not model optical hardware physics**.

> **Reporting boundary**: Observing `actual_gap_ns = 270 ns` confirms only that the software wait reached sub-microsecond resolution—not that the switch reconfigured in 270 ns. At `g = 200 ns`, the software wait accounts for **~0.039%** of total table-programming time (`~700 μs`), while **99.96%** is control-plane table updates.

---

## 2. Timing Mechanism: From Millisecond Overshoot to Sub-Microsecond Precision

### 2.1 Why Standard OS Sleep Misses Short Delays
Standard OS sleep yields the CPU and relies on kernel timer wakeups. Due to Linux timer slack and scheduler granularity, requesting a `200 μs` sleep typically wakes after **`~1,000 μs` (1 ms)**—a ~5× overshoot.

### 2.2 Hybrid Sleep + Monotonic Spin-Wait (Zero Root, Portable)
The Go control plane uses a two-regime strategy requiring no root privileges or kernel tuning:
- **`delay == 0`**: return immediately with zero overhead;
- **`0 < delay ≤ 2 ms`**: poll the monotonic clock in user space until the deadline, avoiding scheduler wakeup jitter;
- **`delay > 2 ms`**: sleep for `delay - 1.5 ms` to release the CPU, wake early, and spin the final tail to the monotonic deadline.

### 2.3 Key Engineering Findings Pushing Toward 200 ns
1. **Single-origin monotonic polling (S1: pure Go `monotonic`, recommended default)**
   - The earlier implementation called `time.Now()` before entering the helper, again inside the helper, and on every spin iteration (~50 ns/call because Go reads both wall and monotonic clocks), adding ~90–115 ns of fixed overhead.
   - Capturing `start := time.Now()` once, polling `time.Since(start)` (~28 ns/call, monotonic-only), and checking `ctx.Err()` every 64 polls eliminates this overhead with zero assembly and full portability.
2. **Hardware `RDTSCP` (`tsc` mode) is not universally faster**
   - In standalone microbenchmarks on a high-frequency Xeon server (2.1–3.7 GHz), a bare `RDTSCP` loop achieved `+0.5–1.4 ns` internal median overshoot at 200 ns.
   - However, on a 1.60 GHz embedded switch control CPU, the production `tsc` path wraps `RDTSCP` with defensive monotonic floor checks to prevent cross-core drift or early returns—making `tsc` **290–390 ns slower** than pure Go `monotonic`.
   - **Recommendation**: keep pure Go **`monotonic` (S1)** as the default—simpler, portable, and empirically more accurate on switch control CPUs.
3. **Structural floor of pure Python**
   - CPython call, lookup, and clock-read overhead adds ~600–800 ns (even a 0 ns no-op takes ~319–356 ns). Use the Go control plane when sub-microsecond guard precision is required.

---

## 3. Reference Measurements and Capability Matrix

> These are empirical observations on two reference environments, **not universal hard real-time guarantees**:
> - **Env A (Embedded switch control CPU)**: Pentium D-class @ 1.60 GHz, Linux 4.14, `--gomaxprocs 1`, live switch table programming (6-entry full delta swap, `n = 200`/tier across two switches = 6,400 transitions, 0 failures, 0 early returns).
> - **Env B (x86_64 server offline benchmark)**: Xeon-class @ 2.10 GHz, Linux 5.15, Go 1.27 / Python 3.8 (no table I/O; Go `n = 5,000`/tier, Python `n = 1,000`/tier).

### 3.1 Embedded Switch Control CPU (`monotonic` default vs `tsc`, in `ns`)

| Target `g` (ns) | `monotonic` P50 | `monotonic` P50 Overshoot | `monotonic` P95 / Max | `tsc` P50 | Two-Phase Table Commit (`delete + install` P50) |
|---:|---:|---:|---|---:|---:|
| `200,000` (200 μs) | `200,023–200,027` | **`+23–27 ns`** | `200,048 / 211,127` | `200,395–200,398` | `~727–758 μs` |
| `50,000` (50 μs) | `50,025` | **`+25 ns`** | `50,048 / 52,873` | `50,372–50,415` | `~699–712 μs` |
| `20,000` (20 μs) | `20,025–20,030` | **`+25–30 ns`** | `20,047 / 33,705` | `20,348–20,355` | `~696–715 μs` |
| `5,000` (5 μs) | `5,025` | **`+25 ns`** | `5,047 / 5,110` | `5,367–5,393` | `~691–693 μs` |
| `2,000` (2 μs) | `2,020–2,028` | **`+20–28 ns`** | `2,045 / 2,065` | `2,372–2,390` | `~689–724 μs` |
| `500` (0.5 μs) | `525–528` | **`+25–28 ns`** | `563 / 588` | `863–895` | `~708–712 μs` |
| **`200` (0.2 μs)** | **`270–272`** | **`+70–72 ns`** | **`362 / 408`** | `562–592` | **`~693–701 μs`** |
| `0` (atomic single write) | `0` | `0` | `0 / 0` | `0` | `~438–443 μs` (atomic) |

*(Note: paired per-sample `delete + install` P50 spanned `690.4–778.6 μs`; zero `> 1 μs` overshoot spikes were observed at `200 ns`, `500 ns`, `2 μs`, and `5 μs`.)*

### 3.2 Quick Selection Guide

| Scenario | Recommended Configuration | Typical Software Accuracy | Key Caveats |
|---|---|---|---|
| **Millisecond emulation (`≥ 1 ms`)** | Go `monotonic` (default) or Python | `< 0.1%` error (tens of ns to sub-μs) | Sleeps before spinning above `2 ms` to minimize CPU use |
| **Microsecond emulation (`2 μs – 500 μs`)** | Go `monotonic` (default) | **`+20–30 ns`** median overshoot (`< 1.5%`) | Switch table commit still takes ~0.7 ms; rare 10–30 μs OS interrupt tails |
| **Sub-microsecond probing (`200 ns – 1 μs`)** | Go `monotonic` + `--gap-ns` | **`~270 ns`** median at `200 ns` (`+70 ns`) | Must use nanosecond API (`guard_delay_ns` / `actual_gap_ns`); legacy `actual_gap_us` floors to `0 μs` |
| **Minimum control-plane latency (no guard)** | Go `g = 0` (`NATIVE_BATCH`) | Zero wait; atomic write **`~0.44 ms`** | Avoids splitting delete and install into two RPCs (~0.26 ms faster) |

---

## 4. Backward-Compatible Nanosecond API

- **Request**: additive `guard_delay_ns` (`uint64`, max `1,000,000,000 ns` = 1 s). Positive values override `delay_us`; otherwise `delay_us * 1000` is used. Existing callers remain unaffected.
- **Reply**: `OperationTiming` adds `requested_gap_ns`, `actual_gap_ns`, `delete_commit_ns`, `install_commit_ns`, and `programming_total_ns`. Legacy `*_us` fields remain populated via integer floor (`ns / 1000`).
- **CLI flags**: `ocs-go-agent --timing-mode monotonic|tsc` (default `monotonic`), `ocs-reconfig-probe --gap-ns <ns>`.

---

## 5. Known Limitations and Boundaries

1. **Not hard real-time**: Standard Linux scheduling and hardware interrupts still produce rare 10–100 μs tail spikes even with `taskset` or `LockOSThread`. Hard tail bounds require kernel-level CPU/IRQ isolation outside the agent.
2. **Software wait ≠ data-plane blackout**: A 270 ns software pause does not imply a 270 ns packet blackout; BFRT table programming latency dominates.
3. **Software wait ≠ optical physics**: Packet-switch control-plane timings are not physical optical-hardware measurements.
4. **Zero observed early returns ≠ physical proof**: Zero early returns across 1,080,000 offline and 6,400 hardware observations validate the implementation against gross conversion or calibration error, not an absolute physical lower bound.
