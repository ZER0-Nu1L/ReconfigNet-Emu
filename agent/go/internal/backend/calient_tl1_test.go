package backend

import (
	"bufio"
	"encoding/json"
	"fmt"
	"maps"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ZER0-Nu1L/ReconfigNet-Emu/agent/go/internal/model"
)

type calientMock struct {
	mu          sync.Mutex
	listener    net.Listener
	entries     map[string]bool
	commands    []string
	drop        bool
	outputPower func(port string, commands []string) string
	inputPower  func(port string, commands []string) string
	crsSequence []string
	bulkBusy    int
	recallPolls int
}

func newCalientMock(t *testing.T) *calientMock {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	m := &calientMock{listener: listener, entries: map[string]bool{"1.1.1-1.1.2": true}}
	go m.serve()
	return m
}
func (m *calientMock) serve() {
	for {
		conn, err := m.listener.Accept()
		if err != nil {
			return
		}
		go m.handle(conn)
	}
}
func (m *calientMock) handle(conn net.Conn) {
	defer conn.Close()
	reader := bufio.NewReader(conn)
	for {
		command, err := reader.ReadString(';')
		if err != nil {
			return
		}
		m.mu.Lock()
		m.commands = append(m.commands, command)
		drop := m.drop
		m.mu.Unlock()
		if drop {
			return
		}
		upper := strings.ToUpper(command)
		if strings.Contains(upper, "RTRV-CRSSET") {
			fmt.Fprint(conn, "CRSSET::nightly,day;")
			continue
		}
		if strings.Contains(upper, "RTRV-CRS") {
			m.mu.Lock()
			if len(m.crsSequence) > 0 {
				response := m.crsSequence[0]
				m.crsSequence = m.crsSequence[1:]
				m.mu.Unlock()
				fmt.Fprint(conn, response)
				continue
			}
			m.mu.Unlock()
			m.mu.Lock()
			items := slices.Collect(maps.Keys(m.entries))
			m.mu.Unlock()
			if len(items) == 0 {
				fmt.Fprint(conn, "COMPLD;")
			} else {
				fmt.Fprintf(conn, "2WAY::%s COMPLD;", strings.Join(items, "\n2WAY::"))
			}
			continue
		}
		if strings.Contains(upper, "RTRV-PORT-SUM") || strings.Contains(upper, "RTRV-PORT") {
			m.mu.Lock()
			if m.outputPower != nil {
				_, port, _ := strings.Cut(strings.TrimSpace(command), "::")
				port = strings.TrimSuffix(port, ";")
				out := m.outputPower(port, m.commands)
				m.mu.Unlock()
				in := "-1.0"
				if m.inputPower != nil {
					in = m.inputPower(port, m.commands)
				}
				fmt.Fprintf(conn, "M  0 COMPLD\r\n   \"%s:INPWR=%s,OUTPWR=%s\"\r\n;", port, in, out)
				continue
			}
			m.mu.Unlock()
			if strings.Contains(upper, "1.1.1") {
				fmt.Fprint(conn, "TL1AGENT 26-12-28 19:06:39\r\nM  0 COMPLD\r\n   \"1.1.1:ALIAS=NONE,INPWR=-3.2,OUTPWR=-4.1,CONNNAME1=1.1.1-1.1.2\"\r\n;")
			} else {
				fmt.Fprint(conn, "TL1AGENT 26-12-28 19:06:39\r\nM  0 COMPLD\r\n;")
			}
			continue
		}
		if strings.Contains(upper, "RTRV-SAVERECALL") {
			m.mu.Lock()
			if m.recallPolls > 0 {
				m.recallPolls--
				m.mu.Unlock()
				fmt.Fprint(conn, "M  0 COMPLD\r\n   \"STATUS=In Progress\"\r\n;")
			} else {
				m.mu.Unlock()
				fmt.Fprint(conn, "M  0 COMPLD\r\n   \"STATUS=Completed\"\r\n;")
			}
			continue
		}
		if strings.Contains(upper, "RTRV-STATUS-BULK") {
			fmt.Fprint(conn, "M 0 COMPLD\r\n   \"STATUS=Completed\"\r\n;")
			continue
		}
		if strings.Contains(upper, "DLT-CRS-BULK") || strings.Contains(upper, "ENT-CRS-BULK") {
			m.mu.Lock()
			if m.bulkBusy > 0 {
				m.bulkBusy--
				m.mu.Unlock()
				fmt.Fprint(conn, "M 0 DENY SROF N0029;")
				continue
			}
			_, body, ok := strings.Cut(command, "::")
			if !ok {
				fmt.Fprint(conn, "DENY;")
				continue
			}
			body = strings.TrimSuffix(strings.TrimSpace(body), ";")
			for pair := range strings.SplitSeq(body, "&") {
				if strings.Contains(upper, "DLT-CRS-BULK") {
					delete(m.entries, pair)
				} else {
					m.entries[pair] = true
				}
			}
			m.mu.Unlock()
			fmt.Fprint(conn, "COMPLD;")
			continue
		}
		if strings.Contains(upper, "DENY") {
			fmt.Fprint(conn, "DENY;")
			continue
		}
		if strings.Contains(upper, "DLT-CRS") {
			name := strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(command), "DLT-CRS:::::,SYSTEM,"), ";")
			m.mu.Lock()
			delete(m.entries, name)
			m.mu.Unlock()
			fmt.Fprint(conn, "COMPLD;")
			continue
		}
		if strings.Contains(upper, "ENT-CRS") {
			ports, params, _ := strings.Cut(strings.TrimPrefix(strings.TrimSpace(command), "ENT-CRS-ENH::"), ":::")
			sep := ">"
			if strings.HasPrefix(params, ",2way,") {
				sep = "-"
			}
			m.mu.Lock()
			m.entries[strings.Replace(ports, ",", sep, 1)] = true
			m.mu.Unlock()
			fmt.Fprint(conn, "COMPLD;")
			continue
		}
		fmt.Fprint(conn, "COMPLD;")
	}
}
func (m *calientMock) close()         { _ = m.listener.Close() }
func (m *calientMock) target() string { return m.listener.Addr().String() }

const (
	autofocusDelete  = "DLT-CRS:::::,SYSTEM,2.4.1-2.4.2;"
	autofocusInstall = "ENT-CRS-ENH::2.4.1,2.4.2:::,2way,,oband;"
)

func newCalientAutofocusTest(t *testing.T, outputPower func(string, []string) string) (*CalientTL1, *calientMock) {
	t.Helper()
	mock := newCalientMock(t)
	t.Cleanup(mock.close)
	mock.mu.Lock()
	mock.outputPower = outputPower
	mock.mu.Unlock()
	device, err := NewCalientTL1(t.Context(), CalientOptions{
		Target: mock.target(), Timeout: time.Second, Consistency: "CACHED_SYNC", Waveband: "oband",
		PortMap:            map[int]string{1: "1.1.1", 2: "1.1.2", 3: "2.4.1", 4: "2.4.2"},
		VerifyOpticalPower: true, AutofocusRetryDelay: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = device.Close() })
	return device, mock
}

func TestCalientTL1AutofocusSelfHeal(t *testing.T) {
	device, mock := newCalientAutofocusTest(t, func(port string, commands []string) string {
		if port == "2.4.1" {
			for i := 1; i < len(commands); i++ {
				if strings.TrimSpace(commands[i-1]) == autofocusDelete &&
					strings.TrimSpace(commands[i]) == autofocusInstall {
					return "-1.25"
				}
			}
			return "NONE"
		}
		return "-1.25"
	})
	previous, err := device.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	target := map[model.Pair]struct{}{{Ingress: 3, Egress: 4}: {}, {Ingress: 4, Egress: 3}: {}}
	timing, err := device.Apply(t.Context(), previous, target, "DELTA", "NATIVE_BATCH", 0)
	if err != nil {
		t.Fatal(err)
	}
	if state := device.DeviceState(); state.CacheStatus != "READY" {
		t.Fatalf("state = %+v, want READY", state)
	}
	if timing.AutofocusRetries != 1 || timing.DeviceWriteRequests != 4 {
		t.Fatalf("retries = %d, writes = %d, want 1 retry and 4 writes", timing.AutofocusRetries, timing.DeviceWriteRequests)
	}
	mock.mu.Lock()
	defer mock.mu.Unlock()
	want := []string{
		"RTRV-CRS;", "DLT-CRS:::::,SYSTEM,1.1.1-1.1.2;", autofocusInstall, "RTRV-CRS;",
		"RTRV-PORT-SUM::2.4.1;", "RTRV-PORT-SUM::2.4.2;",
		autofocusDelete, autofocusInstall, "RTRV-PORT-SUM::2.4.1;", "RTRV-PORT-SUM::2.4.2;",
	}
	got := make([]string, 0, len(mock.commands))
	for _, command := range mock.commands {
		got = append(got, strings.TrimSpace(command))
	}
	if !slices.Equal(got, want) {
		t.Fatalf("commands = %q, want %q", got, want)
	}
}

func TestCalientTL1AutofocusRetryExhausted(t *testing.T) {
	device, _ := newCalientAutofocusTest(t, func(port string, _ []string) string {
		if port == "2.4.2" {
			return "NONE"
		}
		return "-1.25"
	})
	previous, err := device.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	target := map[model.Pair]struct{}{{Ingress: 3, Egress: 4}: {}, {Ingress: 4, Egress: 3}: {}}
	timing, err := device.Apply(t.Context(), previous, target, "DELTA", "NATIVE_BATCH", 0)
	if err == nil || !strings.Contains(err.Error(), "OUTPWR=NONE") || !strings.Contains(err.Error(), "2.4.2") {
		t.Fatalf("Apply error = %v, want failed port and OUTPWR=NONE", err)
	}
	if state := device.DeviceState(); state.CacheStatus != "UNKNOWN" {
		t.Fatalf("state = %+v, want UNKNOWN", state)
	}
	if timing.AutofocusRetries != 2 || timing.DeviceWriteRequests != 6 {
		t.Fatalf("retries = %d, writes = %d, want 2 retries and 6 writes", timing.AutofocusRetries, timing.DeviceWriteRequests)
	}
}

func TestParseCalientPortPower(t *testing.T) {
	tests := []struct {
		name   string
		record string
		hasOut bool
		out    float64
		in     float64
	}{
		{name: "finite", record: `"2.4.1:INPWR=-1.0,OUTPWR=-1.25"`, hasOut: true, out: -1.25, in: -1},
		{name: "zero without input", record: `"2.4.1:ALIAS=NONE,OUTPWR=0"`, hasOut: true},
		{name: "none", record: `"2.4.1:OUTPWR=NONE,INPWR=-1.0"`, in: -1},
		{name: "missing", record: `"2.4.1:INPWR=-1.0"`, in: -1},
		{name: "invalid", record: `"2.4.1:INPWR=-1.0,OUTPWR=-1.2bad"`, in: -1},
		{name: "non-finite", record: `"2.4.1:INPWR=-1.0,OUTPWR=NaN"`, in: -1},
		{name: "different port", record: `"2.4.10:INPWR=-1.0,OUTPWR=-1.25"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hasOut, out, in := parseCalientPortPower("M 0 COMPLD\r\n  "+tt.record+"\r\n;", "2.4.1")
			if hasOut != tt.hasOut || out != tt.out || in != tt.in {
				t.Fatalf("power = (%t, %g, %g), want (%t, %g, %g)", hasOut, out, in, tt.hasOut, tt.out, tt.in)
			}
		})
	}
}

func TestCalientTL1LifecycleAndOpticalExtensions(t *testing.T) {
	mock := newCalientMock(t)
	defer mock.close()
	device, err := NewCalientTL1(t.Context(), CalientOptions{
		Target: mock.target(), User: "operator", Timeout: time.Second,
		Consistency: "CACHED_SYNC", PortMap: map[int]string{1: "1.1.1", 2: "1.1.2", 3: "1.1.3", 4: "1.1.4"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer device.Close()
	previous, err := device.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(previous) != 2 {
		t.Fatalf("read pairs = %v", previous)
	}
	target := map[model.Pair]struct{}{{Ingress: 3, Egress: 4}: {}, {Ingress: 4, Egress: 3}: {}}
	if _, err := device.Apply(t.Context(), previous, target, "DELTA", "NATIVE_BATCH", 0); err != nil {
		t.Fatal(err)
	}
	telemetry, err := device.ReadOpticalTelemetry(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(telemetry) != 1 || telemetry[0].LogicalPort != 1 || telemetry[0].InputPowerDBm != -3.2 {
		t.Fatalf("telemetry = %+v", telemetry)
	}
	if err := device.SavePreset(t.Context(), "nightly"); err != nil {
		t.Fatal(err)
	}
	if _, err := device.RecallPreset(t.Context(), "nightly"); err != nil {
		t.Fatal(err)
	}
	presets, err := device.ListPresets(t.Context())
	if err != nil || len(presets) == 0 {
		t.Fatalf("presets=%v err=%v", presets, err)
	}
	mock.mu.Lock()
	defer mock.mu.Unlock()
	if len(mock.commands) < 7 {
		t.Fatalf("commands = %v", mock.commands)
	}
}

func TestCalientTL1RejectsPreconditionDriftAndDisconnect(t *testing.T) {
	mock := newCalientMock(t)
	defer mock.close()
	device, err := NewCalientTL1(t.Context(), CalientOptions{Target: mock.target(), Timeout: time.Second, Consistency: "STRICT_DEVICE", PortMap: map[int]string{1: "1.1.1", 2: "1.1.2", 3: "1.1.3", 4: "1.1.4"}})
	if err != nil {
		t.Fatal(err)
	}
	defer device.Close()
	previous, err := device.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	mock.mu.Lock()
	mock.entries = map[string]bool{"1.1.3-1.1.4": true}
	mock.mu.Unlock()
	if _, err := device.Apply(t.Context(), previous, previous, "DELTA", "NATIVE_BATCH", 0); err == nil {
		t.Fatal("accepted precondition drift")
	}
	mock.mu.Lock()
	mock.drop = true
	mock.mu.Unlock()
	if _, _, err := device.Reconcile(t.Context(), previous); err == nil {
		t.Fatal("accepted disconnected read")
	}
}

func TestCalientTL1ParsesOfficialS320PresetListAndRejectsDeny(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		r := bufio.NewReader(conn)
		for {
			cmd, err := r.ReadString(';')
			if err != nil {
				return
			}
			upper := strings.ToUpper(cmd)
			switch {
			case strings.Contains(upper, "RTRV-CRSSET"):
				fmt.Fprint(conn, "TL1AGENT 26-12-27 23:00:00\nM 0 COMPLD\n \"OPTILEVER_C0:4,ADMIN,26-12-27,23-00-00:\\\"\\\"\"\n \"OPTILEVER_C1:4,ADMIN,26-12-27,23-00-01:\\\"\\\"\"\n;")
			case strings.Contains(upper, "OPR-CRSSET-SAVE"):
				fmt.Fprint(conn, "TL1AGENT 26-12-27 23:00:00\nM 0 DENY\n IDNV\n;")
			case strings.Contains(upper, "RTRV-CRS"):
				fmt.Fprint(conn, "2WAY::1.1.1-1.1.2 COMPLD;")
			default:
				fmt.Fprint(conn, "COMPLD;")
			}
		}
	}()
	device, err := NewCalientTL1(t.Context(), CalientOptions{
		Target: listener.Addr().String(), Timeout: time.Second,
		Consistency: "CACHED_SYNC", PortMap: map[int]string{1: "1.1.1", 2: "1.1.2"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer device.Close()
	presets, err := device.ListPresets(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(presets) != 2 || presets[0] != "OPTILEVER_C0" || presets[1] != "OPTILEVER_C1" {
		t.Fatalf("unexpected presets: %v", presets)
	}
	if err := device.SavePreset(t.Context(), "bad"); err == nil {
		t.Fatal("expected DENY error on SavePreset")
	}
}

func TestCalientTL1WaitOpticalSettle(t *testing.T) {
	mock := newCalientMock(t)
	defer mock.close()
	device, err := NewCalientTL1(t.Context(), CalientOptions{
		Target: mock.target(), Timeout: time.Second, Consistency: "CACHED_SYNC",
		PortMap:           map[int]string{1: "1.1.1", 2: "1.1.2", 3: "2.4.1", 4: "2.4.2"},
		WaitOpticalSettle: true, OpticalSettlePollInterval: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer device.Close()
	previous, err := device.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	mock.mu.Lock()
	mock.crsSequence = []string{"2WAY::2.4.1-2.4.2 COMPLD;", "2WAY::2.4.1-2.4.2 OC=INIT COMPLD;", "2WAY::2.4.1-2.4.2 OC=OK COMPLD;"}
	mock.mu.Unlock()
	target := map[model.Pair]struct{}{{Ingress: 3, Egress: 4}: {}, {Ingress: 4, Egress: 3}: {}}
	if _, err := device.Apply(t.Context(), previous, target, "DELTA", "NATIVE_BATCH", 0); err != nil {
		t.Fatal(err)
	}
	if state := device.DeviceState(); state.CacheStatus != "READY" {
		t.Fatalf("state = %+v", state)
	}
}

func TestCalientTL1WaitOpticalSettleTimeout(t *testing.T) {
	mock := newCalientMock(t)
	defer mock.close()
	device, err := NewCalientTL1(t.Context(), CalientOptions{
		Target: mock.target(), Timeout: time.Second, Consistency: "CACHED_SYNC",
		PortMap:           map[int]string{1: "1.1.1", 2: "1.1.2", 3: "2.4.1", 4: "2.4.2"},
		WaitOpticalSettle: true, OpticalSettleTimeout: 20 * time.Millisecond, OpticalSettlePollInterval: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer device.Close()
	previous, err := device.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	mock.mu.Lock()
	mock.crsSequence = []string{"2WAY::2.4.1-2.4.2 OC=INIT COMPLD;"}
	mock.mu.Unlock()
	target := map[model.Pair]struct{}{{Ingress: 3, Egress: 4}: {}, {Ingress: 4, Egress: 3}: {}}
	_, err = device.Apply(t.Context(), previous, target, "DELTA", "NATIVE_BATCH", 0)
	if err == nil || !strings.Contains(err.Error(), "optical settle timeout") {
		t.Fatalf("Apply error = %v", err)
	}
	if state := device.DeviceState(); state.CacheStatus != "UNKNOWN" {
		t.Fatalf("state = %+v", state)
	}
}

func TestCalientTL1INPWRNoneFailsBeforeAutofocus(t *testing.T) {
	device, mock := newCalientAutofocusTest(t, func(port string, _ []string) string {
		if port == "2.4.2" {
			return "NONE"
		}
		return "-1.25"
	})
	mock.mu.Lock()
	mock.inputPower = func(port string, _ []string) string {
		if port == "2.4.1" {
			return "NONE"
		}
		return "-1.0"
	}
	mock.mu.Unlock()
	previous, err := device.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	target := map[model.Pair]struct{}{{Ingress: 3, Egress: 4}: {}, {Ingress: 4, Egress: 3}: {}}
	timing, err := device.Apply(t.Context(), previous, target, "DELTA", "NATIVE_BATCH", 0)
	if err == nil || !strings.Contains(err.Error(), "INPWR=NONE") {
		t.Fatalf("Apply error = %v", err)
	}
	if timing.AutofocusRetries != 0 || timing.DeviceWriteRequests != 2 {
		t.Fatalf("timing = %+v", timing)
	}
}

func TestCalientTL1BatchModesAndBusyRetry(t *testing.T) {
	mock := newCalientMock(t)
	defer mock.close()
	device, err := NewCalientTL1(t.Context(), CalientOptions{
		Target: mock.target(), Timeout: time.Second, Consistency: "CACHED_SYNC", BatchMode: "auto",
		PortMap: map[int]string{1: "1.1.1", 2: "1.1.2", 3: "2.4.1", 4: "2.4.2", 5: "2.4.3", 6: "2.4.4"}, OpticalSettlePollInterval: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer device.Close()
	previous, err := device.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	mock.mu.Lock()
	mock.bulkBusy = 1
	mock.mu.Unlock()
	target := map[model.Pair]struct{}{{Ingress: 3, Egress: 4}: {}, {Ingress: 4, Egress: 3}: {}, {Ingress: 5, Egress: 6}: {}, {Ingress: 6, Egress: 5}: {}}
	timing, err := device.Apply(t.Context(), previous, target, "DELTA", "NATIVE_BATCH", 0)
	if err != nil {
		t.Fatal(err)
	}
	if timing.DeviceWriteRequests < 3 {
		t.Fatalf("timing = %+v", timing)
	}
	mock.mu.Lock()
	commands := strings.Join(mock.commands, "")
	mock.mu.Unlock()
	if !strings.Contains(commands, "DLT-CRS-BULK::") || !strings.Contains(commands, "ENT-CRS-BULK::2.4.1-2.4.2&2.4.3-2.4.4;") || !strings.Contains(commands, "RTRV-STATUS-BULK::;") || strings.Contains(commands, ",,,YES") {
		t.Fatalf("bulk commands = %q", commands)
	}
}

func TestCalientTL1AutoUsesSerialBelowThreshold(t *testing.T) {
	mock := newCalientMock(t)
	defer mock.close()
	device, err := NewCalientTL1(t.Context(), CalientOptions{
		Target: mock.target(), Timeout: time.Second, Consistency: "CACHED_SYNC", BatchMode: "auto",
		PortMap: map[int]string{1: "1.1.1", 2: "1.1.2", 3: "2.4.1", 4: "2.4.2"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer device.Close()
	previous, err := device.Read(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	target := maps.Clone(previous)
	target[model.Pair{Ingress: 3, Egress: 4}] = struct{}{}
	target[model.Pair{Ingress: 4, Egress: 3}] = struct{}{}
	if _, err := device.Apply(t.Context(), previous, target, "DELTA", "NATIVE_BATCH", 0); err != nil {
		t.Fatal(err)
	}
	mock.mu.Lock()
	commands := strings.Join(mock.commands, "")
	mock.mu.Unlock()
	if strings.Contains(commands, "-BULK") {
		t.Fatalf("auto k=2 unexpectedly used bulk commands: %q", commands)
	}
}

func TestCalientTL1RecallTemplate(t *testing.T) {
	mock := newCalientMock(t)
	defer mock.close()
	mock.mu.Lock()
	mock.recallPolls = 1
	mock.mu.Unlock()
	device, err := NewCalientTL1(t.Context(), CalientOptions{Target: mock.target(), Timeout: time.Second, PortMap: map[int]string{1: "1.1.1", 2: "1.1.2"}})
	if err != nil {
		t.Fatal(err)
	}
	defer device.Close()
	if err := device.RecallTemplate(t.Context(), "nightly"); err != nil {
		t.Fatal(err)
	}
	mock.mu.Lock()
	defer mock.mu.Unlock()
	joined := strings.Join(mock.commands, "")
	if !strings.Contains(joined, "OPR-CRSSET-RECALL::nightly;") || strings.Count(joined, "RTRV-SAVERECALL;") < 2 {
		t.Fatalf("expected OPR-CRSSET-RECALL and >=2 RTRV-SAVERECALL polls across 'In Progress', commands = %q", joined)
	}
}

// TestLiveCalientTL1Optional exercises a real CALIENT TL1-RAW endpoint only when
// CALIENT_LIVE_TARGET (e.g. "host:3082") and CALIENT_LIVE_PORTS ("1=p1,2=p2,3=p3,4=p4")
// are explicitly set in the environment. Skips cleanly in all offline test runs.
func TestLiveCalientTL1Optional(t *testing.T) {
	target := os.Getenv("CALIENT_LIVE_TARGET")
	if target == "" {
		t.Skip("CALIENT_LIVE_TARGET not set; skipping live optical switch test")
	}
	portMap := map[int]string{}
	for kv := range strings.SplitSeq(os.Getenv("CALIENT_LIVE_PORTS"), ",") {
		key, port, ok := strings.Cut(strings.TrimSpace(kv), "=")
		if !ok {
			continue
		}
		var id int
		if _, err := fmt.Sscanf(key, "%d", &id); err == nil {
			portMap[id] = port
		}
	}
	if len(portMap) < 4 {
		t.Fatalf("CALIENT_LIVE_PORTS requires at least 4 logical ports, got %v", portMap)
	}
	dev, err := NewCalientTL1(t.Context(), CalientOptions{
		Target:      target,
		User:        os.Getenv("CALIENT_LIVE_USER"),
		PasswordEnv: "CALIENT_LIVE_PASSWORD",
		Timeout:     10 * time.Second,
		Consistency: "STRICT_DEVICE",
		Waveband:    "oband",
		PortMap:     portMap,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer dev.Close()
	m0, err := dev.Read(t.Context())
	if err != nil {
		t.Fatalf("Read M0: %v", err)
	}
	tele, err := dev.ReadOpticalTelemetry(t.Context())
	if err != nil {
		t.Fatalf("ReadOpticalTelemetry: %v", err)
	}
	m1 := map[model.Pair]struct{}{
		{Ingress: 1, Egress: 4}: {}, {Ingress: 4, Egress: 1}: {},
		{Ingress: 3, Egress: 2}: {}, {Ingress: 2, Egress: 3}: {},
	}
	t1, err := dev.Apply(t.Context(), m0, m1, "DELTA", "NATIVE_BATCH", 0)
	if err != nil {
		t.Fatalf("Apply M0->M1: %v", err)
	}
	t2, err := dev.Apply(t.Context(), m1, m0, "DELTA", "NATIVE_BATCH", 0)
	if err != nil {
		t.Fatalf("Apply M1->M0: %v", err)
	}
	st, obs, err := dev.Reconcile(t.Context(), m0)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if st.DriftCount != 0 || len(obs) != len(m0) {
		t.Fatalf("unexpected reconcile state=%+v obs=%d", st, len(obs))
	}
	if outPath := os.Getenv("CALIENT_LIVE_OUT"); outPath != "" {
		payload, err := json.MarshalIndent(map[string]any{
			"status":          "PASS",
			"initial_pairs":   len(m0),
			"telemetry":       tele,
			"apply_m0_to_m1":  t1,
			"apply_m1_to_m0":  t2,
			"reconcile_state": st,
			"reconcile_pairs": len(obs),
			"verified_utc":    time.Now().UTC().Format(time.RFC3339),
		}, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(outPath, payload, 0600); err != nil {
			t.Fatal(err)
		}
	}
}
