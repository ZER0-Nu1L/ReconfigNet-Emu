package backend

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/reconfig-net-sim/ocs-go-agent/internal/model"
)

type calientMock struct {
	mu       sync.Mutex
	listener net.Listener
	entries  map[string]bool
	commands []string
	drop     bool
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
			items := make([]string, 0, len(m.entries))
			for pair := range m.entries {
				items = append(items, pair)
			}
			m.mu.Unlock()
			if len(items) == 0 {
				fmt.Fprint(conn, "COMPLD;")
			} else {
				fmt.Fprintf(conn, "2WAY::%s COMPLD;", strings.Join(items, " 2WAY::"))
			}
			continue
		}
		if strings.Contains(upper, "RTRV-PORT-SUM") || strings.Contains(upper, "RTRV-PORT") {
			if strings.Contains(upper, "1.1.1") {
				fmt.Fprint(conn, "TL1AGENT 26-12-28 19:06:39\r\nM  0 COMPLD\r\n   \"1.1.1:ALIAS=NONE,INPWR=-3.2,OUTPWR=-4.1,CONNNAME1=1.1.1-1.1.2\"\r\n;")
			} else {
				fmt.Fprint(conn, "TL1AGENT 26-12-28 19:06:39\r\nM  0 COMPLD\r\n;")
			}
			continue
		}
		if strings.Contains(upper, "RTRV-SAVERECALL") {
			fmt.Fprint(conn, "COMPLD;")
			continue
		}
		if strings.Contains(upper, "DENY") {
			fmt.Fprint(conn, "DENY;")
			continue
		}
		if strings.Contains(upper, "DLT-CRS") {
			m.mu.Lock()
			m.entries = map[string]bool{}
			m.mu.Unlock()
			fmt.Fprint(conn, "COMPLD;")
			continue
		}
		if strings.Contains(upper, "ENT-CRS") {
			m.mu.Lock()
			m.entries["1.1.3-1.1.4"] = true
			m.mu.Unlock()
			fmt.Fprint(conn, "COMPLD;")
			continue
		}
		fmt.Fprint(conn, "COMPLD;")
	}
}
func (m *calientMock) close()         { _ = m.listener.Close() }
func (m *calientMock) target() string { return m.listener.Addr().String() }

func TestCalientTL1LifecycleAndOpticalExtensions(t *testing.T) {
	mock := newCalientMock(t)
	defer mock.close()
	device, err := NewCalientTL1(t.Context(), CalientOptions{
		Target: mock.target(), User: "operator", Password: "secret", Timeout: time.Second,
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
	if len(mock.commands) < 7 {
		t.Fatalf("commands = %v", mock.commands)
	}
}

func TestCalientTL1RejectsPreconditionDriftAndDisconnect(t *testing.T) {
	mock := newCalientMock(t)
	defer mock.close()
	device, err := NewCalientTL1(context.Background(), CalientOptions{Target: mock.target(), Timeout: time.Second, Consistency: "STRICT_DEVICE", PortMap: map[int]string{1: "1.1.1", 2: "1.1.2", 3: "1.1.3", 4: "1.1.4"}})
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
