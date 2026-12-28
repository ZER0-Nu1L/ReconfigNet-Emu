package backend

import (
	"bufio"
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"net"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/reconfig-net-sim/ocs-go-agent/internal/model"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type CalientOptions struct {
	Target            string
	User              string
	Password          string
	PasswordEnv       string
	PortMap           map[int]string
	Timeout           time.Duration
	OwnershipLockFile string
	Consistency       string
	Waveband          string

	// VerifyOpticalPower requires cross-connect readback and checks active
	// ports before Apply succeeds, including in CACHED_ACK mode.
	VerifyOpticalPower bool

	// MaxAutofocusRetries caps retries per connection and defaults to two.
	MaxAutofocusRetries int
	// AutofocusRetryDelay is the wait after reinstalling and defaults to 100 ms.
	AutofocusRetryDelay time.Duration
}

// CalientTL1Options is retained as a descriptive alias for callers that name
// options after the concrete backend.
type CalientTL1Options = CalientOptions

type CalientTL1 struct {
	mu        sync.Mutex
	conn      net.Conn
	reader    *bufio.Reader
	options   CalientOptions
	byDevice  map[string]int
	entries   map[model.Pair]struct{}
	state     DeviceState
	published atomic.Pointer[DeviceState]
	lock      *os.File
	closed    bool
}

func NewCalientTL1(ctx context.Context, options CalientOptions) (*CalientTL1, error) {
	if options.Target == "" {
		return nil, fmt.Errorf("calient TL1 target is required")
	}
	if options.Timeout <= 0 {
		options.Timeout = 5 * time.Second
	}
	if options.Waveband == "" {
		options.Waveband = "cband"
	}
	if options.VerifyOpticalPower {
		if options.MaxAutofocusRetries <= 0 {
			options.MaxAutofocusRetries = 2
		}
		if options.AutofocusRetryDelay <= 0 {
			options.AutofocusRetryDelay = 100 * time.Millisecond
		}
	}
	if options.Password == "" && options.PasswordEnv != "" {
		options.Password = os.Getenv(options.PasswordEnv)
	}
	if options.OwnershipLockFile != "" {
		lock, err := os.OpenFile(options.OwnershipLockFile, os.O_CREATE|os.O_RDWR, 0600)
		if err != nil {
			return nil, err
		}
		if err = unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
			lock.Close()
			return nil, fmt.Errorf("another Agent owns the optical switch lock: %w", err)
		}
		c, err := (&CalientTL1{options: options, lock: lock}).connect(ctx)
		if err != nil {
			lock.Close()
			return nil, err
		}
		return c, nil
	}
	return (&CalientTL1{options: options}).connect(ctx)
}

func (c *CalientTL1) connect(ctx context.Context) (*CalientTL1, error) {
	d := net.Dialer{Timeout: c.options.Timeout}
	conn, err := d.DialContext(ctx, "tcp", c.options.Target)
	if err != nil {
		return nil, fmt.Errorf("dial CALIENT TL1: %w", err)
	}
	c.conn, c.reader = conn, bufio.NewReader(conn)
	c.byDevice = make(map[string]int, len(c.options.PortMap))
	for logical, device := range c.options.PortMap {
		c.byDevice[device] = logical
	}
	c.state = DeviceState{CacheStatus: "UNKNOWN", WriteVerification: "ACK", ReadbackSource: "CALIENT_TL1"}
	if c.options.User != "" {
		if _, err = c.command(ctx, fmt.Sprintf("ACT-USER::%s:::%s;", c.options.User, c.options.Password)); err != nil {
			conn.Close()
			return nil, fmt.Errorf("CALIENT login: %w", err)
		}
	}
	c.publish()
	return c, nil
}

func (c *CalientTL1) publish() { state := c.state; c.published.Store(&state) }
func (c *CalientTL1) unlock()  { c.publish(); c.mu.Unlock() }
func (c *CalientTL1) Close() error {
	c.mu.Lock()
	defer c.unlock()
	if c.closed {
		return nil
	}
	var result error
	if c.conn != nil && c.options.User != "" {
		_, result = c.command(context.Background(), "CANC-USER;")
	}
	c.closed = true
	if c.conn != nil {
		result = errors.Join(result, c.conn.Close())
	}
	if c.lock != nil {
		result = errors.Join(result, c.lock.Close())
	}
	return result
}
func (c *CalientTL1) Capabilities() Capabilities {
	return Capabilities{Backend: "calient_tl1", Medium: "optical", Optical: true, Telemetry: true, Presets: true, Readback: true, NativeBatch: true, Transports: []string{"SEQUENTIAL", "NATIVE_BATCH"}, WriteVerifications: []string{"ACK", "HARDWARE_READBACK"}, ReadbackSources: []string{"CALIENT_TL1"}}
}
func (c *CalientTL1) DeviceState() DeviceState {
	if s := c.published.Load(); s != nil {
		return *s
	}
	return DeviceState{}
}

func (c *CalientTL1) command(ctx context.Context, command string) (string, error) {
	if c.conn == nil || c.closed {
		return "", status.Error(codes.Unavailable, "CALIENT TL1 connection is closed")
	}
	deadline := time.Now().Add(c.options.Timeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	if err := c.conn.SetDeadline(deadline); err != nil {
		return "", err
	}
	wire := command
	if !strings.HasSuffix(wire, "\n") {
		wire += "\r\n"
	}
	if _, err := c.conn.Write([]byte(wire)); err != nil {
		return "", fmt.Errorf("TL1 write: %w", err)
	}
	var response strings.Builder
	for {
		chunk, err := c.reader.ReadString(';')
		if err != nil {
			return response.String(), fmt.Errorf("TL1 read: %w", err)
		}
		upper := strings.ToUpper(chunk)
		// Skip autonomous broadcast messages (e.g., "A 22 REPT MSG ... ;")
		// that do not contain a command completion status.
		if !strings.Contains(upper, "COMPLD") && !strings.Contains(upper, "DENY") &&
			!strings.Contains(upper, "CRSSET::") && !strings.Contains(upper, "PORT::") {
			continue
		}
		response.WriteString(chunk)
		if strings.Contains(upper, "DENY") {
			return response.String(), status.Error(codes.PermissionDenied, strings.TrimSpace(response.String()))
		}
		break
	}
	return response.String(), nil
}

func (c *CalientTL1) devicePair(p model.Pair) (string, string, error) {
	a, oka := c.options.PortMap[int(p.Ingress)]
	b, okb := c.options.PortMap[int(p.Egress)]
	if !oka || !okb {
		return "", "", fmt.Errorf("unknown logical port pair %d,%d", p.Ingress, p.Egress)
	}
	return a, b, nil
}

var (
	pairPattern       = regexp.MustCompile(`([A-Za-z0-9_.-]+)\s*(?:>|-)\s*([A-Za-z0-9_.-]+)`)
	s320CRSLineRe     = regexp.MustCompile(`SRCPORT=([A-Za-z0-9_.-]+),DSTPORT=([A-Za-z0-9_.-]+)`)
	s320PortSumLineRe = regexp.MustCompile(`"([A-Za-z0-9_.-]+):[^"]*INPWR=([^,"]+),OUTPWR=([^,"]+)`)
)

func (c *CalientTL1) parseCrossConnections(response string) (map[model.Pair]struct{}, error) {
	result := make(map[model.Pair]struct{})
	for _, rawLine := range strings.Split(response, "\n") {
		line := strings.TrimSpace(rawLine)
		upper := strings.ToUpper(line)
		if line == "" || line == ";" ||
			strings.HasPrefix(upper, "TL1AGENT") ||
			strings.HasPrefix(upper, "M ") ||
			strings.HasPrefix(upper, "/*") ||
			strings.Contains(upper, "COMPLD") && !strings.Contains(upper, "2WAY::") && !strings.Contains(upper, "1WAY::") && !strings.Contains(upper, "SRCPORT=") {
			continue
		}
		// 1. Official CALIENT S320 FW 6.1-2a format:
		//    "2.1.1-2.1.2:SRCPORT=2.1.1,DSTPORT=2.1.2,GRPNAME=SYSTEM,...,CONNTYPE=2WAY,..."
		if m := s320CRSLineRe.FindStringSubmatch(line); len(m) == 3 {
			a, oka := c.byDevice[m[1]]
			b, okb := c.byDevice[m[2]]
			if !oka || !okb {
				// Ignore cross-connections belonging to ports outside this Agent's PortMap slice.
				continue
			}
			p := model.Pair{Ingress: uint32(a), Egress: uint32(b)}
			result[p] = struct{}{}
			if strings.Contains(upper, "CONNTYPE=2WAY") || strings.Contains(upper, "CONNTYPE=BI") {
				result[model.Pair{Ingress: uint32(b), Egress: uint32(a)}] = struct{}{}
			}
			continue
		}
		if strings.Contains(upper, "RTRV-CRS") {
			knownPort := false
			for port := range c.byDevice {
				if strings.Contains(line, port) {
					knownPort = true
					break
				}
			}
			if !knownPort {
				continue
			}
		}
		// 2. Compact/mock format: "2WAY::1.1.1-1.1.2 COMPLD;"
		matches := pairPattern.FindStringSubmatch(line)
		if len(matches) != 3 {
			trimmed := strings.TrimSpace(strings.TrimSuffix(line, ";"))
			if trimmed == "" || strings.Contains(upper, "COMPLD") || strings.Contains(upper, "DENY") || strings.Contains(upper, "RTRV-CRS") {
				continue
			}
			return nil, fmt.Errorf("malformed CALIENT RTRV-CRS response line: %q", line)
		}
		a, oka := c.byDevice[matches[1]]
		b, okb := c.byDevice[matches[2]]
		if !oka || !okb {
			return nil, fmt.Errorf("unknown CALIENT port in RTRV-CRS response: %s-%s", matches[1], matches[2])
		}
		p := model.Pair{Ingress: uint32(a), Egress: uint32(b)}
		if strings.Contains(upper, "2WAY") || strings.Contains(upper, "BI") || strings.Contains(line, "-") {
			result[p] = struct{}{}
			result[model.Pair{Ingress: uint32(b), Egress: uint32(a)}] = struct{}{}
		} else {
			result[p] = struct{}{}
		}
	}
	return result, nil
}

func (c *CalientTL1) readLocked(ctx context.Context) (map[model.Pair]struct{}, error) {
	response, err := c.command(ctx, "RTRV-CRS;")
	if err != nil {
		c.state.CacheStatus = "UNKNOWN"
		return nil, err
	}
	observed, err := c.parseCrossConnections(response)
	if err != nil {
		c.state.CacheStatus = "UNKNOWN"
		return nil, err
	}
	c.state.LastVerifiedUnixNS = uint64(time.Now().UnixNano())
	return observed, nil
}
func (c *CalientTL1) Read(ctx context.Context) (map[model.Pair]struct{}, error) {
	c.mu.Lock()
	defer c.unlock()
	observed, err := c.readLocked(ctx)
	if err != nil {
		return nil, err
	}
	if c.entries == nil {
		c.entries = maps.Clone(observed)
		c.state.CacheStatus = "READY"
	}
	return observed, nil
}

type calientConnection struct {
	pair   model.Pair
	twoWay bool
}

func groupCalientPairs(pairs []model.Pair) []calientConnection {
	// Group symmetric reverse pairs into bidirectional 2way operations to match
	// CALIENT S320 FW 6.1-2a synchronous ENT-CRS-ENH / DLT-CRS semantics.
	pairSet := make(map[model.Pair]struct{}, len(pairs))
	for _, p := range pairs {
		pairSet[p] = struct{}{}
	}
	var connections []calientConnection
	for _, p := range pairs {
		if _, pending := pairSet[p]; !pending {
			continue
		}
		rev := model.Pair{Ingress: p.Egress, Egress: p.Ingress}
		_, isTwoWay := pairSet[rev]
		delete(pairSet, p)
		delete(pairSet, rev)
		connections = append(connections, calientConnection{pair: p, twoWay: isTwoWay})
	}
	return connections
}

func (c *CalientTL1) writePairs(ctx context.Context, pairs []model.Pair, add bool, t *Timing) error {
	for _, connection := range groupCalientPairs(pairs) {
		a, b, err := c.devicePair(connection.pair)
		if err != nil {
			return err
		}
		if err := c.writeConnection(ctx, a, b, connection.twoWay, add, t); err != nil {
			return err
		}
	}
	return nil
}

func (c *CalientTL1) writeConnection(ctx context.Context, a, b string, twoWay, add bool, t *Timing) error {
	connType, sep := "1way", ">"
	if twoWay {
		connType, sep = "2way", "-"
	}
	var cmd string
	if add {
		// On S320 FW 6.1-2a, ENT-CRS-ENH synchronously replaces conflicting cross-connects.
		cmd = fmt.Sprintf("ENT-CRS-ENH::%s,%s:::,%s,,%s;", a, b, connType, c.options.Waveband)
	} else {
		// On S320 FW 6.1-2a, DLT-CRS requires groupName,connName.
		cmd = fmt.Sprintf("DLT-CRS:::::,SYSTEM,%s%s%s;", a, sep, b)
	}
	started := time.Now()
	_, err := c.command(ctx, cmd)
	elapsed := uint64(time.Since(started))
	t.DeviceWriteRequests++
	t.ProgrammingTotalNS += elapsed
	t.ProgrammingTotalUS = t.ProgrammingTotalNS / 1000
	if add {
		t.InstallCommitNS += elapsed
		t.InstallCommitUS = t.InstallCommitNS / 1000
	} else {
		t.DeleteCommitNS += elapsed
		t.DeleteCommitUS = t.DeleteCommitNS / 1000
	}
	return err
}

func compareCalientPairs(a, b model.Pair) int {
	return cmp.Or(cmp.Compare(a.Ingress, b.Ingress), cmp.Compare(a.Egress, b.Egress))
}

func deltaPairs(previous, target map[model.Pair]struct{}, full bool) ([]model.Pair, []model.Pair) {
	del, add := []model.Pair{}, []model.Pair{}
	for p := range previous {
		if full {
			del = append(del, p)
		} else if _, ok := target[p]; !ok {
			del = append(del, p)
		}
	}
	for p := range target {
		if full {
			add = append(add, p)
		} else if _, ok := previous[p]; !ok {
			add = append(add, p)
		}
	}
	slices.SortFunc(del, compareCalientPairs)
	slices.SortFunc(add, compareCalientPairs)
	return del, add
}

// parseCalientPortPower reads the quoted S320 port record. Zero dBm is a valid
// reading. Missing fields, NONE, and non-finite values indicate no reading.
func parseCalientPortPower(response, devPort string) (hasValidOutPower bool, outPowerDBm, inPowerDBm float64) {
	prefix := `"` + devPort + ":"
	for line := range strings.SplitSeq(response, "\n") {
		fields, ok := strings.CutPrefix(strings.TrimSpace(line), prefix)
		if !ok {
			continue
		}
		fields, _, _ = strings.Cut(fields, `"`)
		for field := range strings.SplitSeq(fields, ",") {
			key, raw, _ := strings.Cut(field, "=")
			value, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
			if err != nil || math.IsNaN(value) || math.IsInf(value, 0) {
				continue
			}
			switch strings.ToUpper(strings.TrimSpace(key)) {
			case "INPWR":
				inPowerDBm = value
			case "OUTPWR":
				outPowerDBm, hasValidOutPower = value, true
			}
		}
		return hasValidOutPower, outPowerDBm, inPowerDBm
	}
	return false, 0, 0
}

func (c *CalientTL1) verifyOpticalPower(ctx context.Context, target map[model.Pair]struct{}, t *Timing) error {
	pairs := slices.SortedFunc(maps.Keys(target), compareCalientPairs)
	for _, connection := range groupCalientPairs(pairs) {
		a, b, err := c.devicePair(connection.pair)
		if err != nil {
			return err
		}
		ports := []string{a}
		if connection.twoWay {
			ports = append(ports, b)
		}
		for retries := 0; ; retries++ {
			failedPort := ""
			for _, port := range ports {
				if err := ctx.Err(); err != nil {
					return err
				}
				started := time.Now()
				response, err := c.command(ctx, fmt.Sprintf("RTRV-PORT-SUM::%s;", port))
				elapsed := uint64(time.Since(started))
				t.ReadbackUS += elapsed / 1000
				t.ProgrammingTotalNS += elapsed
				t.ProgrammingTotalUS = t.ProgrammingTotalNS / 1000
				if err != nil {
					return fmt.Errorf("CALIENT port %s power readback: %w", port, err)
				}
				if valid, _, _ := parseCalientPortPower(response, port); !valid && failedPort == "" {
					failedPort = port
				}
			}
			if failedPort == "" {
				break
			}
			if retries == c.options.MaxAutofocusRetries {
				return fmt.Errorf("CALIENT port %s has no valid output power (OUTPWR=NONE, missing, or invalid) after %d autofocus retries", failedPort, retries)
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			t.AutofocusRetries++
			if err := c.writeConnection(ctx, a, b, connection.twoWay, false, t); err != nil {
				return fmt.Errorf("CALIENT autofocus retry delete for port %s: %w", failedPort, err)
			}
			if err := c.writeConnection(ctx, a, b, connection.twoWay, true, t); err != nil {
				return fmt.Errorf("CALIENT autofocus retry install for port %s: %w", failedPort, err)
			}
			started := time.Now()
			timer := time.NewTimer(c.options.AutofocusRetryDelay)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
			}
			t.ProgrammingTotalNS += uint64(time.Since(started))
			t.ProgrammingTotalUS = t.ProgrammingTotalNS / 1000
			if err := ctx.Err(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *CalientTL1) applyGap(ctx context.Context, previous, target map[model.Pair]struct{}, strategy, transport string, gapNS uint64) (Timing, error) {
	c.mu.Lock()
	defer c.unlock()
	t := Timing{Strategy: strategy, Transport: transport}
	if c.closed || c.state.CacheStatus != "READY" || !maps.Equal(previous, c.entries) {
		return t, &TransitionError{Message: "device state must be reconciled or recovered", Code: "FAILED_PRECONDITION", Timing: t}
	}
	if c.options.Consistency == "STRICT_DEVICE" {
		start := time.Now()
		observed, err := c.readLocked(ctx)
		t.PreconditionReadbackUS = uint64(time.Since(start).Microseconds())
		if err != nil {
			return t, err
		}
		if !maps.Equal(observed, previous) {
			c.state.CacheStatus = "DRIFTED"
			c.state.DriftCount++
			return t, &TransitionError{Message: "device has drifted", Code: "FAILED_PRECONDITION", Timing: t}
		}
	}
	del, add := deltaPairs(previous, target, strategy == "FULL")
	t.DeleteEntries = uint32(len(del))
	t.InsertEntries = uint32(len(add))
	t.UnchangedEntries = uint32(len(target) - len(add))
	t.ActiveEntries = uint32(len(target))
	t.RequestedGapNS = gapNS
	t.RequestedGapUS = gapNS / 1000
	if err := c.writePairs(ctx, del, false, &t); err != nil {
		c.state.CacheStatus = "UNKNOWN"
		return t, err
	}
	if err := c.writePairs(ctx, add, true, &t); err != nil {
		c.state.CacheStatus = "UNKNOWN"
		return t, err
	}
	if gapNS > 0 {
		start := time.Now()
		timer := time.NewTimer(time.Duration(gapNS))
		select {
		case <-timer.C:
			t.ActualGapNS = uint64(time.Since(start))
		case <-ctx.Done():
			timer.Stop()
			c.state.CacheStatus = "UNKNOWN"
			return t, ctx.Err()
		}
		t.ActualGapUS = t.ActualGapNS / 1000
	}
	verifyPower := c.options.VerifyOpticalPower && len(target) > 0
	if c.options.Consistency != "CACHED_ACK" || verifyPower {
		start := time.Now()
		observed, err := c.readLocked(ctx)
		elapsed := uint64(time.Since(start))
		t.ReadbackUS = elapsed / 1000
		t.ProgrammingTotalNS += elapsed
		t.ProgrammingTotalUS = t.ProgrammingTotalNS / 1000
		if err != nil {
			return t, err
		}
		if !maps.Equal(observed, target) {
			c.state.CacheStatus = "UNKNOWN"
			return t, fmt.Errorf("write readback mismatch")
		}
		t.WriteVerification = "HARDWARE_READBACK"
	} else {
		t.WriteVerification = "ACK"
	}
	if verifyPower {
		if err := c.verifyOpticalPower(ctx, target, &t); err != nil {
			c.state.CacheStatus = "UNKNOWN"
			return t, err
		}
	}
	c.entries = maps.Clone(target)
	c.state.Generation++
	c.state.CacheStatus = "READY"
	c.state.WriteVerification = t.WriteVerification
	c.state.LastWriteAckUnixNS = uint64(time.Now().UnixNano())
	return t, nil
}

func (c *CalientTL1) Apply(ctx context.Context, previous, target map[model.Pair]struct{}, strategy, transport string, delayUS uint64) (Timing, error) {
	gap, err := ResolveGap(delayUS, 0)
	if err != nil {
		return Timing{}, err
	}
	return c.applyGap(ctx, previous, target, strategy, transport, gap)
}

func (c *CalientTL1) ApplyNS(ctx context.Context, previous, target map[model.Pair]struct{}, strategy, transport string, delayUS, guardNS uint64) (Timing, error) {
	gap, err := ResolveGap(delayUS, guardNS)
	if err != nil {
		return Timing{}, err
	}
	return c.applyGap(ctx, previous, target, strategy, transport, gap)
}
func (c *CalientTL1) Reconcile(ctx context.Context, desired map[model.Pair]struct{}) (DeviceState, map[model.Pair]struct{}, error) {
	c.mu.Lock()
	defer c.unlock()
	observed, err := c.readLocked(ctx)
	c.state.LastReconcileUnixNS = uint64(time.Now().UnixNano())
	if err == nil && (!maps.Equal(observed, desired) || !maps.Equal(observed, c.entries)) {
		c.state.CacheStatus = "DRIFTED"
		c.state.DriftCount++
	}
	return c.state, observed, err
}
func (c *CalientTL1) Recover(ctx context.Context, desired map[model.Pair]struct{}, strategy, transport string, delayUS uint64) (Timing, error) {
	c.mu.Lock()
	defer c.unlock()
	t := Timing{Strategy: strategy, Transport: transport}
	observed, err := c.readLocked(ctx)
	if err != nil {
		return t, err
	}
	del, add := deltaPairs(observed, desired, true)
	t.DeleteEntries = uint32(len(del))
	t.InsertEntries = uint32(len(add))
	t.ActiveEntries = uint32(len(desired))
	if err = c.writePairs(ctx, del, false, &t); err != nil {
		c.state.CacheStatus = "UNKNOWN"
		return t, err
	}
	if err = c.writePairs(ctx, add, true, &t); err != nil {
		c.state.CacheStatus = "UNKNOWN"
		return t, err
	}
	verified, err := c.readLocked(ctx)
	if err != nil {
		return t, err
	}
	if !maps.Equal(verified, desired) {
		c.state.CacheStatus = "UNKNOWN"
		return t, fmt.Errorf("recovery readback does not match desired state")
	}
	c.entries = maps.Clone(desired)
	c.state.CacheStatus = "READY"
	c.state.Generation++
	c.state.WriteVerification = "HARDWARE_READBACK"
	c.state.LastWriteAckUnixNS = uint64(time.Now().UnixNano())
	t.WriteVerification = "HARDWARE_READBACK"
	t.ReadbackSource = "CALIENT_TL1"
	return t, nil
}

func (c *CalientTL1) ReadOpticalTelemetry(ctx context.Context) ([]OpticalPortTelemetry, error) {
	c.mu.Lock()
	defer c.unlock()
	logicals := make([]int, 0, len(c.options.PortMap))
	for lp := range c.options.PortMap {
		logicals = append(logicals, lp)
	}
	slices.Sort(logicals)
	result := []OpticalPortTelemetry{}
	telemetryPattern := regexp.MustCompile(`(?i)::([A-Za-z0-9_.-]+).*?(?:INPWR|INPUT_POWER)=(-?[0-9.]+).*?(?:OUTPWR|OUTPUT_POWER)=(-?[0-9.]+)`)
	for _, lp := range logicals {
		devPort := c.options.PortMap[lp]
		// Calibrated on CALIENT S320 FW 6.1-2a: RTRV-PORT-SUM::<port>; returns live INPWR/OUTPWR.
		response, err := c.command(ctx, fmt.Sprintf("RTRV-PORT-SUM::%s;", devPort))
		if err != nil {
			return nil, err
		}
		for _, line := range strings.Split(response, "\n") {
			if m := s320PortSumLineRe.FindStringSubmatch(line); len(m) == 4 {
				inVal, errIn := strconv.ParseFloat(m[2], 64)
				outVal, errOut := strconv.ParseFloat(m[3], 64)
				item := OpticalPortTelemetry{Port: m[1], LogicalPort: c.byDevice[m[1]]}
				if errIn == nil {
					item.InputPowerDBm = inVal
				}
				if errOut == nil {
					item.OutputPowerDBm = outVal
				}
				if errIn == nil && errOut == nil {
					item.InsertionLossDB = inVal - outVal
				}
				result = append(result, item)
				continue
			}
			m := telemetryPattern.FindStringSubmatch(line)
			if len(m) == 0 {
				m = regexp.MustCompile(`(?i)PORT[=: ]+([A-Za-z0-9_.-]+).*?(?:INPWR|INPUT_POWER)=(-?[0-9.]+).*?(?:OUTPWR|OUTPUT_POWER)=(-?[0-9.]+)`).FindStringSubmatch(line)
			}
			if len(m) == 0 {
				continue
			}
			logical := c.byDevice[m[1]]
			in, _ := strconv.ParseFloat(m[2], 64)
			out, _ := strconv.ParseFloat(m[3], 64)
			item := OpticalPortTelemetry{Port: m[1], LogicalPort: logical, InputPowerDBm: in, OutputPowerDBm: out}
			for _, kv := range strings.Split(line, ",") {
				parts := strings.SplitN(strings.TrimSpace(kv), "=", 2)
				if len(parts) != 2 {
					continue
				}
				switch strings.ToUpper(parts[0]) {
				case "IL", "INSERTIONLOSS", "INSERTION_LOSS":
					item.InsertionLossDB, _ = strconv.ParseFloat(parts[1], 64)
				case "ALARM":
					item.Alarm = parts[1]
				case "STATE", "OPSTATE", "OPERATIONALSTATE":
					item.OperationalState = parts[1]
				}
			}
			result = append(result, item)
		}
	}
	return result, nil
}
func (c *CalientTL1) SavePreset(ctx context.Context, name string) error {
	c.mu.Lock()
	defer c.unlock()
	if name == "" {
		return fmt.Errorf("preset name is required")
	}
	_, err := c.command(ctx, fmt.Sprintf("OPR-CRSSET-SAVE::%s;", name))
	return err
}
func (c *CalientTL1) RecallPreset(ctx context.Context, name string) (Timing, error) {
	c.mu.Lock()
	defer c.unlock()
	t := Timing{Strategy: "PRESET", Transport: "NATIVE_BATCH"}
	if name == "" {
		return t, fmt.Errorf("preset name is required")
	}
	if _, err := c.command(ctx, fmt.Sprintf("OPR-CRSSET-RECALL::%s;", name)); err != nil {
		return t, err
	}
	start := time.Now()
	var response string
	var err error
	for attempt := 0; attempt < 20; attempt++ {
		response, err = c.command(ctx, "RTRV-SAVERECALL;")
		if err != nil {
			return t, err
		}
		if !strings.Contains(strings.ToUpper(response), "INPROGRESS") {
			break
		}
		timer := time.NewTimer(50 * time.Millisecond)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return t, ctx.Err()
		}
		if attempt == 19 {
			return t, fmt.Errorf("preset recall did not complete")
		}
	}
	t.ReadbackUS = uint64(time.Since(start).Microseconds())
	if strings.TrimSpace(response) == "" {
		return t, fmt.Errorf("empty preset recall completion")
	}
	observed, err := c.readLocked(ctx)
	if err == nil {
		c.entries = observed
		c.state.Generation++
		c.state.CacheStatus = "READY"
		c.state.LastVerifiedUnixNS = uint64(time.Now().UnixNano())
	}
	return t, err
}
func (c *CalientTL1) ListPresets(ctx context.Context) ([]string, error) {
	c.mu.Lock()
	defer c.unlock()
	response, err := c.command(ctx, "RTRV-CRSSET;")
	if err != nil {
		return nil, err
	}
	set := map[string]struct{}{}
	quotedRe := regexp.MustCompile(`"([A-Za-z0-9_.-]+):`)
	for _, rawLine := range strings.Split(response, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" || line == ";" {
			continue
		}
		// Standard CALIENT S320 TL1 output: "BIBULK1:136,ADMIN,13-05-17,13-35-34:\"\""
		if m := quotedRe.FindStringSubmatch(line); len(m) == 2 {
			set[m[1]] = struct{}{}
			continue
		}
		upper := strings.ToUpper(line)
		// Skip TL1 header/completion lines (e.g., "TL1AGENT ...", "M 0 COMPLD").
		if strings.HasPrefix(upper, "TL1AGENT") || strings.Contains(upper, "COMPLD") {
			continue
		}
		// Compact mock/wrapper format: "CRSSET::nightly,day;"
		if idx := strings.Index(upper, "CRSSET::"); idx >= 0 {
			rest := strings.TrimSuffix(line[idx+len("CRSSET::"):], ";")
			for _, token := range strings.Split(rest, ",") {
				token = strings.TrimSpace(token)
				if token != "" {
					set[token] = struct{}{}
				}
			}
		}
	}
	result := make([]string, 0, len(set))
	for name := range set {
		result = append(result, name)
	}
	slices.Sort(result)
	return result, nil
}
