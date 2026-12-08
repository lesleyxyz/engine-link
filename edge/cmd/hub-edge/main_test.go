package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"engine-link/edge/internal/fakecore"

	"enginedj-eaas/client"
)

// The test binary doubles as hub-edge: with HUB_EDGE_TEST_MAIN=1 it runs
// main instead of the tests, so the process contract is tested on a real
// child process.
func TestMain(m *testing.M) {
	if os.Getenv("HUB_EDGE_TEST_MAIN") == "1" {
		os.Exit(realMain())
	}
	os.Exit(m.Run())
}

const (
	token   = "contract-token"
	libUUID = "5fe8f859-5b7b-4884-a459-ee28e0a8afef"
)

func env(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestLoadConfig(t *testing.T) {
	base := map[string]string{"HUB_BRIDGE_URL": "http://127.0.0.1:53817", "HUB_BRIDGE_TOKEN": "t"}
	with := func(kv ...string) map[string]string {
		m := map[string]string{}
		for k, v := range base {
			m[k] = v
		}
		for i := 0; i < len(kv); i += 2 {
			m[kv[i]] = kv[i+1]
		}
		return m
	}

	c, err := loadConfig(env(base))
	if err != nil {
		t.Fatal(err)
	}
	if c.grpcPort != 50010 || c.httpPort != 50020 || c.discoveryPort != 11224 || c.logFormat != "text" ||
		c.logLevel != slog.LevelInfo || c.bind.IsValid() || len(c.allow) != 0 || c.id != ([16]byte{}) {
		t.Fatalf("defaults %+v", c)
	}

	c, err = loadConfig(env(with(
		"HUB_EDGE_NAME", " Hub ", "HUB_EDGE_ID", "{6D2A9B1E-0EAA-4C0B-9E5A-50BE0000EAA5}", "HUB_EDGE_VERSION", "1.2.3",
		"HUB_EDGE_BIND", "192.168.1.50", "HUB_EDGE_ALLOW", "192.168.1.77/24, 10.0.0.1 ,",
		"HUB_EDGE_PORTS", "0,0,-1", "HUB_EDGE_LOG", "JSON", "HUB_EDGE_LOG_LEVEL", "debug",
	)))
	if err != nil {
		t.Fatal(err)
	}
	if c.name != "Hub" || formatUUID(c.id) != "6d2a9b1e-0eaa-4c0b-9e5a-50be0000eaa5" || c.version != "1.2.3" ||
		c.bind != netip.MustParseAddr("192.168.1.50") || fmt.Sprint(c.allow) != "[192.168.1.0/24 10.0.0.1/32]" ||
		c.grpcPort != 0 || c.httpPort != 0 || c.discoveryPort != -1 || c.logFormat != "json" || c.logLevel != slog.LevelDebug {
		t.Fatalf("parsed %+v", c)
	}
	c, err = loadConfig(env(with("HUB_EDGE_CAPS_MS", "search=3000, list=4000,")))
	if err != nil || c.searchCap != 3*time.Second || c.listCap != 4*time.Second || c.filtersCap != 0 {
		t.Fatalf("caps %+v %v", c, err)
	}
	c, err = loadConfig(env(with("HUB_EDGE_PORTS", ",,-1")))
	if err != nil || c.grpcPort != 50010 || c.httpPort != 50020 || c.discoveryPort != -1 {
		t.Fatalf("partial ports %+v %v", c, err)
	}

	for _, bad := range [][]string{
		{"HUB_BRIDGE_URL", ""},
		{"HUB_BRIDGE_TOKEN", ""},
		{"HUB_EDGE_ID", "not-a-uuid"},
		{"HUB_EDGE_BIND", "::1"},
		{"HUB_EDGE_BIND", "lan"},
		{"HUB_EDGE_ALLOW", "192.168.1.0/33"},
		{"HUB_EDGE_ALLOW", "everyone"},
		{"HUB_EDGE_PORTS", "0,0"},
		{"HUB_EDGE_PORTS", "a,b,c"},
		{"HUB_EDGE_PORTS", "-1,0,0"},
		{"HUB_EDGE_PORTS", "0,0,-2"},
		{"HUB_EDGE_PORTS", "70000,0,0"},
		{"HUB_EDGE_LOG", "xml"},
		{"HUB_EDGE_LOG_LEVEL", "loud"},
		{"HUB_EDGE_CAPS_MS", "search=0"},
		{"HUB_EDGE_CAPS_MS", "media=1000"},
		{"HUB_EDGE_CAPS_MS", "search"},
	} {
		if _, err := loadConfig(env(with(bad...))); err == nil || !strings.Contains(err.Error(), bad[0]) {
			t.Errorf("%s=%q: %v", bad[0], bad[1], err)
		}
	}
}

func TestAllowlist(t *testing.T) {
	open := allowlist{}
	if !open.allows(netip.MustParseAddr("8.8.8.8")) || open.restricted() {
		t.Fatal("an empty allowlist must allow everyone")
	}
	lan := allowlist{prefixes: []netip.Prefix{netip.MustParsePrefix("192.168.1.0/24")}}
	for ip, want := range map[string]bool{
		"192.168.1.246": true, "192.168.2.1": false, "10.0.0.1": false,
		"127.0.0.1": true, "::1": true, "::ffff:192.168.1.9": true,
	} {
		if got := lan.allows(netip.MustParseAddr(ip)); got != want {
			t.Errorf("%s: %v, want %v", ip, got, want)
		}
	}
	local := []netip.Prefix{netip.MustParsePrefix("192.168.1.4/24"), netip.MustParsePrefix("10.8.0.2/16")}
	if got := lan.overlapping(local); len(got) != 1 || got[0] != local[0] {
		t.Errorf("overlapping %v", got)
	}
}

// fakeListener hands out pre-made connections.
type fakeListener struct {
	conns chan net.Conn
}

func (l *fakeListener) Accept() (net.Conn, error) {
	c, ok := <-l.conns
	if !ok {
		return nil, net.ErrClosed
	}
	return c, nil
}
func (l *fakeListener) Close() error   { return nil }
func (l *fakeListener) Addr() net.Addr { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 50010} }

type fakeConn struct {
	net.Conn
	remote net.Addr
	closed atomic.Bool
}

func (c *fakeConn) RemoteAddr() net.Addr { return c.remote }
func (c *fakeConn) LocalAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(192, 168, 1, 4), Port: 50010}
}
func (c *fakeConn) Close() error { c.closed.Store(true); return nil }

func TestAllowListenerDropsOutsiders(t *testing.T) {
	inner := &fakeListener{conns: make(chan net.Conn, 4)}
	outsider := &fakeConn{remote: &net.TCPAddr{IP: net.IPv4(10, 0, 0, 9), Port: 4000}}
	player := &fakeConn{remote: &net.TCPAddr{IP: net.IPv4(192, 168, 1, 246), Port: 51234}}
	inner.conns <- outsider
	inner.conns <- player
	close(inner.conns)
	var logs bytes.Buffer
	l := &allowListener{
		Listener: inner, allow: allowlist{prefixes: []netip.Prefix{netip.MustParsePrefix("192.168.1.0/24")}},
		log: slog.New(slog.NewTextHandler(&logs, nil)), logged: map[netip.Addr]time.Time{},
	}
	got, err := l.Accept()
	if err != nil || got != net.Conn(player) {
		t.Fatalf("accepted %v, %v", got, err)
	}
	if !outsider.closed.Load() || player.closed.Load() {
		t.Fatal("the outsider was not dropped")
	}
	if !strings.Contains(logs.String(), "10.0.0.9") {
		t.Fatalf("log %q", logs.String())
	}
	if _, err := l.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Fatal(err)
	}
}

func TestBeaconNetworks(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	if beaconNetworks(netip.Addr{}, allowlist{}, log) != nil {
		t.Fatal("no bind and no allowlist: want the server default (nil)")
	}
	loop := beaconNetworks(netip.MustParseAddr("127.0.0.1"), allowlist{}, log)
	if got := loop(); len(got) != 1 || got[0].Addr() != netip.MustParseAddr("127.0.0.1") || got[0].Bits() != 8 {
		t.Fatalf("bound to loopback: %v", got)
	}
	none := beaconNetworks(netip.MustParseAddr("127.0.0.1"), allowlist{prefixes: []netip.Prefix{netip.MustParsePrefix("192.168.77.0/24")}}, log)
	if got := none(); len(got) != 0 {
		t.Fatalf("bind outside the allowlist: %v", got)
	}
}

func TestBeaconWatch(t *testing.T) {
	var failed atomic.Bool
	var out bytes.Buffer
	inner := slog.NewTextHandler(&out, &slog.HandlerOptions{Level: slog.LevelError})
	log := slog.New(beaconWatch{Handler: inner, failed: &failed})
	log.Info("EAAS server running")
	if failed.Load() || out.Len() != 0 {
		t.Fatal("info record noted or printed")
	}
	log.Warn(beaconUnavailable, "err", "bind: address in use")
	if !failed.Load() {
		t.Fatal("beacon failure not noted")
	}
	if out.Len() != 0 {
		t.Fatal("a warning passed an error-level handler")
	}
}

// ---------------------------------------------------------------- process contract

type edgeProcess struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	lines  chan string
	stderr *syncBuffer
	exited chan error
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// startEdge runs the test binary as hub-edge. HUB_EDGE_PORTS always keeps
// it off the real EAAS ports and discovery off unless the test overrides it.
func startEdge(t *testing.T, vars map[string]string) *edgeProcess {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	ownProcessGroup(cmd)
	cmd.Env = append(os.Environ(), "HUB_EDGE_TEST_MAIN=1", "HUB_EDGE_PORTS=0,0,-1", "HUB_EDGE_BIND=127.0.0.1")
	for k, v := range vars {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	p := &edgeProcess{cmd: cmd, lines: make(chan string, 16), stderr: &syncBuffer{}, exited: make(chan error, 1)}
	var err error
	if p.stdin, err = cmd.StdinPipe(); err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = p.stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			p.lines <- sc.Text()
		}
		close(p.lines)
		p.exited <- cmd.Wait()
	}()
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
		}
		if t.Failed() {
			t.Logf("hub-edge stderr:\n%s", p.stderr.String())
		}
	})
	return p
}

var readyPattern = regexp.MustCompile(`^HUB_EDGE_READY (\{.*\})$`)

func (p *edgeProcess) ready(t *testing.T) readyLine {
	t.Helper()
	select {
	case line, ok := <-p.lines:
		if !ok {
			t.Fatalf("hub-edge exited before READY: %v\n%s", <-p.exited, p.stderr.String())
		}
		m := readyPattern.FindStringSubmatch(line)
		if m == nil {
			t.Fatalf("first stdout line %q", line)
		}
		var r readyLine
		dec := json.NewDecoder(strings.NewReader(m[1]))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&r); err != nil {
			t.Fatalf("READY payload %q: %v", m[1], err)
		}
		if want := fmt.Sprintf(`{"grpc":%d,"http":%d,"discovery":%d}`, r.GRPC, r.HTTP, r.Discovery); m[1] != want {
			t.Fatalf("READY payload %s, want the contract's form %s", m[1], want)
		}
		return r
	case <-time.After(20 * time.Second):
		t.Fatalf("no READY line\n%s", p.stderr.String())
	}
	return readyLine{}
}

func (p *edgeProcess) exit(t *testing.T, within time.Duration) int {
	t.Helper()
	for range p.lines {
		t.Error("more than one line on stdout")
	}
	select {
	case err := <-p.exited:
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			return exitErr.ExitCode()
		}
		if err != nil {
			t.Fatal(err)
		}
		return 0
	case <-time.After(within):
		t.Fatalf("hub-edge still running after %v\n%s", within, p.stderr.String())
	}
	return -1
}

func startCore(t *testing.T) *fakecore.Core {
	core := fakecore.New(token, libUUID)
	core.SetChangesHold(2 * time.Second)
	core.Push()
	core.AddTrack(fakecore.Track{Number: 1, Title: "One", Key: -1}, nil, nil, "")
	core.SetList("", []int64{1})
	core.SetPlaylists([]fakecore.Playlist{{ID: "1", Title: "Search History"}, {ID: "2", Title: "Wanted"}})
	core.Start()
	t.Cleanup(core.Close)
	return core
}

func TestProcessContract(t *testing.T) {
	core := startCore(t)
	p := startEdge(t, map[string]string{
		"HUB_BRIDGE_URL": core.URL(), "HUB_BRIDGE_TOKEN": token, "HUB_EDGE_NAME": "Contract Hub",
		"HUB_EDGE_ID": "6d2a9b1e-0eaa-4c0b-9e5a-50be0000eaa5", "HUB_EDGE_VERSION": "9.9.9", "HUB_EDGE_LOG": "json",
	})
	r := p.ready(t)
	if r.GRPC <= 0 || r.HTTP <= 0 || r.GRPC == 50010 || r.HTTP == 50020 || r.Discovery != -1 {
		t.Fatalf("ready %+v", r)
	}
	// It serves players on the announced ports.
	c, err := client.Dial("127.0.0.1:"+strconv.Itoa(r.GRPC), client.Options{DeviceID: "557a0d7b-98b3-467c-81b3-51d50587c196", HTTPPort: r.HTTP})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
	lists, err := c.Playlists(t.Context(), "")
	if err != nil || len(lists) != 2 || lists[1].Title != "Wanted" {
		t.Fatalf("%v %v", lists, err)
	}
	tracks, err := c.Tracks(t.Context(), client.CollectionRequest())
	if err != nil || len(tracks) != 1 || tracks[0].GetMetadata().GetId() != "1 "+libUUID {
		t.Fatalf("%v %v", tracks, err)
	}
	// Logs are JSON lines on stderr.
	for _, line := range strings.Split(strings.TrimSpace(p.stderr.String()), "\n") {
		if !json.Valid([]byte(line)) {
			t.Fatalf("stderr line is not JSON: %q", line)
		}
	}
	// The core closing the pipe stops the edge cleanly.
	p.stdin.Close()
	if code := p.exit(t, 10*time.Second); code != 0 {
		t.Fatalf("exit code %d\n%s", code, p.stderr.String())
	}
	if !strings.Contains(p.stderr.String(), "stdin closed") {
		t.Fatalf("stderr %s", p.stderr.String())
	}
}

func TestProcessDiscoveryOnFreePort(t *testing.T) {
	core := startCore(t)
	// Discovery port 0: a free port is picked (never 11224); with the bind
	// on loopback the beacon answers nobody on the LAN.
	p := startEdge(t, map[string]string{"HUB_BRIDGE_URL": core.URL(), "HUB_BRIDGE_TOKEN": token, "HUB_EDGE_PORTS": "0,0,0"})
	r := p.ready(t)
	if r.Discovery <= 0 || r.Discovery == 11224 {
		t.Fatalf("ready %+v", r)
	}
	p.stdin.Close()
	if code := p.exit(t, 10*time.Second); code != 0 {
		t.Fatalf("exit code %d", code)
	}
}

// TestProcessSignal stops the edge with Ctrl-Break on Windows and SIGTERM
// elsewhere, while a player holds an event stream open.
func TestProcessSignal(t *testing.T) {
	core := startCore(t)
	p := startEdge(t, map[string]string{"HUB_BRIDGE_URL": core.URL(), "HUB_BRIDGE_TOKEN": token})
	r := p.ready(t)
	c, err := client.Dial("127.0.0.1:"+strconv.Itoa(r.GRPC), client.Options{DeviceID: "557a0d7b-98b3-467c-81b3-51d50587c196", HTTPPort: r.HTTP})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	events, errs, err := c.Events(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	<-events // the stream is open
	if err := interrupt(p.cmd); err != nil {
		if runtime.GOOS == "windows" {
			t.Skipf("cannot send Ctrl-Break here: %v", err)
		}
		t.Fatal(err)
	}
	if code := p.exit(t, 10*time.Second); code != 0 {
		t.Fatalf("exit code %d\n%s", code, p.stderr.String())
	}
	// The player's stream ended the way Engine DJ ends it.
	for range events {
	}
	if err := <-errs; !strings.Contains(fmt.Sprint(err), "Server shutting down") {
		t.Fatalf("event stream ended with %v", err)
	}
}

func TestProcessFatalErrors(t *testing.T) {
	core := startCore(t)
	t.Run("invalid environment", func(t *testing.T) {
		p := startEdge(t, map[string]string{"HUB_BRIDGE_URL": core.URL(), "HUB_EDGE_PORTS": "x"})
		if code := p.exit(t, 10*time.Second); code != 2 {
			t.Fatalf("exit code %d", code)
		}
	})
	t.Run("wrong token", func(t *testing.T) {
		p := startEdge(t, map[string]string{"HUB_BRIDGE_URL": core.URL(), "HUB_BRIDGE_TOKEN": "wrong"})
		if code := p.exit(t, 10*time.Second); code != 1 {
			t.Fatalf("exit code %d", code)
		}
		if !strings.Contains(p.stderr.String(), "401") {
			t.Fatalf("stderr %s", p.stderr.String())
		}
	})
	t.Run("port taken", func(t *testing.T) {
		taken, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer taken.Close()
		port := taken.Addr().(*net.TCPAddr).Port
		p := startEdge(t, map[string]string{"HUB_BRIDGE_URL": core.URL(), "HUB_BRIDGE_TOKEN": token, "HUB_EDGE_PORTS": fmt.Sprintf("%d,0,-1", port)})
		if code := p.exit(t, 10*time.Second); code != 1 {
			t.Fatalf("exit code %d", code)
		}
	})
}

// TestRunReadyLine checks run in-process: the ports in the
// ready line accept connections at the moment it is printed.
func TestRunReadyLine(t *testing.T) {
	core := startCore(t)
	cfg, err := loadConfig(env(map[string]string{
		"HUB_BRIDGE_URL": core.URL(), "HUB_BRIDGE_TOKEN": token, "HUB_EDGE_PORTS": "0,0,-1", "HUB_EDGE_BIND": "127.0.0.1",
	}))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	out := &lineWriter{lines: make(chan string, 4)}
	done := make(chan error, 1)
	go func() { done <- run(ctx, cfg, slog.New(slog.DiscardHandler), out) }()
	var line string
	select {
	case line = <-out.lines:
	case err := <-done:
		t.Fatalf("run ended: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("no ready line")
	}
	m := readyPattern.FindStringSubmatch(strings.TrimSpace(line))
	if m == nil {
		t.Fatalf("line %q", line)
	}
	var r readyLine
	json.Unmarshal([]byte(m[1]), &r)
	for _, port := range []int{r.GRPC, r.HTTP} {
		conn, err := net.DialTimeout("tcp4", "127.0.0.1:"+strconv.Itoa(port), time.Second)
		if err != nil {
			t.Fatalf("port %d: %v", port, err)
		}
		conn.Close()
	}
	res, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/ping", r.HTTP))
	if err != nil || res.StatusCode != http.StatusOK {
		t.Fatalf("ping: %v %v", res, err)
	}
	res.Body.Close()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("run did not stop")
	}
}

type lineWriter struct{ lines chan string }

func (w *lineWriter) Write(p []byte) (int, error) {
	w.lines <- string(p)
	return len(p), nil
}
