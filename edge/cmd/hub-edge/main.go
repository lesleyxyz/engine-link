// Command hub-edge is the Engine-facing half of the SC Live 4 Discovery
// Hub. It speaks EAAS to Engine OS players (UDP discovery 11224, the gRPC
// library service on 50010, the HTTP file server on 50020) with the
// enginedj-eaas server and answers every library call from the hub's
// Python core over the bridge API (docs/bridge-api.md).
//
// The core starts it with this environment (the process contract):
//
//	HUB_BRIDGE_URL      the core's bridge, e.g. http://127.0.0.1:53817 (required)
//	HUB_BRIDGE_TOKEN    bearer token for every bridge call (required)
//	HUB_EDGE_NAME       announced host name (default: the computer name)
//	HUB_EDGE_ID         announced source UUID; keep it stable across restarts
//	HUB_EDGE_VERSION    announced software version
//	HUB_EDGE_BIND       IPv4 address to serve on (default: every interface)
//	HUB_EDGE_ALLOW      comma-separated CIDRs of allowed clients (default:
//	                    everyone); loopback is always allowed
//	HUB_EDGE_PORTS      grpc,http,discovery for tests, e.g. 0,0,-1
//	                    (0 = any free port, -1 = no discovery)
//	HUB_EDGE_LOG        json or text (default text); logs go to stderr
//	HUB_EDGE_LOG_LEVEL  debug, info, warn or error (default info; an
//	                    extension, not part of the contract)
//	HUB_EDGE_WRITE_BACK 1 (default) keeps what players write back (beat
//	                    grids, waveforms, cues, loops, analysed BPM/key)
//	                    through the core and serves it on later loads; 0 off
//
// Once serving it prints exactly one line to stdout,
//
//	HUB_EDGE_READY {"grpc":50010,"http":50020,"discovery":11224}
//
// with the bound ports (discovery is -1 when disabled or when its port
// could not be bound). It shuts down gracefully on SIGTERM, Ctrl-C or
// Ctrl-Break, and when stdin (a pipe from the core) reaches EOF; it exits
// non-zero on a fatal error (2 for an invalid environment).
package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"engine-link/edge/backend"
	"engine-link/edge/bridge"

	"enginedj-eaas/library"
	"enginedj-eaas/server"
)

const (
	edgeVersion = "0.1.0"
	// startupTimeout bounds the wait for the core's first GET /info.
	startupTimeout = 15 * time.Second
)

func main() {
	os.Exit(realMain())
}

func realMain() int {
	cfg, err := loadConfig(os.Getenv)
	logger := newLogger(cfg.logFormat, cfg.logLevel, os.Stderr)
	if err != nil {
		logger.Error("invalid environment", "err", err)
		return 2
	}
	// os.Interrupt covers Ctrl-C and Ctrl-Break on Windows; SIGTERM also
	// covers the console close, logoff and shutdown events there.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if stdinIsPipe(os.Stdin) {
		go func() {
			io.Copy(io.Discard, os.Stdin)
			logger.Info("stdin closed; shutting down")
			cancel()
		}()
	}
	if err := run(ctx, cfg, logger, os.Stdout); err != nil {
		logger.Error("hub-edge failed", "err", err)
		return 1
	}
	logger.Info("hub-edge stopped")
	return 0
}

// run serves players until ctx ends. It returns nil after a graceful
// shutdown and an error when the edge cannot start or the server fails.
func run(ctx context.Context, cfg config, logger *slog.Logger, stdout io.Writer) error {
	logger.Info("hub-edge starting", "version", edgeVersion, "bridge", cfg.bridgeURL,
		"bind", addrOrAll(cfg), "allow", fmt.Sprint(cfg.allow),
		"grpc_port", cfg.grpcPort, "http_port", cfg.httpPort, "discovery_port", cfg.discoveryPort,
		"write_back", cfg.writeBack)
	caps := bridge.Caps{Search: cfg.searchCap, Filters: cfg.filtersCap, List: cfg.listCap}
	core, err := bridge.New(cfg.bridgeURL, cfg.bridgeToken, bridge.Options{UserAgent: "hub-edge/" + edgeVersion, Caps: caps})
	if err != nil {
		return err
	}
	lib := backend.New(core, backend.Options{Logger: logger, WriteBack: cfg.writeBack})
	info, err := waitForCore(ctx, lib, logger)
	if err != nil {
		if ctx.Err() != nil {
			return nil // asked to stop while waiting
		}
		return err
	}
	logger.Info("core reachable", "library_uuid", info.ID, "library", info.Name)
	if cfg.id == ([16]byte{}) {
		logger.Warn("HUB_EDGE_ID is not set: players will see a new library on every start")
	}

	allow := allowlist{prefixes: cfg.allow}
	if !allow.restricted() {
		logger.Warn("HUB_EDGE_ALLOW is empty: every client on the network is allowed")
	}
	grpcLn, err := listen(cfg.bind, cfg.grpcPort, allow, logger)
	if err != nil {
		return fmt.Errorf("gRPC listener: %w", err)
	}
	defer grpcLn.Close()
	httpLn, err := listen(cfg.bind, cfg.httpPort, allow, logger)
	if err != nil {
		return fmt.Errorf("HTTP listener: %w", err)
	}
	defer httpLn.Close()
	discoveryPort := cfg.discoveryPort
	if discoveryPort == 0 {
		if discoveryPort, err = freeUDPPort(cfg.bind); err != nil {
			return err
		}
	}

	// With write-back the server also gets a library.Writer (PutEvents).
	var players library.Library = lib
	if cfg.writeBack {
		players = backend.WriteBack{Backend: lib}
	}
	var beaconFailed atomic.Bool
	srv, err := server.New(server.Config{
		Library:       players,
		ID:            cfg.id,
		Name:          cfg.name,
		Version:       cfg.version,
		GRPCPort:      tcpPort(grpcLn.Addr()),
		HTTPPort:      tcpPort(httpLn.Addr()),
		DiscoveryPort: discoveryPort,
		Networks:      beaconNetworks(cfg.bind, allow, logger),
		Compat: server.Compat{
			// Players show Engine DJ's "8B" for an unknown key otherwise.
			BlankUnknownKey: true,
			// Players send key filters back as the Camelot names
			// GetSearchFilters listed, and cannot open an empty BPM entry.
			FixPlayerFilters: true,
			// A player reconnecting after a network drop gets its event
			// stream back at once instead of "Device id was already
			// registered" until the dead stream is noticed.
			ReplaceDuplicateDeviceStreams: true,
		},
		Logger: slog.New(beaconWatch{Handler: logger.Handler(), failed: &beaconFailed}),
	})
	if err != nil {
		return err
	}
	served := make(chan error, 1)
	go func() { served <- srv.ServeListeners(ctx, grpcLn, httpLn) }()
	select {
	case <-srv.Ready():
	case err := <-served:
		if err == nil && ctx.Err() == nil {
			err = errors.New("the server stopped before it was ready")
		}
		return err
	}

	grpcAddr, httpAddr := srv.Addrs()
	ready := readyLine{GRPC: tcpPort(grpcAddr), HTTP: tcpPort(httpAddr), Discovery: discoveryPort}
	if beaconFailed.Load() {
		ready.Discovery = -1
	}
	line, _ := json.Marshal(ready)
	if _, err := fmt.Fprintf(stdout, "HUB_EDGE_READY %s\n", line); err != nil {
		logger.Warn("could not print the ready line", "err", err)
	}
	logger.Info("serving players", "grpc", grpcAddr.String(), "http", httpAddr.String(), "discovery", ready.Discovery,
		"name", cfg.name, "source_id", formatUUID(cfg.id))
	return <-served
}

// readyLine is the HUB_EDGE_READY payload (field order as in the contract).
type readyLine struct {
	GRPC      int `json:"grpc"`
	HTTP      int `json:"http"`
	Discovery int `json:"discovery"`
}

// waitForCore asks the core for its identity until it answers, the
// startup timeout passes, or the answer can never succeed (wrong token,
// invalid library uuid).
func waitForCore(ctx context.Context, lib *backend.Backend, logger *slog.Logger) (library.Info, error) {
	deadline := time.Now().Add(startupTimeout)
	delay := 100 * time.Millisecond
	for attempt := 1; ; attempt++ {
		info, err := lib.Refresh(ctx)
		switch {
		case err == nil:
			return info, nil
		case ctx.Err() != nil:
			return library.Info{}, ctx.Err()
		case errors.Is(err, bridge.ErrUnauthorized), errors.Is(err, backend.ErrInvalidLibraryUUID):
			return library.Info{}, fmt.Errorf("the core refused GET /info: %w", err)
		case time.Now().Add(delay).After(deadline):
			return library.Info{}, fmt.Errorf("the core did not answer GET /info within %v: %w", startupTimeout, err)
		}
		if attempt == 1 {
			logger.Warn("waiting for the core", "err", err)
		}
		t := time.NewTimer(delay)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return library.Info{}, ctx.Err()
		}
		delay = min(delay*2, 2*time.Second)
	}
}

// stdinIsPipe reports whether stdin is a pipe (or socket) whose EOF means
// the parent is gone. A console or the null device is not watched: the
// null device would read EOF at once.
func stdinIsPipe(f *os.File) bool {
	fi, err := f.Stat()
	if err != nil {
		return false
	}
	return fi.Mode()&(os.ModeNamedPipe|os.ModeSocket) != 0
}

func newLogger(format string, level slog.Level, w io.Writer) *slog.Logger {
	opts := &slog.HandlerOptions{Level: level}
	if format == "json" {
		return slog.New(slog.NewJSONHandler(w, opts))
	}
	return slog.New(slog.NewTextHandler(w, opts))
}

// beaconWatch passes the server's log through and notes its "discovery
// beacon unavailable" warning: the server reports a beacon that could not
// bind only through its log, and the ready line must not claim a port that
// is not served.
type beaconWatch struct {
	slog.Handler
	failed *atomic.Bool
}

const beaconUnavailable = "discovery beacon unavailable"

func (h beaconWatch) Enabled(ctx context.Context, level slog.Level) bool {
	return level >= slog.LevelWarn || h.Handler.Enabled(ctx, level)
}

func (h beaconWatch) Handle(ctx context.Context, r slog.Record) error {
	if r.Message == beaconUnavailable {
		h.failed.Store(true)
	}
	if !h.Handler.Enabled(ctx, r.Level) {
		return nil
	}
	return h.Handler.Handle(ctx, r)
}

func (h beaconWatch) WithAttrs(attrs []slog.Attr) slog.Handler {
	return beaconWatch{Handler: h.Handler.WithAttrs(attrs), failed: h.failed}
}

func (h beaconWatch) WithGroup(name string) slog.Handler {
	return beaconWatch{Handler: h.Handler.WithGroup(name), failed: h.failed}
}

func addrOrAll(c config) string {
	if c.bind.IsValid() {
		return c.bind.String()
	}
	return "0.0.0.0"
}

func formatUUID(id [16]byte) string {
	if id == ([16]byte{}) {
		return "(random)"
	}
	h := hex.EncodeToString(id[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}
