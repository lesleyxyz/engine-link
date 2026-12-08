package main

import (
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"enginedj-eaas/discovery"
	"enginedj-eaas/server"
)

// config is the process contract of docs/bridge-api.md, read from the
// environment.
type config struct {
	bridgeURL   string // HUB_BRIDGE_URL
	bridgeToken string // HUB_BRIDGE_TOKEN

	name    string   // HUB_EDGE_NAME; "" = the computer name
	id      [16]byte // HUB_EDGE_ID; zero = random per process
	version string   // HUB_EDGE_VERSION; "" = Engine DJ's version string

	bind  netip.Addr     // HUB_EDGE_BIND; invalid = every interface
	allow []netip.Prefix // HUB_EDGE_ALLOW; empty = every client

	grpcPort, httpPort int // HUB_EDGE_PORTS; 0 = any free port
	discoveryPort      int // -1 = no discovery, 0 = any free port

	logFormat string     // HUB_EDGE_LOG: "json" or "text"
	logLevel  slog.Level // HUB_EDGE_LOG_LEVEL (extension): debug, info, warn, error

	// HUB_EDGE_CAPS_MS: the budgets sent for /search, /filters and /list
	// (the core's deadlines plus room for the rows); zero = bridge.DefaultCaps.
	searchCap, filtersCap, listCap time.Duration

	// HUB_EDGE_WRITE_BACK: keep what players write back (library.Writer)
	// and serve it on later loads; "0" turns it off (default on).
	writeBack bool
}

func loadConfig(getenv func(string) string) (config, error) {
	c := config{
		grpcPort:      server.DefaultGRPCPort,
		httpPort:      server.DefaultHTTPPort,
		discoveryPort: discovery.Port,
		logFormat:     "text",
		logLevel:      slog.LevelInfo,
		writeBack:     true,
	}
	var errs []error
	get := func(name string) string { return strings.TrimSpace(getenv(name)) }

	c.bridgeURL = get("HUB_BRIDGE_URL")
	if c.bridgeURL == "" {
		errs = append(errs, errors.New("HUB_BRIDGE_URL is required"))
	}
	c.bridgeToken = getenv("HUB_BRIDGE_TOKEN")
	if c.bridgeToken == "" {
		errs = append(errs, errors.New("HUB_BRIDGE_TOKEN is required"))
	}
	c.name = get("HUB_EDGE_NAME")
	c.version = get("HUB_EDGE_VERSION")
	if v := get("HUB_EDGE_ID"); v != "" {
		id, err := parseUUID(v)
		if err != nil {
			errs = append(errs, fmt.Errorf("HUB_EDGE_ID: %w", err))
		}
		c.id = id
	}
	if v := get("HUB_EDGE_BIND"); v != "" {
		ip, err := netip.ParseAddr(v)
		switch {
		case err != nil:
			errs = append(errs, fmt.Errorf("HUB_EDGE_BIND: %q is not an IP address", v))
		case !ip.Unmap().Is4():
			errs = append(errs, fmt.Errorf("HUB_EDGE_BIND: %q is not an IPv4 address (Engine players use IPv4)", v))
		default:
			c.bind = ip.Unmap()
		}
	}
	if v := get("HUB_EDGE_ALLOW"); v != "" {
		allow, err := parseAllow(v)
		if err != nil {
			errs = append(errs, fmt.Errorf("HUB_EDGE_ALLOW: %w", err))
		}
		c.allow = allow
	}
	if v := get("HUB_EDGE_PORTS"); v != "" {
		if err := c.parsePorts(v); err != nil {
			errs = append(errs, fmt.Errorf("HUB_EDGE_PORTS: %w", err))
		}
	}
	switch v := strings.ToLower(get("HUB_EDGE_LOG")); v {
	case "", "text":
	case "json":
		c.logFormat = "json"
	default:
		errs = append(errs, fmt.Errorf("HUB_EDGE_LOG: %q is neither json nor text", v))
	}
	if v := get("HUB_EDGE_CAPS_MS"); v != "" {
		if err := c.parseCaps(v); err != nil {
			errs = append(errs, fmt.Errorf("HUB_EDGE_CAPS_MS: %w", err))
		}
	}
	switch v := strings.ToLower(get("HUB_EDGE_WRITE_BACK")); v {
	case "", "1", "true", "on", "yes":
	case "0", "false", "off", "no":
		c.writeBack = false
	default:
		errs = append(errs, fmt.Errorf("HUB_EDGE_WRITE_BACK: %q is neither 1 nor 0", v))
	}
	if v := get("HUB_EDGE_LOG_LEVEL"); v != "" {
		if err := c.logLevel.UnmarshalText([]byte(v)); err != nil {
			errs = append(errs, fmt.Errorf("HUB_EDGE_LOG_LEVEL: %q is not debug, info, warn or error", v))
		}
	}
	return c, errors.Join(errs...)
}

// parsePorts reads "grpc,http,discovery"; an empty field keeps the
// default, 0 asks for any free port, and discovery -1 disables the beacon.
func (c *config) parsePorts(v string) error {
	fields := strings.Split(v, ",")
	if len(fields) != 3 {
		return fmt.Errorf("%q: want grpc,http,discovery", v)
	}
	targets := []*int{&c.grpcPort, &c.httpPort, &c.discoveryPort}
	for i, f := range fields {
		f = strings.TrimSpace(f)
		if f == "" {
			continue
		}
		n, err := strconv.Atoi(f)
		if err != nil || n > 65535 || n < 0 && !(i == 2 && n == -1) {
			return fmt.Errorf("%q: %q is not a port (0-65535; -1 disables discovery)", v, f)
		}
		*targets[i] = n
	}
	return nil
}

// parseCaps reads "search=3000,filters=3000,list=4000" (milliseconds);
// endpoints left out keep the default cap.
func (c *config) parseCaps(v string) error {
	targets := map[string]*time.Duration{"search": &c.searchCap, "filters": &c.filtersCap, "list": &c.listCap}
	for _, f := range strings.Split(v, ",") {
		f = strings.TrimSpace(f)
		if f == "" {
			continue
		}
		name, ms, ok := strings.Cut(f, "=")
		target := targets[strings.TrimSpace(name)]
		n, err := strconv.Atoi(strings.TrimSpace(ms))
		if !ok || target == nil || err != nil || n <= 0 || n > 120000 {
			return fmt.Errorf("%q: want search=, filters= or list= with 1-120000 ms", f)
		}
		*target = time.Duration(n) * time.Millisecond
	}
	return nil
}

// parseAllow reads comma-separated CIDRs or single addresses; host bits
// are cleared, like Python's ip_network(strict=False).
func parseAllow(v string) ([]netip.Prefix, error) {
	var out []netip.Prefix
	for _, f := range strings.Split(v, ",") {
		f = strings.TrimSpace(f)
		if f == "" {
			continue
		}
		if !strings.Contains(f, "/") {
			ip, err := netip.ParseAddr(f)
			if err != nil {
				return nil, fmt.Errorf("%q is not a CIDR or an IP address", f)
			}
			ip = ip.Unmap()
			out = append(out, netip.PrefixFrom(ip, ip.BitLen()))
			continue
		}
		p, err := netip.ParsePrefix(f)
		if err != nil {
			return nil, fmt.Errorf("%q is not a CIDR", f)
		}
		out = append(out, p.Masked())
	}
	return out, nil
}

// parseUUID accepts a UUID with or without dashes and braces.
func parseUUID(s string) ([16]byte, error) {
	var id [16]byte
	raw, err := hex.DecodeString(strings.NewReplacer("-", "", "{", "", "}", "").Replace(s))
	if err != nil || len(raw) != 16 {
		return id, fmt.Errorf("%q is not a UUID", s)
	}
	copy(id[:], raw)
	return id, nil
}
