package main

import (
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"strconv"
	"sync"
	"time"

	"enginedj-eaas/discovery"
)

// allowlist is server.allow_clients: empty allows everyone; otherwise
// only the listed networks, plus loopback so that health checks and tools
// on this computer keep working (as the Python edge did).
type allowlist struct {
	prefixes []netip.Prefix
}

func (a allowlist) restricted() bool { return len(a.prefixes) > 0 }

func (a allowlist) allows(ip netip.Addr) bool {
	if !a.restricted() {
		return true
	}
	ip = ip.Unmap()
	if ip.IsLoopback() {
		return true
	}
	for _, p := range a.prefixes {
		if p.Contains(ip) {
			return true
		}
	}
	return false
}

// overlapping keeps the local prefixes that reach an allowed network.
func (a allowlist) overlapping(local []netip.Prefix) []netip.Prefix {
	if !a.restricted() {
		return local
	}
	var out []netip.Prefix
	for _, l := range local {
		for _, p := range a.prefixes {
			if l.Overlaps(p) {
				out = append(out, l)
				break
			}
		}
	}
	return out
}

// listen opens a TCP listener on bind:port (every IPv4 interface when bind
// is invalid, like the server's own Serve) that drops connections from
// clients the allowlist refuses.
func listen(bind netip.Addr, port int, allow allowlist, logger *slog.Logger) (net.Listener, error) {
	host := ""
	if bind.IsValid() {
		host = bind.String()
	}
	ln, err := net.Listen("tcp4", net.JoinHostPort(host, strconv.Itoa(port)))
	if err != nil {
		return nil, err
	}
	if !allow.restricted() {
		return ln, nil
	}
	return &allowListener{Listener: ln, allow: allow, log: logger, logged: map[netip.Addr]time.Time{}}, nil
}

// allowListener accepts only allowed clients; the others are disconnected
// at once (and logged at most once a minute per address).
type allowListener struct {
	net.Listener
	allow  allowlist
	log    *slog.Logger
	mu     sync.Mutex
	logged map[netip.Addr]time.Time
}

func (l *allowListener) Accept() (net.Conn, error) {
	for {
		conn, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		remote, perr := netip.ParseAddrPort(conn.RemoteAddr().String())
		if perr == nil && l.allow.allows(remote.Addr()) {
			return conn, nil
		}
		conn.Close()
		l.refused(remote.Addr(), conn.LocalAddr())
	}
}

func (l *allowListener) refused(ip netip.Addr, local net.Addr) {
	l.mu.Lock()
	now := time.Now()
	last, seen := l.logged[ip]
	report := !seen || now.Sub(last) > time.Minute
	if report {
		if len(l.logged) >= 1024 {
			for k, t := range l.logged {
				if now.Sub(t) > time.Minute {
					delete(l.logged, k)
				}
			}
		}
		l.logged[ip] = now
	}
	l.mu.Unlock()
	if report {
		l.log.Warn("refused a client outside HUB_EDGE_ALLOW", "client", ip, "listener", local)
	}
}

// beaconNetworks is server.Config.Networks: the local prefixes the
// discovery beacon answers (and whose address it announces). With a bind
// address only that address's prefix; with an allowlist only the
// interfaces that reach an allowed network; nil (every LAN interface)
// otherwise.
func beaconNetworks(bind netip.Addr, allow allowlist, logger *slog.Logger) func() []netip.Prefix {
	var local func() []netip.Prefix
	switch {
	case bind.IsValid() && !bind.IsUnspecified():
		local = cachedPrefixes(5*time.Second, func() []netip.Prefix {
			if p, ok := interfacePrefix(bind); ok {
				return []netip.Prefix{p}
			}
			return nil
		})
	case allow.restricted():
		local = discovery.CachedInterfacePrefixes(5 * time.Second)
	default:
		return nil
	}
	var warned sync.Once
	return func() []netip.Prefix {
		out := allow.overlapping(local())
		if len(out) == 0 {
			warned.Do(func() {
				logger.Warn("discovery answers nobody: no local network matches HUB_EDGE_BIND/HUB_EDGE_ALLOW", "bind", bind, "allow", allow.prefixes)
			})
		}
		return out
	}
}

// interfacePrefix finds the prefix of the interface address ip.
func interfacePrefix(ip netip.Addr) (netip.Prefix, bool) {
	ifaces, err := net.Interfaces()
	if err != nil {
		return netip.Prefix{}, false
	}
	for _, iface := range ifaces {
		addrs, err := iface.Addrs()
		if err != nil {
			continue
		}
		for _, a := range addrs {
			ipnet, ok := a.(*net.IPNet)
			if !ok {
				continue
			}
			addr, ok := netip.AddrFromSlice(ipnet.IP)
			if !ok || addr.Unmap() != ip {
				continue
			}
			ones, _ := ipnet.Mask.Size()
			if addr.Unmap().Is4() && ones > 32 {
				ones -= 96
			}
			return netip.PrefixFrom(ip, ones), true
		}
	}
	return netip.Prefix{}, false
}

func cachedPrefixes(refresh time.Duration, read func() []netip.Prefix) func() []netip.Prefix {
	var (
		mu      sync.Mutex
		cached  []netip.Prefix
		expires time.Time
	)
	return func() []netip.Prefix {
		mu.Lock()
		defer mu.Unlock()
		if now := time.Now(); now.After(expires) {
			cached, expires = read(), now.Add(refresh)
		}
		return cached
	}
}

// freeUDPPort picks a free UDP port for the beacon when HUB_EDGE_PORTS asks
// for discovery port 0: the server treats 0 as the default 11224.
func freeUDPPort(bind netip.Addr) (int, error) {
	host := "0.0.0.0"
	if bind.IsValid() {
		host = bind.String()
	}
	pc, err := net.ListenPacket("udp4", net.JoinHostPort(host, "0"))
	if err != nil {
		return 0, fmt.Errorf("picking a discovery port: %w", err)
	}
	defer pc.Close()
	return pc.LocalAddr().(*net.UDPAddr).Port, nil
}

func tcpPort(a net.Addr) int {
	if t, ok := a.(*net.TCPAddr); ok {
		return t.Port
	}
	return 0
}
