package sharing

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Providers decide which URLs Igloo fetches data files from, so a hostile
// or compromised provider could point Igloo at services only it can reach.
// The data goes to DuckDB's Parquet reader, which shows nothing of a
// response that is not Parquet, but a request alone can do harm, such as
// one to a cloud metadata service. So file downloads never connect to
// loopback, link-local (where cloud metadata services live), unspecified,
// multicast or cloud metadata addresses (including IPv6 embedded-IPv4
// forms), checked before dialing and again on the socket as it connects,
// which also defeats DNS rebinding. Private networks stay reachable: object
// stores there are common. A provider's own endpoint, which an admin chose,
// is always allowed, as it may serve the files itself (Igloo does).

type netIPResolver interface {
	LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error)
}

// guardedDialer dials only addresses providers may send Igloo to.
type guardedDialer struct {
	dialer   net.Dialer
	resolver netIPResolver
	// dial connects to a vetted address; nil uses dialChecked. Tests replace it.
	dial func(ctx context.Context, network, addr string) (net.Conn, error)
	mu   sync.RWMutex
	// endpoints are the host:port of every provider's endpoint.
	endpoints map[string]bool
}

func newGuardedDialer() *guardedDialer {
	return &guardedDialer{
		dialer:    net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second},
		resolver:  net.DefaultResolver,
		endpoints: map[string]bool{},
	}
}

// allow exempts a provider's endpoint, as host:port.
func (g *guardedDialer) allow(hostport string) {
	g.mu.Lock()
	g.endpoints[hostport] = true
	g.mu.Unlock()
}

var (
	awsIPv6IMDS   = netip.MustParseAddr("fd00:ec2::254")
	alibabaIMDS   = netip.MustParsePrefix("100.100.100.200/32")
	thisNetworkV4 = netip.MustParsePrefix("0.0.0.0/8")
	broadcastV4   = netip.MustParseAddr("255.255.255.255")
	ipv4CompatV6  = netip.MustParsePrefix("::/96")
	nat64Prefix   = netip.MustParsePrefix("64:ff9b::/96")
	siitPrefix    = netip.MustParsePrefix("::ffff:0:0:0/96")
	sixToFour     = netip.MustParsePrefix("2002::/16")
	teredoPrefix  = netip.MustParsePrefix("2001::/32")
)

// blockedAddr reports whether file downloads may not connect to a.
func blockedAddr(a netip.Addr) bool {
	if !a.IsValid() {
		return true
	}
	a = a.WithZone("").Unmap()
	if a.IsLoopback() || a.IsLinkLocalUnicast() || a.IsLinkLocalMulticast() ||
		a.IsInterfaceLocalMulticast() || a.IsMulticast() || a.IsUnspecified() {
		return true
	}
	if a == awsIPv6IMDS || a == broadcastV4 || alibabaIMDS.Contains(a) || thisNetworkV4.Contains(a) {
		return true
	}
	if a.Is6() {
		b := a.As16()
		switch {
		case nat64Prefix.Contains(a), siitPrefix.Contains(a), ipv4CompatV6.Contains(a):
			return blockedAddr(netip.AddrFrom4([4]byte{b[12], b[13], b[14], b[15]}))
		case sixToFour.Contains(a):
			return blockedAddr(netip.AddrFrom4([4]byte{b[2], b[3], b[4], b[5]}))
		case teredoPrefix.Contains(a):
			server := netip.AddrFrom4([4]byte{b[4], b[5], b[6], b[7]})
			client := netip.AddrFrom4([4]byte{^b[12], ^b[13], ^b[14], ^b[15]})
			return blockedAddr(server) || blockedAddr(client)
		}
	}
	return false
}

// blockedIP reports whether file downloads may not connect to ip.
func blockedIP(ip net.IP) bool {
	a, ok := netip.AddrFromSlice(ip)
	if !ok {
		return true
	}
	return blockedAddr(a)
}

var errBlockedAddress = errors.New("refusing to connect to a loopback, link-local or multicast address")

func (g *guardedDialer) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	g.mu.RLock()
	exempt := g.endpoints[addr]
	g.mu.RUnlock()
	if exempt {
		return g.dialer.DialContext(ctx, network, addr)
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	var addrs []netip.Addr
	if a, err := netip.ParseAddr(strings.Trim(host, "[]")); err == nil {
		addrs = []netip.Addr{a}
	} else {
		res := g.resolver
		if res == nil {
			res = net.DefaultResolver
		}
		if addrs, err = res.LookupNetIP(ctx, "ip", host); err != nil {
			return nil, err
		}
		if len(addrs) == 0 {
			return nil, fmt.Errorf("no address for %s", host)
		}
	}
	// Refuse the entire host if any resolved address is blocked: a name
	// resolving to both a blocked and an allowed address is not trusted.
	for _, a := range addrs {
		if blockedAddr(a) {
			return nil, fmt.Errorf("%s: %w", a.WithZone("").Unmap(), errBlockedAddress)
		}
	}
	dialFn := g.dial
	if dialFn == nil {
		dialFn = g.dialChecked
	}
	var errs []error
	for _, a := range addrs {
		conn, err := dialFn(ctx, network, net.JoinHostPort(a.WithZone("").Unmap().String(), port))
		if err == nil {
			return conn, nil
		}
		errs = append(errs, err)
	}
	return nil, errors.Join(errs...)
}

// dialChecked dials addr with a socket-level Control hook re-verifying the
// peer address right before connect().
func (g *guardedDialer) dialChecked(ctx context.Context, network, addr string) (net.Conn, error) {
	d := g.dialer
	d.Control = func(_, address string, _ syscall.RawConn) error {
		ap, err := netip.ParseAddrPort(address)
		if err != nil {
			return fmt.Errorf("connecting to %s, which is not an address", address)
		}
		if blockedAddr(ap.Addr()) {
			return fmt.Errorf("%s: %w", ap.Addr().WithZone("").Unmap(), errBlockedAddress)
		}
		return nil
	}
	return d.DialContext(ctx, network, addr)
}

// newHTTPClient returns a client for providers' APIs and files that dials
// through g. It uses no proxy from the environment, which would make the
// address check moot, and follows at most a few redirects.
func newHTTPClient(g *guardedDialer) *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			DialContext:           g.DialContext,
			ForceAttemptHTTP2:     true,
			TLSHandshakeTimeout:   10 * time.Second,
			ResponseHeaderTimeout: time.Minute,
			IdleConnTimeout:       90 * time.Second,
			MaxIdleConnsPerHost:   32,
		},
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 3 {
				return errors.New("too many redirects")
			}
			// Never send the bearer token to wherever a redirect points.
			req.Header.Del("Authorization")
			return nil
		},
	}
}

// endpointHostPort returns the host:port a provider's endpoint is dialed at.
func endpointHostPort(endpoint string) string {
	u, err := url.Parse(endpoint)
	if err != nil {
		return ""
	}
	port := u.Port()
	if port == "" {
		port = "443"
		if u.Scheme == "http" {
			port = "80"
		}
	}
	return net.JoinHostPort(u.Hostname(), port)
}
