package sharing

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"
)

type fakeNetIPResolver struct {
	answers map[string][]netip.Addr
}

func (r *fakeNetIPResolver) LookupNetIP(_ context.Context, _, host string) ([]netip.Addr, error) {
	if addrs, ok := r.answers[host]; ok {
		return addrs, nil
	}
	return nil, &net.DNSError{Err: "no such host", Name: host, IsNotFound: true}
}

func TestBlockedAddrEmbeddedAndMetadata(t *testing.T) {
	blocked := []string{
		// Loopback, link-local, unspecified, broadcast, multicast.
		"127.0.0.1", "127.255.0.1", "::1", "::ffff:127.0.0.1",
		"169.254.169.254", "::ffff:169.254.169.254", "fe80::1", "fe80::1%en0",
		"0.0.0.0", "0.1.2.3", "::", "224.0.0.1", "ff02::1", "255.255.255.255",
		// Cloud metadata endpoints (AWS IPv6 + Alibaba).
		"fd00:ec2::254", "fd00:ec2::254%en0", "100.100.100.200", "::ffff:100.100.100.200",
		// NAT64 (64:ff9b::/96) wrapping loopback, link-local IMDS, Alibaba IMDS.
		"64:ff9b::7f00:1", "64:ff9b::a9fe:a9fe", "64:ff9b::6464:64c8",
		// 6to4 (2002::/16) wrapping loopback, link-local IMDS, Alibaba IMDS.
		"2002:7f00:1::1", "2002:a9fe:a9fe::1", "2002:6464:64c8::1",
		// SIIT IPv4-translated (::ffff:0:0:0/96).
		"::ffff:0:7f00:1", "::ffff:0:a9fe:a9fe", "::ffff:0:6464:64c8",
		// IPv4-compatible IPv6 (::/96).
		"::127.0.0.1", "::169.254.169.254", "::100.100.100.200",
		// Teredo (2001::/32): obfuscated client (~IPv4) or server IPv4.
		"2001::1",                     // server = 0.0.0.0
		"2001:0:4136:e378::80ff:fffe", // client = 127.0.0.1
		"2001:0:4136:e378::5601:5601", // client = 169.254.169.254
		"2001:0:4136:e378::9b9b:9b37", // client = 100.100.100.200
		"2001:0:7f00:1::f7f7:f7f7",    // server = 127.0.0.1, client = 8.8.8.8
		"2001:0:a9fe:a9fe::f7f7:f7f7", // server = 169.254.169.254
		"2001:0:6464:64c8::f7f7:f7f7", // server = 100.100.100.200
	}
	for _, s := range blocked {
		a := netip.MustParseAddr(s)
		if !blockedAddr(a) {
			t.Errorf("%s was allowed, want blocked", s)
		}
	}

	// Private VPC networks and public addresses remain allowed for sharing file downloads.
	allowed := []string{
		"8.8.8.8", "52.216.1.1", "2600:1f18::1",
		"10.0.0.5", "192.168.1.1", "172.20.0.3",
		"64:ff9b::808:808", "64:ff9b::a00:5",
		"2002:0808:0808::1",
		"::ffff:0:808:808",
		"2001:0:0808:0808::f7f7:f7f7", // server = 8.8.8.8, client = 8.8.8.8
	}
	for _, s := range allowed {
		a := netip.MustParseAddr(s)
		if blockedAddr(a) {
			t.Errorf("%s was blocked, want allowed", s)
		}
	}
	if !blockedAddr(netip.Addr{}) {
		t.Error("invalid zero netip.Addr was allowed")
	}
}

func TestGuardedDialerRejectsMixedHost(t *testing.T) {
	g := newGuardedDialer()
	g.resolver = &fakeNetIPResolver{
		answers: map[string][]netip.Addr{
			"mixed-imds.example":    {netip.MustParseAddr("93.184.215.14"), netip.MustParseAddr("169.254.169.254")},
			"mixed-alibaba.example": {netip.MustParseAddr("10.0.0.5"), netip.MustParseAddr("100.100.100.200")},
			"mixed-nat64.example":   {netip.MustParseAddr("93.184.215.14"), netip.MustParseAddr("64:ff9b::7f00:1")},
		},
	}
	var dialed []string
	g.dial = func(_ context.Context, _, addr string) (net.Conn, error) {
		dialed = append(dialed, addr)
		return nil, errors.New("should never dial")
	}
	ctx := context.Background()
	for _, host := range []string{"mixed-imds.example:443", "mixed-alibaba.example:443", "mixed-nat64.example:443"} {
		if _, err := g.DialContext(ctx, "tcp", host); !errors.Is(err, errBlockedAddress) {
			t.Errorf("DialContext(%s): got %v, want errBlockedAddress", host, err)
		}
	}
	if len(dialed) != 0 {
		t.Errorf("mixed hosts dialed %v despite having a blocked address", dialed)
	}
}

func TestGuardedDialerSocketControlReverifies(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close() //nolint:errcheck
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()

	g := newGuardedDialer()
	if _, err := g.dialChecked(context.Background(), "tcp", ln.Addr().String()); !errors.Is(err, errBlockedAddress) {
		t.Fatalf("dialChecked to loopback: got %v, want errBlockedAddress from net.Dialer.Control", err)
	}
}
