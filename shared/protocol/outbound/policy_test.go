package outbound

import (
	"context"
	"net"
	"net/netip"
	"testing"
)

func TestMemberPolicy(t *testing.T) {
	p := &Policy{Self: []string{"192.0.2.44"}}
	for _, s := range []string{"127.0.0.2", "::1", "::ffff:127.0.0.1", "192.0.2.44", "10.1.2.3", "192.168.0.1", "172.16.3.1", "169.254.169.254", "fe80::1", "fd00::42", "100.64.3.8"} {
		ep := net.JoinHostPort(s, "443")
		if _, err := p.Pin(context.Background(), ep); err == nil {
			t.Fatal(s)
		}
		if out, e := (*Policy)(nil).Pin(context.Background(), ep); e != nil || out != ep {
			t.Fatal(s)
		}
	}
	local := []net.Addr{&net.IPNet{IP: net.ParseIP("192.0.2.2").To4(), Mask: net.CIDRMask(24, 32)}}
	ips := []netip.Addr{netip.MustParseAddr("::1"), netip.MustParseAddr("192.0.2.2"), netip.MustParseAddr("192.0.2.3")}
	if _, e := p.selectAddress(ips[:2], local, "443"); e == nil {
		t.Fatal("local")
	}
	if dst, e := p.selectAddress(ips, local, "443"); e != nil || dst != "192.0.2.3:443" {
		t.Fatal(dst, e)
	}
}

func TestDirectCandidateNoResolution(t *testing.T) {
	p := &Policy{Self: []string{"192.0.2.2"}}
	for _, addr := range []string{"localhost:443", "host.test:443", "[::1]:443", "[::ffff:10.1.1.1]:443", "192.0.2.2:443"} {
		if p.CheckDialAddress(addr) != ErrDenied {
			t.Fatal(addr)
		}
	}
	if e := p.CheckDialAddress("192.0.2.3:443"); e != nil {
		t.Fatal(e)
	}
}
