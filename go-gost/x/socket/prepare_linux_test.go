package socket

import (
	"errors"
	"net"
	"testing"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
	"golang.org/x/sys/unix"
)

func TestCandidateProbeRespectsPortOwners(t *testing.T) {
	for _, udp := range []bool{false, true} {
		var addr string
		var release func() error
		if udp {
			c, e := net.ListenPacket("udp4", "127.0.0.1:0")
			if e != nil {
				t.Fatal(e)
			}
			addr, release = c.LocalAddr().String(), c.Close
		} else {
			c, e := net.Listen("tcp4", "127.0.0.1:0")
			if e != nil {
				t.Fatal(e)
			}
			addr, release = c.Addr().String(), c.Close
		}
		network := "tcp"
		if udp {
			network = "udp"
		}
		cmd := wire.ResourceCommand{Bundle: &wire.Bundle{Services: []gost.ServiceConfig{{Addr: addr, Listener: &gost.ListenerConfig{Type: network}}}}}
		var engine runtimeEngine
		var failure *wire.ListenFailure
		err := engine.CheckPorts(cmd)
		if !errors.Is(err, wire.ErrListen) || !errors.As(err, &failure) || failure.Network != network || failure.Code != wire.AddressInUse {
			t.Fatalf("unexpected refusal: %#v", err)
		}
		cmd.Scope.Object.Engine = "nftables"
		if err = engine.CheckPorts(cmd); err != nil {
			t.Fatal(err)
		}
		e := available(addr, udp)
		if err := release(); err != nil {
			t.Fatal(err)
		}
		if !errors.Is(e, unix.EADDRINUSE) {
			t.Fatal(udp, e)
		}
		for i := 0; i < 2; i++ {
			if e = available(addr, udp); e != nil {
				t.Fatal(udp, i, e)
			}
		}
	}
}

func TestListenerOverlapDuringHandoff(t *testing.T) {
	for _, tc := range []struct {
		a, b    string
		overlap bool
	}{
		{"192.0.2.1:90", "192.0.2.2:90", false},
		{"192.0.2.1:90", "[::ffff:192.0.2.1]:90", true},
		{"192.0.2.1:90", "[2001:db8::1]:90", false},
		{"192.0.2.1:90", "192.0.2.1:91", false},
		{"192.0.2.1:90", "0.0.0.0:90", true},
		{"0.0.0.0:90", "[2001:db8::1]:90", false},
		{":90", "192.0.2.1:90", true},
		{"[::]:90", "192.0.2.1:90", true},
		{"[2001:db8::1]:90", "[2001:0db8:0:0::1]:90", true},
		{"[2001:db8::1]:90", "[2001:db8::2]:90", false},
	} {
		if listenOverlap(tc.a, tc.b) != tc.overlap || listenOverlap(tc.b, tc.a) != tc.overlap {
			t.Errorf("unexpected overlap for %s and %s", tc.a, tc.b)
		}
	}
}
