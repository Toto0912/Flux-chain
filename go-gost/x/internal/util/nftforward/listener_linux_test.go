//go:build linux

package nftforward

import (
	"errors"
	"golang.org/x/sys/unix"
	"net"
	"strconv"
	"testing"
)

func TestHostPortConflict(t *testing.T) {
	backend := &LinuxNetlinkBackend{}
	for _, tc := range []struct {
		family  int
		ip, any string
	}{{4, "127.0.0.1", "0.0.0.0"}, {6, "::1", "::"}} {
		suffix := strconv.Itoa(tc.family)
		tcp, err := net.Listen("tcp"+suffix, net.JoinHostPort(tc.ip, "0"))
		if err != nil {
			if tc.family == 6 && (errors.Is(err, unix.EAFNOSUPPORT) || errors.Is(err, unix.EADDRNOTAVAIL)) {
				continue
			}
			t.Fatal(err)
		}
		defer tcp.Close()
		item := PlanItem{Transport: "tcp", Family: tc.family, Listen: EndpointAddr{IP: tc.any, Port: tcp.Addr().(*net.TCPAddr).Port}}
		if err = backend.checkHostPort(item); !errors.Is(err, unix.EADDRINUSE) {
			t.Fatalf("missed TCP%d listener %v", tc.family, err)
		}
		if tc.family == 4 {
			item.Listen.IP = "127.0.0.2"
			if err = backend.checkHostPort(item); err != nil {
				t.Fatal("unrelated address", err)
			}
		}
		item.Listen.IP = tc.ip
		if err = backend.checkHostPort(item); !errors.Is(err, unix.EADDRINUSE) {
			t.Fatal("missed exact bind", err)
		}
		tcp.Close()
		if err = backend.checkHostPort(item); err != nil {
			t.Fatal("not reusable", err)
		}
		udp, err := net.ListenUDP("udp"+suffix, &net.UDPAddr{IP: net.ParseIP(tc.ip)})
		if err != nil {
			t.Fatal(err)
		}
		defer udp.Close()
		item.Transport = "udp"
		item.Listen.Port = udp.LocalAddr().(*net.UDPAddr).Port
		if err = backend.checkHostPort(item); !errors.Is(err, unix.EADDRINUSE) {
			t.Fatalf("missed UDP%d listener %v", tc.family, err)
		}
		client, err := net.DialUDP("udp"+suffix, nil, udp.LocalAddr().(*net.UDPAddr))
		if err != nil {
			t.Fatal(err)
		}
		defer client.Close()
		item.Listen.Port = client.LocalAddr().(*net.UDPAddr).Port
		if err = backend.checkHostPort(item); err != nil {
			t.Fatalf("connected UDP%d confused with listener: %v", tc.family, err)
		}
	}
}
