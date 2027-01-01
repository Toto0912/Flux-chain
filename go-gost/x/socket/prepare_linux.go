package socket

import (
	"errors"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/go-gost/x/config"
	"golang.org/x/sys/unix"
	"net"
	"net/netip"
	"strings"
)

// Test bind without listen. The active generation may still own this exact
// socket. It must remain online until the handoff has been approved.
func (r *runtimeEngine) CheckPorts(c wire.ResourceCommand) error {
	if c.Scope.Object.Engine == "nftables" {
		return nil
	}
	if c.Bundle == nil {
		return wire.ErrInvalid
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, s := range c.Bundle.Services {
		network := wire.ListenNetwork(s.Listener.Type)
		udp := network == "udp"
		own := false
		for _, prev := range config.Global().Services {
			if prev == nil || prev.Listener == nil || !strings.HasPrefix(r.active[prev.Name], c.Scope.Owner.Key()+"/") {
				continue
			}
			if network == wire.ListenNetwork(prev.Listener.Type) && listenOverlap(prev.Addr, s.Addr) {
				own = true
				break
			}
		}
		if !own {
			if e := available(s.Addr, udp); e != nil {
				switch {
				case errors.Is(e, unix.EADDRINUSE):
					return &wire.ListenFailure{Code: wire.AddressInUse, Network: network}
				case errors.Is(e, unix.EADDRNOTAVAIL):
					return &wire.ListenFailure{Code: wire.AddressUnavailable, Network: network}
				case errors.Is(e, unix.EACCES):
					return &wire.ListenFailure{Code: wire.ListenDenied, Network: network}
				}
				return e
			}
		}
	}
	return nil
}

// A wildcard on the old or new socket can make a real test bind fail
// against our own service. Distinct concrete IPs must still be checked.
func listenOverlap(old, next string) bool {
	a, p, err := net.SplitHostPort(old)
	b, q, other := net.SplitHostPort(next)
	if err != nil || other != nil || p != q {
		return false
	}
	if a == b || a == "" || b == "" {
		return true
	}
	left, err := netip.ParseAddr(a)
	right, other := netip.ParseAddr(b)
	if err != nil || other != nil {
		return false
	}
	left, right = left.Unmap(), right.Unmap()
	// The IPv6 wildcard uses the dual-stack listener. IPv4 listeners use
	// the v4-only network and do not claim concrete IPv6 addresses.
	if left == netip.IPv6Unspecified() || right == netip.IPv6Unspecified() {
		return true
	}
	return left == right || left.Is4() && right.Is4() && (left.IsUnspecified() || right.IsUnspecified())
}

func available(listen string, udp bool) error {
	a, e := net.ResolveTCPAddr("tcp", listen)
	if e != nil {
		return e
	}
	af, kind := unix.AF_INET6, unix.SOCK_STREAM
	if udp {
		kind = unix.SOCK_DGRAM
	}
	var endpoint unix.Sockaddr
	if ip := a.IP.To4(); ip != nil {
		af = unix.AF_INET
		v := &unix.SockaddrInet4{Port: a.Port}
		copy(v.Addr[:], ip)
		endpoint = v
	} else {
		v := &unix.SockaddrInet6{Port: a.Port}
		copy(v.Addr[:], a.IP.To16())
		if a.Zone != "" {
			idx, err := net.InterfaceByName(a.Zone)
			if err != nil {
				return err
			}
			v.ZoneId = uint32(idx.Index)
		}
		endpoint = v
	}
	fd, e := unix.Socket(af, kind|unix.SOCK_CLOEXEC, 0)
	if e != nil {
		if af == unix.AF_INET6 && (a.IP == nil || a.IP.IsUnspecified()) && errors.Is(e, unix.EAFNOSUPPORT) {
			_, port, _ := net.SplitHostPort(listen)
			return available("0.0.0.0:"+port, udp)
		}
		return e
	}
	defer unix.Close(fd)
	if !udp {
		if e = unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_REUSEADDR, 1); e != nil {
			return e
		}
	}
	if af == unix.AF_INET6 {
		if e = unix.SetsockoptInt(fd, unix.IPPROTO_IPV6, unix.IPV6_V6ONLY, 0); e != nil {
			return e
		}
	}
	return unix.Bind(fd, endpoint)
}
