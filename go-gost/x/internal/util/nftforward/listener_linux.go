//go:build linux

package nftforward

import (
	"errors"
	"fmt"
	"net/netip"

	"github.com/vishvananda/netlink"
	"golang.org/x/sys/unix"
)

// NAT does not own a listening socket. Check the kernel's actual wildcard,
// dual-stack and address exclusivity rules before a new mapping can shadow
// an unrelated host service. Never listen, accept traffic or keep an FD.
func (*LinuxNetlinkBackend) checkHostPort(it PlanItem) error {
	if it.Listen.Port < 1 || it.Listen.Port > 65535 {
		return fmt.Errorf("invalid listener port")
	}
	addr := NormalizeAddr(it.Listen.IP)
	if addr == "" || addr == "::" || addr == "0.0.0.0" {
		if it.Family == 6 {
			addr = "::"
		} else {
			addr = "0.0.0.0"
		}
	}
	ip, err := netip.ParseAddr(addr)
	if err != nil {
		return err
	}
	af, typ := unix.AF_INET, unix.SOCK_DGRAM
	if ip.Is6() {
		af = unix.AF_INET6
	}
	if it.Transport == "tcp" {
		typ = unix.SOCK_STREAM
	}
	fd, err := unix.Socket(af, typ|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	if typ == unix.SOCK_STREAM {
		// Released GOST connections may legitimately be in TIME_WAIT.
		if err = unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_REUSEADDR, 1); err != nil {
			return err
		}
	}
	var local unix.Sockaddr
	if ip.Is6() {
		if err = unix.SetsockoptInt(fd, unix.IPPROTO_IPV6, unix.IPV6_V6ONLY, 1); err != nil {
			return err
		}
		local = &unix.SockaddrInet6{Port: it.Listen.Port, Addr: ip.As16()}
	} else {
		local = &unix.SockaddrInet4{Port: it.Listen.Port, Addr: ip.As4()}
	}
	err = unix.Bind(fd, local)
	if err == nil {
		return nil
	}
	if !errors.Is(err, unix.EADDRINUSE) && !errors.Is(err, unix.EACCES) {
		return err
	}
	if errors.Is(err, unix.EADDRINUSE) && typ == unix.SOCK_STREAM {
		return err
	}
	// A connected outbound datagram can hold the same ephemeral source port.
	// For that case and for low ports without CAP_NET_BIND_SERVICE, inspect
	// listeners only. An inconclusive inspection cannot grant the mapping.
	lookup := netlink.SocketDiagUDP
	if typ == unix.SOCK_STREAM {
		lookup = netlink.SocketDiagTCP
	}
	families := []uint8{uint8(af)}
	if af == unix.AF_INET {
		families = append(families, unix.AF_INET6)
	}
	for _, family := range families {
		sockets, e := lookup(family)
		if family == unix.AF_INET6 && af == unix.AF_INET && (errors.Is(e, unix.EAFNOSUPPORT) || errors.Is(e, unix.EPROTONOSUPPORT)) {
			continue
		}
		if e != nil {
			return e
		}
		for _, s := range sockets {
			if int(s.ID.SourcePort) != it.Listen.Port || s.ID.DestinationPort != 0 || typ == unix.SOCK_STREAM && s.State != 10 {
				continue
			}
			src, ok := netip.AddrFromSlice(s.ID.Source)
			if !ok || src.IsUnspecified() || src.Unmap() == ip || ip.IsUnspecified() && src.Unmap().BitLen() == ip.BitLen() {
				return unix.EADDRINUSE
			}
		}
	}
	return nil
}
