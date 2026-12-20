//go:build linux

package nftforward

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"time"

	ct "github.com/florianl/go-conntrack"
	"golang.org/x/sys/unix"
)

type udpTuple struct {
	peer, local netip.AddrPort
}

// Only snapshots of a running managed listener may be consumed. They are
// intentionally not journalled, and cannot cross a node restart.
type UDPHandoff struct {
	taken time.Time
	netns string
	flows map[udpTuple]uint32
}

const UDPHandoffTTL = 45 * time.Second

func udpEndpoints(t *ct.IPTuple) (netip.AddrPort, netip.AddrPort, bool) {
	var zero netip.AddrPort
	if t == nil || t.Zone != nil && *t.Zone != 0 || t.Src == nil || t.Dst == nil || t.Proto == nil ||
		t.Proto.Number == nil || *t.Proto.Number != unix.IPPROTO_UDP || t.Proto.SrcPort == nil || t.Proto.DstPort == nil {
		return zero, zero, false
	}
	src, ok := netip.AddrFromSlice(*t.Src)
	dst, valid := netip.AddrFromSlice(*t.Dst)
	return netip.AddrPortFrom(src.Unmap(), *t.Proto.SrcPort), netip.AddrPortFrom(dst.Unmap(), *t.Proto.DstPort), ok && valid
}

func directUDP(s ct.Con) (udpTuple, bool) {
	// No NAT, marks, helpers or custom zones. The original direction is
	// remote -> listening socket; a host-initiated connection is reversed.
	const natMask = 1<<4 | 1<<5 // IPS_SRC_NAT | IPS_DST_NAT
	if s.ID == nil || s.Zone != nil && *s.Zone != 0 || s.Mark == nil || *s.Mark != 0 ||
		s.Status == nil || *s.Status&natMask != 0 || s.Helper != nil || s.NatSrc != nil {
		return udpTuple{}, false
	}
	peer, local, orig := udpEndpoints(s.Origin)
	replySrc, replyDst, reply := udpEndpoints(s.Reply)
	return udpTuple{peer, local}, orig && reply && peer == replyDst && local == replySrc &&
		peer.Addr().IsGlobalUnicast() && local.Addr().IsGlobalUnicast() && peer.Port() != 0
}

func handoffLocal() map[netip.Addr]bool {
	locals := make(map[netip.Addr]bool)
	for _, addr := range collectLocalUnicastAddrs() {
		if ip, err := netip.ParseAddr(addr); err == nil {
			locals[ip.Unmap()] = true
		}
	}
	return locals
}

func handoffConn() (*ct.Nfct, error) {
	return ct.Open(&ct.Config{ReadTimeout: 350 * time.Millisecond, WriteTimeout: 350 * time.Millisecond})
}

func CaptureUDPHandoff(svc any) *UDPHandoff {
	source, ok := svc.(interface {
		Addr() net.Addr
		RangeUDPPeers(func(net.Addr) bool)
	})
	if !ok {
		return nil
	}
	bound, ok := source.Addr().(*net.UDPAddr)
	if !ok || bound.Port <= 0 || bound.Port > 65535 {
		return nil
	}
	peers := make(map[netip.AddrPort]bool)
	source.RangeUDPPeers(func(addr net.Addr) bool {
		if p, ok := addr.(*net.UDPAddr); ok {
			peers[netip.AddrPortFrom(p.AddrPort().Addr().Unmap(), p.AddrPort().Port())] = true
		}
		return len(peers) < 4096
	})
	if len(peers) == 0 {
		return nil
	}
	h := &UDPHandoff{taken: time.Now(), netns: readNetNSInode(), flows: make(map[udpTuple]uint32)}
	if h.netns == "" {
		return nil
	}
	nfct, err := handoffConn()
	if err != nil {
		return nil
	}
	defer nfct.Close()
	locals := handoffLocal()
	for _, fam := range []ct.Family{ct.IPv4, ct.IPv6} {
		if bound.IP.To4() != nil && fam == ct.IPv6 {
			continue
		}
		sessions, err := nfct.Dump(ct.Conntrack, fam)
		if err != nil {
			continue
		}
		for _, s := range sessions {
			if time.Since(h.taken) > time.Second || len(h.flows) >= 4096 {
				return h
			}
			t, ok := directUDP(s)
			if ok && peers[t.peer] && !locals[t.peer.Addr()] && locals[t.local.Addr()] &&
				int(t.local.Port()) == bound.Port && (bound.IP.IsUnspecified() || bound.AddrPort().Addr().Unmap() == t.local.Addr()) {
				h.flows[t] = *s.ID
			}
		}
	}
	if len(h.flows) == 0 {
		return nil
	}
	return h
}

// Complete is called only after successful entry activation. Re-read kernel
// ownership and include CTA_ID in the delete so reuse of a tuple is harmless.
func (h *UDPHandoff) Complete(ctx context.Context, item PlanItem) {
	if h == nil || time.Since(h.taken) > UDPHandoffTTL || h.netns == "" || readNetNSInode() != h.netns ||
		item.Engine != "nftables" || item.Transport != "udp" || item.Paused || item.Draining ||
		item.OwnerID <= 0 || !strings.HasSuffix(item.ServiceName, "_udp") {
		return
	}
	owner := strconv.FormatInt(item.OwnerID, 10)
	chain := item.Role == "entry" && item.OwnerKind == "chain" && item.ServiceName == "fc_"+owner+"_udp"
	forward := item.Role == "forward" && item.OwnerKind == "forward" && strings.HasPrefix(item.ServiceName, owner+"_")
	if !chain && !forward {
		return
	}
	ip, err := netip.ParseAddr(NormalizeAddr(item.Listen.IP))
	if err != nil || item.Family != 4 && item.Family != 6 || ip.Unmap().Is4() != (item.Family == 4) {
		return
	}
	ip = ip.Unmap()
	locals := handoffLocal()
	fam := ct.IPv4
	if item.Family == 6 {
		fam = ct.IPv6
	}
	nfct, err := handoffConn()
	if err != nil {
		return
	}
	defer nfct.Close()
	sessions, err := nfct.Dump(ct.Conntrack, fam)
	if err != nil {
		return
	}
	deadline := time.Now().Add(600 * time.Millisecond)
	for _, s := range sessions {
		if ctx.Err() != nil || time.Now().After(deadline) {
			return
		}
		t, ok := directUDP(s)
		if !ok || int(t.local.Port()) != item.Listen.Port || !locals[t.local.Addr()] || locals[t.peer.Addr()] ||
			(!ip.IsUnspecified() && ip != t.local.Addr()) {
			continue
		}
		id, owned := h.flows[t]
		if !owned || id != *s.ID {
			continue
		}
		if err := nfct.Delete(ct.Conntrack, fam, ct.Con{Origin: s.Origin, ID: s.ID}); err != nil && !errors.Is(err, unix.ENOENT) {
			return
		}
	}
}
