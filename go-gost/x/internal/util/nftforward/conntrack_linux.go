//go:build linux

package nftforward

import (
	"context"
	"errors"
	"net/netip"
	"time"

	ct "github.com/florianl/go-conntrack"
	"golang.org/x/sys/unix"
)

// Each call owns a netlink socket. Interrupt the blocking receive directly
// instead of leaving a Dump goroutine behind when its caller goes away.
func openConntrack(ctx context.Context) (*ct.Nfct, func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	nfct, err := ct.Open(&ct.Config{})
	if err != nil {
		return nil, nil, err
	}
	until, ok := ctx.Deadline()
	if !ok {
		until = time.Now().Add(10 * time.Second)
	}
	if err = nfct.Con.SetDeadline(until); err != nil {
		nfct.Close()
		return nil, nil, err
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(done)
		_ = nfct.Con.SetDeadline(time.Now())
	})
	return nfct, func() {
		if !stop() {
			<-done
		}
		_ = nfct.Close()
	}, nil
}

func listConntrack(ctx context.Context) ([]ConntrackFlow, error) {
	nfct, closeConn, err := openConntrack(ctx)
	if err != nil {
		return nil, err
	}
	defer closeConn()

	var result []ConntrackFlow
	for _, fam := range []ct.Family{ct.IPv4, ct.IPv6} {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		sessions, err := nfct.Dump(ct.Conntrack, fam)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if fam == ct.IPv6 && (errors.Is(err, unix.EAFNOSUPPORT) || errors.Is(err, unix.EPROTONOSUPPORT) || errors.Is(err, unix.EOPNOTSUPP)) {
			continue
		}
		if err != nil {
			return nil, err
		}
		for _, s := range sessions {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if s.Mark == nil || (s.Zone != nil && *s.Zone != 0) {
				continue
			}
			tok := DecodeMarkValue(*s.Mark)
			if tok == 0 {
				continue
			}
			var proto uint8
			var origDst, replySrc string
			var origPort, replyPort uint16
			if s.Origin != nil {
				if s.Origin.Proto != nil && s.Origin.Proto.Number != nil {
					proto = *s.Origin.Proto.Number
				}
				if s.Origin.Dst != nil {
					origDst = s.Origin.Dst.String()
				}
				if s.Origin.Proto != nil && s.Origin.Proto.DstPort != nil {
					origPort = *s.Origin.Proto.DstPort
				}
			}
			if s.Reply != nil {
				if s.Reply.Src != nil {
					replySrc = s.Reply.Src.String()
				}
				if s.Reply.Proto != nil && s.Reply.Proto.SrcPort != nil {
					replyPort = *s.Reply.Proto.SrcPort
				}
			}
			f := 4
			if fam == ct.IPv6 {
				f = 6
			}
			result = append(result, ConntrackFlow{
				Family:    f,
				Proto:     proto,
				Token:     tok,
				OrigDst:   origDst,
				OrigPort:  origPort,
				ReplySrc:  replySrc,
				ReplyPort: replyPort,
			})
		}
	}
	return result, nil
}

// Dump each affected family once. Only exact tuples of the requested tokens
// in the default zone are eligible for deletion.
func deleteConntrackByTuple(ctx context.Context, items map[uint16]PlanItem) error {
	nfct, closeConn, err := openConntrack(ctx)
	if err != nil {
		return err
	}
	defer closeConn()

	families := make(map[int]ct.Family)
	for _, it := range items {
		switch it.Family {
		case 4:
			families[4] = ct.IPv4
		case 6:
			families[6] = ct.IPv6
		default:
			return errors.New("unknown conntrack family")
		}
	}
	for id, fam := range families {
		if err := ctx.Err(); err != nil {
			return err
		}
		sessions, err := nfct.Dump(ct.Conntrack, fam)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			return err
		}
		for _, s := range sessions {
			if err := ctx.Err(); err != nil {
				return err
			}
			if s.Mark == nil || (s.Zone != nil && *s.Zone != 0) {
				continue
			}
			item, ok := items[DecodeMarkValue(*s.Mark)]
			if !ok || item.Family != id || s.Origin == nil || s.Origin.Proto == nil ||
				s.Origin.Proto.Number == nil || *s.Origin.Proto.Number != protoByte(item.Transport) ||
				s.Origin.Proto.DstPort == nil || int(*s.Origin.Proto.DstPort) != item.Listen.Port ||
				s.Origin.Dst == nil || s.Origin.Src == nil || s.Origin.Proto.SrcPort == nil ||
				s.Reply == nil || s.Reply.Src == nil || s.Reply.Proto == nil || s.Reply.Proto.SrcPort == nil {
				continue
			}
			ip := NormalizeAddr(item.Listen.IP)
			if ip != "" && ip != "0.0.0.0" && ip != "::" && ip != s.Origin.Dst.String() {
				continue
			}
			matches := func(ip string, port int) bool {
				addr, err := netip.ParseAddr(NormalizeAddr(ip))
				return err == nil && addr.Unmap().String() == s.Reply.Src.String() && port == int(*s.Reply.Proto.SrcPort)
			}
			match := item.Next != nil && matches(item.Next.IP, item.Next.Port)
			for _, t := range item.Targets {
				match = match || matches(t.IP, t.Port)
			}
			if match {
				if err := nfct.Delete(ct.Conntrack, fam, s); err != nil && !errors.Is(err, unix.ENOENT) {
					return err
				}
			}
		}
	}
	return nil
}
