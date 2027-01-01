package nftforward

import (
	"context"
	"fmt"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func ingressKey(it PlanItem) (key []byte, anyAddr bool, err error) {
	proto, port := protoByte(it.Transport), uint16(it.Listen.Port)
	ip := NormalizeAddr(it.Listen.IP)
	if ip == "" || ip == "0.0.0.0" || ip == "::" {
		return encodeProtoPortKey(proto, port), true, nil
	}
	raw, e := parseFamilyIPBytes(it.Family, ip)
	if e != nil {
		return nil, false, e
	}
	return encodeIPProtoPortKey(raw, proto, port), false, nil
}

// Only add absent keys. A normal full apply could inadvertently reconcile
// unrelated listeners or touch the lifetime of their grants.
func (b *LinuxNetlinkBackend) repairIngress(ctx context.Context, instance string, pair [2]PersistedItem, allow func() bool) error {
	return b.updateTokenSets(ctx, instance, func(r *batchRunner, live *LiveFamilyState) error {
		if live.Family != pair[0].Item.Family {
			return nil
		}
		g := PublishGroup{}
		for _, p := range pair {
			tok := p.Token
			k, wildcard, e := ingressKey(p.Item)
			if e != nil {
				return e
			}
			key := string(k)
			managed, ingress, mark := live.ManagedIP[key], live.IngressIP[key], live.MarkIP[key]
			add, verdict := &g.IngressIPAdd, &g.MarkIPAdd
			if wildcard {
				managed, ingress, mark = live.ManagedAny[key], live.IngressAny[key], live.MarkAny[key]
				add, verdict = &g.IngressAnyAdd, &g.MarkAnyAdd
			}
			want := fmt.Sprintf("m_%d", tok)
			if !managed || !live.BaseChainsOK || live.LeaseExpires[tok] <= 0 || live.Drops[tok] || !live.CounterReadings[tok].Present || ingress != 0 && ingress != tok || mark != "" && mark != want {
				return wire.ErrConflict
			}
			if ingress == 0 {
				*add = append(*add, SetElemKV{Key: k, Val: encodeMarkBytes(tok)})
			}
			if mark == "" {
				*verdict = append(*verdict, VerdictElemKV{Key: k, Chain: want})
			}
		}
		if !allow() {
			return wire.ErrRestricted
		}
		return r.queueGroup(256, ingressEdits(live.Sets, g)...)
	})
}
