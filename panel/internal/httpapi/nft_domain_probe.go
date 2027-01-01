package httpapi

import (
	"maps"
	"slices"
	"strconv"

	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

func domainColumns(l route.Layout, ep *route.Endpoint, rev, epoch int64) []Row {
	if ep.DomainEcho <= 0 || l.Next(ep) != nil {
		return nil
	}
	var out []Row
	for _, address := range l.Echoes() {
		host, port := route.Split(address)
		out = append(out, Row{"owner": nft.OwnerRef{Kind: "chain", ID: l.ID}, "revision": rev, "policyEpoch": epoch, "service": ep.Name, "echo": true, "family": engine.Family(l.Host(ep.ID)), "targetIds": slots(l.Targets, host, port, true)})
	}
	return out
}

func (b *probeCycle) captureVersions() {
	if b.Mode == "udp_stun" {
		return
	}
	domain := false
	for _, t := range b.Targets {
		h, _ := route.Split(t)
		if nft.DomainName(h) != "" {
			domain = true
			break
		}
	}
	if !domain {
		return
	}
	m := b.app.routes
	m.Lock()
	defer m.Unlock()
	for _, id := range b.Groups[len(b.Groups)-1].NodeIDs {
		for i := range b.Targets {
			k := domainSlot(id, b.ID, b.state.rev, "T"+strconv.Itoa(i+1))
			b.state.stamps[k] = m.value(k, b.state.pinned[id])
		}
	}
}
func (b *probeCycle) targetProof(node int64, service, host string, port int) (*nft.ProbeTarget, bool) {
	if len(b.state.stamps) == 0 {
		return nil, true
	}
	echo := b.Mode == "udp_echo"
	q := &nft.ProbeTarget{Owner: nft.OwnerRef{Kind: "chain", ID: b.ID}, Revision: b.state.rev, PolicyEpoch: b.Rule.I("policy_epoch"), Service: service, Family: engine.Family(b.Host(node)), Echo: echo, IDs: slots(b.Targets, host, port, echo)}
	if len(q.IDs) == 0 || !echo && len(q.IDs) != 1 {
		return nil, false
	}
	for _, id := range q.IDs {
		key := domainSlot(node, b.ID, b.state.rev, id)
		n, e := strconv.ParseUint(b.state.stamps[key], 10, 64)
		if e != nil || n == 0 {
			return nil, false
		}
		if q.Version == 0 {
			q.Version = n
		}
		if echo {
			q.Versions = append(q.Versions, n)
		}
	}
	return q, true
}

// A changed exit does not invalidate measurements between unaffected
// relays. The final handshake is always performed on the selected route.
// Preserve sample timestamps so repeated churn cannot extend freshness.
func (b *probeCycle) reuseSegments(prev *record) {
	r := b.state
	if b.run.manual || prev == nil || len(r.stamps) == 0 || len(prev.results) == 0 ||
		prev.deploy != r.deploy || prev.rev != r.rev || prev.updated != r.updated || !maps.Equal(prev.pinned, r.pinned) || maps.Equal(r.stamps, prev.stamps) {
		return
	}
	for id, s := range prev.results {
		e := b.ByID[id]
		if e == nil || s.State != "UP" || r.started-s.At >= int64(b.Interval) || r.started < s.At {
			continue
		}
		if e.Dst == 0 {
			proof, ok := b.targetProof(e.Src, e.Source, e.Endpoint.Host, e.Endpoint.Port)
			if !ok || proof == nil {
				continue
			}
			changed := slices.ContainsFunc(proof.IDs, func(target string) bool {
				k := domainSlot(e.Src, b.ID, r.rev, target)
				return r.stamps[k] != prev.stamps[k]
			})
			if changed {
				continue
			}
		}
		b.result[id] = s
	}
}
