package httpapi

import (
	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
	"slices"
)

type endpointRef struct {
	node int64
	port int
}

func selectedTarget(l route.Layout) int {
	if l.Strategy == "latency" && l.Multi() {
		return max(0, l.Target(l.Paths[l.Selected()].Active))
	}
	return 0
}

// Build the dependency graph from actual listeners, not traversal order.
// A shared TLS relay follows the route chosen at ingress. Split listeners
// also need their own fixed successor when serving a standby path.
func (p *publication) chainLink(l route.Layout, index, pin int, rev int64) error {
	if index < 0 || index >= len(l.Paths) || pin < 0 || pin >= len(l.Targets) || rev < 1 {
		return wire.ErrInvalid
	}
	refs := map[endpointRef]int{}
	var entry int
	for i := range p.Members {
		t := &p.Members[i].Target
		t.Required = nil
		t.Standby = false
		obj := t.Scope.Object
		if obj.Role == "probe" {
			continue
		}
		k := endpointRef{obj.Site.NodeID, obj.Port}
		if _, ok := refs[k]; ok {
			return store.ErrConflict
		}
		refs[k] = i
		if obj.Role == "entry" {
			entry = i
		}
	}
	if v, ok := refs[endpointRef{l.Entry, l.Port}]; !ok || v != entry || p.Members[v].Target.Scope.Object.Role != "entry" {
		return store.ErrConflict
	}
	edges := map[int]int{}
	count := 1
	for _, ep := range l.Endpoints {
		ports := ep.TargetPorts
		if len(ports) == 0 {
			ports = []int{ep.Port}
		}
		for k, port := range ports {
			v, ok := refs[endpointRef{ep.ID, port}]
			if !ok {
				return store.ErrConflict
			}
			count++
			if next := l.Next(ep); next != nil {
				at := next.Port
				if k < len(next.TargetPorts) {
					at = next.TargetPorts[k]
				} else if k != 0 {
					return store.ErrConflict
				}
				down, ok := refs[endpointRef{next.ID, at}]
				if !ok {
					return store.ErrConflict
				}
				edges[v] = down
			}
		}
	}
	if count != len(refs) {
		return store.ErrConflict
	}
	path := []int{entry}
	for _, hop := range l.Paths[index].Hops {
		v, ok := refs[endpointRef{hop.ID, l.TargetPort(hop, pin)}]
		if !ok || slices.Contains(path, v) {
			return store.ErrConflict
		}
		prev := path[len(path)-1]
		if fixed, exists := edges[prev]; exists && fixed != v {
			return store.ErrConflict
		}
		edges[prev] = v
		path = append(path, v)
	}
	var active []any
	for _, i := range path {
		s := p.Members[i].Target.Scope
		active = append(active, []any{s.Owner, s.Object, s.ConfigDigest})
	}
	digest := wire.Fingerprint("chain-v2", []any{rev, index, l.Targets[pin], active})
	for i := range p.Members {
		s := &p.Members[i].Target.Scope
		s.MemberDigest, s.PathRev = digest, rev
	}
	for i := range p.Members {
		t := &p.Members[i].Target
		if next, ok := edges[i]; ok {
			t.Required = []wire.Scope{p.Members[next].Target.Scope}
		}
		if !t.Valid() {
			return wire.ErrInvalid
		}
	}
	return nil
}

func (a *App) addEcho(l route.Layout, p *publication, epoch int64, ep *route.Endpoint, listen string, rate wire.Price) error {
	if !l.UDP() || ep.Probe == 0 {
		return nil
	}
	var domain []Row
	if l.NFT {
		domain = domainColumns(l, ep, p.Revision, epoch)
	}
	svc := l.Stun(ep, a.Auth.Keys.EchoKey(), listen, domain)
	return p.add(a, chainOwner(l.ID), epoch, l.Rule.I("user_id"), 0, 0, ep.ID, ep.Probe, "probe", "udp", wire.Bundle{Services: []gost.ServiceConfig{svc}}, rate)
}

// An endpoint used by several routes still has just one physical owner.
// Include only its own intermediate chain, while ingress retains all routes
// so it can continue to perform end-to-end verification.
func (a *App) chainMembers(l route.Layout, p *publication, epoch int64) error {
	o := chainOwner(l.ID)
	uid := l.Rule.I("user_id")
	rate := wire.Price{Ratio: "1", PricingRev: 1, FlowMode: 1}
	key := a.Auth.Keys.EchoKey()
	path := l.Paths[l.Selected()]
	aux := map[int64]wire.Bundle{}
	for _, act := range l.Downstream(key) {
		b := aux[act.Node]
		switch v := act.Data.(type) {
		case gost.AutherConfig:
			b.Authers = append(b.Authers, v)
		case gost.ChainConfig:
			b.Chains = append(b.Chains, v)
		case *gost.ChainConfig:
			b.Chains = append(b.Chains, *v)
		}
		aux[act.Node] = b
	}
	for depth := len(l.Groups) - 1; depth >= 0; depth-- {
		for _, ep := range l.Endpoints {
			if !slices.Contains(l.Groups[depth].NodeIDs, ep.ID) {
				continue
			}
			b := wire.Bundle{Authers: aux[ep.ID].Authers}
			for _, c := range aux[ep.ID].Chains {
				if c.Name == ep.Chain {
					b.Chains = append(b.Chains, c)
				}
			}
			role, pin := "relay", 0
			if depth == len(l.Groups)-1 {
				role = "exit"
				if ep == l.Find(path.Exit()) {
					pin = selectedTarget(l)
				}
			}
			b.Services = []gost.ServiceConfig{l.Relay(ep, pin)}
			if l.Protocol == "udp" {
				b.Services = append(b.Services, l.Plain(ep, key, pin))
			}
			if err := p.add(a, o, epoch, uid, 0, 0, ep.ID, ep.Port, role, l.Protocol, b, rate); err != nil {
				return err
			}
		}
	}
	b := aux[l.Entry]
	b.Services = l.Ingress(l.Selected(), false, false).Data.([]gost.ServiceConfig)
	if e := p.add(a, o, epoch, uid, 0, 0, l.Entry, l.Port, "entry", "tcp+udp", b, rate); e != nil {
		return e
	}
	for _, ep := range l.Endpoints {
		if e := a.addEcho(l, p, epoch, ep, "", rate); e != nil {
			return e
		}
	}
	return p.chainLink(l, l.Selected(), selectedTarget(l), p.Revision)
}
