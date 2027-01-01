package httpapi

import (
	"context"
	"encoding/json"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/Toto0912/Flux-chain/panel/internal/session"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

// The public address of a cloud ingress is not necessarily assigned to
// a local interface. Keep both the advertised and the management IPs.
func guardEndpoints(existing []nft.GuardEndpoint, id int64, port int, ip, server string) []nft.GuardEndpoint {
	seen := map[nft.GuardEndpoint]bool{}
	if existing == nil {
		existing = []nft.GuardEndpoint{}
	}
	for _, p := range existing {
		seen[p] = true
	}
	for _, value := range []string{ip, server} {
		for _, s := range strings.Fields(strings.ReplaceAll(value, ",", " ")) {
			addr, err := netip.ParseAddr(strings.Trim(s, "[]"))
			if err != nil || addr.Zone() != "" {
				continue
			}
			addr = addr.Unmap()
			family := 6
			if addr.Is4() {
				family = 4
			}
			for _, protocol := range []string{"tcp", "udp"} {
				ep := nft.GuardEndpoint{IngressNodeID: id, Family: family, IP: addr.String(), Port: port, Protocol: protocol}
				if !seen[ep] {
					seen[ep] = true
					existing = append(existing, ep)
				}
			}
		}
	}
	return existing
}

func protection(ctx context.Context, q store.Queryer, owner nft.OwnerRef, entry Row, port int) ([]nft.GuardEndpoint, error) {
	out := guardEndpoints(nil, entry.I("id"), port, entry.S("ip"), entry.S("server_ip"))
	if owner.ID == 0 {
		return out, nil
	}
	rows, e := store.Rows(ctx, q, `SELECT DISTINCT r.node_id,r.port,n.ip,n.server_ip FROM engine_resource r JOIN node n ON n.id=r.node_id
 WHERE r.owner_kind=? AND r.owner_id=? AND r.role IN ('entry','forward') AND r.protocol='tcp'
 AND r.state IN ('active','prepared','unconfirmed') ORDER BY r.node_id,r.port`, owner.Kind, owner.ID)
	if e != nil {
		return nil, e
	}
	for _, r := range rows {
		out = guardEndpoints(out, r.I("node_id"), int(r.I("port")), r.S("ip"), r.S("server_ip"))
	}
	return out, nil
}
func (a *App) guardInventory(ctx context.Context, node, seq int64) ([]nft.LoopGuard, error) {
	rows, e := store.Rows(ctx, a.DB, `SELECT DISTINCT e.owner_kind,e.owner_id,e.generation,i.node_id,i.port,n.ip,n.server_ip
 FROM engine_resource e JOIN engine_resource i ON i.owner_kind=e.owner_kind AND i.owner_id=e.owner_id AND i.generation=e.generation AND i.role IN ('forward','entry') AND i.protocol='tcp'
 JOIN node n ON n.id=i.node_id LEFT JOIN forward f ON e.owner_kind='forward' AND f.id=e.owner_id
 WHERE e.node_id=? AND e.role IN ('exit','forward') AND e.engine='nftables' AND e.state NOT IN ('retired','draining')
 AND (e.target_json LIKE '%"ip":""%' OR f.target_health_config LIKE '%"udpTargets"%')
 ORDER BY e.owner_kind,e.owner_id,e.generation,i.node_id,i.port`, node)
	if e != nil {
		return nil, e
	}
	guards := []nft.LoopGuard{}
	for _, r := range rows {
		scope := nft.GuardScope{OwnerKind: r.S("owner_kind"), OwnerID: r.I("owner_id"), DeploymentRef: strconv.FormatInt(r.I("generation"), 10)}
		if len(guards) == 0 || guards[len(guards)-1].GuardScope != scope {
			guards = append(guards, nft.LoopGuard{GuardAck: nft.GuardAck{GuardScope: scope, GuardSeq: seq}, Complete: true})
		}
		g := &guards[len(guards)-1]
		g.Endpoints = guardEndpoints(g.Endpoints, r.I("node_id"), int(r.I("port")), r.S("ip"), r.S("server_ip"))
		if !g.Valid() {
			return nil, store.ErrConflict
		}
	}
	return guards, nil
}
func batches(guards []nft.LoopGuard) [][]nft.LoopGuard {
	groups := [][]nft.LoopGuard{nil}
	total := 0
	for _, g := range guards {
		data, _ := json.Marshal(g)
		if n := len(groups[len(groups)-1]); n > 0 && (n >= 64 || total+len(data) > 96*1024) {
			groups = append(groups, nil)
			total = 0
		}
		i := len(groups) - 1
		groups[i] = append(groups[i], g)
		total += len(data)
	}
	return groups
}

// A check releases the edit claim while the exits resolve. Keep a separate,
// non-exclusive record of those checks, so background replay cannot replace
// their guard sequence. Pauses and permission changes never wait on DNS.
type domainChecks struct {
	mu     sync.Mutex
	owners map[nft.OwnerRef]map[*dnsSnapshot]struct{}
}

func (d *domainChecks) track(s *dnsSnapshot) func() {
	d.mu.Lock()
	if d.owners == nil {
		d.owners = make(map[nft.OwnerRef]map[*dnsSnapshot]struct{})
	}
	checks := d.owners[s.Owner]
	if checks == nil {
		checks = make(map[*dnsSnapshot]struct{})
		d.owners[s.Owner] = checks
	}
	checks[s] = struct{}{}
	d.mu.Unlock()
	return func() {
		d.mu.Lock()
		delete(checks, s)
		if len(checks) == 0 {
			delete(d.owners, s.Owner)
		}
		d.mu.Unlock()
	}
}

func (a *App) deferGuard(g nft.LoopGuard) bool {
	d := &a.domainChecks
	d.mu.Lock()
	defer d.mu.Unlock()
	if g.OwnerKind == "chain" && a.chains.busy(g.OwnerID) || g.OwnerKind == "forward" && a.rules.busy(g.OwnerID) {
		return true
	}
	checks := d.owners[nft.OwnerRef{Kind: g.OwnerKind, ID: g.OwnerID}]
	for check := range checks {
		for _, ep := range g.Endpoints {
			// A new public ingress must reach the node and invalidate an old check.
			// An edit can also cover the old listener while preparing a new port.
			if !slices.Contains(check.Endpoints, ep) {
				return false
			}
		}
	}
	return len(checks) > 0
}

func (a *App) syncGuards(ctx context.Context, i session.Info, r *nft.RuntimeConfig) error {
	groups, e := a.guardInventory(ctx, i.NodeID, r.ConfigSeq)
	if e != nil {
		return e
	}
	// Installing a newer guard between Check and Prepare invalidates
	// the proof. The installer carries an up-to-date guard itself. Delay
	// only this owner's background update, then retry on the same session.
	available := groups[:0]
	for _, g := range groups {
		if a.deferGuard(g) {
			continue
		}
		available = append(available, g)
	}
	for index, batch := range batches(available) {
		if !a.current(i.NodeID, i.ID) {
			return store.ErrConflict
		}
		q := *r
		q.Guards = batch
		if index > 0 {
			q.ConfigSeq = 0
			q.DNSRefreshSeconds = nil
		}
		if e = a.sendConfig(ctx, q); e != nil {
			return e
		}
	}
	if len(available) != len(groups) {
		return store.ErrConflict
	}
	return nil
}
