package httpapi

import (
	"context"
	"errors"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
)

type leases struct {
	running  claims
	revision atomic.Uint64
	notes    sync.Map // engine.Resource -> leaseNote
}
type leaseNote struct {
	Session           string
	Applied, Observed int64
	engine.Observation
	Seen, LastOK int64
}

func (l *leases) load(key engine.Resource) leaseNote {
	if row, ok := l.notes.Load(key); ok {
		return row.(leaseNote)
	}
	return leaseNote{}
}
func (l *leases) record(obs engine.Observation) {
	key := obs.Resource
	prev := l.load(key)
	at := millis()
	if obs.Confirmed {
		prev.LastOK = at
	}
	if !obs.Confirmed && !obs.Fenced {
		obs.Possible = max(obs.Possible, prev.Possible)
	}
	l.notes.Store(key, leaseNote{Observation: obs, Seen: at, LastOK: prev.LastOK})
}

// Kernel readbacks also populate this cache in managed mode, where the
// legacy lease scan is disabled. A concurrent refresh must win over GC.
func (l *leases) expireNotes(now int64) {
	l.notes.Range(func(k, v any) bool {
		if v.(leaseNote).Seen < now-600000 {
			l.notes.CompareAndDelete(k, v)
		}
		return true
	})
}
func (l *leases) changed() {
	l.revision.Add(1)

}

// scanLeases is exercised by the legacy lease compatibility tests.
// Managed v2 sites use the permission runner for all live authorizations.
func (a *App) scanLeases(ctx context.Context) error {
	list, done := context.WithTimeout(ctx, 3*time.Second)
	defer done()
	nodes, e := store.Rows(list, a.DB, "SELECT DISTINCT node_id FROM engine_resource WHERE engine='nftables' AND state IN ('active','draining')")
	if e != nil {
		return e
	}
	a.leases.expireNotes(millis())
	for _, row := range nodes {
		node := row.I("node_id")
		if !a.leases.running.claim(node) {
			continue
		}
		seq := a.leases.revision.Load()
		a.tasks.Add(1)
		go func() {
			defer a.tasks.Done()
			defer func() {
				a.leases.running.release(node)

				if recover() != nil {
					slog.Error("lease worker panic", "node", node)
				}
			}()
			if err := a.refreshLeases(ctx, node, seq); err != nil && !errors.Is(err, context.Canceled) {
				slog.Warn("lease refresh incomplete", "node", node)
			}
		}()
	}
	return nil
}
func (a *App) refreshLeases(ctx context.Context, node int64, seq uint64) error {
	p, e := a.peer(node)
	if e != nil {
		return nil
	}
	read, done := context.WithTimeout(ctx, 3*time.Second)
	grants, e := engine.Grants(read, a.DB, node)
	done()
	if e != nil {
		return e
	}
	valid := grants[:0]
	allowed := a.transferScope(node, p.InstanceID)
	for _, g := range grants {
		if allowed != nil && !allowed(g) {
			continue
		}
		reason := ""
		switch {
		case g.Instance != "" && g.Instance != p.InstanceID:
			reason = "INSTANCE_CHANGED"
		case g.Epoch < 1 || g.Token == 0 || g.Generation < 1:
			reason = "LEASE_SCOPE"
		}
		if reason != "" {
			a.leases.record(engine.Observation{Grant: g, Reason: reason})
			continue
		}
		if g.Blocked {
			a.leases.record(engine.Observation{Grant: g, Reason: "USAGE_PENDING"})
		}
		valid = append(valid, g)
	}
	var clk engine.Clock
	var failure error
	for _, group := range engine.PartitionInitial(valid, millis(), func(k engine.Resource) int64 { return a.leases.load(k).Possible }, func(k engine.Resource) bool { return allowed != nil && a.leases.load(k).LastOK == 0 }) {
		if a.leases.revision.Load() != seq || ctx.Err() != nil {
			break
		}
		result := p.Renew(ctx, group, &clk)
		current, err := a.peer(node)
		if err != nil || current.Identity != p.Identity || current.SID != p.SID {
			err = engine.ErrIdentity
		} else {
			write, cancel := context.WithTimeout(ctx, 3*time.Second)
			err = engine.SaveRenewal(write, a.DB, result)
			cancel()
		}
		if err != nil {
			failure = err
		}
		for _, v := range result {
			if err != nil {
				v.Confirmed, v.Fenced, v.Reason = false, false, "LEASE_UNCONFIRMED"
				v.Possible = max(v.Possible, group.Until)
			}
			a.leases.record(v)
			if !v.Drain && (engine.CanRestart(v.Pause) || engine.CanRestart(v.Reason)) {
				a.recovery.hint(v.Owner, v.Generation)
			}
		}
		if errors.Is(err, engine.ErrIdentity) {
			break
		}
	}
	return failure
}

func severity(issue string) int {
	switch issue {
	case "USAGE_PENDING":
		return 7
	case "CLOCK_ANOMALY":
		return 6
	case "RESTART_UNVERIFIED":
		return 5
	case "EXPIRED":
		return 4
	case "DNS_GUARD_PENDING":
		return 3
	case "CIRCUIT_OPEN", "IDENTITY_UNVERIFIED", "INSTANCE_CHANGED", "AUTH_REQUIRED", "BINDING_CHANGED", "CLOCK_UNCONFIRMED", "FENCED":
		return 8
	case "STANDBY_PENDING":
		return 5
	case "UNCONFIRMED":
		return 2
	}
	return 0
}
func (a *App) leaseIssue(r Row, now int64) string {
	if r.Bool("meter_blocked") {
		return "USAGE_PENDING"
	}
	k := engine.Resource{Node: r.I("node_id"), ID: r.S("resource_id"), Generation: r.I("generation")}
	if issue, found := a.startupIssues.Load(k.Node); found && !a.online(k.Node) {
		return issue.(string)
	}
	note := a.leases.load(k)
	if a.managed {
		if !note.Confirmed || note.Epoch != r.I("policy_epoch") || int64(note.Token) != r.I("token") || note.Session == "" || !a.current(k.Node, note.Session) || note.Instance == "" || note.Until <= now {
			return "UNCONFIRMED"
		}
		if note.Limit <= now {
			return "EXPIRED"
		}
		return ""
	}
	if note.Seen >= now-600000 && note.Epoch == r.I("policy_epoch") {
		for _, reason := range []string{note.Reason, note.Pause} {
			if severity(reason) > 0 {
				return reason
			}
			if reason == "LEASE_EXPIRED" {
				return "EXPIRED"
			}
		}
	}
	if r.I("lease_until") <= now {
		return "EXPIRED"
	}
	if !a.online(k.Node) || r.I("token") < 1 || note.Reason != "" && note.Seen >= now-600000 && note.Epoch == r.I("policy_epoch") {
		return "UNCONFIRMED"
	}
	return ""
}
func (a *App) leaseList(c *Call, kind string, rows []Row) error {
	ids := map[int64]Row{}
	args := []any{kind}
	for _, r := range rows {
		if r.I("status") == 1 && r.S("effective_engine") == "nftables" {
			id := r.I("id")
			ids[id] = r
			args = append(args, id)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	rr, e := c.Rows(`SELECT owner_id,node_id,resource_id,generation,role,token,protocol,policy_epoch,lease_until,meter_blocked FROM engine_resource
 WHERE engine='nftables' AND state='active' AND owner_kind=? AND owner_id IN (`+strings.Repeat("?,", len(ids)-1)+"?)", args...)
	if e != nil {
		return e
	}
	now := millis()
	protocols := map[int64]map[int64]int{}
	for _, r := range rr {
		id, node := r.I("owner_id"), r.I("node_id")
		f := ids[id]
		if f.I("confirmed_rev") != r.I("generation") {
			continue
		}
		if protocols[id] == nil {
			protocols[id] = map[int64]int{}
		}
		protocols[id][node] |= map[string]int{"tcp": 1, "udp": 2}[r.S("protocol")]
		issue := a.leaseIssue(r, now)
		if severity(issue) > severity(f.S("nft_lease_issue")) {
			f["nft_lease_issue"] = issue
		}
	}
	for id, r := range ids {
		if v, ok := a.recovery.candidates.Load(nft.OwnerRef{Kind: kind, ID: id}); ok {
			n := v.(recoveryNote)
			if n.generation == r.I("confirmed_rev") && severity(n.issue) >= severity(r.S("nft_lease_issue")) && n.issue != "" {
				r["nft_lease_issue"] = n.issue
			}
		}
		if r.S("nft_lease_issue") != "" {
			continue
		}
		seen := protocols[id]
		if len(seen) == 0 {
			r["nft_lease_issue"] = "UNCONFIRMED"
		}
		for _, mask := range seen {
			if mask != 3 {
				r["nft_lease_issue"] = "UNCONFIRMED"
			}
		}
		if kind == "chain" {
			missing := seen[r.I("in_node_id")] != 3
			for _, hop := range hops(r) {
				for _, n := range hop.NodeIDs {
					if seen[n] != 3 {
						missing = true
					}
				}
			}
			if missing {
				r["nft_lease_issue"] = "UNCONFIRMED"
			}
		}
	}
	return nil
}

// Short leases roll locally. A previous SQL lease_until is neither proof
// of failure nor proof of life. Cache only correlated, current-session
// readbacks, never a target deadline copied from the issued permission.
func (a *App) kernelReadback(sid string, s wire.Scope, p *wire.KernelRead, rev, limit int64) {
	n := s.Object.Site.NodeID
	if sid == "" || !a.current(n, sid) {
		return
	}
	at := millis()
	if p == nil || !p.Pair.Matches(s) || p.LeaseUntil <= at || p.ObservedAt <= 0 || p.LeaseUntil > min(p.ObservedAt+120000, limit) {
		key := engine.Resource{Node: n, ID: s.Object.ResourceID, Generation: s.Object.Generation}
		if prev := a.leases.load(key); prev.Session == sid && prev.Applied <= rev {
			a.leases.notes.CompareAndDelete(key, prev)
		}
		return
	}
	for _, ref := range p.Pair.Items {
		key := engine.Resource{Node: n, ID: ref.ResourceID, Generation: s.Object.Generation}
		old := a.leases.load(key)
		if old.Session == sid && (rev < old.Applied || rev == old.Applied && p.ObservedAt < old.Observed) {
			continue
		}
		g := engine.Grant{Resource: key, Owner: nft.OwnerRef{Kind: s.Owner.OwnerKind, ID: s.Owner.OwnerID}, Epoch: s.PolicyEpoch, Token: ref.Token, Instance: s.Object.Site.InstanceID, End: p.LeaseUntil, Limit: limit}
		a.leases.notes.Store(key, leaseNote{Session: sid, Seen: at, LastOK: at, Applied: rev, Observed: p.ObservedAt, Observation: engine.Observation{Grant: g, Confirmed: true, Until: p.LeaseUntil}})
	}
}
