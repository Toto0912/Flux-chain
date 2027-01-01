package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
	"slices"
)

const pathJournal = "path-change"

// The original service bundle and its replacement use the same resource
// identities. The journal is committed before sending any preparation.
type pathChange struct {
	Choice        routeChoice
	Plan          *publication `json:"publicationV2"`
	Rollback      []wire.Scope `json:"rollback,omitempty"`
	Standby       []permission.Target
	Commands      []wire.ResourceCommand
	Updated       int64
	PreviousIndex int
}

func (a *App) pathDraft(ctx context.Context, l route.Layout, c routeChoice, recover *pathChange) (*pathChange, error) {
	if c.Index < 0 || c.Index >= len(l.Paths) || len(c.Paths) != len(l.Paths) || c.Step == "" || c.Rev < 1 || l.Rule.I("desired_rev") != c.Rev || l.Rule.I("policy_epoch") != c.Epoch {
		return nil, store.ErrConflict
	}
	for i, v := range l.Paths {
		if v.Name != c.Paths[i].Name || !slices.Equal(v.Hops, c.Paths[i].Hops) {
			return nil, store.ErrConflict
		}
	}
	pin := 0
	if l.Strategy == "latency" && l.Multi() {
		pin = l.Target(c.Target)
		if pin < 0 {
			return nil, store.ErrConflict
		}
	}
	targets, err := permission.Targets(ctx, a.DB, chainOwner(l.ID))
	if err != nil {
		return nil, err
	}
	plan := &publication{Op: c.Step, Before: c.Epoch, Revision: c.Rev, Reuse: true}
	d := &pathChange{Choice: c, Plan: plan, Updated: l.Rule.I("updated_time"), PreviousIndex: l.Index()}
	rev := c.Rev
	var all publication
	prior := map[string]permission.Target{}
	attempted := map[string]permission.Target{}
	if recover != nil {
		for _, prev := range recover.Plan.Previous {
			attempted[prev.Scope.Key()] = prev
		}
	}
	for _, v := range targets {
		if prev, exists := attempted[v.Scope.Key()]; exists {
			if v.Purpose != "candidate" || v.OpID != recover.Plan.Op {
				return nil, wire.ErrConflict
			}
			rev = max(rev, v.Scope.PathRev)
			v = prev
		}
		if v.Purpose != "current" || v.Scope.Object.Generation != c.Rev || v.Scope.PolicyEpoch != c.Epoch {
			return nil, store.ErrConflict
		}
		prior[v.Scope.Key()] = v
		all.Members = append(all.Members, member{Target: v})
		rev = max(rev, v.Scope.PathRev)
	}
	if err = all.chainLink(l, c.Index, pin, rev+1); err != nil {
		return nil, err
	}
	var ordered []int
	entry := slices.IndexFunc(all.Members, func(m member) bool { return m.Target.Scope.Object.Role == "entry" })
	for i := entry; i >= 0; {
		if slices.Contains(ordered, i) {
			return nil, wire.ErrConflict
		}
		ordered = append(ordered, i)
		links := all.Members[i].Target.Required
		if len(links) == 0 {
			break
		}
		i = slices.IndexFunc(all.Members, func(v member) bool { return v.Target.Scope == links[0] })
	}
	if len(ordered) != 1+len(l.Groups) {
		return nil, wire.ErrConflict
	}
	activeCount := len(ordered)
	for i, m := range all.Members {
		if _, restore := attempted[m.Target.Scope.Key()]; restore && !slices.Contains(ordered, i) {
			ordered = append(ordered, i)
		}
	}
	changes := map[int]wire.Repoint{}
	for _, i := range ordered {
		m := &all.Members[i]
		t := &m.Target
		prev := prior[t.Scope.Key()]
		cfg, e := permission.PublishedBundle(ctx, a.DB, prev)
		if e != nil {
			return nil, e
		}
		change := wire.Repoint{From: prev.Scope, Prior: cfg.Kernel, Restore: recover != nil}
		if recover != nil && i != entry {
			// The old physical configuration is the exact saved bundle.
		} else if !l.NFT {
			switch t.Scope.Object.Role {
			case "entry":
				cfg.Services = l.Ingress(c.Index, false, false).Data.([]gost.ServiceConfig)
			case "exit":
				if l.Strategy == "latency" && l.Multi() {
					cfg.Services = l.Pin(c.Index, pin, a.Auth.Keys.EchoKey()).Data.([]gost.ServiceConfig)
				}
			}
		} else {
			if cfg.Kernel == nil {
				return nil, wire.ErrConflict
			}
			if i == entry {
				first := l.Paths[c.Index].Hops[0]
				next := &nft.EndpointAddr{IP: route.HostKey(first.Host), Port: l.TargetPort(first, pin)}
				var meta Row
				if wire.Decode([]byte(l.Rule.S("endpoint_ports_json")), &meta) != nil {
					return nil, wire.ErrConflict
				}
				j, e := engine.Load(ctx, a.DB, meta.S("deploymentId"))
				if e != nil || !j.Chain() || j.Entry != l.Entry || j.Owner.ID != l.ID || j.Rev != c.Rev || j.Origins[l.Entry].InstanceID != t.Scope.Object.Site.InstanceID {
					return nil, wire.ErrConflict
				}
				pair := make([]nft.PlanItem, 2)
				for n, ref := range cfg.Kernel.Items {
					for _, v := range j.Items[l.Entry] {
						if v.ResourceID == ref.ResourceID {
							pair[n] = v
							pair[n].Next = next
						}
					}
					if pair[n].ResourceID == "" {
						return nil, wire.ErrConflict
					}
				}
				k := *cfg.Kernel
				k.Digest = wire.KernelDigest(pair)
				cfg.Kernel = &k
				change.Next = next
			}
		}
		changes[i] = change
		t.Scope.ConfigDigest = cfg.Digest()
		t.OpID = c.Step
		m.Config = cfg
	}
	// Recompute the ordered digest after binding the new destination.
	if err = all.chainLink(l, c.Index, pin, rev+1); err != nil {
		return nil, err
	}
	for i, m := range all.Members {
		if _, ok := changes[i]; ok || m.Target.Scope.Object.Role == "probe" {
			continue
		}
		t := prior[m.Target.Scope.Key()]
		// The old path may have a different relay, exit or pinned port.
		// Declare these rollback-only slots before preparing the proposal.
		if recover == nil {
			prev := l.Selected()
			if prev < 0 || prev >= len(l.Paths) {
				return nil, wire.ErrConflict
			}
			oldPin := 0
			if l.Multi() && l.Strategy == "latency" && l.Paths[prev].Active != "" {
				oldPin = l.Target(l.Paths[prev].Active)
				if oldPin < 0 {
					return nil, wire.ErrConflict
				}
			}
			for _, h := range l.Paths[prev].Hops {
				s := t.Scope
				if h.ID == s.Object.Site.NodeID && l.TargetPort(h, oldPin) == s.Object.Port {
					s.PathRev = rev + 2
					d.Rollback = append(d.Rollback, s)
				}
			}
		}
		t.Standby = true
		t.Required = slices.Clone(m.Target.Required)
		for j, v := range t.Required {
			if !slices.ContainsFunc(ordered, func(idx int) bool { return all.Members[idx].Target.Scope == v }) {
				t.Required[j] = prior[v.Key()].Scope
			}
		}
		if !t.Valid() {
			return nil, wire.ErrConflict
		}
		d.Standby = append(d.Standby, t)
	}
	slices.Reverse(ordered[:activeCount])
	for pos, i := range ordered {
		m, x := all.Members[i], changes[i]
		if pos >= activeCount {
			m.Target.Standby = true
			for n, down := range m.Target.Required {
				if _, seen := changes[slices.IndexFunc(all.Members, func(y member) bool { return y.Target.Scope == down })]; !seen {
					m.Target.Required[n] = prior[down.Key()].Scope
				}
			}
		}
		t := m.Target
		cmd := wire.ResourceCommand{Scope: t.Scope, Meters: t.Meters, Bundle: &m.Config, Route: &x}
		cmd.Sign(c.Step, "prepare", "prepare")
		if !cmd.Valid() {
			return nil, wire.ErrInvalid
		}
		plan.Members = append(plan.Members, m)
		plan.Previous = append(plan.Previous, prior[t.Scope.Key()])
		d.Commands = append(d.Commands, cmd)
	}
	return d, nil
}

func (d *pathChange) check(r Row) error {
	if d.Plan == nil || len(d.Commands) != len(d.Plan.Members) || len(d.Plan.Members) < 2 || d.Plan.Op != d.Choice.Step || r.I("updated_time") != d.Updated || r.I("status") != 1 || r.I("policy_epoch") != d.Choice.Epoch || r.I("confirmed_rev") != d.Choice.Rev || r.I("desired_rev") != d.Choice.Rev || int(r.I("selected_path_index")) != d.PreviousIndex {
		return store.ErrConflict
	}
	for i, c := range d.Commands {
		if c.Scope.Owner != chainOwner(r.I("id")) || c.Scope != d.Plan.Members[i].Target.Scope || c.Route == nil || !c.Valid() {
			return wire.ErrConflict
		}
	}
	return nil
}

func (a *App) beginPath(ctx context.Context, b *probeCycle, index int, target string, paths []route.Path) error {
	c := routeChoice{wire.ID(), b.state.rev, b.Rule.I("policy_epoch"), b.state.started, index, target, paths}
	d, e := a.pathDraft(ctx, b.Layout, c, nil)
	if e != nil {
		return e
	}
	for _, m := range d.Plan.Members {
		s := m.Target.Scope.Object.Site
		now, sid, ok := a.permissions.Connected(s.NodeID)
		if !ok || now != s || b.state.pinned[s.NodeID] != sid {
			return wire.ErrReconcile
		}
	}
	if !b.current() {
		return wire.ErrReconcile
	}
	if e = a.DB.Tx(ctx, func(tx *sql.Tx) error {
		if e := lockChain(ctx, tx, b.Rule); e != nil {
			return e
		}
		if e := permission.Editable(ctx, tx, chainOwner(b.ID)); e != nil {
			return e
		}
		if e := declarePath(ctx, tx, d, nil); e != nil {
			return e
		}
		_, e := store.Insert(ctx, tx, "chain_cleanup", Row{"chain_id": b.ID, "kind": pathJournal, "previous_config": route.Encode(d), "resources": "[]"})
		return e
	}); e != nil {
		return e
	}
	for _, cmd := range d.Commands {
		if !b.current() {
			e = wire.ErrReconcile
			break
		}
		if _, e = a.permissions.Operation(ctx, cmd); e != nil {
			break
		}
	}
	// A prepared-only record is discarded on interruption. It has not
	// changed the live configuration and can never supply an activation.
	if e == nil && b.current() {
		e = a.DB.Tx(ctx, func(tx *sql.Tx) error {
			if e := a.lockPath(ctx, tx, b.ID, d); e != nil {
				return e
			}
			if !b.current() {
				return wire.ErrReconcile
			}
			at := millis()
			ok, e := permission.Confirmed(ctx, tx, d.Plan.Previous, at, false)
			if e != nil {
				return e
			}
			if !ok {
				return wire.ErrReconcile
			}
			if e = d.Plan.decide(ctx, tx, at); e != nil {
				return e
			}
			return store.RequireOne(ctx, tx, "UPDATE chain_cleanup SET previous_config=? WHERE chain_id=? AND kind=?", route.Encode(d), b.ID, pathJournal)
		})
	} else if e == nil {
		e = wire.ErrReconcile
	}
	if e != nil {
		return e
	}
	updated, e := a.confirmPath(ctx, b.ID, d)
	if e == nil {
		b.state.updated = updated
	}
	return e
}
func (a *App) lockPath(ctx context.Context, tx *sql.Tx, id int64, expected *pathChange) error {
	r, e := store.One(ctx, tx, "SELECT * FROM forward_chain WHERE id=? FOR UPDATE", id)
	if e != nil {
		return e
	}
	j, e := store.One(ctx, tx, "SELECT previous_config FROM chain_cleanup WHERE chain_id=? AND kind=? FOR UPDATE", id, pathJournal)
	if e != nil {
		return e
	}
	var saved pathChange
	if wire.Decode([]byte(j.S("previous_config")), &saved) != nil || saved.check(r) != nil || saved.Plan.Op != expected.Plan.Op || saved.Plan.ActivationUntil != expected.Plan.ActivationUntil {
		return store.ErrConflict
	}
	return expected.check(r)
}
func (a *App) finishPath(ctx context.Context, r, j Row) error {
	var d pathChange
	if wire.Decode([]byte(j.S("previous_config")), &d) != nil || d.check(r) != nil {
		return store.ErrConflict
	}
	if d.Plan.ActivationUntil == 0 {
		if d.Commands[0].Route.Restore {
			return a.startRestoration(ctx, r.I("id"), &d)
		}
		return a.DB.Tx(ctx, func(tx *sql.Tx) error {
			if e := a.lockPath(ctx, tx, r.I("id"), &d); e != nil {
				return e
			}
			return finishJournal(ctx, tx, r.I("id"), pathJournal, false)
		})
	}
	if d.Plan.ActivationUntil <= millis() {
		return a.expirePath(ctx, r, &d)
	}
	_, e := a.confirmPath(ctx, r.I("id"), &d)
	return e
}
func (a *App) confirmPath(ctx context.Context, id int64, d *pathChange) (int64, error) {
	if e := a.permissions.Await(ctx, d.Plan.targets(), false); e != nil {
		return 0, e
	}
	at := max(millis(), d.Updated+1)
	sessions := activeSessions{}
	for _, m := range d.Plan.Members {
		t := m.Target
		obj := t.Scope.Object
		if site, sid, ok := a.permissions.Connected(obj.Site.NodeID); !ok || site != obj.Site {
			return 0, wire.ErrReconcile
		} else {
			sessions[site.NodeID] = sid
		}
		cmd := wire.ResourceCommand{Scope: t.Scope}
		cmd.Sign(t.OpID, "inspect", wire.ReadPath)
		proof, e := a.permissions.Operation(ctx, cmd)
		if e != nil {
			return 0, e
		}
		if proof.Details == nil || proof.Details.Verified == nil || proof.Proof != wire.Fingerprint("inspect", []any{cmd.Step, *proof.Details}) || proof.AppliedUntil <= millis() || proof.AppliedUntil > d.Plan.ActivationUntil {
			return 0, wire.ErrReconcile
		}
		step := proof.Details.Verified
		if step.OpID != t.OpID || step.Action != wire.Candidate || step.TargetRev != proof.AppliedRev {
			return 0, wire.ErrConflict
		}
	}
	e := a.DB.Tx(ctx, func(tx *sql.Tx) error {
		if e := a.lockPath(ctx, tx, id, d); e != nil {
			return e
		}
		if !a.currentAll(sessions) || millis() >= d.Plan.ActivationUntil {
			return wire.ErrRestricted
		}
		if e := d.Plan.commit(ctx, tx, millis(), a.publicationMode()); e != nil {
			return e
		}
		for _, t := range d.Standby {
			if e := store.RequireOne(ctx, tx, "UPDATE resource_authority SET goal=? WHERE scope_key=? AND purpose='current' AND path_rev=? AND policy_epoch=?", route.Encode(t), permission.Key(t.Scope), t.Scope.PathRev, t.Scope.PolicyEpoch); e != nil {
				return e
			}
		}
		c := d.Choice
		if e := store.RequireOne(ctx, tx, "UPDATE forward_chain SET selected_path_index=?,paths_json=?,last_probe_time=?,updated_time=? WHERE id=? AND status=1 AND policy_epoch=?", c.Index, route.Encode(c.Paths), c.Started, at, id, c.Epoch); e != nil {
			return e
		}
		for _, cmd := range d.Commands {
			if cmd.Route.Next == nil {
				continue
			}
			for _, ref := range cmd.Bundle.Kernel.Items {
				if e := store.RequireOne(ctx, tx, `UPDATE engine_resource SET target_json=?,updated_at=? WHERE resource_id=? AND token=? AND generation=? AND owner_kind='chain' AND owner_id=? AND state='active'`, route.Encode(cmd.Route.Next), at, ref.ResourceID, ref.Token, c.Rev, id); e != nil {
					return e
				}
			}
		}
		return finishJournal(ctx, tx, id, pathJournal, false)
	})
	if e != nil {
		return 0, e
	}
	if e = a.awaitCommitted(ctx, d.Plan); e != nil && !errors.Is(e, context.Canceled) {
		return at, fmt.Errorf("path committed: %w", e)
	}
	return at, e
}

func (a *App) expirePath(ctx context.Context, r Row, prior *pathChange) error {
	// No new proposal is chosen here. Return only to the last published
	// configuration, with a new operation, greater path revision and a fresh
	// eligibility check. Reuse every original counter and token.
	id := r.I("id")
	l, e := loadLayout(ctx, a.DB, r)
	if e != nil {
		return e
	}
	prev := l.Selected()
	choice := routeChoice{wire.Fingerprint("rollback-route", prior.Plan.Op), r.I("confirmed_rev"), r.I("policy_epoch"), r.I("last_probe_time"), prev, l.Paths[prev].Active, l.Paths}
	if choice.Target == "" && l.Multi() && l.Strategy == "latency" {
		choice.Target = l.Targets[0]
	}
	d, e := a.pathDraft(ctx, l, choice, prior)
	if e != nil {
		return e
	}
	if e = a.DB.Tx(ctx, func(tx *sql.Tx) error {
		if e := a.lockPath(ctx, tx, id, prior); e != nil {
			return e
		}
		for _, m := range d.Plan.Members {
			if e := permission.Check(ctx, tx, m.Target, millis()); e != nil {
				return e
			}
		}
		if e := declarePath(ctx, tx, d, prior); e != nil {
			return e
		}
		return store.RequireOne(ctx, tx, "UPDATE chain_cleanup SET previous_config=? WHERE chain_id=? AND kind=?", route.Encode(d), id, pathJournal)
	}); e != nil {
		return e
	}
	return a.startRestoration(ctx, id, d)
}
func (a *App) startRestoration(ctx context.Context, id int64, d *pathChange) error {
	for _, c := range d.Commands {
		if c.Route == nil || !c.Route.Restore {
			return wire.ErrInvalid
		}
		if _, e := a.permissions.Operation(ctx, c); e != nil {
			return e
		}
	}
	if e := a.DB.Tx(ctx, func(tx *sql.Tx) error {
		if e := a.lockPath(ctx, tx, id, d); e != nil {
			return e
		}
		if e := d.Plan.decide(ctx, tx, millis()); e != nil {
			return e
		}
		return store.RequireOne(ctx, tx, "UPDATE chain_cleanup SET previous_config=? WHERE chain_id=? AND kind=?", route.Encode(d), id, pathJournal)
	}); e != nil {
		return e
	}
	_, e := a.confirmPath(ctx, id, d)
	return e
}
