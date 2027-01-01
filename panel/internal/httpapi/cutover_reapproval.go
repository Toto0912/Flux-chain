package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"github.com/Toto0912/Flux-chain/panel/internal/cutover"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"github.com/Toto0912/Flux-chain/shared/handoff"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"slices"
)

// Read the same projection as finish, without requiring an unexpired
// permit. While suspended we must be able to recheck a stopped listener.
func publicationKey(cfg string, targets []permission.Target, main Row) string {
	return cutover.Fingerprint([]any{cfg, targets, main.S("endpoint_ports_json"), main.S("paths_json"), main.I("confirmed_rev")})
}
func observedPublication(ctx context.Context, q store.Queryer, g cutover.Group, main Row, cfg string) (string, error) {
	rows, e := store.Rows(ctx, q, "SELECT * FROM resource_authority WHERE owner_kind=? AND owner_id=? AND purpose<>'retired' ORDER BY scope_key", g.Kind, g.ID)
	if e != nil {
		return "", e
	}
	var targets []permission.Target
	for _, row := range rows {
		t, err := permission.Decode(row)
		if err != nil {
			return "", nil
		}
		targets = append(targets, t)
	}
	return publicationKey(cfg, targets, main), nil
}

// A verified empty journal is positive evidence of a new installation.
// An unavailable journal alone cannot distinguish a replacement from an outage.
func changedInstance(approved, current, state string) bool {
	return approved != "" && approved != current && (current != "" || state == "new")
}

func affectedNode(r cutover.Record, d cutover.Drift, id int64) {
	d[handoff.Participant(id)] = []int64{id}
	for k, g := range r.Groups {
		if slices.Contains(g.Nodes, id) {
			d[k] = g.Nodes
		}
	}
}

// Compare only after finish. Additional rows can never expand the original
// decision. A disabled rule can remain disabled with a higher restriction.
func (a *App) decisionDrift(ctx context.Context, q store.Queryer, r cutover.Record) (cutover.Drift, error) {
	d := cutover.Drift{}
	if r.Decision == nil || r.Phase != cutover.Taking {
		return d, nil
	}
	nodes, e := store.Rows(ctx, q, "SELECT id FROM node")
	if e != nil {
		return nil, e
	}
	seen := map[int64]bool{}
	for _, row := range nodes {
		id := row.I("id")
		seen[id] = true
		n, ok := r.Nodes[id]
		if !ok {
			affectedNode(r, d, id)
			continue
		}
		if i, connected := a.info(id); connected {
			inst := i.Instance
			if inst == "" {
				inst = i.Hello.Startup.InstanceID
			}
			if changedInstance(n.Instance, inst, i.Hello.Startup.State) {
				affectedNode(r, d, id)
			}
		}
	}
	for id := range r.Nodes {
		if !seen[id] {
			affectedNode(r, d, id)
		}
	}
	owners := map[string]Row{}
	for _, kind := range []string{"forward", "chain"} {
		rows, e := store.Rows(ctx, q, "SELECT * FROM "+transferTable(cutover.Group{Kind: kind}))
		if e != nil {
			return nil, e
		}
		for _, main := range rows {
			k := groupKey(kind, main.I("id"))
			owners[k] = main
			if _, ok := r.Groups[k]; !ok {
				d[k] = nil
			}
		}
	}
	for k, g := range r.Groups {
		main := owners[k]
		limit, ok := r.Decision.Approved[k]
		if !ok || main != nil && (main.I("status") == 1 && (!limit.Enabled || main.I("policy_epoch") != limit.Policy) || main.S("effective_engine") != limit.Engine || main.S(g.Kind+"_engine") != limit.Engine || main.I("desired_rev") != main.I("confirmed_rev")) {
			d[k] = g.Nodes
			continue
		}
		cfg, e := takeoverConfig(ctx, q, g, main)
		if errors.Is(e, sql.ErrNoRows) {
			d[k] = g.Nodes
			continue
		}
		if e != nil {
			return nil, e
		}
		version, e := observedPublication(ctx, q, g, main, cfg)
		if e != nil {
			return nil, e
		}
		if version != limit.Publication {
			d[k] = g.Nodes
		}
	}
	return d, nil
}

// Memorise the incident even if the original configuration is put back
// before the next inspection. Only a fresh, scoped operator review clears it.
func (a *App) observeDecision(ctx context.Context) error {
	if a.Control.Phase() != cutover.Taking {
		return nil
	}
	r := a.Control.Snapshot()
	if r.Decision == nil {
		return nil
	}
	d, e := a.decisionDrift(ctx, a.DB, r)
	if e != nil || !r.Suspend(d) {
		return e
	}
	return a.Control.Update(ctx, func(live *cutover.Record) error {
		if live.Phase != cutover.Taking || len(live.Rechecks) != len(r.Rechecks) {
			return cutover.ErrScope
		}
		live.Suspend(d)
		return nil
	})
}

func (a *App) reapprove(ctx context.Context, check *assessment, req cutover.Request) error {
	r := a.Control.Snapshot()
	if r.Origin == nil || r.Decision == nil || r.Phase != cutover.Taking || req.Isolation != r.Origin.Isolation || len(r.Held) == 0 || !wire.ValidBatch(req.Flows) || !req.Verified || cutover.Fingerprint(r.Held) != cutover.Fingerprint(check.Held) {
		return cutover.ErrScope
	}
	sessions := map[int64]string{}
	for _, ids := range r.Held {
		for _, id := range ids {
			peer, ok := a.info(id)
			if !ok || !peer.Active || peer.Instance != r.Nodes[id].Instance {
				return errors.New("请先恢复原节点实例并核实当前连接")
			}
			sessions[id] = peer.ID
		}
	}
	return a.DB.Tx(ctx, func(tx *sql.Tx) error {
		if e := lockTakeover(ctx, tx); e != nil {
			return e
		}
		d, e := a.decisionDrift(ctx, tx, r)
		if e != nil {
			return e
		}
		if len(d) > 0 {
			return errors.New("请先恢复原决定中的配置、实例及范围，永久变更请在迁入完成后操作")
		}
		return a.Control.Update(ctx, func(live *cutover.Record) error {
			if live.LiveDigest() != r.LiveDigest() {
				return cutover.ErrScope
			}
			for id, sid := range sessions {
				if !a.current(id, sid) {
					return cutover.ErrScope
				}
			}
			return live.Reapprove(req.Review, req.Flows, millis())
		})
	})
}
