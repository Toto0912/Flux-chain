package httpapi

import (
	"context"
	"database/sql"
	"errors"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/cutover"
	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
)

// Keep a verified group current during a lengthy window or partial cutover.
// Expiration, a changed listener inventory or a failed renewal must be handled
// before finish, even if the control WebSocket stayed connected.
func (a *App) stillVerified(ctx context.Context, g cutover.Group, proof map[int64]*chainCheck) bool {
	r, e := store.One(ctx, a.DB, "SELECT * FROM "+transferTable(g)+" WHERE id=?", g.ID)
	if e != nil {
		return false
	}
	if r.I("status") == 0 {
		return a.inactiveTransfer(ctx, g, r, proof)
	}
	if r.I("status") != 1 || r.S("effective_engine") != g.Engine {
		return false
	}
	if g.Kind == "forward" {
		s, e := loadSpec(ctx, a.DB, r, nil, false)
		if e != nil || !allowed(s, millis()) {
			return false
		}
	} else if _, e := chainDeadline(ctx, a.DB, r.I("user_id")); e != nil {
		return false
	}
	if g.Engine == "gost" {
		return a.gostReady(ctx, g, r, proof)
	}
	return a.transferLease(ctx, g) == ""
}
func (a *App) inactiveTransfer(ctx context.Context, g cutover.Group, r Row, proof map[int64]*chainCheck) bool {
	busy, err := exists(ctx, a.DB, `SELECT 1 FROM engine_resource WHERE owner_kind=? AND owner_id=? AND state NOT IN ('retired','paused')
 UNION ALL SELECT 1 FROM engine_usage_binding b WHERE b.owner_kind=? AND b.owner_id=? AND `+store.PendingBinding, g.Kind, g.ID, g.Kind, g.ID)
	if a.managed && err == nil && busy {
		// A paused v2 binding is still live for accounting. It must have a
		// verified physical stop, not a synthetic terminal settlement.
		busy, err = exists(ctx, a.DB, `SELECT 1 FROM engine_resource WHERE owner_kind=? AND owner_id=? AND state NOT IN ('retired','paused')
            UNION ALL SELECT 1 FROM engine_usage_binding b WHERE b.owner_kind=? AND b.owner_id=? AND `+store.PendingBinding+` AND NOT (
            b.source_version=? AND b.settlement_status='ACTIVE' AND EXISTS(SELECT 1 FROM meter_stream s WHERE s.owner_kind=b.owner_kind AND s.owner_id=b.owner_id AND s.binding_id=b.binding_id AND s.state='active'))`, g.Kind, g.ID, g.Kind, g.ID, store.BuildID)
	}
	if busy || err != nil {
		return false
	}
	if g.Kind == "chain" {
		l, err := loadLayout(ctx, a.DB, r)
		if err != nil {
			return false
		}
		for _, ref := range l.Resources() {
			if ref.Node == l.Entry && ref.Kind == "service" && (proof[ref.Node] == nil || proof[ref.Node].status[ref.Name]) {
				return false
			}
		}
		return true
	}
	f, err := loadSpec(ctx, a.DB, r, nil, false)
	if err != nil {
		return false
	}
	check := proof[f.end().Entry]
	return check != nil && !check.status[f.name()+"_tcp"] && !check.status[f.name()+"_udp"]
}
func (a *App) gostReady(ctx context.Context, g cutover.Group, r Row, proof map[int64]*chainCheck) bool {
	if g.Kind == "forward" {
		s, e := loadSpec(ctx, a.DB, r, nil, false)
		if e != nil || !allowed(s, millis()) {
			return false
		}
		d := s.end()
		in, out := proof[d.Entry], proof[d.Exit]
		return in != nil && in.status[d.Name+"_tcp"] && in.status[d.Name+"_udp"] &&
			(d.Exit == 0 || in.status[d.Name+"_chains"] && out != nil && out.status[d.Name+"_tls"])
	}
	l, err := loadLayout(ctx, a.DB, r)
	if err != nil || len(l.Paths) == 0 {
		return false
	}
	for _, ref := range l.Resources() {
		if proof[ref.Node] == nil || !proof[ref.Node].status[ref.Name] {
			return false
		}
	}
	return true
}
func (a *App) transferGost(ctx context.Context, g cutover.Group, r Row, proof map[int64]*chainCheck) (string, string) {
	// The first inventory after reconnect can predate readiness. Never
	// establish a second origin just because that inventory was delayed.
	if a.managed {
		seen, e := exists(ctx, a.DB, "SELECT 1 FROM resource_authority WHERE owner_kind=? AND owner_id=? AND purpose<>'retired'", g.Kind, g.ID)
		if e != nil {
			return "publishing", "AUTHORITY_UNKNOWN"
		}
		if seen {
			if a.gostReady(ctx, g, r, proof) {
				return "verified", ""
			}
			return "publishing", "VERIFY_LISTENERS"
		}
	} else if a.gostReady(ctx, g, r, proof) {
		return "verified", ""
	}
	if g.Issue == "VERIFY_LISTENERS" && millis() < g.Updated+8000 {
		return "publishing", g.Issue
	}
	if g.Kind == "forward" {
		c := &Call{App: a, Ctx: ctx, Body: Row{"id": g.ID, "inventoryCheck": r.I("updated_time")}}
		result := c.changeForward("repair", "")
		if result.Code != 0 && result.Code != 202 {
			return "publishing", "GOST_REPAIR: " + result.Msg
		}
	} else {
		l, e := loadLayout(ctx, a.DB, r)
		if e != nil || len(l.Paths) == 0 {
			return "publishing", "CHAIN_TOPOLOGY"
		}
		if !a.chains.claim(g.ID) {
			return "publishing", "BUSY"
		}
		defer a.chains.release(g.ID)
		only := map[int64]bool{}
		for _, id := range l.Members() {
			if proof[id] == nil {
				return "publishing", "INVENTORY_PENDING"
			}
			only[id] = true
		}
		if e = a.beginRepair(ctx, l, only, proof); e == nil {
			e = a.reconcileChain(ctx, g.ID)
		}
		if e != nil {
			return "publishing", "CHAIN_REPAIR: " + explain(e)
		}
	}
	return "publishing", "VERIFY_LISTENERS"
}
func (a *App) transferLease(ctx context.Context, g cutover.Group) string {
	rows, err := store.Rows(ctx, a.DB, `SELECT r.*,c.last_seq,c.instance_id,b.settlement_status,b.source_version FROM engine_resource r
 LEFT JOIN engine_usage_cursor c ON c.resource_id=r.resource_id AND c.node_id=r.node_id AND c.meter_epoch=r.meter_epoch
 LEFT JOIN engine_usage_binding b ON b.binding_id=r.binding_id
 WHERE r.owner_kind=? AND r.owner_id=? AND r.state<>'retired'`, g.Kind, g.ID)
	if err != nil || len(rows) == 0 {
		return "RESOURCES_MISSING"
	}
	now := millis()
	for _, row := range rows {
		id := row.I("node_id")
		k := engine.Resource{Node: id, ID: row.S("resource_id"), Generation: row.I("generation")}
		pin, _ := a.Control.Pin(id)
		if k.Generation <= g.Revision || row.S("state") != "active" || row.Bool("meter_blocked") || row.I("token") == 0 {
			return "RESOURCE_UNCONFIRMED"
		}
		if row.S("role") == "entry" || row.S("role") == "forward" {
			if row.S("source_version") != store.BuildID || row.S("settlement_status") != "ACTIVE" || row.I("last_seq") > 0 && row.S("instance_id") != pin.Instance {
				return "METER_UNCONFIRMED"
			}
		}
		note := a.leases.load(k)
		if !note.Confirmed || note.Epoch != row.I("policy_epoch") || note.Instance != pin.Instance || a.leaseIssue(row, now) != "" {
			return "LEASE_UNCONFIRMED"
		}
	}
	return ""
}
func (a *App) finishTakeover(ctx context.Context, check *assessment, req cutover.Request) error {
	observed := a.Control.Snapshot()
	live := observed.LiveDigest()
	stopped := map[string]map[string]wire.Position{}
	sessions := map[int64]string{}
	if len(check.Nodes) != len(observed.Nodes) {
		return cutover.ErrScope
	}
	for _, node := range check.Nodes {
		info, ok := a.info(node.ID)
		if !ok || !info.Active || info.Instance != observed.Nodes[node.ID].Instance {
			return cutover.ErrScope
		}
		sessions[node.ID] = info.ID
		if node.State != "admitted" || node.Mode == "replace" || node.Issue != "" {
			return errors.New("节点仍待激活、重建或退役")
		}
	}
	for _, g := range check.Groups {
		sid, proof, issue := a.transferSessions(g)
		if issue != "" || g.Step != "verified" || g.Issue != "" || sid != g.Sessions {
			return reject("请完成「%s」的依赖和业务核实", g.Name)
		}
		rows, e := store.Rows(ctx, a.DB, "SELECT * FROM "+transferTable(g)+" WHERE id=?", g.ID)
		if e != nil {
			return cutover.ErrScope
		}
		if len(rows) == 0 {
			continue
		}
		r := rows[0]
		if r.I("status") == 0 && a.inactiveTransfer(ctx, g, r, proof) {
			p, e := a.stoppedAt(ctx, g)
			if e != nil {
				return reject("「%s」还需核实停用位置", g.Name)
			}
			stopped[groupKey(g.Kind, g.ID)] = p
			continue
		}
		if r.I("status") != 1 || !g.Enabled || r.S("effective_engine") != g.Engine {
			return cutover.ErrScope
		}
		if g.Kind == "forward" {
			s, e := loadSpec(ctx, a.DB, r, nil, false)
			if e != nil || !allowed(s, millis()) {
				return reject("请核实「%s」的授权", g.Name)
			}
		} else if _, e = chainDeadline(ctx, a.DB, r.I("user_id")); e != nil {
			return e
		}
		if g.Engine == "gost" && !a.gostReady(ctx, g, r, proof) || g.Engine == "nftables" && a.transferLease(ctx, g) != "" {
			return reject("「%s」激活结果已变化，请重新核实", g.Name)
		}
	}
	if check.Tasks["switch"]+check.Tasks["operations"]+check.Tasks["forward"]+check.Tasks["cleanup"] > 0 {
		return errors.New("存在未核实的操作或清理任务")
	}
	if observed.Decision != nil && req.Flows != observed.Decision.Flows {
		return cutover.ErrScope
	}
	// The fsynced checkpoint is the sole activation decision. Hold the
	// database read locks through the rename so that concurrent restrictions
	// cannot slip between the proof and the durable transition.
	err := a.DB.Tx(ctx, func(tx *sql.Tx) error {
		if e := lockTakeover(ctx, tx); e != nil {
			return e
		}
		if observed.Decision != nil {
			d, err := a.decisionDrift(ctx, tx, observed)
			if err != nil {
				return err
			}
			if len(d) != 0 {
				if err = a.Control.Update(ctx, func(live *cutover.Record) error { live.Suspend(d); return nil }); err != nil {
					return err
				}
				return cutover.ErrScope
			}
		}
		nodes, e := store.Scalar(ctx, tx, "SELECT COUNT(*) FROM node")
		if e != nil || nodes != int64(len(sessions)) {
			return cutover.ErrScope
		}
		count, e := store.Scalar(ctx, tx, "SELECT (SELECT COUNT(*) FROM forward)+(SELECT COUNT(*) FROM forward_chain)")
		if e != nil {
			return e
		}
		var facts []wire.LocalCommit
		if observed.Decision != nil {
			facts, e = observed.Commits(ctx, tx)
			if e != nil {
				return e
			}
			missing, e := observed.Pending(facts)
			if e != nil || len(missing) > 0 {
				return errors.New("仍缺少本机提交回执，请核对 status 列表")
			}
		}
		now := millis()
		proofs := map[string]checkpoint{}
		for _, g := range check.Groups {
			k := groupKey(g.Kind, g.ID)
			p, err := a.transferCheckpoint(ctx, tx, g, stopped[k], now)
			if err != nil {
				return err
			}
			proofs[k] = p
			if p.present {
				count--
			}
		}
		if count != 0 {
			return cutover.ErrScope
		}
		return a.Control.Update(ctx, func(r *cutover.Record) error {
			if r.Phase != cutover.Taking || r.Batch != req.Batch || live != r.LiveDigest() || cutover.Fingerprint(r.Groups) != cutover.Fingerprint(check.groups) {
				return cutover.ErrScope
			}
			for id, sid := range sessions {
				if !a.current(id, sid) {
					return cutover.ErrScope
				}
			}
			for k, p := range proofs {
				g := r.Groups[k]
				if p.until != 0 && p.until <= millis() {
					return cutover.ErrScope
				}
				if r.Decision == nil {
					g.Policy = p.policy
					g.Publication = p.publication
					g.Enabled = p.enabled
				} else {
					if p.publication != g.Publication || p.enabled && !g.Enabled || p.enabled == g.Enabled && p.policy != g.Policy {
						return errors.New("原决定的配置、身份或授权范围已变化，保持隔离并重新核实")
					}
					if g.Enabled && !p.enabled {
						if r.Narrow == nil {
							r.Narrow = map[string]cutover.Narrowed{}
						}
						g.Policy = p.policy
						r.Narrow[k] = cutover.Narrowed{Revision: p.policy, StopProof: p.stop, FinalProof: p.tail}
						g.Enabled = false
					}
				}
				r.Groups[k] = g
			}
			if r.Decision == nil {
				return r.Decide(req.Flows, req.Review, time.Now().UnixMilli())
			}
			return r.Complete(facts, r.LiveDigest(), time.Now().UnixMilli())
		})
	})
	if a.Control.Phase() == cutover.Active {
		a.normalTasks()
		a.leases.changed()
	}
	return err
}
