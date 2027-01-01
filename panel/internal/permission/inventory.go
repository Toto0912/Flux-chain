package permission

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"github.com/Toto0912/Flux-chain/shared/decision"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"sync"
)

// Config reports are serialized by the node. Keep the latest full report
// while a batch is in flight, with a separate cursor per control session.
// The durable repair marks, not this buffer, drive work after a panel restart.
type inventoryCursor struct {
	mu      sync.Mutex
	sid     string
	version int64
	pending *wire.Evidence
}

func (r *Runner) finishInventory(ctx context.Context, node int64, sid string) {
	v, ok := r.inbox.Load(node)
	if !ok {
		return
	}
	cur := v.(*inventoryCursor)
	cur.mu.Lock()
	defer cur.mu.Unlock()
	if cur.sid != sid || cur.pending == nil {
		return
	}
	if _, now, ok := r.Connected(node); !ok || now != sid {
		cur.pending = nil
		return
	}
	if err := r.observe(ctx, cur, *cur.pending, true); err != nil {
		r.report(err)
	}
}

// Absent rows never prove removal. Only positive inspection of the exact
// version can invalidate a receipt or request a new authorization.
func (r *Runner) Observe(ctx context.Context, sid string, ev wire.Evidence) error {
	v, _ := r.inbox.LoadOrStore(ev.Site.NodeID, &inventoryCursor{})
	cur := v.(*inventoryCursor)
	cur.mu.Lock()
	defer cur.mu.Unlock()
	site, current, ok := r.Connected(ev.Site.NodeID)
	if !ok || site != ev.Site || current != sid || !ev.Page.Valid() || !ev.Page.Complete || !ev.Page.Full || ev.Page.Parts != 1 || ev.BootID == "" {
		return wire.ErrReconcile
	}
	if cur.sid != sid {
		cur.sid = sid
		cur.pending = nil
		cur.version = 0
	}
	if ev.Page.SyncRev < cur.version {
		return wire.ErrReconcile
	}
	return r.observe(ctx, cur, ev, false)
}

func (r *Runner) observe(ctx context.Context, cur *inventoryCursor, ev wire.Evidence, replay bool) error {
	site, sid := ev.Site, cur.sid
	var deferRead, stale bool
	known := map[string]wire.Observation{}
	for _, v := range ev.Items {
		key := Key(v.Scope)
		if _, dup := known[key]; dup || v.BootID != ev.BootID || v.Scope.Object.Site != ev.Site || !v.Scope.Valid() {
			return wire.ErrInvalid
		}
		known[key] = v
	}
	// Look at pending repairs first. A new inventory while settlement is
	// delayed must not move the same wallet request to the next idle owner.
	rows, e := store.Rows(ctx, r.DB, `SELECT a.*,s.state AS task_state,s.reason AS task_reason,s.sync_rev,r.intent FROM resource_authority a JOIN node_authority_sync s ON a.node_id=s.node_id AND a.owner_id=s.scope_id AND a.owner_kind=s.scope_kind JOIN rule_intent r ON a.owner_kind=r.owner_kind AND a.owner_id=r.owner_id WHERE a.node_id=? AND a.instance_id=? AND a.mode_epoch=s.mode_epoch AND a.purpose='current' ORDER BY s.state='due' DESC,a.owner_id`, site.NodeID, site.InstanceID)
	if e != nil {
		return e
	}
	type fix struct {
		task Work
		keys []Row
	}
	planned := map[wire.Owner]*fix{}
	at := r.now()
	refresh := make(walletRefresh)
	for _, a := range rows {
		obs, ok := known[a.S("scope_key")]
		if !ok || a.S("intent") != Enabled || a.I("blocked_at") > 0 || obs.Step == nil {
			continue
		}
		if a.I("applied_rev") != obs.AppliedRev {
			if obs.AppliedRev > a.I("applied_rev") && a.S("task_state") == "due" {
				deferRead = true
			}
			if obs.AppliedRev < a.I("applied_rev") && !replay {
				stale = true
			}
			continue
		}
		target, e := Decode(a)
		if e != nil {
			return e
		}
		epoch := obs.ModeEpoch
		if epoch == 0 {
			epoch = ev.ModeEpoch
		}
		if target.ModeEpoch != epoch || target.Scope != obs.Scope || obs.Step.TargetRev != obs.AppliedRev || obs.DenyRev >= obs.AppliedRev {
			if !replay && a.S("task_state") == "idle" {
				stale = true
			}
			continue
		}
		var confirmed wire.Applied
		if json.Unmarshal([]byte(a.S("receipt")), &confirmed) != nil || confirmed.Step != *obs.Step || confirmed.Scope != obs.Scope || confirmed.AppliedUntil < obs.AppliedUntil {
			continue
		}
		if r.Kernel != nil && obs.Scope.Object.Engine == "nftables" && obs.AppliedUntil == a.I("applied_until") && obs.Mode == target.Mode {
			proof := obs.Kernel
			if !obs.Available || obs.ActualDigest != obs.Scope.ConfigDigest {
				proof = nil
			}
			r.Kernel(sid, obs.Scope, proof, obs.AppliedRev, obs.AppliedUntil)
		}
		missing := !obs.Available && obs.Reason == "missing"
		redo := obs.Reason == "balance_protection" || obs.Reason == "policy_deadline" || obs.Reason == "reconcile" || obs.Reason == "recovered" || obs.Reason == "expired"
		action := decision.Diff([]decision.Change{{Resource: a.S("scope_key"), Permitted: true, Missing: missing, Running: obs.Available, Unknown: !obs.Available && !missing && !redo}})
		if !redo && (len(action) == 0 || action[0].Kind != "repair") {
			continue
		}
		if refresh.covered(target, obs, a, at) {
			continue
		}
		o := target.Scope.Owner
		if planned[o] == nil {
			planned[o] = &fix{task: Work{Node: site.NodeID, Owner: o, Rev: a.I("sync_rev")}}
		}
		planned[o].keys = append(planned[o].keys, a)
	}
	for _, f := range planned {
		if _, id, ok := r.Connected(site.NodeID); !ok || id != sid {
			return wire.ErrReconcile
		}
		if e := r.DB.Tx(ctx, func(tx *sql.Tx) error {
			task, e := f.task.read(ctx, tx, true)
			if errors.Is(e, sql.ErrNoRows) {
				deferRead = true
				return nil
			}
			if e != nil {
				return e
			}
			if _, id, ok := r.Connected(site.NodeID); !ok || id != sid {
				return wire.ErrReconcile
			}
			state := task.S("state")
			if state == "blocked" || task.I("deny_rev") > task.I("applied_rev") {
				return nil
			}
			var matched bool
			for _, row := range f.keys {
				res, e := tx.ExecContext(ctx, `UPDATE resource_authority SET verified_at=NULL WHERE scope_key=? AND node_id=? AND instance_id=? AND purpose='current' AND applied_rev=? AND policy_epoch=? AND path_rev=? AND member_digest=? AND blocked_at IS NULL`, row.S("scope_key"), site.NodeID, site.InstanceID, row.I("applied_rev"), row.I("policy_epoch"), row.I("path_rev"), row.S("member_digest"))
				if e != nil {
					return e
				}
				n, e := res.RowsAffected()
				if e != nil {
					return e
				}
				matched = matched || n > 0
			}
			if !matched {
				return nil
			}
			if state == "due" {
				deferRead = true
				return nil
			}
			why := "repair"
			if state == "dependency" || state == "expired" {
				why = "dependency"
			}
			return f.task.update(ctx, tx, Row{"sync_rev": f.task.Rev + 1, "state": "due", "reason": why, "due_at": at, "updated_at": at, "attempt": 0, "pending": nil})
		}); e != nil {
			return e
		}
	}
	cur.version = ev.Page.SyncRev
	cur.pending = nil
	if deferRead {
		cur.pending = &ev
	}
	// A stale snapshot can't substitute for current configuration. Request
	// another report via the reporter's bounded retry instead of waiting 10m.
	if stale {
		return wire.ErrReconcile
	}
	return nil
}

// A late ACK protects a whole wallet. For unchanged, running, independent
// forwards, one fresh permit for the same user and grant carries all cursors.
// The other permits retain their existing deadlines and scheduled renewals.
// Never coalesce a repair, a stop, an unresolved change or a path dependency.
type walletRefresh map[[2]int64]bool

func (s walletRefresh) covered(t Target, o wire.Observation, a Row, at int64) bool {
	if o.Reason != "reconcile" || !o.Available || o.ActualDigest != t.Scope.ConfigDigest ||
		o.Mode != wire.Autonomous || t.Mode != o.Mode || t.Scope.Owner.OwnerKind != "forward" ||
		len(t.Required) != 0 || t.Standby || len(t.Meters) == 0 || t.Purpose != "current" ||
		a.I("applied_until") != o.AppliedUntil ||
		o.AppliedUntil <= at || t.Scope.Object.Engine == "nftables" && o.Kernel == nil {
		return false
	}
	k := [2]int64{t.UserID, t.GrantID}
	if a.S("task_state") == "due" && a.S("task_reason") == "repair" && a.I("verified_at") == 0 {
		s[k] = true
		return true
	}
	if a.S("task_state") != "idle" || a.I("verified_at") == 0 {
		return false
	}
	seen := s[k]
	s[k] = true
	return seen
}
