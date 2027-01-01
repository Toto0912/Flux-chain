package httpapi

import (
	"context"
	"database/sql"
	"slices"

	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

func (c *Call) recoveryGeneration() int64 {
	if c.source == nil {
		return 0
	}
	return c.source.Job.Rev
}

// Recheck the evidence read outside the transaction, including the live
// incarnation. There is no RPC while the owner and port claims are locked.
func (c *Call) bindRecovery(tx *sql.Tx, j *engine.Job, p *preflight) error {
	if j.Mode != engine.AutoRecover {
		return nil
	}
	src := c.source
	if src == nil || src.Job.Owner != j.Owner || src.Job.Rev != j.Previous || src.Job.Epoch != j.PreviousEpoch || j.Paused || j.PreviousStatus != 1 || len(p.live) != len(src.Sources) {
		return store.ErrConflict
	}
	for n, peer := range src.Sources {
		if cap := p.live[n]; cap.SessionID != peer.SID || identity(cap) != peer.Identity {
			return engine.ErrIdentity
		}
	}
	latest, e := engine.RecoverySource(c.Ctx, tx, j.Owner, j.Previous, 0)
	if e != nil {
		return e
	}
	if latest.Job.Op != src.Job.Op || latest.Job.Epoch != src.Job.Epoch || len(latest.Rows) != len(src.Rows) {
		return engine.ErrEvidence
	}
	for k, r := range latest.Rows {
		if src.Rows[k].I("token") != r.I("token") {
			return engine.ErrEvidence
		}
	}
	j.Recovery = j.Previous
	return nil
}

// A standby-only restart does not warrant a new chain generation. Repair
// just its existing downstream resources, pinned to the audited session.
// A retry starts with a new inspection. Never activate the ingress here.
func (a *App) restoreStandby(ctx context.Context, proof *engine.RecoveryProof, row Row, p *preflight) error {
	j := *proof.Job
	j.Recovery = j.Rev
	l, e := loadLayout(ctx, a.DB, row)
	if e != nil || l.Index() < 0 || l.Index() >= len(l.Paths) || !j.Chain() {
		return engine.ErrEvidence
	}
	inUse := l.Paths[l.Index()].IDs()
	check := func() (int64, error) {
		if !p.current(a) {
			return 0, engine.ErrIdentity
		}
		cur, err := a.chain(ctx, j.Owner.ID)
		if err != nil {
			return 0, err
		}
		if cur.I("updated_time") != row.I("updated_time") || cur.I("status") != 1 || cur.S("pending_operation") != "" ||
			cur.I("desired_rev") != j.Rev || cur.I("confirmed_rev") != j.Rev || cur.I("policy_epoch") != j.Epoch ||
			cur.I("selected_path_index") != row.I("selected_path_index") || cur.S("effective_engine") != "nftables" {
			return 0, store.ErrConflict
		}
		if err = forbid(ctx, a.DB, "计量待核实", "SELECT 1 FROM engine_resource WHERE op_id=? AND meter_blocked=1", j.Op); err != nil {
			return 0, err
		}
		end, err := chainDeadline(ctx, a.DB, row.I("user_id"))
		return min(end, millis()+120000), err
	}
	if _, e = check(); e != nil {
		return e
	}
	checks := map[int64]int64{}
	for node, stopped := range proof.Stopped {
		if stopped && len(j.Items[node]) > 0 && j.Items[node][0].Role == "exit" {
			checks[node] = j.Rev
		}
	}
	ticket, e := a.ticketForJob(ctx, &j, p, l, checks)
	if e != nil {
		return e
	}
	for _, node := range j.Order {
		if !proof.Stopped[node] {
			continue
		}
		if node == j.Entry || slices.Contains(inUse, node) {
			return store.ErrConflict
		}
		peer := proof.Sources[node]
		q, err := j.Request(peer, "activate", a.materialize(j.Items[node]))
		if err != nil {
			return err
		}
		q.OperationID = "standby-" + wire.ID()
		q.CommandID = ""
		q.CommandID = nft.BuildCommandKey(q.Action, q)
		if err = ticket.apply(&q); err != nil {
			return err
		}
		deadline, err := check()
		if err != nil {
			return err
		}
		if err = a.installEcho(ctx, l, node, peer, p.bindings[node].Listen, j.Rev, j.Epoch); err != nil {
			return err
		}
		if err = j.StartCommand(ctx, a.DB, peer, q); err != nil {
			return err
		}
		r, until, sendErr := peer.Send(ctx, q, deadline, check)
		if err = j.FinishCommand(ctx, a.DB, q, r, until, sendErr); err != nil {
			return err
		}
		if sendErr != nil {
			return sendErr
		}
		for _, it := range q.Items {
			a.leases.notes.Delete(engine.Resource{Node: node, ID: it.ResourceID, Generation: j.Rev})
		}
	}
	a.routes.forget(j.Owner.ID)
	a.routes.submit(j.Owner.ID, false)
	return nil
}

// A stop request can preempt an automatic recovery even when its worker is
// blocked in an RPC. Only replace this specific journal, never a user edit.
func (c *Call) interruptRecovery(kind, action string) Result {
	id := c.Body.I("id")
	ctx := c.Ctx
	owner := nft.OwnerRef{Kind: kind, ID: id}
	res := c.local(func(tx *sql.Tx) error {
		var row Row
		var e error
		if kind == "chain" {
			if !c.Admin() {
				return store.ErrConflict
			}
			row, e = store.One(ctx, tx, "SELECT * FROM forward_chain WHERE id=? FOR UPDATE", id)
		} else {
			_, row, e = lockedForward(ctx, tx, id)
			if e == nil && !c.Admin() && row.I("user_id") != c.Actor.ID {
				return store.ErrConflict
			}
		}
		if e != nil {
			return e
		}
		if c.managed {
			if kind == "chain" {
				j, err := store.One(ctx, tx, "SELECT kind FROM chain_cleanup WHERE chain_id=? FOR UPDATE", id)
				if err != nil {
					return err
				}
				k := j.S("kind")
				if k == "nft-"+action {
					return nil
				}
				if k != "switch-gost" && k != "nft-deploy" && k != "nft-route" && !recoveryStage(k) && !(k == pathJournal && row.S("effective_engine") == "nftables") {
					return interruptTrial(ctx, tx, kind, id, action)
				}
				if err = recordStop(ctx, tx, kind, id, action); err != nil {
					return err
				}
				if err = store.RequireOne(ctx, tx, "UPDATE chain_cleanup SET kind=? WHERE chain_id=? AND kind=?", "nft-"+action, id, k); err != nil {
					return err
				}
				return store.RequireOne(ctx, tx, "UPDATE forward_chain SET status=0,updated_time=? WHERE id=?", millis(), id)
			}
			return interruptTrial(ctx, tx, kind, id, action)
		}
		r, e := store.One(ctx, tx, `SELECT op_id FROM engine_operation WHERE owner_kind=? AND owner_id=? AND rev=? AND policy_epoch=? AND operation_kind=?
       AND phase IN ('PLANNED','PREPARED','DOWNSTREAM_READY','ENTRY_COMMITTED','APPLY_UNCONFIRMED') FOR UPDATE`, kind, id, row.I("desired_rev"), row.I("policy_epoch"), engine.AutoRecover)
		if e != nil {
			return e
		}
		if row.I("desired_rev") <= row.I("confirmed_rev") || row.S("effective_engine") != "nftables" {
			return store.ErrConflict
		}
		if kind == "chain" {
			if e = store.RequireOne(ctx, tx, "UPDATE chain_cleanup SET kind=? WHERE chain_id=? AND kind IN ('lease_fence','lease_settle','lease_retire','lease_deploy')", "nft-"+action, id); e != nil {
				return e
			}
			return store.RequireOne(ctx, tx, "UPDATE forward_chain SET status=0,updated_time=? WHERE id=? AND status=1", millis(), id)
		}
		if e = store.RequireOne(ctx, tx, "UPDATE forward_operation SET operation_type=?,remaining=-1 WHERE forward_id=? AND engine_op_id=? AND operation_type='deploy'", action, id, r.S("op_id")); e != nil {
			return e
		}
		target := -2
		if action == "remove" {
			target = -3
		}
		return store.RequireOne(ctx, tx, "UPDATE forward SET status=?,updated_time=? WHERE id=? AND status=-3", target, millis(), id)
	})
	if res.Code != 0 {
		return Reply(409, "规则正在变更，本次操作未提交，请稍后重试", nil)
	}
	a := c.App
	a.recovery.candidates.Delete(owner)
	a.leases.changed()
	if kind == "chain" {
		a.routes.forget(id)
	}
	if kind == "forward" && action == "remove" {
		op, e := store.One(ctx, c.DB, "SELECT * FROM forward_operation WHERE forward_id=? AND operation_type='remove'", id)
		if e == nil {
			return Reply(202, "删除已受理，等待节点确认", Row{"remaining": affected(op), "operationType": "remove", "recoveryEligible": c.Admin() && c.recoverableRemoval(op)})
		}
	}
	if c.managed {
		return Reply(202, "已停止本次变更，正在等待节点确认停转", nil)
	}
	return Reply(202, "已中止自动恢复，正在等待节点确认停转", nil)
}
