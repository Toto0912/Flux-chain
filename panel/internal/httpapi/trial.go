package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// A trial is not refreshable. A disconnected entry may never have seen
// its command. Discard either case using the original registered origins,
// and do not publish the previous configuration until cessation is proven.
func (a *App) endTrial(ctx context.Context, p *publication) error {
	if p.ActivationUntil == 0 || p.ActivationUntil > millis() {
		return wire.ErrConflict
	}
	var failures []error
	for _, t := range ingressFirst(p.targets()) {
		if e := a.retire(ctx, t, "expired-"+p.Op); e != nil {
			failures = append(failures, e)
		}
	}
	if len(failures) > 0 {
		return errors.Join(failures...)
	}
	if p.Switch != "" || p.Reuse || len(p.Previous) == 0 {
		return nil
	}
	if p.Transition == "drain" {
		for _, t := range ingressFirst(p.Previous) {
			if e := a.retire(ctx, t, "drain-"+p.Op); e != nil {
				return e
			}
		}
		return nil
	}
	return a.closePrevious(ctx, p)
}

func (a *App) expireForward(ctx context.Context, d deployment) error {
	p := d.Plan
	if e := a.endTrial(ctx, p); e != nil {
		return e
	}
	id := d.id()
	e := a.DB.Tx(ctx, func(tx *sql.Tx) error {
		l, r, e := lockedForward(ctx, tx, id)
		if e != nil {
			return e
		}
		row, e := store.One(ctx, tx, "SELECT switch_config FROM forward_operation WHERE forward_id=? AND operation_type='deploy' AND token=? FOR UPDATE", id, p.Op)
		if e != nil {
			return e
		}
		var draft forwardDraft
		if wire.Decode([]byte(row.S("switch_config")), &draft) != nil || draft.Plan == nil || draft.Plan.Op != p.Op || draft.Plan.ActivationUntil != p.ActivationUntil || r.I("status") != -3 || r.I("policy_epoch") != p.Members[0].Target.Scope.PolicyEpoch {
			return store.ErrConflict
		}
		if e = releaseGost(ctx, tx, id); e != nil {
			return e
		}
		if _, e = tx.ExecContext(ctx, "DELETE FROM node_port_reservation WHERE owner_kind='forward' AND owner_id=? AND reservation_id=? AND phase='draining'", id, p.Op); e != nil {
			return e
		}
		if e = store.RequireOne(ctx, tx, "UPDATE forward SET desired_rev=GREATEST(desired_rev,?) WHERE id=?", p.Revision, id); e != nil {
			return e
		}
		if d.Mode == "edit" && d.PreviousStatus == 1 {
			prev, e := loadSpec(ctx, tx, r, l.Owner, true)
			if e != nil {
				return e
			}
			if e = settleSpec(l, prev); e != nil {
				return e
			}
			if allowed(prev, millis()) {
				// Fresh generation, fresh prerequisite proofs, same requested
				// old business configuration. Never replay its former approval.
				recovery := deployment{Mode: "restore", Token: wire.ID(), PreviousStatus: 1, Old: prev, Next: prev}
				if e = a.planForward(ctx, tx, &recovery); e != nil {
					return e
				}
				if e = reserveGost(ctx, tx, prev, recovery.Token, "GOST_PENDING"); e != nil {
					return e
				}
				if e = recovery.Plan.declare(ctx, tx, "restore", recovery.Plan.Members[0].Target.Scope.Owner); e != nil {
					return e
				}
				return store.RequireOne(ctx, tx, "UPDATE forward_operation SET switch_config=?,token=? WHERE forward_id=? AND token=?", recovery.draft(), recovery.Token, id, p.Op)
			}
		}
		if _, e = permission.Intent(ctx, tx, p.Members[0].Target.Scope.Owner, permission.Paused, "trial-expired", millis()); e != nil {
			return e
		}
		if e = store.RequireOne(ctx, tx, "UPDATE forward SET status=0,updated_time=? WHERE id=? AND status=-3", millis(), id); e != nil {
			return e
		}
		return store.RequireOne(ctx, tx, "DELETE FROM forward_operation WHERE forward_id=? AND token=?", id, p.Op)
	})
	if e == nil {
		a.reasons.Store(id, "短时放行已结束，原配置需重新核实")
	}
	return e
}

func (a *App) expireChain(ctx context.Context, id int64, mode string, p *publication) error {
	if e := a.endTrial(ctx, p); e != nil {
		return e
	}
	return a.DB.Tx(ctx, func(tx *sql.Tx) error {
		r, e := store.One(ctx, tx, "SELECT * FROM forward_chain WHERE id=? FOR UPDATE", id)
		if e != nil {
			return e
		}
		j, e := store.One(ctx, tx, "SELECT * FROM chain_cleanup WHERE chain_id=? AND kind=? FOR UPDATE", id, mode)
		if e != nil {
			return e
		}
		held, e := loadChainPlan(j)
		if e != nil || held == nil || held.Op != p.Op || r.I("policy_epoch") != p.Members[0].Target.Scope.PolicyEpoch || p.ActivationUntil != held.ActivationUntil {
			return store.ErrConflict
		}
		if mode == "edit" && p.Transition != "restore" {
			before, e := savedChain(j.S("previous_config"))
			if e != nil || before.I("id") != id {
				return store.ErrConflict
			}
			before["desired_rev"] = max(p.Revision, r.I("desired_rev"))
			before["policy_epoch"] = r.I("policy_epoch")
			before["updated_time"] = millis()
			if e = store.Update(ctx, tx, "forward_chain", chainData(before), "id=?", id); e != nil {
				return e
			}
			layout, e := loadLayout(ctx, tx, before)
			if e != nil {
				return e
			}
			fresh, e := a.planChain(ctx, tx, layout, "restore")
			if e != nil {
				return e
			}
			fresh.Transition = "restore"
			return saveChainPlan(ctx, tx, id, mode, before, fresh)
		}
		if _, e = permission.Intent(ctx, tx, chainOwner(id), permission.Paused, "trial-expired", millis()); e != nil {
			return e
		}
		if e = store.RequireOne(ctx, tx, "UPDATE forward_chain SET status=0,desired_rev=GREATEST(desired_rev,?),updated_time=? WHERE id=?", p.Revision, millis(), id); e != nil {
			return e
		}
		return finishJournal(ctx, tx, id, mode, false)
	})
}

// Change the durable intent before a concurrent RPC returns. Its eventual
// response can never commit through the changed epoch and operation kind.
func interruptTrial(ctx context.Context, tx *sql.Tx, kind string, id int64, action string) error {
	if kind == "forward" {
		op, e := store.One(ctx, tx, "SELECT operation_type,switch_config,engine_op_id FROM forward_operation WHERE forward_id=? FOR UPDATE", id)
		if e != nil {
			return e
		}
		if op.S("operation_type") == action {
			return nil
		}
		var draft forwardDraft
		if action != "pause" && action != "remove" || op.S("operation_type") != "deploy" || op.S("engine_op_id") == "" && (wire.Decode([]byte(op.S("switch_config")), &draft) != nil || draft.Plan == nil) {
			return store.ErrConflict
		}
		if e = recordStop(ctx, tx, kind, id, action); e != nil {
			return e
		}
		if e = store.RequireOne(ctx, tx, "UPDATE forward_operation SET operation_type=?,remaining=-1 WHERE forward_id=? AND operation_type='deploy'", action, id); e != nil {
			return e
		}
		status := -2
		if action == "remove" {
			status = -3
		}
		return store.RequireOne(ctx, tx, "UPDATE forward SET status=?,updated_time=? WHERE id=? AND status=-3", status, millis(), id)
	}
	if kind != "chain" || action != "pause" && action != "delete" {
		return store.ErrConflict
	}
	j, e := store.One(ctx, tx, "SELECT * FROM chain_cleanup WHERE chain_id=? FOR UPDATE", id)
	if e != nil {
		return e
	}
	if j.S("kind") == action {
		return nil
	}
	if j.S("kind") != pathJournal && j.S("kind") != "edit" && j.S("kind") != "resume" && j.S("kind") != "create" {
		return store.ErrConflict
	}
	plan, e := loadChainPlan(j)
	if e != nil || plan == nil {
		return store.ErrConflict
	}
	if e = recordStop(ctx, tx, kind, id, action); e != nil {
		return e
	}
	if e = store.RequireOne(ctx, tx, "UPDATE chain_cleanup SET kind=? WHERE chain_id=? AND kind=?", action, id, j.S("kind")); e != nil {
		return e
	}
	return store.RequireOne(ctx, tx, "UPDATE forward_chain SET status=0,updated_time=? WHERE id=?", millis(), id)
}
