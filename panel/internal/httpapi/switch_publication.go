package httpapi

import (
	"context"
	"database/sql"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

// The switch records a goal. The ordinary publication journal records the
// exact members, decisions and operation IDs; there is no second deployer.
func (a *App) resumeManagedSwitch(ctx context.Context, t *engine.Transition) error {
	o := t.Owner
	if t.Phase == "RETIRING_NFT" {
		if err := t.Step(ctx, a.DB, "DEPLOYING_GOST"); err != nil {
			return err
		}
	}
	if t.Phase != "DEPLOYING_GOST" {
		return store.ErrConflict
	}
	var p *publication
	if o.Kind == "chain" {
		j, e := store.One(ctx, a.DB, "SELECT * FROM chain_cleanup WHERE chain_id=? AND kind='switch-gost'", o.ID)
		if e != nil {
			return e
		}
		p, e = loadChainPlan(j)
		if e != nil || p == nil || p.Switch != t.ID {
			return store.ErrConflict
		}
		if _, e = chainDeadline(ctx, a.DB, t.Details.Goal.I("user_id")); e != nil {
			return e
		}
		if e = a.publishChain(ctx, o.ID, "switch-gost", p); e != nil {
			return e
		}
		a.routes.forget(o.ID)
		if t.Details.Goal.I("status") == 1 {
			a.routes.submit(o.ID, false)
		}
	} else {
		op, e := store.One(ctx, a.DB, "SELECT * FROM forward_operation WHERE forward_id=? AND operation_type='deploy' AND engine_op_id=?", o.ID, t.ID)
		if e != nil {
			return e
		}
		var draft forwardDraft
		if wire.Decode([]byte(op.S("switch_config")), &draft) != nil || draft.Plan == nil || draft.Plan.Switch != t.ID {
			return store.ErrConflict
		}
		p = draft.Plan
		r, e := store.One(ctx, a.DB, "SELECT * FROM forward WHERE id=? AND status=-3 AND desired_rev=?", o.ID, t.Revision)
		if e != nil {
			return e
		}
		r["status"] = draft.PreviousStatus
		old, e := loadSpec(ctx, a.DB, r, nil, false)
		if e != nil {
			return e
		}
		next, e := loadSpec(ctx, a.DB, t.Details.Goal, old.Owner, false)
		if e != nil {
			return e
		}
		d := deployment{Mode: draft.Mode, Token: op.S("token"), PreviousStatus: draft.PreviousStatus, Old: old, Next: next, Plan: p, Impact: draft.Impact}
		if e = a.runPublication(ctx, d); e != nil {
			return e
		}
		if d.PreviousStatus == 1 {
			if e = a.awaitCommitted(ctx, p); e != nil {
				return e
			}
		}
	}
	budget, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	// The retiring generation is also polled by drainOld. Losing this
	// acknowledgement cannot change the confirmed business configuration.
	_ = a.cleanupOld(budget, o)
	return nil
}

func (a *App) closePaused(ctx context.Context, p *publication) error {
	if len(p.Previous) == 0 {
		return nil
	}
	if e := a.permissions.Await(ctx, p.Previous, true); e != nil {
		return e
	}
	return a.closePrevious(ctx, p)
}
func (a *App) commitChainSwitch(ctx context.Context, id int64, p *publication, live bool) error {
	o := chainOwner(id)
	if err := a.DB.Tx(ctx, func(tx *sql.Tx) error {
		r, e := store.One(ctx, tx, "SELECT * FROM forward_chain WHERE id=? FOR UPDATE", id)
		if e != nil {
			return e
		}
		t, e := engine.LoadSwitch(ctx, tx, nft.OwnerRef{Kind: o.OwnerKind, ID: o.OwnerID})
		if e != nil || t.ID != p.Switch || r.I("policy_epoch") != p.Before {
			return store.ErrConflict
		}
		goal := t.Details.Goal
		if goal.I("user_id") != r.I("user_id") || live != (goal.I("status") == 1) {
			return store.ErrConflict
		}
		if _, e = chainDeadline(ctx, tx, goal.I("user_id")); e != nil {
			return e
		}
		data := chainData(goal)
		data["desired_rev"], data["policy_epoch"], data["confirmed_rev"] = p.Revision, r.I("policy_epoch"), r.I("confirmed_rev")
		if live {
			if r.I("status") != -3 {
				return store.ErrConflict
			}
			if e = p.commit(ctx, tx, millis(), a.publicationMode()); e != nil {
				return e
			}
			data["confirmed_rev"] = p.Revision
		} else if r.I("status") != 0 {
			return store.ErrConflict
		}
		data["updated_time"] = max(millis(), r.I("updated_time")+1)
		if e = finishToGost(ctx, tx, "chain", r, p); e != nil {
			return e
		}
		if e = store.Update(ctx, tx, "forward_chain", data, "id=?", id); e != nil {
			return e
		}
		return finishJournal(ctx, tx, id, "switch-gost", false)
	}); err != nil {
		return err
	}
	if live {
		return a.awaitCommitted(ctx, p)
	}
	return nil
}

// An expired candidate must first prove finality on every touched node.
// Releasing a hold does not admit traffic. Only a newer grant can do so.
func (a *App) expireEngine(ctx context.Context, p *publication) error {
	if p.Transition != "held" || len(p.Previous) == 0 {
		return store.ErrConflict
	}
	if e := a.endTrial(ctx, p); e != nil {
		return e
	}
	o := p.Previous[0].Scope.Owner
	for _, v := range p.Previous {
		if _, e := a.changeResource(ctx, v, "close-"+p.Op, "release"); e != nil {
			return e
		}
	}
	err := a.DB.Tx(ctx, func(tx *sql.Tx) error {
		table := permission.Table(o.OwnerKind)
		r, e := store.One(ctx, tx, "SELECT * FROM "+table+" WHERE id=? AND status=-3 AND effective_engine='nftables' AND policy_epoch=? FOR UPDATE", o.OwnerID, p.Before)
		if e != nil {
			return e
		}
		ref := nft.OwnerRef{Kind: o.OwnerKind, ID: o.OwnerID}
		t, e := engine.LoadSwitch(ctx, tx, ref)
		if e != nil || t.ID != p.Switch || t.Revision != r.I("desired_rev") || t.Phase != "DEPLOYING_GOST" {
			return store.ErrConflict
		}
		at := millis()
		_, epoch, e := engine.Advance(ctx, tx, ref, p.Revision, p.Before, at, false)
		if e != nil {
			return e
		}
		if e = store.RequireOne(ctx, tx, "UPDATE rule_intent SET policy_epoch=?,updated_at=? WHERE owner_kind=? AND owner_id=? AND intent='enabled' AND policy_epoch=?", epoch, at, o.OwnerKind, o.OwnerID, p.Before); e != nil {
			return e
		}
		if e = store.RequireOne(ctx, tx, "UPDATE "+table+" SET policy_epoch=?,status=1 WHERE id=? AND status=-3", epoch, o.OwnerID); e != nil {
			return e
		}
		var ts []permission.Target
		for _, v := range p.Previous {
			if v.Scope.Owner != o || v.Purpose != "current" {
				return store.ErrConflict
			}
			v.Scope.PolicyEpoch = epoch
			v.OpID, e = control.RegisteredRecovery(ctx, tx, v.Scope, p.Op, false)
			if e != nil {
				return e
			}
			for j := range v.Required {
				v.Required[j].PolicyEpoch = epoch
			}
			if e = permission.Check(ctx, tx, v, at); e != nil {
				return e
			}
			ts = append(ts, v)
		}
		if e = permission.Publish(ctx, tx, ts, "trial-expired", at); e != nil {
			return e
		}
		if o.OwnerKind == "chain" {
			if e = finishJournal(ctx, tx, o.OwnerID, "switch-gost", false); e != nil {
				return e
			}
		} else {
			if e = releaseGost(ctx, tx, o.OwnerID); e != nil {
				return e
			}
			if e = store.RequireOne(ctx, tx, "DELETE FROM forward_operation WHERE forward_id=? AND operation_type='deploy' AND token=? AND engine_op_id=?", o.OwnerID, p.Op, t.ID); e != nil {
				return e
			}
		}
		return engine.FinishSwitch(ctx, tx, t.ID, "RESTORED", t.Revision)
	})
	if err != nil {
		return err
	}
	return restoredEngine
}
