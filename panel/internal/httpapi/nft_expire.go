package httpapi

import (
	"context"
	"database/sql"

	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

// A committed switch no longer needs the old, reversibly fenced GOST
// listener. retry_at on an otherwise successful operation carries the work
// across crashes independently of the new rule's running state.
func (a *App) closeCommittedGost(ctx context.Context, o nft.OwnerRef) error {
	ops, e := store.Rows(ctx, a.DB, "SELECT op_id,rev FROM engine_operation WHERE owner_kind=? AND owner_id=? AND phase IN ('CONFIRMED','DONE') AND retry_at>0 AND failure_category IS NULL", o.Kind, o.ID)
	if e != nil || len(ops) == 0 {
		return e
	}
	ts, e := permission.Targets(ctx, a.DB, wire.Owner{OwnerKind: o.Kind, OwnerID: o.ID})
	if e != nil {
		return e
	}
	for _, row := range ops {
		op := row.S("op_id")
		for _, v := range ingressFirst(ts) {
			if v.ClosingOp != op || v.Purpose != "held" || v.Scope.Object.Engine != "gost" {
				continue
			}
			if v.Scope.Object.Generation >= row.I("rev") {
				return store.ErrConflict
			}
			if e = a.retire(ctx, v, "close-"+op); e != nil {
				return e
			}
		}
		if e = store.RequireOne(ctx, a.DB, "UPDATE engine_operation SET retry_at=0 WHERE op_id=? AND phase IN ('CONFIRMED','DONE') AND failure_category IS NULL", op); e != nil {
			return e
		}
	}
	return nil
}

const expiredKernel = "TRIAL_EXPIRED"

// Never replay prepare after partial retirement. The durable operation
// disambiguates "the last candidate was removed" from "not yet decided".
// Do this before requiring a live peer for every member of the failed plan.
func (a *App) trialRecovery(ctx context.Context, j *engine.Job, row Row) (bool, error) {
	expired := row.S("phase") == "BLOCKED" && row.S("failure_category") == expiredKernel
	if row.S("phase") == "BLOCKED" && row.S("failure_category") == "RESTORE_RETRY" && j.Mode == "restore" {
		return true, a.rebuildAfterDrain(ctx, j, nil)
	}
	if !expired && row.S("phase") == "BLOCKED" {
		return false, nil
	}
	ts, e := permission.Targets(ctx, a.DB, ownerOf(j))
	if e != nil {
		return true, e
	}
	at := millis()
	var candidates, held []permission.Target
	rebuild := false
	for _, v := range ts {
		if v.Purpose == "candidate" && v.OpID == j.Op {
			if v.Scope.Object.Generation != j.Rev || v.Scope.PolicyEpoch != j.Epoch || v.ActivationUntil <= 0 {
				return true, store.ErrConflict
			}
			if v.ActivationUntil > at {
				if expired {
					return true, store.ErrConflict
				}
				return false, nil
			}
			candidates = append(candidates, v)
		}
		if v.ClosingOp == j.Op {
			if v.Purpose == "held" {
				held = append(held, v)
			}
			if v.Purpose == "drain" {
				rebuild = true
			}
		}
	}
	if !expired {
		if len(candidates) == 0 {
			return false, nil
		}
		e = store.RequireOne(ctx, a.DB, `UPDATE engine_operation SET phase='BLOCKED',failure_category=?,error='短时授权已到期，正在核实原配置',retry_at=0,updated_at=?
   WHERE op_id=? AND phase IN ('PLANNED','PREPARED','DOWNSTREAM_READY','APPLY_UNCONFIRMED') AND policy_epoch=?`, expiredKernel, at, j.Op, j.Epoch)
		if e != nil {
			return true, e
		}
	}
	for _, v := range ingressFirst(candidates) {
		if e = a.retire(ctx, v, "expired-"+j.Op); e != nil {
			return true, e
		}
	}
	rows, e := store.Rows(ctx, a.DB, "SELECT * FROM engine_resource WHERE op_id=? AND generation=?", j.Op, j.Rev)
	if e != nil {
		return true, e
	}
	if rebuild {
		return true, a.rebuildAfterDrain(ctx, j, rows)
	}
	if !j.FromGost {
		for _, v := range held {
			if _, e = a.changeResource(ctx, v, "close-"+j.Op, "release"); e != nil {
				return true, e
			}
		}
	}
	return true, a.finishRejection(ctx, j, rows, j.Epoch, expiredKernel)
}

// Draining tokens must never accept new connections again. Rebuild the
// original configuration through the normal approval path with a new
// revision. The failed operation remains the retry record until registration
// and reservation of the new one commit together.
func (a *App) rebuildAfterDrain(ctx context.Context, j *engine.Job, rows []Row) error {
	if j.Chain() || j.FromGost || j.Switch != "" || !(j.Mode == "edit" && j.PreviousStatus == 1 || j.Mode == "restore" && j.PreviousStatus == -3) {
		return store.ErrConflict
	}
	if len(rows) > 0 {
		if e := a.DB.Tx(ctx, func(tx *sql.Tx) error {
			if _, e := store.One(ctx, tx, "SELECT id FROM forward WHERE id=? AND status=-3 AND policy_epoch=? AND desired_rev=? FOR UPDATE", j.Owner.ID, j.Epoch, j.Rev); e != nil {
				return e
			}
			if e := store.RetireBindings(ctx, tx, rows, false, millis()); e != nil {
				return e
			}
			if e := engine.AbortPorts(ctx, tx, j.Op); e != nil {
				return e
			}
			_, e := tx.ExecContext(ctx, "DELETE FROM engine_resource WHERE op_id=? AND generation=?", j.Op, j.Rev)
			return e
		}); e != nil {
			return e
		}
	}
	f, e := store.One(ctx, a.DB, "SELECT * FROM forward WHERE id=? AND status=-3 AND desired_rev=? AND policy_epoch=?", j.Owner.ID, j.Rev, j.Epoch)
	if e != nil {
		return e
	}
	next := forwardFields(f)
	next["id"], next["user_id"], next["status"] = j.Owner.ID, f.I("user_id"), 1
	c := &Call{App: a, Ctx: ctx}
	if r := a.registerForward(c, "restore", j.Op, f, next); r.Code != 0 {
		return engine.ErrEvidence
	}
	return nil
}
