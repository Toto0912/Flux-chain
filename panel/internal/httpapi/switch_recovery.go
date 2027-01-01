package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/session"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

func (a *App) discardGost(ctx context.Context, t *engine.Transition) error {
	if t.Owner.Kind == "chain" {
		if !a.drainChain(ctx, t.Owner.ID, false) {
			return session.ErrUnknown
		}
		return nil
	}
	op, e := store.One(ctx, a.DB, "SELECT * FROM forward_operation WHERE forward_id=? AND engine_op_id=?", t.Owner.ID, t.ID)
	if e != nil {
		return e
	}
	return a.dropEnd(ctx, endpoint{op.I("new_entry"), op.I("new_exit"), op.S("new_name")}, false)
}
func (a *App) denySwitch(ctx context.Context, t *engine.Transition) error {
	if t.Owner.Kind != "forward" {
		return store.ErrConflict
	}
	cancelCtx, cancel := context.WithTimeout(a.ctx, 6*time.Second)
	defer cancel()
	_, e := a.DB.ExecContext(cancelCtx, `UPDATE forward f JOIN forward_operation op ON op.forward_id=f.id SET f.status=-2,op.operation_type='pause',op.remaining=-1 WHERE f.id=? AND f.status=-3 AND op.engine_op_id=? AND op.operation_type='deploy'`, t.Owner.ID, t.ID)
	if e != nil {
		return e
	}
	return errors.Join(store.ErrConflict, a.discardGost(cancelCtx, t))
}
func (a *App) gostFailed(ctx context.Context, t *engine.Transition, cause error) error {
	// A lost acknowledgement is not a failed installation. The next pass
	// removes the candidate explicitly before attempting to open it again.
	if ctx.Err() != nil || errors.Is(cause, session.ErrUnknown) {
		return cause
	}
	if err := a.discardGost(ctx, t); err != nil {
		return err
	}
	if t.Owner.Kind == "chain" {
		r, e := a.chain(ctx, t.Owner.ID)
		if e != nil {
			return e
		}
		d, e := definition(ctx, a.DB, r)
		if e != nil {
			return e
		}
		if err := a.chainCheck(d).err(); err != nil {
			return cause
		}
	} else {
		r, e := store.One(ctx, a.DB, "SELECT * FROM forward WHERE id=? AND status=-3", t.Owner.ID)
		if e != nil {
			return e
		}
		s, e := loadSpec(ctx, a.DB, r, nil, false)
		if e != nil {
			return e
		}
		if !allowed(s, millis()) {
			return a.denySwitch(ctx, t)
		}
		if err := a.forwardCheck(s).err(); err != nil {
			return cause
		}
	}
	if e := t.Step(ctx, a.DB, "RESTORING_NFT"); e != nil {
		return e
	}
	return a.restoreNft(ctx, t)
}

// The stopped nftables generation is never leased again. Reconstruct the
// old configuration using a new revision and a new accounting binding.
func (a *App) restoreNft(ctx context.Context, t *engine.Transition) error {
	c := &Call{App: a, Ctx: ctx, restoring: t.ID}
	id := t.Owner.ID
	var res Result
	if t.Owner.Kind == "chain" {
		r, e := a.chain(ctx, id)
		if e != nil || r.S("pending_operation") != "switch-gost" {
			return store.ErrConflict
		}
		next := r.Copy()
		next["status"] = t.Details.Goal.I("status")
		next["updated_time"] = millis()
		res = a.registerChain(c, "recover", r, next)
	} else {
		f, e := store.One(ctx, a.DB, "SELECT * FROM forward WHERE id=? AND status=-3 AND desired_rev=?", id, t.Revision)
		if e != nil {
			return e
		}
		next := forwardFields(f)
		next["id"], next["user_id"], next["status"] = id, f.I("user_id"), t.Details.Goal.I("status")
		res = a.registerForward(c, "recover", "", f, next)
	}
	if res.Code == 0 {
		return restoredEngine
	}
	return engine.ErrEvidence
}
func (c *Call) replaceSwitchIntent(tx *sql.Tx, kind string, id int64) error {
	if c.restoring == "" {
		return nil
	}
	t, e := engine.LoadSwitch(c.Ctx, tx, nft.OwnerRef{Kind: kind, ID: id})
	if e != nil || t.ID != c.restoring || t.Phase != "RESTORING_NFT" {
		return store.ErrConflict
	}
	if kind == "chain" {
		return finishJournal(c.Ctx, tx, id, "switch-gost", false)
	}
	if e = store.RequireOne(c.Ctx, tx, "DELETE FROM forward_operation WHERE forward_id=? AND engine_op_id=? AND operation_type='deploy'", id, t.ID); e != nil {
		return e
	}
	return releaseGost(c.Ctx, tx, id)
}
