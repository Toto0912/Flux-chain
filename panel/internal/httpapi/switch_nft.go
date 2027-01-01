package httpapi

import (
	"context"
	"database/sql"
	"errors"

	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

func attachSwitch(ctx context.Context, tx *sql.Tx, j *engine.Job, old Row, restore string) error {
	if restore != "" {
		t, e := engine.LoadSwitch(ctx, tx, j.Owner)
		if e != nil || t.ID != restore || t.Phase != "RESTORING_NFT" {
			return store.ErrConflict
		}
		j.Switch = restore
		return nil
	}
	if old == nil || old.S("effective_engine") != "gost" {
		return nil
	}
	var e error
	j.FromGost = true
	j.Switch, e = engine.StartSwitch(ctx, tx, j.Owner, "nftables", j.Rev, nil)
	return e
}

func failTail(e error) bool {
	var remote *wire.RemoteError
	return errors.As(e, &remote) && remote.Kind == wire.TailUnconfirmed
}

func (a *App) stopPriorGost(ctx context.Context, j *engine.Job) error {
	t, e := engine.LoadSwitch(ctx, a.DB, j.Owner)
	if e != nil || t.ID != j.Switch {
		return store.ErrConflict
	}
	if t.Phase == "DEPLOYING_NFT" {
		return nil
	}
	if t.Phase != "STOPPING_GOST" {
		return store.ErrConflict
	}
	if a.managed {
		prior, e := a.priorGost(ctx, j)
		if e != nil {
			return e
		}
		if e = a.closeKernelIngress(ctx, j, prior); e != nil {
			return e
		}
		return t.Step(ctx, a.DB, "DEPLOYING_NFT")
	}
	var entry int64
	if j.Chain() {
		if e = a.clearChain(ctx, j.Owner.ID, true); e != nil {
			row, _ := store.One(ctx, a.DB, "SELECT resources FROM chain_cleanup WHERE chain_id=?", j.Owner.ID)
			var refs []route.Resource
			if wire.Decode([]byte(row.S("resources")), &refs) == nil && len(refs) > 0 {
				entry = refs[0].Node
			}
		}
	} else {
		op, err := store.One(ctx, a.DB, "SELECT * FROM forward_operation WHERE forward_id=? AND engine_op_id=? AND operation_type='deploy'", j.Owner.ID, j.Op)
		if err != nil {
			return err
		}
		src := endpoint{op.I("old_entry"), op.I("old_exit"), op.S("old_name")}
		entry = src.Entry
		e = a.dropEnd(ctx, src, true)
	}
	if e != nil {
		// No plan has been sent before STOPPING_GOST. An ambiguous final
		// increment cannot be retried, so abort the candidate and restore service.
		if failTail(e) {
			return a.rejectPlan(ctx, j, &engine.Rejection{Category: nft.ErrCatDefiniteNotApplied, Code: wire.TailUnconfirmed})
		}
		if entry > 0 {
			_ = t.Note(ctx, a.DB, entry, nft.PlanReceipt{}, e)
		}
		return e
	}
	return t.Step(ctx, a.DB, "DEPLOYING_NFT")
}

// Only called after every candidate has been positively removed. Keep the
// journal while restoring the old listeners so a restart can repeat the work.
func (a *App) undoFromGost(ctx context.Context, j *engine.Job) error {
	t, e := engine.LoadSwitch(ctx, a.DB, j.Owner)
	if e != nil || t.ID != j.Switch {
		return store.ErrConflict
	}
	if e = t.Step(ctx, a.DB, "RESTORING_GOST"); e != nil {
		return e
	}
	if a.managed {
		prior, e := a.priorGost(ctx, j)
		if e != nil {
			return e
		}
		for _, v := range prior.Previous {
			if v.Purpose != "held" {
				continue
			}
			if _, e = a.changeResource(ctx, v, "close-"+prior.Op, "release"); e != nil {
				return e
			}
		}
		return nil
	}
	if j.PreviousStatus != 1 {
		return nil
	}
	id := j.Owner.ID
	f, e := store.One(ctx, a.DB, "SELECT * FROM "+j.Table()+" WHERE id=? AND desired_rev=? AND policy_epoch=?", id, j.Rev, j.Epoch)
	if e != nil {
		return e
	}
	if j.Chain() {
		if _, err := chainDeadline(ctx, a.DB, f.I("user_id")); err != nil {
			return err
		}
		l, err := loadLayout(ctx, a.DB, f)
		if err != nil {
			return err
		}
		if err = a.checkMembers(ctx, a.DB, l.Definition); err != nil {
			return err
		}
		if !a.drainChain(ctx, id, false) {
			return engine.ErrEvidence
		}
		if err = a.recordChain(ctx, l); err != nil {
			return err
		}
		return a.pushChain(ctx, l, nil)
	}
	op, e := store.One(ctx, a.DB, "SELECT * FROM forward_operation WHERE forward_id=? AND engine_op_id=? AND operation_type='deploy'", id, j.Op)
	if e != nil {
		return e
	}
	s, e := loadSpec(ctx, a.DB, f, nil, false)
	if e != nil {
		return e
	}
	dest := endpoint{op.I("old_entry"), op.I("old_exit"), op.S("old_name")}
	d := deployment{Old: s, Next: s, PreviousStatus: 1, Token: op.S("token")}
	if dest != s.end() || !a.validChange(ctx, d, s) {
		return store.ErrConflict
	}
	if e = a.dropEnd(ctx, dest, false); e != nil {
		return e
	}
	if !a.validChange(ctx, d, s) {
		return store.ErrConflict
	}
	if e = a.writeGost(ctx, s, true); e != nil {
		return e
	}
	if !a.validChange(ctx, d, s) {
		return errors.Join(store.ErrConflict, a.dropEnd(ctx, dest, false))
	}
	return nil
}

// A GOST listener sharing the requested port must be closed before the
// kernel's prepare. Never guess its name or pick up an older drain.
func (a *App) priorGost(ctx context.Context, j *engine.Job) (*publication, error) {
	old, e := permission.Targets(ctx, a.DB, ownerOf(j))
	if e != nil {
		return nil, e
	}
	p := &publication{Op: j.Op, Revision: j.Rev, Before: j.PreviousEpoch}
	for _, v := range old {
		if v.Purpose == "current" || v.Purpose == "held" && v.ClosingOp == j.Op {
			if v.Scope.Object.Engine != "gost" || v.Scope.Object.Generation > j.Previous {
				return nil, store.ErrConflict
			}
			p.Previous = append(p.Previous, v)
		}
	}
	if j.PreviousStatus == 1 && len(p.Previous) == 0 {
		return nil, wire.ErrReconcile
	}
	return p, nil
}
