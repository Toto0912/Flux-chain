package httpapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// Cancel only prepared identities. No admission was committed and no meter
// was registered for these candidates. The original listener, its permit
// and the original policy version have not been touched.
func (p *publication) cancelPrepared(ctx context.Context, a *App) error {
	if p.ActivationUntil != 0 || p.Reuse {
		return wire.ErrConflict
	}
	for _, m := range p.Members {
		v := wire.ResourceCommand{Scope: m.Target.Scope, Bundle: &m.Config, Meters: m.Target.Meters}
		v.Sign(p.Op, "prepare", "prepare")
		if e := control.BindCommand(ctx, a.DB, &v); e != nil {
			return e
		}
		found, e := permission.CancellationRequired(ctx, a.DB, v)
		if e != nil {
			return e
		}
		if found {
			if _, e = a.changeResource(ctx, m.Target, p.Op, "cancel"); e != nil {
				return e
			}

		}
	}
	return nil
}

type declinedForward struct {
	previous deployment
	refusal  *listenRejection
}

func (v *declinedForward) Error() string { return wire.ErrListen.Error() }

func (a *App) rejectForward(ctx context.Context, d deployment, cause error, offerRetry bool) error {
	if !errors.Is(cause, wire.ErrListen) && !errors.Is(cause, wire.ErrConflict) {
		return cause
	}
	if d.Plan.Transition != "" || d.Plan.Reuse || d.Plan.ActivationUntil != 0 {
		return wire.ErrReconcile
	}
	if e := d.Plan.cancelPrepared(ctx, a); e != nil {
		return e
	}
	var refusal *listenRejection
	if d.Mode == "create" && d.Plan.CreateRequest != "" && errors.Is(cause, wire.ErrListen) {
		if !errors.As(cause, &refusal) {
			refusal = &listenRejection{}
		}
		switch refusal.Role {
		case "entry":
			refusal.Node = d.Next.Entry.S("name")
		case "exit":
			refusal.Node = d.Next.Exit.S("name")
		}
	}
	v := &declinedForward{previous: d, refusal: refusal}
	if offerRetry && refusal != nil && refusal.busy.port > 0 {
		return v // sockets cancelled, candidate still pending until remove commits
	}
	return a.finishDecline(ctx, v, cause)
}

func (v *declinedForward) remove(ctx context.Context, tx *sql.Tx, next string) error {
	d, refusal := v.previous, v.refusal
	// Match the original operation and take locks in request/status order.
	// A failed cleanup also rolls back this receipt, including on recovery.
	if refusal != nil {
		raw, err := json.Marshal(refusal)
		if err != nil {
			return err
		}
		if err := store.RequireOne(ctx, tx, `UPDATE operation_request SET stage='listen-rejected',detail=JSON_SET(detail,'$.refusal',JSON_EXTRACT(?,'$'),'$.nextRequest',?),updated_at=?
 WHERE actor_id=? AND kind='forward-create' AND request_id=? AND result_id=? AND stage='accepted'
 AND BINARY JSON_UNQUOTE(JSON_EXTRACT(detail,'$.op'))=?`, string(raw), next, millis(), d.Next.Rule.I("user_id"), d.Plan.CreateRequest, d.id(), d.Token); err != nil {
			return err
		}
	}
	_, r, e := lockedForward(ctx, tx, d.id())
	if e != nil {
		return e
	}
	if r.I("status") != -3 || r.I("policy_epoch") != d.Plan.Before {
		return store.ErrConflict
	}
	if e = store.RequireOne(ctx, tx, "DELETE FROM forward_operation WHERE forward_id=? AND token=? AND operation_type='deploy'", d.id(), d.Token); e != nil {
		return e
	}
	if e = releaseGost(ctx, tx, d.id()); e != nil {
		return e
	}
	if d.Mode == "create" {
		if _, e = tx.ExecContext(ctx, "DELETE FROM rule_intent WHERE owner_kind='forward' AND owner_id=? AND intent='pending'", d.id()); e != nil {
			return e
		}
		return store.RequireOne(ctx, tx, "DELETE FROM forward WHERE id=? AND status=-3 AND confirmed_rev=0", d.id())
	}
	if d.Plan.Switch != "" {
		if e = cancelSwitch(ctx, tx, "forward", d.id()); e != nil {
			return e
		}
	}
	return store.RequireOne(ctx, tx, "UPDATE forward SET status=? WHERE id=? AND status=-3", d.PreviousStatus, d.id())
}

func (a *App) finishDecline(ctx context.Context, v *declinedForward, cause error) error {
	d, refusal := v.previous, v.refusal
	e := a.DB.Tx(ctx, func(tx *sql.Tx) error { return v.remove(ctx, tx, "") })
	if e != nil {
		return e
	}
	a.reasons.Delete(d.id())
	if refusal != nil {
		a.portHints.remember(refusal.busy, time.Now())
		return &cleanedCreate{refusal}
	}
	if errors.Is(cause, wire.ErrListen) {
		return wire.ErrListen
	}
	return errUpdatedImpact
}

var errUpdatedImpact = errors.New("交接条件已变化，本次修改未执行，请重新核实后再保存")

func (a *App) rejectChain(ctx context.Context, id int64, mode string, p *publication, why error) error {
	if !errors.Is(why, wire.ErrListen) || p.Reuse || p.Transition != "" || p.ActivationUntil != 0 {
		return why
	}
	if e := p.cancelPrepared(ctx, a); e != nil {
		return e
	}
	e := a.DB.Tx(ctx, func(tx *sql.Tx) error {
		r, e := store.One(ctx, tx, "SELECT * FROM forward_chain WHERE id=? FOR UPDATE", id)
		if e != nil {
			return e
		}
		j, e := store.One(ctx, tx, "SELECT * FROM chain_cleanup WHERE chain_id=? AND kind=? FOR UPDATE", id, mode)
		if e != nil {
			return e
		}
		saved, e := loadChainPlan(j)
		if e != nil || saved == nil || saved.Op != p.Op || r.I("policy_epoch") != p.Before || saved.ActivationUntil != 0 {
			return store.ErrConflict
		}
		if mode == "create" {
			if _, e = tx.ExecContext(ctx, "DELETE FROM rule_intent WHERE owner_kind='chain' AND owner_id=? AND intent='pending'", id); e != nil {
				return e
			}
		} else {
			before, e := savedChain(j.S("previous_config"))
			if e != nil || before.I("id") != id {
				return store.ErrConflict
			}
			if e = store.Update(ctx, tx, "forward_chain", chainData(before), "id=?", id); e != nil {
				return e
			}
		}
		if p.Switch != "" {
			if e = cancelSwitch(ctx, tx, "chain", id); e != nil {
				return e
			}
		}
		return finishJournal(ctx, tx, id, mode, mode == "create")
	})
	if e != nil {
		return e
	}
	return wire.ErrListen
}
