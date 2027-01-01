package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"log/slog"
	"slices"
	"time"

	"github.com/Toto0912/Flux-chain/shared/decision"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func verifyImpact(d deployment, v decision.HandoffFacts) error {
	_, e := decision.Recheck(v, d.Impact.Stamp)
	return e
}
func pendingPublication(phase string, id int64, e error) Result {
	slog.Warn("publication pending", "phase", phase, "id", id, "error", e.Error())
	return Reply(202, "操作已受理，等待节点核实监听和计量", Row{"id": id})
}

// freezeTransfer commits the reviewed choice and old identities before
// stopping a single connection. A retry uses the saved decision, even if
// the previous call lost its reply or has already retired one of the peers.
func (a *App) freezeTransfer(ctx context.Context, d deployment) error {
	p := d.Plan
	if p.Transition != "" || p.Reuse || len(p.Previous) == 0 {
		return nil
	}
	return a.DB.Tx(ctx, func(tx *sql.Tx) error {
		_, r, e := lockedForward(ctx, tx, d.id())
		if e != nil {
			return e
		}
		if r.I("status") != -3 || r.I("policy_epoch") != p.Before || r.I("desired_rev") != d.Old.Rule.I("desired_rev") {
			return store.ErrConflict
		}
		at := millis()
		p.Transition = "held"
		if d.Impact != nil {
			old, e := loadSpec(ctx, tx, d.Old.Rule, nil, true)
			if e != nil {
				return e
			}
			next, e := loadSpec(ctx, tx, d.Next.Rule, old.Owner, true)
			if e != nil {
				return e
			}
			facts, e := a.handoff(ctx, tx, old, next, at)
			if e != nil {
				return e
			}
			if e = verifyImpact(d, facts); e != nil {
				return e
			}
			if d.Impact.Choice == "drain" {
				p.Transition = "drain"
				if e = p.pinDrain(ctx, tx, at); e != nil {
					return e
				}
				if e = reserveGost(ctx, tx, old, p.Op, "draining"); e != nil {
					return e
				}
			}
		}
		if e = permission.Hold(ctx, tx, p.Previous, p.Op, at); e != nil {
			return e
		}
		return store.RequireOne(ctx, tx, "UPDATE forward_operation SET switch_config=? WHERE forward_id=? AND token=? AND operation_type='deploy'", d.draft(), d.id(), p.Op)
	})
}
func (a *App) replaceOld(ctx context.Context, d deployment) error {
	p := d.Plan
	if err := a.freezeTransfer(ctx, d); err != nil {
		return err
	}
	if p.Transition == "drain" {
		return a.startDrain(ctx, p)
	}
	return a.holdPrevious(ctx, p)
}

func ingressFirst(previous []permission.Target) []permission.Target {
	ts := slices.Clone(previous)
	slices.SortStableFunc(ts, func(a, b permission.Target) int {
		if a.Scope.Object.Role == b.Scope.Object.Role {
			return 0
		}
		if a.Scope.Object.Role == "entry" {
			return -1
		}
		if b.Scope.Object.Role == "entry" {
			return 1
		}
		return 0
	})
	return ts
}

func (a *App) holdPrevious(ctx context.Context, p *publication) error {
	for _, t := range ingressFirst(p.Previous) {
		op := "close-" + p.Op
		cmd := wire.ResourceCommand{Scope: t.Scope, HoldID: op, YieldPort: p.Switch != "" && t.Scope.Object.Engine == "nftables"}
		cmd.Sign(op, "hold", "hold")
		if _, e := a.permissions.Execute(ctx, &cmd); e != nil {
			return e
		}
	}
	return nil
}

func (a *App) closePrevious(ctx context.Context, p *publication) error {
	if p.Reuse || p.Transition == "drain" {
		return nil
	}
	for _, t := range ingressFirst(p.Previous) {
		if e := a.retire(ctx, t, "close-"+p.Op); e != nil {
			return e
		}
	}
	return nil
}
func (a *App) startDrain(ctx context.Context, p *publication) error {
	for _, t := range ingressFirst(p.Previous) {
		c := wire.ResourceCommand{Scope: t.Scope, Until: p.DrainUntil}
		c.Sign("drain-"+p.Op, "drain", "drain")
		answer, e := a.permissions.Execute(ctx, &c)
		if e != nil {
			return e
		}
		if answer.Details == nil || len(answer.Details.Drains) != len(t.Meters) {
			return wire.ErrReconcile
		}
		// Recover a price cut that took effect before DrainNew but whose
		// ACK was lost. Later proposed prices must never reach this stream.
		for i, point := range answer.Details.Drains {
			m := t.Meters[i]
			if point.Stream != m.Stream || point.BindingID != m.BindingID || point.StepID != c.Step.CommandID {
				return wire.ErrConflict
			}
			if e = a.permissions.RecoverPrice(ctx, t, m, point.PricingRev); e != nil {
				return e
			}
			if e = a.DB.Tx(ctx, func(tx *sql.Tx) error { return billing.Drain(ctx, tx, point) }); e != nil {
				return e
			}
		}
	}
	return nil
}

func (a *App) finishDrain(ctx context.Context, id int64, op string) error {
	if !a.rules.claim(id) {
		return nil
	}
	defer a.rules.release(id)
	rows, e := store.Rows(ctx, a.DB, "SELECT * FROM resource_authority WHERE owner_kind='forward' AND owner_id=? AND purpose IN ('drain','held')", id)
	if e != nil {
		return e
	}
	var ts []permission.Target
	at := millis()
	force := false
	for _, row := range rows {
		t, e := permission.Decode(row)
		if e != nil {
			return e
		}
		if t.ClosingOp != op {
			continue
		}
		if t.Purpose == "held" {
			return nil
		}
		ts = append(ts, t)
		if t.DrainUntil <= at || row.I("blocked_at") > 0 {
			force = true
			continue
		}
		if e = permission.Check(ctx, a.DB, t, at); e != nil {
			if errors.Is(e, wire.ErrRestricted) || errors.Is(e, sql.ErrNoRows) || errors.Is(e, wire.ErrReconcile) {
				force = true
				continue
			}
			return e
		}
	}
	// A retired entry can leave a remote exit awaiting its own clean-up.
	// No additional business can arrive through that generation.
	if !force {
		for _, t := range ts {
			if t.Scope.Object.Role != "entry" {
				continue
			}
			proof, e := a.changeResource(ctx, t, "drain-"+op, "inspect")
			if e != nil {
				return e
			}
			if proof.Details == nil || proof.Details.Active != 0 {
				return nil
			}
		}
	}
	var pending []error
	for _, t := range ingressFirst(ts) {
		if e = a.retire(ctx, t, "drain-"+op); e != nil {
			pending = append(pending, e)
		}
	}
	if len(pending) > 0 {
		return errors.Join(pending...)
	}
	_, e = a.DB.ExecContext(ctx, "DELETE FROM node_port_reservation WHERE owner_kind='forward' AND owner_id=? AND reservation_id=? AND BINARY phase='draining'", id, op)
	return e
}
func (a *App) pollDrains(ctx context.Context) error {
	if !a.managed {
		return nil
	}
	rows, e := store.Rows(ctx, a.DB, "SELECT DISTINCT owner_id,reservation_id FROM node_port_reservation WHERE owner_kind='forward' AND BINARY phase='draining'")
	if e != nil {
		return e
	}
	dispatch(ctx, rows, 6, func(ctx context.Context, row Row) {
		work, cancel := context.WithTimeout(ctx, 6*time.Second)
		defer cancel()
		if e := a.finishDrain(work, row.I("owner_id"), row.S("reservation_id")); e != nil {
			a.reasons.Store(row.I("owner_id"), "等待旧连接清理确认")
		}
	})
	return nil
}

// pinDrain runs while all previous grants are locked. The same cutoff is
// stored with every held member, including a restart during the handover.
func (p *publication) pinDrain(ctx context.Context, tx *sql.Tx, at int64) error {
	// Freeze the earliest confirmed deadline of the old path.
	// Store it with Hold. A retry, a new grant or a longer
	// authorization on the replacement must never restart it.
	for _, t := range p.Previous {
		v, e := store.One(ctx, tx, "SELECT applied_until,blocked_at FROM resource_authority WHERE scope_key=? AND purpose='current' FOR UPDATE", permission.Key(t.Scope))
		if e != nil {
			return e
		}
		if v.I("blocked_at") != 0 || v.I("applied_until") <= at {
			return wire.ErrRestricted
		}
		p.DrainUntil = wire.Earliest(p.DrainUntil, v.I("applied_until"))
	}

	for i := range p.Previous {
		p.Previous[i].DrainUntil = p.DrainUntil
	}
	return nil
}
