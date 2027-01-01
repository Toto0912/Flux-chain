package permission

import (
	"context"
	"database/sql"
	"github.com/Toto0912/Flux-chain/panel/internal/control"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// Reprice runs outside the transaction issuing permission. Each stream
// moves only at its own durable counter read. A lost receipt is requested
// using the original change ID before the next version can be sent.
func (r *Runner) Reprice(ctx context.Context, t *Target) error {
	if t.Scope.Owner.OwnerKind != "forward" || len(t.Meters) == 0 {
		return nil
	}
	for _, m := range t.Meters {
		current, pending, e := billing.Prices(ctx, r.DB, m)
		if e != nil {
			return e
		}
		for _, ch := range pending {
			if ch.Previous != current.PricingRev {
				return wire.ErrConflict
			}
			point, err := r.applyPoint(ctx, *t, m, ch)
			if err != nil {
				return err
			}
			current = ch.Price(point.Base)
		}
		// The authority carries a minimum version. An existing stream must
		// use its own local base, never another protocol's offset.
		current.Base = wire.Position{}
		t.Price = current
	}
	return nil
}

func (r *Runner) applyPoint(ctx context.Context, t Target, m wire.Meter, ch wire.PriceChange) (wire.PricePoint, error) {
	c := wire.ResourceCommand{Scope: t.Scope, Prices: []wire.PriceChange{ch}}
	c.Sign(control.PriceID(t.Scope, ch.CommandID), "price", "cut-"+m.Stream.Key())
	answer, err := r.Execute(ctx, &c)
	if err != nil {
		return wire.PricePoint{}, err
	}
	if answer.Details == nil || len(answer.Details.Prices) != 1 {
		return wire.PricePoint{}, wire.ErrReconcile
	}
	point := answer.Details.Prices[0]
	if point.Change != ch {
		return wire.PricePoint{}, wire.ErrConflict
	}
	if err = r.DB.Tx(ctx, func(tx *sql.Tx) error { return billing.ApplyPrice(ctx, tx, point) }); err != nil {
		return wire.PricePoint{}, err
	}
	return point, nil
}
func (r *Runner) RecoverPrice(ctx context.Context, t Target, m wire.Meter, through int64) error {
	current, pending, e := billing.Prices(ctx, r.DB, m)
	if e != nil {
		return e
	}
	for _, ch := range pending {
		if current.PricingRev >= through {
			break
		}
		if ch.Previous != current.PricingRev {
			return wire.ErrConflict
		}
		point, e := r.applyPoint(ctx, t, m, ch)
		if e != nil {
			return e
		}
		current = ch.Price(point.Base)
	}
	if current.PricingRev != through {
		return wire.ErrReconcile
	}
	return nil
}
