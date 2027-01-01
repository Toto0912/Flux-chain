package billing

import (
	"context"
	"database/sql"
	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"math/big"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func sameRate(x, y string) bool {
	a, ok := new(big.Rat).SetString(x)
	b, valid := new(big.Rat).SetString(y)
	return ok && valid && a.Cmp(b) == 0
}
func insertPrice(ctx context.Context, tx *sql.Tx, key string, p wire.Price, command, state string, at int64) error {
	if !p.Valid() {
		return ErrInvalid
	}
	v, _ := new(big.Rat).SetString(p.Ratio)
	if !sameRate(p.Ratio, v.FloatString(1)) {
		return ErrInvalid
	}
	_, e := store.Insert(ctx, tx, "meter_price", Row{"stream_key": key, "pricing_rev": p.PricingRev, "traffic_ratio": p.Ratio, "flow_mode": p.FlowMode,
		"base_d": p.Base.D, "base_u": p.Base.U, "command_id": command, "state": state, "applied_at": store.OptionalTime(at)})
	return e
}
func priceFrom(r Row) (wire.Price, error) {
	base, e := position(r, "base")
	return wire.Price{PricingRev: r.I("pricing_rev"), Ratio: r.S("traffic_ratio"), FlowMode: r.I("flow_mode"), Base: base}, e
}
func verifyPrice(ctx context.Context, tx *sql.Tx, key string, p wire.Price, end wire.Position, final bool) error {
	r, e := store.One(ctx, tx, "SELECT * FROM meter_price WHERE stream_key=? AND pricing_rev=?", key, p.PricingRev)
	if e != nil {
		return e
	}
	prices, e := priceFrom(r)
	if e != nil || !sameRate(prices.Ratio, p.Ratio) || prices.FlowMode != p.FlowMode || prices.Base != p.Base {
		return ErrOwnership
	}
	switch r.S("state") {
	case "active":
		return nil
	case "closed":
		to, e := position(r, "end")
		if e == nil && to.Covers(end) && !final {
			return nil
		}
	}
	return ErrOwnership
}

func PriceChanged(old, next Row) bool {
	return !sameRate(old.S("traffic_ratio"), next.S("traffic_ratio")) || old.I("flow") != next.I("flow")
}

// PlanPrice is called under the tunnel lock. Each affected stream has a
// serial queue; a later save cannot replace a possibly applied intermediate step.
func PlanPrice(ctx context.Context, tx *sql.Tx, tid int64, old, next Row, command string, at int64) error {
	if !PriceChanged(old, next) {
		return nil
	}
	if command == "" || command == "origin" {
		return ErrInvalid
	}
	rows, e := store.Rows(ctx, tx, "SELECT * FROM meter_stream WHERE tunnel_id=? AND owner_kind='forward' AND state='active' ORDER BY stream_key FOR UPDATE", tid)
	if e != nil {
		return e
	}
	owners := map[int64]bool{}
	for _, r := range rows {
		key := r.S("stream_key")
		existing, e := lookup(ctx, tx, "SELECT * FROM meter_price WHERE stream_key=? AND command_id=?", key, command)
		if e != nil {
			return e
		}
		if existing != nil {
			if !sameRate(existing.S("traffic_ratio"), next.S("traffic_ratio")) || existing.I("flow_mode") != next.I("flow") {
				return ErrInvalid
			}
			continue
		}
		rev, e := store.Scalar(ctx, tx, "SELECT MAX(pricing_rev) FROM meter_price WHERE stream_key=?", key)
		if e != nil {
			return e
		}
		f, ok := new(big.Rat).SetString(next.S("traffic_ratio"))
		if !ok {
			return ErrInvalid
		}
		if e = insertPrice(ctx, tx, key, wire.Price{PricingRev: rev + 1, Ratio: f.FloatString(1), FlowMode: next.I("flow")}, command, "pending", 0); e != nil {
			return e
		}
		if id := r.I("owner_id"); !owners[id] {
			if e = QueueOwner(ctx, tx, "forward", id, "price", false, at); e != nil {
				return e
			}
			owners[id] = true
		}
	}
	if len(owners) > 0 {
		return control.Prices(ctx, tx, tid, command, next.S("traffic_ratio"), next.I("flow"), at)
	}
	return nil
}
func Prices(ctx context.Context, q store.Queryer, m wire.Meter) (wire.Price, []wire.PriceChange, error) {
	var p wire.Price
	var pending []wire.PriceChange
	list, e := store.Rows(ctx, q, "SELECT * FROM meter_price WHERE stream_key=? AND state IN ('active','pending') ORDER BY pricing_rev", m.Stream.Key())
	if e != nil {
		return p, nil, e
	}
	if len(list) == 0 || list[0].S("state") != "active" {
		return p, nil, ErrOwnership
	}
	if p, e = priceFrom(list[0]); e != nil {
		return p, nil, e
	}
	for _, r := range list[1:] {
		rev := r.I("pricing_rev")
		pending = append(pending, wire.PriceChange{Stream: m.Stream, BindingID: m.BindingID, CommandID: r.S("command_id"), Previous: rev - 1, PricingRev: rev, Ratio: r.S("traffic_ratio"), FlowMode: r.I("flow_mode")})
	}
	return p, pending, nil
}
func ApplyPrice(ctx context.Context, tx *sql.Tx, point wire.PricePoint) error {
	c := point.Change
	if !c.Valid() || point.At <= 0 {
		return ErrInvalid
	}
	key := c.Stream.Key()
	m, e := store.One(ctx, tx, "SELECT * FROM meter_stream WHERE stream_key=? FOR UPDATE", key)
	if e != nil {
		return e
	}
	if m.S("binding_id") != c.BindingID {
		return ErrOwnership
	}
	r, e := store.One(ctx, tx, "SELECT * FROM meter_price WHERE stream_key=? AND pricing_rev=? FOR UPDATE", key, c.PricingRev)
	if e != nil {
		return e
	}
	if r.S("command_id") != c.CommandID || !sameRate(r.S("traffic_ratio"), c.Ratio) || r.I("flow_mode") != c.FlowMode {
		return ErrOwnership
	}
	if r.S("state") != "pending" {
		p, e := position(r, "base")
		if e != nil || p != point.Base || point.At != r.I("applied_at") {
			return ErrOwnership
		}
		return nil
	}
	current, _, e := Prices(ctx, tx, wire.Meter{Stream: c.Stream, BindingID: c.BindingID})
	if e != nil {
		return e
	}
	pos, e := position(m, "raw")
	if e != nil || m.S("state") != "active" || current.PricingRev != c.Previous || m.I("pricing_rev") != c.Previous || !point.Base.Covers(pos) || !point.Base.Covers(current.Base) {
		return ErrOwnership
	}
	if e = store.RequireOne(ctx, tx, "UPDATE meter_price SET end_d=?,end_u=?,state='closed' WHERE stream_key=? AND pricing_rev=? AND state='active'", point.Base.D, point.Base.U, key, c.Previous); e != nil {
		return e
	}
	if e = store.RequireOne(ctx, tx, "UPDATE meter_price SET base_d=?,base_u=?,applied_at=?,state='active' WHERE stream_key=? AND pricing_rev=? AND state='pending'", point.Base.D, point.Base.U, point.At, key, c.PricingRev); e != nil {
		return e
	}
	return store.RequireOne(ctx, tx, "UPDATE meter_stream SET pricing_rev=?,updated_at=? WHERE stream_key=?", c.PricingRev, point.At, key)
}

// Drain is accepted only after all earlier node-side changes have been
// recovered, independent of the arrival order of their receipts.
func Drain(ctx context.Context, tx *sql.Tx, d wire.DrainPoint) error {
	key := d.Stream.Key()
	r, e := store.One(ctx, tx, "SELECT * FROM meter_stream WHERE stream_key=? FOR UPDATE", key)
	if e != nil {
		return e
	}
	if d.StepID == "" || d.At <= 0 || d.BindingID != r.S("binding_id") || d.PricingRev != r.I("pricing_rev") {
		return ErrOwnership
	}
	if r.S("state") == "draining" || r.S("state") == "ended" {
		return nil
	}
	p, _, e := Prices(ctx, tx, wire.Meter{Stream: d.Stream})
	if e != nil {
		return e
	}
	if r.S("state") != "active" || !d.Raw.Covers(p.Base) {
		return ErrOwnership
	}
	if _, e = tx.ExecContext(ctx, "UPDATE meter_price SET state='inapplicable' WHERE stream_key=? AND state='pending'", key); e != nil {
		return e
	}
	return store.RequireOne(ctx, tx, "UPDATE meter_stream SET state='draining',updated_at=? WHERE stream_key=?", d.At, key)
}
