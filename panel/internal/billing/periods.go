package billing

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

const (
	User  = "user"
	Grant = "grant"
)

var ErrResetClock = errors.New("面板时间早于当前账期或上次清零时间，请校时后重试")
var ErrBoundary = errors.New("现有放行期限超过拟定账期，请先核实相关节点已收紧期限或停流")

func balanceKind(r Row) string {
	if r.Has("tunnel_id") {
		return Grant
	}
	return User
}
func period(v Row) wire.Period {
	return wire.Period{SubjectID: v.I("subject_id"), PeriodID: v.I("period_id"), ResetEpoch: v.I("reset_epoch"), NextResetAt: v.I("next_reset_at")}
}
func openPeriod(ctx context.Context, tx *sql.Tx, kind string, id int64, at, day int64, r Row, basis string) error {
	_, e := store.Insert(ctx, tx, "billing_period", Row{"subject_kind": kind, "subject_id": id, "period_id": at, "end_at": store.OptionalTime(store.NextBoundary(at, day)),
		"basis": basis, "reset_day": day, "original_month": r["settled_period"], "in_flow": r.I("in_flow"), "out_flow": r.I("out_flow")})
	return e
}

// InitSubject is called in the account creation transaction, including for
// grants. Migration never passes through this path.
func InitSubject(ctx context.Context, tx *sql.Tx, r Row, at int64) error {
	id, kind, day := r.I("id"), balanceKind(r), r.I("flow_reset_time")
	if id <= 0 || at <= 0 {
		return ErrInvalid
	}
	if _, e := store.Insert(ctx, tx, "billing_balance_state", Row{"subject_kind": kind, "subject_id": id, "period_id": at, "next_reset_at": store.OptionalTime(store.NextBoundary(at, day))}); e != nil {
		return e
	}
	return openPeriod(ctx, tx, kind, id, at, day, r, "new")
}

// MySQL 5.7 can reuse the highest deleted auto-increment ID on restart.
// Retained histories reserve those identities even after physical deletion.
func CreateSubject(ctx context.Context, tx *sql.Tx, r Row, at int64) (int64, error) {
	last, e := store.Scalar(ctx, tx, "SELECT COALESCE(MAX(subject_id),0) FROM billing_balance_state WHERE subject_kind=?", balanceKind(r))
	if e != nil {
		return 0, e
	}
	id, e := store.InsertAbove(ctx, tx, table(r), r, last)
	if e != nil {
		return 0, e
	}
	r["id"] = id
	return id, InitSubject(ctx, tx, r, at)
}
func balanceState(ctx context.Context, q store.Queryer, kind string, id int64, lock bool) (Row, error) {
	stmt := "SELECT * FROM billing_balance_state WHERE subject_kind=? AND subject_id=?"
	if lock {
		stmt += " FOR UPDATE"
	}
	return store.One(ctx, q, stmt, kind, id)
}
func (l *Ledger) stateFor(r Row) (Row, error) {
	state, e := balanceState(l.Ctx, l.Tx, balanceKind(r), r.I("id"), true)
	if !errors.Is(e, sql.ErrNoRows) {
		return state, e
	}
	// The built-in administrator can exist before the first service is created.
	count, err := store.Scalar(l.Ctx, l.Tx, "SELECT COUNT(*) FROM billing_period WHERE subject_kind=? AND subject_id=?", balanceKind(r), r.I("id"))
	if err != nil {
		return nil, err
	}
	if count > 0 {
		return nil, ErrOwnership
	}
	if e = InitSubject(l.Ctx, l.Tx, r, l.Now.UnixMilli()); e != nil {
		return nil, e
	}
	return balanceState(l.Ctx, l.Tx, balanceKind(r), r.I("id"), true)
}
func (l *Ledger) Settle(r Row, nextDay *int64) error {
	_, e := l.advance(r, nextDay)
	return e
}

// Use only the scheduled instant as the next period ID. A changed plan
// affects future boundaries, never the identity of the current period.
func (l *Ledger) advance(r Row, nextDay *int64) (Row, error) {
	v, e := l.stateFor(r)
	if e != nil {
		return nil, e
	}
	kind, id, day := balanceKind(r), r.I("id"), r.I("flow_reset_time")
	now := l.Now.UnixMilli()
	for v.I("next_reset_at") > 0 && v.I("next_reset_at") <= now {
		start := v.I("next_reset_at")
		if start <= v.I("period_id") {
			return nil, ErrInvalid
		}
		at := time.UnixMilli(start).In(Zone)
		after := store.NextBoundary(start, day)
		if e = store.RequireOne(l.Ctx, l.Tx, `UPDATE billing_period SET end_at=?,in_flow=?,out_flow=? WHERE subject_kind=? AND subject_id=? AND period_id=?`, start, r.I("in_flow"), r.I("out_flow"), kind, id, v.I("period_id")); e != nil {
			return nil, e
		}
		if e = store.RequireOne(l.Ctx, l.Tx, `UPDATE billing_balance_state SET period_id=?,balance_rev=balance_rev+1,next_reset_at=? WHERE subject_kind=? AND subject_id=? AND next_reset_at=?`, start, store.OptionalTime(after), kind, id, start); e != nil {
			return nil, e
		}
		v["period_id"], v["next_reset_at"], v["balance_rev"] = start, store.OptionalTime(after), v.I("balance_rev")+1
		delta := Row{"in_flow": int64(0), "out_flow": int64(0), "settled_period": Baseline(at, day)}
		if e = l.write(r, delta, true); e != nil {
			return nil, e
		}
		if e = openPeriod(l.Ctx, l.Tx, kind, id, start, day, r, "scheduled"); e != nil {
			return nil, e
		}
		if e = l.changed(r, "period"); e != nil {
			return nil, e
		}
	}
	if nextDay != nil && *nextDay != day {
		next := store.NextBoundary(now, *nextDay)
		if next != 0 && (v.I("next_reset_at") == 0 || next < v.I("next_reset_at")) {
			col := "user_id"
			if kind == Grant {
				col = "grant_id"
			}
			n, err := store.Scalar(l.Ctx, l.Tx, "SELECT COUNT(*) FROM resource_authority WHERE "+col+"=? AND GREATEST(applied_until,planned_until)>? AND blocked_at IS NULL", id, next)
			if err != nil {
				return nil, err
			}
			if n > 0 {
				return nil, ErrBoundary
			}
		}
		if e = store.RequireOne(l.Ctx, l.Tx, `UPDATE billing_balance_state SET next_reset_at=?,planned_limit=NULL,balance_rev=balance_rev+1 WHERE subject_kind=? AND subject_id=? AND period_id=?`, store.OptionalTime(next), kind, id, v.I("period_id")); e != nil {
			return nil, e
		}
		if e = store.RequireOne(l.Ctx, l.Tx, `UPDATE billing_period SET reset_day=?,end_at=? WHERE subject_kind=? AND subject_id=? AND period_id=?`, *nextDay, store.OptionalTime(next), kind, id, v.I("period_id")); e != nil {
			return nil, e
		}
		if e = l.write(r, Row{"flow_reset_time": *nextDay, "settled_period": Baseline(l.Now, *nextDay)}, false); e != nil {
			return nil, e
		}
		if e = l.changed(r, "calendar"); e != nil {
			return nil, e
		}
		v["next_reset_at"], v["balance_rev"] = store.OptionalTime(next), v.I("balance_rev")+1
	}
	return v, nil
}
func (l *Ledger) changeBalance(r Row, delta Row) error {
	v, e := l.stateFor(r)
	if e != nil {
		return e
	}
	kind, id := balanceKind(r), r.I("id")
	if e = store.RequireOne(l.Ctx, l.Tx, "UPDATE billing_balance_state SET balance_rev=balance_rev+1 WHERE subject_kind=? AND subject_id=?", kind, id); e != nil {
		return e
	}
	if delta.Has("in_flow") || delta.Has("out_flow") {
		merged := r.Copy()
		for k, d := range delta {
			merged[k] = d
		}
		if e = store.RequireOne(l.Ctx, l.Tx, "UPDATE billing_period SET in_flow=?,out_flow=? WHERE subject_kind=? AND subject_id=? AND period_id=?", merged.I("in_flow"), merged.I("out_flow"), kind, id, v.I("period_id")); e != nil {
			return e
		}
	}
	return nil
}
func (l *Ledger) Apply(r, delta Row, reset bool) error {
	if reset {
		return l.Clear(r, l.Owner.I("id"), nil)
	}
	if d := delta.I("flow_reset_time"); delta.Has("flow_reset_time") && d != r.I("flow_reset_time") {
		if e := l.Settle(r, &d); e != nil {
			return e
		}
	}
	changed := false
	for _, key := range []string{"status", "exp_time", "flow"} {
		if delta.Has(key) && delta.I(key) != r.I(key) {
			changed = true
			break
		}
	}
	if changed || delta.Has("in_flow") || delta.Has("out_flow") {
		if e := l.changeBalance(r, delta); e != nil {
			return e
		}
	}
	if e := l.write(r, delta, false); e != nil {
		return e
	}
	if changed {
		return l.changed(r, "account")
	}
	return nil
}

// Clear never advances the scheduled period. Positions, when available,
// come from verified reads at the effective time, not from the UI.
func (l *Ledger) Clear(r Row, actor int64, cuts []ObservedCut) error {
	v, e := l.advance(r, nil)
	if e != nil {
		return e
	}
	k, id, epoch := balanceKind(r), r.I("id"), v.I("reset_epoch")+1
	now := l.Now.UnixMilli()
	// advance holds the subject balance lock. Manual epochs must retain
	// their order when a late sample is split by effective time.
	minimum := v.I("period_id")
	if epoch > 1 {
		prev, err := store.Scalar(l.Ctx, l.Tx, "SELECT effective_at FROM billing_boundary WHERE subject_kind=? AND subject_id=? AND reset_epoch=? FOR UPDATE", k, id, epoch-1)
		if err != nil {
			return err
		}
		minimum = max(minimum, prev)
	}
	if now < minimum {
		return ErrResetClock
	}
	_, e = store.Insert(l.Ctx, l.Tx, "billing_boundary", Row{"subject_kind": k, "subject_id": id, "reset_epoch": epoch, "period_id": v.I("period_id"), "effective_at": now, "actor_id": actor, "in_flow": r.I("in_flow"), "out_flow": r.I("out_flow")})
	if e != nil {
		return e
	}
	if e = store.RequireOne(l.Ctx, l.Tx, "UPDATE billing_balance_state SET reset_epoch=?,balance_rev=balance_rev+1 WHERE subject_kind=? AND subject_id=? AND reset_epoch=?", epoch, k, id, epoch-1); e != nil {
		return e
	}
	if e = store.RequireOne(l.Ctx, l.Tx, "UPDATE billing_period SET in_flow=0,out_flow=0 WHERE subject_kind=? AND subject_id=? AND period_id=?", k, id, v.I("period_id")); e != nil {
		return e
	}
	if e = l.saveClearPoints(k, period(v), cuts); e != nil {
		return e
	}
	if e = l.write(r, Row{"in_flow": int64(0), "out_flow": int64(0)}, true); e != nil {
		return e
	}
	return l.changed(r, "clear")
}
