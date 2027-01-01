package billing

import (
	"context"
	"database/sql"
	"encoding/json"
	"sort"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// A stamp includes BOTH the calendar interval and the manual reset generation.
// A manual reset does not change the scheduled boundary.
type Stamp struct {
	PeriodID   int64 `json:"periodId"`
	ResetEpoch int64 `json:"resetEpoch"`
}
type boundary struct {
	stamp  Stamp
	at     int64
	manual bool
	point  *wire.Position
}
type Review struct {
	StreamKey   string           `json:"streamKey"`
	Seq         int64            `json:"seq"`
	Digest      string           `json:"digest"`
	SubjectKind string           `json:"subjectKind"`
	SubjectID   int64            `json:"subjectId"`
	Stamp       Stamp            `json:"stamp"`
	Segment     int64            `json:"segment"`
	EffectiveAt int64            `json:"effectiveAt"`
	Sample      wire.MeterSample `json:"sample"`
	Before      wire.Position    `json:"before"`
	After       wire.Position    `json:"after"`
	Amount      wire.Position    `json:"amount"`
	Price       wire.Price       `json:"price"`
	Eligible    bool             `json:"eligible"`
	Reason      string           `json:"reason"`
}

func (r Review) Token() string { return wire.Fingerprint("manual-alignment", r) }

type distribution struct {
	kind    string
	id      int64
	current Stamp
	totals  map[Stamp]wire.Position
	reviews []Review
}

func (d *distribution) add(s Stamp, delta wire.Position) error {
	if delta.Total() == 0 {
		return nil
	}
	p, e := d.totals[s].Plus(delta)
	if e != nil {
		return e
	}
	d.totals[s] = p
	return nil
}
func stamp(p wire.Period) Stamp { return Stamp{PeriodID: p.PeriodID, ResetEpoch: p.ResetEpoch} }
func saveCut(ctx context.Context, tx *sql.Tx, key, k string, id, period, epoch int64, point wire.Position, at int64) error {
	b, e := json.Marshal(point)
	if e != nil {
		return e
	}
	_, e = store.Insert(ctx, tx, "billing_adjustment", Row{"stream_key": key, "seq": 0, "segment": 0, "subject_kind": k, "subject_id": id, "period_id": period, "reset_epoch": epoch,
		"digest": wire.Fingerprint("reset-point", point), "evidence": string(b), "state": "cut", "created_at": at})
	return e
}
func history(ctx context.Context, tx *sql.Tx, key, kind string, p wire.Period, state Row) ([]boundary, error) {
	current := period(state)
	if current.PeriodID < p.PeriodID || current.ResetEpoch < p.ResetEpoch {
		return nil, ErrOwnership
	}
	if current.Same(p) {
		return nil, nil
	}
	var events []boundary
	if current.PeriodID != p.PeriodID {
		rows, e := store.Rows(ctx, tx, "SELECT period_id FROM billing_period WHERE subject_kind=? AND subject_id=? AND period_id>=? ORDER BY period_id", kind, p.SubjectID, p.PeriodID)
		if e != nil {
			return nil, e
		}
		if len(rows) < 2 || rows[0].I("period_id") != p.PeriodID || rows[len(rows)-1].I("period_id") != current.PeriodID {
			return nil, ErrOwnership
		}
		for _, r := range rows[1:] {
			events = append(events, boundary{at: r.I("period_id")})
		}
	}
	if current.ResetEpoch != p.ResetEpoch {
		rows, e := store.Rows(ctx, tx, `SELECT b.*,c.evidence FROM billing_boundary b LEFT JOIN billing_adjustment c ON
 c.stream_key=? AND c.seq=0 AND c.segment=0 AND c.subject_kind=b.subject_kind AND c.subject_id=b.subject_id AND c.reset_epoch=b.reset_epoch AND c.state='cut'
 WHERE b.subject_kind=? AND b.subject_id=? AND b.reset_epoch>? ORDER BY b.reset_epoch`, key, kind, p.SubjectID, p.ResetEpoch)
		if e != nil {
			return nil, e
		}
		if int64(len(rows)) != current.ResetEpoch-p.ResetEpoch {
			return nil, ErrOwnership
		}
		for _, r := range rows {
			v := boundary{manual: true, at: r.I("effective_at"), stamp: Stamp{r.I("period_id"), r.I("reset_epoch")}}
			if r["evidence"] != nil {
				var pos wire.Position
				if wire.Strict([]byte(r.S("evidence")), &pos) != nil {
					return nil, ErrInvalid
				}
				v.point = &pos
			}
			events = append(events, v)
		}
	}
	sort.SliceStable(events, func(i, j int) bool { return events[i].at < events[j].at })
	s := stamp(p)
	for i, x := range events {
		if x.manual {
			if x.stamp.PeriodID != s.PeriodID || x.stamp.ResetEpoch != s.ResetEpoch+1 {
				return nil, ErrOwnership
			}
			s = x.stamp
		} else {
			s.PeriodID = x.at
		}
		events[i].stamp = s
	}
	return events, nil
}

// split uses differences of costs from the original segment origin. Splitting
// a GOST measurement for attribution must not add a rounding operation.
func distribute(ctx context.Context, tx *sql.Tx, packet wire.Settlement, kind string, known wire.Period, state Row, decisions map[string]bool) (distribution, error) {
	key := packet.Meter.Stream.Key()
	d := distribution{kind: kind, id: known.SubjectID, current: stamp(period(state)), totals: map[Stamp]wire.Position{}}
	events, e := history(ctx, tx, key, kind, known, state)
	if e != nil {
		return d, e
	}
	if len(events) == 0 {
		cost, e := packet.Cost()
		if e != nil {
			return d, e
		}
		return d, d.add(d.current, cost)
	}
	origin := packet.RawStart
	for _, s := range packet.Samples {
		prev := origin
		if packet.Meter.Engine == "gost" {
			origin, e = prev.Plus(s.Raw)
		} else {
			origin = s.Raw
		}
		if e != nil {
			return d, e
		}
		cost, e := packet.Price.Cost(packet.Meter.Engine, prev, origin)
		if e != nil {
			return d, e
		}
		if cost.Total() == 0 {
			continue
		}
		label := stamp(known)
		var cuts []boundary
		var ambiguous []boundary
		for _, x := range events {
			if x.point != nil {
				switch {
				case prev.Covers(*x.point):
					label = x.stamp
				case x.point.Covers(origin):
				case x.point.Covers(prev) && origin.Covers(*x.point):
					cuts = append(cuts, x)
				default:
					return d, ErrOwnership
				}
				continue
			}
			switch {
			case s.StartAt-s.UncertaintyMS >= x.at:
				label = x.stamp
			case s.EndAt+s.UncertaintyMS <= x.at:
			default:
				ambiguous = append(ambiguous, x)
			}
		}
		if len(ambiguous) > 0 {
			x := ambiguous[0]
			eligible := x.manual && len(ambiguous) == 1 && len(cuts) == 0 && s.StartAt+s.UncertaintyMS < x.at && s.EndAt-s.UncertaintyMS > x.at
			reason := "缺少可信的切分位置"
			if !x.manual {
				reason = "自然账期缺少切分证据"
			} else if eligible {
				reason = "可采用清零后的第一个可信采样点"
			}
			r := Review{key, packet.Seq, packet.Digest, kind, d.id, x.stamp, s.Order, x.at, s, prev, origin, cost, packet.Price, eligible, reason}
			if !decisions[r.Token()] {
				d.reviews = append(d.reviews, r)
				continue
			}
			// An explicit decision keeps the ambiguous amount before the first
			// uncertain boundary. All exact byte cuts below still take precedence.
		}
		consumed := wire.Position{}
		for _, cut := range cuts {
			n, e := packet.Price.Cost(packet.Meter.Engine, prev, *cut.point)
			if e != nil {
				return d, e
			}
			part, e := n.Delta(consumed)
			if e != nil {
				return d, e
			}
			if e = d.add(label, part); e != nil {
				return d, e
			}
			label, consumed = cut.stamp, n
		}
		tail, e := cost.Delta(consumed)
		if e != nil {
			return d, e
		}
		if e = d.add(label, tail); e != nil {
			return d, e
		}
	}
	return d, nil
}
func (d distribution) post(l *Ledger, p wire.Settlement, account Row) error {
	for s, amount := range d.totals {
		if amount.Total() == 0 {
			continue
		}
		if account != nil && s == d.current {
			delta, e := Add(account, int64(amount.D), int64(amount.U))
			if e != nil {
				return e
			}
			if e = l.Apply(account, delta, false); e != nil {
				return e
			}
			continue
		}
		// If a later manual reset closed this exact interval, its before-image
		// owns the late adjustment. Otherwise the natural period owns it.
		res, e := l.Tx.ExecContext(l.Ctx, `UPDATE billing_boundary SET in_flow=in_flow+?,out_flow=out_flow+? WHERE subject_kind=? AND subject_id=? AND period_id=? AND reset_epoch=?`, amount.D, amount.U, d.kind, d.id, s.PeriodID, s.ResetEpoch+1)
		if e != nil {
			return e
		}
		n, e := res.RowsAffected()
		if e != nil {
			return e
		}
		if n == 0 {
			if e = store.RequireOne(l.Ctx, l.Tx, "UPDATE billing_period SET in_flow=in_flow+?,out_flow=out_flow+? WHERE subject_kind=? AND subject_id=? AND period_id=?", amount.D, amount.U, d.kind, d.id, s.PeriodID); e != nil {
				return e
			}
		}
		state := "historical"
		if account == nil {
			state = "archived"
		}
		b, e := json.Marshal(amount)
		if e != nil {
			return e
		}
		if _, e = store.Insert(l.Ctx, l.Tx, "billing_adjustment", Row{"stream_key": p.Meter.Stream.Key(), "seq": p.Seq, "segment": -s.PeriodID, "subject_kind": d.kind, "subject_id": d.id, "period_id": s.PeriodID, "reset_epoch": s.ResetEpoch, "digest": p.Digest, "evidence": string(b), "state": state, "created_at": l.Now.UnixMilli()}); e != nil {
			return e
		}
	}
	return nil
}
