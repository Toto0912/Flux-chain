package billing

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

var ErrGap = errors.New("计量缺口，待核实")

const PermanentGap = "计量缺口无法还原，受影响业务已停用"

type allocation struct {
	Kind   string        `json:"kind"`
	Stamp  Stamp         `json:"stamp"`
	Amount wire.Position `json:"amount"`
}
type receipt struct {
	ACK       *wire.SettlementACK `json:"ack,omitempty"`
	Charged   *wire.Position      `json:"charged,omitempty"` // compact success only
	Pending   *wire.Settlement    `json:"pending,omitempty"`
	Allocated []allocation        `json:"allocated,omitempty"`
}

func getReceipt(ctx context.Context, tx *sql.Tx, key string, seq int64, digest string) (receipt, bool, error) {
	r, e := lookup(ctx, tx, "SELECT * FROM meter_receipt WHERE stream_key=? AND seq=? FOR UPDATE", key, seq)
	if e != nil || r == nil {
		return receipt{}, false, e
	}
	v, e := decodeReceipt(r, digest)
	return v, true, e
}
func saveReceipt(ctx context.Context, tx *sql.Tx, p wire.Settlement, r receipt, exists bool, now int64) error {
	b, e := json.Marshal(r)
	if e != nil {
		return e
	}
	key := p.Meter.Stream.Key()
	if exists {
		return store.RequireOne(ctx, tx, "UPDATE meter_receipt SET result_json=?,final_flag=? WHERE stream_key=? AND seq=? AND digest=?", string(b), r.ACK != nil && r.ACK.StreamFinal, key, p.Seq, p.Digest)
	}
	_, e = store.Insert(ctx, tx, "meter_receipt", Row{"stream_key": key, "seq": p.Seq, "digest": p.Digest, "result_json": string(b), "final_flag": r.ACK != nil && r.ACK.StreamFinal, "created_at": now})
	return e
}

// Normal successes are written once in compact form. The full current
// ACK lives beside the cursor, in the same transaction. A stream that
// enters review pins its latest ACK before the cursor may move again.
func lastReceipt(stream Row) (wire.SettlementACK, error) {
	var a wire.SettlementACK
	if wire.Strict([]byte(stream.S("last_ack")), &a) != nil ||
		a.Stream.Key() != stream.S("stream_key") || a.Seq != stream.I("last_seq") ||
		a.Digest != stream.S("last_digest") || a.StreamFinal {
		return a, ErrOwnership
	}
	return a, nil
}

func approvals(ctx context.Context, tx *sql.Tx, p wire.Settlement) (map[string]bool, error) {
	rows, e := store.Rows(ctx, tx, "SELECT evidence FROM billing_adjustment WHERE stream_key=? AND seq=? AND state='approved' AND digest=?", p.Meter.Stream.Key(), p.Seq, p.Digest)
	if e != nil {
		return nil, e
	}
	result := map[string]bool{}
	for _, r := range rows {
		var v Review
		if wire.Strict([]byte(r.S("evidence")), &v) != nil || v.Digest != p.Digest {
			return nil, ErrInvalid
		}
		result[v.Token()] = true
	}
	return result, nil
}
func hold(ctx context.Context, tx *sql.Tx, p wire.Settlement, dist []distribution, exists bool, now int64) error {
	record := receipt{Pending: &p}
	for _, d := range dist {
		for s, amount := range d.totals {
			record.Allocated = append(record.Allocated, allocation{d.kind, s, amount})
		}
		for _, item := range d.reviews {
			b, e := json.Marshal(item)
			if e != nil {
				return e
			}
			state := "unresolved"
			if item.Eligible {
				state = "review"
			}
			if _, e = tx.ExecContext(ctx, `INSERT INTO billing_adjustment(stream_key,seq,segment,subject_kind,subject_id,period_id,reset_epoch,digest,evidence,state,created_at) VALUES(?,?,?,?,?,?,?,?,?,?,?) ON DUPLICATE KEY UPDATE evidence=IF(state='approved',evidence,VALUES(evidence)),state=IF(state='approved',state,VALUES(state))`, item.StreamKey, p.Seq, item.Segment, d.kind, d.id, item.Stamp.PeriodID, item.Stamp.ResetEpoch, p.Digest, string(b), state, now); e != nil {
				return e
			}
		}
	}
	return saveReceipt(ctx, tx, p, record, exists, now)
}

// nextPosition is shared by settlement and administrative review. A decision
// never moves the trusted cursor or authorizes an end-of-stream recovery.
func nextPosition(stream Row, c wire.Cursor, p wire.Settlement, detached, reviewing bool) (order, end int64, recovered *GapRecord, err error) {
	if c.Final || p.Seq != c.Seq+1 || p.RawStart != c.Raw || p.Price.PricingRev > stream.I("pricing_rev") {
		return 0, 0, nil, ErrOwnership
	}
	order, end = stream.I("last_order"), stream.I("last_end")
	if len(p.Samples) > 0 {
		if p.Samples[0].Order != order+1 || p.Samples[0].StartAt < end {
			return 0, 0, nil, ErrOwnership
		}
		last := p.Samples[len(p.Samples)-1]
		order, end = last.Order, last.EndAt
	}
	if p.Stop != nil && p.Stop.StoppedAt < end {
		return 0, 0, nil, ErrOwnership
	}

	switch stream.S("state") {
	case "active", "draining":
	case "gap":
		record, err := ReadGap(stream)
		gap := record.Detail
		if err != nil {
			return 0, 0, nil, err
		}
		// A missing host is different from a node reporting damaged
		// counters. Accept the original instance's continuous packets,
		// but keep the gap until a genuine terminal packet commits.
		if reviewing && (gap.Permanent || record.Recovered != nil || stream.S("cleanup_proof") != "") {
			return 0, 0, nil, ErrGap
		}
		if record.MissingTerminal && !gap.Permanent && detached && p.Meter.Engine == "gost" && stream.S("cleanup_proof") == "" && gap.LastTrusted == c.Raw && gap.LastACK == c.Seq {
			recovered = &record
		} else if p.StreamFinal || !gap.LastTrusted.Covers(p.RawEnd) || end > gap.LastAt {
			return 0, 0, nil, ErrGap
		}
	default:
		return 0, 0, nil, ErrOwnership
	}

	return order, end, recovered, nil
}

// ReviewableGap is the read-only check for the list's joined stream and
// pending receipt. Approval rechecks the original under the stream lock.
func ReviewableGap(row Row) bool {
	rec, e := decodeReceipt(row, row.S("digest"))
	if e != nil || rec.Pending == nil {
		return false
	}
	p := rec.Pending
	c, e := CheckedCursor(row, p.Meter)
	if e != nil || p.Digest != p.Sum() {
		return false
	}
	_, _, _, e = nextPosition(row, c, *p, row.I("live_forward") == 0, true)
	return e == nil
}

// Approve records a single decision. Only a retry of the original settlement
// can debit the ledger and advance the cursor. No arbitrary counter is accepted.
func Approve(ctx context.Context, db *store.DB, actor int64, item Review, reason string, at int64) error {
	return approve(ctx, db, actor, item, reason, at, false)
}

// AttributeBefore is a separate, explicit decision for an uncertain sample.
// It authorizes no new reading. Retry must still match the original evidence.
func AttributeBefore(ctx context.Context, db *store.DB, actor int64, item Review, reason string, at int64) error {
	return approve(ctx, db, actor, item, reason, at, true)
}
func approve(ctx context.Context, db *store.DB, actor int64, item Review, reason string, at int64, uncertain bool) error {
	expected := "review"
	if uncertain {
		expected = "unresolved"
	}
	reason = strings.TrimSpace(reason)
	if actor <= 0 || reason == "" || utf8.RuneCountInString(reason) > 512 || item.Eligible == uncertain || at <= 0 {
		return ErrInvalid
	}
	return Transaction(ctx, db, func(tx *sql.Tx) error {
		admin, e := store.One(ctx, tx, "SELECT role_id,status FROM user WHERE id=? FOR UPDATE", actor)
		if e != nil {
			return e
		}
		if admin.I("role_id") != 0 || admin.I("status") != 1 {
			return ErrOwnership
		}
		stream, e := store.One(ctx, tx, "SELECT * FROM meter_stream WHERE stream_key=? FOR UPDATE", item.StreamKey)
		if e != nil {
			return e
		}
		args := []any{item.StreamKey, item.Seq, item.Segment, item.SubjectKind, item.SubjectID, item.Stamp.ResetEpoch}
		where := "stream_key=? AND seq=? AND segment=? AND subject_kind=? AND subject_id=? AND reset_epoch=?"
		r, e := store.One(ctx, tx, "SELECT * FROM billing_adjustment WHERE "+where+" FOR UPDATE", args...)
		if e != nil {
			return e
		}
		var saved Review
		if wire.Strict([]byte(r.S("evidence")), &saved) != nil || saved != item || r.S("digest") != item.Digest {
			return ErrOwnership
		}
		if r.S("state") == "approved" && r.I("actor_id") == actor && r.S("reason") == reason {
			return nil
		}
		if r.S("state") != expected || stream.I("last_seq")+1 != item.Seq {
			return store.ErrConflict
		}
		rec, ok, e := getReceipt(ctx, tx, item.StreamKey, item.Seq, item.Digest)
		if e != nil {
			return e
		}
		if !ok || rec.Pending == nil || rec.Pending.Validate() != nil || !matches(stream, rec.Pending.Meter) || rec.Pending.Digest != item.Digest {
			return ErrInvalid
		}
		p := rec.Pending
		c, e := CheckedCursor(stream, p.Meter)
		if e != nil || p.Digest != p.Sum() {
			return ErrInvalid
		}
		detached := false
		if stream.S("state") == "gap" && p.Meter.Engine == "gost" && !p.Meter.StatsOnly {
			count, err := store.Scalar(ctx, tx, "SELECT COUNT(*) FROM forward WHERE id=?", p.Meter.Owner.OwnerID)
			if err != nil {
				return err
			}
			detached = count == 0
		}
		if _, _, _, e = nextPosition(stream, c, *p, detached, true); e != nil {
			return e
		}
		if e = verifyPrice(ctx, tx, item.StreamKey, p.Price, p.RawEnd, p.StreamFinal); e != nil {
			return e
		}
		side := p.UserPeriod
		if item.SubjectKind == Grant && p.GrantPeriod != nil {
			side = *p.GrantPeriod
		}
		state, e := balanceState(ctx, tx, item.SubjectKind, side.SubjectID, true)
		if e != nil {
			return e
		}
		d, e := distribute(ctx, tx, *p, item.SubjectKind, side, state, nil)
		if e != nil {
			return e
		}
		for _, x := range d.reviews {
			if x == item {
				return store.RequireOne(ctx, tx, "UPDATE billing_adjustment SET actor_id=?,reason=?,confirmed_at=?,state='approved' WHERE "+where, append([]any{actor, reason, at}, args...)...)
			}
		}
		return store.ErrConflict
	})
}
func (a accounts) split(p wire.Settlement, exists bool) ([]distribution, bool, error) {
	if p.Meter.StatsOnly {
		return nil, false, nil
	}
	l := a.l
	var dist []distribution
	pending := false
	var decisions map[string]bool
	var e error
	if exists {
		if decisions, e = approvals(l.Ctx, l.Tx, p); e != nil {
			return nil, false, e
		}
	}
	for _, side := range []struct {
		kind string
		p    *wire.Period
		r    Row
	}{{User, &p.UserPeriod, l.Owner}, {Grant, p.GrantPeriod, a.g}} {
		if side.p == nil {
			continue
		}
		var state Row
		if side.r != nil {
			state, e = l.advance(side.r, nil)
		} else {
			state, e = balanceState(l.Ctx, l.Tx, side.kind, side.p.SubjectID, true)
		}
		if e != nil {
			return nil, false, e
		}
		d, e := distribute(l.Ctx, l.Tx, p, side.kind, *side.p, state, decisions)
		if e != nil {
			return nil, false, e
		}
		if len(d.reviews) > 0 {
			pending = true
		}
		dist = append(dist, d)
	}
	return dist, pending, nil
}

// Keep the complete ACK when any part of this posting is recorded as
// an adjustment to a closed period or a removed subject.
func (a accounts) ordinary(dist []distribution) bool {
	if a.f == nil {
		return false
	}
	for _, d := range dist {
		if d.kind == Grant && a.g == nil || d.kind == User && a.l.Owner == nil {
			return false
		}
		for stamp := range d.totals {
			if stamp != d.current {
				return false
			}
		}
	}
	return true
}

func (a accounts) post(p wire.Settlement, amount wire.Position, dist []distribution) error {
	l := a.l
	if amount.Total() == 0 {
		return nil
	}
	if a.f != nil {
		change, e := Add(a.f, int64(amount.D), int64(amount.U))
		if e != nil {
			return e
		}
		name := "forward"
		if p.Meter.StatsOnly {
			name = "forward_chain"
		}
		if e = store.Update(l.Ctx, l.Tx, name, change, "id=?", p.Meter.Owner.OwnerID); e != nil {
			return e
		}
	} else {
		b, e := json.Marshal(amount)
		if e != nil {
			return e
		}
		if _, e = store.Insert(l.Ctx, l.Tx, "billing_adjustment", Row{"stream_key": p.Meter.Stream.Key(), "seq": p.Seq, "segment": 0, "subject_kind": p.Meter.Owner.OwnerKind, "subject_id": p.Meter.Owner.OwnerID, "period_id": p.UserPeriod.PeriodID, "reset_epoch": 0, "digest": p.Digest, "evidence": string(b), "state": "archived", "created_at": l.Now.UnixMilli()}); e != nil {
			return e
		}
	}
	for _, d := range dist {
		r := l.Owner
		if d.kind == Grant {
			r = a.g
		}
		if e := d.post(l, p, r); e != nil {
			return e
		}
	}
	// The receipt, both balances and the user's single hourly posting
	// commit together. Late reports retain their original billing periods.
	if !p.Meter.StatsOnly && l.Owner != nil {
		if err := l.AddHourly(l.Now.Add(time.Hour), amount.Total()); err != nil {
			return err
		}
	}
	if !p.Meter.StatsOnly && l.Owner != nil && l.Owner.I("role_id") != 0 {
		for _, r := range []Row{l.Owner, a.g} {
			if r != nil && !Valid(r, l.Now.UnixMilli()) {
				if e := l.Block(r); e != nil {
					return e
				}
			}
		}
	}
	return nil
}

// Settle is the only v2 writer of debit, cursor and receipts. Never expose
// even a correct result before the transaction's outcome is known.
func Settle(ctx context.Context, db *store.DB, site wire.Site, p wire.Settlement, now int64) (wire.SettlementResult, error) {
	return settle(ctx, db, site, p, now, nil)
}

// The managed panel always supplies its persistent controller.
func (r *ReceiptRotation) Settle(ctx context.Context, db *store.DB, site wire.Site, p wire.Settlement, now int64) (wire.SettlementResult, error) {
	return r.settle(ctx, db, site, p, now, nil)
}
func settle(ctx context.Context, db *store.DB, site wire.Site, p wire.Settlement, now int64, beforeCommit func() error) (wire.SettlementResult, error) {
	return new(ReceiptRotation).settle(ctx, db, site, p, now, beforeCommit)
}
func (rotation *ReceiptRotation) settle(ctx context.Context, db *store.DB, site wire.Site, p wire.Settlement, now int64, beforeCommit func() error) (wire.SettlementResult, error) {
	var res wire.SettlementResult
	if p.Meter.Stream.Site != site || p.Validate() != nil || p.Digest != p.Sum() || now <= 0 {
		return res, ErrInvalid
	}
	amount, e := p.Cost()
	if e != nil {
		return res, e
	}
	key := p.Meter.Stream.Key()
	var started time.Time
	var out receiptBatchResult
	e = Transaction(ctx, db, func(tx *sql.Tx) error {
		if !started.IsZero() { // Retry after an explicitly rolled-back deadlock.
			rotation.finish(key, p.Seq, started, out, ErrRollback)
			started = time.Time{}
			out = receiptBatchResult{}
		}
		res = wire.SettlementResult{}
		a, e := lockAccounts(ctx, tx, p.Meter, now)
		if e != nil {
			return e
		}
		stream, e := store.One(ctx, tx, "SELECT * FROM meter_stream WHERE stream_key=? FOR UPDATE", key)
		if e != nil {
			return e
		}
		c, e := CheckedCursor(stream, p.Meter)
		if e != nil {
			receiptWarning(key, p.Seq, stream.I("last_seq"), "invalid meter cursor")
			return e
		}
		prior, pending, e := priorSettlement(ctx, tx, stream, c, p, amount)
		if e != nil {
			if errors.Is(e, ErrOwnership) {
				receiptWarning(key, p.Seq, c.Seq, "inconsistent receipt or cursor")
			}
			return e
		}
		if prior.ACK != nil || prior.Reason != "" {
			if prior.Reason != "" {
				receiptWarning(key, p.Seq, c.Seq, prior.Reason)
			}
			res = prior
			return nil
		}
		order, end, recovered, e := nextPosition(stream, c, p, a.f == nil, false)
		if e != nil {
			return e
		}
		if e = verifyPrice(ctx, tx, key, p.Price, p.RawEnd, p.StreamFinal); e != nil {
			return e
		}
		exists := pending != nil
		dist, waiting, e := a.split(p, exists)
		if e != nil {
			return e
		}
		if exists {
			if e = pending.verifyAllocation(dist); e != nil {
				receiptWarning(key, p.Seq, c.Seq, "inconsistent pending allocation")
				return e
			}
		}
		if waiting {
			res.Reason = "分账待核实"
			return hold(ctx, tx, p, dist, exists, now)
		}
		if e = a.post(p, amount, dist); e != nil {
			return e
		}
		charged, e := c.Charged.Plus(amount)
		if e != nil {
			return e
		}
		updates := Row{"last_seq": p.Seq, "last_digest": p.Digest, "raw_d": p.RawEnd.D, "raw_u": p.RawEnd.U, "charged_d": charged.D, "charged_u": charged.U, "last_order": order, "last_end": end, "updated_at": now}
		if recovered != nil {
			if p.StreamFinal {
				proof := wire.Continuity{Stream: p.Meter.Stream, BindingID: p.Meter.BindingID, ResourceID: p.Meter.ResourceID, Generation: p.Meter.Generation,
					OriginRef: p.Meter.OriginRef, Trusted: c.Raw, Reported: p.RawEnd, At: p.Stop.StoppedAt, Source: "original-checkpoint", Evidence: p.Digest}
				if e = RestoreContinuity(ctx, tx, p.Meter, proof, now); e != nil {
					return e
				}
			} else {
				recovered.Detail.LastTrusted, recovered.Detail.LastACK, recovered.Detail.LastAt = p.RawEnd, p.Seq, end
				raw, e := json.Marshal(recovered)
				if e != nil {
					return e
				}
				updates["gap"] = string(raw)
			}
		}
		if p.StreamFinal {
			stop, e := json.Marshal(p.Stop)
			if e != nil {
				return e
			}
			updates["state"], updates["final_proof"] = "ended", string(stop)
			if _, e = tx.ExecContext(ctx, "UPDATE meter_price SET state='inapplicable' WHERE stream_key=? AND state='pending'", key); e != nil {
				return e
			}
		}
		ack := p.ACK(amount)
		record := receipt{ACK: &ack}
		updates["last_ack"] = nil
		// Eligibility is decided at posting, never on replay or after a later price change.
		if !exists && !p.StreamFinal && a.ordinary(dist) && stream.S("gap") == "" &&
			(stream.S("state") == "active" || stream.S("state") == "draining") && p.Price.PricingRev == stream.I("pricing_rev") {
			raw, err := json.Marshal(ack)
			if err != nil {
				return err
			}
			updates["last_ack"] = string(raw)
			record = receipt{Charged: &ack.Charged}
		}
		if e = store.Update(ctx, tx, "meter_stream", updates, "stream_key=? AND last_seq=?", key, c.Seq); e != nil {
			return e
		}
		if e = saveReceipt(ctx, tx, p, record, exists, now); e != nil {
			return e
		}
		if exists {
			if _, e = tx.ExecContext(ctx, "UPDATE billing_adjustment SET state='resolved' WHERE stream_key=? AND seq=? AND state IN ('review','unresolved')", key, p.Seq); e != nil {
				return e
			}
		}
		after, limit := receiptLimit(c.Seq, false), receiptLimit(p.Seq, p.StreamFinal)
		if limit > after && rotation.begin() {
			started = time.Now()
			out.advance = true
			if err := cleanReceiptPage(ctx, tx, key, p.Seq, after, limit, limit-after, false, &out); err != nil {
				return err
			}
			out.stage = "commit"
		}
		if beforeCommit != nil {
			if e = beforeCommit(); e != nil {
				return e
			}
		}
		res.ACK = &ack
		return nil
	})
	if !started.IsZero() {
		rotation.finish(key, p.Seq, started, out, e)
	}
	if e != nil {
		return wire.SettlementResult{}, e
	}
	return res, nil
}

// ConfirmedEnd distinguishes a lost cleanup reply from a missing last
// settlement. Only the immutable terminal ACK and its matching stop evidence
// allow a decommissioned host to be retired without a new meter report.
func ConfirmedEnd(ctx context.Context, tx *sql.Tx, m wire.Meter) (bool, error) {
	key := m.Stream.Key()
	r, err := store.One(ctx, tx, "SELECT * FROM meter_stream WHERE stream_key=? FOR UPDATE", key)
	if err != nil {
		return false, err
	}
	if !matches(r, m) {
		return false, ErrOwnership
	}
	if r.S("state") != "ended" {
		return false, nil
	}
	c, err := cursor(r)
	if err != nil {
		return false, err
	}
	if c.Seq <= 0 {
		return false, ErrOwnership
	}
	head, err := lookup(ctx, tx, "SELECT stream_key,seq,digest,final_flag,result_json FROM meter_receipt WHERE stream_key=? AND seq=? FOR UPDATE", key, c.Seq)
	if err != nil {
		return false, err
	}
	_, err = checkReceiptHead(r, m, c, head)
	return err == nil, err
}
