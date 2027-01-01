package billing

import (
	"context"
	"database/sql"
	"encoding/json"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

type GapRecord struct {
	MissingTerminal bool             `json:"missingTerminal,omitempty"`
	Detail          wire.MeterGap    `json:"detail"`
	Previous        string           `json:"previous"`
	At              int64            `json:"at"`
	VerifiedBy      int64            `json:"verifiedBy,omitempty"`
	VerifiedAt      int64            `json:"verifiedAt,omitempty"`
	Recovered       *wire.Continuity `json:"recovered,omitempty"`
}

func ReadGap(r Row) (GapRecord, error) {
	var g GapRecord
	if wire.Strict([]byte(r.S("gap")), &g) != nil || g.Detail.Stream.Key() != r.S("stream_key") || g.Detail.BindingID != r.S("binding_id") || g.At <= 0 {
		return g, ErrGap
	}
	return g, nil
}

// ReportGap also covers recoverable loss. Even during review an otherwise
// valid heartbeat must not renew the affected unverified allowance.
func ReportGap(ctx context.Context, tx *sql.Tx, m wire.Meter, g wire.MeterGap, now int64) error {
	return reportGap(ctx, tx, m, g, now, false)
}
func reportGap(ctx context.Context, tx *sql.Tx, m wire.Meter, g wire.MeterGap, now int64, missingTerminal bool) error {
	if g.Stream != m.Stream || g.BindingID != m.BindingID || g.Missing == "" || g.LastAt <= 0 || g.LastACK < 0 || now <= 0 || g.Permanent && g.Reason == "" {
		return ErrInvalid
	}
	a, e := lockAccounts(ctx, tx, m, now)
	if e != nil {
		return e
	}
	key := g.Stream.Key()
	r, e := store.One(ctx, tx, "SELECT * FROM meter_stream WHERE stream_key=? FOR UPDATE", key)
	if e != nil {
		return e
	}
	if !matches(r, m) {
		return ErrOwnership
	}
	c, e := cursor(r)
	if e != nil {
		return e
	}
	if !g.LastTrusted.Covers(c.Raw) || c.Seq < g.LastACK || c.Final || g.LastAt < r.I("last_end") {
		return ErrOwnership
	}
	record := GapRecord{MissingTerminal: missingTerminal, Detail: g, At: now, Previous: r.S("state")}
	if r.S("state") == "gap" {
		before, e := ReadGap(r)
		if e != nil {
			return e
		}
		if e = pinGapReceipt(ctx, tx, r, before.Detail.LastACK, now); e != nil {
			return e
		}
		if before.Detail == g {
			return nil
		}
		if before.Detail.Permanent || !g.Permanent || before.Detail.LastTrusted != g.LastTrusted || before.Detail.LastAt != g.LastAt {
			return ErrGap
		}
		record.Previous = before.Previous
		record.MissingTerminal = before.MissingTerminal
	}
	b, e := json.Marshal(record)
	if e != nil {
		return e
	}
	// Pin the last ordinary success in its original row. It must survive
	// further reports during recovery even after the stream cursor moves.
	if r.S("last_ack") != "" {
		ack, err := lastReceipt(r)
		if err != nil || ack.Stream != c.Stream || ack.RawEnd != c.Raw {
			return ErrOwnership
		}
		full, err := json.Marshal(receipt{ACK: &ack})
		if err != nil {
			return err
		}
		if err = store.RequireOne(ctx, tx, "UPDATE meter_receipt SET result_json=? WHERE stream_key=? AND seq=? AND digest=? AND final_flag=0", string(full), key, c.Seq, c.Digest); err != nil {
			return err
		}
	}
	if e = pinGapReceipt(ctx, tx, r, g.LastACK, now); e != nil {
		return e
	}
	if e = store.Update(ctx, tx, "meter_stream", Row{"gap": string(b), "state": "gap", "updated_at": now, "last_ack": nil}, "stream_key=?", key); e != nil {
		return e
	}
	if m.StatsOnly || a.l.Owner == nil {
		return QueueOwner(ctx, tx, m.Owner.OwnerKind, m.Owner.OwnerID, "gap", true, now)
	}
	if g.Permanent {
		if e = a.l.disable(a.l.Owner, "gap"); e != nil {
			return e
		}
	}
	return a.l.changed(a.l.Owner, "gap")
}
func Unverified(ctx context.Context, q store.Queryer, uid int64, owner wire.Owner) (bool, error) {
	stmt := "SELECT EXISTS(SELECT 1 FROM meter_stream WHERE state='gap' AND owner_kind=? AND "
	id := uid
	if owner.OwnerKind == "chain" {
		stmt += "owner_id=?"
		id = owner.OwnerID
	} else {
		stmt += "user_id=?"
	}
	n, e := store.Scalar(ctx, q, stmt+")", owner.OwnerKind, id)
	return n != 0, e
}

// RestoreContinuity consumes a verified node-side proof. No user-facing
// endpoint accepts raw counters. A subsequent authorization is still required.
func RestoreContinuity(ctx context.Context, tx *sql.Tx, m wire.Meter, p wire.Continuity, at int64) error {
	r, e := store.One(ctx, tx, "SELECT * FROM meter_stream WHERE stream_key=? FOR UPDATE", m.Stream.Key())
	if e != nil {
		return e
	}
	record, e := ReadGap(r)
	if e != nil {
		return e
	}
	if !matches(r, m) || !p.For(m, record.Detail) {
		return ErrOwnership
	}
	if record.Recovered != nil {
		if *record.Recovered == p {
			return nil
		}
		return ErrGap
	}
	if r.S("state") != "gap" || record.Previous != "active" && record.Previous != "draining" {
		return ErrGap
	}
	if e = pinGapReceipt(ctx, tx, r, record.Detail.LastACK, at); e != nil {
		return e
	}
	record.Recovered = &p
	b, e := json.Marshal(record)
	if e != nil {
		return e
	}
	if e = store.Update(ctx, tx, "meter_stream", Row{"gap": nil, "state": record.Previous, "updated_at": at}, "stream_key=?", m.Stream.Key()); e != nil {
		return e
	}
	_, e = store.Insert(ctx, tx, "billing_adjustment", Row{"stream_key": m.Stream.Key(), "seq": 0, "segment": -record.At, "subject_kind": "recovery", "subject_id": m.UserID, "period_id": at, "reset_epoch": 0, "digest": wire.Fingerprint("continuity", p), "evidence": string(b), "state": "verified", "created_at": at})
	if e != nil {
		return e
	}
	return QueueOwner(ctx, tx, m.Owner.OwnerKind, m.Owner.OwnerID, "verified", false, at)
}
func ReleasePhysical(ctx context.Context, tx *sql.Tx, m wire.Meter, p wire.PhysicalRelease) error {
	if !p.For(m) {
		return ErrOwnership
	}
	r, e := store.One(ctx, tx, "SELECT * FROM meter_stream WHERE stream_key=? FOR UPDATE", m.Stream.Key())
	if e != nil {
		return e
	}
	g, e := ReadGap(r)
	if e != nil || !g.Detail.Permanent || r.S("state") != "gap" || !matches(r, m) || p.At < g.Detail.LastAt {
		return ErrGap
	}
	proof, e := json.Marshal(p)
	if e != nil {
		return e
	}
	if old := r.S("cleanup_proof"); old != "" {
		if old == string(proof) {
			return nil
		}
		return ErrOwnership
	}
	return store.RequireOne(ctx, tx, "UPDATE meter_stream SET cleanup_proof=?,updated_at=? WHERE stream_key=?", string(proof), p.At, m.Stream.Key())
}
