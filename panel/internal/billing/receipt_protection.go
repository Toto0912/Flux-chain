package billing

import (
	"context"
	"database/sql"
	"encoding/json"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// The existing adjustment key indexes evidence by stream and sequence.
// Only exceptional streams need a guard (seq=0) or explicit node pin (seq>0).
// Neither kind is a pending review, a tariff or a charge.
type receiptGuard struct {
	Stream      string     `json:"stream"`
	LegacyUntil int64      `json:"legacy_until,omitempty"`
	Reverted    [][2]int64 `json:"reverted,omitempty"`
	Blocked     string     `json:"blocked,omitempty"`
	// BlockedSeq distinguishes a known zero from a pre-recheck marker.
	// Capture only transitions that could not yet be classified.
	BlockedSeq *int64           `json:"blocked_seq,omitempty"`
	Unverified []legacyInterval `json:"unverified,omitempty"`
	// A different, valid recovery must not hide the originally missing record.
	RecoverySegment int64 `json:"recovery_segment,omitempty"`
	ReferencedSeq   int64 `json:"referenced_seq,omitempty"`
	invalid         bool
}

func (g receiptGuard) protects(seq int64) bool {
	if seq <= g.LegacyUntil {
		return true
	}
	for _, span := range g.Reverted {
		if seq > span[0] && seq <= span[1] {
			return true
		}
	}
	return false
}

const pinLookup = `SELECT state,digest,evidence FROM billing_adjustment
WHERE stream_key=? AND seq=? AND segment=0 AND subject_kind='receipt_pin' AND subject_id=0 AND reset_epoch=0`

func readGuard(ctx context.Context, tx *sql.Tx, key string, last int64) (receiptGuard, error) {
	r, e := lookup(ctx, tx, pinLookup, key, 0)
	if e != nil || r == nil {
		return receiptGuard{Stream: key}, e
	}
	var g receiptGuard
	if r.S("state") != "protected" || wire.Strict([]byte(r.S("evidence")), &g) != nil || g.Stream != key ||
		g.LegacyUntil < 0 || g.LegacyUntil > last ||
		g.Blocked == "" && (g.BlockedSeq != nil || len(g.Unverified) > 0 || g.RecoverySegment != 0 || g.ReferencedSeq != 0) ||
		g.RecoverySegment > 0 || g.ReferencedSeq < 0 || g.ReferencedSeq > last ||
		g.BlockedSeq != nil && (*g.BlockedSeq < 0 || *g.BlockedSeq > last) ||
		r.S("digest") != wire.Fingerprint("receipt-guard", g) {
		return receiptGuard{Stream: key, Blocked: "invalid guard", invalid: true}, nil
	}
	end := g.LegacyUntil
	for _, span := range g.Reverted {
		if span[0] < end || span[1] <= span[0] || span[1] > last {
			return receiptGuard{Stream: key, Blocked: "invalid rollback interval", invalid: true}, nil
		}
		end = span[1]
	}
	return g, nil
}

// A block records the first affected position. Later postings and a
// second review cannot silently move the original legacy boundary.
func (g *receiptGuard) block(reason string, last int64) {
	if g.Blocked == "" {
		g.Blocked = reason
		g.BlockedSeq = &last
	}
}

// Caller owns the stream lock. Never replace a different or unreadable guard.
func saveGuard(ctx context.Context, tx *sql.Tx, g receiptGuard, now int64) error {
	if g.invalid {
		return ErrOwnership
	}
	b, e := json.Marshal(g)
	if e != nil {
		return e
	}
	_, e = tx.ExecContext(ctx, `INSERT INTO billing_adjustment(stream_key,seq,segment,subject_kind,subject_id,period_id,reset_epoch,digest,evidence,state,created_at)
VALUES (?,0,0,'receipt_pin',0,0,0,?,?,'protected',?) ON DUPLICATE KEY UPDATE digest=VALUES(digest),evidence=VALUES(evidence)`,
		g.Stream, wire.Fingerprint("receipt-guard", g), string(b), now)
	return e
}

func holdReceipts(ctx context.Context, tx *sql.Tx, s Row, reason string, seq, now int64) error {
	key, last := s.S("stream_key"), s.I("last_seq")
	receiptWarning(key, 0, last, reason)
	g, e := readGuard(ctx, tx, key, last)
	if e != nil || g.Blocked != "" {
		return e
	}
	g.block(reason, last)
	if seq > 0 && seq <= last {
		g.ReferencedSeq = seq
	}
	return saveGuard(ctx, tx, g, now)
}

func protectedReceipt(ctx context.Context, tx *sql.Tx, key string, seq, last int64) (bool, error) {
	guard, e := readGuard(ctx, tx, key, last)
	if e != nil || guard.Blocked != "" || guard.protects(seq) {
		return true, e
	}
	n, e := store.Scalar(ctx, tx, "SELECT EXISTS(SELECT 1 FROM billing_adjustment WHERE stream_key=? AND seq=?)", key, seq)
	return n != 0, e
}

// The last local ACK can lag the posted cursor. A compact reference
// needs its own pin. A missing reference must never pass a recheck just
// because the stream is already blocked.
func inspectGapReceipt(ctx context.Context, tx *sql.Tx, s Row, seq int64) (string, string, error) {
	if seq == 0 {
		return "", "", nil
	}
	key, last := s.S("stream_key"), s.I("last_seq")
	if seq < 0 || seq > last {
		return "", "gap sequence outside cursor", nil
	}
	r, e := lookup(ctx, tx, "SELECT stream_key,seq,digest,final_flag,result_json FROM meter_receipt WHERE stream_key=? AND seq=?", key, seq)
	if e != nil {
		return "", "", e
	}
	digest := r.S("digest")
	rec, err := decodeReceipt(r, digest)
	if err != nil || rec.Pending != nil || r.I("final_flag") != 0 || seq == last && s.S("last_digest") != digest {
		return "", "gap receipt missing or inconsistent", nil
	}
	old, e := lookup(ctx, tx, pinLookup, key, seq)
	if e != nil {
		return "", "", e
	}
	if old != nil {
		if old.S("state") != "protected" || old.S("digest") != digest || old.S("evidence") != "gap.lastACK" {
			return "", "conflicting receipt pin", nil
		}
		return "", "", nil
	}
	if rec.ACK != nil {
		return "", "", nil
	}
	return digest, "", nil
}

func insertReceiptPin(ctx context.Context, tx *sql.Tx, key string, seq int64, digest string, now int64) error {
	_, e := tx.ExecContext(ctx, `INSERT INTO billing_adjustment(stream_key,seq,segment,subject_kind,subject_id,period_id,reset_epoch,digest,evidence,state,created_at)
VALUES (?,?,0,'receipt_pin',0,0,0,?,'gap.lastACK','protected',?)`, key, seq, digest, now)
	return e
}

func pinGapReceipt(ctx context.Context, tx *sql.Tx, s Row, seq, now int64) error {
	digest, reason, e := inspectGapReceipt(ctx, tx, s, seq)
	if e != nil {
		return e
	}
	if reason != "" {
		return holdReceipts(ctx, tx, s, reason, seq, now)
	}
	if digest == "" {
		return nil
	}
	return insertReceiptPin(ctx, tx, s.S("stream_key"), seq, digest, now)
}
