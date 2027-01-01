package billing

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

const (
	receiptWindow      int64 = 64
	receiptBatch       int64 = 64
	historyUnavailable       = "历史回执不可用，请核对计量位置。"
)

// receiptLimit is an eligibility boundary, not proof that ANY row has been
// deleted. A final settlement keeps the adjacent success as well as the stop.
func receiptLimit(seq int64, ended bool) int64 {
	if ended {
		return max(0, seq-2)
	}
	return max(0, seq-receiptWindow) / receiptBatch * receiptBatch
}

var receiptWarnings = struct {
	sync.Mutex
	until time.Time
	seen  map[string]bool
}{}

// Keep repeated reports from an offline restore out of the hot log path.
// No packet contents or credentials are logged.
func receiptWarning(key string, seq, head int64, why string, details ...any) {
	now := time.Now()
	receiptWarnings.Lock()
	if !now.Before(receiptWarnings.until) {
		receiptWarnings.until = now.Add(time.Minute)
		receiptWarnings.seen = make(map[string]bool)
	}
	id := key + "/" + why
	emit := !receiptWarnings.seen[id] && len(receiptWarnings.seen) < 256
	if emit {
		receiptWarnings.seen[id] = true
	}
	receiptWarnings.Unlock()
	if emit {
		log.Printf("billing receipt stream=%s seq=%d last_seq=%d reason=%s %s", key, seq, head, why, fmt.Sprint(details...))
	}
}

// The canonical encoding distinguishes a genuine compact success
// (including a zero charge) from zero-valued, truncated or mixed evidence.
func compactResult(body string, charged *wire.Position) bool {
	if charged == nil {
		return false
	}
	exact, err := json.Marshal(receipt{Charged: charged})
	return err == nil && string(exact) == body
}

func decodeReceipt(row Row, digest string) (receipt, error) {
	var v receipt
	body := row.S("result_json")
	if !wire.IsDigest(digest) || row.S("digest") != digest || wire.Strict([]byte(body), &v) != nil {
		return v, ErrOwnership
	}
	switch {
	case v.Charged != nil:
		if !compactResult(body, v.Charged) || row.I("final_flag") != 0 {
			return v, ErrOwnership
		}
	case v.ACK != nil:
		a := v.ACK
		if v.Pending != nil || len(v.Allocated) != 0 || a.Seq != row.I("seq") || a.Digest != digest || a.Stream.Key() != row.S("stream_key") ||
			row.I("final_flag") != 0 && row.I("final_flag") != 1 || (row.I("final_flag") == 1) != a.StreamFinal {
			return v, ErrOwnership
		}
	default:
		if v.Pending == nil || row.I("final_flag") != 0 || v.Pending.Digest != digest || v.Pending.Validate() != nil ||
			v.Pending.Seq != row.I("seq") || v.Pending.Meter.Stream.Key() != row.S("stream_key") {
			return v, ErrOwnership
		}
	}
	return v, nil
}

// A balance cursor alone can never stand in for an ACK. Check the latest
// persisted success even when the incoming request concerns a different seq.
func checkReceiptHead(stream Row, m wire.Meter, c wire.Cursor, head Row) (wire.SettlementACK, error) {
	var ack wire.SettlementACK
	switch stream.S("state") {
	case "active", "draining", "gap", "ended":
	default:
		return ack, ErrOwnership
	}
	if (stream.S("state") == "gap") != (stream.S("gap") != "") || c.Final != (stream.S("final_proof") != "") {
		return ack, ErrOwnership
	}
	if c.Seq == 0 {
		if head != nil || c.Final || c.Raw != m.Origin || c.Digest != "" || c.Charged != (wire.Position{}) || stream.S("last_ack") != "" {
			return ack, ErrOwnership
		}
		return ack, nil
	}
	if c.Seq < 0 || head == nil {
		return ack, ErrOwnership
	}
	r, err := decodeReceipt(head, c.Digest)
	if err != nil || r.Pending != nil {
		return ack, ErrOwnership
	}
	if r.ACK != nil {
		ack = *r.ACK
	}
	if r.Charged != nil || stream.S("last_ack") != "" {
		var a wire.SettlementACK
		if wire.Strict([]byte(stream.S("last_ack")), &a) != nil || r.Charged != nil && (*r.Charged != a.Charged || a.StreamFinal) || r.ACK != nil && a != ack {
			return ack, ErrOwnership
		}
		ack = a
	}
	if ack.Stream != m.Stream || ack.Seq != c.Seq || ack.Digest != c.Digest || ack.RawEnd != c.Raw || ack.StreamFinal != c.Final ||
		!ack.RawStart.Covers(m.Origin) || !ack.RawEnd.Covers(ack.RawStart) || !c.Charged.Covers(ack.Charged) {
		return ack, ErrOwnership
	}
	if c.Final {
		var stop wire.StopEvidence
		if wire.Strict([]byte(stream.S("final_proof")), &stop) != nil || stop.StepID == "" || stop.Proof == "" || stop.StoppedAt <= 0 || stop.StoppedAt < stream.I("last_end") || stop.Final != c.Raw {
			return ack, ErrOwnership
		}
	}
	return ack, nil
}

// Read at most two rows in one indexed request. An existing pending packet is
// the only case in which a stored row may go through settlement again.
func priorSettlement(ctx context.Context, tx *sql.Tx, s Row, c wire.Cursor, p wire.Settlement, amount wire.Position) (wire.SettlementResult, *receipt, error) {
	var res wire.SettlementResult
	key := s.S("stream_key")
	rows, err := store.Rows(ctx, tx, "SELECT stream_key,seq,digest,final_flag,result_json FROM meter_receipt WHERE stream_key=? AND seq IN (?,?) FOR UPDATE", key, c.Seq, p.Seq)
	if err != nil {
		return res, nil, err
	}
	var head, row Row
	for _, r := range rows {
		if r.I("seq") == c.Seq {
			head = r
		}
		if r.I("seq") == p.Seq {
			row = r
		}
	}
	latest, err := checkReceiptHead(s, p.Meter, c, head)
	if err != nil {
		return res, nil, err
	}
	if row == nil {
		if p.Seq > c.Seq {
			return res, nil, nil
		}
		if p.Seq > receiptLimit(c.Seq, c.Final) {
			return res, nil, ErrOwnership
		}
		protected, e := protectedReceipt(ctx, tx, key, p.Seq, c.Seq)
		if e != nil {
			return res, nil, e
		}
		if protected {
			return res, nil, ErrOwnership
		}
		res.Reason = historyUnavailable
		return res, nil, nil
	}
	ack := p.ACK(amount)
	if p.Seq == c.Seq {
		if latest != ack {
			return res, nil, ErrOwnership
		}
		if c.Final {
			var stop wire.StopEvidence
			if wire.Strict([]byte(s.S("final_proof")), &stop) != nil || p.Stop == nil || *p.Stop != stop {
				return res, nil, ErrOwnership
			}
		}
		res.ACK = &latest
		return res, nil, nil
	}
	v, e := decodeReceipt(row, p.Digest)
	if e != nil {
		return res, nil, e
	}
	if v.Pending != nil {
		if c.Final || p.Seq != c.Seq+1 {
			return res, nil, ErrOwnership
		}
		return res, &v, nil
	}
	if p.Seq > c.Seq || p.StreamFinal || !c.Raw.Covers(p.RawEnd) || !c.Charged.Covers(amount) {
		return res, nil, ErrOwnership
	}
	if v.ACK != nil {
		if *v.ACK != ack {
			return res, nil, ErrOwnership
		}
		res.ACK = v.ACK
	} else {
		if *v.Charged != amount {
			return res, nil, ErrOwnership
		}
		saved := p.ACK(*v.Charged)
		res.ACK = &saved
	}
	return res, nil, nil
}

// Approval can allocate an additional segment, but may not erase or move
// the already attributed portion. Recompute charges from the posted packet.
func (r receipt) verifyAllocation(dist []distribution) error {
	type key struct {
		kind  string
		stamp Stamp
	}
	seen := map[key]bool{}
	for _, a := range r.Allocated {
		k := key{a.Kind, a.Stamp}
		if seen[k] {
			return ErrOwnership
		}
		for _, d := range dist {
			if d.kind == a.Kind {
				total, ok := d.totals[a.Stamp]
				seen[k] = ok && total.Covers(a.Amount)
				break
			}
		}
		if !seen[k] {
			return ErrOwnership
		}
	}
	return nil
}
