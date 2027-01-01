package billing

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// Seq is the last key examined, not the last key deleted. Zero means that
// this stream is complete. This cursor is only for the local CLI, never ACKs.
type SweepCursor struct {
	Stream string `json:"stream"`
	Seq    int64  `json:"seq"`
}

type SweepIssue struct {
	Stream  string `json:"stream"`
	LastSeq int64  `json:"lastSeq"`
	Reason  string `json:"reason"`
}

const maxUnknownSamples = 5

// Manual scans return only enough metadata to find the original, never its body.
type ReceiptSample struct {
	Stream string `json:"stream"`
	Seq    int64  `json:"seq"`
	Reason string `json:"reason"`
}

type SweepResult struct {
	Blocked        int64           `json:"blockedStreams"`
	UnknownSamples []ReceiptSample `json:"unknownSamples,omitempty"`
	Issues         []SweepIssue    `json:"issues,omitempty"`
	ReceiptCounts
	Active   int64       `json:"openStreams"`
	Ended    int64       `json:"endedStreams"`
	Pending  int64       `json:"pending"`
	Next     SweepCursor `json:"next"`
	Complete bool        `json:"complete"`
}

func (s *SweepResult) Add(x SweepResult) {
	s.ReceiptCounts.Add(x.ReceiptCounts)
	s.Blocked += x.Blocked
	// Bound both levels of aggregation: transaction pages and local CLI calls.
	if left := maxUnknownSamples - len(s.UnknownSamples); left > 0 {
		s.UnknownSamples = append(s.UnknownSamples, x.UnknownSamples[:min(left, len(x.UnknownSamples))]...)
	}
	s.Active += x.Active
	s.Ended += x.Ended
	s.Pending += x.Pending
	s.Issues = append(s.Issues, x.Issues...)
	s.Next = x.Next
	s.Complete = x.Complete
}

// AuditReceiptTail checks the same durable head used by settlement, plus
// the penultimate success of an ended stream and any pending original.
// Callers must hold the stream lock or use a consistent backup snapshot.
// Only the last rows are read. Already rotated history is not required.
func AuditReceiptTail(ctx context.Context, q store.Queryer, s Row) (wire.Meter, wire.Cursor, *wire.Cursor, error) {
	var m wire.Meter
	c, e := cursor(s)
	if e != nil || wire.Strict([]byte(s.S("identity_json")), &m) != nil || !m.Valid() || c.Seq < 0 {
		return m, c, nil, ErrOwnership
	}
	first := c.Seq
	if c.Final && first > 1 {
		first--
	}
	rows, e := store.Rows(ctx, q, "SELECT stream_key,seq,digest,final_flag,result_json FROM meter_receipt WHERE stream_key=? AND seq>=? ORDER BY seq LIMIT 3", s.S("stream_key"), first)
	if e != nil {
		return m, c, nil, e
	}
	var previous Row
	if first < c.Seq {
		if len(rows) < 2 || rows[0].I("seq") != first || rows[0].I("final_flag") != 0 {
			return m, c, nil, ErrOwnership
		}
		previous, rows = rows[0], rows[1:]
	}
	var head Row
	if len(rows) > 0 && rows[0].I("seq") == c.Seq {
		head, rows = rows[0], rows[1:]
	}
	latest, e := checkReceiptHead(s, m, c, head)
	if e != nil {
		return m, c, nil, e
	}
	if previous != nil {
		prev, err := decodeReceipt(previous, previous.S("digest"))
		if err != nil || prev.Pending != nil {
			return m, c, nil, ErrOwnership
		}
		amount := prev.Charged
		if a := prev.ACK; a != nil {
			if a.Stream != m.Stream || a.RawEnd != latest.RawStart || !a.RawEnd.Covers(a.RawStart) || !a.RawStart.Covers(m.Origin) {
				return m, c, nil, ErrOwnership
			}
			amount = &a.Charged
		}
		total, err := latest.Charged.Plus(*amount)
		if err != nil || !c.Charged.Covers(total) {
			return m, c, nil, ErrOwnership
		}
	}
	if len(rows) == 0 {
		return m, c, nil, nil
	}
	v, err := decodeReceipt(rows[0], rows[0].S("digest"))
	p := v.Pending
	if c.Final || len(rows) != 1 || err != nil || p == nil || p.Seq != c.Seq+1 || p.Meter != m || p.RawStart != c.Raw {
		return m, c, nil, ErrOwnership
	}
	// This is the position of the node's saved packet, not a new ACK.
	delta, err := p.Cost()
	if err != nil {
		return m, c, nil, ErrOwnership
	}
	charged, err := c.Charged.Plus(delta)
	if err != nil {
		return m, c, nil, ErrOwnership
	}
	return m, c, &wire.Cursor{Stream: p.Meter.Stream, Seq: p.Seq, Digest: p.Digest, Raw: p.RawEnd, Charged: charged, Final: p.StreamFinal}, nil
}

// Sweep reads one page per short transaction. The caller can pause, cancel
// and repeat the entire traversal without maintaining a second database cursor.
func (r *ReceiptRotation) Sweep(ctx context.Context, db *store.DB, after SweepCursor, preview bool) (SweepResult, error) {
	var result SweepResult
	if after.Seq < 0 || after.Stream != "" && !wire.IsDigest(after.Stream) || after.Stream == "" && after.Seq != 0 {
		return result, ErrInvalid
	}
	start := time.Now()
	if !preview && !r.begin() {
		return result, errors.New("回执清理已暂停")
	}
	var out receiptBatchResult
	out.stage = "inspect"
	key := after.Stream
	var last int64
	err := db.Tx(ctx, func(tx *sql.Tx) error {
		query := "SELECT * FROM meter_stream WHERE stream_key>? ORDER BY stream_key LIMIT 1 FOR UPDATE"
		if after.Seq != 0 {
			query = "SELECT * FROM meter_stream WHERE stream_key=? FOR UPDATE"
		}
		s, e := lookup(ctx, tx, query, key)
		if e != nil {
			return e
		}
		if s == nil {
			if after.Seq > 0 {
				return ErrOwnership
			}
			result.Complete = true
			return nil
		}
		key = s.S("stream_key")
		last = s.I("last_seq")
		result.Next = SweepCursor{Stream: key}
		if after.Seq == 0 {
			if s.S("state") == "ended" {
				result.Ended++
			} else {
				result.Active++
			}
		}
		_, c, pending, e := AuditReceiptTail(ctx, tx, s)
		if after.Seq == 0 && pending != nil {
			result.Pending++
		}
		if errors.Is(e, ErrOwnership) {
			out.blockedReason = "计量位置与回执不一致"
			receiptWarning(key, last, last, out.blockedReason)
			return nil
		}
		if e != nil {
			return e
		}
		limit := receiptLimit(last, c.Final)
		if e = cleanReceiptPage(ctx, tx, key, last, after.Seq, limit, receiptBatch, preview, &out); e != nil {
			return e
		}
		if out.Checked == receiptBatch && out.last < limit {
			result.Next.Seq = out.last
		}
		out.stage = "commit"
		return nil
	})
	if !preview {
		r.finish(key, last, start, out, err)
	}
	if err != nil {
		return SweepResult{}, err
	}
	if out.blockedReason != "" {
		result.Blocked = 1
		result.Issues = []SweepIssue{{Stream: key, LastSeq: last, Reason: out.blockedReason}}
	}
	result.UnknownSamples = out.samples
	result.ReceiptCounts = out.ReceiptCounts
	return result, nil
}

// AuditEndedStream compares both the indexed identity and the immutable
// original with a known meter. Call under a stream lock or a read snapshot.
func AuditEndedStream(ctx context.Context, q store.Queryer, s Row, want wire.Meter) error {
	if s.S("state") != "ended" || s.S("gap") != "" || s.S("cleanup_proof") != "" || !matches(s, want) {
		return ErrOwnership
	}
	_, c, pending, err := AuditReceiptTail(ctx, q, s)
	if err != nil {
		return err
	}
	if !c.Final || c.Seq <= 0 || pending != nil {
		return ErrOwnership
	}
	return nil
}
