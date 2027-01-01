package billing

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// Pagination is over the original keys, including protected rows. The EXISTS
// expression works with the adjustment PK and cannot multiply receipts.
const receiptCandidates = `SELECT r.stream_key,r.seq,r.digest,r.result_json,r.final_flag,
EXISTS(SELECT 1 FROM billing_adjustment a WHERE a.stream_key=r.stream_key AND a.seq=r.seq) AS linked
FROM meter_receipt r WHERE r.stream_key=? AND r.seq>? AND r.seq<=? ORDER BY r.seq LIMIT ?`

type ReceiptCounts struct {
	Checked  int64 `json:"checked"`
	Eligible int64 `json:"eligible"`
	Deleted  int64 `json:"deleted"`
	Legacy   int64 `json:"legacy"`
	Linked   int64 `json:"linked"`
	Evidence int64 `json:"evidence"`
	Unknown  int64 `json:"unknown"`
}

func (v *ReceiptCounts) Add(x ReceiptCounts) {
	v.Checked += x.Checked
	v.Eligible += x.Eligible
	v.Deleted += x.Deleted
	v.Legacy += x.Legacy
	v.Linked += x.Linked
	v.Evidence += x.Evidence
	v.Unknown += x.Unknown
}

type receiptBatchResult struct {
	ReceiptCounts
	last          int64
	stage         string
	blockedReason string
	samples       []ReceiptSample
	advance       bool
}

// Caller holds the meter_stream row lock through commit. No other stream,
// account lock, or external call is needed for a page.
func cleanReceiptPage(ctx context.Context, tx *sql.Tx, key string, head, after, limit, size int64, preview bool, out *receiptBatchResult) error {
	out.stage = "guard"
	g, e := readGuard(ctx, tx, key, head)
	if e != nil {
		return e
	}
	if g.Blocked != "" {
		out.blockedReason = g.Blocked
		receiptWarning(key, 0, head, "blocked stream", g.Blocked)
		return nil
	}
	if after >= limit {
		return nil
	}
	out.stage = "select"
	rows, e := store.Rows(ctx, tx, receiptCandidates, key, after, limit, size)
	if e != nil {
		return e
	}
	args := []any{key}
	for _, row := range rows {
		seq := row.I("seq")
		out.Checked++
		out.last = seq
		switch {
		case row.Bool("linked"):
			out.Linked++
		default:
			v, err := decodeReceipt(row, row.S("digest"))
			if err != nil || v.Pending != nil || row.I("final_flag") != 0 {
				out.Unknown++
				reason := "回执格式或内容不一致"
				switch {
				case row.I("final_flag") != 0:
					reason = "历史区出现终止标记"
				case !wire.IsDigest(row.S("digest")):
					reason = "摘要格式异常"
				case err == nil && v.Pending != nil:
					reason = "历史区出现待核实包"
				}
				if !out.advance && len(out.samples) < maxUnknownSamples {
					out.samples = append(out.samples, ReceiptSample{Stream: key, Seq: seq, Reason: reason})
				}
				receiptWarning(key, seq, head, "unexpected historical row", reason)
			} else if v.Charged == nil {
				out.Evidence++
			} else if g.protects(seq) {
				out.Legacy++
			} else {
				out.Eligible++
				args = append(args, seq)
			}
		}
	}
	if preview || out.Eligible == 0 {
		return nil
	}
	out.stage = "delete"
	marks := strings.Repeat(",?", len(args)-2)
	result, e := tx.ExecContext(ctx, "DELETE FROM meter_receipt WHERE stream_key=? AND seq IN (?"+marks+")", args...)
	if e != nil {
		return e
	}
	n, e := result.RowsAffected()
	if e != nil {
		return e
	}
	if n != out.Eligible {
		return errors.New("结算回执删除行数不符")
	}
	out.Deleted = n
	return nil
}
