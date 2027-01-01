package billing

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// Both first use and a later recheck inspect the same facts. Inspection
// never writes a pin or alters the reason that originally blocked the stream.
type receiptProtection struct {
	installation              string
	originRev                 int64
	refs, recoveries          map[int64]bool
	missingSeq, brokenSegment int64
	pins                      map[int64]string
}

func (v receiptProtection) pin(ctx context.Context, tx *sql.Tx, key string, now int64) error {
	for seq, digest := range v.pins {
		if e := insertReceiptPin(ctx, tx, key, seq, digest, now); e != nil {
			return e
		}
	}
	return nil
}

func inspectProtection(ctx context.Context, tx *sql.Tx, s Row) (receiptProtection, string, error) {
	var v receiptProtection
	m, _, _, headErr := AuditReceiptTail(ctx, tx, s)
	if headErr != nil && !errors.Is(headErr, ErrOwnership) {
		return v, "", headErr
	}
	if !m.Valid() {
		return v, "legacy head inconsistent", nil
	}
	v.installation = m.Stream.Site.InstallationID
	// A missing ACK need not obscure a valid single-rate cutoff. Conversely,
	// never trust a restored pricing_rev before checking the price table.
	var e error
	v.originRev, e = legacyTariffs(ctx, tx, s, m)
	if e != nil && !errors.Is(e, ErrOwnership) {
		return v, "", e
	}
	if headErr != nil {
		return v, "legacy head inconsistent", nil
	}
	if e != nil {
		return v, "legacy prices inconsistent", nil
	}

	v.refs, v.recoveries = make(map[int64]bool), make(map[int64]bool)
	if s.S("gap") != "" {
		gap, err := ReadGap(s)
		if err != nil || gap.Detail.Stream != m.Stream || gap.Recovered != nil || gap.Detail.LastAt <= 0 || gap.Detail.Missing == "" {
			return v, "legacy gap unreadable", nil
		}
		v.refs[gap.Detail.LastACK] = true
	}
	rows, e := store.Rows(ctx, tx, `SELECT segment,subject_id,evidence,digest,state FROM billing_adjustment
WHERE stream_key=? AND seq=0 AND subject_kind='recovery' ORDER BY segment`, s.S("stream_key"))
	if e != nil {
		return v, "", e
	}
	for _, row := range rows {
		var g GapRecord
		if wire.Strict([]byte(row.S("evidence")), &g) != nil || g.Recovered == nil || g.Detail.Stream != m.Stream ||
			g.Detail.BindingID != m.BindingID || g.Detail.LastAt <= 0 || g.Detail.Missing == "" || !g.Recovered.For(m, g.Detail) || row.S("state") != "verified" ||
			g.At <= 0 || row.I("segment") != -g.At || row.I("subject_id") != m.UserID ||
			row.S("digest") != wire.Fingerprint("continuity", *g.Recovered) {
			v.brokenSegment = row.I("segment")
			return v, "legacy recovery unreadable", nil
		}
		v.recoveries[row.I("segment")] = true
		v.refs[g.Detail.LastACK] = true
	}
	v.pins = make(map[int64]string)
	for seq := range v.refs {
		digest, why, e := inspectGapReceipt(ctx, tx, s, seq)
		if e != nil || why != "" {
			if seq > 0 && seq <= s.I("last_seq") {
				v.missingSeq = seq
			}
			return v, why, e
		}
		if digest != "" {
			v.pins[seq] = digest
		}
	}
	return v, "", nil
}

// The marker is the approval scope. A normal new settlement may advance
// the cursor between commands, so revalidate it instead of freezing traffic.
type ReceiptReview struct {
	Stream       string     `json:"stream"`
	LastSeq      int64      `json:"lastSeq"`
	Reason       string     `json:"reason,omitempty"`
	Problem      string     `json:"problem,omitempty"`
	LegacyUntil  int64      `json:"legacyUntil,omitempty"`
	Reverted     [][2]int64 `json:"reverted,omitempty"`
	Pins         int        `json:"additionalPins"`
	Confirmation string     `json:"confirmation,omitempty"`
	Released     bool       `json:"released"`
}

func protectionProblem(reason string) string {
	switch reason {
	case "legacy head inconsistent":
		return "请还原该流的计量位置、末尾回执及相应的确认或停流凭据"
	case "legacy prices inconsistent":
		return "请还原从初始版本到当前生效版本的完整计价及切分依据"
	case "invalid guard", "invalid rollback interval", "rollback cursor inconsistent":
		return "请还原同批保护标记与旧版写入区间，不能由当前序号推算"
	default:
		return "请核对缺口、恢复原证及其引用的确认和保护记录"
	}
}

// A previously held stream may still have advanced. Check the old position
// independently and ensure no adjustment or pin has lost its original.
func checkHeldReceipts(ctx context.Context, tx *sql.Tx, s Row, g receiptGuard) (string, error) {
	last := s.I("last_seq")
	if g.BlockedSeq != nil && *g.BlockedSeq > 0 && *g.BlockedSeq < last {
		seq := *g.BlockedSeq
		row, e := lookup(ctx, tx, "SELECT * FROM meter_receipt WHERE stream_key=? AND seq=?", g.Stream, seq)
		if e != nil {
			return "", e
		}
		rec, err := decodeReceipt(row, row.S("digest"))
		if err != nil || rec.Pending != nil || row.I("final_flag") != 0 {
			return fmt.Sprintf("请还原停删时第 %d 笔成功回执", seq), nil
		}
	}
	// A pre-rotation writer retained every posting in these bounded
	// intervals. Never require already rotated ordinary history in between.
	spans := g.Reverted
	if g.LegacyUntil > 0 {
		spans = append([][2]int64{{0, g.LegacyUntil}}, spans...)
	}
	for _, span := range spans {
		n, e := store.Scalar(ctx, tx, "SELECT COUNT(*) FROM meter_receipt WHERE stream_key=? AND seq>? AND seq<=?", g.Stream, span[0], span[1])
		if e != nil {
			return "", e
		}
		if n != span[1]-span[0] {
			return fmt.Sprintf("请还原旧版保护区间第 %d 至 %d 笔缺失的回执", span[0]+1, span[1]), nil
		}
	}
	bad, e := lookup(ctx, tx, `SELECT a.seq FROM billing_adjustment a
 LEFT JOIN meter_receipt r ON r.stream_key=a.stream_key AND r.seq=a.seq
 WHERE a.stream_key=? AND a.seq>0 AND (r.seq IS NULL OR BINARY r.digest<>BINARY a.digest OR
 (a.subject_kind='receipt_pin' AND (a.state<>'protected' OR a.evidence<>'gap.lastACK' OR a.seq>? OR r.final_flag<>0)))
 LIMIT 1`, g.Stream, last)
	if e != nil {
		return "", e
	}
	if bad != nil {
		return fmt.Sprintf("请还原第 %d 笔回执与调整或缺口保护原件", bad.I("seq")), nil
	}
	return "", nil
}

// Recheck verifies one persistent block. The preview and confirmation both
// take the same stream lock as Settle. Only confirmation may write safeguards.
// Neither command deletes receipts, resumes global cleanup or settles usage.
func (r *ReceiptRotation) Recheck(ctx context.Context, db *store.DB, key, confirm string) (ReceiptReview, error) {
	var review ReceiptReview
	if !wire.IsDigest(key) || confirm != "" && !wire.IsDigest(confirm) {
		return review, ErrInvalid
	}
	r.control.Lock()
	defer r.control.Unlock()
	if state := r.Status().State; state != "active" && state != "paused" {
		return review, errors.New("请先完成旧库保护核查并核实轮转开关")
	}
	review.Stream = key
	e := db.Tx(ctx, func(tx *sql.Tx) error {
		s, err := store.One(ctx, tx, "SELECT * FROM meter_stream WHERE stream_key=? FOR UPDATE", key)
		if errors.Is(err, sql.ErrNoRows) {
			return errors.New("未找到指定计量流")
		}
		if err != nil {
			return err
		}
		review.LastSeq = s.I("last_seq")
		g, err := readGuard(ctx, tx, key, review.LastSeq)
		if err != nil {
			return err
		}
		review.Reason = g.Blocked
		review.LegacyUntil, review.Reverted = g.LegacyUntil, g.Reverted
		if g.invalid || g.Blocked == "rollback cursor inconsistent" {
			review.Problem = protectionProblem(g.Blocked)
			return nil
		}
		facts, why, err := inspectProtection(ctx, tx, s)
		if err != nil {
			return err
		}
		if why != "" {
			review.Problem = protectionProblem(why)
			return nil
		}
		if facts.installation != r.installation {
			return errors.New("计量流与面板安装身份不符")
		}
		if g.Blocked == "" {
			return nil
		}
		if g.BlockedSeq == nil && facts.originRev != s.I("pricing_rev") {
			review.Problem = "旧标记未记录多费率切换位置，请恢复可核实的旧版写入区间"
			return nil
		}
		switch g.Blocked {
		case "legacy head inconsistent", "legacy prices inconsistent":
		case "legacy recovery unreadable", "legacy gap unreadable", "gap sequence outside cursor", "gap receipt missing or inconsistent", "conflicting receipt pin":
			if len(facts.refs) == 0 || g.RecoverySegment != 0 && !facts.recoveries[g.RecoverySegment] ||
				g.ReferencedSeq != 0 && !facts.refs[g.ReferencedSeq] ||
				g.Blocked == "legacy recovery unreadable" && len(facts.recoveries) == 0 {
				review.Problem = "未找到停删时的缺口或恢复原证，请先还原"
				return nil
			}
		default:
			review.Problem = "无法识别停删依据，请核实原始保护记录"
			return nil
		}
		next := g
		for _, span := range g.Unverified {
			// If the rate record itself was damaged, protect the original
			// interval when the repaired price history has several rates.
			if span.PriceRev == 0 {
				span.PriceRev = s.I("pricing_rev")
			}
			if span.After < 0 || span.Through < span.After || span.Through > review.LastSeq ||
				span.PriceRev < facts.originRev || span.PriceRev > s.I("pricing_rev") {
				review.Problem = protectionProblem("invalid rollback interval")
				return nil
			}
			if span.PriceRev > facts.originRev {
				next.preserve(span)
			}
		}
		if review.Problem, err = checkHeldReceipts(ctx, tx, s, next); err != nil || review.Problem != "" {
			return err
		}
		next.Blocked, next.BlockedSeq, next.Unverified = "", nil, nil
		next.RecoverySegment, next.ReferencedSeq = 0, 0
		review.LegacyUntil, review.Reverted, review.Pins = next.LegacyUntil, next.Reverted, len(facts.pins)
		stamp := wire.Fingerprint("receipt-recheck", []any{r.installation, g, next, facts.pins, facts.refs, facts.recoveries})
		if confirm == "" {
			review.Confirmation = stamp
			return nil
		}
		if confirm != stamp {
			return errors.New("确认码与本次保护范围不符，请重新核查")
		}
		now := time.Now().UnixMilli()
		if err = facts.pin(ctx, tx, key, now); err != nil {
			return err
		}
		return saveGuard(ctx, tx, next, now)
	})
	if e == nil && confirm != "" {
		if review.Problem != "" {
			return review, errors.New(review.Problem)
		}
		review.Released = review.Reason != ""
	}
	return review, e
}
