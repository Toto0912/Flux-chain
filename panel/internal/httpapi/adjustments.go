package httpapi

import (
	"errors"
	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"strconv"
	"strings"
)

const subjectNames = `,u.user AS account,t.name AS tunnel_name,n.name AS node_name,COALESCE(f.name,c.name,o.rule_name) AS rule_name`
const subjectTables = ` LEFT JOIN user u ON m.user_id=u.id LEFT JOIN tunnel t ON t.id=m.tunnel_id LEFT JOIN node n ON n.id=m.node_id
 LEFT JOIN forward f ON m.owner_kind='forward' AND m.owner_id=f.id LEFT JOIN forward_operation o ON m.owner_kind='forward' AND m.owner_id=o.forward_id
 LEFT JOIN forward_chain c ON m.owner_kind='chain' AND c.id=m.owner_id`

func reviewRecord(v Row) (billing.Review, error) {
	var item billing.Review
	if wire.Strict([]byte(v.S("evidence")), &item) != nil || item.Stamp.PeriodID != v.I("period_id") || item.Digest != v.S("digest") ||
		item.StreamKey != v.S("stream_key") || item.Seq != v.I("seq") || item.Segment != v.I("segment") || item.SubjectKind != v.S("subject_kind") ||
		item.SubjectID != v.I("subject_id") || item.Stamp.ResetEpoch != v.I("reset_epoch") {
		return item, store.ErrConflict
	}
	return item, nil
}

// Review a single subject and sample. All byte positions and the
// proposed timestamp are derived from the original packet by billing.
func listAdjustments(c *Call) Result {
	rows, e := c.Rows(`SELECT m.*,b.seq,b.segment,b.subject_kind,b.subject_id,b.period_id,b.reset_epoch,b.digest,b.evidence,
     b.state AS adjustment_state,f.id AS live_forward,r.result_json,r.final_flag` + subjectNames + ` FROM billing_adjustment b JOIN meter_stream m
     ON b.stream_key=m.stream_key AND m.last_seq+1=b.seq
     LEFT JOIN meter_receipt r ON m.state='gap' AND r.stream_key=b.stream_key AND r.seq=b.seq AND r.digest=b.digest` + subjectTables + ` WHERE b.state IN ('review','unresolved','approved') AND m.state IN ('active','draining','gap')
     ORDER BY b.created_at,b.stream_key,b.seq,b.segment,b.subject_kind`)
	if e != nil {
		return Failure(e)
	}
	out := []Row{}
	for _, v := range rows {
		if v.S("state") == "gap" && !billing.ReviewableGap(v) {
			continue
		}
		r, e := reviewRecord(v)
		if e != nil {
			return Failure(e)
		}
		out = append(out, Row{
			"key":    Row{"streamKey": r.StreamKey, "seq": r.Seq, "segment": r.Segment, "subjectKind": r.SubjectKind, "subjectId": r.SubjectID, "resetEpoch": r.Stamp.ResetEpoch, "version": r.Token()},
			"userId": v.I("user_id"), "userName": v.S("account"), "ruleName": v.S("rule_name"), "nodeName": v.S("node_name"), "tunnelName": v.S("tunnel_name"),
			"engine": v.S("engine"), "generation": v.I("generation"), "meterEpoch": v.I("meter_epoch"), "status": v.S("adjustment_state"), "reason": r.Reason, "uncertaintyMs": r.Sample.UncertaintyMS,
			"beforeAt": r.Sample.StartAt, "afterAt": r.Sample.EndAt, "resetAt": r.EffectiveAt, "before": r.Before, "after": r.After,
			"price": r.Price, "crossing": r.Amount, "maximumBytes": strconv.FormatUint(r.Amount.Total(), 10),
		})
	}
	return OK(out)
}
func approveAdjustment(c *Call) Result {
	b := c.Body
	reason := strings.TrimSpace(b.S("reason"))
	if len(b) != 9 || (b.S("decision") != "first-after-reset" && b.S("decision") != "before-uncertain-boundary") || reason == "" || len([]rune(reason)) > 512 {
		return Fail("请核对原始采样并填写核定理由")
	}
	row, e := store.One(c.Ctx, c.DB, `SELECT * FROM billing_adjustment WHERE stream_key=? AND seq=? AND segment=? AND subject_kind=? AND subject_id=? AND reset_epoch=? AND state IN ('review','unresolved','approved')`, b.S("streamKey"), b.I("seq"), b.I("segment"), b.S("subjectKind"), b.I("subjectId"), b.I("resetEpoch"))
	if e != nil {
		return Reply(409, "待核实项已变化，请重新核对原件", nil)
	}
	r, e := reviewRecord(row)
	if e != nil || b.S("version") != r.Token() {
		return Reply(409, "计量证据已变化，请刷新后重新核对", nil)
	}
	decide := billing.Approve
	if b.S("decision") == "before-uncertain-boundary" {
		decide = billing.AttributeBefore
	}
	if e = decide(c.Ctx, c.DB, c.Actor.ID, r, reason, millis()); e != nil {
		if errors.Is(e, billing.ErrOwnership) {
			return Fail("请核实管理员权限及计量归属")
		}
		return Reply(409, "未能核实原包或清零位置，请刷新后重新核对", nil)
	}
	return OK("已记录该笔归属，整包仍按原流程核实结算")
}
