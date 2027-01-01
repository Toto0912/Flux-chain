package billing

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// MissingEnd is called only after an administrator has attested permanent
// removal of a detached GOST host. The last trusted point is the ledger
// cursor, never the time of the operator's click. No settlement is created.
func MissingEnd(ctx context.Context, tx *sql.Tx, m wire.Meter, at int64) (int64, error) {
	if !m.Valid() || m.Engine != "gost" || m.StatsOnly {
		return 0, ErrOwnership
	}
	a, err := lockAccounts(ctx, tx, m, at)
	if err != nil {
		return 0, err
	}
	if a.f != nil {
		return 0, ErrOwnership
	}
	key := m.Stream.Key()
	r, err := store.One(ctx, tx, "SELECT * FROM meter_stream WHERE stream_key=? FOR UPDATE", key)
	if err != nil {
		return 0, err
	}
	if !matches(r, m) || r.S("cleanup_proof") != "" {
		return 0, ErrOwnership
	}
	switch r.S("state") {
	case "ended":
		ended, err := ConfirmedEnd(ctx, tx, m)
		if err == nil && !ended {
			return 0, ErrOwnership
		}
		return 0, err
	case "gap":
		g, err := ReadGap(r)
		return g.At, err
	case "active", "draining":
	default:
		return 0, ErrOwnership
	}
	c, err := cursor(r)
	if err != nil {
		return 0, err
	}
	last, err := lastTrustedAt(ctx, tx, r)
	if err != nil {
		return 0, err
	}
	g := wire.MeterGap{Stream: m.Stream, BindingID: m.BindingID, LastTrusted: c.Raw, LastACK: c.Seq, LastAt: last,
		Missing:   "原节点已退役，缺少最后可信位置至实际停止时的终点凭据",
		Available: "已保存原始绑定、计费起点与面板最后连续确认位置，请核查原节点备份、日志与结算原包"}
	return at, reportGap(ctx, tx, m, g, at, true)
}

// A host can disappear before its first report. Its initial tariff is then
// the time anchor, not a fabricated receipt at sequence zero.
func lastTrustedAt(ctx context.Context, tx *sql.Tx, r Row) (int64, error) {
	if last := r.I("last_end"); last != 0 {
		return last, nil
	}
	return store.Scalar(ctx, tx, "SELECT applied_at FROM meter_price WHERE stream_key=? AND command_id='origin'", r.S("stream_key"))
}

// HostRetirement is the administrator's original record. Preserve field order
// and JSON names: the digest is also stored with each released meter.
type HostRetirement struct {
	OwnerID    int64            `json:"ownerId"`
	NodeID     int64            `json:"nodeId"`
	Operation  string           `json:"operation"`
	LastOnline int64            `json:"lastOnline"`
	Actor      int64            `json:"actor"`
	At         int64            `json:"at"`
	Reason     string           `json:"reason"`
	Scopes     []wire.Scope     `json:"scopes"`
	Gaps       map[string]int64 `json:"gaps"`
}

func (h HostRetirement) RequestID() string {
	return wire.Fingerprint("retired-host", []any{h.OwnerID, h.NodeID, h.Operation, h.LastOnline})
}

func (h HostRetirement) Digest() string {
	return wire.Fingerprint("host-proof", h)
}

// ReadHostRetirement verifies the original evidence for a retirement with
// gaps. The management view also shows records still awaiting review.
func ReadHostRetirement(r Row) (HostRetirement, error) {
	var h HostRetirement
	if wire.Strict([]byte(r.S("detail")), &h) != nil || h.RequestID() != r.S("request_id") || h.Digest() != r.S("digest") ||
		h.OwnerID != r.I("result_id") || h.NodeID <= 0 || h.Actor <= 0 || h.Actor != r.I("actor_id") || h.At != r.I("created_at") || len(h.Gaps) == 0 || h.Reason == "" {
		return h, store.ErrConflict
	}
	return h, nil
}

// This proof references the physical decommission record. It deliberately has
// a different source from a node's own command receipt or a meter terminal.
type RetiredHostProof struct {
	Source     string `json:"source"`
	RequestID  string `json:"requestId"`
	ActorID    int64  `json:"actorId"`
	Digest     string `json:"digest"`
	StreamKey  string `json:"streamKey"`
	BindingID  string `json:"bindingId"`
	ResourceID string `json:"resourceId"`
	Generation int64  `json:"generation"`
	GapAt      int64  `json:"gapAt"`
	At         int64  `json:"at"`
}

func (p RetiredHostProof) matches(m wire.Meter) bool {
	return m.Valid() && m.Engine == "gost" && !m.StatsOnly && p.Source == "admin-retirement" && p.ActorID > 0 &&
		p.RequestID != "" && p.Digest != "" && p.StreamKey == m.Stream.Key() && p.BindingID == m.BindingID &&
		p.Generation == m.Generation && p.ResourceID == m.ResourceID
}

func (g GapRecord) verifiedPermanent() bool {
	return g.Detail.Permanent && g.Detail.Reason != "" && g.VerifiedBy > 0 && g.VerifiedAt >= g.At
}

func (p RetiredHostProof) covers(g GapRecord) bool {
	return p.GapAt == g.At && p.At >= g.VerifiedAt
}

func ReleaseRetiredHost(ctx context.Context, tx *sql.Tx, m wire.Meter, p RetiredHostProof) error {
	if !p.matches(m) {
		return ErrOwnership
	}
	r, err := store.One(ctx, tx, "SELECT * FROM meter_stream WHERE stream_key=? FOR UPDATE", p.StreamKey)
	if err != nil {
		return err
	}
	g, err := ReadGap(r)
	if err != nil || !matches(r, m) || r.S("state") != "gap" || g.Detail.Stream != m.Stream ||
		!g.verifiedPermanent() || !p.covers(g) ||
		r.S("final_proof") != "" || r.S("cleanup_proof") != "" {
		return ErrGap
	}
	b, err := json.Marshal(p)
	if err != nil {
		return err
	}
	return store.RequireOne(ctx, tx, "UPDATE meter_stream SET cleanup_proof=?,updated_at=? WHERE stream_key=? AND state='gap' AND cleanup_proof IS NULL", string(b), p.At, p.StreamKey)
}

// Only a completed operation can back an admin-retirement proof. The person
// who reviewed the accounting gap may differ from the host's administrator.
func (p RetiredHostProof) auditRegistration(ctx context.Context, tx *sql.Tx, m wire.Meter) error {
	row, err := store.One(ctx, tx, `SELECT * FROM operation_request
WHERE actor_id=? AND kind='retire-gost' AND request_id=? AND stage='completed'`, p.ActorID, p.RequestID)
	if errors.Is(err, sql.ErrNoRows) {
		return errors.New("缺少已完成的管理员物理退役登记，请核对同批原件")
	}
	if err != nil {
		return err
	}
	h, err := ReadHostRetirement(row)
	if err != nil || row.S("request_id") != p.RequestID || row.S("digest") != p.Digest ||
		m.Owner.OwnerKind != "forward" || h.OwnerID != m.Owner.OwnerID || h.NodeID != m.Stream.Site.NodeID || h.Gaps[p.StreamKey] != p.GapAt {
		return errors.New("管理员物理退役登记与计量凭据不一致，请核对同批原件")
	}
	for _, scope := range h.Scopes {
		o := scope.Object
		if scope.Valid() && scope.Owner == m.Owner && o.Site == m.Stream.Site && o.Engine == m.Engine &&
			o.ResourceID == m.ResourceID && o.Generation == m.Generation {
			return nil
		}
	}
	return errors.New("管理员物理退役登记缺少匹配的节点实例或资源代次")
}

// AuditRetiredGap follows AuditReceiptTail in the same read-only snapshot.
// Physical release does not close the ledger. Never create missing pins here.
func AuditRetiredGap(ctx context.Context, tx *sql.Tx, r Row, m wire.Meter, c wire.Cursor) error {
	g, err := ReadGap(r)
	d := g.Detail
	if err != nil || r.S("state") != "gap" || !g.verifiedPermanent() || g.Recovered != nil ||
		g.Previous != "active" && g.Previous != "draining" || d.Stream != m.Stream || d.Missing == "" ||
		d.LastAt <= 0 || d.LastAt < r.I("last_end") || !d.LastTrusted.Covers(c.Raw) {
		return errors.New("永久缺口记录或人工核实依据不完整")
	}
	if g.MissingTerminal {
		// With no original host, MissingEnd records the exact panel cursor.
		last, err := lastTrustedAt(ctx, tx, r)
		if err != nil {
			return fmt.Errorf("无法核对缺口的计费起点，%w", err)
		}
		if d.LastACK != c.Seq || d.LastTrusted != c.Raw || d.LastAt != last {
			return errors.New("缺失终止包前的可信位置与面板不符")
		}
	}
	// A node-reported gap may reference an earlier ACK than the panel head.
	pin, problem, err := inspectGapReceipt(ctx, tx, r, d.LastACK)
	if err != nil {
		return err
	}
	if pin != "" || problem != "" {
		return fmt.Errorf("缺口引用的第 %d 笔回执或保护凭据不完整", d.LastACK)
	}
	proof := []byte(r.S("cleanup_proof"))
	var host RetiredHostProof
	if wire.Strict(proof, &host) == nil && host.matches(m) && host.covers(g) && wire.IsDigest(host.Digest) {
		return host.auditRegistration(ctx, tx, m)
	}
	var release wire.PhysicalRelease
	if wire.Strict(proof, &release) == nil && release.For(m) && release.At >= d.LastAt {
		return nil
	}
	return errors.New("缺少匹配的物理退役或清理凭据")
}
