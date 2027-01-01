package cutover

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

func Fingerprint(value any) string {
	body, err := json.Marshal(value)
	if err != nil {
		return ""
	}
	h := sha256.Sum256(body)
	return hex.EncodeToString(h[:])
}

// Do not retain a copy of the node configuration or the unsent batch queue
// on the panel. A review commits to them via a content digest.
func Evidence(h wire.Hello) string {
	v := h.Startup
	v.Services = append([]string(nil), v.Services...)
	sort.Strings(v.Services)
	return Fingerprint([]any{h.NodeID, h.Agent, h.HTTP, h.TLS, h.Socks, v, v.Survey})
}

func loadRecords(ctx context.Context, db store.Queryer, node int64) ([]store.Row, error) {
	return store.Rows(ctx, db, `SELECT r.*,(`+store.PendingBinding+`) AS unresolved,b.node_id AS bill_node,b.settlement_status,b.source_version,b.migration_batch,b.legacy_status,
 c.instance_id,c.binding_id AS bill_id,c.last_seq,c.last_digest,c.raw_d,c.raw_u,c.finalized,
 o.owner_id AS op_owner,o.owner_kind AS op_kind,o.rev AS op_rev,
 f.max_rev,f.max_policy_epoch
 FROM engine_resource r
 LEFT JOIN engine_usage_binding b ON b.binding_id=r.binding_id
 LEFT JOIN engine_usage_cursor c ON c.node_id=r.node_id AND c.resource_id=r.resource_id AND c.meter_epoch=r.meter_epoch
 LEFT JOIN engine_operation o ON o.op_id=r.op_id
 LEFT JOIN engine_owner_floor f ON f.owner_id=r.owner_id AND f.owner_kind=r.owner_kind
 WHERE r.node_id=? AND r.engine='nftables' AND r.state<>'retired'`, node)
}
func Check(ctx context.Context, db store.Queryer, info wire.Hello) (string, error) {
	inv := info.Startup
	s := inv.Survey
	if info.Agent != "2.0.0" || info.NodeID < 1 || s == nil {
		return "VERSION_OR_INVENTORY", nil
	}
	if s.Problem != "" || inv.State == "unverified" || inv.Pending != 0 {
		return "JOURNAL_OR_KERNEL_UNVERIFIED", nil
	}
	if inv.State == "new" {
		return "ORIGINAL_INSTANCE_REQUIRED", nil
	}
	if inv.State != "present" || inv.InstanceID == "" || inv.InventoryDigest == "" || inv.Resources != len(s.Items) {
		return "INVALID_STARTUP", nil
	}
	node := info.NodeID
	if proof := s.Legacy; proof != nil {
		if proof.Node != node || proof.Instance != inv.InstanceID || !wire.ValidBatch(proof.Batch) || proof.Digest == "" || len(s.Tail) > 0 {
			return "ARCHIVE_IDENTITY", nil
		}
		n, e := store.Scalar(ctx, db, "SELECT COUNT(*) FROM v2_origin WHERE id=1 AND source_version='1.9.9' AND BINARY batch=?", proof.Batch)
		if e != nil || n != 1 {
			return "ARCHIVE_BATCH", e
		}
	}
	rows, e := loadRecords(ctx, db, node)
	if e != nil {
		return "", e
	}
	if len(rows) != len(s.Items) {
		return "RESOURCE_COUNT_MISMATCH", nil
	}
	actual := map[string]wire.SurveyItem{}
	pending := map[string][]nft.UsageBatch{}
	for _, b := range s.Tail {
		if b.NodeID != node || b.InstanceID != inv.InstanceID || b.CounterGap || b.Digest != nft.ComputeUsageDigest(b) {
			return "INVALID_BATCH", nil
		}
		pending[b.ResourceID] = append(pending[b.ResourceID], b)
	}
	for _, m := range s.Items {
		if m.Resource == "" || actual[m.Resource].Resource != "" || m.Kernel != "" || m.Hash == "" {
			return "KERNEL_READBACK_MISMATCH", nil
		}
		actual[m.Resource] = m
	}
	for _, r := range rows {
		id := r.S("resource_id")
		m, ok := actual[id]
		if !ok || r.S("op_kind") != m.Owner.Kind || r.I("op_owner") != m.Owner.ID || r.I("op_rev") != m.Revision ||
			r.S("owner_kind") != m.Owner.Kind || r.I("owner_id") != m.Owner.ID || m.Revision != r.I("generation") ||
			m.Protocol != r.S("protocol") || m.Role != r.S("role") || int64(m.Family) != r.I("family") ||
			int64(m.Listen.Port) != r.I("port") || nft.NormalizeAddr(m.Listen.IP) != nft.NormalizeAddr(r.S("listen_ip")) {
			return "RESOURCE_OWNERSHIP_MISMATCH", nil
		}
		delete(actual, id)
		floor := s.Floors[fmt.Sprintf("%s:%d", m.Owner.Kind, m.Owner.ID)]
		if floor.Revision < m.Revision || floor.Epoch < m.Epoch || m.Epoch < r.I("policy_epoch") || floor.Revision > r.I("max_rev") || floor.Epoch > r.I("max_policy_epoch") {
			return "REVISION_CONFLICT", nil
		}
		if m.Archived {
			if s.Legacy == nil || m.Meter != nil || s.Legacy.Instance != inv.InstanceID || len(pending[id]) != 0 {
				return "ARCHIVE_MISMATCH", nil
			}
			if m.Role == "entry" || m.Role == "forward" {
				if r.S("source_version") != "1.9.9" || r.Bool("unresolved") || r.S("migration_batch") != s.Legacy.Batch || m.LegacyBinding == "" || r.S("binding_id") != m.LegacyBinding || r.I("meter_epoch") != m.LegacyEpoch || r.I("bill_node") != node || r.S("instance_id") != "" && r.S("instance_id") != inv.InstanceID {
					return "ARCHIVE_BINDING", nil
				}
			} else if m.LegacyBinding != "" || r.S("binding_id") != "" {
				return "EXTRA_METER", nil
			}
			continue
		}
		if r.Bool("meter_blocked") || r.Bool("finalized") {
			return "METER_BLOCKED", nil
		}
		if m.Role == "entry" || m.Role == "forward" {
			if !checkMeter(r, m, inv.InstanceID, pending[id]) {
				return "METER_NOT_CONTIGUOUS", nil
			}
			delete(pending, id)
		} else if m.Meter != nil || r.S("binding_id") != "" {
			return "EXTRA_METER", nil
		}
	}
	if len(actual) != 0 || len(pending) != 0 {
		return "ORPHAN_METER_OR_RESOURCE", nil
	}
	return "", nil
}

// A stored ACK that could not reach the sender can only be repeated for the
// last committed sequence and digest. Prove every intervening batch exists.
func checkMeter(r store.Row, m wire.SurveyItem, instance string, tail []nft.UsageBatch) bool {
	v := m.Meter
	if v == nil || v.Binding == "" || v.Binding != r.S("binding_id") || v.Epoch != r.I("meter_epoch") || r.I("bill_node") != r.I("node_id") || r.S("source_version") != store.BuildID || r.S("settlement_status") != "ACTIVE" && r.S("settlement_status") != "FROZEN" {
		return false
	}
	seq := r.I("last_seq")
	if v.Ack < 0 || v.Last < v.Ack || seq < v.Ack || seq > v.Last || v.Last-v.Ack != int64(len(tail)) || seq > v.Ack+1 {
		return false
	}
	var d, u uint64
	if r["last_seq"] != nil {
		if seq < 1 || r.S("instance_id") != instance || r.S("bill_id") != v.Binding || r.S("last_digest") == "" {
			return false
		}
		var e error
		d, e = strconv.ParseUint(r.S("raw_d"), 10, 64)
		if e != nil {
			return false
		}
		u, e = strconv.ParseUint(r.S("raw_u"), 10, 64)
		if e != nil {
			return false
		}
	}
	for i, b := range tail {
		if b.Seq != v.Ack+int64(i)+1 || b.BindingID != v.Binding || b.MeterEpoch != v.Epoch || b.PolicyEpoch != m.Revision || b.ResourceID != m.Resource ||
			b.ServiceName != "" && b.ServiceName != r.S("service_name") || b.MeterBasis != "nft_ip_bytes" || b.SampledAt <= 0 ||
			b.Seq == seq && (b.Digest != r.S("last_digest") || b.RawD != r.S("raw_d") || b.RawU != r.S("raw_u")) {
			return false
		}
		nd, e := strconv.ParseUint(b.RawD, 10, 64)
		if e != nil || nd < d {
			return false
		}
		nu, e := strconv.ParseUint(b.RawU, 10, 64)
		if e != nil || nu < u {
			return false
		}
		d, u = nd, nu
	}
	return v.D == d && v.U == u && v.D+v.ExtraD >= v.D && v.U+v.ExtraU >= v.U
}
