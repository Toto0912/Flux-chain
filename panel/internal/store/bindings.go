package store

import (
	"context"
	"database/sql"
	"errors"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// PendingBinding is used with engine_usage_binding b. Unknown origins or
// inconsistent legacy markers are deliberately treated as unresolved.
const PendingBinding = `NOT (
 (b.source_version='2.0.0' AND b.settlement_status='SETTLED' AND b.legacy_status IS NULL AND b.migration_batch IS NULL)
 OR (b.source_version='1.9.9' AND b.legacy_status IS NOT NULL AND
 ((b.legacy_status='SETTLED' AND b.settlement_status='SETTLED') OR
 (b.legacy_status IN ('FROZEN','ACTIVE') AND b.settlement_status='LEGACY_CLOSED'))
 AND EXISTS (SELECT 1 FROM v2_origin vo WHERE vo.id=1 AND vo.source_version='1.9.9' AND BINARY vo.batch=b.migration_batch)))`

var ErrPendingMeter = errors.New("流量终点尚未确认")

// RegisterBinding permits a replay of the original creation only. Updates to
// pricing and permissions have separate steps, never a replacement insert.
func RegisterBinding(ctx context.Context, tx *sql.Tx, r Row) error {
	if r.S("source_version") != BuildID || r.S("binding_id") == "" || r.I("node_id") < 1 || r.I("owner_id") < 1 || r.I("valid_from") < 1 || r.Has("legacy_status") || r.Has("migration_batch") {
		return ErrConflict
	}
	_, err := Insert(ctx, tx, "engine_usage_binding", r)
	if !Duplicate(err) {
		return err
	}
	old, e := One(ctx, tx, "SELECT * FROM engine_usage_binding WHERE binding_id=? FOR UPDATE", r.S("binding_id"))
	if e != nil {
		return e
	}
	for k := range r {
		if old.S(k) != r.S(k) {
			return ErrConflict
		}
	}
	if old.S("settlement_status") != "ACTIVE" || old["migration_batch"] != nil || old["legacy_status"] != nil {
		return ErrConflict
	}
	return nil
}

// RetireBindings is called within the same transaction that deletes the
// checked physical resources. Only streams from those exact generations may
// close. All streams must have final receipts, even those carrying no bytes.
func RetireBindings(ctx context.Context, tx *sql.Tx, rows []Row, aborted bool, at int64) error {
	by := map[string]map[string]Row{}
	for _, r := range rows {
		id := r.S("binding_id")
		if id == "" {
			continue
		}
		if r.I("node_id") < 1 || r.S("resource_id") == "" || r.I("generation") < 1 || r.I("meter_epoch") < 1 {
			return ErrConflict
		}
		if by[id] == nil {
			by[id] = map[string]Row{}
		}
		by[id][r.S("resource_id")] = r
	}
	for id, resources := range by {
		b, e := One(ctx, tx, "SELECT b.*,("+PendingBinding+") AS pending FROM engine_usage_binding b WHERE binding_id=? FOR UPDATE", id)
		if e != nil {
			return e
		}
		for _, r := range resources {
			if b.S("binding_id") != id || b.I("owner_id") != r.I("owner_id") || b.S("owner_kind") != r.S("owner_kind") || b.I("node_id") != r.I("node_id") {
				return ErrConflict
			}
		}
		if b.S("source_version") == "1.9.9" && !b.Bool("pending") {
			continue
		}
		if b.S("source_version") != BuildID || b["migration_batch"] != nil || b["legacy_status"] != nil {
			return ErrConflict
		}
		state := b.S("settlement_status")
		if state != "ACTIVE" && state != "FROZEN" && state != "SETTLED" {
			return ErrConflict
		}
		streams, e := Rows(ctx, tx, "SELECT * FROM meter_stream WHERE binding_id=? FOR UPDATE", id)
		if e != nil {
			return e
		}
		if len(streams) == 0 && !aborted {
			return ErrPendingMeter
		}
		gap := false
		for _, v := range streams {
			var m wire.Meter
			if wire.Strict([]byte(v.S("identity_json")), &m) != nil || !m.Valid() {
				return ErrConflict
			}
			r := resources[m.ResourceID]
			if r == nil || m.BindingID != id || m.Stream.Key() != v.S("stream_key") || m.Stream.Site.NodeID != b.I("node_id") || m.Stream.Site.InstanceID != v.S("instance_id") || m.Stream.MeterEpoch != r.I("meter_epoch") || m.Generation != r.I("generation") || m.Owner.OwnerID != b.I("owner_id") || m.Owner.OwnerKind != b.S("owner_kind") || v.I("generation") != m.Generation || v.I("meter_epoch") != m.Stream.MeterEpoch || m.Engine != "nftables" {
				return ErrConflict
			}
			if v.S("state") == "gap" && v.S("cleanup_proof") != "" {
				gap = true
				delete(resources, m.ResourceID)
				continue
			}
			if v.S("state") != "ended" || v.I("last_seq") <= 0 || v.S("final_proof") == "" || v.S("gap") != "" {
				return ErrPendingMeter
			}
			delete(resources, m.ResourceID)
		}
		if len(streams) > 0 && len(resources) > 0 {
			return ErrPendingMeter
		}
		if gap || state == "SETTLED" {
			continue
		}
		if e = RequireOne(ctx, tx, `UPDATE engine_usage_binding SET settlement_status='SETTLED',valid_to=COALESCE(valid_to,?),updated_at=?
   WHERE binding_id=? AND source_version='2.0.0' AND owner_kind=? AND owner_id=? AND node_id=? AND settlement_status=? AND legacy_status IS NULL AND migration_batch IS NULL`,
			at, at, id, b.S("owner_kind"), b.I("owner_id"), b.I("node_id"), state); e != nil {
			return e
		}
	}
	return nil
}
