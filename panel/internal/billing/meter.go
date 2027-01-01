//go:build dbtest

// Legacy input is executable only in the isolated compatibility suite.
package billing

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

// Resource retirement must never acknowledge an uncommitted tail. The
// cursor, customer totals and quota stop intent share one commit boundary.
func Meter(ctx context.Context, db *store.DB, node int64, instance string, b nft.UsageBatch) error {
	d, de := decimal(b.RawD)
	u, ue := decimal(b.RawU)
	if de != nil || ue != nil || node != b.NodeID || node <= 0 || instance == "" || instance != b.InstanceID || len(instance) > 32 || b.ResourceID == "" || b.BindingID == "" || b.MeterEpoch <= 0 || b.Seq <= 0 ||
		b.MeterBasis != "nft_ip_bytes" || b.SampledAt <= 0 || b.SampledAt > time.Now().UnixMilli()+60000 || nft.ComputeUsageDigest(b) != b.Digest {
		return ErrInvalid
	}
	var refused error
	err := Transaction(ctx, db, func(tx *sql.Tx) error {
		refused = nil
		binding, e := store.One(ctx, tx, "SELECT * FROM engine_usage_binding WHERE binding_id=? AND node_id=?", b.BindingID, node)
		if e != nil {
			return e
		}
		if binding.S("source_version") != store.BuildID {
			return ErrOwnership
		}
		m, e := lockMeter(ctx, tx, binding)
		if e != nil {
			return e
		}
		// Re-read after locking the owner. Rate changes and settlement may have
		// committed while waiting for another upload on this account.
		latest, e := store.One(ctx, tx, "SELECT * FROM engine_usage_binding WHERE binding_id=? AND node_id=?", b.BindingID, node)
		if e != nil {
			return e
		}
		if latest.S("binding_id") != b.BindingID || latest.S("meter_basis") != b.MeterBasis || latest.I("owner_id") != binding.I("owner_id") || latest.I("user_id") != binding.I("user_id") || latest.I("user_tunnel_id") != binding.I("user_tunnel_id") {
			return ErrOwnership
		}
		binding = latest
		keys := []any{node, b.ResourceID, b.MeterEpoch}
		c, e := optional(ctx, tx, "SELECT * FROM engine_usage_cursor WHERE node_id=? AND resource_id=? AND meter_epoch=? FOR UPDATE", keys...)
		if e != nil {
			return e
		}
		if c != nil && (c.S("binding_id") != b.BindingID || c.S("resource_id") != b.ResourceID) {
			return ErrOwnership
		}
		mark := func(block bool) error {
			if block {
				refused = ErrInvalid
			}
			_, e := tx.ExecContext(ctx, `UPDATE engine_resource SET meter_blocked=? WHERE node_id=? AND resource_id=? AND meter_epoch=? AND binding_id=? AND meter_blocked<>?`, block, node, b.ResourceID, b.MeterEpoch, b.BindingID, block)
			return e
		}
		if c == nil || c.S("instance_id") == "" {
			// Before a cursor exists, bind the first sample to the same instance
			// that was admitted for deployment. Legacy imports use the handover.
			r, err := optional(ctx, tx, "SELECT "+store.OriginSQL+" AS origin FROM engine_resource r LEFT JOIN engine_operation o ON o.op_id=r.op_id WHERE r.node_id=? AND r.resource_id=? AND r.meter_epoch=?", keys...)
			if err != nil {
				return err
			}
			if r.S("origin") != "" && r.S("origin") != instance {
				return mark(true)
			}
		}
		if c.S("instance_id") != "" && c.S("instance_id") != instance {
			return mark(true)
		}
		same := b.RawD == c.S("raw_d") && b.RawU == c.S("raw_u")
		if b.CounterGap && (!b.CounterRecovered || !(same || c == nil && b.Seq == 1 && d == 0 && u == 0)) {
			return mark(true)
		}
		if c != nil && b.Seq == c.I("last_seq") && b.Digest == c.S("last_digest") && same {
			return nil
		}
		if b.Seq <= c.I("last_seq") {
			return ErrInvalid
		}
		if b.Seq != c.I("last_seq")+1 {
			return mark(true)
		}
		if c.Bool("finalized") || binding.S("settlement_status") == "SETTLED" {
			return ErrOwnership
		}
		r, e := store.One(ctx, tx, "SELECT * FROM engine_resource WHERE node_id=? AND resource_id=? AND meter_epoch=? FOR UPDATE", keys...)
		if e != nil {
			return e
		}
		// The deployed node uses the immutable generation in the batch's
		// policyEpoch field. A subsequent pause advances the owner epoch.
		if r.S("owner_kind") != binding.S("owner_kind") || r.I("owner_id") != binding.I("owner_id") || r.S("binding_id") != b.BindingID ||
			r.S("resource_id") != b.ResourceID || r.S("role") != m.role || r.I("generation") != b.PolicyEpoch || r.S("engine") != "nftables" ||
			b.ServiceName != "" && b.ServiceName != r.S("service_name") {
			return ErrOwnership
		}
		var oldD, oldU uint64
		if c != nil {
			if oldD, e = decimal(c.S("raw_d")); e != nil {
				return mark(true)
			}
			if oldU, e = decimal(c.S("raw_u")); e != nil {
				return mark(true)
			}
		}
		if d < oldD || u < oldU || d-oldD >= 1<<62 || u-oldU >= 1<<62 {
			return mark(true)
		}
		amount := func(raw, old uint64, total int64) (int64, error) {
			x, err := Charge(raw, old, binding.S("traffic_ratio"), mode(binding.I("flow_mode")))
			if err != nil || total < 0 || x > math.MaxInt64-total {
				return 0, ErrInvalid
			}
			return x, nil
		}
		cd, e := amount(d, oldD, c.I("charged_d"))
		if e != nil {
			return mark(true)
		}
		cu, e := amount(u, oldU, c.I("charged_u"))
		if e != nil {
			return mark(true)
		}
		if !b.CounterGap {
			if m.role == "entry" {
				if e = Chain(ctx, tx, m.rule, cd, cu); e != nil {
					return e
				}
			} else if m.ledger != nil {
				if e = m.ledger.Debit(m.rule, m.grant, cd, cu); e != nil {
					return e
				}
			}
		}
		data := Row{"instance_id": instance, "last_seq": b.Seq, "last_digest": b.Digest, "raw_d": b.RawD, "raw_u": b.RawU, "charged_d": c.I("charged_d") + cd, "charged_u": c.I("charged_u") + cu, "updated_at": time.Now().UnixMilli()}
		if c == nil {
			data["binding_id"], data["resource_id"], data["node_id"], data["meter_epoch"] = b.BindingID, b.ResourceID, node, b.MeterEpoch
			_, e = store.Insert(ctx, tx, "engine_usage_cursor", data)
		} else {
			e = store.Update(ctx, tx, "engine_usage_cursor", data, "node_id=? AND resource_id=? AND meter_epoch=?", keys...)
		}
		if e != nil {
			return e
		}
		return mark(false)
	})
	if err != nil {
		return err
	}
	return refused
}
func mode(value int64) int64 {
	if value == 2 {
		return 2
	}
	return 1
}

type meterLocks struct {
	ledger      *Ledger
	rule, grant Row
	role        string
}

func optional(ctx context.Context, tx *sql.Tx, s string, args ...any) (Row, error) {
	r, e := store.One(ctx, tx, s, args...)
	if errors.Is(e, sql.ErrNoRows) {
		return nil, nil
	}
	return r, e
}
func lockMeter(ctx context.Context, tx *sql.Tx, b Row) (meterLocks, error) {
	var m meterLocks
	if b.S("owner_kind") == "chain" {
		m.role = "entry"
		var e error
		m.rule, e = optional(ctx, tx, "SELECT * FROM forward_chain WHERE id=? FOR UPDATE", b.I("owner_id"))
		if m.rule == nil && e == nil && b.S("settlement_status") != "SETTLED" {
			return m, ErrOwnership
		}
		return m, e
	}
	if b.S("owner_kind") != "forward" || b.I("forward_id") != b.I("owner_id") || b.I("user_id") == 0 {
		return m, ErrOwnership
	}
	m.role = "forward"
	uid := b.I("user_id")
	l, e := Lock(ctx, tx, uid)
	if e != nil && !errors.Is(e, sql.ErrNoRows) {
		return m, e
	}
	m.ledger = l
	m.rule, e = optional(ctx, tx, "SELECT * FROM forward WHERE id=? FOR UPDATE", b.I("owner_id"))
	if e != nil {
		return m, e
	}
	if m.rule != nil && (m.rule.I("user_id") != uid || l == nil) {
		return m, ErrOwnership
	}
	if gid := b.I("user_tunnel_id"); gid > 0 {
		m.grant, e = optional(ctx, tx, "SELECT * FROM user_tunnel WHERE id=? AND user_id=? AND tunnel_id=? FOR UPDATE", gid, uid, b.I("tunnel_id"))
	}
	return m, e
}
