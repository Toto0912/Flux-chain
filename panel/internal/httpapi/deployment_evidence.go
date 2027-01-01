package httpapi

import (
	"context"
	"database/sql"
	"errors"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

// A managed edit is committed by publication. The last engine command is
// normally PREPARED, even when the current business rule is already live.
// Never infer an ACK from the number of rows or the command phase alone.
func (a *App) preparedHistory(j *engine.Job, installation string, nodes, commands []Row) []any {
	var scopes []any
	if len(nodes) != len(j.Order) || len(commands) != len(nodes) || len(j.Origins) != len(nodes) {
		return nil
	}
	byNode := make(map[int64]Row, len(nodes))
	for _, n := range nodes {
		if n.S("op_id") != j.Op || n.I("ack") != 1 || n.S("phase") != "PREPARED" || n["error"] != nil {
			return nil
		}
		byNode[n.I("node_id")] = n
	}
	for _, c := range commands {
		id := c.I("node_id")
		n, ok := byNode[id]
		if !ok || c.S("op_id") != j.Op || c.S("action") != "prepare" || c.S("phase") != "PREPARED" ||
			c.I("next_retry_at") != 0 || c["failure_code"] != nil || c["failure_category"] != nil || c.I("attempt_count") < 1 {
			return nil
		}
		delete(byNode, id)
		p := engine.Peer{Node: id, SID: n.S("session_id"), Identity: j.Origins[id]}
		if p.SID == "" || c.S("session_id") != p.SID || n.S("boot_id") != p.BootID || c.S("boot_id") != p.BootID {
			return nil
		}
		// Materialize only in memory, just like the sender. A changed echo
		// key that cannot reproduce the original digest protects this version.
		q, e := j.Request(p, "prepare", a.materialize(j.Items[id]))
		if e != nil || c.S("step_id") != q.StepID || c.S("command_id") != q.CommandID || c.S("request_digest") != q.RequestDigest ||
			c.S("expected_digest") != q.PlanDigest || n.S("expected_digest") != q.PlanDigest {
			return nil
		}
		var r nft.PlanReceipt
		if wire.Strict([]byte(c.S("last_receipt")), &r) != nil || !r.Complete || !r.Success || r.LeaseVersion != q.LeaseVersion ||
			r.FailureCode != "" || r.ErrorCategory != "" || r.ObservedRevision != j.Rev || r.VerifyPlan(q, p.Identity) != nil ||
			r.ActualDigest != n.S("actual_digest") || r.ActualDigest != c.S("actual_digest") {
			return nil
		}
		// Bind R2 preparation and member rows by the exact TCP/UDP tokens.
		// This also catches a residual preparation after a partial restore.
		pairs, e := nftPairs(q.Items)
		if e != nil || len(pairs)*2 != len(q.Items) {
			return nil
		}
		tokens := map[string]uint16{}
		for _, v := range r.ResourceResults {
			tokens[v.ResourceID] = v.Token
		}
		site := wire.Site{InstallationID: installation, NodeID: id, InstanceID: p.InstanceID}
		for _, pair := range pairs {
			if pair[0].ResourceID == "" || pair[1].ResourceID == "" || pair[0].Role != pair[1].Role || pair[0].Listen.Port <= 0 {
				return nil
			}
			var kernel wire.KernelPair
			for k, it := range pair {
				kernel.Items[k] = wire.KernelRef{ResourceID: it.ResourceID, Token: tokens[it.ResourceID]}
			}
			obj := nftObject(j, site, pair[0], kernel)
			scopes = append(scopes, permission.Key(wire.Scope{Owner: ownerOf(j), Object: obj}))
		}
	}
	if len(byNode) != 0 {
		return nil
	}
	return scopes
}

func retainedScopes(ctx context.Context, tx *sql.Tx, keys []any) (bool, error) {
	for _, table := range []string{"resource_preparation", "resource_step", "authority_member", "resource_authority"} {
		found, err := exists(ctx, tx, "SELECT 1 FROM "+table+" WHERE scope_key IN "+store.In(len(keys)), keys...)
		if err != nil || found {
			return found, err
		}
	}
	return false, nil
}

// The archived identity retains OriginRef as provenance. No billing records
// are closed or rewritten by the collector. Derive the full expected set
// from the deployment, never from whatever survived a partial restore.
func historyMeters(ctx context.Context, tx *sql.Tx, j *engine.Job, installation, lock string) (string, error) {
	b, e := store.One(ctx, tx, "SELECT * FROM engine_usage_binding WHERE binding_id=?"+lock, j.Binding)
	if errors.Is(e, sql.ErrNoRows) {
		return "invalidBinding", nil
	}
	if e != nil {
		return "", e
	}
	if b.S("binding_id") != j.Binding || b.I("node_id") != j.Entry || b.I("owner_id") != j.Owner.ID || b.S("owner_kind") != j.Owner.Kind ||
		b.I("user_id") <= 0 || b.I("user_id") != j.Next.I("user_id") || b.S("source_version") != store.BuildID || b["legacy_status"] != nil || b["migration_batch"] != nil ||
		!j.Chain() && (b.I("forward_id") != j.Owner.ID || b.I("tunnel_id") != j.Next.I("tunnel_id")) {
		return "invalidBinding", nil
	}
	if b.S("settlement_status") != "SETTLED" || b.I("valid_from") != j.Meter || b.I("valid_to") < j.Meter {
		return "unsettled", nil
	}
	site := wire.Site{InstallationID: installation, NodeID: j.Entry, InstanceID: j.Origins[j.Entry].InstanceID}
	expected := map[string]wire.Meter{}
	for _, it := range j.Items[j.Entry] {
		if it.Engine != "nftables" || it.BindingID != j.Binding || it.MeterEpoch != j.Meter {
			return "invalidPlan", nil
		}
		m := ingressMeter(j, site, it, b)
		key := m.Stream.Key()
		if !m.Valid() || expected[key].ResourceID != "" {
			return "invalidPlan", nil
		}
		expected[key] = m
	}
	rows, e := store.Rows(ctx, tx, "SELECT * FROM meter_stream WHERE binding_id=? ORDER BY stream_key"+lock, j.Binding)
	if e != nil {
		return "", e
	}
	if len(rows) == 0 || len(rows) != len(expected) {
		return "invalidStreams", nil
	}
	for _, s := range rows {
		k := s.S("stream_key")
		want, ok := expected[k]
		if !ok {
			return "invalidStreams", nil
		}
		delete(expected, k)
		if s.S("state") != "ended" {
			return "unsettled", nil
		}
		if e = billing.AuditEndedStream(ctx, tx, s, want); e != nil {
			if errors.Is(e, billing.ErrOwnership) {
				return "invalidTail", nil
			}
			return "", e
		}
		held, e := exists(ctx, tx, "SELECT 1 FROM billing_adjustment WHERE stream_key=?", k)
		if e != nil {
			return "", e
		}
		if held {
			return "adjustment", nil
		}
	}
	return "", nil
}
