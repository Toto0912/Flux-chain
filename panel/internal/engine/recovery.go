package engine

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

const AutoRecover = "lease_recover"

var (
	ErrAccounting = errors.New("owner settlement incomplete")
	ErrGuarded    = errors.New("owner is explicitly paused")
	ErrColdClock  = errors.New("node clock requires verification")
	ErrBindings   = errors.New("active plan changed")
)

// RecoveryProof is scoped to a single immutable deployment. Inventory reports
// and a lease failure are hints only. Neither grants permission to redeploy.
type RecoveryProof struct {
	Job     *Job
	Rows    map[string]Row
	Sources map[int64]Peer
	Stopped map[int64]bool
}

// RecoverySource is also called after registration. At that point only the
// recorded successor may coexist with the source, never unrelated generations.
func RecoverySource(ctx context.Context, q store.Queryer, o nft.OwnerRef, rev, successor int64) (*RecoveryProof, error) {
	if rev < 1 || o.ID < 1 || o.Kind != "chain" && o.Kind != "forward" {
		return nil, ErrEvidence
	}
	rec, err := store.One(ctx, q, `SELECT * FROM engine_operation WHERE owner_kind=? AND owner_id=? AND rev=? AND phase='CONFIRMED'`, o.Kind, o.ID, rev)
	if err != nil {
		return nil, err
	}
	j, err := ReadJob(rec)
	if err != nil || j.Paused || j.Owner != o || j.Rev != rev || j.Next.I("status") != 1 || j.Next.I("user_id") <= 0 {
		return nil, ErrEvidence
	}
	src := &RecoveryProof{Job: j, Rows: map[string]Row{}, Sources: map[int64]Peer{}, Stopped: map[int64]bool{}}
	bindings, err := store.Rows(ctx, q, `SELECT b.* FROM engine_usage_binding b WHERE b.owner_kind=? AND b.owner_id=? AND `+store.PendingBinding+`
 AND NOT EXISTS (SELECT 1 FROM engine_resource n WHERE n.binding_id=b.binding_id AND n.generation=? AND n.owner_kind=b.owner_kind AND n.owner_id=b.owner_id)`, o.Kind, o.ID, successor)
	if err != nil {
		return nil, err
	}
	if len(bindings) != 1 {
		return nil, ErrAccounting
	}
	b := bindings[0]
	if b.S("source_version") != store.BuildID || b.S("binding_id") != j.Binding || b.S("settlement_status") != "ACTIVE" || b.I("node_id") != j.Entry || b.I("user_id") != j.Next.I("user_id") ||
		!j.Chain() && (b.I("forward_id") != o.ID || b.I("tunnel_id") != j.Next.I("tunnel_id")) {
		return nil, ErrAccounting
	}
	rows, err := store.Rows(ctx, q, `SELECT r.*,c.instance_id,c.last_seq,c.finalized,c.binding_id AS cursor_binding
 FROM engine_resource r LEFT JOIN engine_usage_cursor c ON c.node_id=r.node_id AND c.resource_id=r.resource_id AND c.meter_epoch=r.meter_epoch
 WHERE r.owner_kind=? AND r.owner_id=? AND r.generation<>?`, o.Kind, o.ID, successor)
	if err != nil {
		return nil, err
	}
	for _, r := range rows {
		id, node := r.S("resource_id"), r.I("node_id")
		if src.Rows[id] != nil || id == "" || r.S("engine") != "nftables" || r.S("op_id") != j.Op || r.I("generation") != j.Rev || r.S("state") != "active" || r.I("policy_epoch") != j.Epoch || r.I("token") < 1 || r.I("token") >= 65535 {
			return nil, ErrEvidence
		}
		if r.Bool("meter_blocked") || r.Bool("finalized") || r["last_seq"] != nil && (r.I("last_seq") < 1 || r.S("instance_id") != j.Origins[node].InstanceID || r.S("cursor_binding") != r.S("binding_id")) {
			return nil, ErrAccounting
		}
		src.Rows[id] = r
	}
	seen := map[string]bool{}
	for node, items := range j.Items {
		if len(items) < 2 || len(items)%2 != 0 || node == j.Entry && len(items) != 2 {
			return nil, ErrEvidence
		}
		type pair struct {
			role string
			port int
		}
		pairs := map[pair]int{}
		for _, it := range items {
			r, id := src.Rows[it.ResourceID], it.ResourceID
			if seen[id] || r == nil || r.I("node_id") != node || r.S("protocol") != it.Transport || r.S("role") != it.Role || r.I("port") != int64(it.Listen.Port) || r.I("family") != int64(it.Family) || r.S("listen_ip") != it.Listen.IP || r.I("probe_port") != int64(it.ProbePort) || r.S("binding_id") != it.BindingID || r.I("meter_epoch") != it.MeterEpoch {
				return nil, ErrEvidence
			}
			if (node == j.Entry) != (it.Role == "entry" || it.Role == "forward") || node == j.Entry && (it.BindingID != j.Binding || it.MeterEpoch != j.Meter) || node != j.Entry && (it.BindingID != "" || it.MeterEpoch != 0) {
				return nil, ErrAccounting
			}
			key := pair{it.Role, it.Listen.Port}
			bit := map[string]int{"tcp": 1, "udp": 2}[it.Transport]
			if bit == 0 || pairs[key]&bit != 0 {
				return nil, ErrEvidence
			}
			pairs[key] |= bit
			seen[id] = true
		}
		for _, m := range pairs {
			if m != 3 {
				return nil, ErrEvidence
			}
		}
	}
	if len(seen) != len(rows) {
		return nil, ErrEvidence
	}
	return src, nil
}

// Match re-compiles from the current rule, including all candidate exits.
// Selection can move the first target within a confirmed generation. Only
// the durably committed target may replace that part of the old plan.
func (s *RecoveryProof) Match(current Group) error {
	j := s.Job
	if len(current) != len(j.Items) {
		return ErrBindings
	}
	for node, old := range j.Items {
		expected := slices.Clone(old)
		if j.Chain() && node == j.Entry {
			for i, it := range expected {
				var ep nft.EndpointAddr
				if wire.Decode([]byte(s.Rows[it.ResourceID].S("target_json")), &ep) != nil || ep.Port < 1 || ep.IP == "" {
					return ErrEvidence
				}
				expected[i].Next = &ep
			}
		}
		if nft.ComputePlanDigest(expected) != nft.ComputePlanDigest(current[node]) {
			return ErrBindings
		}
	}
	return nil
}

// Inspect samples counters on the node and verifies the full owner, including
// other protocols, pending intents and meter epochs. A stopped row cannot
// inherit the live entry's small, in-flight reporting allowance.
func (s *RecoveryProof) Inspect(ctx context.Context, p Peer, epoch int64, after bool) (bool, error) {
	j := s.Job
	if p.InstanceID == "" || j.Origins[p.Node].InstanceID != p.InstanceID || len(j.Items[p.Node]) == 0 {
		return false, ErrIdentity
	}
	req := p.Request(j.Owner, "audit-"+wire.ID(), "inspect", j.Rev, epoch)
	req.OwnerFilter = &j.Owner
	req.SampleBeforeInspect = true
	reply, e := p.Inspect(ctx, req)
	if e != nil {
		return false, e
	}
	return s.evaluate(p.Node, reply, epoch, after)
}

func (s *RecoveryProof) evaluate(node int64, r nft.PlanReceipt, epoch int64, after bool) (bool, error) {
	j, a := s.Job, r.OwnerAudit
	items := j.Items[node]
	if a == nil || !a.Sampled || a.Owner != j.Owner || r.ObservedRevision != j.Rev || a.PolicyEpoch != epoch || a.AnyPendingIntent || len(items) == 0 || len(a.Resources) != len(items) || len(r.ResourceResults) != len(items) {
		return false, ErrEvidence
	}
	if a.AnyCounterGap || a.OldestPendingAgeMs < 0 || a.OldestPendingAgeMs > 5000 {
		return false, ErrAccounting
	}
	status := map[string]nft.ResourceStatus{}
	for _, row := range r.ResourceResults {
		if !row.Present || row.PendingIntent || !row.Verified || row.Draining || row.Reason != "" || row.ResourceID == "" || status[row.ResourceID].ResourceID != "" {
			return false, ErrEvidence
		}
		status[row.ResourceID] = row
	}
	var tail int
	var age int64
	stopped := false
	for i, x := range a.Resources {
		db := s.Rows[x.ResourceID]
		st, ok := status[x.ResourceID]
		delete(status, x.ResourceID)
		if !ok || db == nil || db.I("node_id") != node || x.Token == 0 || int64(x.Token) != db.I("token") || x.Transport != db.S("protocol") || x.Generation != j.Rev || x.PolicyEpoch != epoch || x.PendingIntent || x.Finalized || st.Token != x.Token || st.Generation != j.Rev || st.PolicyEpoch != epoch || st.State != x.State || st.Fenced != x.Fenced || st.PauseReason != x.PauseReason {
			return false, ErrEvidence
		}
		if x.BindingID != db.S("binding_id") || x.MeterEpoch != db.I("meter_epoch") || x.HasCounterGap || x.OldestPendingAgeMs < 0 || x.AckedSeq < 0 || x.LastSeq < x.AckedSeq || x.PendingUsageCount < 0 {
			return false, ErrAccounting
		}
		if x.PauseReason == "CLOCK_ANOMALY" {
			return false, ErrColdClock
		}
		off := x.State == "paused" && x.Fenced && !x.Leased && st.LeaseRemaining == 0
		live := x.State == "active" && x.Leased && !x.Fenced && x.PauseReason == "" && st.LeaseRemaining > 0
		if after {
			if !off || x.PauseReason != "EXPLICIT_FENCE" {
				return false, ErrGuarded
			}
		} else if !live && (!off || !CanRestart(x.PauseReason)) {
			return false, ErrGuarded
		}
		if i > 0 && stopped != off {
			return false, ErrEvidence
		}
		stopped = off
		if !x.Settled || x.PendingUsageCount != 0 || x.LastSeq != x.AckedSeq {
			if after || !live || node != j.Entry || x.Settled || x.PendingUsageCount <= 0 || x.LastSeq-x.AckedSeq != int64(x.PendingUsageCount) {
				return false, ErrAccounting
			}
			tail += x.PendingUsageCount
			age = max(age, x.OldestPendingAgeMs)
		} else if x.OldestPendingAgeMs != 0 {
			return false, ErrAccounting
		}
		// A DB checkpoint can lag the sample on a live path. After fencing,
		// compare against a fresh database read before allowing takeover.
		if off && (db.I("last_seq") > x.LastSeq || !after && db.I("last_seq") != x.LastSeq) {
			return false, ErrAccounting
		}
		db["audited_seq"] = x.LastSeq
	}
	if len(status) != 0 || a.TotalPendingUsage != tail || a.OldestPendingAgeMs != age || a.AnyUnsettled != (tail > 0) {
		return false, ErrAccounting
	}
	return stopped, nil
}

func CanRestart(reason string) bool {
	return reason == "RESTART_UNVERIFIED" || reason == "LEASE_EXPIRED"
}

func (s *RecoveryProof) VerifyLedger(ctx context.Context, q store.Queryer) error {
	for _, it := range s.Job.Items[s.Job.Entry] {
		r := s.Rows[it.ResourceID]
		cursor, err := store.Scalar(ctx, q, `SELECT COALESCE(MAX(last_seq),0) FROM engine_usage_cursor WHERE node_id=? AND resource_id=? AND meter_epoch=? AND binding_id=? AND instance_id=? AND finalized=0`, s.Job.Entry, it.ResourceID, it.MeterEpoch, it.BindingID, s.Job.Origins[s.Job.Entry].InstanceID)
		if err != nil || r["audited_seq"] == nil || cursor != r.I("audited_seq") {
			return ErrAccounting
		}
	}
	return nil
}

func RecoveryDelay(n int) time.Duration {
	switch n {
	case 0:
		return 3 * time.Second
	case 1:
		return 5 * time.Second
	case 2:
		return 15 * time.Second
	case 3:
		return 30 * time.Second
	}
	return 2 * time.Minute
}
