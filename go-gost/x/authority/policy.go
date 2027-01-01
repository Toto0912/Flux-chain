package authority

import (
	"github.com/Toto0912/Flux-chain/shared/decision"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"log/slog"
)

func (m *Manager) effectiveCap(id int64, n uint64) uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if v := m.data.CapCeilings[id]; v > 0 {
		return min(v, n)
	}
	return n
}

// ApplyPolicy can only tighten a live permit. In particular a working
// control socket is sufficient for this command even if billing is stuck.
// Never change the contents or digest of an issued wallet. A higher cap
// takes effect for a user only after a fresh, reconciled permit.
func (m *Manager) ApplyPolicy(sid string, p wire.ProtectionPolicy) error {
	if !p.Valid() {
		return wire.ErrInvalid
	}
	m.policyMu.Lock()
	defer m.policyMu.Unlock()
	m.mu.Lock()
	if sid == "" || sid != m.sid || m.disk.failed || m.disk.run.Sealed {
		m.mu.Unlock()
		return wire.ErrRestricted
	}
	old := m.data.Policy
	if old != nil && (old.Revision > p.Revision || old.Revision == p.Revision && *old != p) {
		m.mu.Unlock()
		return wire.ErrConflict
	}
	var earlier []decision.Record
	if old == nil || *old != p {
		m.data.Policy = &p
		for uid, w := range m.data.Wallets {
			if w.OfflineCapBytes <= p.Cap() {
				continue
			}
			if m.data.CapCeilings == nil {
				m.data.CapCeilings = map[int64]uint64{}
			}
			if c := m.data.CapCeilings[uid]; c == 0 || c > p.Cap() {
				m.data.CapCeilings[uid] = p.Cap()
				m.wallet(uid)
			}
		}
		for k, r := range m.data.Records {
			a := r.Authority.Permit
			end := wire.Earliest(a.IssuedAt, a.BaseAt) + p.Duration()
			if r.Stopped || r.Expired || r.UntilAt(0) <= end {
				continue
			}
			r.Until = end
			m.data.Records[k] = r
			m.resource(k)
			earlier = append(earlier, r)
		}
		if e := m.persist(); e != nil {
			m.mu.Unlock()
			m.interrupt(0, "persistence")
			return e
		}
	}
	protected := len(m.data.Protected) > 0
	m.mu.Unlock()
	for _, r := range earlier {
		// Reuse the local writer and its read-back. A lease which
		// cannot be shortened safely is fenced, never restarted here.
		a := r.Authority
		if a.Scope.Object.Engine == "nftables" {
			k, ok := m.Adapter.(interface {
				Retain(wire.Authority, wire.Step, int64) bool
			})
			if !ok || !k.Retain(a, a.Step, r.UntilAt(0)) {
				m.halt(r, "policy_deadline")
				continue
			}
		}
		m.arm(r)
	}
	if protected && m.Guard != nil {
		m.Guard.Check()
	}
	m.CheckExpiry()
	pending := false
	m.failedStops.Range(func(_, _ any) bool { pending = true; return false })
	if pending {
		return wire.ErrReconcile
	}
	if old == nil || *old != p {
		slog.Info("offline limits applied", "revision", p.Revision, "shortened", len(earlier))
		if m.Guard != nil && m.Guard.Notify != nil {
			m.Guard.Notify()
		}
	}
	return nil
}
