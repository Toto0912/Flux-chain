package authority

import (
	"github.com/Toto0912/Flux-chain/shared/decision"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"sort"
)

type kernelObserver interface {
	KernelEvidence(wire.Scope) (*wire.KernelRead, error)
}
type Observer interface {
	Inspect(wire.Authority) (bool, string)
}

// Evidence is separate from accounting. A receiver never gains a lease by
// sending it, and a missing row alone does not prove physical absence.
func (m *Manager) Evidence() wire.Evidence {
	m.mu.Lock()
	ev := wire.Evidence{Site: m.data.Site, ModeEpoch: m.data.ModeEpoch, BootID: m.disk.run.Boot, Sealed: m.disk.run.Sealed,
		Page: wire.Part{BatchID: wire.ID(), Part: 1, Parts: 1, Complete: true, Full: true, SyncRev: m.data.Version}}
	records := map[string]decision.Record{}
	now := m.Clock()
	for k, r := range m.data.Records {
		a := r.Authority
		key := a.Scope.Owner.Key()
		s := a.Step
		v := wire.Observation{ModeEpoch: a.Permit.ModeEpoch, Scope: a.Scope, BootID: ev.BootID, Revision: a.Scope.Object.Generation, Step: &s, DenyRev: m.data.Floors[key].DeniedThrough, At: now, AppliedRev: a.Permit.AuthorityRev, AppliedUntil: r.UntilAt(0), Mode: a.Permit.Mode}
		if r.Expired {
			v.Reason = "expired"
		} else if r.Stopped {
			v.Reason = r.StopReason
			if v.Reason == "" {
				v.Reason = "stopped"
			}
		}
		if _, ok := m.data.Protected[a.Permit.UserID]; ok && v.Reason == "" {
			v.Reason = "reconcile"
		}
		if m.disk.failed {
			v.Reason = "storage"
			v.Step = nil
			v.AppliedUntil = 0
		}
		ev.Items = append(ev.Items, v)
		records[k] = r
	}
	m.mu.Unlock()
	if m.Guard != nil {
		ev.Pending = len(m.Guard.Book.Due())
		for _, s := range m.Guard.Book.All() {
			if s.Gap != nil {
				ev.Gaps = append(ev.Gaps, *s.Gap)
			}
		}
	}
	sort.Slice(ev.Items, func(i, j int) bool { return ev.Items[i].Scope.Key() < ev.Items[j].Scope.Key() })
	var reads map[string]*wire.KernelRead
	if ko, ok := m.Adapter.(interface {
		KernelInventory([]wire.Observation) map[string]*wire.KernelRead
	}); ok {
		reads = ko.KernelInventory(ev.Items)
	}
	for i := range ev.Items {
		v := &ev.Items[i]
		if v.Reason == "storage" {
			continue
		}
		if obs, ok := m.Adapter.(Observer); ok {
			active, why := false, "unverified"
			if v.Scope.Object.Engine == "nftables" {
				if r, known := reads[v.Scope.Key()]; known && r == nil {
					why = "missing"
				} else if r != nil {
					r.LeaseUntil = min(r.LeaseUntil, v.AppliedUntil)
					v.Kernel = r
					active = true
					why = ""
				}
			} else {
				active, why = obs.Inspect(records[v.Scope.Key()].Authority)
			}
			v.Available = active
			if active {
				v.ActualDigest = v.Scope.ConfigDigest
			}
			if v.Reason == "" {
				v.Reason = why
			}
		}
	}
	return ev
}
