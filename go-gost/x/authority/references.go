package authority

import (
	"github.com/Toto0912/Flux-chain/shared/decision"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// Evidence indexes use the exact member, including the generation, port,
// path and engine token. A task for one peer cannot rescue another one.
type references struct {
	permits, finish, limited, plans map[string]bool
}

func referenced(v wire.Manifest) references {
	r := references{map[string]bool{}, map[string]bool{}, map[string]bool{}, map[string]bool{}}
	for _, k := range v.Keep {
		r.plans[k.OpID] = true
		if k.Purpose == "receipt" {
			continue
		}
		switch k.Action {
		case wire.Online, wire.Autonomous, wire.Candidate:
			r.permits[k.Member] = true
		case "retire", "release", "cancel":
			r.finish[k.Member] = true
		case "limiter":
			r.limited[k.Member] = true
		}
	}
	return r
}

// A newer durable outcome for this physical member can resolve a pending
// action. The existence of a newer *intent* alone never suffices.
func (s *Snapshot) resolved(v wire.Applied) bool {
	k := v.Scope.Key()
	p := s.Bundles[k]
	if p.Retired && (p.Command.Scope.Key() == k || p.Command.Step.Action == "cancel" && p.Command.Scope == v.Scope) {
		return v.Step.Action != "price"
	}
	if v.Step.Action == wire.Online || v.Step.Action == wire.Autonomous || v.Step.Action == wire.Candidate || v.Step.Action == "restrict" {
		if b := s.Stops[k]; b.Result == "BLOCKED" && b.Proof != "" && b.Scope.Key() == k && b.AppliedRev > v.Step.TargetRev {
			return true
		}
		if a := s.Records[k].Authority; a.Step.TargetRev > v.Step.TargetRev && a.Scope.Key() == k && a.Permit.Committed {
			return true
		}
	}
	if v.Step.Action == "limiter" && p.Reference != nil {
		if x := s.Pending[v.Step.CommandID].Command; x != nil && x.Reference != nil && p.Reference.Revision > x.Reference.Revision {
			return true
		}
	}
	return false
}

// Read under the same mutex used for the intent and the final local
// outcome. No call to the engine or to another actor under this lock.
func (m *Manager) differenceLocked(v wire.Manifest) string {
	refs := referenced(v)
	for _, x := range m.data.Steps.Results {
		if x.Result == "PENDING" && v.Check(x.Scope, x.Step, 0) == wire.Closed && !m.data.resolved(x) {
			return "pending:" + x.Step.CommandID
		}
	}
	for id := range m.data.Pending {
		if x, ok := m.data.Steps.Results[id]; !ok || x.Result != "PENDING" {
			return "attempt:" + id
		}
	}
	var failed string
	m.failedStops.Range(func(_, item any) bool {
		x := item.(decision.Record).Authority
		if v.Check(x.Scope, x.Step, 0) == wire.Closed {
			failed = "stop:" + x.Step.CommandID
			return false
		}
		return true
	})
	if failed != "" {
		return failed
	}
	for key, r := range m.data.Records {
		a := r.Authority
		if a.Step.OpSeq > v.Through || m.data.Bundles[key].Retired {
			continue
		}
		if !a.Step.Root.Valid() {
			return "missing_root:" + a.Step.CommandID
		}
		if disposition := v.Check(a.Scope, a.Step, 0); disposition != wire.Closed {
			if disposition == wire.Executable && !v.AllowsUntil(a.Scope, a.Step, r.UntilAt(0)) && !r.Stopped && !r.Expired {
				return "deadline:" + a.Step.CommandID
			}
			continue
		}
		if stop := m.data.Stops[key]; stop.Result == "BLOCKED" && stop.AppliedRev > a.Step.TargetRev && stop.Proof != "" {
			continue
		}
		if p := m.data.Bundles[key]; p.Hold != "" && refs.finish[wire.MemberKey(a.Scope)] {
			continue
		}
		// A candidate can be replaced by a committed grant *on the
		// identical deployment*. Its own deadline is never extended.
		if !a.Permit.Committed && refs.permits[wire.MemberKey(a.Scope)] {
			continue
		}
		return "active:" + a.Step.CommandID
	}
	for key, p := range m.data.Bundles {
		x := p.Command
		if p.Retired || x.Step.OpSeq > v.Through {
			continue
		}
		mk := wire.MemberKey(x.Scope)
		if p.Updating != nil && !refs.limited[mk] {
			return "limiter:" + mk
		}
		if p.Hold != "" && !refs.finish[mk] {
			return "hold:" + mk
		}
		if _, exists := m.data.Records[key]; !exists && !refs.permits[mk] && !refs.finish[mk] && v.Check(x.Scope, x.Step, 0) == wire.Closed {
			return "prepared:" + x.Step.CommandID
		}
	}
	return ""
}
