package authority

import (
	"strconv"

	"github.com/Toto0912/Flux-chain/shared/decision"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// Attempt is evidence for resolving an interrupted side effect, never an
// independent permit. Wallet references are by snapshot ID, not a second
// copy of every other stream's cursors.
type Attempt struct {
	Grant   *wire.Authority       `json:",omitempty"`
	Command *wire.ResourceCommand `json:",omitempty"`
	Until   int64                 `json:",omitempty"`
}

// Each update identifies exactly which logical records to read from the
// locked snapshot. A missing value for an affected key means delete. Meta
// is included in every commit. No map traversal is needed to detect edits.
type changes struct {
	history                                 bool
	resource, owner, wallet, intent, result map[string]bool
}

func touch(keys *map[string]bool, key string) {
	if *keys == nil {
		*keys = make(map[string]bool)
	}
	(*keys)[key] = true
}
func (m *Manager) resource(k string) { touch(&m.changed.resource, k) }
func (m *Manager) owner(k string)    { touch(&m.changed.owner, k) }
func (m *Manager) wallet(id int64)   { touch(&m.changed.wallet, strconv.FormatInt(id, 10)) }
func (m *Manager) remember(v wire.Applied) error {
	if !v.Step.Bound() || m.data.History.Current.Check(v.Scope, v.Step, 0) != wire.Executable {
		return wire.ErrReconcile
	}
	if err := m.data.Steps.Remember(v); err != nil {
		return err
	}
	m.data.History.Highest = max(m.data.History.Highest, v.Step.OpSeq)
	touch(&m.changed.intent, v.Step.OpID)
	touch(&m.changed.result, v.Step.CommandID)
	if v.Reason == "wallet_obsolete" && m.data.History.Confirmed && m.data.History.Cursor == "" {
		// A higher-version proof can arrive without a fresh manifest.
		m.data.History.Cursor = "#"
		m.changed.history = true
	}
	if v.Result != "PENDING" {
		delete(m.data.Pending, v.Step.CommandID)
	}
	return nil
}
func (m *Manager) begin(v wire.Applied, a Attempt) error {
	if err := m.remember(v); err != nil {
		return err
	}
	if m.data.Pending == nil {
		m.data.Pending = make(map[string]Attempt)
	}
	if _, ok := m.data.Pending[v.Step.CommandID]; !ok {
		m.data.Pending[v.Step.CommandID] = a
	}
	return nil
}
func (m *Manager) success(a wire.Authority, r wire.Applied) {
	if !a.Permit.Committed || a.Permit.DrainUntil != 0 {
		return
	}
	k := a.Scope.Key()
	if m.data.Successes == nil {
		m.data.Successes = make(map[string]decision.Successes)
	}
	span := m.data.Successes[k]
	drop := span.Record(a, r, false)
	m.data.Successes[k] = span
	m.resource(k)
	m.closeReplacedRenewals(k)
	if drop != "" {
		prior := m.data.Steps.Results[drop]
		if prior.Scope.Key() == k && prior.Step.CommandID == drop && prior.Result == "APPLIED" && prior.AppliedRev < r.AppliedRev {
			delete(m.data.Steps.Results, drop)
			touch(&m.changed.result, drop)
		}
	}
}

// closeReplacedRenewals runs with m.mu held, in the same transaction as
// the successor's receipt. On startup (only == "") also check attempts
// left by older builds. This changes no permit, meter, deadline or floor.
func (m *Manager) closeReplacedRenewals(only string) bool {
	s := &m.data
	changed := false
	for id, attempt := range s.Pending {
		old := attempt.Grant
		if old == nil || attempt.Command != nil || attempt.Until <= 0 || old.Step.CommandID != id {
			continue
		}
		key := old.Scope.Key()
		if only != "" && key != only {
			continue
		}
		live := s.Records[key]
		a, p := live.Authority, s.Bundles[key]
		if !decision.Renewal(*old, a) || old.Step.Root != a.Step.Root || !a.Step.Bound() ||
			old.Permit.AuthorityRev != old.Step.TargetRev || !old.Step.Matches(old.Scope, old.Payload()) ||
			old.Permit.Downstream != a.Permit.Downstream || !m.pendingStep(old.Scope, old.Step) {
			continue
		}
		// In particular, a staged route, hold, mode handoff or a stop in
		// progress must not be inferred complete from a higher intent.
		if p.Staged != nil || p.Published != nil || s.Modes[a.Scope.Owner.Key()].Prepared != "" ||
			!m.canStart(a) || !m.modeAllows(a) ||
			!live.Eligible(m.Clock(), s.Floors[a.Scope.Owner.Key()], false) {
			continue
		}
		proof, ok, err := s.Steps.Find(a.Scope, a.Step)
		if err != nil || !ok || proof.Result != "APPLIED" || proof.Proof == "" ||
			proof.AppliedRev != a.Permit.AuthorityRev || proof.AppliedRev != a.Step.TargetRev ||
			proof.AppliedUntil < live.UntilAt(0) || !a.Step.Matches(a.Scope, a.Payload()) {
			continue
		}
		if a.Scope.Object.Engine == "nftables" && (proof.Details == nil || proof.Details.Kernel == nil || !proof.Details.Kernel.Pair.Matches(a.Scope)) {
			continue
		}
		// Preserve the original identity until the normal confirmed sweep.
		// Never turn an interrupted attempt into a successful receipt.
		stale := wire.Applied{Scope: old.Scope, Step: old.Step, Result: "UNCONFIRMED", Reason: "wallet_obsolete"}
		if m.remember(stale) == nil {
			changed = true
		}
	}
	return changed
}

func (m *Manager) persist() error {
	alreadyFailed := m.disk.failed
	if err := m.disk.commit(&m.data, m.Clock(), m.data.Version, m.changed); err != nil {
		if !alreadyFailed && m.disk.failed {
			m.discardApproval()
		}
		return err
	}
	m.changed = changes{}
	return nil
}

// Rebuild the cache from the last verified transaction only on failure.
// The failed latch bars admissions and sealing. Never roll a deny decision
// back while unwinding a failed allowance or clearing a terminal receipt.
func (m *Manager) discardApproval() {
	committed, _, err := m.disk.load()
	if err != nil {
		// No trustworthy allowed state is available. Retain configuration for
		// closing the real objects, never report a successful decision.
		m.sid = ""
		return
	}
	failed := &m.data
	for k, f := range failed.Floors {
		base := committed.Floors[k]
		base.DeniedThrough = max(base.DeniedThrough, f.DeniedThrough)
		base.PolicyEpoch = max(base.PolicyEpoch, f.PolicyEpoch)
		base.ModeEpoch = max(base.ModeEpoch, f.ModeEpoch)
		committed.Floors[k] = base
	}
	for k, x := range failed.Restrictions {
		if x.DenyRev > committed.Restrictions[k].DenyRev {
			loadInto(&committed.Restrictions, k, &x)
		}
	}
	for k, r := range failed.Records {
		if old, ok := committed.Records[k]; ok && (r.Stopped || r.Expired) {
			old.Stopped = old.Stopped || r.Stopped
			old.Expired = old.Expired || r.Expired
			old.StopReason = r.StopReason
			committed.Records[k] = old
		}
	}
	for id, p := range failed.Protected {
		if _, ok := committed.Protected[id]; !ok {
			loadInto(&committed.Protected, id, &p)
		}
	}
	for id, v := range failed.CapCeilings {
		if x, ok := committed.CapCeilings[id]; !ok || v < x {
			loadInto(&committed.CapCeilings, id, &v)
		}
	}
	m.data = committed
	m.changed = changes{}
}

func (m *Manager) pendingStep(scope wire.Scope, step wire.Step) bool {
	v := m.data.Steps.Results[step.CommandID]
	return v.Result == "PENDING" && v.Step == step && v.Scope == scope &&
		m.data.History.Current.Check(scope, step, m.Clock()) == wire.Executable
}
