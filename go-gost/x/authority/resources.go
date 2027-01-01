package authority

import (
	"context"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"slices"
	"time"
)

// Prepared is owned by the node journal. Hold and Retired refer to one
// physical generation, not the owner as a whole. A drain is irreversible.
type Prepared struct {
	Published  *wire.ResourceCommand `json:",omitempty"`
	Staged     *wire.ResourceCommand `json:",omitempty"`
	Command    wire.ResourceCommand
	Reference  *wire.LimitReference
	Updating   *wire.LimitReference
	Hold       string
	DrainUntil int64
	Retired    bool
}
type Executor interface {
	Check(wire.ResourceCommand) error
	Execute(wire.ResourceCommand, Prepared) (wire.ResourceProof, error)
}

func (m *Manager) Prepared(s wire.Scope) (Prepared, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.data.Bundles[s.Key()]
	if ok && p.Reference != nil && p.Command.Bundle != nil {
		b := *p.Command.Bundle
		b.Services = slices.Clone(b.Services)
		for i := range b.Services {
			b.Services[i].Limiter = p.Reference.Name
		}
		p.Command.Bundle = &b
	}
	return p, ok && p.Command.Bundle != nil && p.Command.Scope.ConfigDigest == s.ConfigDigest && p.Command.Scope.Owner == s.Owner
}

// Must be called with m.mu held. The generic engine interface is also used
// by kernel resources whose plan is already in the coordinator journal.
func (m *Manager) canStart(a wire.Authority) bool {
	if _, blocked := m.failedStops.Load(a.Scope.Key()); blocked {
		return false
	}
	p, ok := m.data.Bundles[a.Scope.Key()]
	if !ok {
		return true
	}
	s := p.Command.Scope
	return p.Updating == nil && p.Hold == "" && !p.Retired && s.Object == a.Scope.Object && s.ConfigDigest == a.Scope.ConfigDigest && s.PolicyEpoch <= a.Scope.PolicyEpoch && (s.Owner.OwnerKind != "chain" || s.PathRev == a.Scope.PathRev && s.MemberDigest == a.Scope.MemberDigest) &&
		slices.Equal(a.Meters, p.Command.Meters) && (p.DrainUntil == 0 || a.Permit.DrainUntil > 0 && a.Permit.DrainUntil <= p.DrainUntil)
}
func (m *Manager) execute(sid string, x wire.ResourceCommand) (wire.Applied, error) {
	r := wire.Applied{Scope: x.Scope, Step: x.Step, Result: "PENDING"}
	action, key := x.Step.Action, x.Scope.Key()
	adapter, ok := m.Adapter.(Executor)
	if !ok || !x.Valid() {
		return r, wire.ErrInvalid
	}
	if action != "inspect" {
		leave, result, err := m.enter(sid, r)
		if leave == nil {
			return result, err
		}
		defer leave()
	}
	release := m.lock(x.Scope)
	defer release()
	gate := "restrict"
	switch action {
	case "prepare", "release", wire.PrepareMode, wire.CommitMode, wire.ReleaseMode:
		gate = "prepare"
	case "price", "limiter":
		gate = action
	case "inspect":
		gate = "inspect"
	}
	m.mu.Lock()
	owner := x.Scope.Owner.Key()
	allowed := func() bool {
		return !m.disk.failed && !m.disk.run.Sealed && sid != "" && m.sid == sid && m.data.Site == x.Scope.Object.Site && m.gate.Allows(owner, gate, wire.Features()) &&
			(gate == "restrict" || gate == "inspect" || x.Mode != nil || !m.data.Modes[owner].Frozen && x.Scope.PolicyEpoch >= m.data.Floors[owner].PolicyEpoch)
	}
	if !allowed() {
		m.mu.Unlock()
		return r, wire.ErrRestricted
	}
	if m.data.Bundles == nil {
		m.data.Bundles = map[string]Prepared{}
	}
	current, ok := m.data.Bundles[key]
	var saved wire.Applied
	var known bool
	var e error
	// A path inspection can name the active operation while carrying no
	// mutation sequence. It must observe live state and never replay a step.
	if action != "inspect" {
		saved, known, e = m.data.Steps.Find(x.Scope, x.Step)
		if e != nil {
			m.mu.Unlock()
			return r, e
		}
	} else if !x.Step.Bound() {
		m.mu.Unlock()
		return r, wire.ErrInvalid
	}
	if ok && current.Retired && current.Command.Step.Action == "cancel" && action != "cancel" {
		m.mu.Unlock()
		return r, wire.ErrRestricted
	}
	if known && saved.Result != "PENDING" {
		m.mu.Unlock()
		return saved, nil
	}
	if x.Mode != nil {
		defer m.mu.Unlock()
		return m.changeMode(x)
	}
	if action == "cancel" {
		// A lost prepare reply does not tell the panel whether we received
		// the request. Record the cancellation even if it arrived first.
		// The same lock and one durable write fence delayed preparation.
		defer m.mu.Unlock()
		if _, active := m.data.Records[key]; active || ok && (current.Retired || current.Command.Scope != x.Scope || current.Command.Step.OpID != x.Step.OpID || current.Hold != "" || current.DrainUntil != 0) {
			return r, wire.ErrRestricted
		}
		r.Proof = wire.Fingerprint("operation", []any{x.Step, r.Details})
		r.Result = "DONE"
		r.AppliedRev = x.Step.TargetRev
		if e = m.remember(r); e != nil {
			return r, e
		}
		m.data.Bundles[key] = Prepared{Command: x, Retired: true}
		m.resource(key)
		return r, m.persist()
	}
	if action == "prepare" && x.Route != nil {
		live, exists := m.data.Records[key]
		if !ok || !exists || current.Command.Bundle == nil || current.Retired || current.Hold != "" || current.DrainUntil > 0 || !slices.Equal(current.Command.Meters, x.Meters) || x.Scope.PathRev <= live.Authority.Scope.PathRev {
			m.mu.Unlock()
			return r, wire.ErrConflict
		}
		if x.Route.Restore {
			// Restore only the last committed physical configuration and
			// bindings. A timed-out candidate is never its own fallback.
			prior := current.Command
			if current.Published != nil {
				prior = *current.Published
			}
			if prior.Scope.ConfigDigest != x.Scope.ConfigDigest || prior.Scope.Object != x.Scope.Object || prior.Scope.MemberDigest != x.Route.From.MemberDigest || prior.Scope.PathRev != x.Route.From.PathRev || x.Scope.PolicyEpoch < live.Authority.Scope.PolicyEpoch || !slices.Equal(prior.Meters, x.Meters) {
				m.mu.Unlock()
				return r, wire.ErrConflict
			}
		} else if live.Authority.Scope != x.Route.From || !live.Eligible(m.Clock(), m.data.Floors[owner], false) || !live.Authority.Permit.Committed || current.Command.Bundle.Digest() != x.Route.From.ConfigDigest {
			m.mu.Unlock()
			return r, wire.ErrConflict
		}
		m.mu.Unlock()
		check, ok := adapter.(interface {
			CheckRoute(wire.ResourceCommand, wire.Authority) error
		})
		if !ok {
			return r, wire.ErrRestricted
		}
		if err := check.CheckRoute(x, live.Authority); err != nil {
			return r, err
		}
		m.mu.Lock()
		if !allowed() || m.data.Records[key].Authority.Step != live.Authority.Step || !x.Route.Restore && !m.data.Records[key].Eligible(m.Clock(), m.data.Floors[owner], false) {
			m.mu.Unlock()
			return r, wire.ErrRestricted
		}
		current.Staged = &x
	} else if action == "prepare" {
		if ok && (current.Retired || current.Command.Step != x.Step) {
			m.mu.Unlock()
			return r, wire.ErrConflict
		}
		m.mu.Unlock()
		if e = adapter.Check(x); e != nil {
			return r, e
		}
		if bind, ok := adapter.(interface {
			CheckPorts(wire.ResourceCommand) error
		}); ok {
			if err := bind.CheckPorts(x); err != nil {
				cause, _ := err.(*wire.ListenFailure)
				if err != wire.ErrListen && !cause.Valid() {
					return r, err
				}
				m.mu.Lock()
				defer m.mu.Unlock()
				if !allowed() {
					return r, wire.ErrRestricted
				}
				r.Result = "REJECTED"
				r.Reason = "listen"
				r.Listen = cause
				r.Proof = r.ListenProof()
				if err = m.remember(r); err == nil {
					err = m.persist()
				}
				return r, err
			}
		}
		m.mu.Lock()
		if !allowed() {
			m.mu.Unlock()
			return r, wire.ErrRestricted
		}
		current.Command = x
	} else if !ok || current.Retired && action != "inspect" || current.Command.Scope.ConfigDigest != x.Scope.ConfigDigest {
		m.mu.Unlock()
		return r, wire.ErrConflict
	}
	live, found := m.data.Records[key]
	if found && x.Scope.PolicyEpoch < live.Authority.Scope.PolicyEpoch && action != "inspect" {
		m.mu.Unlock()
		return r, wire.ErrRestricted
	}
	if action == "retire" && found && m.Guard != nil && m.Guard.Book != nil {
		for _, mtr := range current.Command.Meters {
			if _, ok := m.Guard.Book.State(mtr.Stream); !ok {
				m.mu.Unlock()
				return r, wire.ErrReconcile
			}
		}
	}
	if action == "inspect" {
		m.mu.Unlock()
		if x.Step.StepID == wire.ReadPath {
			return m.readPath(sid, x, r)
		}
		info, e := adapter.Execute(x, current)
		r.Details = &info
		r.Result = "OBSERVED"
		r.Proof = wire.Fingerprint("inspect", []any{x.Step, info})
		return r, e
	}
	switch action {
	case "limiter":
		if current.Hold != "" || current.Reference != nil && x.Reference.Revision <= current.Reference.Revision || current.Updating != nil && x.Reference.Revision < current.Updating.Revision {
			m.mu.Unlock()
			return r, wire.ErrRestricted
		}
		current.Updating = x.Reference
	case "release":
		if current.Hold != x.HoldID {
			m.mu.Unlock()
			return r, wire.ErrConflict
		}
		// Clearing a hold permits future starts. Defer it to the final
		// transaction so a crash leaves both the intent and its prerequisite.
	case "hold", "retire":
		if action == "hold" {
			if current.Hold != "" && current.Hold != x.HoldID {
				m.mu.Unlock()
				return r, wire.ErrConflict
			}
			current.Hold = x.HoldID
		} else {
			current.Hold = "retiring"
		}
		if found {
			live.Stopped = true
			m.data.Records[key] = live
			m.resource(key)
		}
	case "drain":
		if !found || current.Hold != "" || !live.Eligible(m.Clock(), m.data.Floors[owner], false) || current.DrainUntil > 0 && current.DrainUntil != x.Until {
			m.mu.Unlock()
			return r, wire.ErrRestricted
		}
		current.DrainUntil = x.Until
		live.Until = min(live.Until, x.Until)
		m.data.Records[key] = live
		m.resource(key)
	}
	m.data.Bundles[key] = current
	m.resource(key)
	if e = m.begin(r, Attempt{Command: &x, Until: x.Until}); e == nil {
		e = m.persist()
	}
	m.mu.Unlock()
	if e != nil {
		return r, e
	}
	if action == "drain" {
		m.arm(live)
	}
	if action != "prepare" && action != "release" {
		info, err := adapter.Execute(x, current)
		if err != nil {
			return r, err
		}
		r.Details = &info
		if action == "retire" && x.Scope.Object.Engine == "gost" && len(current.Command.Meters) > 0 {
			if m.Guard == nil || m.Guard.Book == nil {
				return r, wire.ErrReconcile
			}
			// Permit a normal delivery round trip. A slower confirmation
			// leaves this exact operation pending for a later retry.
			ctx, stop := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer stop()
			for _, v := range current.Command.Meters {
				if slices.ContainsFunc(info.Released, func(g wire.PhysicalRelease) bool { return g.Stream == v.Stream && g.BindingID == v.BindingID }) {
					continue
				}
				if err = m.Guard.Book.AwaitFinal(ctx, v); err != nil {
					return r, wire.ErrReconcile
				}
			}
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	p := m.data.Pending[x.Step.CommandID]
	if !allowed() || !m.pendingStep(x.Scope, x.Step) || p.Command == nil || p.Command.Step != x.Step || p.Command.Scope != x.Scope {
		return r, wire.ErrReconcile
	}
	if action == "release" {
		current.Hold = ""
		m.data.Bundles[key] = current
		m.resource(key)
	}
	if action == "limiter" {
		current.Updating = nil
		current.Reference = x.Reference
		m.data.Bundles[key] = current
		m.resource(key)
	}
	if action == "retire" {
		m.disarm(key)
		current.Retired = true
		m.data.Bundles[key] = current
		m.resource(key)
	}
	r.Proof = wire.Fingerprint("operation", []any{x.Step, r.Details})
	r.Result = "DONE"
	r.AppliedRev = x.Step.TargetRev
	if e = m.remember(r); e == nil {
		e = m.persist()
	}
	return r, e
}

// The per-resource lock is held by execute. Do not hold m.mu while
// inspecting the service registry or reading the kernel.
func (m *Manager) readPath(sid string, x wire.ResourceCommand, r wire.Applied) (wire.Applied, error) {
	s := x.Scope
	obs, ok := m.Adapter.(Observer)
	if !ok || s.Owner.OwnerKind != "chain" {
		return r, wire.ErrInvalid
	}
	v, ok := m.Live(s, false)
	if !ok || v.Authority.Permit.Mode != wire.Candidate || v.Authority.Step.OpID != x.Step.OpID {
		return r, wire.ErrReconcile
	}
	if active, _ := obs.Inspect(v.Authority); !active {
		return r, wire.ErrReconcile
	}
	now, ok := m.Live(s, false)
	if !ok || now.Authority.Step != v.Authority.Step || !m.Allows(sid, s.Owner.Key(), "inspect") {
		return r, wire.ErrReconcile
	}
	info := wire.ResourceProof{Verified: &v.Authority.Step}
	r.Details = &info
	r.AppliedRev = v.Authority.Permit.AuthorityRev
	r.AppliedUntil = v.Until
	r.Result = "OBSERVED"
	r.Proof = wire.Fingerprint("inspect", []any{x.Step, info})
	return r, nil
}
