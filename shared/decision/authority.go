package decision

import (
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"math"
	"slices"
)

type Floor struct {
	ModeEpoch, PolicyEpoch, DeniedThrough int64
}
type Record struct {
	Renewal               bool   `json:",omitempty"`
	StopReason            string `json:",omitempty"`
	Authority             wire.Authority
	Until, ProtectedUntil int64
	Expired, Stopped      bool
}

func (r Record) UntilAt(forced int64) int64 {
	return wire.Earliest(r.Until, r.ProtectedUntil, r.Authority.Permit.DrainUntil, forced)
}

func (r Record) Eligible(at int64, f Floor, restart bool) bool {
	a, p := r.Authority, r.Authority.Permit
	return at > 0 && at >= p.IssuedAt && !r.Stopped && !r.Expired && at < r.UntilAt(0) &&
		p.ModeEpoch >= f.ModeEpoch && a.Scope.PolicyEpoch >= f.PolicyEpoch && p.AuthorityRev > f.DeniedThrough &&
		(!restart || p.Mode == wire.Autonomous && p.Committed)
}

type Approval struct {
	Now                               int64
	Full, Ready, ReadBack, Reconciled bool
}

// Accept never promotes a candidate on the strength of its own timer.
// Restrictions must already have been applied; a missing revocation is
// resolved by obtaining and executing the fence first.
func Accept(previous Record, floor Floor, a wire.Authority, w wire.Wallet, opt Approval) (Record, error) {
	if err := a.Validate(w); err != nil {
		return previous, err
	}
	p := a.Permit
	until, err := p.Deadline(a.Scope, w)
	if err != nil {
		return previous, err
	}
	old := previous.Authority
	if !opt.Ready || opt.Now < p.IssuedAt || opt.Now >= until || p.ModeEpoch < floor.ModeEpoch || a.Scope.PolicyEpoch < floor.PolicyEpoch || p.AuthorityRev <= floor.DeniedThrough {
		return previous, wire.ErrRestricted
	}
	if p.DeniedThrough > floor.DeniedThrough {
		return previous, wire.ErrReconcile
	}
	if old.Step.Valid() {
		op := old.Permit
		if old.Scope.Key() != a.Scope.Key() || op.ModeEpoch > p.ModeEpoch || op.AuthorityRev > p.AuthorityRev || old.Scope.PolicyEpoch > a.Scope.PolicyEpoch {
			return previous, wire.ErrRestricted
		}
		if p.AuthorityRev == op.AuthorityRev {
			if old.Step != a.Step {
				return previous, wire.ErrConflict
			}
			if !previous.Eligible(opt.Now, floor, false) {
				return previous, wire.ErrRestricted
			}
			return previous, nil
		}
		if p.AuthorityRev != op.AuthorityRev+1 && !opt.Full {
			return previous, wire.ErrReconcile
		}
		if p.Mode == wire.Candidate && old.Step.OpID == a.Step.OpID {
			return previous, wire.ErrConflict
		}
		if p.Committed && (old.Scope.Object != a.Scope.Object || old.Scope.ConfigDigest != a.Scope.ConfigDigest || old.Scope.PathRev != a.Scope.PathRev || old.Scope.MemberDigest != a.Scope.MemberDigest || !slices.Equal(old.Meters, a.Meters)) {
			return previous, wire.ErrReconcile
		}
	} else if !opt.Full {
		return previous, wire.ErrReconcile
	}
	if floor.DeniedThrough != 0 && p.ReapproveAfter < floor.DeniedThrough {
		return previous, wire.ErrRestricted
	}
	if p.Committed && (!opt.ReadBack || !opt.Reconciled) {
		return previous, wire.ErrReconcile
	}
	if previous.ProtectedUntil != 0 && !opt.Reconciled {
		until = min(until, previous.ProtectedUntil)
	}
	if until <= opt.Now {
		return previous, wire.ErrRestricted
	}
	return Record{Authority: a, Until: until}, nil
}

// Roll a short kernel lease only inside a valid absolute authority interval.
// Use the conservative calibrated clock, never grant a fraction of a second.
func KernelUntil(now, deadline, overhead int64) int64 {
	if now <= 0 || overhead < 0 || deadline <= now || now > math.MaxInt64-120000 {
		return 0
	}
	left := min(int64(120000), deadline-now) - overhead
	if left < 1000 {
		return 0
	}
	return now + left/1000*1000
}

// SameGrant compares the physical and accounting identity of a committed grant.
func SameGrant(p, a wire.Authority) bool {
	return p.Scope == a.Scope && a.Permit.Committed && p.Permit.ModeEpoch == a.Permit.ModeEpoch && p.Permit.UserID == a.Permit.UserID &&
		p.Permit.GrantID == a.Permit.GrantID && p.Permit.DrainUntil == a.Permit.DrainUntil && p.Price == a.Price &&
		p.LimiterRev == a.LimiterRev && slices.Equal(p.Meters, a.Meters)
}

// Renewal only spans identical, committed operations. An activation, a
// changed policy, a handoff or a drain starts a separate evidence chain.
func Renewal(prev, next wire.Authority) bool {
	p, n := prev.Permit, next.Permit
	return p.Committed && (p.Mode == wire.Autonomous || p.Mode == wire.Online) &&
		n.Mode == p.Mode && prev.Step.Action == p.Mode && next.Step.Action == n.Mode &&
		p.AuthorityRev < n.AuthorityRev && p.DrainUntil == 0 &&
		prev.Step.OpID == next.Step.OpID && prev.Step.IntentDigest == next.Step.IntentDigest &&
		p.PolicyRev == n.PolicyRev && p.DeniedThrough == n.DeniedThrough && p.ReapproveAfter == n.ReapproveAfter &&
		p.PlannedResetAt == n.PlannedResetAt && SameGrant(prev, next)
}

// AppliedSteps is a persisted operation index. A new transport request never
// allocates a new meter or another activation interval.
type AppliedSteps struct {
	Roots   map[string]wire.Root `json:",omitempty"`
	Intents map[string]string
	Results map[string]wire.Applied
}

func (s *AppliedSteps) Find(scope wire.Scope, step wire.Step) (wire.Applied, bool, error) {
	if !scope.Valid() || !step.Valid() {
		return wire.Applied{}, false, wire.ErrInvalid
	}
	if old, ok := s.Intents[step.OpID]; ok && old != step.IntentDigest {
		return wire.Applied{}, false, wire.ErrConflict
	}
	if prev, ok := s.Roots[step.OpID]; ok && prev != step.Root {
		return wire.Applied{}, false, wire.ErrConflict
	}
	r, ok := s.Results[step.CommandID]
	if ok && (r.Scope != scope || r.Step != step) {
		return wire.Applied{}, false, wire.ErrConflict
	}
	return r, ok, nil
}
func (s *AppliedSteps) Remember(r wire.Applied) error {
	old, ok, err := s.Find(r.Scope, r.Step)
	if err != nil {
		return err
	}
	if ok && old.Result != "PENDING" && wire.Fingerprint("result", old) != wire.Fingerprint("result", r) {
		return wire.ErrConflict
	}
	if s.Intents == nil {
		s.Intents = map[string]string{}
	}
	if s.Results == nil {
		s.Results = map[string]wire.Applied{}
	}
	if r.Step.Root.Valid() {
		if s.Roots == nil {
			s.Roots = map[string]wire.Root{}
		}
		s.Roots[r.Step.OpID] = r.Step.Root
	}
	s.Intents[r.Step.OpID] = r.Step.IntentDigest
	s.Results[r.Step.CommandID] = r
	return nil
}
