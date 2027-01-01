package decision

import wire "github.com/Toto0912/Flux-chain/shared/protocol"

// Successes indexes only verified, supersedable permits for one physical
// generation. It never participates in admission, recovery or pricing.
type Successes struct {
	First    string
	Previous string `json:",omitempty"`
	Latest   string
	Revision int64
}

// Record requires the complete grant and receipt. An intervening candidate,
// price, policy or path change neither qualifies nor resets the first proof.
// The current physical record's revision is the rejection floor.
func (s *Successes) Record(a wire.Authority, r wire.Applied, keepPrevious bool) (discard string) {
	p, st := a.Permit, a.Step
	if !p.Committed || (p.Mode != wire.Autonomous && p.Mode != wire.Online) || p.DrainUntil != 0 ||
		st.Action != p.Mode || !st.Matches(a.Scope, a.Payload()) || p.AuthorityRev != st.TargetRev ||
		r.Step != st || r.Scope != a.Scope || r.Result != "APPLIED" || r.Proof == "" || r.AppliedRev != st.TargetRev ||
		r.AppliedUntil <= 0 || st.TargetRev <= s.Revision {
		return ""
	}
	if s.First == "" {
		s.First = st.CommandID
	}
	discard = s.Latest
	if keepPrevious {
		discard, s.Previous = s.Previous, s.Latest
	}
	s.Latest, s.Revision = st.CommandID, st.TargetRev
	if discard == s.First || discard == st.CommandID {
		return ""
	}
	return discard
}
