package cutover

import (
	"github.com/Toto0912/Flux-chain/shared/handoff"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"slices"
	"sort"
)

// A divergence survives a repair and a restart. It is never a way to
// approve a different installation or silently add a business rule.
type Drift map[string][]int64
type Reapproval struct {
	Decision, Previous, Review, Reference string
	At                                    int64
	Affected                              Drift
}

func (d Drift) Roles() []string {
	if len(d) == 0 {
		return nil
	}
	names := []string{"panel"}
	for _, ids := range d {
		for _, id := range ids {
			if id > 0 {
				names = append(names, participant(id))
			}
		}
	}
	sort.Strings(names)
	return slices.Compact(names)
}

func (r *Record) Suspend(d Drift) bool {
	if r.Decision == nil || r.Phase != Taking || len(d) == 0 {
		return false
	}
	if r.Held == nil {
		r.Held = Drift{}
	}
	changed := false
	for key, ids := range d {
		saved, found := r.Held[key]
		next := slices.Clone(saved)
		for _, id := range ids {
			if _, ok := r.Nodes[id]; ok && id > 0 {
				next = append(next, id)
			}
		}
		slices.Sort(next)
		next = slices.Compact(next)
		if !found || !slices.Equal(saved, next) {
			r.Held[key] = next
			changed = true
		}
	}
	return changed
}
func (r Record) Suspended(key string) bool { _, ok := r.Held[key]; return ok }

func (r *Record) Reapprove(review, reference string, at int64) error {
	if r.Phase != Taking || r.Decision == nil || len(r.Held) == 0 || at < r.Decided || !handoff.Digest(review) || !wire.ValidBatch(reference) {
		return ErrScope
	}
	item := Reapproval{r.Decision.ID(), "", review, reference, at, r.Held}
	if n := len(r.Rechecks); n > 0 {
		item.Previous = Fingerprint(r.Rechecks[n-1])
	}
	r.Rechecks = append(r.Rechecks, item)
	r.Held = nil
	return nil
}

// A changed scope needs new host observations. A different session alone
// needs no such observation. The SQL primary key already includes the
// decision digest, so old signed receipts can remain available for audit.
func (r Record) Rounds() map[string]handoff.Round {
	if len(r.Rechecks) == 0 {
		return nil
	}
	rounds := map[string]handoff.Round{}
	for i, x := range r.Rechecks {
		v := handoff.Round{Number: i + 1, Scope: Fingerprint(x), Since: x.At}
		for _, p := range x.Affected.Roles() {
			rounds[p] = v
		}
	}
	return rounds
}
func (r Record) expected(p string) handoff.Round {
	if r.Decision == nil {
		return handoff.Round{}
	}
	if x, ok := r.Rounds()[p]; ok {
		return x
	}
	return handoff.Round{Scope: r.Decision.ID(), Since: r.Decided}
}
func (r Record) superseded(p, digest string) bool {
	if r.Decision == nil {
		return false
	}
	if digest == r.Decision.ID() {
		return true
	}
	for _, x := range r.Rechecks {
		if digest == Fingerprint(x) && slices.Contains(x.Affected.Roles(), p) {
			return true
		}
	}
	return false
}
