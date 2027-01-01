// Package decision compares desired state with local observations. It does
// not read the clock, write files, send commands or own a retry loop.
package decision

import (
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"slices"
	"sort"
)

type Change struct {
	Resource      string
	References    []string
	Before, After Versions
	// Missing must be conclusive, e.g. from a complete listing.
	Missing, Unknown, Permitted, Running, WasDenied bool
	Independent, CanDrain                           bool
}
type Versions struct {
	Config, Binding, Path, Endpoint, Engine string
	LimiterID                               string
	Definition, Reference, Pricing          int64
}
type Action struct {
	Kind       string
	Resource   string
	References []string
	Reason     string
}

func Diff(changes []Change) []Action {
	var out []Action
	seen := map[[2]string]int{}
	add := func(key, kind, reason string, refs []string) {
		k := [2]string{key, kind}
		if i, ok := seen[k]; ok {
			out[i].References = append(out[i].References, refs...)
			return
		}
		seen[k] = len(out)
		out = append(out, Action{kind, key, slices.Clone(refs), reason})
	}
	for _, c := range changes {
		a, b := c.Before, c.After
		emit := func(kind, reason string) { add(c.Resource, kind, reason, c.References) }
		if !c.Permitted {
			if c.Running || c.Unknown || !c.WasDenied {
				emit("stop", "restricted")
			}
			continue
		}
		if c.Unknown {
			emit("inspect", "evidence")
			continue
		}
		if b.LimiterID != "" && (b.LimiterID != a.LimiterID || b.Definition != a.Definition) {
			add(b.LimiterID, "updateLimiter", "definition", c.References)
		}
		if c.Missing {
			emit("repair", "confirmed missing")
			continue
		}
		transfer := a.Binding != b.Binding || a.Engine != b.Engine || a.Endpoint != b.Endpoint
		if transfer {
			if c.Independent && c.CanDrain {
				emit("drain", "isolated handoff")
			} else {
				emit("stop", "exclusive handoff")
			}
			emit("seal", "transfer")
			emit("rebind", "ownership or meter")
		} else if a.Pricing != b.Pricing {
			emit("price", "tariff")
		}
		if transfer || a.Config != b.Config || a.Path != b.Path {
			emit("publish", "deployment")
		}
		if b.LimiterID != a.LimiterID || a.Reference != b.Reference {
			emit("bindLimiter", "reference")
		}
		if !c.Running && !transfer {
			emit("resume", "eligible")
		}
	}
	for i := range out {
		refs := out[i].References
		sort.Strings(refs)
		out[i].References = slices.Compact(refs)
	}
	rank := []string{"stop", "inspect", "updateLimiter", "drain", "seal", "price", "rebind", "bindLimiter", "publish", "repair", "resume"}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Kind == out[j].Kind {
			return out[i].Resource < out[j].Resource
		}
		return slices.Index(rank, out[i].Kind) < slices.Index(rank, out[j].Kind)
	})
	return out
}

// Match each dependency by the actual path, role, target, generation, instance
// and effective policy. A stale or queued receipt cannot extend an upstream.
func Downstream(required []wire.Scope, receipts map[string]wire.Applied, mode string, now int64) (int64, []string) {
	var until int64
	var missing []string
	for _, s := range required {
		r, ok := receipts[s.Key()]
		if !ok || !s.Valid() || r.Scope != s || r.AppliedRev <= 0 || r.AppliedUntil <= now || r.Result != "APPLIED" || r.Proof == "" || r.Step.Action != mode {
			missing = append(missing, s.Key())
			continue
		}
		until = wire.Earliest(until, r.AppliedUntil)
	}
	if len(missing) > 0 {
		return 0, missing
	}
	return until, nil
}

type Eligibility struct {
	Intent                                                          string
	UserOK, GrantOK, Published, Dependencies, Ledger, FreshApproval bool
	Expired, Exhausted, Revoked, Isolated, Deleted                  bool
}

func (e Eligibility) CanRecover() bool {
	return e.Intent == "enabled" && e.UserOK && e.GrantOK && e.Published && e.Dependencies && e.Ledger && e.FreshApproval &&
		!e.Expired && !e.Exhausted && !e.Revoked && !e.Isolated && !e.Deleted
}

type Takeover struct {
	Batch, Decision                                  string
	Targets                                          map[string]string // participant => expected instance
	Approved, Stopped, Verified, Restricted, Pending bool
}

func (t Takeover) CanFinish() bool {
	return t.Batch != "" && len(t.Targets) > 0 && t.Approved && t.Stopped && t.Verified && !t.Restricted && !t.Pending
}
func (t Takeover) CanCommit(c wire.LocalCommit) bool {
	return t.CanFinish() && t.Decision != "" && c.Batch == t.Batch && c.DecisionDigest == t.Decision && c.InstanceID != "" && t.Targets[c.Participant] == c.InstanceID && c.RunningVersion == "2.0.0"
}
func (t Takeover) CanActivate(receipts []wire.LocalCommit) bool {
	if !t.CanFinish() || t.Decision == "" {
		return false
	}
	seen := map[string]bool{}
	for _, c := range receipts {
		if !t.CanCommit(c) || !c.Committed || c.VerifiedAt <= 0 {
			return false
		}
		seen[c.Participant] = true
	}
	return len(seen) == len(t.Targets)
}
