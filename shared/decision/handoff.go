package decision

import (
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"slices"
)

// HandoffFacts are acquired from the two actual listeners, live references,
// the effective grants and the selected resource generations. Merely editing
// a port does not imply that the old engine can isolate its existing flows.
type HandoffFacts struct {
	Before, After                                                                          Versions
	Rule, Revision, PolicyEpoch, FromTunnel, ToTunnel, FromGrant, ToGrant                  int64
	FromRatio, ToRatio, Evidence                                                           string
	Affected                                                                               []int64
	Permitted, Live, CanRejectNew, CanTerminate, IndependentCounters, IndependentListeners bool
}

type Handoff struct {
	Choice      string   `json:"choice"`
	Revision    int64    `json:"revision"`
	PolicyEpoch int64    `json:"policyEpoch"`
	Rules       []int64  `json:"rules"`
	FromTunnel  int64    `json:"fromTunnel"`
	ToTunnel    int64    `json:"toTunnel"`
	FromGrant   int64    `json:"fromGrant"`
	ToGrant     int64    `json:"toGrant"`
	FromRatio   string   `json:"fromRatio"`
	ToRatio     string   `json:"toRatio"`
	Steps       []string `json:"steps"`
	Stamp       string   `json:"stamp"`
}

func Review(v HandoffFacts) (Handoff, error) {
	if !v.Permitted {
		return Handoff{}, wire.ErrRestricted
	}
	if v.Rule <= 0 || v.FromTunnel <= 0 || v.ToTunnel <= 0 || v.FromTunnel == v.ToTunnel || v.After.Binding == "" || v.Before.Binding == "" || v.After.Binding == v.Before.Binding {
		return Handoff{}, wire.ErrInvalid
	}
	ids := append(slices.Clone(v.Affected), v.Rule)
	slices.Sort(ids)
	v.Affected = slices.Compact(ids)
	if ids[0] <= 0 {
		return Handoff{}, wire.ErrInvalid
	}
	c := Change{Before: v.Before, After: v.After, Resource: v.Before.Binding, Permitted: true, Running: v.Live,
		Independent: v.IndependentCounters && v.IndependentListeners, CanDrain: v.CanRejectNew && v.CanTerminate && v.Evidence != ""}
	actions := Diff([]Change{c})
	h := Handoff{Choice: "stop", Revision: v.Revision, PolicyEpoch: v.PolicyEpoch, Rules: v.Affected,
		FromTunnel: v.FromTunnel, ToTunnel: v.ToTunnel, FromGrant: v.FromGrant, ToGrant: v.ToGrant,
		FromRatio: v.FromRatio, ToRatio: v.ToRatio}
	if !v.Live {
		h.Choice = "inactive"
		h.Steps = []string{"verifyStopped", "seal", "rebind", "verifyStart"}
	} else if actions[0].Kind == "drain" {
		h.Choice = "drain"
		h.Steps = []string{"prepare", "drain", "verifyDrain", "rebind", "verifyStart", "admit", "sealAfterDrain"}
	} else {
		h.Steps = []string{"freeze", "verifyStopped", "seal", "rebind", "verifyStart", "unfreeze", "admit"}
	}
	h.Stamp = wire.Fingerprint("handoff-v1", v)
	return h, nil
}

// Check at save and immediately before application. The digest is only
// evidence of the reviewed impact. It cannot confer authority.
func Recheck(v HandoffFacts, stamp string) (Handoff, error) {
	p, e := Review(v)
	if e == nil && p.Stamp != stamp {
		return p, wire.ErrConflict
	}
	return p, e
}
