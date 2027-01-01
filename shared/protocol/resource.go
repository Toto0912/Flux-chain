package protocol

import (
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
	"slices"
)

// A bundle describes a single physical listener or a co-owned TCP/UDP
// pair with one publication decision. Preparing it never starts a listener.
type Bundle struct {
	Kernel   *KernelPair          `json:"kernel,omitempty"`
	Services []gost.ServiceConfig `json:"services"`
	Chains   []gost.ChainConfig   `json:"chains,omitempty"`
	Authers  []gost.AutherConfig  `json:"authers,omitempty"`
}

func (b Bundle) Digest() string {
	// Speed references are signed separately from the physical identity.
	b.Services = slices.Clone(b.Services)
	for i := range b.Services {
		b.Services[i].Limiter = ""
	}
	return Fingerprint("bundle-v1", b)
}
func (b Bundle) Names() []string {
	names := make([]string, 0, len(b.Services))
	for _, s := range b.Services {
		names = append(names, s.Name)
	}
	return names
}

type LimitReference struct {
	Name     string   `json:"name"`
	Revision int64    `json:"revision"`
	Limits   []string `json:"limits"`
}

// Origin is the panel's registration for an approved trial. A prepared
// listener that never received activation can still close at this exact
// position. It must never replace a missing counter of a running service.
type MeterOrigin struct {
	Price Price  `json:"price"`
	User  Period `json:"user"`
	Grant Period `json:"grant"`
	At    int64  `json:"at"`
}

// Repoint binds a new path to the exact installed predecessor without
// creating another listener, lease token or counter. Only the kernel entry
// can change its next hop. GOST carries the new services in the bundle.
type Repoint struct {
	Restore bool              `json:"restore,omitempty"`
	From    Scope             `json:"from"`
	Next    *nft.EndpointAddr `json:"next,omitempty"`
	Prior   *KernelPair       `json:"prior,omitempty"`
}
type ResourceCommand struct {
	YieldPort bool            `json:"yieldPort,omitempty"`
	Route     *Repoint        `json:"route,omitempty"`
	Mode      *ModeChange     `json:"mode,omitempty"`
	Origin    *MeterOrigin    `json:"origin,omitempty"`
	Reference *LimitReference `json:"reference,omitempty"`
	Gaps      []MeterGap      `json:"gaps,omitempty"`
	Scope     Scope           `json:"scope"`
	Step      Step            `json:"step"`
	Bundle    *Bundle         `json:"bundle,omitempty"`
	Meters    []Meter         `json:"meters,omitempty"`
	Until     int64           `json:"until,omitempty"`
	Prices    []PriceChange   `json:"prices,omitempty"`
	HoldID    string          `json:"holdId,omitempty"`
}

// ReadReset is a read-only inspection triggered by an operator's clear.
// It neither issues an allowance nor mutates the sampling interval.
const ReadReset = "clear-position"

// ReadPath verifies an applied candidate on the current session. Unlike
// replaying the activation, this always inspects the installed resources.
const ReadPath = "active-path"

type ClearPoint struct {
	UncertaintyMS int64     `json:"uncertaintyMs,omitempty"`
	Stream        StreamKey `json:"stream"`
	BindingID     string    `json:"bindingId"`
	At            int64     `json:"at"`
	User          Period    `json:"user"`
	Grant         Period    `json:"grant"`
	Raw           Position  `json:"raw"`
}

// Overlaps accepts a fresh read whose measurement interval intersects
// the operation's observation window, including both endpoints.
func (c ClearPoint) Overlaps(from, to int64) bool {
	return from > 0 && to >= from && c.At > 0 && c.UncertaintyMS >= 0 && c.UncertaintyMS < c.At && from-c.At <= c.UncertaintyMS && c.At-to <= c.UncertaintyMS
}

type ResourceProof struct {
	Verified  *Step             `json:"verified,omitempty"`
	Mode      *ModeReceipt      `json:"mode,omitempty"`
	Kernel    *KernelRead       `json:"kernel,omitempty"`
	Positions []ClearPoint      `json:"positions,omitempty"`
	Reference *LimitReference   `json:"reference,omitempty"`
	Released  []PhysicalRelease `json:"released,omitempty"`
	Prices    []PricePoint      `json:"prices,omitempty"`
	Drains    []DrainPoint      `json:"drains,omitempty"`
	Active    int64             `json:"active,omitempty"`
}

func IntentID(op string, s Scope) string {
	return Fingerprint("authority-intent", []any{op, s.Owner, s.MemberDigest, s.PathRev})
}
func (r ResourceCommand) Payload() any { r.Step = Step{}; return r }
func (r *ResourceCommand) Sign(op, action, name string) {
	r.Step = NewStep(op, IntentID(op, r.Scope), name, action, r.Scope, r.Scope.Object.Generation, r.Payload())
}
func (r ResourceCommand) Valid() bool {
	s := r.Scope
	if !s.Valid() || !r.Step.Matches(s, r.Payload()) || r.Step.TargetRev != s.Object.Generation || r.Step.IntentDigest != IntentID(r.Step.OpID, s) {
		return false
	}
	if r.YieldPort && (r.Step.Action != "hold" || s.Object.Engine != "nftables") {
		return false
	}
	if x := r.Route; x != nil {
		if r.Step.Action != "prepare" || s.Owner.OwnerKind != "chain" || s.Object.Role == "probe" || !x.From.Valid() || x.From.Owner != s.Owner || x.From.Object != s.Object || s.PolicyEpoch != x.From.PolicyEpoch || s.PathRev <= x.From.PathRev || s.MemberDigest == x.From.MemberDigest || r.Bundle == nil {
			return false
		}
		if s.Object.Engine == "nftables" {
			if x.Prior == nil || !x.Prior.Matches(x.From) || r.Bundle.Kernel == nil || x.Prior.Items != r.Bundle.Kernel.Items {
				return false
			}
			if x.Next != nil {
				if s.Object.Role != "entry" || x.Next.IP == "" || x.Next.Port <= 0 || x.Next.Port > 65535 {
					return false
				}
			} else if *x.Prior != *r.Bundle.Kernel {
				return false
			}
		} else if x.Next != nil || x.Prior != nil || s.Object.Role == "relay" && x.From.ConfigDigest != s.ConfigDigest {
			return false
		}
	}
	if r.Mode != nil {
		return r.Mode.Valid(s, r.Step.Action) && r.Reference == nil && r.Origin == nil && r.Bundle == nil && r.Until == 0 && r.HoldID == "" && len(r.Meters)+len(r.Prices)+len(r.Gaps) == 0
	}
	if v := r.Origin; v != nil && (r.Step.Action != "retire" || v.At <= 0 || !v.User.Valid() || !v.Price.Valid() || v.Grant.SubjectID != 0 && !v.Grant.Valid()) {
		return false
	}
	for i, g := range r.Gaps {
		if r.Step.Action != "retire" || g.Stream.Site != s.Object.Site || g.BindingID == "" || g.LastAt <= 0 || !g.Permanent || g.Reason == "" {
			return false
		}
		for _, other := range r.Gaps[:i] {
			if other.Stream == g.Stream {
				return false
			}
		}
	}
	if r.Reference != nil {
		l := r.Reference
		return r.Step.Action == "limiter" && r.Bundle == nil && len(r.Meters) == 0 && s.Owner.OwnerKind == "forward" && s.Object.Engine == "gost" && s.Object.Role == "entry" && l.Revision > 0 && (l.Name == "" && len(l.Limits) == 0 || l.Name != "" && len(l.Limits) == 1)
	}
	if r.Step.Action == "prepare" {
		if r.Bundle != nil && r.Bundle.Kernel != nil {
			return len(r.Bundle.Services)+len(r.Bundle.Chains)+len(r.Bundle.Authers) == 0 && r.Bundle.Kernel.valid(s, r.Meters)
		}
		if r.Bundle == nil || s.Object.Engine != "gost" || r.Bundle.Digest() != s.ConfigDigest || len(r.Bundle.Services) == 0 {
			return false
		}
		if s.Object.Role == "probe" {
			if s.Owner.OwnerKind != "chain" || len(r.Meters)+len(r.Bundle.Chains)+len(r.Bundle.Authers) != 0 || len(r.Bundle.Services) != 1 {
				return false
			}
			probe := r.Bundle.Services[0]
			if probe.Handler == nil || probe.Handler.Type != "fluxchain-stun" || probe.Listener == nil || probe.Listener.Type != "udp" || probe.Forwarder != nil {
				return false
			}
		}
		names := r.Bundle.Names()
		for i, n := range names {
			if n == "" || slices.Contains(names[:i], n) {
				return false
			}
		}
		for i, m := range r.Meters {
			if !m.Valid() || m.Stream.Site != s.Object.Site || m.Generation != s.Object.Generation || m.Owner != s.Owner || m.Engine != "gost" || !slices.Contains(names, m.ServiceName) {
				return false
			}
			for _, old := range r.Meters[:i] {
				if old.Stream == m.Stream || old.ServiceName == m.ServiceName {
					return false
				}
			}
		}
		return s.Object.Role != "entry" || len(r.Meters) == len(names)
	}
	if r.Bundle != nil || len(r.Meters) > 0 {
		return false
	}
	switch r.Step.Action {
	case "drain":
		return r.Until > 0
	case "hold", "release":
		return r.HoldID != ""
	case "retire", "inspect", "cancel":
		return true
	case "price":
		for _, c := range r.Prices {
			if !c.Valid() || c.Stream.Site != s.Object.Site {
				return false
			}
		}
		return len(r.Prices) > 0
	}
	return false
}
