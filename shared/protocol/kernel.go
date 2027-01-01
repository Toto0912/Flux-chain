package protocol

import (
	"fmt"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
	"slices"
)

// A plan is prepared by the existing nft coordinator before issuing any
// authority. The pair then names its exact, already allocated kernel objects.
// Never put the echo key or the resolver's temporary answers in the outbox.
type KernelRef struct {
	ResourceID string `json:"resourceId"`
	Token      uint16 `json:"token"`
}
type KernelPair struct {
	Items  [2]KernelRef `json:"items"`
	Digest string       `json:"digest"`
}
type KernelRead struct {
	Pair       KernelPair `json:"pair"`
	LeaseUntil int64      `json:"leaseUntil"`
	ObservedAt int64      `json:"observedAt"`
}

func (p KernelPair) Token() string { return fmt.Sprintf("%d/%d", p.Items[0].Token, p.Items[1].Token) }
func (p KernelPair) Matches(s Scope) bool {
	a, b := p.Items[0], p.Items[1]
	return s.Object.Engine == "nftables" && s.Object.Protocol == "tcp+udp" && s.Object.ResourceID == a.ResourceID && p.Token() == s.Object.Token && p.Digest != "" && a.Token > 0 && b.Token > 0 && a.Token != b.Token && b.ResourceID != "" && a.ResourceID != b.ResourceID && (Bundle{Kernel: &p}).Digest() == s.ConfigDigest
}
func KernelDigest(items []nft.PlanItem) string {
	v := slices.Clone(items)
	for i := range v {
		v[i].Paused = false
		v[i].Draining = false
	}
	return nft.ComputePlanDigest(v)
}
func (p KernelPair) valid(s Scope, m []Meter) bool {
	if !p.Matches(s) {
		return false
	}
	if s.Object.Role == "relay" || s.Object.Role == "exit" {
		return len(m) == 0 && s.Owner.OwnerKind == "chain"
	}
	if len(m) != 2 || (s.Object.Role != "entry" && s.Object.Role != "forward") || m[0].Stream == m[1].Stream || m[0].BindingID != m[1].BindingID {
		return false
	}
	for i, x := range m {
		if !x.Valid() || x.ResourceID != p.Items[i].ResourceID || x.Engine != "nftables" || x.Owner != s.Owner || x.Stream.Site != s.Object.Site || x.Generation != s.Object.Generation {
			return false
		}
	}
	return true
}
