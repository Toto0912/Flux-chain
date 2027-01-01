package nftforward

import (
	"net/netip"
	"testing"

	"github.com/Toto0912/Flux-chain/shared/protocol/outbound"
)

func TestTargetPolicyOnPreparedAndActiveItems(t *testing.T) {
	self := "198.51.100.15"
	for _, paused := range []bool{false, true} {
		for _, host := range []string{"", self, "edge.example.org"} {
			it := PlanItem{Paused: paused, TargetPolicy: &outbound.Policy{Self: []string{self}}, Targets: []TargetSpec{{IP: self, Host: host, Port: 443}}}
			if permittedTargets([]PlanItem{it}) == nil {
				t.Fatalf("accepted restricted target %q paused=%v", host, paused)
			}
			it.TargetPolicy = &outbound.Policy{}
			if !permittedItem(it, nil) || permittedItem(it, mapAddrSet{netip.MustParseAddr(self): true}) {
				t.Fatal("secondary interface address not rechecked")
			}
			it.TargetPolicy = nil
			if e := permittedTargets([]PlanItem{it}); e != nil {
				t.Fatal("admin scope", e)
			}
		}
	}
	literal := TargetSpec{Host: self, IP: self, Port: 443}
	it := PlanItem{TargetPolicy: &outbound.Policy{Self: []string{self}}, Targets: []TargetSpec{literal}}
	req := PlanRequest{Items: []PlanItem{it}}
	if new(Coordinator).resolvePlanLocked(&req, false, new(PlanReceipt), nil) {
		t.Fatal("panel literal accepted")
	}
	it.Targets = append([]TargetSpec{{Host: "edge.example.org", Port: 80}}, literal)
	if permittedTargets([]PlanItem{it}) == nil {
		t.Fatal("mixed targets skipped")
	}
}
