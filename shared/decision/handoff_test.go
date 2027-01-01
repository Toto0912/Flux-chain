package decision

import (
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"slices"
	"testing"
)

func TestHandoffReviewD01(t *testing.T) {
	f := HandoffFacts{Rule: 9, PolicyEpoch: 2, Revision: 17, Before: Versions{Binding: "A", Endpoint: "n1:12001", Pricing: 4}, After: Versions{Binding: "B", Endpoint: "n1:12002", Pricing: 1},
		FromTunnel: 1, ToTunnel: 2, FromGrant: 12, ToGrant: 14, FromRatio: "0.5", ToRatio: "1.5", Permitted: true, Live: true, Evidence: "active", CanRejectNew: true, CanTerminate: true, IndependentCounters: true, IndependentListeners: true}
	p, e := Review(f)
	if e != nil || p.Choice != "drain" || len(p.Rules) != 1 {
		t.Fatal(p, e)
	}
	if v, e := Recheck(f, p.Stamp); e != nil || v.Choice != p.Choice {
		t.Fatal(v, e)
	}
	for _, mutate := range []func(*HandoffFacts){
		func(v *HandoffFacts) { v.IndependentCounters = false },
		func(v *HandoffFacts) { v.CanTerminate = false },
		func(v *HandoffFacts) { v.CanRejectNew = false },
		func(v *HandoffFacts) { v.IndependentListeners = false },
	} {
		v := f
		mutate(&v)
		q, e := Recheck(v, p.Stamp)
		if e != wire.ErrConflict || q.Choice != "stop" || q.Steps[0] != "freeze" || !slices.Equal(q.Steps[1:4], []string{"verifyStopped", "seal", "rebind"}) {
			t.Fatal(q, e)
		}
		if _, e = Recheck(v, q.Stamp); e != nil {
			t.Fatal(e)
		}
	}
	v := f
	v.Affected = []int64{11, 9, 11}
	q, e := Recheck(v, p.Stamp)
	if e != wire.ErrConflict || !slices.Equal(q.Rules, []int64{9, 11}) {
		t.Fatal(q, e)
	}
	f.Permitted = false
	if _, e = Recheck(f, p.Stamp); e != wire.ErrRestricted {
		t.Fatal(e)
	}
	changes := []Change{}
	for _, resource := range []string{"A1", "A2", "unrelated"} {
		old := Versions{Binding: resource, Pricing: 1}
		next := old
		if resource != "unrelated" {
			next.Pricing++
		}
		changes = append(changes, Change{Resource: resource, Before: old, After: next, Running: true, Permitted: true})
	}
	result := Diff(changes)
	if len(result) != 2 || result[0].Kind != "price" || result[1].Kind != "price" || result[0].Resource != "A1" || result[1].Resource != "A2" {
		t.Fatal(result)
	}
	t.Logf("D01 %+v stop=%v prices=%v", p, q.Steps, result)
}
