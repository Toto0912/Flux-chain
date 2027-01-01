package protocol_test

import (
	"bytes"
	"encoding/json"
	"github.com/Toto0912/Flux-chain/shared/decision"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/testkit"
	"testing"
)

func TestSettlementContract(t *testing.T) {
	a, w := testkit.Sample()
	s := testkit.Empty(a, w)
	if s.Validate() != nil || !s.ACK(wire.Position{}).Matches(s) {
		t.Fatal(s)
	}
	for _, change := range []func(*wire.Settlement){
		func(v *wire.Settlement) { v.Meter.Generation++ }, func(v *wire.Settlement) { v.UserPeriod.PeriodID++ },
		func(v *wire.Settlement) { v.Price.Base.U++ }, func(v *wire.Settlement) { v.Price.PricingRev++ },
		func(v *wire.Settlement) { v.PolicyEpoch++ }, func(v *wire.Settlement) { v.StreamFinal = false },
		func(v *wire.Settlement) { v.UserPeriod.CutPosition.U++ }, func(v *wire.Settlement) { v.Seq++ },
	} {
		v := s
		change(&v)
		if v.Sum() == s.Sum() || v.Validate() == nil {
			t.Fatal("unbound business field")
		}
	}
	s.StreamFinal = false
	s.Stop = nil
	s.Samples = []wire.MeterSample{{Order: 1, StartAt: testkit.At, EndAt: testkit.At + 5000, Raw: wire.Position{D: 9007199254740993, U: 3}}}
	s.RawEnd = s.Samples[0].Raw
	s.Digest = s.Sum()
	b, e := json.Marshal(s)
	var dst wire.Settlement
	if e != nil || wire.Strict(b, &dst) != nil || dst.Validate() != nil || dst.RawEnd != s.RawEnd || !bytes.Contains(b, []byte(`"9007199254740993"`)) {
		t.Fatal(string(b), e)
	}
	if wire.Strict(append([]byte(`{"laterRequired":1,`), b[1:]...), &dst) == nil {
		t.Fatal("unknown mandatory field")
	}
	if s.ACK(wire.Position{}).Matches(testkit.Empty(a, w)) {
		t.Fatal("different terminal receipt")
	}
}
func TestSnapshotPages(t *testing.T) {
	a, w := testkit.Sample()
	for i := 1; i <= 5; i++ {
		k := w.Cursors[0]
		k.Stream.MeterEpoch += int64(i)
		w.Cursors = append(w.Cursors, k)
	}
	w.SnapshotID = w.Sum()
	input := wire.SyncAuthority{Site: a.Scope.Object.Site, Page: wire.Part{SyncRev: 1, BatchID: "a", Full: true}, Wallet: &w}
	pages, e := wire.SplitSync(input, 2)
	if e != nil || len(pages) != 3 {
		t.Fatal(e)
	}
	var p wire.Pages
	if _, e = p.Add(pages[2]); e == nil {
		t.Fatal("last page is not a complete inventory")
	}
	if r, e := p.Add(pages[0]); r != nil || e != nil {
		t.Fatal(e)
	}
	if _, e = p.Add(pages[2]); e == nil {
		t.Fatal("missing middle page")
	}
	if r, e := p.Add(pages[0]); r != nil || e != nil {
		t.Fatal(e)
	}
	if r, e := p.Add(pages[1]); r != nil || e != nil {
		t.Fatal(e)
	}
	r, e := p.Add(pages[2])
	if e != nil || r.Wallet.SnapshotID != r.Wallet.Sum() || len(r.Wallet.Cursors) != 6 {
		t.Fatal(r, e)
	}
	d := w
	d.UserBalance.RemainingBytes += 5
	if decision.ValidReplacement(w, d, nil) {
		t.Fatal("old snapshot raised balance")
	}
}
func TestMemberSteps(t *testing.T) {
	a, _ := testkit.Sample()
	var log decision.AppliedSteps
	for n := 1; n <= 2; n++ {
		scope := a.Scope
		scope.Object.Site.NodeID = int64(n)
		for _, op := range []string{"prepare", "activate", "inspect", "cleanup"} {
			step := wire.NewStep("original", "frozen intent", op, op, scope, 2, "request")
			r := wire.Applied{Scope: scope, Step: step, Result: "APPLIED", AppliedUntil: testkit.At + 90000}
			if log.Remember(r) != nil || log.Remember(r) != nil {
				t.Fatal(r)
			}
			altered := wire.NewStep("original", "frozen intent", op, op, scope, 2, "changed")
			if _, _, e := log.Find(scope, altered); e == nil {
				t.Fatal("rewritten step")
			}
			if v, ok, e := log.Find(scope, step); e != nil || !ok || v != r {
				t.Fatal(v, e)
			}
		}
	}
	if len(log.Results) != 8 {
		t.Fatal(len(log.Results))
	}
	step := wire.NewStep("original", "changed", "inspect", "inspect", a.Scope, 2, "request")
	if _, _, e := log.Find(a.Scope, step); e == nil {
		t.Fatal("rewritten intent")
	}
}
