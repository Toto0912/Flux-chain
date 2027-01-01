package authority

import (
	"github.com/Toto0912/Flux-chain/shared/decision"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/testkit"
	"testing"
)

func TestObsoleteUnstartedTrial(t *testing.T) {
	m, _, a, w, d := setup(t)
	a.Permit.Mode = wire.Candidate
	a.Permit.Committed = false
	a.Permit.ActivationUntil = testkit.At + 90000
	testkit.Sign(&a, "trial")
	ready(t, m, a)
	reject := m.staleWallet("one", a)
	if reject.Reason != "wallet_obsolete" || reject.Result != "UNCONFIRMED" {
		t.Fatal(reject)
	}
	if r, e := m.apply("one", a, w, true); e != nil || r.Result != "UNCONFIRMED" || d.starts != 0 {
		t.Fatal(r, e, d.starts)
	}
	a.Permit.AuthorityRev++
	testkit.Sign(&a, "trial")
	r, e := m.apply("one", a, w, true)
	if e != nil || r.Result != "APPLIED" || d.starts != 1 || r.AppliedUntil != a.Permit.ActivationUntil {
		t.Fatal(r, e, d.starts)
	}
	if got := m.staleWallet("one", a); got.Result != "APPLIED" || got.Step != r.Step || got.Proof != r.Proof || d.starts != 1 {
		t.Fatal(got)
	}
}

func TestSettlementBoundaryLead(t *testing.T) {
	a, w := testkit.Sample()
	for _, grant := range []bool{false, true} {
		end := a.Permit.ValidUntil
		v := w
		v.GrantBalances = append([]wire.Balance{}, w.GrantBalances...)
		if grant {
			v.GrantBalances[0].Period.NextResetAt = end
		} else {
			v.UserBalance.Period.NextResetAt = end
		}
		r := decision.Record{Authority: a, Until: end}
		for _, engine := range []string{"gost", "nftables"} {
			r.Authority.Scope.Object.Engine = engine
			if got := stopAt(r, v); got != end-protectionTick.Milliseconds() {
				t.Fatal(grant, engine, got)
			}
		}
		if got := stopAt(r, w); got != end {
			t.Fatal(got)
		}
		r.Authority.Permit.PlannedResetAt = end
		if got := stopAt(r, w); got != end-protectionTick.Milliseconds() {
			t.Fatal("planned earlier date", got)
		}
		r.Authority.Permit.PlannedResetAt = 0
		r.ProtectedUntil = end - 3000
		if got := stopAt(r, v); got != end-3000 {
			t.Fatal(got)
		}
		r.ProtectedUntil = 0
		r.Authority.Scope.Object.Role = "exit"
		r.Authority.Meters = nil
		if got := stopAt(r, v); got != end {
			t.Fatal(got)
		}
	}
}
