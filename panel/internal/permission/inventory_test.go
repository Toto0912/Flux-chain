package permission

import (
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/testkit"
	"testing"
)

func TestRecoverSharedWalletWithoutRestartingHealthyForwards(t *testing.T) {
	a, _ := testkit.Sample()
	scope := a.Scope
	scope.Owner.OwnerKind = "forward"
	scope.Object.Engine = "gost"
	g := Target{Scope: scope, UserID: 2, GrantID: 8, Mode: wire.Autonomous, Meters: a.Meters, Purpose: "current"}
	o := wire.Observation{Reason: "reconcile", Scope: scope, ActualDigest: scope.ConfigDigest, Mode: g.Mode, Available: true, AppliedUntil: 900}
	row := Row{"task_state": "idle", "verified_at": 10, "applied_until": 900}
	s := make(walletRefresh)
	if s.covered(g, o, row, 100) {
		t.Fatal("first approval is required")
	}
	g.Scope.Owner.OwnerID++
	o.Scope = g.Scope
	if !s.covered(g, o, row, 100) {
		t.Fatal("one fresh wallet already requested")
	}
	pending := make(walletRefresh)
	queued := Row{"task_state": "due", "task_reason": "repair", "applied_until": 900}
	if !pending.covered(g, o, queued, 100) || !pending.covered(g, o, row, 100) {
		t.Fatal("pending replacement must also cover repeated reports")
	}
	for _, reason := range []string{"expired", "missing", "policy_deadline", "balance_protection"} {
		other := o
		other.Reason = reason
		if s.covered(g, other, row, 100) {
			t.Error("repair suppressed", reason)
		}
	}
	other := o
	other.Available = false
	if s.covered(g, other, row, 100) || s.covered(g, o, row, 900) {
		t.Fatal("unverified or expired")
	}
	g.Required = []wire.Scope{scope}
	if s.covered(g, o, row, 100) {
		t.Fatal("dependent resource")
	}
	g.Required = nil
	g.GrantID++
	if s.covered(g, o, row, 100) {
		t.Fatal("separate grant")
	}
	g.UserID++
	if s.covered(g, o, row, 100) {
		t.Fatal("separate user")
	}
}
