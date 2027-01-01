//go:build dbtest

package httpapi

import (
	"context"
	"fmt"
	"testing"

	"github.com/Toto0912/Flux-chain/panel/internal/cutover"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
)

// A final usage report can expire a grant at any time during takeover. The
// billing transaction writes status=-2 without an operation. Do not wait for
// the steady-state reconciler, which is intentionally disabled until finish.
func TestTransferExpiryBetweenSteps(t *testing.T) {
	x := site(t, "transfer_expiry")
	n := x.node("entry", "203.0.113.10").I("id")
	tid := x.tunnel("local", n, 0)
	g := x.grant(tid)
	var groups []cutover.Group
	for i, step := range []string{"review", "retiring", "settled", "publishing", "verified"} {
		for j, engine := range []string{"gost", "nftables"} {
			id := x.rule(tid, fmt.Sprintf("rule-%d-%d", i, j), 14700+2*i+j)
			x.exec("UPDATE forward SET forward_engine=?, effective_engine=? WHERE id=?", engine, engine, id)
			groups = append(groups, cutover.Group{Kind: "forward", ID: id, Step: step, Enabled: true, Engine: engine})
		}
	}
	x.exec("UPDATE user_tunnel SET exp_time=1 WHERE id=?", g.I("id"))
	if err := x.accounts(x.ctx); err != nil {
		t.Fatal(err)
	}
	if x.int("SELECT COUNT(*) FROM forward WHERE status=-2") != int64(len(groups)) || x.int("SELECT COUNT(*) FROM forward_operation") != 0 {
		t.Fatal("missing billing stop")
	}
	seen := map[string]int{}
	x.rpc = func(ctx context.Context, id int64, sid, kind string, in, out any) error {
		if kind != "ConfirmPause" || id != n {
			t.Fatalf("unexpected RPC %d %s", id, kind)
		}
		states := map[string]string{}
		for _, name := range in.(gost.PauseServicesRequest).Services {
			seen[name]++
			states[name] = "absent"
		}
		return wire.Convert(states, out)
	}
	for _, r := range groups {
		step, why := x.advanceTransfer(x.ctx, r, nil)
		want := r.Step
		if want == "verified" {
			want = "publishing"
		}
		if why != "" || step != want || x.int("SELECT status FROM forward WHERE id=?", r.ID) != 0 {
			t.Errorf("%s %s failed to settle expiry: %q %q", r.Engine, r.Step, step, why)
		}
	}
	if len(seen) != len(groups) || x.int("SELECT COUNT(*) FROM forward_operation") != 0 {
		t.Errorf("service evidence or durable cleanup mismatch: %v", seen)
	}
}
