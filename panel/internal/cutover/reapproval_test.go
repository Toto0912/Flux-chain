package cutover

import (
	"slices"
	"testing"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func TestReapprovalOnlyInvalidatesAffectedRoleReceipts(t *testing.T) {
	r := Record{Phase: Taking, Plan: "plan", Authorized: 100, Installation: "site", Batch: "batch", Backup: "backup",
		Nodes:  map[int64]Node{1: {Instance: "east", Admitted: true}, 2: {Instance: "west", Admitted: true}},
		Groups: map[string]Group{"forward:5": {Kind: "forward", ID: 5, Nodes: []int64{1}, Engine: "gost", Enabled: true, Step: "verified"}}}
	if err := r.Decide("flows", "review", 200); err != nil {
		t.Fatal(err)
	}
	original := r.Decision.ID()
	var acks []wire.LocalCommit
	for _, p := range []string{"node/1", "node/2", "panel"} {
		acks = append(acks, wire.LocalCommit{Batch: r.Batch, Participant: p, InstanceID: r.Decision.Participants[p], DecisionDigest: original, RunningVersion: r.Decision.Build, Committed: true, VerifiedAt: 211})
	}
	if !r.Suspend(Drift{"forward:5": {1}}) || r.Suspend(Drift{"forward:5": {1}}) {
		t.Fatal("suspension not durable or not idempotent")
	}
	r = clone(r)
	if r.Complete(acks, r.LiveDigest(), 240) == nil || !r.Suspended("forward:5") {
		t.Fatal("cleared incident without approval")
	}
	if missing, e := r.Pending(acks); e != nil || !slices.Equal(missing, []string{"node/1", "panel"}) {
		t.Fatal(missing, e)
	}
	if e := r.Reapprove(Fingerprint("current"), "repair-1", 250); e != nil {
		t.Fatal(e)
	}
	if r.Decision.ID() != original || r.Decided != 200 || r.Complete(acks, r.LiveDigest(), 260) == nil {
		t.Fatal("old receipt reused or decision rewritten")
	}
	for _, i := range []int{0, 2} {
		acks[i].DecisionDigest = r.Rounds()[acks[i].Participant].Scope
		if r.accepts(acks[i]) {
			t.Fatal("observation predates approval")
		}
		acks[i].VerifiedAt = 265
	}
	if !r.accepts(acks[1]) || r.Complete(acks, r.LiveDigest(), 270) != nil || r.Phase != Active {
		t.Fatal("unaffected receipt must survive")
	}
}
