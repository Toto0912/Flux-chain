package cutover

import (
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"testing"
)

func TestDecisionWaitingForCommits(t *testing.T) {
	r := Record{Phase: Taking, Plan: "plan", Authorized: 100, Installation: "site", Batch: "batch", Backup: "backup", Nodes: map[int64]Node{1: {Instance: "one", Admitted: true}, 2: {Instance: "two", Admitted: true}}, Groups: map[string]Group{"f": {Kind: "forward", ID: 5, Nodes: []int64{1, 2}, Engine: "gost", Revision: 2, Enabled: true, Step: "verified"}}}
	if r.Decide("flows", "review", 200) != nil || r.Phase != Taking || r.Completed != 0 {
		t.Fatal("premature activation")
	}
	d := r.Decision.ID()
	makeAck := func(key string) wire.LocalCommit {
		return wire.LocalCommit{Batch: "batch", Participant: key, DecisionDigest: d, InstanceID: r.Decision.Participants[key], RunningVersion: r.Decision.Build, Committed: true, VerifiedAt: 300}
	}
	set := []wire.LocalCommit{makeAck("node/1"), makeAck("panel"), makeAck("node/2")}
	v := clone(r)
	if v.Decide("flows", "new-review", 400) != nil || v.Decision.ID() != d || v.Decided != 200 {
		t.Fatal("replaced decision")
	}
	q := v.Groups["f"]
	q.Sessions = "replacement"
	q.Updated++
	v.Groups["f"] = q
	if v.CheckScope() != nil {
		t.Fatal("session changed stable scope")
	}
	for _, change := range []string{"missing", "duplicate", "wrong instance", "wrong role", "different batch", "stale", "changed target", "no proof", "uncommitted", "new observation", "partial", "done"} {
		t.Run(change, func(t *testing.T) {
			s := clone(v)
			obs := s.LiveDigest()
			acks := append([]wire.LocalCommit(nil), set...)
			n := s.Groups["f"]
			switch change {
			case "missing":
				acks = acks[:2]
			case "duplicate":
				acks[1] = acks[0]
			case "wrong instance":
				acks[2].InstanceID = "old"
			case "wrong role":
				acks[0].Participant = "frontend"
			case "different batch":
				acks[0].Batch = "earlier"
			case "stale":
				acks[0].VerifiedAt = 40
			case "changed target":
				n.Engine = "nftables"
				s.Groups["f"] = n
				obs = s.LiveDigest()
			case "uncommitted":
				acks[0].Committed = false
			case "new observation":
				n.Sessions = "changed"
				s.Groups["f"] = n
			case "no proof", "partial":
				n.Enabled = false
				n.Policy++
				s.Groups["f"] = n
				if change == "partial" {
					s.Narrow = map[string]Narrowed{"f": {n.Policy, "stopped", "ended"}}
				}
				obs = s.LiveDigest()
			}
			e := s.Complete(acks, obs, 500)
			ok := change == "partial" || change == "done"
			if (e == nil) != ok || ok != (s.Phase == Active) || ok != (s.Completed > 0) {
				t.Fatalf("activation state %s %v", s.Phase, e)
			}
		})
	}
}

func TestOriginalDeploymentOnlyAfterCompletion(t *testing.T) {
	var c Control
	c.state = Record{Phase: Taking, Completed: 100, Decision: &Completion{Approved: map[string]Ceiling{
		"chain:8": {Revision: 2, Engine: "gost"},
	}}}
	if c.OriginalDeployment("chain:8", "gost", 2, 90) {
		t.Fatal("uncommitted migration")
	}
	c.state.Phase = Active
	if !c.OriginalDeployment("chain:8", "gost", 2, 90) ||
		c.OriginalDeployment("forward:8", "gost", 2, 90) ||
		c.OriginalDeployment("chain:8", "nftables", 2, 90) ||
		c.OriginalDeployment("chain:8", "gost", 1, 90) ||
		c.OriginalDeployment("chain:8", "gost", 2, 101) {
		t.Fatal("wrong cutover history")
	}
}

func TestReviewBatchWaitsOnlyForUnapprovedNodes(t *testing.T) {
	c := Control{state: Record{Phase: Survey, Batch: "review"}}
	if batch, waiting := c.ReviewBatch(1); batch != "review" || !waiting {
		t.Fatal(batch, waiting)
	}
	c.state.Phase = Taking
	c.state.Nodes = map[int64]Node{1: {Instance: "one"}}
	if batch, waiting := c.ReviewBatch(1); batch != "review" || waiting {
		t.Fatal("approved node must retry admission")
	}
	if batch, waiting := c.ReviewBatch(2); batch != "review" || !waiting {
		t.Fatal("unapproved node lost during partial review")
	}
	c.state.Phase = Active
	if batch, waiting := c.ReviewBatch(2); batch != "" || waiting {
		t.Fatal("retained survey after activation")
	}
}
