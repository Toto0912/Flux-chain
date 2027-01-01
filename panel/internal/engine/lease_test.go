package engine

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

func TestRenewalScope(t *testing.T) {
	now := time.Now().UnixMilli()
	var rows []Grant
	for i := 0; i < 129; i++ {
		rows = append(rows, Grant{Resource: Resource{3, fmt.Sprint("service", i), 33}, Owner: nft.OwnerRef{Kind: "forward", ID: 9}, Epoch: 47, Token: uint16(i + 1), Drain: i%2 == 0, End: now + 64000, Limit: now + 300000})
	}
	parts := Partition(rows, now, func(Resource) int64 { return 0 })
	if len(parts) != 2 || len(parts[0].Rows) != 128 || len(parts[1].Rows) != 1 {
		t.Fatal("batch boundary")
	}
	var clk Clock
	var calls int
	p := Peer{Node: 3, SID: "current", Identity: nft.Identity{InstanceID: "inst"}, Current: func(int64, string) bool { return true }}
	p.RPC = func(ctx context.Context, node int64, sid, method string, in, out any) error {
		q := in.(nft.PlanRequest)
		if method == "NftClockSync" {
			calls++
			*out.(*nft.ClockSyncReceipt) = nft.ClockSyncReceipt{SessionID: sid, InstanceID: "inst", NodeID: node, ClockEpoch: uint64(calls), NodeMonoMs: 300, Success: true, SyncID: q.SyncID}
			return nil
		}
		if method != "NftRenewLease" || q.LeaseSeconds > 90 || q.LeaseVersion != 2 || q.NodeMonoDeadlineMs > 90300 || q.ExpireOnly {
			t.Fatal(q)
		}
		r := nft.PlanReceipt{SessionID: sid, InstanceID: "inst", NodeID: node, ClockEpoch: q.ClockEpoch, OperationID: q.OperationID, Phase: "LEASE_RENEWED", LeaseVersion: 2}
		if calls == 1 {
			r.FailureCode = nft.ErrCodeClockEpochStale
		} else {
			r.Success = true
			for _, rid := range q.ResourceIDs {
				var i int
				if _, e := fmt.Sscanf(rid, "service%d", &i); e != nil || q.DrainOnly[rid] != rows[i].Drain || q.LeaseEpochs[rid] != 47 {
					t.Fatal("stale request")
				}
				s := nft.ResourceStatus{ResourceID: rid, Token: rows[i].Token, Present: true, Verified: true, Generation: 33, Draining: rows[i].Drain, PolicyEpoch: 47, LeaseRemaining: 89}
				if i == 62 {
					s.Reason = "USAGE_PENDING"
					s.Verified = false
					s.LeaseRemaining = 0
				}
				r.ResourceResults = append(r.ResourceResults, s)
			}
		}
		*out.(*nft.PlanReceipt) = r
		return nil
	}
	count := 0
	for _, part := range parts {
		for _, o := range p.Renew(context.Background(), part, &clk) {
			if o.Confirmed {
				count++
			} else if o.Reason != "USAGE_PENDING" || o.ID != "service62" {
				t.Fatal(o)
			}
		}
	}
	if count != 128 || calls != 2 {
		t.Fatal(count, calls)
	}
	// Two equally short deadlines, only the second may be cut if the
	// clock becomes unavailable after an unanswered extension.
	rows = rows[:2]
	for i := range rows {
		rows[i].Limit = now + 45000
		rows[i].End = now + 21000
	}
	parts = Partition(rows, now, func(k Resource) int64 {
		if k == rows[1].Resource {
			return now + 78000
		}
		return 0
	})
	if len(parts) != 2 || !parts[0].Cut || parts[1].Cut {
		t.Fatal("cut mixed")
	}
	revokes := 0
	p.RPC = func(ctx context.Context, n int64, sid, method string, in, out any) error {
		if method == "NftClockSync" {
			return ErrClock
		}
		q := in.(nft.PlanRequest)
		if !q.ExpireOnly || q.LeaseUntil != 0 || q.LeaseSeconds != 0 || q.NodeMonoDeadlineMs != 0 || len(q.ResourceIDs) != 1 || q.ResourceIDs[0] != rows[1].ID {
			t.Fatal(q)
		}
		revokes++
		return ErrIdentity
	}
	clk.End = time.Now().Add(-121 * time.Second)
	for _, part := range parts {
		for _, o := range p.Renew(context.Background(), part, &clk) {
			if o.Confirmed || o.Fenced {
				t.Fatal(o)
			}
		}
	}
	if revokes != 1 {
		t.Fatal(revokes)
	}
}
func TestLeaseBounds(t *testing.T) {
	n := time.Now()
	c := Clock{Epoch: 1, Start: n, End: n, Mono: 44000}
	if _, e := c.Deadline(n, n.UnixMilli()+1500); e == nil {
		t.Fatal("no safety window")
	}
	if _, e := c.Deadline(n.Add(121*time.Second), n.Add(180*time.Second).UnixMilli()); e == nil {
		t.Fatal("expired sample")
	}
	if !Continuous(n, n.Add(time.Second)) {
		t.Fatal("valid monotonic window")
	}
	left, e := c.Deadline(n, n.UnixMilli()+2000)
	if e != nil || left <= 45500 || left >= 46000 {
		t.Fatal(left, e)
	}
}

func TestBlockedCannotExtend(t *testing.T) {
	const now = 500000
	g := Grant{Resource: Resource{3, "resource", 1}, Epoch: 1, Token: 2, Blocked: true, End: now + 60000, Limit: now + 90000}
	p := func(Resource) int64 { return 0 }
	if len(Partition([]Grant{g}, now, p)) != 0 {
		t.Fatal("renewed blocked resource")
	}
	g.Limit = now + 10000
	parts := Partition([]Grant{g}, now, p)
	if len(parts) != 1 || parts[0].Until != 0 || !parts[0].Cut {
		t.Fatal("revocation skipped")
	}
}
