package engine

import (
	"context"
	"errors"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
	"testing"
)

func TestInspectionRequiresConsistentPages(t *testing.T) {
	for _, fault := range []string{"", "changed instance", "changed boot", "changed namespace", "missing row", "duplicate", "new snapshot", "unverified", "interrupted", "missing audit", "partial first page", "missing sample", "cursor loop", "extra"} {
		t.Run("fault_"+fault, func(t *testing.T) {
			peer := Peer{Node: 6, SID: "unit", Identity: nft.Identity{InstanceID: "i", BootID: "b", NetNS: "ns"}, Current: func(id int64, s string) bool { return id == 6 && s == "unit" }}
			q := peer.Request(nft.OwnerRef{Kind: "forward", ID: 22}, "op-fwd-22-4", "inspect", 4, 7)
			q.PageSize = 1
			q.ResourceIDs = []string{"a", "b"}
			q.OwnerFilter = &q.Owner
			q.SampleBeforeInspect = true
			calls := 0
			peer.RPC = func(ctx context.Context, node int64, sid, method string, in, out any) error {
				calls++
				req := in.(nft.PlanRequest)
				if calls > 2 || req.PageSize != 1 || calls == 2 && (req.Cursor != "1" || req.SnapshotGeneration != 77 || req.SampleBeforeInspect) {
					t.Fatal("non-monotonic scan", req.Cursor)
				}
				r := out.(*nft.PlanReceipt)
				*r = nft.PlanReceipt{NodeID: node, SessionID: sid, InstanceID: "i", BootID: "b", NetNS: "ns", Owner: q.Owner, Revision: 4, PolicyEpoch: 7, OperationID: q.OperationID, CommandID: q.CommandID, Action: "inspect", Phase: "INSPECTED", Success: true, ActualDigest: "kernel", TotalCount: 2, SnapshotGeneration: 77,
					ResourceResults: []nft.ResourceStatus{{ResourceID: q.ResourceIDs[calls-1], Token: uint16(calls), Present: true, Verified: true}}, OwnerAudit: &nft.OwnerAudit{Owner: q.Owner, Sampled: req.SampleBeforeInspect}}
				if calls == 1 {
					r.NextCursor = "1"
					switch fault {
					case "partial first page":
						r.Complete = true
					case "missing audit":
						r.OwnerAudit = nil
					case "missing sample":
						r.OwnerAudit.Sampled = false
					case "cursor loop":
						r.NextCursor = "0"
					}
					return nil
				}
				r.Complete = true
				switch fault {
				case "changed instance":
					r.InstanceID = "other"
				case "changed boot":
					r.BootID = "other"
				case "changed namespace":
					r.NetNS = "other"
				case "missing row":
					r.ResourceResults = nil
				case "duplicate":
					r.ResourceResults[0].ResourceID = "a"
				case "new snapshot":
					r.SnapshotGeneration++
				case "unverified":
					r.ResourceResults[0].Verified = false
				case "interrupted":
					return errors.New("lost")
				case "extra":
					r.ResourceResults[0].ResourceID = "foreign"
				}
				return nil
			}
			r, e := peer.Inspect(context.Background(), q)
			if fault == "" {
				if e != nil || !r.Complete || len(r.ResourceResults) != 2 || !r.OwnerAudit.Sampled {
					t.Fatalf("unexpected readback %v", e)
				}
			} else if e == nil || len(r.ResourceResults) != 0 || r.Complete {
				t.Fatal("accepted partial snapshot")
			}
		})
	}
}

func TestRouteInspectionRejectsSplitEntry(t *testing.T) {
	peer := Peer{Node: 6, SID: "s", Identity: nft.Identity{InstanceID: "i", BootID: "b", NetNS: "net"}, Current: func(id int64, s string) bool { return id == 6 && s == "s" }}
	j := Job{Stamp: Stamp{Rev: 7, Epoch: 9, Op: "op-chain-1-7"}, Entry: 6, Owner: nft.OwnerRef{Kind: "chain", ID: 1}, Items: Group{6: {{Role: "entry", ResourceID: "a", Transport: "tcp"}, {Role: "entry", ResourceID: "b", Transport: "udp"}}}}
	for _, mismatch := range []bool{true, false} {
		peer.RPC = func(ctx context.Context, node int64, sid, method string, in, out any) error {
			q := in.(nft.PlanRequest)
			r := out.(*nft.PlanReceipt)
			*r = nft.PlanReceipt{NodeID: node, SessionID: sid, InstanceID: "i", BootID: "b", NetNS: "net", Owner: j.Owner, OperationID: q.OperationID, CommandID: q.CommandID, Action: "inspect", Phase: "INSPECTED", Revision: j.Rev, PolicyEpoch: j.Epoch, ObservedRevision: j.Rev, TotalCount: 2, Complete: true, Success: true, ActualDigest: "kernel", OwnerAudit: &nft.OwnerAudit{Owner: j.Owner, Sampled: true, PolicyEpoch: j.Epoch}}
			for i, it := range j.Items[node] {
				token := uint16(i + 1)
				dest := "192.0.2.2:1100"
				if mismatch && i == 1 {
					dest = "192.0.2.3:1100"
				}
				r.ResourceResults = append(r.ResourceResults, nft.ResourceStatus{ResourceID: it.ResourceID, Token: token, Verified: true, Present: true, State: "active", Generation: j.Rev, PolicyEpoch: j.Epoch, LeaseRemaining: 20, ObservedTarget: dest})
				r.OwnerAudit.Resources = append(r.OwnerAudit.Resources, nft.OwnerAuditResource{ResourceID: it.ResourceID, Transport: it.Transport, Token: token, Generation: j.Rev, PolicyEpoch: j.Epoch, Leased: true})
			}
			return nil
		}
		proof, e := j.InspectAction(context.Background(), peer)
		if mismatch && !errors.Is(e, ErrEvidence) || !mismatch && (e != nil || proof.EntryTarget != "192.0.2.2:1100" || proof.Readback != "kernel") {
			t.Fatal(mismatch, proof, e)
		}
	}
}
