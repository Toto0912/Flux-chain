//go:build dbtest

package httpapi

import (
	"context"
	"errors"
	"testing"

	"github.com/Toto0912/Flux-chain/panel/internal/session"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

func TestReplayAfterMissingReceipt(t *testing.T) {
	confirmAfterReplay(t, "deployment")
}
func confirmAfterReplay(t *testing.T, label string) (*testSite, int64, int64) {
	x := site(t, label)
	node := x.nftNode(1)
	tid := x.tunnel("one", node, 0)
	x.grant(tid)
	var expected nft.PlanRequest
	lost := true
	missing := false
	sends := 0
	x.rpc = func(ctx context.Context, n int64, sid, method string, in, out any) error {
		if n != node {
			t.Fatal("unrelated target", n)
		}
		q := in.(nft.PlanRequest)
		if q.SessionID != sid || sid == "" || q.NodeID != n || q.Schema != 2 {
			t.Fatal("scope")
		}
		if method == "NftClockSync" {
			*out.(*nft.ClockSyncReceipt) = nft.ClockSyncReceipt{Success: true, NodeID: n, SessionID: sid, InstanceID: "inst-1", SyncID: q.SyncID, ClockEpoch: 1, NodeMonoMs: 4000}
			return nil
		}
		r := out.(*nft.PlanReceipt)
		*r = nft.PlanReceipt{OperationID: q.OperationID, CommandID: q.CommandID, Owner: q.Owner, Revision: q.Revision, ObservedRevision: q.Revision, SessionID: sid, InstanceID: "inst-1", NodeID: n, NetNS: "test-net", BootID: "boot", Action: q.Action, StepID: q.StepID, PolicyEpoch: q.PolicyEpoch, SnapshotGeneration: 2, RequestDigest: q.RequestDigest, Success: true, Complete: true, ActualDigest: "kernel", ClockEpoch: 1, LeaseVersion: 2}
		if method == "NftActivatePlan" {
			sends++
			if q.LeaseVersion != 2 || q.NodeMonoDeadlineMs < 5500 || q.NodeMonoDeadlineMs > 94000 || q.ClockEpoch != 1 {
				t.Fatal("unsafe grant")
			}
			if lost {
				expected = q
				lost = false
				return session.ErrUnknown
			}
			if expected.CommandID != q.CommandID || q.RequestDigest != expected.RequestDigest {
				t.Fatal("changed command")
			}
			r.Phase = "ACTIVE"
		} else if method == "NftInspectPlan" {
			r.Phase = "INSPECTED"
			r.TotalCount = len(expected.Items)
			r.OwnerAudit = &nft.OwnerAudit{Owner: q.Owner, Sampled: q.SampleBeforeInspect, PolicyEpoch: q.PolicyEpoch}
		} else {
			return errors.New("unexpected call " + method)
		}
		for i, s := range expected.Items {
			if missing && i == 1 {
				continue
			}
			r.ResourceResults = append(r.ResourceResults, nft.ResourceStatus{ResourceID: s.ResourceID, Present: true, State: "active", Token: uint16(i + 1), Verified: true, Generation: q.Revision, PolicyEpoch: q.PolicyEpoch, LeaseRemaining: 71})
			if r.OwnerAudit != nil {
				r.OwnerAudit.Resources = append(r.OwnerAudit.Resources, nft.OwnerAuditResource{ResourceID: s.ResourceID, Transport: s.Transport, Token: uint16(i + 1), BindingID: s.BindingID, MeterEpoch: s.MeterEpoch, Leased: true, Generation: q.Revision, PolicyEpoch: q.PolicyEpoch})
			}
		}
		if r.OwnerAudit == nil {
			r.BindReadback()
		}
		return nil
	}
	v := x.member("forward/create", Row{"name": "lost", "tunnelId": tid, "forwardEngine": "nftables", "remoteAddr": "192.0.2.12:443", "inPort": 16123}, 202).row()
	op, id := v.S("opId"), v.I("id")
	if id <= 0 || op == "" || x.int("SELECT COUNT(*) FROM node_port_reservation WHERE phase='UNCONFIRMED'") != 1 {
		t.Fatal(v)
	}
	x.exec("UPDATE engine_operation SET retry_at=0")
	missing = true
	if err := x.processForward(x.ctx, id); err == nil || sends != 1 || x.int("SELECT confirmed_rev FROM forward WHERE id=?", id) != 0 {
		t.Fatal("accepted partial readback")
	}
	missing = false
	x.exec("UPDATE engine_operation SET retry_at=0")
	if e := x.processForward(x.ctx, id); e != nil {
		t.Fatal(e)
	}
	if sends != 2 || x.int("SELECT COUNT(*) FROM engine_operation WHERE phase='CONFIRMED'") != 1 || x.int("SELECT COUNT(*) FROM engine_resource WHERE state='active' AND token>0") != 2 || x.int("SELECT COUNT(*) FROM engine_usage_binding") != 1 || x.int("SELECT COUNT(*) FROM forward_operation") != 0 || x.int("SELECT COUNT(*) FROM engine_operation_command WHERE attempt_count=2 AND phase='CONFIRMED'") != 1 {
		t.Fatalf("non-idempotent replay op %s", op)
	}
	return x, node, id
}
