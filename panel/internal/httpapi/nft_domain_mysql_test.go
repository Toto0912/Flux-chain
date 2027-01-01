//go:build dbtest

package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

func TestDomainReplyAfterRevocation(t *testing.T) {
	x := site(t, "domain")
	node := x.nftNode(1)
	tid := x.tunnel("domain", node, 0)
	x.grant(tid)
	var count, unexpected atomic.Int32
	x.rpc = func(ctx context.Context, id int64, sid, method string, in, out any) error {
		if method != "NftCheckDomainTargets" || node != id {
			unexpected.Add(1)
			return errors.New("unexpected publish")
		}
		q := in.(nft.DomainCheck)
		r := nft.DomainCheckReceipt{Success: true, SessionID: sid, NodeID: id, InstanceID: "inst-1", GuardSeq: q.Guard.GuardSeq, AttemptID: q.AttemptID, Ref: "memory-only", RemainingMs: 10000}
		switch count.Add(1) {
		case 1:
			r.AttemptID = "another"
		case 2:
			r.SessionID = "stale"
		case 3:
			r.GuardSeq++
		case 4:
			r.RemainingMs = 10
		case 5:
			// The DB update must complete while the response is still outstanding.
			res, e := x.DB.ExecContext(ctx, "UPDATE user_tunnel SET status=0 WHERE tunnel_id=? AND user_id=?", tid, x.uid)
			if e != nil {
				return e
			}
			n, _ := res.RowsAffected()
			if n != 1 {
				return errors.New("grant not revoked")
			}
		}
		*out.(*nft.DomainCheckReceipt) = r
		return nil
	}
	body := Row{"name": "stale", "tunnelId": tid, "forwardEngine": "nftables", "remoteAddr": "game.test:443", "inPort": 16040}
	for range 4 {
		x.member("forward/create", body, 409)
	}
	x.member("forward/create", body, -1)
	if count.Load() != 5 || unexpected.Load() != 0 || x.int("SELECT status FROM user_tunnel WHERE user_id=?", x.uid) != 0 {
		t.Fatal(count.Load(), unexpected.Load())
	}
	for _, k := range []string{"forward", "engine_operation", "engine_usage_binding", "node_port_reservation"} {
		if x.int("SELECT COUNT(*) FROM "+k) != 0 {
			t.Fatalf("stale answer left a %s row", k)
		}
	}
}

// Exercise a real reconnect configuration batch in the gap between the two
// edit transactions. Forward and chain may have the same numeric owner ID.
func TestGuardSyncDuringDomainEdit(t *testing.T) {
	x := site(t, "guard_edit")
	entry, exit := x.nftNode(1), x.nftNode(2)
	for _, r := range []struct {
		id          int64
		owner, role string
		port        int
	}{
		{entry, "chain", "entry", 15001}, {exit, "chain", "exit", 15002}, {exit, "forward", "forward", 15003},
	} {
		x.exec(`INSERT INTO engine_resource(node_id,resource_id,owner_kind,owner_id,generation,role,port,protocol,state,target_json)
   VALUES(?,?,?,1,1,?,?,'tcp','active','[{"ip":""}]')`, r.id, r.role, r.owner, r.role, r.port)
	}
	guards, err := x.guardInventory(x.ctx, exit, 1)
	if err != nil || len(guards) != 2 {
		t.Fatal(err, guards)
	}
	peer, err := x.peer(exit)
	if err != nil {
		t.Fatal(err)
	}
	for _, g := range guards {
		t.Run(g.OwnerKind, func(t *testing.T) {
			lock, role := &x.rules, "forward"
			if g.OwnerKind == "chain" {
				lock, role = &x.chains, "exit"
			}
			if !lock.claim(g.OwnerID) {
				t.Fatal("edit busy")
			}
			c := &Call{App: x.App, Ctx: x.ctx, editGuard: lock}
			plan := &dnsSnapshot{Owner: nft.OwnerRef{Kind: g.OwnerKind, ID: g.OwnerID}, Revision: 2, Epoch: 2, Endpoints: g.Endpoints,
				Items: engine.Group{exit: {{Role: role}, {Role: role}}}, Nodes: map[int64]dnsNode{exit: {ID: peer.Identity, Session: peer.SID}}}
			var sent []string
			x.rpc = func(ctx context.Context, id int64, sid, method string, in, out any) error {
				switch method {
				case "NftUpdateRuntimeConfig":
					q := in.(nft.RuntimeConfig)
					ack := nft.RuntimeAck{Persisted: true, Success: true, NodeID: id, SessionID: sid, ConfigSeq: q.ConfigSeq, DNSRefreshSeconds: *q.DNSRefreshSeconds}
					for _, v := range q.Guards {
						sent = append(sent, v.OwnerKind)
						ack.Guards = append(ack.Guards, v.GuardAck)
					}
					*out.(*nft.RuntimeAck) = ack
				case "NftCheckDomainTargets":
					q := in.(nft.DomainCheck)
					if !lock.claim(g.OwnerID) {
						return errors.New("DNS check blocked pause")
					}
					lock.release(g.OwnerID)
					x.dirty.Store(exit, "pending")
					if err := x.syncRuntime(ctx); err != nil {
						return err
					}
					*out.(*nft.DomainCheckReceipt) = nft.DomainCheckReceipt{Success: true, SessionID: sid, NodeID: id, InstanceID: peer.InstanceID, GuardSeq: q.Guard.GuardSeq, AttemptID: q.AttemptID, Ref: "test-only", RemainingMs: 10000}
				default:
					return errors.New("unexpected command")
				}
				return nil
			}
			got := c.withDomains(func(_ *sql.Tx, d *domainStage) error { return d.require(&preflight{}, plan) })
			if got.Code != 0 || c.editGuard != lock || !lock.busy(g.OwnerID) {
				t.Fatalf("failed to resume edit: %+v", got)
			}
			lock.release(g.OwnerID)
			if len(sent) != 1 || sent[0] == g.OwnerKind {
				t.Errorf("background guard update invalidated %s proof: %v", g.OwnerKind, sent)
			}
			if _, ok := x.dirty.Load(exit); !ok {
				t.Error("background retry dropped")
			}
			sent = nil
			if err := x.syncRuntime(x.ctx); err != nil || len(sent) != 2 {
				t.Errorf("missing retry: %v %v", sent, err)
			}
			if _, ok := x.dirty.Load(exit); ok {
				t.Fatal("confirmed retry still pending")
			}
		})
	}
}
