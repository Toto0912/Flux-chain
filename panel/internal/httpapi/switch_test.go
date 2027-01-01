//go:build dbtest

package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

// Revoke the grant after the GOST node accepts the service and before
// finishGost can commit it. Exercise the actual HTTP grant and SQL paths.
func TestSwitchRevocationWins(t *testing.T) {
	x := site(t, "transition")
	node := x.nftNode(1)
	tunnel := x.tunnel("revoked", node, 0)
	grant := x.grant(tunnel)
	id := x.rule(tunnel, "bound", 16581)
	x.exec("UPDATE forward SET status=-3,forward_engine='nftables',effective_engine='nftables',confirmed_rev=3,desired_rev=3,policy_epoch=7 WHERE id=?", id)
	f := x.one("SELECT * FROM forward WHERE id=?", id)
	goal := f.Copy()
	goal["forward_engine"], goal["effective_engine"], goal["status"] = "gost", "gost", 1
	owner := nft.OwnerRef{Kind: "forward", ID: id}
	var dest endpoint
	if err := x.DB.Tx(x.ctx, func(tx *sql.Tx) error {
		sw, e := engine.StartSwitch(x.ctx, tx, owner, "gost", 3, goal)
		if e != nil {
			return e
		}
		task, e := engine.LoadSwitch(x.ctx, tx, owner)
		if e != nil {
			return e
		}
		if e = task.Step(x.ctx, tx, "DEPLOYING_GOST"); e != nil {
			return e
		}
		dest, e = currentEnd(x.ctx, tx, f)
		if e != nil {
			return e
		}
		op := intent(dest, dest, f, "deploy")
		op["engine_op_id"] = sw
		if _, e = store.Insert(x.ctx, tx, "forward_operation", op); e != nil {
			return e
		}
		return reserveGost(x.ctx, tx, forwardSpec{Rule: f, Tunnel: Row{"in_node_id": node}}, sw, "GOST_PENDING")
	}); err != nil {
		t.Fatal(err)
	}
	if !x.rules.claim(id) {
		t.Fatal("guard")
	}
	defer x.rules.release(id)
	adds := 0
	seen := map[string]bool{}
	x.rpc = func(ctx context.Context, n int64, sid, method string, in, out any) error {
		if n != node {
			t.Fatal("wrong node")
		}
		switch method {
		case "AddService":
			adds++
			x.adminAPI("tunnel/user/remove", Row{"expectedUserId": x.uid, "id": grant.I("id")}, 0)
			if x.int("SELECT COUNT(*) FROM forward") != 0 || x.int("SELECT COUNT(*) FROM node_port_reservation") != 1 {
				t.Fatal("claims lost")
			}
		case "DeleteService":
			if adds > 0 {
				for _, name := range in.(gost.DeleteServicesRequest).Services {
					seen[name] = true
				}
			}
		default:
			t.Fatal(method)
		}
		return nil
	}
	if e := x.resumeToGost(x.ctx, owner); !errors.Is(e, store.ErrConflict) {
		t.Fatalf("unexpected switch result %v", e)
	}
	if adds != 1 || !seen[dest.Name+"_tcp"] || !seen[dest.Name+"_udp"] {
		t.Fatal("revoked listener not closed", seen)
	}
	if e := x.processForward(x.ctx, id); e != nil {
		t.Fatal(e)
	}
	if adds != 1 || x.int("SELECT COUNT(*) FROM forward_operation") != 0 || x.int("SELECT COUNT(*) FROM node_port_reservation") != 0 || x.int("SELECT COUNT(*) FROM engine_switch WHERE phase='CANCELLED' AND finished_at IS NOT NULL AND JSON_EXTRACT(node_details,'$.goal') IS NULL") != 1 {
		t.Fatal("stale intent")
	}
}

func TestUnconfirmedGostTailPreventsSwitch(t *testing.T) {
	x := site(t, "uncertain")
	node := x.nftNode(1)
	tunnel := x.tunnel("gost-tail", node, 0)
	x.grant(tunnel)
	id := x.rule(tunnel, "gost-tail", 16582)
	adds, checks := 0, 0
	x.rpc = func(ctx context.Context, n int64, sid, method string, in, out any) error {
		if n != node {
			t.Fatal("wrong peer")
		}
		switch method {
		case "DeleteService":
			if in.(gost.DeleteServicesRequest).UDPHandoff {
				checks++
				return &wire.RemoteError{Kind: wire.TailUnconfirmed}
			}
		case "AddService":
			adds++
		default:
			t.Fatal("unexpected publication", method)
		}
		return nil
	}
	body := Row{"id": id, "name": "gost-tail", "tunnelId": tunnel, "forwardEngine": "nftables", "inPort": 16582, "remoteAddr": "203.0.113.9:7777"}
	x.member("forward/update", x.preparedEdit(x.user, "forward", body), -1)
	if checks != 1 || adds != 1 {
		t.Fatalf("checks=%d restored=%d", checks, adds)
	}
	if x.int("SELECT COUNT(*) FROM forward WHERE status=1 AND effective_engine='gost' AND desired_rev=confirmed_rev") != 1 || x.int("SELECT COUNT(*) FROM engine_switch WHERE phase='RESTORED' AND finished_at IS NOT NULL") != 1 || x.int("SELECT COUNT(*) FROM engine_operation WHERE phase='FAILED' AND error LIKE '%计量%'") != 1 {
		t.Fatal("failed to restore prior service")
	}
	for _, table := range []string{"forward_operation", "engine_resource", "node_port_reservation", "engine_operation_command"} {
		if x.int("SELECT COUNT(*) FROM "+table) != 0 {
			t.Fatal(table)
		}
	}
}
