//go:build dbtest

package httpapi

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/panel/internal/session"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
)

// Simulate a still connected peer which never confirms a service change. Use
// shorter caller deadlines to exercise the normal reconcile path without sleeps.
func TestCleanupReceipts(t *testing.T) {
	x := site(t, "cleanup_steps")
	a, b := x.node("first", "192.0.2.1").I("id"), x.node("last", "192.0.2.2").I("id")
	tid := x.tunnel("dual", a, b)
	x.grant(tid)
	x.member("forward/create", Row{"name": "sample", "tunnelId": tid, "inPort": 19333, "remoteAddr": "192.0.2.9:80"}, 0)
	id := x.int("SELECT id FROM forward")
	x.online[a], x.online[b] = false, false
	x.adminAPI("forward/force-delete", Row{"id": id}, 0)
	x.online[a], x.online[b] = true, true
	var commands []string
	hung := true
	x.rpc = func(ctx context.Context, n int64, s, m string, in, out any) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		name := m
		if req, ok := in.(gost.DeleteServicesRequest); ok {
			name = req.Services[0]
		}
		commands = append(commands, name)
		if n == a && hung {
			<-ctx.Done()
			return session.ErrUnknown
		}
		return nil
	}
	ctx, stop := context.WithTimeout(x.ctx, 900*time.Millisecond)
	defer stop()
	if err := x.processForward(ctx, id); err == nil || x.int("SELECT remaining FROM forward_operation WHERE forward_id=?", id) != 7 || x.int("SELECT count(*) FROM node_port_reservation WHERE owner_id=?", id) == 0 {
		t.Fatal("stalled entry prevented the healthy exit's cleanup or released the claim", err, commands)
	}
	hung = false
	commands = nil
	if err := x.processForward(x.ctx, id); err != nil || len(commands) != 3 || slices.ContainsFunc(commands, func(s string) bool { return strings.HasSuffix(s, "_tls") }) || x.int("SELECT count(*) FROM node_port_reservation WHERE owner_id=?", id) != 0 {
		t.Fatal("repeated a confirmed service", commands, err)
	}
	// v1 orphan row. Before per-resource receipts existed, remaining defaulted to -1.
	x.exec("INSERT INTO forward_operation(forward_id,token,target_tunnel,old_entry,old_name,new_entry,new_name) VALUES(8000,'legacy',?,?,'8000_2_3',?,'8000_2_3')", tid, a, a)
	commands = nil
	if err := x.processForward(x.ctx, 8000); err != nil || !slices.Equal(commands, []string{"8000_2_3_tcp", "8000_2_3_udp"}) {
		t.Fatal("unsettled legacy claim", commands, err)
	}
	x.exec("INSERT INTO forward_operation(forward_id,token,target_tunnel,old_entry,old_name,new_entry,new_name,remaining,operation_type) VALUES(8000,'interrupted',?,?,'8000_2_3',?,'8000_2_3',2,'remove')", tid, a, a)
	commands = nil
	send := x.rpc
	x.rpc = func(ctx context.Context, n int64, s, m string, in, out any) error {
		x.exec("UPDATE forward_operation SET token='replacement' WHERE forward_id=8000")
		return send(ctx, n, s, m, in, out)
	}
	if err := x.processForward(x.ctx, 8000); err == nil || x.int("SELECT count(*) FROM forward_operation WHERE forward_id=8000 AND token='replacement' AND remaining=2") != 1 || !slices.Equal(commands, []string{"8000_2_3_udp"}) {
		t.Fatal("stale final receipt changed new intent", commands, err)
	}
	x.rpc = send
	if err := x.processForward(x.ctx, 8000); err != nil || x.int("SELECT count(*) FROM forward_operation") != 0 {
		t.Fatal("UDP still pending", err)
	}
}

func TestChainCleanupIsolation(t *testing.T) {
	x := site(t, "cleanup_chain")
	a, b := x.node("first", "192.0.2.1").I("id"), x.node("last", "192.0.2.2").I("id")
	f := Row{"name": "test", "inNodeId": a, "inPort": 18101, "targetHost": "example.test", "targetPort": 8080, "protocol": "tcp", "hops": []route.Hop{{NodeIDs: []int64{b}}}}
	x.adminAPI("forward-chain/create", f, 0)
	id := x.int("SELECT id FROM forward_chain")
	x.online[a], x.online[b] = false, false
	x.adminAPI("forward-chain/delete", Row{"id": id}, 202)
	x.online[a], x.online[b] = true, true
	var called []int64
	x.rpc = func(ctx context.Context, n int64, s, m string, in, out any) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		called = append(called, n)
		if n == a {
			<-ctx.Done()
			return session.ErrUnknown
		}
		return nil
	}
	ctx, stop := context.WithTimeout(x.ctx, 900*time.Millisecond)
	defer stop()
	var pending []route.Resource
	err := x.clearChain(ctx, id, false)
	raw := x.one("SELECT resources FROM chain_cleanup WHERE chain_id=?", id)
	if !errors.Is(err, session.ErrUnknown) || wire.Decode([]byte(raw.S("resources")), &pending) != nil || len(pending) == 0 || slices.ContainsFunc(pending, func(r route.Resource) bool { return r.Node != a }) || !slices.Contains(called, b) {
		t.Fatal("pending exit after slow entry", err, called, pending)
	}
	x.rpc = func(ctx context.Context, n int64, s, m string, in, out any) error {
		if n != a {
			t.Fatal("repeated healthy exit")
		}
		return nil
	}
	if err := x.reconcileChain(x.ctx, id); err != nil || x.int("SELECT COUNT(*) FROM forward_chain") != 0 || x.int("SELECT count(*) FROM chain_cleanup") != 0 {
		t.Fatal("pending chain was not settled", err)
	}
}
