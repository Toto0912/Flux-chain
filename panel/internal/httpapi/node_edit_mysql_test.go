//go:build dbtest

package httpapi

import (
	"context"
	"testing"
)

func (x *testSite) disableNode(id int64) Row {
	preview := x.adminAPI("node/nft/impact", Row{"id": id}, 0).row()
	req := editOne(id, "nftEnabled", true, false)
	req["impactStamp"] = preview.S("impactStamp")
	return req
}

func TestNodeFieldEdits(t *testing.T) {
	x := site(t, "node_edits")
	n := x.node("edge", "192.0.2.5")
	id := n.I("id")
	tid := x.tunnel("direct", id, 0)
	x.grant(tid)
	f := x.rule(tid, "old", 15001)
	second := x.rule(tid, "other", 15002)
	x.adminAPI("node/update", editOne(id, "nftEnabled", false, true), 0)
	x.exec("UPDATE forward SET status=0,forward_engine='nftables',effective_engine='nftables',desired_rev=1 WHERE id=?", f)
	x.calls = nil
	rename := editOne(id, "name", "edge", "renamed")
	x.adminAPI("node/update", n, 409)
	x.adminAPI("node/update", rename, 0)
	first := x.one("SELECT * FROM node WHERE id=?", id)
	if !first.Bool("nft_enabled") || first.S("nft_admin_state") == "DRAINING" || len(x.calls) != 0 || first.S("name") != "renamed" {
		t.Fatal("stale rename changed unrelated node state")
	}
	x.adminAPI("node/update", rename, 0)
	x.adminAPI("node/update", Row{"id": id, "original": Row{"name": "edge", "portSta": 11000}, "changes": Row{"name": "stale", "portSta": 10900}}, 409)
	x.adminAPI("node/update", editOne(id, "secret", "", "test"), -1)
	x.adminAPI("node/update", editOne(id, "nftEnabled", true, false), 409)
	x.adminAPI("node/update", Row{"id": id, "retryProtocol": true, "name": "old"}, -1)
	preview := x.adminAPI("node/nft/impact", Row{"id": id}, 0).row()
	if !sameEditValue(preview["rules"], []Row{{"kind": "forward", "id": f, "name": "old", "status": 0}}) {
		t.Fatal("first preview", preview)
	}
	req := x.disableNode(id)
	x.exec("UPDATE forward SET status=0,forward_engine='nftables',effective_engine='nftables',desired_rev=1 WHERE id=?", second)
	stale := x.adminAPI("node/update", req, 409).row()
	if !stale.Bool("reviewAgain") {
		t.Fatal("missing new review")
	}
	x.exec("UPDATE forward SET forward_engine='gost',effective_engine='gost' WHERE id=?", f)
	x.adminAPI("node/update", req, 409)
	next := x.adminAPI("node/nft/impact", Row{"id": id}, 0).row()
	if next.S("impactStamp") == preview.S("impactStamp") || next.I("forwardCount") != preview.I("forwardCount") ||
		!sameEditValue(next["rules"], []Row{{"kind": "forward", "id": second, "name": "other", "status": 0}}) {
		t.Fatal("same count but different owner", next)
	}
	now := x.one("SELECT * FROM node WHERE id=?", id)
	if !sameEditValue(publicNode(first), publicNode(now)) || now.I("updated_time") != first.I("updated_time") || now.I("nft_policy_epoch") != first.I("nft_policy_epoch") || len(x.calls) != 0 {
		t.Fatal("unexpected mutation on conflict or retry")
	}
	x.adminAPI("node/update", x.disableNode(id), 202)
}

func TestNodeEditInputs(t *testing.T) {
	x := site(t, "node_inputs")
	id := x.node("Local", "192.0.2.5").I("id")
	tid := x.tunnel("direct", id, 0)
	raw := "192.0.2.5, 192.0.2.6"
	x.adminAPI("node/update", editOne(id, "ip", "192.0.2.5", raw), 0)
	x.adminAPI("node/update", editOne(id, "name", "Local", "renamed"), 0)
	want := "192.0.2.5,192.0.2.7"
	x.adminAPI("node/update", editOne(id, "ip", raw, want), 0)
	x.adminAPI("node/update", editOne(id, "ip", raw, "192.0.2.9"), 409)
	if x.one("SELECT in_ip FROM tunnel WHERE id=?", tid).S("in_ip") != want {
		t.Fatal("wrong tunnel addresses")
	}
	x.calls = nil
	mixed := Row{"id": id, "original": Row{"name": "renamed", "http": 0, "nftEnabled": false},
		"changes": Row{"name": "draft", "http": 1, "nftEnabled": true}}
	x.adminAPI("node/update", mixed, -1)
	saved := x.one("SELECT name,ip,http,nft_enabled FROM node WHERE id=?", id)
	if len(x.calls) != 0 || saved.S("name") != "renamed" || saved.S("ip") != want || saved.Bool("http") || saved.Bool("nft_enabled") {
		t.Fatal("mixed edit must not make partial changes", saved, x.calls)
	}
}

func TestNodeProtocolDispatch(t *testing.T) {
	x := site(t, "node_protocol_edit")
	id := x.node("edge", "192.0.2.5").I("id")
	tid := x.tunnel("direct", id, 0)
	x.grant(tid)
	x.rule(tid, "reserved", 14501)
	x.calls = nil
	changes := Row{"name": "draft", "portSta": 16000, "tls": 1}
	req := Row{"id": id, "original": Row{"name": "edge", "portSta": 11000, "tls": 0}, "changes": changes}
	rejected := func(code int64, attempted bool) {
		t.Helper()
		out := x.adminAPI("node/update", req, code).row()
		n := x.one("SELECT name,port_sta,tls FROM node WHERE id=?", id)
		if out["protocolAttempted"] != attempted || n.S("name") != "edge" || n.I("port_sta") != 11000 || n.Bool("tls") {
			t.Fatal("incorrect dispatch or partial update", out, n)
		}
	}
	rejected(-1, false) // Existing port would be outside the new range.
	changes["portSta"] = 14000
	x.online[id] = false
	rejected(-1, false)
	x.online[id] = true
	if len(x.calls) != 0 {
		t.Fatal("dispatched before validation", x.calls)
	}

	call := x.rpc
	x.rpc = func(ctx context.Context, node int64, sid, op string, in, out any) error {
		x.calls = append(x.calls, op)
		return context.DeadlineExceeded
	}
	rejected(-1, true)
	if len(x.calls) != 1 || x.calls[0] != "SetProtocol" {
		t.Fatal("lost reply caused a retry", x.calls)
	}
	x.calls = nil
	// Another rule can reserve a port while the node is acknowledging the edit.
	x.rpc = func(ctx context.Context, node int64, sid, op string, in, out any) error {
		if len(x.calls) == 0 {
			x.rule(tid, "concurrent", 13999)
		}
		return call(ctx, node, sid, op, in, out)
	}
	rejected(-1, true)
	if len(x.calls) != 2 || x.calls[0] != "SetProtocol" || x.calls[1] != "SetProtocol" {
		t.Fatal("expected dispatch and compensation", x.calls)
	}

	x.calls = nil
	x.rpc = call
	changes["portSta"] = 13000
	x.adminAPI("node/update", req, 0)
	x.adminAPI("node/update", req, 0)
	n := x.one("SELECT name,port_sta,tls FROM node WHERE id=?", id)
	if n.S("name") != "draft" || n.I("port_sta") != 13000 || !n.Bool("tls") || len(x.calls) != 1 || x.calls[0] != "SetProtocol" {
		t.Fatal("corrected edit or replay", n, x.calls)
	}
}

func rateEdit(id, tunnel int64, from, to any) Row {
	req := editOne(id, "speed", from, to)
	req["expectedTunnelId"] = tunnel
	return req
}

func TestLimitFieldEdits(t *testing.T) {
	x := site(t, "limit_edits")
	nid := x.node("n", "192.0.2.8").I("id")
	tid := x.tunnel("t", nid, 0)
	second := x.tunnel("other", nid, 0)
	id := x.adminAPI("speed-limit/create", Row{"name": "normal", "speed": 12, "tunnelId": tid, "tunnelName": "t"}, 0).row().I("id")
	change := rateEdit(id, tid, 12, 18)
	x.adminAPI("speed-limit/update", change, 0)
	x.calls = nil
	x.adminAPI("speed-limit/update", editOne(id, "name", "normal", "new"), 0)
	x.adminAPI("speed-limit/update", change, 0)
	x.adminAPI("speed-limit/update", rateEdit(id, tid, 12, "18"), 0)
	x.adminAPI("speed-limit/update", rateEdit(id, tid, 12, 14), 409)
	x.adminAPI("speed-limit/update", editOne(id, "status", 1, 0), -1)
	move := editOne(id, "tunnelId", tid, second)
	move["expectedTunnelName"] = "renamed"
	x.adminAPI("speed-limit/update", move, 409)
	s := x.one("SELECT * FROM speed_limit WHERE id=?", id)
	if s.I("speed") != 18 || s.S("name") != "new" || s.I("tunnel_id") != tid || s.I("status") != 1 || len(x.calls) != 0 || x.int("SELECT definition_rev FROM limiter_sync WHERE speed_id=?", id) != 2 {
		t.Fatal("rename or replay changed limiter", s)
	}
	move["expectedTunnelName"] = "other"
	x.adminAPI("speed-limit/update", move, 0)
	if x.int("SELECT tunnel_id FROM speed_limit WHERE id=?", id) != second {
		t.Fatal("move failed")
	}
}

func TestRateEditChecksOriginalTunnel(t *testing.T) {
	x := site(t, "limit_owner")
	a := x.tunnel("first", x.node("edge A", "192.0.2.8").I("id"), 0)
	node := x.node("edge B", "192.0.2.9").I("id")
	b := x.tunnel("second", node, 0)
	id := x.adminAPI("speed-limit/create", Row{"name": "base", "speed": 8, "tunnelId": a, "tunnelName": "first"}, 0).row().I("id")
	stale := rateEdit(id, a, 8, 12)
	move := editOne(id, "tunnelId", a, b)
	move["expectedTunnelName"] = "second"
	combo := Row{"id": id, "expectedTunnelId": a, "expectedTunnelName": "second",
		"original": Row{"speed": 8, "tunnelId": a}, "changes": Row{"speed": 12, "tunnelId": b}}
	x.adminAPI("speed-limit/update", move, 0)
	g := x.grant(b)
	x.adminAPI("tunnel/user/update", grantEdit(x.uid, g.I("id"), "speedId", nil, id), 0)
	revision := func() int64 {
		return x.int("SELECT definition_rev FROM limiter_sync WHERE speed_id=? AND node_id=?", id, node)
	}
	rev := revision()
	x.calls = nil
	x.adminAPI("speed-limit/update", stale, 409)
	x.adminAPI("speed-limit/update", editOne(id, "speed", 8, 12), 409)
	x.adminAPI("speed-limit/update", combo, 409) // Only the binding, not the rate, was changed.
	undo := editOne(id, "tunnelId", b, a)
	undo["expectedTunnelName"] = "first"
	x.adminAPI("speed-limit/update", undo, -1)
	if len(x.calls) != 0 || revision() != rev || x.int("SELECT speed FROM speed_limit WHERE id=? AND tunnel_id=?", id, b) != 8 ||
		x.int("SELECT speed_id FROM user_tunnel WHERE id=? AND tunnel_id=?", g.I("id"), b) != id {
		t.Fatal("stale editor affected a different tunnel", x.calls)
	}
	x.adminAPI("speed-limit/update", rateEdit(id, b, 8, 12), 0)
	if revision() != rev+1 || x.int("SELECT speed FROM speed_limit WHERE id=?", id) != 12 {
		t.Fatal("confirmed rate change missing")
	}
	x.calls = nil
	x.adminAPI("speed-limit/update", stale, 409) // Same rate on a different tunnel is not a replay.
	x.adminAPI("speed-limit/update", combo, 0)
	if len(x.calls) != 0 || revision() != rev+1 {
		t.Fatal("completed move and rate replayed to node")
	}

	// A fresh joint move and rate change also needs the original binding.
	other := x.adminAPI("speed-limit/create", Row{"name": "spare", "speed": 8, "tunnelId": a, "tunnelName": "first"}, 0).row().I("id")
	combo["id"] = other
	combo["expectedTunnelId"] = b
	x.adminAPI("speed-limit/update", combo, 409)
	combo["expectedTunnelId"] = a
	x.adminAPI("speed-limit/update", combo, 0)
	x.calls = nil
	x.adminAPI("speed-limit/update", combo, 0)
	if len(x.calls) != 0 || x.int("SELECT speed FROM speed_limit WHERE id=? AND tunnel_id=?", other, b) != 12 {
		t.Fatal("joint move failed or resent on replay")
	}
}
