//go:build dbtest

package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/session"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
)

func TestForwardTransactions(t *testing.T) {
	x := site(t, "forward")
	entry := x.node("entry", "192.0.2.4").I("id")
	exit := x.node("exit", "192.0.2.5").I("id")
	tid := x.tunnel("dual", entry, exit)
	g := x.grant(tid)
	base := x.rpc
	var fail string
	x.rpc = func(ctx context.Context, node int64, sid, method string, in, out any) error {
		if !x.online[node] {
			return errors.New("offline")
		}
		if fail == method {
			fail = ""
			if method == "AddService" {
				x.online[exit] = false
			}
			return session.ErrUnknown
		}
		switch method {
		case "ResumeService":
			req := in.(gost.ResumeServicesRequest)
			if req.Limiter == nil {
				return wire.Convert(Row{"status": "resumed"}, out)
			}
			return wire.Convert(Row{"limiter": *req.Limiter}, out)
		case "ConfirmPause":
			ack := map[string]string{}
			for _, n := range in.(gost.PauseServicesRequest).Services {
				ack[n] = "stopped"
			}
			return wire.Convert(ack, out)
		}
		return base(ctx, node, sid, method, in, out)
	}
	run := func() {
		t.Helper()
		if e := x.pendingForwards(x.ctx); e != nil {
			t.Fatal(e)
		}
	}
	body := Row{"name": "first", "tunnelId": tid, "inPort": 15222, "remoteAddr": "[2001:db8::1]:80,lab.test:443", "strategy": "round", "forwardEngine": "gost"}
	x.member("forward/create", body, 0)
	id := x.int("SELECT id FROM forward WHERE name='first'")
	ref := Row{"id": id}
	assertState := func(status int64) {
		t.Helper()
		r := x.one("SELECT * FROM forward WHERE id=?", id)
		if r.I("status") != status {
			t.Fatalf("status=%d want=%d", r.I("status"), status)
		}
	}
	noPending := func() {
		t.Helper()
		if x.int("SELECT count(*) FROM forward_operation") != 0 || x.int("SELECT count(*) FROM node_port_reservation") != 0 {
			t.Fatal("retained operation or port")
		}
	}
	noPending()
	x.member("forward/create", body, -1)
	body["id"] = id
	body["userId"] = 1
	body["inPort"] = 15223
	fail = "UpdateService"
	x.member("forward/update", x.preparedEdit(x.user, "forward", body), -1)
	assertState(1)
	noPending()
	if x.int("SELECT in_port FROM forward WHERE id=?", id) != 15222 {
		t.Fatal("edit did not roll back")
	}
	// A previous generation can finish draining just as the user submits
	// another change. Short background maintenance must yield to the edit.
	pendingCleanup := func() {
		t.Helper()
		if !x.rules.claimBackground(id) {
			t.Fatal("rule unexpectedly busy")
		}
		timer := time.AfterFunc(40*time.Millisecond, func() { x.rules.release(id) })
		t.Cleanup(func() { timer.Stop() })
	}
	confirmed := x.preparedEdit(x.user, "forward", body)
	pendingCleanup()
	x.member("forward/update", confirmed, 0)
	x.member("forward/update-order", Row{"forwards": []Row{{"id": id, "inx": 6}, {"id": 991, "inx": 7}}}, -1)
	if x.int("SELECT inx FROM forward WHERE id=?", id) != 0 {
		t.Fatal("unauthorized partial reorder")
	}
	x.member("forward/update-order", Row{"forwards": []Row{{"id": id, "inx": 8}}}, 0)
	if x.int("SELECT inx FROM forward WHERE id=?", id) != 8 {
		t.Fatal("order")
	}
	name := fmt.Sprintf("%d_%d_%d", id, x.uid, g.I("id"))
	upload := func(node int64, s string, d, u int64, status int) {
		t.Helper()
		i, _ := x.info(node)
		raw, _ := json.Marshal(wire.TrafficReportItem{N: s, D: d, U: u})
		res := x.reports(x.ctx, i, wire.Report{Type: wire.Upload, Session: i.ID, Data: raw})
		if res.Status != 400 {
			t.Fatal("v2 unexpectedly accepted legacy input")
		}
		res = x.upload(x.ctx, i, raw)
		if res.Status != status {
			t.Fatalf("upload %s=%d expected=%d", s, res.Status, status)
		}
	}
	upload(exit, name+"_tcp", 3, 4, 403)
	upload(entry, name+"_tls", 4, 5, 403)
	upload(entry, name+"_tcp", -1, 20, 400)
	upload(entry, "not_rule", 1, 1, 400)
	upload(entry, name+"_tcp", 5, 7, 200)
	upload(exit, name+"_tls", 8, 10, 200)
	for table, key := range map[string]int64{"user": x.uid, "user_tunnel": g.I("id"), "forward": id} {
		r := x.one("SELECT in_flow,out_flow FROM "+table+" WHERE id=?", key)
		if r.I("in_flow") != 30 || r.I("out_flow") != 40 {
			t.Fatalf("%s mischarged %v", table, r)
		}
	}
	x.online[exit] = false
	pendingCleanup()
	x.member("forward/pause", ref, 202)
	assertState(-2)
	if x.int("SELECT remaining FROM forward_operation WHERE forward_id=?", id) != 8 {
		t.Fatal("unconfirmed exit lost")
	}
	x.online[exit] = true
	run()
	assertState(0)
	noPending()
	x.member("forward/resume", ref, 0)
	assertState(1)
	x.exec("UPDATE user_tunnel SET flow=1 WHERE id=?", g.I("id"))
	upload(entry, name+"_udp", 1<<30, 0, 200)
	assertState(-2)
	run()
	assertState(0)
	x.member("forward/resume", ref, -1)
	assertState(0)
	x.exec("UPDATE user_tunnel SET in_flow=0,out_flow=0 WHERE id=?", g.I("id"))
	x.member("forward/resume", ref, 0)
	x.online[entry] = false
	x.member("forward/pause", ref, 202)
	if x.int("SELECT remaining FROM forward_operation WHERE forward_id=?", id) != 3 {
		t.Fatal("pause acknowledgement mask")
	}
	x.member("forward/delete", ref, -1)
	x.member("forward/force-delete", ref, 403)
	receipt := x.adminAPI("tunnel/user/remove", Row{"expectedUserId": x.uid, "id": g.I("id")}, 0).row()
	if !receipt.Bool("stopPending") || !receipt.Bool("cleanupPending") {
		t.Fatal("must distinguish grant revocation from an offline node's stop", receipt)
	}
	run()
	if x.int("SELECT remaining FROM forward_operation WHERE forward_id=?", id) != 7 || x.int("SELECT count(*) FROM node_port_reservation WHERE owner_id=?", id) != 2 {
		t.Fatal("detached ports or partial cleanup")
	}
	x.adminAPI("forward/confirm-retired", Row{"id": id, "nodeId": entry, "confirmedRetired": "true"}, -1)
	x.adminAPI("forward/confirm-retired", Row{"id": id, "nodeId": entry, "confirmedRetired": true}, 0)
	noPending()
	x.online[entry] = true
	x.grant(tid)
	delete(body, "id")
	fail = "AddService"
	x.member("forward/create", body, -1)
	id = x.int("SELECT id FROM forward WHERE name='first'")
	assertState(-3)
	x.online[exit] = true
	run()
	assertState(-1)
	noPending()
	body["id"] = id
	x.member("forward/update", x.preparedEdit(x.user, "forward", body), 0)
	assertState(1)
	x.member("forward/delete", Row{"id": id}, 0)
	noPending()
	if x.int("SELECT COUNT(*) FROM forward") != 0 {
		t.Fatal("not removed")
	}
}
func TestForwardTargets(t *testing.T) {
	for _, invalid := range []string{"::1:443", "[host]:2", "[127.0.0.1]:22", "lab.test:65536", "a:", "a:80,b", "x:0", strings.Repeat("game.test:443,", 8) + "game.test:443"} {
		if _, err := destinations(invalid, ""); err == nil {
			t.Errorf("accepted %q", invalid)
		}
	}
	normal := "[fd00::7]:443," + strings.Repeat("alt.test:8443,", 6) + "10.0.0.1:1"
	if got, err := destinations(normal, ""); err != nil || got != normal {
		t.Fatal(got, err)
	}
}
