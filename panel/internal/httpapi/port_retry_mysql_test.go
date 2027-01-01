//go:build dbtest

package httpapi

import (
	"strings"
	"testing"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func TestAutomaticListenerRetry(t *testing.T) {
	x := site(t, "create_ports")
	n := x.node("entry", "192.0.2.121").I("id")
	tid := x.tunnel("import", n, 0)
	x.grant(tid)
	const path = "forward/create"
	input := Row{"requestId": wire.ID(), "name": "auto", "tunnelId": tid, "remoteAddr": "192.0.2.20:3333"}
	query := Row{"requestId": input.S("requestId"), "requestStatus": true}
	tries := 0
	listenerNode(x, func(o wire.Object) (bool, *wire.ListenFailure) {
		tries++
		if tries == 2 {
			// A second browser is looking up the first request while its
			// replacement is still preparing. It must see pending, never clean.
			if got := x.member(path, query, 202).row(); got.I("inPort") != 11001 || got.S("requestId") != input.S("requestId") {
				t.Fatal(got)
			}
		}
		return o.Port == 11000, &wire.ListenFailure{Code: wire.AddressInUse, Network: "udp"}
	})
	x.member(path, input, 0)
	for _, b := range []Row{input, query} {
		r := x.member(path, b, 0).row()
		if !r.Bool("replayed") || r.I("inPort") != 11001 || r.S("requestId") != input.S("requestId") {
			t.Fatal(r)
		}
	}
	change := input.Copy()
	change["inPort"] = 18002
	x.member(path, change, 409)
	change = input.Copy()
	change["requestId"], change["retryOf"] = wire.ID(), input.S("requestId")
	x.member(path, change, 409)
	delete(change, "retryOf")
	x.member(path, change, 0)
	if tries != 3 || x.int("SELECT COUNT(*) FROM operation_request WHERE kind='forward-create'") != 3 ||
		x.int("SELECT COUNT(*) FROM forward WHERE status=1 AND in_port IN (11001,11002)") != 2 || x.int("SELECT COUNT(*) FROM forward_operation") != 0 {
		t.Fatal("duplicate rule, missing avoidance or incomplete cleanup", tries)
	}
}

func TestDualListenerRetry(t *testing.T) {
	x := site(t, "create_dual")
	entry := x.node("entry", "192.0.2.122").I("id")
	exit := x.node("private-exit", "192.0.2.123").I("id")
	tid := x.tunnel("dual", entry, exit)
	x.grant(tid)
	const path = "forward/create"
	body := Row{"requestId": wire.ID(), "name": "dual", "tunnelId": tid, "inPort": 18302, "remoteAddr": "192.0.2.20:3333"}
	busy := true
	listenerNode(x, func(o wire.Object) (bool, *wire.ListenFailure) {
		if (o.Role == "exit" && busy) || o.Role == "entry" && o.Port == 18303 {
			return true, &wire.ListenFailure{Code: wire.AddressInUse, Network: "tcp"}
		}
		return false, nil
	})
	first := x.member(path, body, -1)
	query := Row{"requestId": body.S("requestId"), "requestStatus": true}
	result := first.row()
	if result.S("phase") != "REJECTED_CLEAN" || result.S("listenRole") != "exit" || result.Has("listenPort") || result.S("listenCode") != wire.AddressInUse ||
		strings.Contains(Row(first).S("msg"), "private-exit") || !strings.Contains(Row(first).S("msg"), "出口") ||
		Row(x.member(path, query, -1)).S("msg") != Row(first).S("msg") {
		t.Fatal("wrong rejection or exposure of a private listener", first)
	}
	if x.int("SELECT COUNT(*) FROM operation_request WHERE stage='listen-rejected'") != 3 ||
		x.int("SELECT COUNT(*) FROM forward")+x.int("SELECT COUNT(*) FROM forward_operation")+x.int("SELECT COUNT(*) FROM node_port_reservation") != 0 {
		t.Fatal("retry limit or cleanup failed")
	}
	busy = false
	retry := body.Copy()
	retry["requestId"], retry["retryOf"] = wire.ID(), body.S("requestId")
	x.adminAPI(path, retry, 409)
	changed := retry.Copy()
	changed["inPort"] = 18303
	x.member(path, changed, 409)
	// A rejected reservation rolls back both the new ID and the claim on
	// the cleaned rejection. The original retry can still succeed later.
	x.exec("UPDATE node SET port_end=18301 WHERE id=?", entry)
	if r := x.member(path, retry, -1).row(); r.S("phase") != "NOT_ACCEPTED" || r.S("requestId") != retry.S("requestId") {
		t.Fatal("unexpected rollback", r)
	}
	x.exec("UPDATE node SET port_end=32000 WHERE id=?", entry)
	x.member(path, retry, 0)
	x.member(path, retry, 0)
	other := retry.Copy()
	other["requestId"] = wire.ID()
	conflict := x.member(path, other, 409)
	if data := conflict.row(); data.S("phase") != "RETRIED_ELSEWHERE" || data.S("requestId") != other.S("requestId") ||
		data.S("retryOf") != body.S("requestId") || len(data) != 3 || !strings.Contains(Row(conflict).S("msg"), "请核对转发列表") {
		t.Fatal("copied tab did not receive a scoped conflict", conflict)
	}
	x.member(path, Row{"requestStatus": true, "requestId": other.S("requestId")}, 404)
	if r := x.member(path, query, -1).row(); r.S("phase") != "REJECTED_CLEAN" {
		t.Fatal("original rejection was overwritten", r)
	}
	if x.adminAPI(path, other, 409).row() != nil || x.member(path, changed, 409).row() != nil {
		t.Fatal("unrelated conflict disclosed a previous retry")
	}
	if x.int("SELECT COUNT(*) FROM forward WHERE status=1 AND in_port=18302 AND out_port=11002") != 1 ||
		x.int("SELECT COUNT(*) FROM operation_request WHERE kind='forward-create'") != 4 {
		t.Fatal("fixed entry or manual retry changed")
	}

	// The exit was prepared and cancelled before the entry rejection. An
	// interrupted rollback must not prepare that cancelled exit again.
	x.exec("CREATE TRIGGER hold_dual_cleanup BEFORE DELETE ON forward FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='cleanup interrupted'")
	body["requestId"], body["inPort"] = wire.ID(), 18303
	x.member(path, body, 202)
	x.exec("DROP TRIGGER hold_dual_cleanup")
	if err := x.pendingForwards(x.ctx); err != nil {
		t.Fatal(err)
	}
	got := x.member(path, Row{"requestId": body["requestId"], "requestStatus": true}, -1).row()
	if got.S("phase") != "REJECTED_CLEAN" || got.S("listenRole") != "entry" || got.I("listenPort") != 18303 ||
		x.int("SELECT COUNT(*) FROM forward_operation") != 0 || x.int("SELECT COUNT(*) FROM forward") != 1 {
		t.Fatal("could not resume dual cleanup", got)
	}
	x.exec("UPDATE user_tunnel SET status=0 WHERE tunnel_id=?", tid)
	if x.member(path, other, 409).row() != nil {
		t.Fatal("revoked grant disclosed a previous retry")
	}
}

func TestRetryRequiresConfirmedCleanup(t *testing.T) {
	x := site(t, "create_recheck")
	n := x.node("entry", "192.0.2.124").I("id")
	tid := x.tunnel("import", n, 0)
	x.grant(tid)
	const path = "forward/create"
	var reason *wire.ListenFailure
	listenerNode(x, func(o wire.Object) (bool, *wire.ListenFailure) { return true, reason })
	p := Row{"name": "failed", "tunnelId": tid, "remoteAddr": "192.0.2.20:3333"}
	for _, code := range []string{"", wire.AddressUnavailable, wire.ListenDenied, wire.AddressInUse} {
		if code != "" {
			reason = &wire.ListenFailure{Code: code, Network: "tcp"}
		}
		if code == wire.AddressInUse {
			p["inPort"] = 18080
		}
		p["requestId"] = wire.ID()
		r := x.member(path, p, -1).row()
		if r.S("phase") != "REJECTED_CLEAN" || r.S("listenCode") != code || r.S("listenRole") != "entry" {
			t.Fatal(r)
		}
	}
	if x.int("SELECT COUNT(*) FROM operation_request WHERE kind='forward-create'") != 4 {
		t.Fatal("retried an ineligible refusal")
	}
	delete(p, "inPort")
	p["requestId"] = wire.ID()
	q := Row{"requestId": p.S("requestId"), "requestStatus": true}
	x.exec("CREATE TRIGGER hold_cleanup BEFORE DELETE ON forward FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='cleanup interrupted'")
	x.member(path, p, 202)
	x.member(path, q, 202)
	manual := p.Copy()
	manual["retryOf"], manual["requestId"] = p.S("requestId"), wire.ID()
	x.member(path, manual, 409)
	x.exec("DROP TRIGGER hold_cleanup")
	if err := x.pendingForwards(x.ctx); err != nil {
		t.Fatal(err)
	}
	r := x.member(path, q, -1).row()
	if r.S("listenCode") != wire.AddressInUse || r.S("phase") != "REJECTED_CLEAN" ||
		x.int("SELECT COUNT(*) FROM operation_request WHERE kind='forward-create'") != 5 || x.int("SELECT COUNT(*) FROM node_port_reservation") != 0 {
		t.Fatal("the saved refusal was lost or recovery created a replacement", r)
	}

	// Neither a pending nor a rejected successor proves creation to another tab.
	other := manual.Copy()
	other["requestId"] = wire.ID()
	x.exec("CREATE TRIGGER hold_retry BEFORE DELETE ON forward FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='cleanup interrupted'")
	x.member(path, manual, 202)
	if r := x.member(path, other, 409).row(); r.S("phase") != "RETRIED_ELSEWHERE" {
		t.Fatal("missing conflict for pending retry", r)
	}
	x.exec("DROP TRIGGER hold_retry")
	if err := x.pendingForwards(x.ctx); err != nil {
		t.Fatal(err)
	}
	if r := x.member(path, manual, -1).row(); r.S("phase") != "REJECTED_CLEAN" {
		t.Fatal("retry refusal lost", r)
	}
	if r := x.member(path, other, 409).row(); r.S("phase") != "RETRIED_ELSEWHERE" {
		t.Fatal("missing conflict after failed retry", r)
	}
	x.member(path, Row{"requestStatus": true, "requestId": other.S("requestId")}, 404)
}
