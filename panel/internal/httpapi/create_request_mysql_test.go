//go:build dbtest

package httpapi

import (
	"context"
	"database/sql"
	"strconv"
	"testing"

	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/session"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

func TestNewRuleRequestIdentity(t *testing.T) {
	x := site(t, "create_retry")
	entry := x.node("entry", "192.0.2.10").I("id")
	other := x.node("exit", "192.0.2.11").I("id")
	tid := x.tunnel("fixed", entry, 0)
	g := x.grant(tid)
	rid := wire.ID()
	body := Row{"name": "saved", "tunnelId": tid, "inPort": 15810, "remoteAddr": "192.0.2.110:443", "forwardEngine": "gost", "requestId": rid}
	for _, bad := range []any{nil, "", "123", "32c488ec269d416f9cd380AFCA8d7e27", 4} {
		b := body.Copy()
		b["requestId"] = bad
		for _, k := range []string{"forward", "forward-chain"} {
			x.adminAPI(k+"/create", b, -1)
		}
	}
	if x.int("SELECT COUNT(*) FROM operation_request WHERE kind LIKE '%-create'") != 0 {
		t.Fatal("invalid id registered")
	}
	x.member("forward/create", body, 0)
	id := x.int("SELECT id FROM forward WHERE in_port=15810")
	n := len(x.calls)
	answer := x.member("forward/create", body, 0).row()
	if answer.I("id") != id || answer.I("inPort") != 15810 || !answer.Bool("replayed") || n != len(x.calls) {
		t.Fatal("fixed port replay triggered work", answer)
	}
	again := body.Copy()
	again["requestId"] = wire.ID()
	if r := x.member("forward/create", again, -1).row(); r.S("phase") != "NOT_ACCEPTED" || r.S("requestId") != again.S("requestId") {
		t.Fatal("port refusal must not consume the request", r)
	}
	if x.int("SELECT count(*) FROM operation_request WHERE request_id=?", again.S("requestId")) != 0 {
		t.Fatal("rolled back key kept")
	}
	again["inPort"] = 15811
	x.member("forward/create", again, 0)
	x.adminAPI("forward/create", Row{"requestStatus": true, "requestId": rid}, 404)
	admin := body.Copy()
	admin["inPort"] = 15812
	x.adminAPI("forward/create", admin, 0)
	x.adminAPI("forward-chain/create", Row{"name": "distinct", "inNodeId": entry, "protocol": "tcp", "inPort": 15813, "hops": []Row{{"nodeIds": []int64{other}}}, "remoteAddr": "192.0.2.110:443", "requestId": rid}, 0)
	if x.int("SELECT count(*) FROM operation_request WHERE request_id=?", rid) != 3 {
		t.Fatal("cross actor dedupe")
	}
	x.exec("UPDATE forward SET status=-1 WHERE id=?", id)
	if r := x.member("forward/create", body, -1).row(); r.S("phase") != "FAILED" {
		t.Fatal("failure hidden", r)
	}
	x.exec("UPDATE user_tunnel SET status=0 WHERE id=?", g.I("id"))
	if r := x.member("forward/create", body, 410).row(); len(r) > 0 {
		t.Fatal("no authority but got result")
	}
	x.exec("UPDATE user_tunnel SET status=1 WHERE id=?", g.I("id"))
	x.exec("DELETE FROM forward WHERE id=?", id)
	x.member("forward/create", body, 410)
	if x.int("SELECT count(*) FROM forward WHERE in_port=15810") != 0 {
		t.Fatal("old request recreated rule")
	}
}

func TestCompetingDomainCreate(t *testing.T) {
	x := site(t, "create_preview")
	node := x.nftNode(1)
	tid := x.tunnel("preview", node, 0)
	x.grant(tid)
	rid := wire.ID()
	body := Row{"name": "domain", "tunnelId": tid, "forwardEngine": "nftables", "remoteAddr": "game.test:443", "inPort": 16040, "requestId": rid}
	checks, attempts := 0, 0
	x.rpc = func(ctx context.Context, id int64, sid, method string, in, out any) error {
		if method != "NftCheckDomainTargets" {
			attempts++
			return session.ErrUnknown
		}
		checks++
		if checks > 2 {
			t.Fatal("replayed check")
		}
		if x.int("SELECT count(*) FROM operation_request WHERE request_id=?", rid)+x.int("SELECT last_op_seq FROM authority_counter")+x.int("SELECT count(*) FROM forward") != 0 {
			t.Fatal("preview reserved a number")
		}
		if checks == 1 {
			x.member("forward/create", body, 202)
		}
		q := in.(nft.DomainCheck)
		*out.(*nft.DomainCheckReceipt) = nft.DomainCheckReceipt{Success: true, SessionID: sid, NodeID: id, InstanceID: "inst-1", GuardSeq: q.Guard.GuardSeq, AttemptID: q.AttemptID, Ref: "memory-only", RemainingMs: 10000}
		return nil
	}
	a := x.member("forward/create", body, 202).row()
	if !a.Bool("replayed") || a.I("inPort") != 16040 || checks != 2 || x.int("SELECT COUNT(*) FROM engine_operation") != 1 || x.int("SELECT COUNT(*) FROM forward") != 1 || x.int("SELECT count(*) FROM operation_request WHERE request_id=?", rid) != 1 {
		t.Fatal(a, checks, attempts)
	}
	prior := attempts
	x.member("forward/create", body, 202)
	if attempts != prior || checks != 2 {
		t.Fatal("duplicate dispatch")
	}

	x.managed = true
	x.exec("INSERT INTO meter_stream(stream_key,node_id,instance_id,binding_id,meter_epoch,user_id,owner_kind,owner_id,generation,engine,identity_json,state,raw_u,raw_d,pricing_rev,updated_at) VALUES('absent',1,'old','binding',1,?,'forward',123,1,'gost','{}','gap',10,10,1,1)", x.uid)
	for _, engine := range []string{"gost", "nftables"} {
		missing := Row{"name": "blocked", "tunnelId": tid, "inPort": 16041, "remoteAddr": "192.0.2.112:443", "forwardEngine": engine, "requestId": wire.ID()}
		if r := x.member("forward/create", missing, -1).row(); r.S("phase") != "" {
			t.Fatal("eligibility failure mistaken for a port rejection", r)
		}
		if x.int("SELECT COUNT(*) FROM forward WHERE in_port=16041") != 0 || x.int("SELECT COUNT(*) FROM operation_request WHERE request_id=?", missing.S("requestId")) != 0 || x.int("SELECT COUNT(*) FROM node_port_reservation WHERE port=16041") != 0 {
			t.Fatal("unresolved meter created new work", engine)
		}
	}
}

func TestCreateReplayAfterEngineSwitch(t *testing.T) {
	x, _, id := confirmAfterReplay(t, "create_switch")
	o := nft.OwnerRef{Kind: "forward", ID: id}
	initial := x.one("SELECT * FROM forward WHERE id=?", id)
	rid := x.one("SELECT request_id FROM operation_request WHERE kind='forward-create' AND result_id=?", id).S("request_id")
	query := Row{"requestId": rid, "requestStatus": true}
	body := Row{"requestId": rid, "name": "lost", "tunnelId": initial.I("tunnel_id"), "forwardEngine": "nftables", "remoteAddr": "192.0.2.12:443", "inPort": 16123}
	const route = "forward/create"
	before := len(x.calls)
	x.member(route, query, 0)
	// Commit the GOST publication and its actual switch completion together.
	if err := x.DB.Tx(x.ctx, func(tx *sql.Tx) error {
		sw, err := engine.StartSwitch(x.ctx, tx, o, "gost", initial.I("desired_rev"), Row{"id": id, "effective_engine": "gost"})
		if err != nil {
			return err
		}
		task, err := engine.LoadSwitch(x.ctx, tx, o)
		if err != nil {
			return err
		}
		if err = task.Step(x.ctx, tx, "DEPLOYING_GOST"); err != nil {
			return err
		}
		rev := initial.I("desired_rev") + 1
		if _, err = tx.ExecContext(x.ctx, "UPDATE forward SET forward_engine='gost',effective_engine='gost',desired_rev=?,confirmed_rev=? WHERE id=?", rev, rev, id); err != nil {
			return err
		}
		return finishToGost(x.ctx, tx, "forward", initial, &publication{Revision: rev, Switch: sw, Transition: "held"})
	}); err != nil {
		t.Fatal(err)
	}
	check := func(code int64, phase string) {
		t.Helper()
		for _, b := range []Row{query, body} {
			got := x.member(route, b, code).row()
			if code == 410 {
				if len(got) != 0 {
					t.Fatal("hidden rule", got)
				}
				continue
			}
			if got.I("id") != id || got.I("inPort") != 16123 || !got.Bool("replayed") || got.S("phase") != phase || got.Bool("pending") {
				t.Fatal(got)
			}
			if code == 0 && (got.S("currentEngine") != "gost" || got.I("currentStatus") != x.int("SELECT status FROM forward WHERE id=?", id)) {
				t.Fatal(got)
			}
		}
	}
	check(0, "")
	// In managed mode the activation is recorded in the authority protocol.
	x.exec("UPDATE operation_request SET detail=JSON_SET(detail,'$.opSeq',1) WHERE request_id=?", rid)
	x.exec("UPDATE engine_operation_node SET phase='PREPARED'")
	check(0, "")
	x.exec("UPDATE forward SET status=0 WHERE id=?", id)
	check(0, "") // A later pause is not a failure of the original request.
	altered := body.Copy()
	altered["name"] = "changed"
	x.member(route, altered, 409)
	x.exec("UPDATE engine_switch SET phase='CANCELLED'")
	check(-1, "ENDED")
	x.exec("UPDATE engine_switch SET phase='SUCCEEDED'")
	x.exec("UPDATE engine_operation_node SET ack=0")
	check(-1, "ENDED")
	x.exec("UPDATE engine_operation_node SET ack=1")
	// A cancelled create can have every receipt but no committed deployment.
	// Exercise the cleanup journal even when physical resources are gone.
	x.exec("DELETE FROM engine_resource WHERE owner_kind='forward' AND owner_id=?", id)
	x.exec("UPDATE engine_operation SET phase='BLOCKED',failure_category='CLEANUP_PENDING'")
	if err := x.stopResources(x.ctx, o, false); err != nil {
		t.Fatal(err)
	}
	if x.int("SELECT COUNT(*) FROM engine_operation WHERE phase='DONE' AND failure_category='CLEANUP_ONLY'") != 1 {
		t.Fatal("cleanup lost its origin")
	}
	check(-1, "ENDED")
	x.exec("UPDATE engine_operation SET phase='FAILED'")
	check(-1, "FAILED")
	x.exec("UPDATE user_tunnel SET status=0")
	check(410, "")
	x.exec("UPDATE user_tunnel SET status=1")
	x.exec("DELETE FROM forward WHERE id=?", id)
	check(410, "")
	if len(x.calls) != before || x.int("SELECT COUNT(*) FROM forward") != 0 || x.int("SELECT COUNT(*) FROM operation_request WHERE kind='forward-create'") != 1 || x.int("SELECT COUNT(*) FROM engine_operation") != 1 {
		t.Fatal("duplicate create or dispatch")
	}
}

func TestRejectedCreateReceipt(t *testing.T) {
	x := site(t, "create_rejected")
	node := x.node("entry", "192.0.2.120").I("id")
	tid := x.tunnel("import", node, 0)
	x.grant(tid)
	listenerNode(x, func(o wire.Object) (bool, *wire.ListenFailure) { return o.Port == 18080, nil })

	const path = "forward/create"
	body := Row{"name": "fixPort", "tunnelId": tid, "remoteAddr": "192.0.2.20:3333", "inPort": 18080, "requestId": wire.ID()}
	check := func(b Row) {
		t.Helper()
		r := x.member(path, b, -1).row()
		if r.S("phase") != "REJECTED_CLEAN" || r.S("requestId") != b.S("requestId") {
			t.Fatal("no definitive rejection receipt", r)
		}
	}
	check(body)
	// A failed cleanup must leave both the original reservation and the
	// accepted status intact. The background worker resumes from the draft.
	x.exec("CREATE TRIGGER hold_cleanup BEFORE DELETE ON forward FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='cleanup interrupted'")
	body["requestId"] = wire.ID()
	query := Row{"requestStatus": true, "requestId": body.S("requestId")}
	id := x.member(path, body, 202).row().I("id")
	x.member(path, query, 202)
	if id <= 0 || x.int("SELECT COUNT(*) FROM node_port_reservation WHERE port=18080") == 0 ||
		x.int("SELECT COUNT(*) FROM operation_request WHERE request_id=? AND stage='accepted'", body.S("requestId")) != 1 {
		t.Fatal("failure receipt published before cleanup")
	}
	x.exec("DROP TRIGGER hold_cleanup")
	if err := x.pendingForwards(x.ctx); err != nil {
		t.Fatal(err)
	}
	check(query)
	check(body)
	if x.int("SELECT COUNT(*) FROM node_port_reservation WHERE port=18080")+x.int("SELECT COUNT(*) FROM forward")+x.int("SELECT COUNT(*) FROM forward_operation") != 0 {
		t.Fatal("replay recreated an operation or leaked a port")
	}
	body["inPort"] = 18081
	x.member(path, body, 409)
	body["requestId"] = wire.ID()
	x.member(path, body, 0)
	x.member(path, body, 0)
	check(query)
	if x.int("SELECT COUNT(*) FROM forward WHERE in_port=18081 AND status=1") != 1 || x.int("SELECT COUNT(*) FROM operation_request WHERE kind='forward-create'") != 3 {
		t.Fatal("incorrect number of rules or operations")
	}
	x.exec("UPDATE user_tunnel SET status=0")
	x.member(path, query, 410)
}

func listenerNode(x *testSite, refuse func(wire.Object) (bool, *wire.ListenFailure)) {
	x.managed = true
	x.permissions.Connected = func(id int64) (wire.Site, string, bool) {
		return wire.Site{NodeID: id, InstanceID: "node-" + strconv.FormatInt(id, 10), InstallationID: "lab"}, "sid", x.online[id]
	}
	x.permissions.Send = func(_ context.Context, _ string, b wire.SyncAuthority) (wire.AuthorityReceipt, error) {
		r := wire.AuthorityReceipt{Site: b.Site, BatchID: b.Page.BatchID, Complete: true, SyncRev: b.Page.SyncRev}
		if c := b.Operation; c != nil {
			v := wire.Applied{Scope: c.Scope, Step: c.Step, Result: "DONE", Proof: "test", AppliedRev: c.Step.TargetRev}
			if c.Step.Action == "prepare" {
				if failed, reason := refuse(c.Scope.Object); failed {
					v.Result, v.Reason, v.AppliedRev = "REJECTED", "listen", 0
					v.Listen = reason
					v.Proof = v.ListenProof()
				}
			}
			r.Items = []wire.Applied{v}
		}
		for _, a := range b.Items {
			until, err := a.Permit.Deadline(a.Scope, *b.Wallet)
			if err != nil {
				return r, err
			}
			r.Items = append(r.Items, wire.Applied{Scope: a.Scope, Step: a.Step, AppliedRev: a.Permit.AuthorityRev, AppliedUntil: until, Proof: "listener", Result: "APPLIED"})
		}
		return r, nil
	}
	ctx, cancel := context.WithCancel(x.ctx)
	stopped := make(chan struct{})
	go func() { defer close(stopped); x.permissions.Run(ctx, false) }()
	x.t.Cleanup(func() { cancel(); <-stopped; x.permissions.Wait() })
}
