//go:build dbtest

package httpapi

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"testing"

	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/session"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

// A failed port edit can be retried after the incumbent has been read
// back at its recovery epoch. Other operations must not inherit the right.
func TestReaffirmedEditRetry(t *testing.T) {
	x := site(t, "retry_edit")
	n := x.node("entry", "192.0.2.14").I("id")
	tid := x.tunnel("direct", n, 0)
	g := x.grant(tid)
	id := x.rule(tid, "original", 14301)
	x.exec("UPDATE forward SET status=1,forward_engine='nftables',effective_engine='nftables',confirmed_rev=1,desired_rev=1,policy_epoch=1 WHERE id=?", id)
	old := x.one("SELECT * FROM forward WHERE id=?", id)
	next := forwardFields(old)
	next["id"], next["in_port"] = id, 14302
	j := engine.Job{Stamp: engine.Stamp{Op: "edit-test", Rev: 2, Epoch: 2, Binding: "test"}, Owner: nft.OwnerRef{Kind: "forward", ID: id}, Mode: "edit", Entry: n, Next: next,
		Previous: 1, PreviousEpoch: 1, PreviousStatus: 1, Order: []int64{n}, Origins: map[int64]nft.Identity{n: {InstanceID: "entry"}},
		Items: engine.Group{n: {{ResourceID: "candidate", OwnerID: id, OwnerKind: "forward", Generation: 2}}}}
	encode := func(v any) string {
		b, e := json.Marshal(v)
		if e != nil {
			t.Fatal(e)
		}
		return string(b)
	}
	raw := encode(j)
	op := Row{"op_id": j.Op, "new_plan": raw, "request_digest": fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(raw))), "old_plan": encode(old), "owner_kind": "forward", "owner_id": id, "phase": "FAILED", "failure_category": "DEFINITE_NOT_APPLIED", "rev": j.Rev, "policy_epoch": j.Epoch}
	// The node had advanced past the panel's rejected epoch during a
	// previous attempt. Use a non-consecutive epoch to exercise that case.
	x.exec("UPDATE forward SET policy_epoch=5 WHERE id=?", id)
	at := millis()
	x.exec("INSERT INTO rule_intent(owner_kind,owner_id,intent,reason,policy_epoch,updated_at)VALUES('forward',?,'enabled','new',5,?)", id, at)
	scope := wire.Scope{Owner: ownerOf(&j), PolicyEpoch: 5, PathRev: 1, MemberDigest: "path", ConfigDigest: "config", Object: wire.Object{Site: wire.Site{InstallationID: "lab", NodeID: n, InstanceID: "entry"}, Engine: "nftables", Generation: 1, ResourceID: "orig", Token: "orig", Role: "entry", Protocol: "tcp", Address: "192.0.2.14", Port: 14301}}
	target := permission.Target{Scope: scope, Mode: wire.Autonomous, ModeEpoch: 1, OpID: "restore-" + j.Op, Purpose: "current", UserID: x.uid, GrantID: g.I("id"), TunnelID: tid}
	if e := x.DB.Tx(x.ctx, func(tx *sql.Tx) error {
		if _, e := control.BeginIntent(x.ctx, tx, control.Plan{ID: target.OpID, Owner: target.Scope.Owner, Digest: wire.Fingerprint("fixture", target), Purpose: "initial", Members: []control.Member{control.Allow(target.Scope, target.OpID, wire.Autonomous, wire.Online)}}, at); e != nil {
			return e
		}
		return permission.Publish(x.ctx, tx, []permission.Target{target}, "reaffirm", at)
	}); e != nil {
		t.Fatal(e)
	}
	x.managed = true
	c := &Call{App: x.App, Ctx: x.ctx}
	expect := func(want bool) {
		t.Helper()
		v := opView{op: op, f: x.one("SELECT * FROM forward WHERE id=?", id), owner: j.Owner, active: true}
		if (c.failedForward(v) != nil) != want {
			t.Fatalf("retry should be %v", want)
		}
	}
	expect(false)
	ack := wire.Applied{Scope: scope, Result: "APPLIED", AppliedRev: 3, AppliedUntil: at + 60000, Step: wire.Step{Action: wire.Autonomous, OpID: "restore-other"}}
	x.exec("UPDATE resource_authority SET authority_rev=3,applied_rev=3,applied_until=?,verified_at=?,receipt=? WHERE owner_id=?", ack.AppliedUntil, at, encode(ack), id)
	expect(false)
	ack.Step.OpID = target.OpID
	x.exec("UPDATE resource_authority SET receipt=? WHERE owner_id=?", encode(ack), id)
	expect(true)
	x.exec("UPDATE rule_intent SET scope_ref='maintenance' WHERE owner_id=?", id)
	expect(false)
	x.exec("UPDATE rule_intent SET scope_ref=NULL WHERE owner_id=?", id)
	x.exec("UPDATE forward SET name='subsequent edit' WHERE id=?", id)
	expect(false)
}

// The retry action references a stored operation. It must still work when
// form updates require a version and preview, without taking a new draft.
func TestRejectedEditRetry(t *testing.T) {
	x, n, id := confirmAfterReplay(t, "retry_plan")
	old := x.one("SELECT * FROM forward WHERE id=?", id)
	next := forwardFields(old)
	next["id"], next["in_port"] = id, 16124
	j := engine.Job{
		Stamp: engine.Stamp{Op: "retry-attempt", Rev: 2, Epoch: 2, Binding: "test"},
		Owner: nft.OwnerRef{Kind: "forward", ID: id}, Mode: "edit", Entry: n, Next: next,
		Previous: 1, PreviousEpoch: old.I("policy_epoch"), PreviousStatus: 1, Order: []int64{n},
		Origins: map[int64]nft.Identity{n: {InstanceID: "inst-1"}},
		Items:   engine.Group{n: {{ResourceID: "candidate", OwnerID: id, OwnerKind: "forward", Generation: 2}}},
	}
	raw, err := json.Marshal(j)
	if err != nil {
		t.Fatal(err)
	}
	prev, err := json.Marshal(old)
	if err != nil {
		t.Fatal(err)
	}
	x.exec("UPDATE engine_owner_floor SET max_rev=2,max_policy_epoch=2 WHERE owner_kind='forward' AND owner_id=?", id)
	x.exec("INSERT INTO engine_operation(op_id,owner_kind,owner_id,operation_kind,rev,phase,failure_category,request_digest,old_plan,new_plan,policy_epoch) VALUES ('retry-attempt','forward',?,'edit',2,'FAILED','DEFINITE_NOT_APPLIED',?,?,?,2)", id, fmt.Sprintf("sha256:%x", sha256.Sum256(raw)), string(prev), string(raw))
	x.rpc = func(context.Context, int64, string, string, any, any) error { return session.ErrUnknown }
	const retry = "engine-operation/retry?operationId="
	x.member(retry+"retry-attempt&expectedRevision=1", Row{}, 409)
	x.member(retry+x.one("SELECT op_id FROM engine_operation WHERE rev=1").S("op_id"), Row{}, 409)
	res := x.member(retry+"retry-attempt&expectedRevision=2", Row{"name": "tampered", "inPort": 16125, "preview": true}, 202).row()
	actual, err := engine.Load(x.ctx, x.DB, res.S("opId"))
	if err != nil {
		t.Fatal(err)
	}
	if actual.Rev != 3 || actual.Owner != j.Owner || actual.Next.I("in_port") != 16124 || actual.Next.S("name") != old.S("name") {
		t.Fatalf("unexpected retry plan: %+v", actual)
	}
}

// A definite rejection restores the paused incumbent. Changing its tunnel
// requires fresh consent. A lost receipt, by contrast, needs readback.
func TestRejectedHandoffRetry(t *testing.T) {
	x := site(t, "retry_handoff")
	first := x.tunnel("original", x.nftNode(1), 0)
	second := x.tunnel("new", x.nftNode(2), 0)
	x.grant(first)
	x.grant(second)
	id := x.rule(first, "paused", 14301)
	x.exec("UPDATE forward SET status=0,forward_engine='nftables',effective_engine='nftables',confirmed_rev=1,desired_rev=1,policy_epoch=1 WHERE id=?", id)
	x.exec("INSERT INTO rule_intent(owner_kind,owner_id,intent,reason,policy_epoch,updated_at) VALUES('forward',?,'paused','manual-pause',1,?)", id, millis())
	x.managed = true
	x.permissions.Connected = func(node int64) (wire.Site, string, bool) {
		return wire.Site{InstallationID: "lab", NodeID: node, InstanceID: fmt.Sprint("inst-", node)}, fmt.Sprint("simulated-", node), x.online[node]
	}
	prepared := 0
	x.rpc = func(_ context.Context, node int64, sid, method string, in, out any) error {
		instance := fmt.Sprint("inst-", node)
		switch method {
		case "NftClockSync":
			q := in.(nft.PlanRequest)
			*out.(*nft.ClockSyncReceipt) = nft.ClockSyncReceipt{Success: true, NodeID: node, SessionID: sid, InstanceID: instance, SyncID: q.SyncID, ClockEpoch: 1, NodeMonoMs: 4000}
			return nil
		case "NftPreparePlan":
			prepared++
			if prepared == 1 {
				q := in.(nft.PlanRequest)
				*out.(*nft.PlanReceipt) = nft.PlanReceipt{
					OperationID: q.OperationID, CommandID: q.CommandID, Owner: q.Owner, Revision: q.Revision, ObservedRevision: q.Revision - 1,
					SessionID: sid, InstanceID: instance, NodeID: node, NetNS: "test-net", BootID: "boot", Action: q.Action, StepID: q.StepID,
					PolicyEpoch: q.PolicyEpoch, RequestDigest: q.RequestDigest, FailureCode: nft.ErrCodePolicyConflict, ErrorCategory: nft.ErrCatDefiniteNotApplied,
				}
				return nil
			}
		}
		return session.ErrUnknown
	}
	progress := func(token, op string, retry bool, hint string) {
		t.Helper()
		req := httptest.NewRequest("GET", "/api/v1/engine-operation/status?operationId="+op, nil)
		req.Header.Set("Authorization", token)
		w := httptest.NewRecorder()
		x.App.ServeHTTP(w, req)
		var r answer
		if w.Code != 200 || wire.Decode(w.Body.Bytes(), &r) != nil || Row(r).I("code") != 0 {
			t.Fatal(w.Body.String())
		}
		data := r.row()
		detail := Row(data["operation"].(map[string]any))
		actions := data["availableActions"].([]any)
		if detail.S("opId") != op || detail.S("retryHint") != hint || (retry && (len(actions) != 1 || actions[0] != "retry")) || (!retry && len(actions) != 0) {
			t.Fatalf("unexpected actions or guidance: %v", data)
		}
	}
	form := Row{"id": id, "name": "paused", "tunnelId": second, "inPort": 14637, "remoteAddr": "192.0.2.55:443", "forwardEngine": "nftables", "expectedStatus": 0}
	signed := x.preparedEdit(x.user, "forward", form)
	x.member("forward/update", signed, -1)
	op := x.one("SELECT op_id,rev FROM engine_operation WHERE owner_id=? AND phase='FAILED' AND failure_category='DEFINITE_NOT_APPLIED'", id)
	const hint = "请重新编辑转发规则并确认隧道交接。"
	for _, token := range []string{x.user, x.admin} {
		progress(token, op.S("op_id"), false, hint)
		path := "engine-operation/retry?operationId=" + op.S("op_id") + "&expectedRevision=" + op.S("rev")
		if got := x.call(token, path, signed, 409); got["msg"] != hint {
			t.Fatal(got)
		}
	}
	if prepared != 1 || x.int("SELECT COUNT(*) FROM engine_operation WHERE owner_id=?", id) != 1 ||
		x.int("SELECT COUNT(*) FROM forward WHERE id=? AND status=0 AND tunnel_id=? AND in_port=14301 AND confirmed_rev=1 AND desired_rev=1", id, first) != 1 {
		t.Fatal("retry changed the incumbent or issued a new deployment")
	}
	x.member("forward/update", x.preparedEdit(x.user, "forward", form), 202)
	if prepared != 2 {
		t.Fatal("explicit handoff was not submitted")
	}
	next := x.one("SELECT op_id FROM engine_operation WHERE owner_id=? AND phase='APPLY_UNCONFIRMED'", id)
	progress(x.user, op.S("op_id"), false, "")
	progress(x.user, next.S("op_id"), true, "")
}
