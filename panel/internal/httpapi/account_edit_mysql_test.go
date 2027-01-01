//go:build dbtest

package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/auth"
	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"github.com/Toto0912/Flux-chain/shared/testkit"
)

func editOne(id int64, field string, before, target any) Row {
	return Row{"id": id, "original": Row{field: before}, "changes": Row{field: target}}
}

func grantEdit(owner, id int64, field string, before, target any) Row {
	body := editOne(id, field, before, target)
	body["expectedUserId"] = owner
	return body
}

func TestAccountEditors(t *testing.T) {
	x := site(t, "edits")
	node := x.node("edge", "192.0.2.8")
	tid := x.tunnel("ordinary", node.I("id"), 0)
	grant := x.grant(tid)
	for i, g := range []bool{true, false} {
		table, path, id, kind := "user", "user/update", x.uid, billing.User
		if g {
			table, path, id, kind = "user_tunnel", "tunnel/user/update", grant.I("id"), billing.Grant
		}
		current := func() Row { return x.one("SELECT * FROM "+table+" WHERE id=?", id) }
		version := func() int64 {
			return x.int("SELECT balance_rev FROM billing_balance_state WHERE subject_kind=? AND subject_id=?", kind, id)
		}
		original := current()
		submit := func(body Row, code int64) answer {
			if g {
				body["expectedUserId"] = x.uid
			}
			return x.adminAPI(path, body, code)
		}
		legacy := x.userBody()
		if g {
			legacy = grant.Copy()
		}
		legacy["id"] = id
		delete(legacy, "pwd")
		if msg := Row(submit(legacy, 409)).S("msg"); !strings.Contains(msg, "刷新") {
			t.Fatal(msg)
		}
		submit(editOne(id, "inFlow", 0, 1), -1)
		submit(editOne(id, "expTime", original["exp_time"], nil), -1)
		submit(Row{"id": id, "original": Row{}, "changes": Row{"num": 1}}, -1)
		if current().I("exp_time") != original.I("exp_time") {
			t.Fatal("invalid request wrote data")
		}

		// A and B read the same row. B extends it. A edits only the limit.
		expiry := time.UnixMilli(original.I("exp_time")).In(billing.Zone).AddDate(0, 0, 31).UnixMilli()
		extend := editOne(id, "expTime", original["exp_time"], expiry)
		submit(extend, 0)
		after := version()
		submit(extend, 0) // reply lost
		submit(editOne(id, "num", 8, 12), 0)
		submit(editOne(id, "expTime", original["exp_time"], original["exp_time"]), 0)
		got := current()
		if got.I("exp_time") != expiry || got.I("num") != 12 || got.I("flow_reset_time") != 31 || version() != after {
			t.Fatal("stale edit or replay changed deadline, calendar, or balance revision")
		}
		sample, _ := testkit.Sample()
		w, e := billing.Snapshot(x.ctx, x.DB, sample.Scope.Object.Site, x.uid, 128<<20)
		if e != nil {
			t.Fatal(e)
		}
		bal := w.UserBalance
		if g {
			bal, _ = w.Grant(id)
		}
		if bal.ExpiresAt != expiry {
			t.Fatal("wallet lost extension")
		}
		clash := Row{"id": id, "original": Row{"expTime": original["exp_time"], "num": 12}, "changes": Row{"expTime": expiry + billing.Day, "num": 16}}
		submit(clash, 409)
		if current().I("num") != 12 || version() != after {
			t.Fatal("partial conflict write")
		}

		submit(editOne(id, "expTime", expiry, original["exp_time"]), 0)
		fid := x.rule(tid, "rule"+table, 13900+i)
		submit(editOne(id, "status", 1, 0), 0)
		submit(editOne(id, "num", 12, 14), 0)
		got = current()
		if got.I("status") != 0 || got.I("exp_time") != original.I("exp_time") || got.I("num") != 14 {
			t.Fatal("stale save reversed disable or shortening")
		}
		rule := x.one("SELECT f.status,i.intent,i.reason FROM forward f INNER JOIN rule_intent i ON f.id=i.owner_id AND i.owner_kind='forward' WHERE f.id=?", fid)
		if rule.I("status") != -2 || rule.S("intent") != "disabled" || rule.S("reason") != "revoked" {
			t.Fatal("revoked rule changed", rule)
		}
		submit(editOne(id, "status", 0, 1), 0)
		t.Log(table, "extension, shortening, disabled status, replay, conflict and wallet verified")
	}
	// Outstanding usage is independent of the optimistic edit check.
	first := x.one("SELECT * FROM user WHERE id=?", x.uid)
	if err := x.DB.Tx(x.ctx, func(tx *sql.Tx) error {
		l, err := billing.Lock(x.ctx, tx, x.uid)
		if err != nil {
			return err
		}
		return l.Apply(l.Owner, Row{"in_flow": first.I("in_flow") + 1024}, false)
	}); err != nil {
		t.Fatal(err)
	}
	x.adminAPI("user/update", editOne(x.uid, "user", first["user"], "newmember"), 0)
	x.adminAPI("user/update", editOne(x.uid, "num", first["num"], 18), 0)
	got := x.one("SELECT user, num, in_flow FROM user WHERE id=?", x.uid)
	if got.S("user") != "newmember" || got.I("num") != 18 || got.I("in_flow") != first.I("in_flow")+1024 {
		t.Fatal("name or concurrent usage overwritten")
	}
	change := Row{"id": x.uid, "original": Row{"updatedTime": first.I("updated_time")}, "changes": Row{"pwd": "newpasswd"}}
	x.adminAPI("user/update", change, 409)
	change["original"] = Row{"updatedTime": x.int("SELECT updated_time FROM user WHERE id=?", x.uid)}
	x.adminAPI("user/update", change, 0)
	stamp := x.int("SELECT updated_time FROM user WHERE id=?", x.uid)
	x.adminAPI("user/update", change, 0)
	if x.int("SELECT updated_time FROM user WHERE id=?", x.uid) != stamp {
		t.Fatal("duplicate edit")
	}
}

func TestGrantSpeedEditReplay(t *testing.T) {
	x := site(t, "editpending")
	nd := x.node("edge", "192.0.2.9")
	tid := x.tunnel("first", nd.I("id"), 0)
	g := x.grant(tid)
	id := g.I("id")
	x.adminAPI("speed-limit/create", Row{"name": "example", "tunnelId": tid, "tunnelName": "first", "speed": 8}, 0)
	speed := x.int("SELECT id FROM speed_limit WHERE tunnel_id=?", tid)
	fid := x.rule(tid, "normal", 12883)
	calls := 0
	x.refresh = func(_ context.Context, i int64, purpose string) error {
		if i != fid || purpose != "speed" {
			return errors.New("unrelated")
		}
		calls++
		if calls == 1 {
			return errors.New("offline")
		}
		return nil
	}
	revision := func() int64 {
		return x.int("SELECT sync_rev FROM node_authority_sync WHERE scope_kind='reference' AND scope_id=?", fid)
	}
	request := grantEdit(x.uid, id, "speedId", nil, speed)
	path := "tunnel/user/update"
	x.adminAPI(path, request, 1)
	rev := revision()
	lost := x.adminAPI(path, request, 1).row()
	x.adminAPI(path, grantEdit(x.uid, id, "num", 8, 12), 0)
	if calls != 1 || revision() != rev || fmt.Sprint(lost["pending"]) != fmt.Sprint([]int64{fid}) || x.int("SELECT speed_id FROM user_tunnel WHERE id=?", id) != speed {
		t.Fatal("lost pending info, duplicated limiter or stale edit cleared binding", calls, lost)
	}
	x.adminAPI("tunnel/user/retry-speed", Row{"id": id, "expectedUserId": x.uid, "ruleIds": []int64{fid}}, 0)
	if calls != 2 {
		t.Fatal("explicit retry missing")
	}
	clear := grantEdit(x.uid, id, "speedId", speed, nil)
	x.adminAPI(path, clear, 0)
	if calls != 3 || x.int("SELECT count(*) FROM user_tunnel WHERE id=? AND speed_id IS NULL", id) != 1 {
		t.Fatal("explicit clear failed")
	}
}

func TestEditResetCalendar(t *testing.T) {
	x := site(t, "editday")
	u := x.uid
	// An edit arrives just after the reset, before the account worker runs.
	local := time.Now().In(billing.Zone)
	boundary := time.Date(local.Year(), local.Month(), 1, 0, 0, 0, 0, billing.Zone)
	x.exec("UPDATE user SET flow_reset_time=1,in_flow=77 WHERE id=?", u)
	x.exec("DELETE FROM billing_balance_state WHERE subject_kind='user' AND subject_id=?", u)
	x.exec("DELETE FROM billing_period WHERE subject_kind='user' AND subject_id=?", u)
	if err := x.DB.Tx(x.ctx, func(tx *sql.Tx) error {
		l, err := billing.Lock(x.ctx, tx, u)
		if err != nil {
			return err
		}
		return billing.InitSubject(x.ctx, tx, l.Owner, boundary.AddDate(0, -1, 0).UnixMilli())
	}); err != nil {
		t.Fatal(err)
	}
	state := func() Row {
		return x.one("SELECT * FROM billing_balance_state WHERE subject_kind='user' AND subject_id=?", u)
	}
	update := func(v Row, code int64) { x.adminAPI("user/update", v, code) }
	update(editOne(u, "num", 8, 11), 0)
	if state().I("period_id") != boundary.UnixMilli() || state().I("next_reset_at") != boundary.AddDate(0, 1, 0).UnixMilli() || x.int("SELECT in_flow FROM user WHERE id=?", u) != 0 {
		t.Fatal("omitted date canceled or skipped a due period")
	}
	off := editOne(u, "flowResetTime", 1, 0)
	update(off, 0)
	v := state()
	update(off, 0)
	if v["next_reset_at"] != nil || state().I("balance_rev") != v.I("balance_rev") {
		t.Fatal("explicit cancel or replay")
	}
	// A conflict before reservation must not change the planned limit.
	conflict := Row{"id": u, "original": Row{"flowResetTime": 0, "num": 8}, "changes": Row{"flowResetTime": 15, "num": 16}}
	update(conflict, 409)
	if state()["planned_limit"] != nil {
		t.Fatal("reserved a conflicting change")
	}
	// Simulate a competing edit between preflight and final commit. Wait
	// on the same serialization gate used by the real update handler.
	req := &Call{App: x.App, Ctx: x.ctx, Body: Row{"id": u, "original": map[string]any{"flowResetTime": 0, "num": 11}, "changes": map[string]any{"flowResetTime": 15, "num": 16}}}
	done := make(chan Result, 1)
	x.serial <- struct{}{}
	go func() { done <- updateUser(req) }()
	end := time.Now().Add(1500 * time.Millisecond)
	for state()["planned_limit"] == nil && time.Now().Before(end) {
		time.Sleep(5 * time.Millisecond)
	}
	reserved := state()["planned_limit"] != nil
	x.exec("UPDATE user SET num=12 WHERE id=?", u)
	<-x.serial
	r := <-done
	if !reserved || r.Code != 409 || state()["planned_limit"] != nil || state()["next_reset_at"] != nil || x.int("SELECT num FROM user WHERE id=?", u) != 12 {
		t.Fatal("failed to recheck or release", r, reserved)
	}
	on := editOne(u, "flowResetTime", 0, 15)
	update(on, 0)
	enabled := state()
	update(on, 0)
	if enabled.I("next_reset_at") != store.NextBoundary(millis(), 15) || state().I("balance_rev") != enabled.I("balance_rev") || state()["planned_limit"] != nil {
		t.Fatal("replayed calendar change")
	}
}

// Switching the open permissions window must never retarget an old grant row.
func TestGrantOwnerBinding(t *testing.T) {
	x := site(t, "grant_owner")
	b := x.userBody()
	b["user"], b["num"] = "second", 24
	x.adminAPI("user/create", b, 0)
	other := x.int("SELECT id FROM user WHERE user='second'")
	tid := x.tunnel("shared", x.node("edge", "192.0.2.10").I("id"), 0)
	id := x.grant(tid).I("id")
	b["userId"], b["tunnelId"] = other, tid
	x.adminAPI("tunnel/user/assign", b, 0)
	otherID := x.int("SELECT id FROM user_tunnel WHERE user_id=?", other)
	fid := x.rule(tid, "original", 12931)
	x.exec("UPDATE user_tunnel SET in_flow=1048576 WHERE id=?", id)
	x.exec("UPDATE user_tunnel SET in_flow=2097152 WHERE id=?", otherID)
	updates := 0
	x.refresh = func(context.Context, int64, string) error { updates++; return nil }
	// Include a reset-day change. A conflict must stop before accounting
	// reservations and before any command is sent to a node.
	requests := []struct {
		path string
		body Row
	}{
		{"tunnel/user/update", editOne(id, "num", 8, 12)},
		{"tunnel/user/update", editOne(id, "flowResetTime", 31, 15)},
		{"tunnel/user/remove", Row{"id": id}},
		{"tunnel/user/retry-speed", Row{"id": id, "ruleIds": []int64{fid}}},
		{"user/reset", Row{"id": id, "type": 2}},
	}
	rejectAll := func(owner int64) {
		t.Helper()
		for _, r := range requests {
			body := r.body.Copy()
			if owner != 0 {
				body["expectedUserId"] = owner
			}
			if msg := Row(x.adminAPI(r.path, body, 409)).S("msg"); !strings.Contains(msg, "刷新") {
				t.Fatalf("missing refresh guidance for %s: %s", r.path, msg)
			}
		}
	}
	evidence := func() string {
		return fmt.Sprint(x.mustRows("SELECT * FROM user_tunnel ORDER BY id"),
			x.mustRows("SELECT * FROM billing_balance_state ORDER BY subject_kind,subject_id"),
			x.int("SELECT COUNT(*) FROM billing_boundary"), x.int("SELECT COUNT(*) FROM forward"),
			x.int("SELECT COUNT(*) FROM forward_operation"), updates, len(x.calls))
	}
	before := evidence()
	rejectAll(0)
	rejectAll(other)
	for _, kind := range []any{nil, 0, 3, "2"} {
		x.adminAPI("user/reset", Row{"id": id, "type": kind, "expectedUserId": x.uid}, -1)
	}
	x.adminAPI("user/reset", Row{"id": id, "expectedUserId": x.uid}, -1)
	if evidence() != before {
		t.Fatal("rejected request changed grants, accounting, rules or node calls")
	}
	x.adminAPI("tunnel/user/update", grantEdit(other, otherID, "num", 24, 12), 0)
	x.adminAPI("user/reset", Row{"id": otherID, "expectedUserId": other, "type": 2}, 0)
	if x.int("SELECT COUNT(*) FROM user_tunnel WHERE id=? AND num=12 AND in_flow=0", otherID) != 1 ||
		x.int("SELECT COUNT(*) FROM user_tunnel WHERE id=? AND num=8 AND in_flow=1048576", id) != 1 {
		t.Fatal("wrong target for the matching grant")
	}
	// The old id must not resolve to a new grant on the same tunnel.
	x.adminAPI("tunnel/user/remove", Row{"id": id, "expectedUserId": x.uid}, 0)
	newID := x.grant(tid).I("id")
	if newID == id || x.int("SELECT COUNT(*) FROM forward WHERE id=?", fid) != 0 {
		t.Fatal("grant was not replaced cleanly")
	}
	before = evidence()
	rejectAll(x.uid)
	if evidence() != before {
		t.Fatal("old requests reached replacement grant")
	}
	t.Log("owner guard: missing, mismatched, removed/regranted; valid B only; invalid reset type rejected")
}

func TestAccountCredentialCompatibility(t *testing.T) {
	x := site(t, "credentials")
	// Simulate a rename committed after the signed-in principal was checked.
	actor, err := x.Auth.Check(x.ctx, x.user, false)
	if err != nil {
		t.Fatal(err)
	}
	x.exec("UPDATE user SET user='memberNew' WHERE id=?", x.uid)
	if err = x.Auth.Change(x.ctx, actor, "member", "passwd2", "updated123", "updated123"); !errors.Is(err, store.ErrConflict) {
		t.Fatal("stale credential edit", err)
	}
	if x.one("SELECT user FROM user WHERE id=?", x.uid).S("user") != "memberNew" {
		t.Fatal("account renamed back")
	}
	x.exec("UPDATE user SET user='member' WHERE id=?", x.uid)
	login := func(name, pwd string, code int64) string {
		t.Helper()
		r := x.call("", "user/login", Row{"username": name, "password": pwd}, code).row()
		if code == 0 && r.S("name") != name {
			t.Fatal("login selected another identity")
		}
		return r.S("token")
	}
	change := func(name, old, pwd string) Row {
		return Row{"newUsername": name, "currentPassword": old, "newPassword": pwd, "confirmPassword": pwd}
	}
	const short = "五个字符短"
	const valid = " 新密码四五 "
	for _, v := range []struct{ name, pwd string }{{" member", "strong1"}, {"pending", short}, {"pending", strings.Repeat("a", 4097)}} {
		body := x.userBody()
		body["user"], body["pwd"] = v.name, v.pwd
		x.adminAPI("user/create", body, -1)
		x.member("user/updatePassword", change(v.name, "passwd2", v.pwd), -1)
	}
	x.adminAPI("user/update", editOne(x.uid, "user", "member", "newName\u3000"), -1)
	stamp := x.int("SELECT updated_time FROM user WHERE id=?", x.uid)
	x.adminAPI("user/update", Row{"id": x.uid, "original": Row{"updatedTime": stamp}, "changes": Row{"pwd": short}}, -1)
	if x.int("SELECT COUNT(*) FROM user WHERE role_id<>0") != 1 {
		t.Fatal("invalid create wrote to DB")
	}
	login("member", "passwd2", 0)

	// A migrated account and a distinct, unpadded name can coexist.
	x.exec("UPDATE user SET user=?,pwd=? WHERE id=?", " member", auth.Hash(short), x.uid)
	other := x.userBody()
	other["pwd"] = valid
	x.adminAPI("user/create", other, 0)
	login("member", valid, 0)
	login("member", short, -1)
	login("member", strings.TrimSpace(valid), -1)
	login(" member", short, 0)
	x.adminAPI("user/update", editOne(x.uid, "num", 8, 13), 0)
	token := login(" member", short, 0)
	x.call(token, "user/updatePassword", change(" member", short, "中文六字密码"), 0)
	login(" member", "中文六字密码", 0)
	stamp = x.int("SELECT updated_time FROM user WHERE id=?", x.uid)
	x.adminAPI("user/update", Row{"id": x.uid, "original": Row{"updatedTime": stamp}, "changes": Row{"pwd": "reset_1"}}, 0)
	login(" member", "reset_1", 0)
	x.adminAPI("user/update", editOne(x.uid, "user", " member", "Team A"), 0)
	login("Team A", "reset_1", 0)
	x.exec("UPDATE user SET status=0 WHERE id=?", x.uid)
	login("Team A", "reset_1", -1)
	x.adminAPI("user/updatePassword", change("张三", "passwd1", valid), 0)
	token = login("张三", valid, 0)
	x.call(token, "user/updatePassword", change("陆", valid, "newPass"), 0)
	token = login("陆", "newPass", 0)
	// Omitted and explicitly cleared names have different meanings.
	pw := change("", "newPass", "password3")
	x.call(token, "user/updatePassword", pw, 500)
	delete(pw, "newUsername")
	x.call(token, "user/updatePassword", pw, 0)
	login("陆", "password3", 0)
}
