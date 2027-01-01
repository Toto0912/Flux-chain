//go:build dbtest

package permission

import (
	"database/sql"
	"github.com/Toto0912/Flux-chain/panel/internal/control"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"slices"
	"testing"
)

func projection(t *testing.T, l *lab, x Target) (retention, wire.Manifest) {
	t.Helper()
	r, e := project(l.ctx, l.db, x.Scope.Object.Site)
	l.ok(e)
	m, e := r.proposal()
	l.ok(e)
	return r, m
}
func TestPermissionDBRetainedFacts(t *testing.T) {
	l := fixture(t)
	a := l.newRule(207)
	l.publish(a)
	l.tick(false)
	r, m := projection(t, l, a)
	if r.current != 1 || len(m.Keep) != 2 || !m.Valid() || len(r.evidence) != 1 {
		t.Fatal("missing current", r.delayed, m.Keep)
	}
	first := l.actions[0]
	if m.Check(a.Scope, first.Step, 0) != wire.Executable {
		t.Fatal("not renewable")
	}
	for i := 0; i < 3; i++ {
		l.at.Add(6000)
		l.touch(a)
		l.tick(false)
	}
	r, next := projection(t, l, a)
	if !slices.Equal(m.Keep, next.Keep) || r.through != m.Through || len(r.evidence) != 3 {
		t.Fatal("renewal changed the manifest")
	}
	l.intent(a, Paused)
	_, pending := projection(t, l, a)
	if pending.Through <= m.Through || !slices.ContainsFunc(pending.Keep, func(v wire.Retained) bool { return v.Action == "restrict" }) {
		t.Fatal("outbound stop absent")
	}
	l.tick(true)
	_, done := projection(t, l, a)
	if !slices.ContainsFunc(done.Keep, func(v wire.Retained) bool { return v.Action == "retire" }) {
		t.Fatal("missing release slot")
	}
	t.Logf("same current after renewals, restrict before ACK=%d after=%d", len(pending.Keep), len(done.Keep))
	l.eq(0, "SELECT batch_no FROM authority_reclaim WHERE site_key=?", a.Scope.Object.Site.Key())
	l.eq(4, "SELECT count(*) FROM resource_step WHERE scope_key=?", Key(a.Scope))
}

func TestPermissionDBCompareBeforeBinding(t *testing.T) {
	l := fixture(t)
	x := l.newRule(208)
	l.publish(x)
	l.tick(false)
	var ref wire.Root
	y := l.newRule(208)
	m := control.Allow(y.Scope, y.OpID, "prepare", wire.Online)
	m.Provisional = true
	p := control.Plan{ID: y.OpID, Owner: y.Scope.Owner, Purpose: "create", Members: []control.Member{m}, Digest: wire.Fingerprint("create", m)}
	l.tx(func(tx *sql.Tx) error {
		var e error
		ref, e = control.BeginIntent(l.ctx, tx, p, l.at.Load())
		if e != nil {
			return e
		}
		_, e = tx.ExecContext(l.ctx, "INSERT INTO forward_operation(forward_id,token,target_tunnel,old_entry,old_name,new_entry,new_name) VALUES(?,?,1,208,'before',208,'after')", y.Scope.Owner.OwnerID, y.OpID)
		return e
	})
	r, v := projection(t, l, x)
	if v.Through != ref.OpSeq-1 || r.delayed != "binding" {
		t.Fatal("provisional token crossed", r.delayed, v.Through, ref.OpSeq)
	}
	l.tx(func(tx *sql.Tx) error { return control.BindToken(l.ctx, tx, y.Scope, y.OpID, ref) })
	_, v = projection(t, l, x)
	if v.Through != ref.OpSeq || !slices.ContainsFunc(v.Keep, func(k wire.Retained) bool { return k.Root == ref && k.Action == "prepare" && k.Purpose == "finish" }) {
		t.Fatal("incomplete plan")
	}
	l.eq(0, "SELECT batch_no FROM authority_reclaim WHERE site_key=?", x.Scope.Object.Site.Key())
}

func TestPermissionDBCompareOpenPeer(t *testing.T) {
	l := fixture(t)
	x := l.newRule(209)
	y := endpoint(x, 210, "exit")
	l.publish(x, y)
	l.send = func(n int64, _ wire.Authority) bool { return n != 210 }
	l.tick(false)
	r, v := projection(t, l, x)
	if !r.awaiting[v.Through] || r.current != 1 {
		t.Fatalf("other participant unconfirmed: %+v", r.awaiting)
	}
	l.eq(1, "select count(*) from node_authority_sync where node_id=210 and pending is not null")
	l.at.Add(1200)
	l.send = nil
	l.tick(false)
	r, _ = projection(t, l, x)
	if len(r.awaiting) != 0 {
		t.Fatal("completion not observed")
	}
	l.eq(0, "SELECT batch_no FROM authority_reclaim WHERE site_key=?", x.Scope.Object.Site.Key())
	// A broken decision cannot be taken as proof of completion.
	l.exec("UPDATE resource_step SET decision=JSON_SET(decision,'$.permit.authorityRev',700) WHERE scope_key=?", Key(x.Scope))
	if _, e := project(l.ctx, l.db, x.Scope.Object.Site); e == nil {
		t.Fatal("lost proof accepted")
	}
}

// A paused rule is deleted under a new restriction. A retirement must
// not start against the previous pause while the new decision is in flight.
func TestPermissionDBRemovalAfterPause(t *testing.T) {
	l := fixture(t)
	a := l.newRule(208)
	l.publish(a)
	l.tick(false)
	verifyStop := func(want bool) {
		t.Helper()
		have, err := Confirmed(l.ctx, l.db, []Target{a}, l.at.Load(), true)
		l.ok(err)
		if have != want {
			t.Fatalf("stop confirmed=%v, want %v", have, want)
		}
	}
	l.intent(a, Paused)
	l.tick(true)
	verifyStop(true)
	l.intent(a, Deleted)
	verifyStop(false)
	l.restart()
	verifyStop(false)
	l.tick(true)
	verifyStop(true)
}

func TestPermissionDBRemovalResumesOriginalEnd(t *testing.T) {
	l := fixture(t)
	x := l.newRule(208)
	l.publish(x)
	l.tick(false)
	ts := []Target{x}
	command := func() wire.ResourceCommand {
		rev, e := StopRevisions(l.ctx, l.db, ts)
		l.ok(e)
		if rev == nil {
			t.Fatal("no evidence")
		}
		c := wire.ResourceCommand{Scope: x.Scope}
		c.Sign(control.RetireID(x.Scope, rev[Key(x.Scope)]), "retire", "retire")
		return c
	}
	l.intent(x, Paused)
	l.tick(true)
	first := command()
	l.ok(control.BindCommand(l.ctx, l.db, &first))
	l.tx(func(tx *sql.Tx) error { return recordStep(l.ctx, tx, first.Scope, first.Step, first, l.at.Load()) })
	l.intent(x, Deleted)
	l.tick(true)
	l.restart()
	next := command()
	if next.Step.OpID == first.Step.OpID {
		t.Fatal("missing later fence")
	}
	_, m := projection(t, l, x)
	if m.Check(x.Scope, first.Step, 0) != wire.Executable {
		t.Fatal("lost uncertain retirement")
	}
	l.ok(ResumeRetirement(l.ctx, l.db, &next))
	if next.Step != first.Step {
		t.Fatal("new command for the same physical end")
	}
	different := command()
	different.Scope.PolicyEpoch++
	different.Sign(different.Step.OpID, "retire", "retire")
	l.ok(ResumeRetirement(l.ctx, l.db, &different))
	if different.Step.Bound() {
		t.Fatal("adopted another decision")
	}
	proof := wire.Applied{Scope: x.Scope, Step: first.Step, AppliedRev: first.Step.TargetRev, Result: "DONE", Proof: "retired"}
	l.exec("UPDATE resource_step SET state='applied',receipt=? WHERE command_id=?", jsonText(proof), first.Step.CommandID)
	l.restart()
	_, m = projection(t, l, x)
	if m.Check(x.Scope, first.Step, 0) != wire.ReceiptOnly {
		t.Fatal("missing original receipt")
	}
	again := command()
	l.ok(ResumeRetirement(l.ctx, l.db, &again))
	got, err := l.run.Execute(l.ctx, &again)
	l.ok(err)
	if got.Step != first.Step || got.Proof != proof.Proof {
		t.Fatal("changed retirement proof")
	}
	proof.AppliedRev++
	l.exec("UPDATE resource_step SET receipt=? WHERE command_id=?", jsonText(proof), first.Step.CommandID)
	if _, err = l.run.Execute(l.ctx, &again); err == nil {
		t.Fatal("accepted wrong version")
	}
	l.eq(1, "SELECT count(*) FROM resource_step WHERE scope_key=? AND action='retire'", Key(x.Scope))
}
