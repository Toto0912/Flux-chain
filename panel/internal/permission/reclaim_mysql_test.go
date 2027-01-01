//go:build dbtest

package permission

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"slices"
	"testing"
)

type persistentPeer struct {
	response                          wire.ReclaimReceipt
	commits, notices, queries         int
	lostCommit, lostNotice, lostReply bool
}

func (p *persistentPeer) exchange(ctx context.Context, _ string, q wire.ReclaimAuthority) (wire.ReclaimReceipt, error) {
	if !q.Valid() {
		return wire.ReclaimReceipt{}, wire.ErrInvalid
	}
	p.response.Site = q.Site
	switch q.Action {
	case "query":
		p.queries++
		p.response.Result = "PROGRESS"
		p.response.ReleasedOwners = q.CheckOwners
	case "part":
		if q.Header.Parts != 1 || p.response.Applied != nil && p.response.Applied.BatchNo >= q.Header.BatchNo {
			return wire.ReclaimReceipt{}, wire.ErrConflict
		}
		p.commits++
		p.response = wire.ReclaimReceipt{Site: q.Site, Result: wire.Committed, Highest: q.Header.Through, Applied: &wire.Checkpoint{Boundary: *q.Header, Commit: int64(9 + p.commits)}}
		if p.lostCommit {
			p.lostCommit = false
			return wire.ReclaimReceipt{}, context.DeadlineExceeded
		}
	case "confirm":
		if p.response.Applied == nil || *p.response.Applied != *q.Confirm {
			return wire.ReclaimReceipt{}, wire.ErrConflict
		}
		if p.lostNotice {
			p.lostNotice = false
			return wire.ReclaimReceipt{}, context.DeadlineExceeded
		}
		p.notices++
		p.response.Confirmed = true
		p.response.Result = wire.Committed
		if p.lostReply {
			p.lostReply = false
			return wire.ReclaimReceipt{}, context.DeadlineExceeded
		}
	}
	return p.response, nil
}
func (p *persistentPeer) boot(l *lab, t Target) collection {
	l.restart()
	l.run.Normal = func() bool { return true }
	l.run.Reclaim = p.exchange
	s, id, _ := l.run.Connected(t.Scope.Object.Site.NodeID)
	return collection{l.run, s, id}
}
func (l *lab) cancellation(t Target) wire.ResourceCommand {
	x := wire.ResourceCommand{Scope: t.Scope}
	x.Sign(wire.ID(), "cancel", "cancel")
	l.tx(func(tx *sql.Tx) error {
		v, e := control.BeginIntent(l.ctx, tx, control.Plan{ID: x.Step.OpID, Owner: x.Scope.Owner, Purpose: "deploy", Digest: wire.Fingerprint("cancel", x.Payload()), Members: []control.Member{control.Allow(x.Scope, x.Step.OpID, "cancel")}}, l.at.Load())
		if e != nil {
			return e
		}
		x.Step = x.Step.Bind(v, x.Scope, x.Payload())
		return nil
	})
	if !x.Valid() {
		l.Fatal("bad test step")
	}
	return x
}
func TestPermissionDBGCRecovery(t *testing.T) {
	l := fixture(t)
	a := l.newRule(211)
	l.publish(a)
	l.tick(false)
	x := l.cancellation(a)
	p := &persistentPeer{lostCommit: true, lostNotice: true, lostReply: true}
	c := p.boot(l, a)
	r, v := projection(t, l, a)
	l.ok(c.arm(l.ctx, r, v))
	check := func(want error) {
		t.Helper()
		c = p.boot(l, a)
		_, e := c.Operation(l.ctx, x)
		if !errors.Is(e, want) {
			t.Fatal("wrong replay response", e, want)
		}
		l.eq(0, "SELECT COUNT(*) FROM resource_step WHERE command_id=?", x.Step.CommandID)
		l.eq(1, "SELECT COUNT(*) FROM resource_step WHERE scope_key=?", Key(a.Scope))
		l.eq(v.BatchNo, "SELECT batch_no FROM authority_reclaim WHERE site_key=?", v.Site.Key())
	}
	check(wire.ErrReconcile)
	for i := 0; i < 3; i++ {
		if e := c.round(l.ctx); !errors.Is(e, context.DeadlineExceeded) {
			t.Fatal(i, e)
		}
		w, e := control.ReadWindow(l.ctx, l.db, c.s, false)
		l.ok(e)
		if i == 0 {
			if w.Pending.Digest != v.Digest || w.Commit != 0 || w.Due {
				t.Fatal("false confirmation")
			}
			check(wire.ErrReconcile)
		} else {
			if w.Current.Digest != v.Digest || w.Commit != 10 || !w.Due || w.Pending.BatchNo != 0 {
				t.Fatal("missing notice")
			}
			check(wire.ErrClosed)
		}
	}
	l.ok(c.round(l.ctx))
	check(wire.ErrClosed)
	l.eq(0, "select confirm_due from authority_reclaim where site_key=?", v.Site.Key())
	if p.queries != 4 {
		t.Fatal("confirmation queried more than once per restart", p.queries)
	}
	// check has restarted the panel. Verify the node once before sweep.
	l.ok(c.round(l.ctx))
	l.eq(0, "SELECT COUNT(*) FROM authority_member WHERE op_seq=?", x.Step.OpSeq)
	l.eq(0, "SELECT COUNT(*) FROM authority_operation WHERE op_seq=?", x.Step.OpSeq)
	if _, e := c.Operation(l.ctx, x); !errors.Is(e, wire.ErrClosed) {
		t.Fatal("collected action re-registered", e)
	}
	l.ok(c.round(l.ctx))
	if p.commits != 1 || p.notices != 1 || p.queries != 5 {
		t.Fatalf("retry changed %d %d %d", p.commits, p.notices, p.queries)
	}
	q := p.response
	q.Result = "PROGRESS"
	l.ok(control.ValidatePeer(l.ctx, l.db, c.s, q))
	wrong := q
	wrong.Confirmed = false
	if control.ValidatePeer(l.ctx, l.db, c.s, wrong) == nil {
		t.Fatal("rolled back notice")
	}
	wrong = q
	wrong.Highest++
	if control.ValidatePeer(l.ctx, l.db, c.s, wrong) == nil {
		t.Fatal("panel rollback")
	}
	wrong = q
	wrong.Applied = nil
	wrong.Confirmed = false
	wrong.Highest = 0
	if control.ValidatePeer(l.ctx, l.db, c.s, wrong) == nil {
		t.Fatal("node rollback")
	}
	l.at.Add(5000)
	l.touch(a)
	l.tick(false)
	l.ok(c.round(l.ctx))
	if p.commits != 1 {
		t.Fatal("ordinary renewal changed projection")
	}
}

func TestPermissionDBGCRegisterAndClose(t *testing.T) {
	for _, first := range []bool{true, false} {
		l := fixture(t)
		x := l.newRule(212)
		l.publish(x)
		l.tick(false)
		b := l.cancellation(x)
		p := &persistentPeer{}
		c := p.boot(l, x)
		r, v := projection(t, l, x)
		tx, e := l.db.BeginTx(l.ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		l.ok(e)
		defer tx.Rollback()
		started := make(chan struct{})
		done := make(chan error, 1)
		step := func(tx *sql.Tx) error { return recordStep(l.ctx, tx, b.Scope, b.Step, b, l.at.Load()) }
		if first {
			l.ok(step(tx))
			go func() { close(started); done <- c.arm(l.ctx, r, v) }()
		} else {
			_, e := control.ReadWindow(l.ctx, tx, c.s, true)
			l.ok(e)
			l.ok(store.RequireOne(l.ctx, tx, "UPDATE authority_reclaim SET pending=?,batch_no=?,scanned_rev=ref_rev WHERE site_key=?", jsonText(control.Proposal{Manifest: v, Revision: r.before.Revision}), v.BatchNo, c.s.Key()))
			go func() { done <- l.db.Tx(l.ctx, func(tx *sql.Tx) error { close(started); return step(tx) }) }()
		}
		<-started
		l.ok(tx.Commit())
		if e = <-done; !errors.Is(e, wire.ErrReconcile) {
			t.Fatal("concurrent writer entered", first, e)
		}
		if first {
			l.eq(1, "select count(*) from resource_step where command_id=?", b.Step.CommandID)
			r, v = projection(t, l, x)
			if v.Check(b.Scope, b.Step, l.at.Load()) != wire.ReceiptOnly || r.delayed != "unverified" {
				t.Fatal("lost ambiguous evidence", r.delayed)
			}
			leave := c.outgoing.begin(&use{site: c.s, items: []wire.Applied{{Scope: b.Scope, Step: b.Step}}})
			e = c.arm(l.ctx, r, v)
			leave()
			if !errors.Is(e, wire.ErrReconcile) {
				t.Fatal("ignored inflight")
			}
		} else {
			l.eq(0, "select count(*) from resource_step where command_id=?", b.Step.CommandID)
			l.ok(c.round(l.ctx))
			if err := l.db.Tx(l.ctx, step); !errors.Is(err, wire.ErrClosed) {
				t.Fatal(err)
			}
			l.intent(x, Paused)
			l.tick(true)
			if l.stop[x.Scope.Key()] == 0 {
				t.Fatal("independent denial blocked")
			}
		}
	}
}

func TestPermissionDBGCUncertainExposure(t *testing.T) {
	for _, deny := range []bool{true, false} {
		l := fixture(t)
		node := int64(213)
		if deny {
			node = 219
		}
		x := l.newRule(node)
		l.publish(x)
		l.tick(false)
		l.at.Add(1000)
		l.send = func(_ int64, _ wire.Authority) bool { return false }
		l.touch(x)
		l.tick(false)
		old := l.actions[len(l.actions)-1]
		var latest int64
		l.ok(l.db.QueryRow("select planned_until from resource_authority where scope_key=?", Key(x.Scope)).Scan(&latest))
		// The queue is replaced. The old command could already be installed.
		l.touch(x)
		r, v := projection(t, l, x)
		held := func(items []wire.Retained) bool {
			return slices.ContainsFunc(items, func(z wire.Retained) bool { return z.CommandID == old.Step.CommandID && z.Purpose == "receipt" })
		}
		if !held(v.Keep) || r.delayed != "unverified" || latest <= l.at.Load() {
			t.Fatal(deny, "lost unverified grant", r.delayed, latest)
		}
		l.eq(latest, "select planned_until from resource_authority where scope_key=?", Key(x.Scope))
		l.send = nil
		if deny {
			l.intent(x, Paused)
		}
		l.at.Add(1500)
		l.tick(deny)
		_, v = projection(t, l, x)
		if held(v.Keep) {
			t.Fatal(deny, "confirmed supersession ignored")
		}
		p := &persistentPeer{}
		c := p.boot(l, x)
		l.ok(c.round(l.ctx))
		l.eq(1, "select count(*) from resource_step where command_id=?", old.Step.CommandID)
		l.ok(c.round(l.ctx))
		l.eq(0, "select count(*) from resource_step where command_id=?", old.Step.CommandID)
		l.eq(1, "select count(*) from resource_authority where scope_key=?", Key(x.Scope))
	}
}
func TestPermissionDBGCNoImplicitReopen(t *testing.T) {
	l := fixture(t)
	a := l.newRule(214)
	l.publish(a)
	l.tick(false)
	p := &persistentPeer{}
	c := p.boot(l, a)
	r, v := projection(t, l, a)
	l.ok(c.arm(l.ctx, r, v))
	w, e := control.ReadWindow(l.ctx, l.db, c.s, false)
	l.ok(e)
	fake := wire.ReclaimReceipt{Site: c.s, Result: wire.Committed, Applied: &wire.Checkpoint{Boundary: v.Boundary, Commit: 9}, Highest: v.Through}
	fake.Applied.Digest = wire.Fingerprint("wrong", 1)
	if e = c.accept(l.ctx, w, fake); e == nil {
		t.Fatal("wrong digest accepted")
	}
	fake.Applied.Digest = v.Digest
	fake.Site.InstanceID += "other"
	if e = c.accept(l.ctx, w, fake); e == nil {
		t.Fatal("wrong instance accepted")
	}
	l.eq(0, "select closed_through from authority_reclaim where site_key=?", c.s.Key())
	ref := wire.ReclaimReceipt{Site: c.s, Result: wire.NeedsRecheck, Rejected: &v.Boundary, Difference: "pending:test", Highest: v.Through}
	l.ok(c.decline(l.ctx, w, ref))
	ref.Result = "PROGRESS"
	l.ok(control.ValidatePeer(l.ctx, l.db, c.s, ref))
	p.response = ref
	l.ok(c.round(l.ctx))
	z, e := control.ReadWindow(l.ctx, l.db, c.s, false)
	l.ok(e)
	if z.Due || z.Current.BatchNo != v.BatchNo+1 || z.Current.Through != v.Through || z.Rejected.BatchNo != 0 {
		t.Fatal("rejected attempt was reused")
	}
	fake.Site = c.s
	if c.accept(l.ctx, w, fake) == nil {
		t.Fatal("late receipt accepted")
	}
	if e = control.ValidatePeer(l.ctx, l.db, c.s, ref); e == nil {
		t.Fatal("reverted backup allowed")
	}
}

func TestPermissionDBGCBatchRecovery(t *testing.T) {
	l := fixture(t)
	a := l.newRule(218)
	l.publish(a)
	l.tick(false)
	var old wire.ResourceCommand
	for i := 0; i < 36; i++ {
		x := l.cancellation(a)
		old = x
		l.tx(func(tx *sql.Tx) error {
			if e := recordStep(l.ctx, tx, x.Scope, x.Step, x, l.at.Load()); e != nil {
				return e
			}
			y := wire.Applied{Step: x.Step, Scope: x.Scope, Result: "DONE", Proof: wire.Fingerprint("cancel", x.Step), AppliedRev: x.Step.TargetRev}
			return store.RequireOne(l.ctx, tx, "update resource_step set state='applied',receipt=? where command_id=?", jsonText(y), x.Step.CommandID)
		})
	}
	p := &persistentPeer{}
	c := p.boot(l, a)
	l.ok(c.round(l.ctx))
	l.eq(36, "select count(*) from resource_step where node_id=218 and action='cancel'")
	l.ok(c.round(l.ctx))
	l.eq(4, "select count(*) from resource_step where node_id=218 and action='cancel'")
	l.eq(1, "select count(*) from authority_reclaim where node_id=218 AND sweep_cursor is not null")
	c = p.boot(l, a)
	// Fail the last public write of the next transaction. No progress
	// and no deletion may survive its rollback.
	l.exec("CREATE TRIGGER fail_gc BEFORE UPDATE ON authority_reclaim FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='sweep paused'")
	if c.round(l.ctx) == nil {
		t.Fatal("missing injected fault")
	}
	l.exec("DROP TRIGGER fail_gc")
	l.eq(4, "select count(*) from resource_step where node_id=218 and action='cancel'")
	l.eq(37, "select count(*) from authority_operation where owner_id=?", a.Scope.Owner.OwnerID)
	l.at.Add(60000)
	for i := 0; i < 7; i++ {
		l.ok(c.round(l.ctx))
	}
	l.eq(0, "select count(*) from resource_step where node_id=218 and action='cancel'")
	l.eq(1, "select count(*) from authority_operation where owner_id=?", a.Scope.Owner.OwnerID)
	l.eq(1, "select count(*) from authority_member where site_key=?", c.s.Key())
	l.eq(1, "select count(*) from authority_reclaim where node_id=218 AND sweep_cursor is null AND reason IS NULL AND closed_through=? AND confirm_due=0", old.Step.OpSeq)
	if _, e := c.Operation(l.ctx, old); !errors.Is(e, wire.ErrClosed) {
		t.Fatal("recovered previously closed command", e)
	}
	l.at.Add(70000)
	l.ok(c.round(l.ctx))
	if p.commits != 1 || p.notices != 1 {
		t.Fatal("new idle batches", p.commits, p.notices)
	}
}

// The actual immutable pending batch can outlive its selected work item.
// Removing its operation cannot turn a stale retry into a new grant.
func TestPermissionDBGCLateQueue(t *testing.T) {
	l := fixture(t)
	x := l.newRule(220)
	l.publish(x)
	l.send = func(int64, wire.Authority) bool { return false }
	l.tick(false)
	var raw string
	l.ok(l.db.QueryRow("select pending from node_authority_sync where node_id=220").Scan(&raw))
	var stale batch
	l.ok(json.Unmarshal([]byte(raw), &stale))
	if len(stale.Items) != 1 {
		t.Fatal("missing old work")
	}
	old := stale.Items[0]
	x.OpID = wire.ID()
	l.send = nil
	l.at.Add(300)
	l.publish(x)
	l.tick(false)
	peer := &persistentPeer{}
	c := peer.boot(l, x)
	for i := 0; i < 5; i++ {
		l.ok(c.round(l.ctx))
	}
	l.eq(0, "select count(*) from resource_step where command_id=?", old.Step.CommandID)
	l.eq(0, "select count(*) from authority_operation where op_seq=?", old.Step.OpSeq)
	c.Send = func(context.Context, string, wire.SyncAuthority) (wire.AuthorityReceipt, error) {
		t.Fatal("retransmitted retired command")
		return wire.AuthorityReceipt{}, nil
	}
	c.transmit(l.ctx, c.s, c.sid, []batch{stale})
	if e := l.db.Tx(l.ctx, func(tx *sql.Tx) error { return recordStep(l.ctx, tx, old.Scope, old.Step, old, l.at.Load()) }); !errors.Is(e, wire.ErrClosed) {
		t.Fatal(e)
	}
	l.eq(0, "select count(*) from resource_step where command_id=?", old.Step.CommandID)
	l.eq(1, "select count(*) from node_authority_sync where node_id=220 and state='idle' and applied_rev=sync_rev")
}

// Stop and retire a generation, leaving the owner's business operation
// separate. Its receipt is a recovery dependency until detachment.
func (l *lab) retiredForSweep(x Target) {
	l.Helper()
	l.intent(x, Paused)
	l.tick(true)
	rev, e := StopRevisions(l.ctx, l.db, []Target{x})
	l.ok(e)
	cmd := wire.ResourceCommand{Scope: x.Scope}
	cmd.Sign(control.RetireID(x.Scope, rev[Key(x.Scope)]), "retire", "retire")
	l.ok(control.BindCommand(l.ctx, l.db, &cmd))
	l.tx(func(tx *sql.Tx) error { return recordStep(l.ctx, tx, x.Scope, cmd.Step, cmd, l.at.Load()) })
	proof := wire.Applied{Scope: x.Scope, Step: cmd.Step, AppliedRev: cmd.Step.TargetRev, Result: "DONE", Proof: "retired"}
	l.exec("UPDATE resource_step SET state='applied',receipt=? WHERE command_id=?", jsonText(proof), cmd.Step.CommandID)
	l.tx(func(tx *sql.Tx) error { return Retire(l.ctx, tx, x.Scope, l.at.Load()) })
	l.exec("UPDATE forward SET status=0 WHERE id=?", x.Scope.Owner.OwnerID)
}

func TestPermissionDBGCUnrelatedForward(t *testing.T) {
	for i, kind := range []string{"deploy", "pause", "remove", "late"} {
		t.Run(kind, func(t *testing.T) {
			l := fixture(t)
			n := int64(831 + i)
			a, b := l.newRule(n), l.newRule(n)
			l.publish(a)
			l.publish(b)
			l.tick(false)
			l.retiredForSweep(a)
			l.retiredForSweep(b)
			op, token := kind, wire.ID()
			if kind == "late" {
				op = "deploy"
			}
			start := func() {
				l.exec("INSERT INTO forward_operation(forward_id,token,target_tunnel,old_entry,old_name,new_entry,new_name,operation_type) VALUES(?,?,1,1,'old',1,'old',?)", a.Scope.Owner.OwnerID, token, op)
			}
			check := func(x Target, count int64) {
				t.Helper()
				l.eq(count, "SELECT COUNT(*) FROM resource_authority WHERE scope_key=? AND purpose='retired'", Key(x.Scope))
				l.eq(count, "SELECT COUNT(*) FROM resource_step WHERE scope_key=? AND action='retire' AND receipt IS NOT NULL", Key(x.Scope))
			}
			peer := &persistentPeer{}
			c := peer.boot(l, a)
			if kind == "late" {
				// Start deployment between a consistent scan and its
				// transaction. The whole stale write must roll back.
				for i := 0; i < 6; i++ {
					r, err := project(l.ctx, l.db, c.s)
					l.ok(err)
					targets := 0
					work := r.deletions()
					for _, item := range work {
						if item.resource != nil {
							targets++
						}
					}
					// A partial sweep may still have later member rows to
					// visit. Only race the pass that will actually pin both.
					if targets == 2 && (r.sweep.cursor < work[0].key || r.sweep.cursor >= work[len(work)-1].key) {
						start()
						if err = c.idle(l.ctx, r); !errors.Is(err, wire.ErrReconcile) {
							t.Fatalf("stale plan accepted: %v", err)
						}
						l.eq(1, "SELECT COUNT(*) FROM authority_reclaim WHERE site_key=? AND COALESCE(sweep_cursor,'')=?", c.s.Key(), r.sweep.cursor)
						check(a, 1)
						check(b, 1)
						break
					}
					l.ok(c.round(l.ctx))
				}
				l.eq(1, "SELECT COUNT(*) FROM forward_operation WHERE token=?", token)
			} else {
				start()
			}
			for j := 0; j < 7; j++ {
				l.at.Add(60000)
				l.ok(c.round(l.ctx))
				if j == 1 {
					c = peer.boot(l, a)
				}
			}
			check(a, 1)
			check(b, 0)
			if op == "remove" {
				r, e := RemovalReferences(l.ctx, l.db, a.Scope.Owner)
				if e != nil || r.Token != token || !slices.Equal(r.Members, []wire.Scope{a.Scope}) {
					t.Fatal("lost delete proof", e, r)
				}
			}
			l.exec("DELETE FROM forward_operation WHERE token=?", token)
			for j := 0; j < 6; j++ {
				l.at.Add(60000)
				l.eq(1, "SELECT COUNT(*) FROM authority_reclaim WHERE site_key=? AND next_check<=?", c.s.Key(), l.at.Load())
				l.ok(c.round(l.ctx))
			}
			check(a, 0)
			check(b, 0)
		})
	}
}

func TestPermissionDBGCReplacedSite(t *testing.T) {
	l := fixture(t)
	x := l.newRule(847)
	l.publish(x)
	l.tick(false)
	s := x.Scope.Object.Site
	r := l.run
	if r.replaced(l.ctx, s) {
		t.Fatal("disconnect is not retirement")
	}
	at := l.at.Load()
	id := wire.ID()
	plan := ModePlan{Replacement: &Replacement{NodeID: s.NodeID, Previous: s.InstanceID, Next: "next", RetiredAt: at, RetiredBy: 1, ApprovedAt: at, ApprovedBy: 1},
		Rules: []ModeRule{{Owner: x.Scope.Owner, Nodes: []ModeNode{{Site: s, Scopes: []wire.Scope{x.Scope}}}}}}
	l.exec("INSERT INTO operation_request(actor_id,kind,request_id,digest,result_id,stage,detail,created_at) VALUES(1,'mode',?,?,?,'restoring',?,?)", id, wire.Fingerprint("mode-plan", plan), s.NodeID, jsonText(plan), at)
	l.retiredForSweep(x)
	if r.replaced(l.ctx, s) {
		t.Fatal("still restoring")
	}
	l.exec("UPDATE operation_request SET stage='completed' WHERE request_id=?", id)
	if r.replaced(l.ctx, s) {
		t.Fatal("stream still active")
	}
	l.exec("UPDATE meter_stream SET state='ended',last_seq=1,final_proof='receipt' WHERE node_id=? AND instance_id=?", s.NodeID, s.InstanceID)
	if !r.replaced(l.ctx, s) {
		t.Fatal("completed replacement not recognized")
	}
	other := s
	other.InstanceID = "next"
	if r.replaced(l.ctx, other) {
		t.Fatal("successor confused with predecessor")
	}
	l.exec("UPDATE meter_stream SET gap='unresolved' WHERE node_id=?", s.NodeID)
	if r.replaced(l.ctx, s) {
		t.Fatal("unsettled stream")
	}
	l.exec("UPDATE meter_stream SET gap=NULL WHERE node_id=?", s.NodeID)
	l.exec("INSERT INTO forward_operation(forward_id,token,target_tunnel,old_entry,old_name,new_entry,new_name,operation_type) VALUES(?,?,1,1,'old',1,'old','deploy')", x.Scope.Owner.OwnerID, wire.ID())
	if r.replaced(l.ctx, s) {
		t.Fatal("live operation")
	}
	l.exec("DELETE FROM forward_operation WHERE forward_id=?", x.Scope.Owner.OwnerID)
	p := &persistentPeer{}
	c := p.boot(l, x)
	c.Runner.Connected = func(n int64) (wire.Site, string, bool) { return other, "current", n == s.NodeID }
	// Process only this site's overdue row in the shared fixture database.
	c.Runner.Clock = func() int64 { return 1 }
	l.exec("UPDATE authority_reclaim SET next_check=-1 WHERE site_key=?", s.Key())
	l.ok(c.Runner.Collect(l.ctx))
	l.eq(1, "SELECT COUNT(*) FROM authority_reclaim WHERE site_key=? AND reason='replaced' AND next_check=?", s.Key(), 1+24*60*60*1000)
	l.eq(1, "SELECT COUNT(*) FROM resource_step WHERE site_key=? AND action='retire' AND state='applied'", s.Key())
	if p.queries != 0 || p.commits != 0 {
		t.Fatal("contacted successor for an old round")
	}
	l.ok(c.Runner.ConnectedAgain(l.ctx, s.NodeID))
	l.eq(0, "SELECT next_check FROM authority_reclaim WHERE site_key=?", s.Key())
}
