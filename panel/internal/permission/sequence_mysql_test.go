//go:build dbtest

package permission

import (
	"context"
	"database/sql"
	"errors"
	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"reflect"
	"testing"
)

func TestPermissionDBSerializedDeclaration(t *testing.T) {
	l := fixture(t)
	a := l.newRule(101)
	b := l.newRule(102)
	begin := func(tx *sql.Tx, v Target) (wire.Root, error) {
		return control.BeginIntent(l.ctx, tx, control.Plan{ID: v.OpID, Purpose: "deploy", Digest: wire.Fingerprint("fixture", v.Scope), Owner: v.Scope.Owner, Members: []control.Member{control.Allow(v.Scope, v.OpID, "hold"), control.Allow(v.Scope, "close-"+v.OpID, "release")}}, l.at.Load())
	}
	for _, commit := range []bool{false, true} {
		a.OpID = wire.ID()
		b.OpID = wire.ID()
		low, e := l.db.BeginTx(l.ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		l.ok(e)
		defer low.Rollback()
		first, e := begin(low, a)
		l.ok(e)
		started, done := make(chan struct{}), make(chan error, 1)
		var second wire.Root
		go func() {
			done <- l.db.Tx(l.ctx, func(tx *sql.Tx) error { close(started); r, err := begin(tx, b); second = r; return err })
		}()
		<-started
		snap, e := l.db.BeginTx(l.ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
		l.ok(e)
		before, e := store.Allocation(l.ctx, snap, false)
		l.ok(e)
		if before.Last >= first.OpSeq {
			t.Fatal("pending reported as committed")
		}
		if _, e = control.ResumeIntent(l.ctx, snap, a.Scope, a.OpID, "hold"); e == nil {
			t.Fatal("uncommitted visible")
		}
		expected := first.OpSeq
		if commit {
			l.ok(low.Commit())
			expected++
		} else {
			l.ok(low.Rollback())
		}
		l.ok(<-done)
		old, e := store.Allocation(l.ctx, snap, false)
		l.ok(e)
		l.ok(snap.Rollback())
		if !reflect.DeepEqual(old, before) || second.OpSeq != expected {
			t.Fatal("inconsistent snapshot", first, second)
		}
		v, e := control.ResumeIntent(l.ctx, l.db, b.Scope, "close-"+b.OpID, "release")
		l.ok(e)
		if v != second {
			t.Fatal("child changed parent")
		}
		if _, e = control.ResumeIntent(l.ctx, l.db, a.Scope, b.OpID, "hold"); e == nil {
			t.Fatal("site confused")
		}
		if _, e = control.ResumeIntent(l.ctx, l.db, b.Scope, b.OpID, "release"); e == nil {
			t.Fatal("unplanned action")
		}
		if !commit {
			l.eq(0, "SELECT count(*) FROM authority_operation WHERE root_id=?", a.OpID)
		}
	}
}
func TestPermissionDBRenewalRootAndPriority(t *testing.T) {
	l := fixture(t)
	a := l.newRule(103)
	remote := endpoint(a, 104, "exit")
	b := l.newRule(103)
	l.publish(a, remote)
	l.publish(b)
	l.tick(false)
	l.eq(1, "SELECT COUNT(DISTINCT op_seq) FROM resource_step WHERE op_id=?", a.OpID)
	l.eq(2, "SELECT COUNT(DISTINCT site_key) FROM resource_step WHERE op_id=?", a.OpID)
	start, e := store.Allocation(l.ctx, l.db, false)
	l.ok(e)
	l.offline.Store(104)
	for i := 0; i < 8; i++ {
		l.at.Add(5000)
		l.touch(a)
		l.touch(a)
		l.tick(false)
	}
	l.eq(start.Last, "SELECT last_op_seq FROM authority_counter")
	l.eq(1, "SELECT COUNT(DISTINCT op_seq) FROM resource_step WHERE op_id=?", a.OpID)
	l.eq(0, "SELECT batch_no FROM authority_reclaim WHERE site_key=?", site(103).Key())
	l.intent(b, Paused)
	l.tick(true)
	if l.stop[b.Scope.Key()] == 0 {
		t.Fatal("offline exit blocked independent stop")
	}
	l.offline.Store(0)
	l.at.Add(35000)
	l.tick(false)
	for _, n := range l.seen {
		if n != 1 {
			t.Fatal("completed member replayed")
		}
	}
}
func closedReply(t *testing.T, s wire.Scope, x wire.Step) wire.Applied {
	m, e := wire.NewManifest(s.Object.Site, 1, x.OpSeq, "", nil)
	if e != nil {
		t.Fatal(e)
	}
	return wire.Applied{Scope: s, Step: x, Result: wire.OperationClosed, Closed: &wire.Checkpoint{Boundary: m.Boundary, Commit: 1}}
}
func TestPermissionDBMixedTerminal(t *testing.T) {
	l := fixture(t)
	a := l.newRule(105)
	b := endpoint(a, 105, "peer")
	l.publish(a, b)
	send := l.run.Send
	l.run.Send = func(ctx context.Context, sid string, x wire.SyncAuthority) (wire.AuthorityReceipt, error) {
		r, e := send(ctx, sid, x)
		for i, s := range r.Items {
			if s.Scope == a.Scope {
				r.Items[i] = closedReply(t, s.Scope, s.Step)
			}
		}
		return r, e
	}
	l.tick(false)
	l.at.Add(32000)
	l.tick(false)
	l.eq(1, "SELECT count(*) FROM resource_step WHERE op_id=? AND state='verify'", a.OpID)
	l.eq(1, "SELECT count(*) FROM resource_step WHERE op_id=? AND state='applied'", a.OpID)
	l.eq(0, "SELECT applied_rev FROM resource_authority WHERE scope_key=?", Key(a.Scope))
	l.eq(1, "SELECT count(*) FROM node_authority_sync WHERE node_id=105 AND state='verify' AND applied_rev=0")
	if len(l.actions) != 2 {
		t.Fatal("blind repeat")
	}
	l.intent(a, Paused)
	restrict := l.run.Restrict
	l.run.Restrict = func(ctx context.Context, sid string, x wire.RestrictAuthority) (wire.AuthorityReceipt, error) {
		r, e := restrict(ctx, sid, x)
		for i, s := range r.Items {
			if s.Scope.Object.Role == "entry" {
				r.Items[i] = closedReply(t, s.Scope, s.Step)
			}
		}
		return r, e
	}
	l.tick(true)
	l.eq(1, "SELECT count(*) FROM resource_authority WHERE scope_key=? AND stop_proof IS NULL", Key(a.Scope))
	l.eq(1, "SELECT count(*) FROM resource_authority WHERE scope_key=? AND stop_proof IS NOT NULL", Key(b.Scope))
	l.eq(1, "SELECT count(*) FROM node_authority_sync WHERE node_id=105 AND deny_rev>applied_rev AND state='due' AND pending IS NULL")
	l.run.Restrict = restrict
	l.tick(true)
	l.eq(1, "SELECT count(*) FROM node_authority_sync WHERE node_id=105 AND state='blocked'")
	l.eq(2, "SELECT count(DISTINCT op_seq) FROM resource_step WHERE node_id=105 AND action='restrict'")
}
func TestPermissionDBClosedOperation(t *testing.T) {
	l := fixture(t)
	a := l.newRule(106)
	x := wire.ResourceCommand{Scope: a.Scope, HoldID: "handoff"}
	x.Sign(a.OpID, "hold", "old")
	l.tx(func(tx *sql.Tx) error {
		_, e := control.BeginIntent(l.ctx, tx, control.Plan{ID: a.OpID, Owner: a.Scope.Owner, Purpose: "handoff", Digest: wire.Fingerprint("test", a.Scope), Members: []control.Member{control.Allow(a.Scope, a.OpID, "hold")}}, l.at.Load())
		return e
	})
	count := 0
	l.run.Send = func(ctx context.Context, sid string, q wire.SyncAuthority) (wire.AuthorityReceipt, error) {
		count++
		r := closedReply(t, q.Operation.Scope, q.Operation.Step)
		return wire.AuthorityReceipt{Site: q.Site, BatchID: q.Page.BatchID, SyncRev: q.Page.SyncRev, Complete: true, Items: []wire.Applied{r}}, nil
	}
	if _, e := l.run.Operation(l.ctx, x); !errors.Is(e, wire.ErrInvalid) {
		t.Fatalf("missing sequence %v", e)
	}
	for i := 0; i < 2; i++ {
		if _, e := l.run.Execute(l.ctx, &x); !errors.Is(e, wire.ErrReconcile) {
			t.Fatalf("unknown closure %v", e)
		}
	}
	if count != 1 {
		t.Fatal("replayed unverified")
	}
	changed := x
	changed.Step.Digest = wire.Fingerprint("wrong", a.Scope)
	if _, e := l.run.Operation(l.ctx, changed); e == nil {
		t.Fatal("digest ignored")
	}
	m, e := wire.NewManifest(a.Scope.Object.Site, 1, x.Step.OpSeq, "", nil)
	l.ok(e)
	l.exec("UPDATE authority_reclaim SET closed_through=?,batch_no=1,confirmed=? WHERE site_key=?", m.Through, jsonText(control.Confirmation{Manifest: m, Commit: 2}), m.Site.Key())
	l.exec("DELETE FROM resource_step WHERE command_id=?", x.Step.CommandID)
	if _, e = l.run.Operation(l.ctx, x); !errors.Is(e, wire.ErrClosed) {
		t.Fatalf("stale %v", e)
	}
	l.eq(0, "SELECT count(*) FROM resource_step WHERE op_id=?", a.OpID)
	if count != 1 {
		t.Fatal("reopened")
	}
}

// Only a live handshake may satisfy the restore barrier. Losing a panel
// process, checking a backup or re-sending an old receipt cannot satisfy it.
func TestPermissionDBRestoreFence(t *testing.T) {
	l := fixture(t)
	a := l.newRule(131)
	b := endpoint(a, 132, "exit")
	l.publish(a, b)
	for _, i := range []int64{131, 132} {
		l.exec("INSERT INTO node (id,created_time,name,port_end,port_sta,secret,server_ip,status,version) VALUES(?,0,?,20000,10000,?,'127.0.0.1',1,?)", i, wire.ID(), wire.ID(), store.BuildID)
	}
	original, e := store.One(l.ctx, l.db, "SELECT seal,restore_pending FROM authority_counter")
	l.ok(e)
	defer func() {
		l.exec("UPDATE authority_counter SET seal=?,restore_pending=?", original.S("seal"), original["restore_pending"])
		l.exec("DELETE FROM node WHERE id IN (131,132)")
	}()
	before, e := store.Allocation(l.ctx, l.db, false)
	l.ok(e)
	canAllocate := func(yes bool) {
		e := l.db.Tx(l.ctx, func(tx *sql.Tx) error {
			_, e := store.Allocation(l.ctx, tx, true)
			return e
		})
		if yes && e != nil || !yes && !errors.Is(e, store.ErrRestoring) {
			t.Fatal("fence", yes, e)
		}
		l.eq(before.Last, "SELECT last_op_seq FROM authority_counter")
	}
	canAllocate(true)
	l.ok(store.ArmRestore(l.ctx, l.db, "lab"))
	canAllocate(false)
	l.restart()
	q := wire.ReclaimReceipt{Site: site(131), Result: "PROGRESS"}
	l.ok(control.ValidatePeer(l.ctx, l.db, q.Site, q))
	c, e := store.Allocation(l.ctx, l.db, false)
	l.ok(e)
	if len(c.Restore.Await) != 2 {
		t.Fatal("offline proof counted", c.Restore)
	}
	bad := q
	bad.Site.InstanceID = wire.ID()
	if control.AdmitPeer(l.ctx, l.db, bad.Site, bad) == nil {
		t.Fatal("unexpected instance verified")
	}
	l.ok(control.AdmitPeer(l.ctx, l.db, q.Site, q))
	l.ok(control.AdmitPeer(l.ctx, l.db, q.Site, q))
	canAllocate(false)
	l.restart()
	q.Site = site(132)
	l.ok(control.AdmitPeer(l.ctx, l.db, q.Site, q))
	canAllocate(true)
	// The older database lacks the next root already seen by the real peer.
	// Neither restarting nor a different node with a lower value can repair it.
	q.Highest = before.Last + 1
	if control.AdmitPeer(l.ctx, l.db, q.Site, q) == nil {
		t.Fatal("old backup admitted")
	}
	canAllocate(false)
	l.restart()
	q.Highest = 0
	if control.AdmitPeer(l.ctx, l.db, q.Site, q) == nil {
		t.Fatal("evidence overwritten")
	}
	if store.ArmRestore(l.ctx, l.db, "lab") == nil {
		t.Fatal("silently re-armed")
	}
	canAllocate(false)
}
