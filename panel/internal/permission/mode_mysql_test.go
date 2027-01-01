//go:build dbtest

package permission

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// A prepare or commit retry must address the original, reviewed membership.
// The last mode acknowledgement still isn't proof of resumed listeners.
func TestPermissionDBModeHandoff(t *testing.T) {
	l := fixture(t)
	x, y := l.newRule(1), l.newRule(2)
	l.publish(x)
	l.publish(y)
	l.tick(false)
	owners := []wire.Owner{x.Scope.Owner, y.Scope.Owner}
	p, e := ReviewMode(l.ctx, l.db, owners, wire.Online)
	l.ok(e)
	var m Maintenance
	begin := func(tx *sql.Tx) error {
		var err error
		m, err = BeginMode(l.ctx, tx, 1, owners, wire.Online, p.Stamp, l.at.Load())
		return err
	}
	l.exec("UPDATE forward SET name='renamed' WHERE id=?", x.Scope.Owner.OwnerID)
	if l.db.Tx(l.ctx, begin) == nil {
		t.Fatal("accepted a changed review")
	}
	p, e = ReviewMode(l.ctx, l.db, owners, wire.Online)
	l.ok(e)
	l.tx(begin)
	id := m.ID
	l.tx(begin)
	if m.ID != id {
		t.Fatal("retry was not idempotent")
	}
	phase := func(want string) {
		t.Helper()
		s, err := ModeStatus(l.ctx, l.db, id)
		l.ok(err)
		if s.Phase != want {
			t.Fatalf("got %s, want %s", s.Phase, want)
		}
		for _, o := range owners {
			if (Editable(l.ctx, l.db, o) == nil) != (want == Completed) {
				t.Fatal("membership guard", want)
			}
		}
	}
	advance := func(want string) {
		t.Helper()
		l.ok(l.run.RunModes(l.ctx))
		phase(want)
	}
	release := func(tx *sql.Tx) error { return ReleaseMode(l.ctx, tx, id, p.Stamp, l.at.Load()) }
	if l.db.Tx(l.ctx, release) == nil {
		t.Fatal("early thaw")
	}
	advance(Freezing)
	l.tick(true)
	advance(Preparing)
	var lost string
	count := map[string]int{}
	rig := func() {
		original := l.run.Send
		l.run.Send = func(ctx context.Context, sid string, b wire.SyncAuthority) (wire.AuthorityReceipt, error) {
			c := b.Operation
			if c == nil {
				return original(ctx, sid, b)
			}
			count[c.Step.CommandID]++
			if c.Step.Action == wire.CommitMode && lost == "" {
				lost = c.Step.CommandID
				return wire.AuthorityReceipt{}, wire.ErrReconcile
			}
			proof := c.Mode.Proof(c.Step.Action)
			got := wire.Applied{Scope: c.Scope, Step: c.Step, Proof: "read-back", Result: "DONE", AppliedRev: c.Step.TargetRev, Details: &wire.ResourceProof{Mode: &proof}}
			return wire.AuthorityReceipt{BatchID: b.Page.BatchID, Site: b.Site, SyncRev: b.Page.SyncRev, Complete: true, Items: []wire.Applied{got}}, nil
		}
	}
	rig()
	advance(Committing)
	advance(Committing)
	l.restart()
	rig()
	advance(Frozen)
	advance(Frozen)
	l.tx(release)
	advance(Checking)
	advance(Checking)
	l.tick(false)
	advance(Completed)
	if len(count) != 6 || count[lost] != 2 {
		t.Fatal(count)
	}
	for k, n := range count {
		if k != lost && n != 1 {
			t.Fatal("repeated acknowledged step", k)
		}
	}
	for _, o := range owners {
		items, e := Targets(l.ctx, l.db, o)
		l.ok(e)
		if len(items) != 1 || items[0].Mode != wire.Online || items[0].ModeEpoch != 2 {
			t.Fatal(items)
		}
	}
}

func TestPermissionDBReplacementFreeze(t *testing.T) {
	l := fixture(t)
	x := l.newRule(75)
	y := l.extra(x, 75)
	l.publish(x)
	l.publish(y)
	l.tick(false)
	l.intent(y, Paused)
	l.tick(true)
	l.exec("UPDATE forward SET status=0 WHERE id=?", y.Scope.Owner.OwnerID)
	owners := []wire.Owner{x.Scope.Owner, y.Scope.Owner}
	host := x.Scope.Object.Site
	move := Replacement{NodeID: host.NodeID, Previous: "other-host", Addresses: NodeAddresses{Entry: "east.example", Peer: "relay.example"}}
	if _, err := ReviewReplacement(l.ctx, l.db, owners, move); err == nil {
		t.Fatal("accepted a different installation")
	}
	move.Previous = host.InstanceID
	p, e := ReviewReplacement(l.ctx, l.db, owners, move)
	l.ok(e)
	var m Maintenance
	l.tx(func(tx *sql.Tx) error {
		var err error
		m, err = BeginReplacement(l.ctx, tx, 1, p, p.Stamp, l.at.Load())
		return err
	})
	if m.Phase != Retiring || m.Stopped(l.ctx, l.db) == nil {
		t.Fatal("accepted freeze before receipts")
	}
	l.tick(true)
	l.restart()
	m, e = ModeStatus(l.ctx, l.db, m.ID)
	l.ok(e)
	l.ok(m.Stopped(l.ctx, l.db))
	if l.db.Tx(l.ctx, func(tx *sql.Tx) error { return m.AdvanceReplacement(l.ctx, tx, Restoring, l.at.Load()) }) == nil {
		t.Fatal("restored without retirement and instance review")
	}
	for _, o := range owners {
		if Editable(l.ctx, l.db, o) == nil {
			t.Fatal("released an unconfirmed rule")
		}
	}
	// A freeze hides the listener but is not a user pause. Revocation
	// before pairing must win even if the grant is renewed afterwards.
	l.tx(func(tx *sql.Tx) error {
		book, err := billing.Lock(l.ctx, tx, x.UserID)
		if err != nil {
			return err
		}
		book.Now = time.UnixMilli(l.at.Load())
		g, err := book.Grant(x.GrantID)
		if err != nil {
			return err
		}
		if err = book.Apply(g, Row{"status": int64(0)}, false); err != nil {
			return err
		}
		if err = book.Block(g); err != nil {
			return err
		}
		return book.Apply(g, Row{"status": int64(1)}, false)
	})
	l.eq(1, "SELECT COUNT(*) FROM rule_intent WHERE owner_kind='forward' AND owner_id=? AND scope_ref=? AND intent='disabled' AND reason='revoked'", x.Scope.Owner.OwnerID, m.ID)
	l.eq(1, "SELECT COUNT(*) FROM rule_intent WHERE owner_kind='forward' AND owner_id=? AND scope_ref=? AND intent='paused'", y.Scope.Owner.OwnerID, m.ID)
	l.eq(2, "SELECT COUNT(*) FROM forward WHERE id IN (?,?) AND status=0", x.Scope.Owner.OwnerID, y.Scope.Owner.OwnerID)
	l.tick(true)
	l.tick(false)
	l.deadline(x, 0)
	l.deadline(y, 0)
}
