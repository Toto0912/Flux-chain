//go:build dbtest

package permission

import (
	"database/sql"
	"errors"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
	"testing"
)

func TestPermissionDBPhysicalHistory(t *testing.T) {
	l := fixture(t)
	x := l.newRule(81)
	key := Key(x.Scope)
	l.publish(x)
	for i := 1; i <= 48; i++ {
		if i > 1 {
			l.at.Add(1800000)
		}
		if i%4 == 0 {
			x.LimiterRev++
			l.publish(x)
		}
		l.tick(false)
		l.eq(int64(min(i, 3)), "SELECT COUNT(*) FROM resource_step WHERE scope_key=? AND state='applied'", key)
		if i == 28 || i == 48 {
			l.restart()
			l.eq(1, "SELECT COUNT(*) FROM resource_authority WHERE scope_key=? AND effective IS NOT NULL AND JSON_EXTRACT(effective,'$.Grant.permit.authorityRev')=applied_rev AND applied_rev=authority_rev", key)
			l.eq(2, "SELECT COUNT(*) FROM resource_step WHERE scope_key=? AND command_id IN (?,?)", key, l.actions[0].Step.CommandID, l.actions[len(l.actions)-1].Step.CommandID)
			t.Logf("verified %d grants, first previous latest", i)
		}
	}
}
func TestPermissionDBRemovalEvidence(t *testing.T) {
	for _, detached := range []bool{false, true} {
		l := fixture(t)
		x := l.newRule(82)
		l.publish(x)
		o := x.Scope.Owner
		token := wire.ID()
		l.exec("INSERT INTO forward_operation(forward_id,token,target_tunnel,old_entry,old_name,new_entry,new_name,operation_type) VALUES(?,?,1,1,'old',1,'old','remove')", o.OwnerID, token)
		if detached {
			l.exec("DELETE FROM forward WHERE id=?", o.OwnerID)
			l.exec("UPDATE forward_operation SET operation_type='pause' WHERE forward_id=?", o.OwnerID)
		}
		l.tx(func(tx *sql.Tx) error { return Retire(l.ctx, tx, x.Scope, l.at.Load()) })
		check := func() {
			t.Helper()
			ref, err := RemovalReferences(l.ctx, l.db, o)
			if err != nil || ref.Token != token || len(ref.Members) != 1 || ref.Members[0] != x.Scope {
				t.Fatal(err, ref)
			}
			l.eq(0, "SELECT COUNT(*) FROM resource_step WHERE scope_key=? AND state='applied'", Key(x.Scope))
		}
		l.restart()
		check()
		rollback := errors.New("rollback")
		if e := l.db.Tx(l.ctx, func(tx *sql.Tx) error {
			if e := store.RequireOne(l.ctx, tx, "DELETE FROM forward_operation WHERE forward_id=? AND token=?", o.OwnerID, token); e != nil {
				return e
			}
			return rollback
		}); !errors.Is(e, rollback) {
			t.Fatal(e)
		}
		check()
		l.exec("DELETE FROM forward_operation WHERE forward_id=? AND token=?", o.OwnerID, token)
		ref, err := RemovalReferences(l.ctx, l.db, o)
		if err != nil || ref.Token != "" || len(ref.Members) != 0 {
			t.Fatal(err, ref)
		}
		t.Logf("detached=%v retained until commit", detached)
	}
}

func TestPreparationEvidenceBeforeReply(t *testing.T) {
	l := fixture(t)
	x := l.newRule(84)
	b := wire.Bundle{Services: []gost.ServiceConfig{{Name: x.Meters[0].ServiceName}}}
	x.Scope.ConfigDigest = b.Digest()
	c := wire.ResourceCommand{Scope: x.Scope, Bundle: &b, Meters: x.Meters}
	c.Sign(x.OpID, "prepare", "prepare")
	l.tx(func(tx *sql.Tx) error { return stage(l.ctx, tx, c) })
	l.restart()
	if ok, e := CancellationRequired(l.ctx, l.db, c); e != nil || !ok {
		t.Fatal(e, ok)
	}
	cancel := wire.ResourceCommand{Scope: x.Scope}
	cancel.Sign(x.OpID, "cancel", "cancel")
	proof := wire.Applied{Scope: x.Scope, Step: cancel.Step, Result: "DONE", AppliedRev: cancel.Step.TargetRev, Proof: "cancelled"}
	l.tx(func(tx *sql.Tx) error { return finishPreparation(l.ctx, tx, cancel, proof) })
	if ok, e := CancellationRequired(l.ctx, l.db, c); e != nil || ok {
		t.Fatal("cancellation receipt lost", e)
	}
	if err := l.db.Tx(l.ctx, func(tx *sql.Tx) error { return stage(l.ctx, tx, c) }); err == nil {
		t.Fatal("reactivated old preparation")
	}
}
