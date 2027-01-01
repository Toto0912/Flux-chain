package billing

import (
	"context"
	"database/sql"
	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// QueueOwner stores work in the transaction that changed the decision.
// A later version supersedes the pending payload; an ACK is tied to its revision.
func QueueOwner(ctx context.Context, tx *sql.Tx, kind string, id int64, reason string, deny bool, at int64) error {
	if err := QueueDecision(ctx, tx, kind, id, reason, deny, at); err != nil {
		return err
	}
	if deny {
		return control.RegisterStop(ctx, tx, wire.Owner{OwnerKind: kind, OwnerID: id}, reason, at)
	}
	return nil
}

// QueueDecision is used directly only when a larger enclosing decision
// registers this fence together with all of its other participants.
func QueueDecision(ctx context.Context, tx *sql.Tx, kind string, id int64, reason string, deny bool, at int64) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO node_authority_sync(node_id,scope_kind,scope_id,state,reason,due_at,updated_at,deny_rev)
 SELECT DISTINCT node_id,owner_kind,owner_id,'due',?,?,?,? FROM resource_authority WHERE owner_kind=? AND owner_id=? AND purpose<>'retired'
 ON DUPLICATE KEY UPDATE deny_rev=IF(VALUES(deny_rev)>0,sync_rev+1,deny_rev),sync_rev=sync_rev+1,state='due',reason=VALUES(reason),due_at=VALUES(due_at),updated_at=VALUES(updated_at),attempt=0,next_refresh_at=NULL,pending=NULL`, reason, at, at, deny, kind, id)
	if err != nil || deny {
		return err
	}
	return control.OwnerChanged(ctx, tx, kind, id)
}
func (l *Ledger) changed(r Row, reason string) error {
	col := "user_id"
	if balanceKind(r) == Grant {
		col = "grant_id"
	}
	owners, e := store.Rows(l.Ctx, l.Tx, "SELECT DISTINCT owner_kind,owner_id FROM resource_authority WHERE "+col+"=? AND purpose<>'retired' ORDER BY owner_kind,owner_id", r.I("id"))
	if e != nil {
		return e
	}
	for _, o := range owners {
		if e = QueueOwner(l.Ctx, l.Tx, o.S("owner_kind"), o.I("owner_id"), reason, reason == "gap", l.Now.UnixMilli()); e != nil {
			return e
		}
	}
	return nil
}

// Block records a real disqualification. A period roll or a top-up may
// schedule new work, but neither can turn this intent back on.
func (l *Ledger) Block(r Row) error {
	if l.Owner.I("role_id") == 0 {
		return nil
	}
	reason := "quota"
	if r.I("exp_time") <= l.Now.UnixMilli() {
		reason = "expired"
	} else if r.I("status") != 1 {
		reason = "revoked"
	}
	return l.disable(r, reason)
}
func (l *Ledger) disable(r Row, reason string) error {
	// A planned machine handoff temporarily marks an enabled rule as
	// stopped while its resources close. Remember a real disqualification
	// during that interval even if the user renews before the new host
	// arrives. Do not overwrite an explicit pause or start a second cleanup.
	stmt := `SELECT id,policy_epoch FROM forward WHERE user_id=? AND
 (status IN (1,-1,-3) OR (status=0 AND EXISTS (SELECT 1 FROM rule_intent i
  WHERE i.owner_kind='forward' AND i.owner_id=forward.id AND i.intent='enabled' AND i.scope_ref IS NOT NULL)))`
	args := []any{l.Owner.I("id")}
	if balanceKind(r) == Grant {
		stmt += " AND (tunnel_id=? OR id IN (SELECT forward_id FROM forward_operation WHERE target_tunnel=?))"
		args = append(args, r.I("tunnel_id"), r.I("tunnel_id"))
	}
	list, e := store.Rows(l.Ctx, l.Tx, stmt+" ORDER BY id FOR UPDATE", args...)
	if e != nil {
		return e
	}
	now := l.Now.UnixMilli()
	for _, f := range list {
		id, rev := f.I("id"), f.I("policy_epoch")+1
		if e = store.RequireOne(l.Ctx, l.Tx, "UPDATE forward SET status=IF(status=0,0,-2),policy_epoch=? WHERE id=?", rev, id); e != nil {
			return e
		}
		if e = l.exec(`INSERT INTO rule_intent(owner_kind,owner_id,intent,reason,policy_epoch,updated_at) VALUES('forward',?,'disabled',?,?,?)
 ON DUPLICATE KEY UPDATE reason=IF(intent IN ('paused','deleted','revoked'),reason,VALUES(reason)),intent=IF(intent IN ('paused','deleted','revoked'),intent,'disabled'),policy_epoch=GREATEST(policy_epoch,VALUES(policy_epoch)),updated_at=VALUES(updated_at)`, id, reason, rev, now); e != nil {
			return e
		}
		if e = QueueOwner(l.Ctx, l.Tx, "forward", id, reason, true, now); e != nil {
			return e
		}
	}
	return nil
}

func (l *Ledger) SpeedChanged(g Row) error { return l.changed(g, "speed") }
