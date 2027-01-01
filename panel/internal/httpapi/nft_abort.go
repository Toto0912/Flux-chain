package httpapi

import (
	"context"
	"database/sql"
	"errors"

	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

type notPublished struct{ cause error }

func (e *notPublished) Error() string { return e.cause.Error() }
func (e *notPublished) Unwrap() error { return e.cause }

// Reject only a definite failure, never an unknown ingress outcome.
// Record the decision before undoing partial work so a crash in cleanup
// cannot turn into another attempt to publish the same failed job.
func (a *App) rejectPlan(ctx context.Context, j *engine.Job, reason error) error {
	var failure *engine.Rejection
	if !errors.As(reason, &failure) || failure.Category != nft.ErrCatDefiniteNotApplied {
		return reason
	}
	if e := store.RequireOne(ctx, a.DB, `UPDATE engine_operation SET phase='BLOCKED',failure_category='DEFINITE_NOT_APPLIED',error=?,updated_at=?
 WHERE op_id=? AND phase IN ('PLANNED','PREPARED','DOWNSTREAM_READY','APPLY_UNCONFIRMED')`, nftMessage(reason), millis(), j.Op); e != nil {
		return e
	}
	if e := a.abortJob(ctx, j); e != nil {
		return e
	}
	return &notPublished{reason}
}

func (a *App) abortJob(ctx context.Context, j *engine.Job) error {
	o := j.Owner
	commands, e := store.Rows(ctx, a.DB, "SELECT node_id,action,phase FROM engine_operation_command WHERE op_id=? AND phase<>'FAILED'", j.Op)
	if e != nil {
		return e
	}
	touched := map[int64]bool{}
	for _, r := range commands {
		touched[r.I("node_id")] = true
	}
	observed := j.Epoch
	for i := len(j.Order) - 1; i >= 0; i-- {
		node := j.Order[i]
		if !touched[node] {
			continue
		}
		p, e := a.peer(node)
		if e != nil || p.InstanceID != j.Origins[node].InstanceID {
			return engine.ErrIdentity
		}
		req := p.Request(o, j.Op, "inspect", j.Rev, j.Epoch)
		req.OwnerFilter = &o
		for _, it := range j.Items[node] {
			req.ResourceIDs = append(req.ResourceIDs, it.ResourceID)
		}
		r, e := p.Inspect(ctx, req)
		if e != nil {
			return e
		}
		if r.ObservedRevision > j.Rev {
			return engine.ErrEvidence
		}
		observed = max(observed, r.OwnerAudit.PolicyEpoch)
		action := "abort"
		for _, row := range r.ResourceResults {
			if row.PendingIntent || row.Present && row.Generation != j.Rev {
				return engine.ErrEvidence
			}
			if row.Present && row.State != "prepared" {
				// Ingress is the final step. Its presence contradicts rejection.
				if node == j.Entry {
					return engine.ErrEvidence
				}
				action = "retire"
			}
		}
		if _, e = p.Lifecycle(ctx, o, action, j.Rev, j.Epoch, req.ResourceIDs, action == "retire"); e != nil {
			return e
		}
	}
	rows, e := store.Rows(ctx, a.DB, "SELECT * FROM engine_resource WHERE op_id=?", j.Op)
	if e != nil {
		return e
	}
	if j.Chain() {
		for _, group := range perNode(rows) {
			if !touched[group[0].I("node_id")] {
				continue
			}
			if e = a.removeProbes(ctx, group, true); e != nil {
				return e
			}
		}
	}
	return a.finishRejection(ctx, j, rows, observed, nft.ErrCatDefiniteNotApplied)
}

// Both preparations and expired trials must have proved the candidate is
// gone. Only preparations may lack meters. Never use abort for an installed
// candidate or discard its final settlement.
func (a *App) finishRejection(ctx context.Context, j *engine.Job, rows []Row, observed int64, cause string) error {
	o := j.Owner
	if j.FromGost {
		if e := a.undoFromGost(ctx, j); e != nil {
			return e
		}
	}
	return a.DB.Tx(ctx, func(tx *sql.Tx) error {
		r, err := store.One(ctx, tx, "SELECT status FROM "+j.Table()+" WHERE id=? AND desired_rev=? AND policy_epoch=? FOR UPDATE", o.ID, j.Rev, j.Epoch)
		if err != nil {
			return err
		}
		if !j.Chain() && r.I("status") != -3 {
			return store.ErrConflict
		}
		if j.Mode == "restore" && a.managed && !j.Chain() && j.Switch == "" && !j.FromGost {
			// The former generation is draining. There is nothing to
			// re-authorize in place. Keep the durable repair and back off
			// before attempting a fresh deployment, including after restart.
			if observed > j.Epoch {
				return store.ErrConflict
			}
			if e := store.RetireBindings(ctx, tx, rows, cause == nft.ErrCatDefiniteNotApplied, millis()); e != nil {
				return e
			}
			if e := engine.AbortPorts(ctx, tx, j.Op); e != nil {
				return e
			}
			if _, e := tx.ExecContext(ctx, "DELETE FROM engine_resource WHERE op_id=? AND generation=?", j.Op, j.Rev); e != nil {
				return e
			}
			at := millis()
			return store.RequireOne(ctx, tx, "UPDATE engine_operation SET failure_category='RESTORE_RETRY',retry_at=?,updated_at=? WHERE op_id=? AND phase='BLOCKED' AND failure_category=?", at+30000, at, j.Op, cause)
		}
		if e := store.RequireOne(ctx, tx, "UPDATE engine_operation SET phase='FAILED',retry_at=0,updated_at=? WHERE op_id=? AND phase='BLOCKED' AND failure_category=?", millis(), j.Op, cause); e != nil {
			return e
		}
		if e := engine.AbortPorts(ctx, tx, j.Op); e != nil {
			return e
		}
		if _, e := tx.ExecContext(ctx, "DELETE FROM engine_resource WHERE op_id=? AND generation=?", j.Op, j.Rev); e != nil {
			return e
		}
		if e := store.RetireBindings(ctx, tx, rows, cause == nft.ErrCatDefiniteNotApplied, millis()); e != nil {
			return e
		}
		// The original nft generation has already been retired if recovery itself
		// is rejected. Restore its durable intent, never an active flag or a GOST candidate.
		if j.Switch != "" && !j.FromGost {
			t, e := engine.LoadSwitch(ctx, tx, o)
			if e != nil || t.ID != j.Switch || t.Phase != "RESTORING_NFT" {
				return store.ErrConflict
			}
			if j.Chain() {
				e = store.RequireOne(ctx, tx, "UPDATE chain_cleanup SET kind='switch-gost',resources='[]' WHERE chain_id=? AND kind='nft-deploy'", o.ID)
			} else {
				e = store.RequireOne(ctx, tx, "UPDATE forward_operation SET engine_op_id=? WHERE forward_id=? AND operation_type='deploy' AND engine_op_id=?", j.Switch, o.ID, j.Op)
			}
			if e != nil {
				return e
			}
			if e = t.Step(ctx, tx, "RESTORING_NFT"); e != nil {
				return e
			}
			return store.RequireOne(ctx, tx, "UPDATE "+j.Table()+" SET desired_rev=?,policy_epoch=? WHERE id=?", t.Revision, j.Epoch, o.ID)
		}
		if j.Chain() {
			if e := finishJournal(ctx, tx, o.ID, "nft-deploy", false); e != nil {
				return e
			}
		} else if e := store.RequireOne(ctx, tx, "DELETE FROM forward_operation WHERE forward_id=? AND operation_type='deploy' AND engine_op_id=?", o.ID, j.Op); e != nil {
			return e
		}
		if j.Switch != "" {
			if err := engine.FinishSwitch(ctx, tx, j.Switch, "RESTORED", j.Previous); err != nil {
				return err
			}
		}
		if j.Mode == "create" {
			if _, e := tx.ExecContext(ctx, "DELETE FROM rule_intent WHERE owner_kind=? AND owner_id=? AND (intent='pending' OR (intent='enabled' AND policy_epoch=?))", o.Kind, o.ID, j.Epoch); e != nil {
				return e
			}
			return store.RequireOne(ctx, tx, "DELETE FROM "+j.Table()+" WHERE id=?", o.ID)
		}
		if a.managed && j.Previous > 0 {
			return reaffirm(ctx, tx, j, observed, millis())
		}
		return store.RequireOne(ctx, tx, "UPDATE "+j.Table()+" SET desired_rev=?,policy_epoch=?,status=? WHERE id=?", j.Previous, max(j.PreviousEpoch, observed), j.PreviousStatus, o.ID)
	})
}
