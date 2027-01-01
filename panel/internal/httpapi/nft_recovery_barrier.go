package httpapi

import (
	"context"
	"database/sql"
	"slices"

	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
)

func recoveryStage(kind string) bool {
	switch kind {
	case "lease_fence", "lease_settle", "lease_retire", "lease_deploy":
		return true
	}
	return false
}

func advanceRecovery(ctx context.Context, q store.Queryer, j *engine.Job, old, next string) error {
	return store.RequireOne(ctx, q, `UPDATE chain_cleanup c JOIN forward_chain f ON f.id=c.chain_id SET c.kind=?
 WHERE c.chain_id=? AND c.kind=? AND f.status=1 AND f.confirmed_rev=? AND f.desired_rev=? AND f.policy_epoch=?`,
		next, j.Owner.ID, old, j.Previous, j.Rev, j.Epoch)
}

// The next stage becomes durable only after all nodes have acknowledged
// this one. A partial fence or retirement can be safely repeated by ID.
// Rechecking the owner and generation also lets a stop intent take priority.
func (a *App) recoveryBarrier(ctx context.Context, j *engine.Job, peers map[int64]engine.Peer) error {
	if j.Mode != engine.AutoRecover {
		return nil
	}
	if j.Recovery <= 0 || j.Previous != j.Recovery || j.Paused || j.Rev <= j.Previous || j.Epoch <= j.PreviousEpoch {
		return engine.ErrEvidence
	}
	phase := "lease_fence"
	if j.Chain() {
		r, e := store.One(ctx, a.DB, "SELECT kind FROM chain_cleanup WHERE chain_id=?", j.Owner.ID)
		if e != nil {
			return e
		}
		phase = r.S("kind")
		if !recoveryStage(phase) {
			return store.ErrConflict
		}
		if phase == "lease_deploy" {
			return nil
		}
	} else {
		// Ordinary rules use their first durable successor command as the
		// cutover marker. An old fence must never target a newer deployment.
		sent, e := exists(ctx, a.DB, "SELECT 1 FROM engine_operation_command WHERE op_id=?", j.Op)
		if e != nil || sent {
			return e
		}
	}
	src, e := engine.RecoverySource(ctx, a.DB, j.Owner, j.Previous, j.Rev)
	if e != nil {
		return e
	}
	if src.Job.Epoch != j.PreviousEpoch || len(src.Job.Items) != len(peers) {
		return engine.ErrEvidence
	}
	ids := map[int64][]string{}
	for _, n := range j.Order {
		if src.Job.Origins[n].InstanceID != peers[n].InstanceID || !a.current(n, peers[n].SID) {
			return engine.ErrIdentity
		}
		for _, it := range src.Job.Items[n] {
			ids[n] = append(ids[n], it.ResourceID)
		}
		if len(ids[n]) == 0 {
			return engine.ErrEvidence
		}
	}
	if phase == "lease_fence" {
		for _, n := range slices.Backward(j.Order) {
			if _, e = peers[n].Lifecycle(ctx, j.Owner, "fence", j.Previous, j.Epoch, ids[n], true); e != nil {
				return e
			}
		}
		if j.Chain() {
			if e = advanceRecovery(ctx, a.DB, j, phase, "lease_settle"); e != nil {
				return e
			}
		}
		phase = "lease_settle"
	}
	if phase == "lease_settle" {
		for _, n := range j.Order {
			stopped, err := src.Inspect(ctx, peers[n], j.Epoch, true)
			if err != nil {
				return err
			}
			if !stopped {
				return engine.ErrEvidence
			}
		}
		if e = src.VerifyLedger(ctx, a.DB); e != nil || !j.Chain() {
			return e
		}
		if e = advanceRecovery(ctx, a.DB, j, phase, "lease_retire"); e != nil {
			return e
		}
	}
	for _, n := range slices.Backward(j.Order) {
		if _, e = peers[n].RetirePrevious(ctx, j, ids[n]); e != nil {
			return e
		}
	}
	return a.DB.Tx(ctx, func(tx *sql.Tx) error {
		if e := advanceRecovery(ctx, tx, j, "lease_retire", "lease_deploy"); e != nil {
			return e
		}
		// Keep the active port reservations and the successor reference until
		// publication confirms both transports. Preserve historical cursors.
		var closed []Row
		for _, r := range src.Rows {
			closed = append(closed, r)
		}
		if e := store.RetireBindings(ctx, tx, closed, false, millis()); e != nil {
			return e
		}
		result, e := tx.ExecContext(ctx, `DELETE FROM engine_resource WHERE owner_kind='chain' AND owner_id=? AND generation=? AND op_id=? AND meter_blocked=0`, j.Owner.ID, j.Previous, src.Job.Op)
		if e != nil {
			return e
		}
		if n, e := result.RowsAffected(); e != nil || int(n) != len(src.Rows) {
			return engine.ErrEvidence
		}
		return store.RequireOne(ctx, tx, `UPDATE engine_operation SET phase='DONE',updated_at=? WHERE op_id=? AND phase='CONFIRMED'`, millis(), src.Job.Op)
	})
}
