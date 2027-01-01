package permission

import (
	"context"
	"database/sql"

	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// Keep lease_until as a short, observed kernel deadline. AppliedUntil is
// the separately persisted permission. Never use the latter as lease proof.
func kernelAck(ctx context.Context, tx *sql.Tx, x wire.Applied, at int64) error {
	s := x.Scope
	obj := s.Object
	if obj.Engine != "nftables" {
		if !control.IsRestore(x.Step.OpID) {
			return nil
		}
		return confirmRepair(ctx, tx, x, at)
	}
	o := s.Owner
	if x.Result == "APPLIED" {
		if x.Details == nil || x.Details.Kernel == nil {
			return wire.ErrReconcile
		}
		k := x.Details.Kernel
		if !k.Pair.Matches(s) || k.LeaseUntil <= at || k.ObservedAt <= 0 || k.LeaseUntil > min(k.ObservedAt+120000, x.AppliedUntil) {
			return wire.ErrReconcile
		}
		for _, v := range k.Pair.Items {
			if e := store.RequireOne(ctx, tx, `UPDATE engine_resource SET policy_epoch=?,lease_until=?,updated_at=?,state=IF(state='draining','draining','active'),meter_blocked=0 WHERE node_id=? AND resource_id=? AND token=? AND owner_kind=? AND owner_id=? AND generation=? AND policy_epoch<=? AND state IN ('active','prepared','paused','draining')`, s.PolicyEpoch, k.LeaseUntil, at, obj.Site.NodeID, v.ResourceID, v.Token, o.OwnerKind, o.OwnerID, obj.Generation, s.PolicyEpoch); e != nil {
				return e
			}
		}
	} else if x.Result == "BLOCKED" {
		if _, err := tx.ExecContext(ctx, `UPDATE engine_resource SET lease_until=0,updated_at=?,policy_epoch=GREATEST(policy_epoch,?),state=IF(state='draining','draining','paused') WHERE node_id=? AND owner_kind=? AND owner_id=? AND generation=? AND port=? AND state IN ('prepared','paused','active','draining')`, at, s.PolicyEpoch, obj.Site.NodeID, o.OwnerKind, o.OwnerID, obj.Generation, obj.Port); err != nil {
			return err
		}
	} else {
		return wire.ErrReconcile
	}
	return confirmRepair(ctx, tx, x, at)
}

// Serialize concurrent member receipts on the rejected operation. Its
// original root, not the format of a child ID, identifies the deployment.
func confirmRepair(ctx context.Context, tx *sql.Tx, x wire.Applied, at int64) error {
	s, step := x.Scope, x.Step
	o := s.Owner
	stmt := `SELECT op_id,policy_epoch FROM engine_operation
 WHERE owner_kind=? AND owner_id=? AND phase='BLOCKED' AND failure_category IN ('REAUTHORIZE','REAUTHORIZE_TRIAL') AND policy_epoch<?`
	args := []any{o.OwnerKind, o.OwnerID, s.PolicyEpoch}
	if x.Result == "APPLIED" {
		if !control.IsRestore(step.OpID) {
			return nil
		}
		stmt += ` AND op_id=(SELECT root_id FROM authority_operation
 WHERE installation_key=? AND op_seq=? AND root_digest=? AND owner_kind=? AND owner_id=?)`
		args = append(args, store.InstallationKey(s.Object.Site.InstallationID), step.Root.OpSeq, step.Root.RootDigest, o.OwnerKind, o.OwnerID)
	}
	rows, err := store.Rows(ctx, tx, stmt+" FOR UPDATE", args...)
	if err != nil {
		return err
	}
	for _, r := range rows {
		op := r.S("op_id")
		if x.Result == "APPLIED" {
			ok, err := restoredMembers(ctx, tx, s, op, step.Root, at)
			if err != nil {
				return err
			}
			if !ok {
				continue
			}
		}
		// A newer physical stop also supersedes the rejected deployment.
		if _, err := tx.ExecContext(ctx, `UPDATE engine_operation SET phase='FAILED',
 failure_category=IF(failure_category='REAUTHORIZE_TRIAL','TRIAL_EXPIRED','DEFINITE_NOT_APPLIED'),updated_at=?
 WHERE op_id=? AND phase='BLOCKED' AND NOT EXISTS (SELECT 1 FROM engine_resource
 WHERE owner_kind=? AND owner_id=? AND state IN ('active','paused') AND policy_epoch<=?)`,
			at, op, o.OwnerKind, o.OwnerID, r.I("policy_epoch")); err != nil {
			return err
		}
	}
	return nil
}

// A kernel exit and a GOST probe may report in either order. An older
// verified_at or a still-valid lease is not proof of the new decision.
func restoredMembers(ctx context.Context, tx *sql.Tx, s wire.Scope, op string, root wire.Root, at int64) (bool, error) {
	rows, err := resources(ctx, tx, s.Owner)
	if err != nil {
		return false, err
	}
	receipts := lookupReceipts(rows)
	found := false
	for _, row := range rows {
		if row.S("purpose") != "current" {
			continue
		}
		t, err := Decode(row)
		if err != nil {
			return false, err
		}
		ack, ok := receipts[t.Scope.Key()]
		if !ok || t.Scope.PolicyEpoch != s.PolicyEpoch || ack.Step.Root != root ||
			ack.Step.OpID != t.OpID || ack.AppliedUntil <= at || row.I("applied_rev") < row.I("authority_rev") ||
			(t.OpID != control.RestoreID(t.Scope, op) && t.OpID != "restore-"+op) {
			return false, nil
		}
		found = found || t.Scope == s
	}
	return found, nil
}
