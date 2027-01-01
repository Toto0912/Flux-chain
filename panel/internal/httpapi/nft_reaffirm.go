package httpapi

import (
	"context"
	"database/sql"

	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func ownerOf(j *engine.Job) wire.Owner {
	return wire.Owner{OwnerKind: j.Owner.Kind, OwnerID: j.Owner.ID}
}

// Rejection rolls back only the proposed configuration. A downstream that
// prepared it can already have advanced its policy watermark. Reserve one
// higher version for all previously confirmed members, including the ingress
// that refused preparation. Do not fabricate a node receipt in this transaction.
func reaffirm(ctx context.Context, tx *sql.Tx, j *engine.Job, observed, at int64) error {
	o := ownerOf(j)
	it, err := store.One(ctx, tx, "SELECT * FROM rule_intent WHERE owner_kind=? AND owner_id=? FOR UPDATE", o.OwnerKind, o.OwnerID)
	if err != nil {
		return err
	}
	if it.I("policy_epoch") > j.Epoch || it.S("intent") != permission.Enabled && j.PreviousStatus == 1 {
		return wire.ErrRestricted
	}
	old, err := permission.Targets(ctx, tx, o)
	if err != nil {
		return err
	}
	for _, t := range old {
		observed = max(observed, t.Scope.PolicyEpoch)
	}
	_, epoch, err := engine.Advance(ctx, tx, j.Owner, j.Rev, max(observed, j.Epoch), at, false)
	if err != nil {
		return err
	}
	if err = store.RequireOne(ctx, tx, "UPDATE "+j.Table()+" SET desired_rev=?,policy_epoch=?,status=? WHERE id=? AND confirmed_rev=? AND policy_epoch=?", j.Previous, epoch, j.PreviousStatus, o.OwnerID, j.Previous, j.Epoch); err != nil {
		return err
	}
	if err = store.RequireOne(ctx, tx, "UPDATE rule_intent SET policy_epoch=?,updated_at=? WHERE owner_kind=? AND owner_id=? AND policy_epoch=?", epoch, at, o.OwnerKind, o.OwnerID, it.I("policy_epoch")); err != nil {
		return err
	}
	if j.PreviousStatus != 1 && !j.FromGost {
		return nil
	}
	var ts []permission.Target
	for _, t := range old {
		if t.Purpose == "held" && t.ClosingOp == j.Op && t.DrainUntil == 0 {
			t.Purpose, t.ClosingOp = "current", ""
		}
		if t.Purpose != "current" {
			continue
		}
		obj := t.Scope.Object
		if j.FromGost && (obj.Generation > j.Previous || obj.Engine != "gost") || !j.FromGost && (obj.Generation != j.Previous || obj.Engine != "nftables" && obj.Role != "probe") {
			return wire.ErrConflict
		}
		t.Scope.PolicyEpoch = epoch
		for i := range t.Required {
			t.Required[i].PolicyEpoch = epoch
		}
		t.OpID, err = control.RegisteredRecovery(ctx, tx, t.Scope, j.Op, true)
		if err != nil {
			return err
		}
		ts = append(ts, t)
	}
	// A reboot or an interrupted reply leaves the same durable sync work.
	// Runner rechecks intent, eligibility, meter continuity and dependencies.
	if len(ts) == 0 && j.PreviousStatus != 1 {
		return nil
	}
	if err = permission.Publish(ctx, tx, ts, "reaffirm", at); err != nil {
		return err
	}
	if j.PreviousStatus != 1 {
		return nil
	}
	return store.RequireOne(ctx, tx, "UPDATE engine_operation SET phase='BLOCKED',failure_category=IF(failure_category='TRIAL_EXPIRED','REAUTHORIZE_TRIAL','REAUTHORIZE'),updated_at=? WHERE op_id=? AND phase='FAILED'", at, j.Op)
}
