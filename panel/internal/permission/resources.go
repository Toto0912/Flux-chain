package permission

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"slices"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"github.com/Toto0912/Flux-chain/shared/decision"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// Target references the published configuration; it carries no compiled route.
// An upstream points only at its own necessary successors.
type Target struct {
	// A dormant split relay may share its fixed physical successor with the
	// new active path. Its own approval stays unchanged. Validate the *exact*
	// successor receipt for that dependency; promotion always requires a
	// freshly prepared, common path revision.
	Standby         bool                  `json:"standby,omitempty"`
	Origin          *wire.MeterOrigin     `json:"origin,omitempty"`
	ClosingOp       string                `json:"closingOp,omitempty"`
	Scope           wire.Scope            `json:"scope"`
	UserID          int64                 `json:"userId"`
	GrantID         int64                 `json:"grantId"`
	TunnelID        int64                 `json:"tunnelId"`
	Purpose         string                `json:"purpose"`
	Mode            string                `json:"mode"`
	ModeEpoch       int64                 `json:"modeEpoch"`
	Required        []wire.Scope          `json:"required"`
	Meters          []wire.Meter          `json:"meters"`
	Price           wire.Price            `json:"price"`
	LimitName       string                `json:"limitName,omitempty"`
	PendingLimit    *wire.ResourceCommand `json:"pendingLimit,omitempty"`
	LimiterRev      int64                 `json:"limiterRev,omitempty"`
	OpID            string                `json:"opId"`
	ActivationUntil int64                 `json:"activationUntil,omitempty"`
	DrainUntil      int64                 `json:"drainUntil,omitempty"`
}

func Key(s wire.Scope) string { return wire.Fingerprint("authority-key", s.Key()) }
func (t Target) Valid() bool {
	if !t.Scope.Valid() || t.UserID <= 0 || t.ModeEpoch < 1 || t.OpID == "" {
		return false
	}
	if t.Mode != wire.Online && t.Mode != wire.Candidate && t.Mode != wire.Autonomous {
		return false
	}
	if t.Purpose == "candidate" {
		if t.Mode != wire.Candidate || t.ActivationUntil <= 0 {
			return false
		}
	} else if t.Mode == wire.Candidate || t.Purpose != "current" && t.Purpose != "drain" && t.Purpose != "held" {
		return false
	}
	if t.Purpose == "drain" && t.DrainUntil <= 0 {
		return false
	}
	if t.Standby && (t.Scope.Owner.OwnerKind != "chain" || len(t.Meters) != 0 || t.Scope.Object.Role != "relay" && t.Scope.Object.Role != "exit") {
		return false
	}
	for _, v := range t.Required {
		if !v.Valid() || v.Owner != t.Scope.Owner || v.Key() == t.Scope.Key() || v.PolicyEpoch != t.Scope.PolicyEpoch || (!t.Standby && (v.PathRev != t.Scope.PathRev || v.MemberDigest != t.Scope.MemberDigest)) || t.Standby && (v.Object.Engine != t.Scope.Object.Engine || v.Object.Role != "relay" && v.Object.Role != "exit") {
			return false
		}
	}
	return true
}
func jsonText(value any) string {
	b, e := json.Marshal(value)
	if e != nil {
		panic(e)
	}
	return string(b)
}
func Decode(r Row) (Target, error) {
	var t Target
	if json.Unmarshal([]byte(r.S("goal")), &t) != nil || !t.Valid() || Key(t.Scope) != r.S("scope_key") || t.Scope.Object.Site.InstanceID != r.S("instance_id") {
		return t, wire.ErrConflict
	}
	return t, nil
}

// Publish runs in the same transaction as the rule or new path. Preexisting
// results remain proof of a possible live permit until superseded or blocked.
func Publish(ctx context.Context, tx *sql.Tx, targets []Target, reason string, at int64) error {
	if len(targets) == 0 {
		return wire.ErrInvalid
	}
	owner := targets[0].Scope.Owner
	if e := Editable(ctx, tx, owner); e != nil {
		return e
	}
	return publishLocked(ctx, tx, targets, reason, at)
}

// publishLocked is reached after the owner guard or an exact match of
// the reviewed maintenance ID and mode epoch under the same row lock.
func publishLocked(ctx context.Context, tx *sql.Tx, targets []Target, reason string, at int64) error {
	if len(targets) == 0 {
		return wire.ErrInvalid
	}
	owner := targets[0].Scope.Owner
	for _, t := range targets {
		if !t.Valid() || t.Scope.Owner != owner {
			return wire.ErrInvalid
		}
	}
	if reason == "activation" {
		if err := fenceRetired(ctx, tx, targets, at); err != nil {
			return err
		}
	}
	for _, t := range targets {
		s, obj := t.Scope, t.Scope.Object
		key := Key(s)
		old, e := store.One(ctx, tx, "SELECT * FROM resource_authority WHERE scope_key=? FOR UPDATE", key)
		if e != nil && !errors.Is(e, sql.ErrNoRows) {
			return e
		}
		if old != nil && (old.I("policy_epoch") > s.PolicyEpoch || old.I("mode_epoch") > t.ModeEpoch || old.I("user_id") != t.UserID || old.I("grant_id") != t.GrantID) {
			return wire.ErrConflict
		}
		_, e = tx.ExecContext(ctx, `INSERT INTO resource_authority(scope_key,node_id,instance_id,owner_kind,owner_id,user_id,grant_id,resource_id,generation,policy_epoch,path_rev,member_digest,purpose,mode_epoch,authority_rev,goal,planned_until)
 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,0,?,0)
 ON DUPLICATE KEY UPDATE verified_at=IF(path_rev<>VALUES(path_rev) OR member_digest<>VALUES(member_digest),NULL,verified_at),
 policy_epoch=VALUES(policy_epoch),path_rev=VALUES(path_rev),member_digest=VALUES(member_digest),purpose=VALUES(purpose),mode_epoch=VALUES(mode_epoch),goal=VALUES(goal)`, key, obj.Site.NodeID, obj.Site.InstanceID, owner.OwnerKind, owner.OwnerID, t.UserID, t.GrantID, obj.ResourceID, obj.Generation, s.PolicyEpoch, s.PathRev, s.MemberDigest, t.Purpose, t.ModeEpoch, jsonText(t))
		if e != nil {
			return e
		}
	}
	if e := billing.QueueOwner(ctx, tx, owner.OwnerKind, owner.OwnerID, reason, false, at); e != nil {
		return e
	}
	for _, t := range targets {
		if _, e := tx.ExecContext(ctx, `UPDATE node_authority_sync SET mode=?,mode_epoch=?,approved_after=deny_rev WHERE node_id=? AND scope_kind=? AND scope_id=? AND mode_epoch<=?`, t.Mode, t.ModeEpoch, t.Scope.Object.Site.NodeID, owner.OwnerKind, owner.OwnerID, t.ModeEpoch); e != nil {
			return e
		}
	}
	return nil
}

// A node may already have compacted the last retired generation while
// this transaction still sees its scheduler. Register a fresh negative
// decision for the prepared members of that site only. QueueOwner reserves
// the following revision for activation. The runner must obtain the exact
// stop receipts first, then recheck intent, account, mode and dependencies.
func fenceRetired(ctx context.Context, tx *sql.Tx, targets []Target, at int64) error {
	o := targets[0].Scope.Owner
	rows, err := store.Rows(ctx, tx, `SELECT node_id,sync_rev,mode_epoch FROM node_authority_sync
 WHERE scope_kind=? AND scope_id=? AND state='blocked' AND reason='retired'
 AND deny_rev>0 AND pending IS NULL ORDER BY node_id FOR UPDATE`, o.OwnerKind, o.OwnerID)
	if err != nil {
		return err
	}
	var members []control.Member
	for _, row := range rows {
		node, rev := row.I("node_id"), row.I("sync_rev")+1
		start := len(members)
		for _, t := range targets {
			s := t.Scope
			if s.Object.Site.NodeID != node {
				continue
			}
			if t.Mode != wire.Candidate || t.ModeEpoch < row.I("mode_epoch") {
				return wire.ErrRestricted
			}
			members = append(members, control.StopMembers(s, rev)...)
		}
		if start == len(members) {
			continue
		}
		if err = store.RequireOne(ctx, tx, `UPDATE node_authority_sync SET deny_rev=?,sync_rev=?
 WHERE node_id=? AND scope_kind=? AND scope_id=? AND NOT EXISTS
 (SELECT 1 FROM resource_authority WHERE node_id=? AND owner_kind=? AND owner_id=? AND purpose<>'retired')`,
			rev, rev, node, o.OwnerKind, o.OwnerID, node, o.OwnerKind, o.OwnerID); err != nil {
			return err
		}
	}
	if len(members) != 0 {
		_, err = control.BeginIntent(ctx, tx, control.Plan{ID: wire.ID(), Purpose: "restrict", Owner: o,
			Digest: wire.Fingerprint("reactivation-stop", members), Members: members}, at)
	}
	return err
}

// Retirement requires physical closure evidence for this exact instance. The
// original facts remain pinned until closure and completion of removal.
func Retire(ctx context.Context, tx *sql.Tx, s wire.Scope, at int64) error {

	if e := store.RequireOne(ctx, tx, `UPDATE resource_authority SET purpose='retired',blocked_at=?,planned_until=0,applied_until=0 WHERE scope_key=? AND instance_id=? AND generation=? AND policy_epoch<=?`, at, Key(s), s.Object.Site.InstanceID, s.Object.Generation, s.PolicyEpoch); e != nil {
		return e
	}
	// A higher-priority stop can complete while a handoff response is
	// missing. Its exact generation is closed, so do not retry the old
	// transfer. Leave metering, pricing and other generations untouched.
	_, e := tx.ExecContext(ctx, "UPDATE resource_step SET state='superseded',updated_at=? WHERE scope_key=? AND state='planned' AND action IN ('prepare','hold','drain','release','candidate','autonomous','online','restrict','retire')", at, Key(s))
	if e != nil {
		return e
	}
	// A destroyed host cannot acknowledge another sync. Close its empty
	// task without inventing an applied revision or dropping the deny floor.
	_, e = tx.ExecContext(ctx, `UPDATE node_authority_sync SET state='blocked',pending=NULL,reason='retired',due_at=NULL,next_refresh_at=NULL,updated_at=?
 WHERE node_id=? AND scope_kind=? AND scope_id=? AND NOT EXISTS
 (SELECT 1 FROM resource_authority WHERE node_id=? AND owner_kind=? AND owner_id=? AND purpose<>'retired')`,
		at, s.Object.Site.NodeID, s.Owner.OwnerKind, s.Owner.OwnerID, s.Object.Site.NodeID, s.Owner.OwnerKind, s.Owner.OwnerID)
	if e != nil {
		return e
	}
	return control.OwnerChanged(ctx, tx, s.Owner.OwnerKind, s.Owner.OwnerID)
}
func lookupReceipts(rows []Row) map[string]wire.Applied {
	receipts := make(map[string]wire.Applied)
	for _, r := range rows {
		var x wire.Applied
		if r.S("purpose") == "retired" || r.I("verified_at") == 0 || r.I("blocked_at") > 0 || r.I("applied_rev") == 0 || json.Unmarshal([]byte(r.S("receipt")), &x) != nil || x.Result != "APPLIED" || x.AppliedUntil < r.I("applied_until") || r.I("applied_until") <= 0 || x.AppliedRev != r.I("applied_rev") {
			continue
		}
		t, e := Decode(r)
		if e != nil || x.Scope != t.Scope || x.Step.Action != t.Mode {
			continue
		}
		x.AppliedUntil = r.I("applied_until")
		receipts[x.Scope.Key()] = x
	}
	return receipts
}
func issue(t Target, w wire.Wallet, limits Limits, base, down, limit, rev, deny, approved, at int64) (wire.Authority, int64, error) {
	p := wire.Permit{BaseAt: base, PolicyRev: limits.Revision, IssuedAt: at, ValidUntil: wire.Earliest(at+limits.Duration, limit), Mode: t.Mode, ModeEpoch: t.ModeEpoch, AuthorityRev: rev, UserID: t.UserID, GrantID: t.GrantID, Committed: t.Mode != wire.Candidate, SnapshotID: w.SnapshotID, Downstream: len(t.Required) > 0, DownstreamUntil: down, DrainUntil: t.DrainUntil, DeniedThrough: deny, ReapproveAfter: approved}
	// A pending earlier calendar date may not yet be in the wallet.
	// Mark it so the node can also finish the physical read before it.
	if limit > 0 && p.ValidUntil == limit {
		p.PlannedResetAt = limit
	}
	switch t.Mode {
	case wire.Candidate:
		p.ActivationUntil = t.ActivationUntil
	case wire.Online:
		p.ActivationUntil = at + 90000
		if t.Scope.Owner.OwnerKind == "chain" {
			p.ActivationUntil = at + 120000
		}
	}
	end, e := p.Deadline(t.Scope, w)
	a := wire.Authority{Scope: t.Scope, Permit: p, Meters: t.Meters, Price: t.Price, LimiterRev: t.LimiterRev}
	if e != nil {
		return a, 0, e
	}
	intent := wire.IntentID(t.OpID, t.Scope)
	a.Step = wire.NewStep(t.OpID, intent, fmt.Sprintf("%s-%d", p.Mode, rev), p.Mode, t.Scope, rev, a.Payload())
	return a, end, a.Validate(w)
}
func Refreshed(l Limits, t Target, at, until int64) int64 {
	if t.Mode == wire.Candidate {
		return 0
	}
	delay := min(int64(1800000), l.Duration/2)
	if t.Mode == wire.Online {
		delay = 30000
	}
	// Deterministically stagger renewal across nodes. A boundary earlier than
	// the next refresh is woken by its own event instead of a tight RPC loop.
	due := at + delay - (t.Scope.Object.Site.NodeID%61)*delay/1200
	if due >= until {
		return until
	}
	return due
}
func deadline(t Target, proofs map[string]wire.Applied, now int64) (int64, error) {
	end, missing := decision.Downstream(t.Required, proofs, t.Mode, now)
	if len(missing) > 0 {
		return 0, wire.ErrReconcile
	}
	return end, nil
}

// Wake only direct, published dependants. Chained proof deadlines carry
// transitively, so a missing exit does not hold unrelated owners.
func affected(rows []Row, s wire.Scope, proofs map[string]wire.Applied) []int64 {
	var ids []int64
	for _, r := range rows {
		if r.S("purpose") == "retired" {
			continue
		}
		if t, e := Decode(r); e == nil && slices.Contains(t.Required, s) && !slices.Contains(ids, r.I("node_id")) {
			// A candidate cannot be extended, and an already confirmed
			// parent at the same cutoff doesn't need another command.
			if prev, ok := proofs[t.Scope.Key()]; ok {
				child, valid := proofs[s.Key()]
				if valid && prev.AppliedUntil >= child.AppliedUntil {
					continue
				}
			}
			ids = append(ids, r.I("node_id"))
		}
	}
	return ids
}

// Hold an exact group while its old connections are stopped or transferred.
// Keep the previous receipt and the negative watermark for reconciliation.
func Hold(ctx context.Context, tx *sql.Tx, group []Target, op string, at int64) error {
	if len(group) == 0 {
		return nil
	}
	for _, t := range group {
		if !t.Valid() || t.Purpose != "current" || op == "" {
			return wire.ErrInvalid
		}
		t.Purpose = "held"
		t.ClosingOp = op
		if e := store.RequireOne(ctx, tx, "UPDATE resource_authority SET purpose='held',goal=? WHERE scope_key=? AND purpose='current' AND policy_epoch=? AND instance_id=?", jsonText(t), Key(t.Scope), t.Scope.PolicyEpoch, t.Scope.Object.Site.InstanceID); e != nil {
			return e
		}
	}
	o := group[0].Scope.Owner
	return billing.QueueOwner(ctx, tx, o.OwnerKind, o.OwnerID, "handoff", false, at)
}
func MarkDraining(ctx context.Context, tx *sql.Tx, group []Target, op string, until int64) error {
	for _, t := range group {
		t.Purpose = "drain"
		t.DrainUntil = until
		t.ClosingOp = op
		if !t.Valid() {
			return wire.ErrInvalid
		}
		if e := store.RequireOne(ctx, tx, "UPDATE resource_authority SET purpose='drain',goal=?,planned_until=LEAST(planned_until,?),applied_until=LEAST(applied_until,?) WHERE scope_key=? AND purpose='held' AND policy_epoch=?", jsonText(t), until, until, Key(t.Scope), t.Scope.PolicyEpoch); e != nil {
			return e
		}
	}
	return control.ChangedSites(ctx, tx, sites(group))
}

func sites(ts []Target) []wire.Site {
	result := make([]wire.Site, 0, len(ts))
	for _, x := range ts {
		result = append(result, x.Scope.Object.Site)
	}
	return result
}
