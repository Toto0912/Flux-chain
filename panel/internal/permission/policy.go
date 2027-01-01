// Package permission binds decisions to business rows. Deployment, periodic
// refresh, explicit resume and reconciliation all use the same eligibility.
package permission

import (
	"context"
	"database/sql"
	"errors"
	"strconv"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

type Row = store.Row

const (
	Hours    = "node_offline_authority_hours"
	CapMiB   = "node_offline_unconfirmed_mib"
	Enabled  = "enabled"
	Paused   = "paused"
	Disabled = "disabled"
	Deleted  = "deleted"
)

type Limits struct {
	Revision int64
	Duration int64
	Cap      uint64
}

func Setting(name, value string) (int64, error) {
	maxVal := int64(24)
	if name == CapMiB {
		maxVal = 4096
	} else if name != Hours {
		return 0, wire.ErrInvalid
	}
	n, e := strconv.ParseInt(value, 10, 64)
	if e != nil || n <= 0 || n > maxVal || strconv.FormatInt(n, 10) != value {
		return 0, wire.ErrInvalid
	}
	return n, nil
}

// Read both settings in a single database snapshot. An invalid stored
// setting is a configuration error, never an instruction to remove a cap.
func Protection(ctx context.Context, q store.Queryer) (wire.ProtectionPolicy, error) {
	p := wire.ProtectionPolicy{Revision: 1, Hours: 6, MiB: 128}
	rows, e := store.Rows(ctx, q, "SELECT name,value,time FROM vite_config WHERE name IN (?,?)", Hours, CapMiB)
	if e != nil {
		return p, e
	}
	for _, v := range rows {
		n, err := Setting(v.S("name"), v.S("value"))
		if err != nil {
			return p, err
		}
		if v.S("name") == Hours {
			p.Hours = n
		} else {
			p.MiB = n
		}
		p.Revision = max(p.Revision, v.I("time"))
	}
	return p, nil
}
func ReadLimits(ctx context.Context, q store.Queryer) (Limits, error) {
	p, e := Protection(ctx, q)
	return Limits{Revision: p.Revision, Duration: p.Duration(), Cap: p.Cap()}, e
}

type Facts struct {
	User, Grant, Tunnel Row
	UID                 int64
	Engine              string
	Chain               bool
}

func (f Facts) Allowed(at int64) bool {
	if f.User.I("status") != 1 || f.User.I("id") != f.UID || f.UID <= 0 {
		return false
	}
	if f.Chain {
		return f.User.I("role_id") == 0
	}
	if f.Tunnel.I("status") != 1 {
		return false
	}
	if f.Grant == nil {
		return f.User.I("role_id") == 0
	}
	if f.Engine == "nftables" && f.Grant.I("speed_id") != 0 {
		return false
	}
	return f.Grant.I("user_id") == f.UID && f.Grant.I("tunnel_id") == f.Tunnel.I("id") && billing.Valid(f.User, at) && billing.Valid(f.Grant, at)
}
func Table(kind string) string {
	if kind == "chain" {
		return "forward_chain"
	}
	return "forward"
}
func ReadIntent(ctx context.Context, q store.Queryer, o wire.Owner) (Row, error) {
	return store.One(ctx, q, "SELECT * FROM rule_intent WHERE owner_kind=? AND owner_id=?", o.OwnerKind, o.OwnerID)
}

// Intent is called while the owner row is locked. A repeated click on a
// disabled rule or a pending deletion must not weaken the original reason.
func Intent(ctx context.Context, tx *sql.Tx, o wire.Owner, target, reason string, at int64) (int64, error) {
	if !o.Valid() {
		return 0, wire.ErrInvalid
	}
	current, e := store.One(ctx, tx, "SELECT policy_epoch FROM "+Table(o.OwnerKind)+" WHERE id=? FOR UPDATE", o.OwnerID)
	if e != nil {
		return 0, e
	}
	it, e := store.One(ctx, tx, `SELECT * FROM rule_intent WHERE owner_kind=? AND owner_id=? FOR UPDATE`, o.OwnerKind, o.OwnerID)
	if e != nil && !errors.Is(e, sql.ErrNoRows) {
		return 0, e
	}
	if target == Enabled && it.S("scope_ref") != "" {
		return 0, wire.ErrRestricted
	}
	old := it.S("intent")
	epoch := max(current.I("policy_epoch"), it.I("policy_epoch"))
	if old == target && epoch > 0 && epoch == it.I("policy_epoch") || target == Paused && (old == Disabled || old == Deleted || old == "revoked") {
		return epoch, nil
	}
	if old == Deleted || old == "revoked" && target != Deleted {
		return epoch, wire.ErrRestricted
	}
	switch target {
	case Enabled, Paused, Disabled, Deleted:
	default:
		return 0, wire.ErrInvalid
	}
	epoch++
	if e = store.RequireOne(ctx, tx, "UPDATE "+Table(o.OwnerKind)+" SET policy_epoch=? WHERE id=?", epoch, o.OwnerID); e != nil {
		return 0, e
	}
	_, e = tx.ExecContext(ctx, `INSERT INTO rule_intent(owner_kind,owner_id,intent,reason,policy_epoch,updated_at) VALUES(?,?,?,?,?,?) ON DUPLICATE KEY UPDATE intent=VALUES(intent),reason=VALUES(reason),policy_epoch=VALUES(policy_epoch),updated_at=VALUES(updated_at)`, o.OwnerKind, o.OwnerID, target, reason, epoch, at)
	if e != nil {
		return 0, e
	}
	if e = billing.QueueOwner(ctx, tx, o.OwnerKind, o.OwnerID, reason, target != Enabled, at); e != nil {
		return 0, e
	}
	if target == Enabled {
		_, e = tx.ExecContext(ctx, `UPDATE node_authority_sync SET approved_after=deny_rev WHERE scope_kind=? AND scope_id=?`, o.OwnerKind, o.OwnerID)
	}
	return epoch, e
}
func Check(ctx context.Context, q store.Queryer, t Target, at int64) error {
	s := t.Scope
	it, e := ReadIntent(ctx, q, s.Owner)
	if e != nil {
		return e
	}
	// A drain can only shorten an already running generation. Its stored
	// policy precedes the replacement, but the intent must still match
	// the latest owner and the original account and grant must be valid.
	drain := t.Purpose == "drain" && t.ClosingOp != "" && t.DrainUntil > at && s.PolicyEpoch <= it.I("policy_epoch")
	if it.S("intent") != Enabled || !drain && it.I("policy_epoch") != s.PolicyEpoch || t.Purpose == "drain" && !drain {
		return wire.ErrRestricted
	}
	f := Facts{UID: t.UserID, Engine: s.Object.Engine, Chain: s.Owner.OwnerKind == "chain"}
	f.User, e = store.One(ctx, q, "SELECT * FROM user WHERE id=?", t.UserID)
	if e != nil {
		return e
	}
	if !f.Chain {
		f.Tunnel, e = store.One(ctx, q, "SELECT * FROM tunnel WHERE id=?", t.TunnelID)
		if e != nil {
			return e
		}
		if t.GrantID > 0 {
			f.Grant, e = store.One(ctx, q, "SELECT * FROM user_tunnel WHERE id=?", t.GrantID)
			if e != nil {
				return e
			}
		}
	}
	if !f.Allowed(at) {
		return wire.ErrRestricted
	}
	r, e := store.One(ctx, q, "SELECT * FROM "+Table(s.Owner.OwnerKind)+" WHERE id=?", s.Owner.OwnerID)
	if e != nil {
		return e
	}
	if r.I("policy_epoch") != it.I("policy_epoch") || r.I("user_id") != t.UserID || r.I("status") == 0 || r.I("status") == -2 {
		return wire.ErrRestricted
	}
	probe := f.Chain && s.Object.Role == "probe" && s.Object.Engine == "gost" && len(t.Meters) == 0
	if t.Purpose == "current" && r.I("status") == 1 && (!probe && r.S("effective_engine") != s.Object.Engine || !f.Chain && r.I("tunnel_id") != t.TunnelID) {
		return wire.ErrRestricted
	}
	if bad, e := billing.Unverified(ctx, q, t.UserID, s.Owner); e != nil {
		return e
	} else if bad {
		return wire.ErrReconcile
	}
	return nil
}
