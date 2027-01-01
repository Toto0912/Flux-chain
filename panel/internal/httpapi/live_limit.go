package httpapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"slices"
)

// Called before a running or previously stopped entry is approved. No
// authority can be renewed using an obsolete grant reference.
func (a *App) guardLimiter(ctx context.Context, t *permission.Target) error {
	if t.GrantID == 0 || t.Scope.Object.Role != "entry" || t.Scope.Object.Engine != "gost" || t.Scope.Owner.OwnerKind != "forward" {
		return nil
	}
	row, e := store.One(ctx, a.DB, `SELECT COALESCE(g.speed_id,0) AS speed_id, s.speed FROM user_tunnel g
 LEFT JOIN speed_limit s ON s.id=g.speed_id AND s.tunnel_id=g.tunnel_id WHERE g.id=? AND g.tunnel_id=? AND g.user_id=? AND g.status=1`, t.GrantID, t.TunnelID, t.UserID)
	if e != nil {
		return e
	}
	ref := wire.LimitReference{}
	if id := row.I("speed_id"); id > 0 {
		if row.I("speed") <= 0 {
			return wire.ErrRestricted
		}
		if e = a.pushSpeed(ctx, id, false); e != nil {
			return e
		}
		ref.Name = fmt.Sprint(id)
		ref.Limits = limitConfig(id, row.I("speed")).Limits
	}
	if t.LimitName == ref.Name && t.PendingLimit == nil {
		return nil
	}
	return a.applyLimit(ctx, t, ref)
}
func (a *App) applyLimit(ctx context.Context, t *permission.Target, ref wire.LimitReference) error {
	key := permission.Key(t.Scope)
	if !a.limitUpdates.claim(key) {
		return wire.ErrReconcile
	}
	defer a.limitUpdates.release(key)
	r, e := store.One(ctx, a.DB, "SELECT * FROM resource_authority WHERE scope_key=? AND purpose<>'retired'", key)
	if e != nil {
		return e
	}
	current, e := permission.Decode(r)
	if e != nil {
		return e
	}
	if current.Scope != t.Scope {
		return wire.ErrConflict
	}
	// A new desired value cannot take over a previously issued command.
	last, e := store.Scalar(ctx, a.DB, "SELECT COALESCE(MAX(sync_rev),0) FROM node_authority_sync WHERE node_id=? AND scope_kind='reference' AND scope_id=?", t.Scope.Object.Site.NodeID, t.Scope.Owner.OwnerID)
	if e != nil {
		return e
	}
	// Keep the immutable command on the goal until readback is committed.
	// A later distinct change supersedes it at a higher revision.
	var c wire.ResourceCommand
	expected := r.S("goal")
	if prior := current.PendingLimit; prior != nil {
		if !prior.Valid() || prior.Reference == nil || prior.Step.Action != "limiter" || !prior.Step.Bound() || prior.Scope != t.Scope {
			return wire.ErrReconcile
		}
		if prior.Reference.Name == ref.Name && slices.Equal(prior.Reference.Limits, ref.Limits) {
			c = *prior
		} else {
			last = max(last, prior.Reference.Revision+1)
		}
	}
	if c.Reference == nil {
		ref.Revision = max(current.LimiterRev+1, last)
		c = wire.ResourceCommand{Scope: t.Scope, Reference: &ref}
		c.Sign(wire.Fingerprint("limit", []any{key, t.Scope.PolicyEpoch, ref}), "limiter", "reference")
		if e = a.DB.Tx(ctx, func(tx *sql.Tx) error {
			locked, err := store.One(ctx, tx, "SELECT goal FROM resource_authority WHERE scope_key=? AND purpose<>'retired' FOR UPDATE", key)
			if err != nil {
				return err
			}
			if locked.S("goal") != expected {
				return wire.ErrConflict
			}
			p := control.Plan{ID: c.Step.OpID, Owner: c.Scope.Owner, Purpose: "limiter", Digest: wire.Fingerprint("limit-reference", c.Payload()), Members: []control.Member{control.Allow(c.Scope, c.Step.OpID, "limiter")}}
			root, err := control.BeginIntent(ctx, tx, p, millis())
			if err != nil {
				return err
			}
			c.Step = c.Step.Bind(root, c.Scope, c.Payload())
			current.PendingLimit = &c
			data, err := json.Marshal(current)
			if err != nil {
				return err
			}
			expected = string(data)
			return store.RequireOne(ctx, tx, "UPDATE resource_authority SET goal=? WHERE scope_key=?", expected, key)
		}); e != nil {
			return e
		}
	}
	ref = *c.Reference
	resp, e := a.permissions.Operation(ctx, c)
	if e != nil {
		return e
	}
	if resp.Details == nil || resp.Details.Reference == nil {
		return wire.ErrReconcile
	}
	proof := resp.Details.Reference
	if ref.Revision != proof.Revision || ref.Name != proof.Name || !slices.Equal(ref.Limits, proof.Limits) {
		return wire.ErrConflict
	}
	current.PendingLimit = nil
	current.LimitName = ref.Name
	current.LimiterRev = ref.Revision
	b, e := json.Marshal(current)
	if e != nil {
		return e
	}
	if e = store.RequireOne(ctx, a.DB, "UPDATE resource_authority SET goal=? WHERE scope_key=? AND goal=? AND purpose<>'retired'", string(b), key, expected); e != nil {
		return e
	}
	*t = current
	return nil
}
func (a *App) setReference(ctx context.Context, s forwardSpec) error {
	o := wire.Owner{OwnerKind: "forward", OwnerID: s.Rule.I("id")}
	ts, e := permission.Targets(ctx, a.DB, o)
	if e != nil {
		return e
	}
	for _, t := range ts {
		if t.Purpose != "current" || t.Scope.Object.Role != "entry" || t.TunnelID != s.Tunnel.I("id") || t.GrantID != s.Grant.I("id") {
			continue
		}
		if e = permission.Check(ctx, a.DB, t, millis()); e != nil {
			return e
		}
		ref := wire.LimitReference{}
		if id := s.Grant.I("speed_id"); id > 0 {
			v, err := a.speed(ctx, id, t.TunnelID)
			if err != nil {
				return err
			}
			ref.Name = fmt.Sprint(id)
			ref.Limits = limitConfig(id, v.I("speed")).Limits
		}
		return a.applyLimit(ctx, &t, ref)
	}
	return wire.ErrReconcile
}
