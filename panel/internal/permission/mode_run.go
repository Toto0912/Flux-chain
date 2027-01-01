package permission

import (
	"context"
	"database/sql"
	"errors"
	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"time"
)

func (m Maintenance) nodeCommand(rule ModeRule, n ModeNode, action string) wire.ResourceCommand {
	c := wire.ResourceCommand{Scope: n.Scopes[0], Mode: &wire.ModeChange{Group: m.Plan.Stamp, To: m.Plan.To, Epoch: rule.Epoch, Fence: n.Fence, Members: n.Scopes}}
	// A different anchor may be needed at the exit, with a different
	// path revision during a drain. Its own intent remains immutable.
	c.Sign(wire.Fingerprint("mode-owner", []any{m.ID, rule.Owner, n.Site}), action, action)
	return c
}

func (m Maintenance) Stopped(ctx context.Context, q store.Queryer) error {
	for _, rule := range m.Plan.Rules {
		for _, n := range rule.Nodes {
			for _, s := range n.Scopes {
				row, e := store.One(ctx, q, "SELECT applied_rev,blocked_at,planned_until,purpose,stop_decision,stop_proof FROM resource_authority WHERE scope_key=? AND instance_id=? AND generation=?", Key(s), n.Site.InstanceID, s.Object.Generation)
				if e != nil {
					return e
				}
				if row.S("purpose") == "retired" {
					continue
				}
				if !stopped(row, s, n.Fence) {
					return wire.ErrReconcile
				}
			}
		}
	}
	return nil
}

// advanceMode never holds a database lock while waiting for the node.
// After a restart Operation reuses the same digest, step and node receipt.
func (r *Runner) advanceMode(ctx context.Context, m Maintenance) error {
	var next, action string
	switch m.Phase {
	case Freezing:
		if e := m.Stopped(ctx, r.DB); e != nil {
			return e
		}
		next = Preparing
	case Preparing:
		action, next = wire.PrepareMode, Committing
	case Committing:
		action, next = wire.CommitMode, Checking
		if m.Plan.To == wire.Online {
			next = Frozen
		}
	case Releasing:
		action, next = wire.ReleaseMode, Checking
	case Checking:
		for _, rule := range m.Plan.Rules {
			o := rule.Owner
			it, e := ReadIntent(ctx, r.DB, o)
			if e != nil {
				return e
			}
			ts, e := Targets(ctx, r.DB, o)
			if e != nil {
				return e
			}
			var required []Target
			deny := it.S("intent") != Enabled
			for _, t := range ts {
				if t.Purpose == "current" {
					if t.Mode != m.Plan.To || t.ModeEpoch != rule.Epoch {
						return wire.ErrReconcile
					}
					if e := Check(ctx, r.DB, t, r.now()); e != nil {
						if !restriction(e) {
							return e
						}
						deny = true
					}
					required = append(required, t)
				}
			}
			if len(required) == 0 && it.S("intent") == Deleted {
				continue
			}
			yes, e := Confirmed(ctx, r.DB, required, r.now(), deny)
			if e != nil {
				return e
			}
			if !yes {
				return wire.ErrReconcile
			}
		}
		next = Completed
	default:
		return nil
	}
	if action != "" {
		var pending []error
		for _, rule := range m.Plan.Rules {
			for _, n := range rule.Nodes {
				if e := ctx.Err(); e != nil {
					return e
				}
				c := m.nodeCommand(rule, n, action)
				if _, e := r.Execute(ctx, &c); e != nil {
					pending = append(pending, e)
				}
			}
		}
		if len(pending) > 0 {
			return errors.Join(pending...)
		}
	}
	return r.DB.Tx(ctx, func(tx *sql.Tx) error {
		current, e := loadMode(ctx, tx, m.ID, true)
		if e != nil {
			return e
		}
		if current.Phase != m.Phase {
			return store.ErrConflict
		}
		at := r.now()
		if next == Committing && m.Plan.To == wire.Autonomous {
			// This transaction is the end of old online issuance. Nothing
			// can acquire additional time while the commit is unresolved.
			for _, v := range m.Plan.Rules {
				if e = billing.QueueOwner(ctx, tx, v.Owner.OwnerKind, v.Owner.OwnerID, "maintenance", false, at); e != nil {
					return e
				}
			}
		}
		if next == Checking {
			if m.Plan.To == wire.Online {
				if e = m.Stopped(ctx, tx); e != nil {
					return e
				}
			}
			for _, rule := range m.Plan.Rules {
				if e = m.resume(ctx, tx, rule, at); e != nil {
					return e
				}
			}
		}
		// Keep the reviewed membership stable until *all* new-mode
		// permissions (or durable stops) have been verified.
		if next == Completed {
			for _, rule := range m.Plan.Rules {
				if e = store.RequireOne(ctx, tx, "UPDATE rule_intent SET scope_ref=NULL,updated_at=? WHERE owner_kind=? AND owner_id=? AND scope_ref=? AND mode_epoch=?", at, rule.Owner.OwnerKind, rule.Owner.OwnerID, m.ID, rule.Epoch); e != nil {
					return e
				}
			}
		}
		return m.advance(ctx, tx, next, at)
	})
}
func restriction(e error) bool {
	return errors.Is(e, wire.ErrRestricted) || errors.Is(e, wire.ErrReconcile) || errors.Is(e, sql.ErrNoRows)
}

func (m Maintenance) resume(ctx context.Context, tx *sql.Tx, rule ModeRule, at int64) error {
	o := rule.Owner
	if e := store.RequireOne(ctx, tx, "UPDATE rule_intent SET mode_epoch=?,run_mode=?,updated_at=? WHERE owner_kind=? AND owner_id=? AND scope_ref=? AND mode_epoch=?", rule.Epoch, m.Plan.To, at, o.OwnerKind, o.OwnerID, m.ID, rule.Epoch-1); e != nil {
		return e
	}
	it, e := ReadIntent(ctx, tx, o)
	if e != nil {
		return e
	}
	ts, e := Targets(ctx, tx, o)
	if e != nil {
		return e
	}
	var publish []Target
	deny := it.S("intent") != Enabled
	for _, t := range ts {
		if t.Purpose != "current" {
			continue
		}
		if t.ModeEpoch != rule.Epoch-1 {
			return wire.ErrConflict
		}
		t.ModeEpoch, t.Mode = rule.Epoch, m.Plan.To
		if e = Check(ctx, tx, t, at); e != nil {
			if !restriction(e) {
				return e
			}
			deny = true
		}
		publish = append(publish, t)
	}
	if len(publish) == 0 && it.S("intent") == Deleted {
		return nil
	}
	if !deny {
		return publishLocked(ctx, tx, publish, "mode", at)
	}
	// Never approve a denial just because an operator released a separate
	// maintenance freeze. Update the mode without scheduling an allowance.
	for _, t := range publish {
		if e = store.RequireOne(ctx, tx, "UPDATE resource_authority SET mode_epoch=?,goal=? WHERE scope_key=? AND purpose='current' AND mode_epoch=?", rule.Epoch, jsonText(t), Key(t.Scope), rule.Epoch-1); e != nil {
			return e
		}
	}
	if _, e = tx.ExecContext(ctx, "UPDATE node_authority_sync SET mode_epoch=?,mode=? WHERE scope_kind=? AND scope_id=? AND mode_epoch<?", rule.Epoch, m.Plan.To, o.OwnerKind, o.OwnerID, rule.Epoch); e != nil {
		return e
	}
	return billing.QueueOwner(ctx, tx, o.OwnerKind, o.OwnerID, "mode_restricted", true, at)
}

func (r *Runner) RunModes(ctx context.Context) error {
	rows, e := store.Rows(ctx, r.DB, "SELECT request_id FROM operation_request WHERE kind='mode' AND stage IN ('freezing','preparing','committing','releasing','checking','retiring','restoring') ORDER BY updated_at")
	if e != nil {
		return e
	}
	for _, row := range rows {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		m, err := loadMode(ctx, r.DB, row.S("request_id"), false)
		if err != nil {
			return err
		}
		work, cancel := context.WithTimeout(ctx, 10*time.Second)
		if m.Plan.Replacement != nil {
			if r.Replace != nil {
				err = r.Replace(work, m)
			} else {
				err = wire.ErrReconcile
			}
		} else {
			err = r.advanceMode(work, m)
		}
		cancel()
		if err != nil && !errors.Is(err, wire.ErrReconcile) {
			r.report(err)
		}
	}
	return nil
}
