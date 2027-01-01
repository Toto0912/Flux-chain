package httpapi

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func chainOwner(id int64) wire.Owner { return wire.Owner{OwnerKind: "chain", OwnerID: id} }

func (p *publication) reuse(old []permission.Target, epoch, rev int64) bool {
	if len(old) != len(p.Members) || len(old) == 0 {
		return false
	}
	next := make([]member, len(p.Members))
	for i, m := range p.Members {
		s := m.Target.Scope
		j := slices.IndexFunc(old, func(t permission.Target) bool {
			return t.Purpose == "current" && t.Scope.ConfigDigest == s.ConfigDigest && t.Scope.Object.Site == s.Object.Site && t.Scope.Object.Role == s.Object.Role && t.UserID == m.Target.UserID && t.GrantID == m.Target.GrantID && t.TunnelID == m.Target.TunnelID
		})
		if j < 0 {
			return false
		}
		v := old[j]
		v.OpID = p.Op
		if v.Scope.Owner.OwnerKind == "chain" {
			v.OpID = wire.Fingerprint("resume", []any{p.Op, v.Scope.MemberDigest, v.Scope.PathRev})
		}
		v.Scope.PolicyEpoch = epoch
		v.Required = slices.Clone(v.Required)
		for k := range v.Required {
			v.Required[k].PolicyEpoch = epoch
		}
		next[i] = member{v, m.Config}
	}
	p.Members = next
	p.Revision = rev
	p.Reuse = true
	return true
}
func (a *App) planChain(ctx context.Context, tx *sql.Tx, l route.Layout, mode string) (*publication, error) {
	o := chainOwner(l.ID)
	it, e := permission.ReadIntent(ctx, tx, o)
	if e != nil {
		return nil, e
	}
	if it.S("scope_ref") != "" {
		return nil, wire.ErrRestricted
	}
	r := l.Rule
	p := &publication{Op: wire.ID(), Before: r.I("policy_epoch"), Revision: max(r.I("desired_rev"), r.I("confirmed_rev")) + 1}
	epoch := max(p.Before, it.I("policy_epoch"))
	if it.S("intent") != permission.Enabled || epoch == 0 {
		epoch++
	}
	prev, e := permission.Targets(ctx, tx, o)
	if e != nil {
		return nil, e
	}
	for _, v := range prev {
		if v.Purpose == "current" {
			p.Previous = append(p.Previous, v)
		}
	}
	if mode == "edit" && r.I("status") == 0 {
		p.Transition = "editPaused"
		return p, nil
	}
	if e = a.chainMembers(l, p, epoch); e != nil {
		return nil, e
	}
	if mode == "resume" {
		p.reuse(p.Previous, epoch, r.I("confirmed_rev"))
	}
	return p, nil
}
func saveChainPlan(ctx context.Context, tx *sql.Tx, id int64, mode string, old Row, p *publication) error {
	prev := Row{}
	if old != nil {
		prev = old.View()
	}
	if e := p.declare(ctx, tx, mode, chainOwner(id)); e != nil {
		return e
	}
	prev["publicationV2"] = p
	return store.RequireOne(ctx, tx, "UPDATE chain_cleanup SET previous_config=? WHERE chain_id=? AND kind=?", route.Encode(prev), id, mode)
}
func loadChainPlan(j Row) (*publication, error) {
	if j.S("previous_config") == "" {
		return nil, nil
	}
	var saved struct {
		Plan *publication `json:"publicationV2"`
	}
	if err := wire.Decode([]byte(j.S("previous_config")), &saved); err != nil {
		return nil, err
	}
	return saved.Plan, nil
}
func (a *App) publishChain(ctx context.Context, id int64, mode string, p *publication) error {
	if p.Switch != "" && p.Transition == "editPaused" {
		if e := a.closePaused(ctx, p); e != nil {
			return e
		}
		return a.commitChainSwitch(ctx, id, p, false)
	}
	if p.Transition == "editPaused" && mode == "edit" {
		// Editing a stopped layout is never an implicit activation. Retire
		// only the already stopped members and keep the original intent.
		if len(p.Previous) > 0 {
			for _, t := range p.Previous {
				if t.Scope.Owner != chainOwner(id) {
					return wire.ErrConflict
				}
			}
			if e := a.permissions.Await(ctx, p.Previous, true); e != nil {
				return e
			}
			if e := a.closePrevious(ctx, p); e != nil {
				return e
			}
		}
		return a.DB.Tx(ctx, func(tx *sql.Tx) error {
			if e := store.RequireOne(ctx, tx, "UPDATE forward_chain SET desired_rev=? WHERE id=? AND status=0 AND policy_epoch=?", p.Revision, id, p.Before); e != nil {
				return e
			}
			return finishJournal(ctx, tx, id, mode, false)
		})
	}
	if len(p.Members) == 0 || p.Members[0].Target.Scope.Owner != chainOwner(id) {
		return wire.ErrInvalid
	}
	if p.ActivationUntil > 0 && millis() >= p.ActivationUntil {
		if p.Switch != "" {
			return a.expireEngine(ctx, p)
		}
		return a.expireChain(ctx, id, mode, p)
	}
	if p.ActivationUntil == 0 {
		if e := p.prepare(ctx, a); e != nil {
			return a.rejectChain(ctx, id, mode, p, e)
		}
		if !p.Reuse {
			if p.Transition == "" && len(p.Previous) > 0 {
				if e := a.DB.Tx(ctx, func(tx *sql.Tx) error {
					j, e := store.One(ctx, tx, "SELECT * FROM chain_cleanup WHERE chain_id=? AND kind=? FOR UPDATE", id, mode)
					if e != nil {
						return e
					}
					held, e := loadChainPlan(j)
					if e != nil || held == nil || held.Op != p.Op || held.Transition != "" || held.ActivationUntil != 0 {
						return store.ErrConflict
					}
					if e = permission.Hold(ctx, tx, p.Previous, p.Op, millis()); e != nil {
						return e
					}
					p.Transition = "held"
					var prev Row
					if e = wire.Decode([]byte(j.S("previous_config")), &prev); e != nil {
						return e
					}
					prev["publicationV2"] = p
					return store.RequireOne(ctx, tx, "UPDATE chain_cleanup SET previous_config=? WHERE chain_id=? AND kind=?", route.Encode(prev), id, mode)
				}); e != nil {
					return e
				}
			}
			if e := a.holdPrevious(ctx, p); e != nil {
				return e
			}
		}
		if err := a.DB.Tx(ctx, func(tx *sql.Tx) error {
			r, e := store.One(ctx, tx, "SELECT * FROM forward_chain WHERE id=? FOR UPDATE", id)
			if e != nil {
				return e
			}
			if r.I("policy_epoch") != p.Before {
				return store.ErrConflict
			}
			j, e := store.One(ctx, tx, "SELECT * FROM chain_cleanup WHERE chain_id=? AND kind=? FOR UPDATE", id, mode)
			if e != nil {
				return e
			}
			held, e := loadChainPlan(j)
			if e != nil || held == nil || held.Op != p.Op || held.ActivationUntil != 0 {
				return store.ErrConflict
			}
			epoch, e := permission.Intent(ctx, tx, chainOwner(id), permission.Enabled, "approve-"+mode, millis())
			if e != nil {
				return e
			}
			if epoch != p.Members[0].Target.Scope.PolicyEpoch {
				return store.ErrConflict
			}
			if e = p.decide(ctx, tx, millis()); e != nil {
				return e
			}
			var prev Row
			if e = wire.Decode([]byte(j.S("previous_config")), &prev); e != nil {
				return e
			}
			prev["publicationV2"] = p
			return store.RequireOne(ctx, tx, "UPDATE chain_cleanup SET previous_config=? WHERE chain_id=? AND kind=?", route.Encode(prev), id, mode)
		}); err != nil {
			return fmt.Errorf("chain approval: %w", err)
		}
	}
	if e := a.permissions.Await(ctx, p.targets(), false); e != nil {
		return e
	}
	if p.Switch != "" {
		return a.commitChainSwitch(ctx, id, p, true)
	}
	if e := a.closePrevious(ctx, p); e != nil {
		return e
	}
	if err := a.DB.Tx(ctx, func(tx *sql.Tx) error {
		if e := p.commit(ctx, tx, millis(), a.publicationMode()); e != nil {
			return e
		}
		if e := store.RequireOne(ctx, tx, "UPDATE forward_chain SET desired_rev=?,confirmed_rev=?,status=1 WHERE id=? AND policy_epoch=?", p.Revision, p.Revision, id, p.Members[0].Target.Scope.PolicyEpoch); e != nil {
			return e
		}
		return finishJournal(ctx, tx, id, mode, false)
	}); err != nil {
		return err
	}
	return a.awaitCommitted(ctx, p)
}
func (a *App) stopChainPlan(ctx context.Context, id int64, mode string, pending *publication) (bool, error) {
	remove := mode == "delete"
	it, e := permission.ReadIntent(ctx, a.DB, chainOwner(id))
	if e != nil {
		return false, e
	}
	done, e := a.stopPublished(ctx, chainOwner(id), remove, fmt.Sprintf("chain-%d-%s-%d", id, mode, it.I("policy_epoch")), pending)
	if e != nil || !done {
		return done, e
	}
	return true, a.DB.Tx(ctx, func(tx *sql.Tx) error {
		if !remove {
			if e := store.RequireOne(ctx, tx, "UPDATE forward_chain SET status=0,updated_time=? WHERE id=? AND policy_epoch=?", millis(), id, it.I("policy_epoch")); e != nil {
				return e
			}
		}
		return finishJournal(ctx, tx, id, mode, remove)
	})
}
func (c *Call) publishChainReply(id int64, mode string, plan *publication) Result {
	ctx, cancel := context.WithTimeout(c.ctx, 24*time.Second)
	defer cancel()
	if e := c.publishChain(ctx, id, mode, plan); e != nil {
		if e == wire.ErrListen {
			return Fail(e.Error())
		}
		return pendingPublication("chain", id, e)
	}
	return chainResult(c, id)
}
