package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"sort"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/cutover"
	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

// Do not renew legacy resources while the new panel is verifying ownership.
// During P9 a fully published v2 generation can run under the traffic barrier.
func (a *App) transferScope(node int64, instance string) func(engine.Grant) bool {
	if a.Control.Phase() == cutover.Active {
		return nil
	}
	r := a.Control.Snapshot()
	pin := r.Nodes[node]
	return func(x engine.Grant) bool {
		g, ok := r.Groups[groupKey(x.Owner.Kind, x.Owner.ID)]
		return ok && !r.Suspended(groupKey(x.Owner.Kind, x.Owner.ID)) && r.Phase == cutover.Taking && pin.Admitted && pin.Instance != "" && pin.Instance == instance && x.Instance == instance && x.Generation > g.Revision &&
			(g.Step == "publishing" || g.Step == "verified")
	}
}
func (a *App) pinTransfer(id int64, inst string) bool {
	if a.Control.Phase() == cutover.Active {
		return true
	}
	pin, ok := a.Control.Pin(id)
	return ok && pin.Admitted && inst != "" && inst == pin.Instance
}
func (a *App) transferSessions(g cutover.Group) (string, map[int64]*chainCheck, string) {
	sessions := map[int64]string{}
	proof := map[int64]*chainCheck{}
	for _, id := range g.Nodes {
		n, ok := a.Control.Pin(id)
		i, online := a.info(id)
		if !ok || !n.Admitted || !online || !i.Active {
			return "", nil, "DEPENDENCY_MISSING"
		}
		if g.Engine == "nftables" {
			p, e := a.peer(id)
			if e != nil || n.Instance == "" || n.Instance != p.InstanceID {
				return "", nil, "IDENTITY_OR_CAPABILITY"
			}
		}
		v, has := a.routes.inventories.Load(id)
		if !has || v.(*chainCheck).sid != i.ID {
			return "", nil, "INVENTORY_PENDING"
		}
		sessions[id] = i.ID
		proof[id] = v.(*chainCheck)
	}
	return cutover.Fingerprint(sessions), proof, ""
}
func (a *App) runTakeover(ctx context.Context) error {
	if a.Control.Phase() != cutover.Taking {
		return nil
	}
	a.transferMu.Lock()
	defer a.transferMu.Unlock()
	if a.Control.Phase() != cutover.Taking {
		return nil
	}
	if e := a.CheckLock(ctx); e != nil {
		return e
	}
	if e := a.observeDecision(ctx); e != nil {
		return e
	}
	observed := a.Control.Snapshot()
	groups := observed.Groups
	keys := make([]string, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	rows := make([]Row, 0, len(keys))
	for _, k := range keys {
		rows = append(rows, Row{"group": k})
	}
	dispatch(ctx, rows, 4, func(ctx context.Context, r Row) {
		key := r.S("group")
		g := groups[key]
		defer func() {
			if recover() != nil {
				_ = a.setTransfer(ctx, g, g.Step, "UNCONFIRMED", g.Sessions)
			}
		}()
		if observed.Suspended(key) {
			_ = a.setTransfer(ctx, g, g.Step, "REAPPROVAL_REQUIRED", g.Sessions)
			return
		}
		sid, proof, issue := a.transferSessions(g)
		if issue != "" {
			_ = a.setTransfer(ctx, g, g.Step, issue, g.Sessions)
			return
		}
		if g.Enabled {
			config, e := a.currentConfiguration(ctx, g)
			if e != nil || config != g.Configuration {
				_ = a.setTransfer(ctx, g, g.Step, "REVIEW_CONFIGURATION", sid)
				return
			}
		}
		if g.Step == "verified" && sid == g.Sessions && g.Issue == "" && a.stillVerified(ctx, g, proof) {
			return
		}
		work, cancel := context.WithTimeout(ctx, 60*time.Second)
		defer cancel()
		step, issue := a.advanceTransfer(work, g, proof)
		if step == "verified" {
			current, _, missing := a.transferSessions(g)
			if current != sid || missing != "" {
				step = "publishing"
				issue = "SESSION_CHANGED"
			}
		}
		_ = a.setTransfer(ctx, g, step, issue, sid)
	})
	return ctx.Err()
}
func (a *App) setTransfer(ctx context.Context, g cutover.Group, step, issue, sid string) error {
	if step == g.Step && issue == g.Issue && sid == g.Sessions {
		return nil
	}
	key := groupKey(g.Kind, g.ID)
	return a.Control.Update(ctx, func(r *cutover.Record) error {
		old, ok := r.Groups[key]
		if r.Phase != cutover.Taking || !ok || old.Step != g.Step || old.Updated != g.Updated {
			return cutover.ErrScope
		}
		old.Step = step
		old.Issue = issue
		old.Sessions = sid
		old.Updated = millis()
		r.Groups[key] = old
		return nil
	})
}
func transferTable(g cutover.Group) string {
	if g.Kind == "chain" {
		return "forward_chain"
	}
	return "forward"
}
func (a *App) advanceTransfer(ctx context.Context, g cutover.Group, proof map[int64]*chainCheck) (string, string) {
	if g.Kind != "chain" && g.Kind != "forward" {
		return g.Step, "UNKNOWN_OWNER"
	}
	r, err := store.One(ctx, a.DB, "SELECT * FROM "+transferTable(g)+" WHERE id=?", g.ID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return g.Step, "READ_FAILED"
	}
	o := nft.OwnerRef{Kind: g.Kind, ID: g.ID}
	pending, err := exists(ctx, a.DB, "SELECT 1 FROM engine_switch WHERE owner_kind=? AND owner_id=? AND (finished_at IS NULL OR finished_at=0)", g.Kind, g.ID)
	if err != nil || pending {
		return g.Step, "SWITCH_UNCONFIRMED"
	}
	action, err := a.transferIntent(ctx, o)
	if err != nil {
		return g.Step, "INTENT_UNCONFIRMED"
	}
	if g.Kind == "forward" {
		if g.Step == "review" && !g.Enabled && r == nil && action == "deploy" {
			action = "remove"
		}
		// A billing report can expire an account after the initial survey.
		// The ledger writes -2 first. Claim the pause at any takeover step,
		// without replacing a more specific operation such as removal.
		if r.I("status") == -2 && action == "" {
			action = "pause"
		}
	}
	if action != "" {
		switch action {
		case "pause", "remove", "delete", "nft-delete", "nft-pause":
		case "repair", "deploy", "nft-deploy", "lease_fence", "lease_settle", "lease_retire", "lease_deploy":
			if g.Step != "publishing" && g.Step != "verified" {
				return g.Step, "PRIOR_OPERATION_UNCONFIRMED"
			}
		default:
			return g.Step, "PRIOR_OPERATION_UNCONFIRMED"
		}
		guard := a.ownerClaim(o)
		if !guard.claim(g.ID) {
			return g.Step, "INTENT_PENDING"
		}
		defer guard.release(g.ID)
		if g.Kind == "forward" {
			err = a.processForward(ctx, g.ID)
		} else {
			// v1 used plain pause/delete for both engines and kept the
			// chain active until the entry fence was confirmed. Only translate
			// the journal after approval, in the same transaction as the stop.
			if g.Step == "review" && !g.Enabled && g.Engine == "nftables" && (action == "pause" || action == "delete") {
				err = a.DB.Tx(ctx, func(tx *sql.Tx) error {
					if e := store.RequireOne(ctx, tx, "UPDATE chain_cleanup SET kind=? WHERE chain_id=? AND kind=?", "nft-"+action, g.ID, action); e != nil {
						return e
					}
					return store.RequireOne(ctx, tx, "UPDATE forward_chain SET status=0,updated_time=? WHERE id=? AND effective_engine='nftables' AND chain_engine='nftables'", millis(), g.ID)
				})
				if err != nil {
					return g.Step, "INTENT_PENDING"
				}
			}
			err = a.reconcileChain(ctx, g.ID)
		}
		if err != nil {
			return g.Step, "INTENT_PENDING"
		}
		if g.Step == "verified" {
			// Recheck the inventory after the stop. The current proof predates it.
			return "publishing", ""
		}
		return g.Step, ""
	}
	if r == nil {
		owned, e := exists(ctx, a.DB, `SELECT 1 FROM engine_resource WHERE owner_kind=? AND owner_id=?
   UNION SELECT 1 FROM node_port_reservation WHERE owner_kind=? AND owner_id=?
   UNION SELECT 1 FROM engine_usage_binding b WHERE b.owner_kind=? AND b.owner_id=? AND `+store.PendingBinding, g.Kind, g.ID, g.Kind, g.ID, g.Kind, g.ID)
		if e != nil || owned {
			return g.Step, "OWNER_MISSING"
		}
		return "verified", ""
	}
	if r.S("effective_engine") != g.Engine || r.S(g.Kind+"_engine") != g.Engine || g.Engine != "nftables" && g.Engine != "gost" {
		return g.Step, "ENGINE_CONFLICT"
	}
	if r.I("status") < 0 || r.I("status") > 1 {
		return g.Step, "STATUS_UNCONFIRMED"
	}
	switch g.Step {
	case "review":
		conflict, e := exists(ctx, a.DB, `SELECT 1 FROM engine_operation WHERE owner_kind=? AND owner_id=? AND phase NOT IN ('DONE','ROLLED_BACK','FAILED','CONFIRMED')`, g.Kind, g.ID)
		if e != nil || conflict || r.I("desired_rev") != r.I("confirmed_rev") {
			return g.Step, "PRIOR_OPERATION_UNCONFIRMED"
		}
		return "retiring", ""
	case "retiring":
		if g.Engine == "nftables" {
			if err = a.retireMode(ctx, o, false, nil, true); err != nil {
				return g.Step, "RETIRE_OR_USAGE_PENDING"
			}
		} else if busy, e := exists(ctx, a.DB, "SELECT 1 FROM engine_resource WHERE owner_kind=? AND owner_id=?", g.Kind, g.ID); e != nil || busy {
			return g.Step, "UNRESOLVED_RESOURCE"
		}
		return "settled", ""
	case "settled":
		return "publishing", ""
	case "publishing", "verified":
		if r.I("status") == 0 {
			if g.Engine == "nftables" && !a.managed {
				// A pause or expiry during isolated testing can leave an active
				// billing binding on an already fenced v2 generation.
				live, e := exists(ctx, a.DB, "SELECT 1 FROM engine_resource WHERE owner_kind=? AND owner_id=? AND state<>'retired'", g.Kind, g.ID)
				if e != nil || live && a.retireMode(ctx, o, false, nil, true) != nil {
					return "publishing", "RETIRE_OR_USAGE_PENDING"
				}
			}
			if a.inactiveTransfer(ctx, g, r, proof) {
				return "verified", ""
			}
			return "publishing", "INACTIVE_RULE_UNCONFIRMED"
		}
		if !g.Enabled {
			return g.Step, "UNEXPECTED_ACTIVATION"
		}
		if g.Kind == "forward" {
			if err = a.stopUnauthorized(ctx, r); err != nil {
				return g.Step, "ACCOUNT_UNCONFIRMED"
			}
			current, e := store.Scalar(ctx, a.DB, "SELECT status FROM forward WHERE id=?", g.ID)
			if e != nil || current != 1 {
				return "publishing", "ACCOUNT_PAUSE_PENDING"
			}
		} else if _, err = chainDeadline(ctx, a.DB, r.I("user_id")); err != nil {
			return "publishing", "ADMIN_INACTIVE"
		}
		if g.Engine == "gost" {
			return a.transferGost(ctx, g, r, proof)
		}
		if r.I("confirmed_rev") > g.Revision {
			// The authority runner reconciles this published generation. A
			// legacy recovery during reconnect could allocate a new revision
			// outside the approved scope before the current lease is confirmed.
			if !a.managed {
				if issue, _ := a.recoverOwner(ctx, o, r.I("confirmed_rev")); issue != "" {
					return "publishing", issue
				}
			}
			if issue := a.transferLease(ctx, g); issue != "" {
				return "publishing", issue
			}
			return "verified", ""
		}
		return a.publishTransfer(ctx, g, r)
	}
	return g.Step, "UNKNOWN_STEP"
}
func (a *App) transferIntent(ctx context.Context, o nft.OwnerRef) (string, error) {
	q := "SELECT operation_type AS action FROM forward_operation WHERE forward_id=?"
	if o.Kind == "chain" {
		q = "SELECT kind AS action FROM chain_cleanup WHERE chain_id=?"
	}
	r, e := store.One(ctx, a.DB, q, o.ID)
	if errors.Is(e, sql.ErrNoRows) {
		return "", nil
	}
	return r.S("action"), e
}
func (a *App) publishTransfer(ctx context.Context, g cutover.Group, r Row) (string, string) {
	claim := a.ownerClaim(nft.OwnerRef{Kind: g.Kind, ID: g.ID})
	if !claim.claim(g.ID) {
		return "publishing", "BUSY"
	}
	c := &Call{App: a, Ctx: ctx, Body: Row{"id": g.ID}, editGuard: claim}
	defer func() {
		if c.editGuard != nil {
			claim.release(g.ID)
		}
	}()
	next := r.Copy()
	next["updated_time"] = max(millis(), r.I("updated_time")+1)
	var res Result
	if g.Kind == "chain" {
		next["last_probe_time"] = 0
		res = a.registerChain(c, "recover", r, next)
	} else {
		res = a.registerForward(c, "recover", "", r, next)
	}
	if res.Code != 0 && res.Code != 202 {
		return "publishing", "PUBLISH_REJECTED: " + res.Msg
	}
	a.leases.changed()
	return "publishing", "VERIFY_DEPLOYMENT"
}
