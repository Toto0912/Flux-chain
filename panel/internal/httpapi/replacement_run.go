package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"slices"

	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

// Each retired scope has an independently replayable node receipt. A request
// can outlive the panel process. Do not turn an absent host into a receipt.
func (a *App) runReplacement(ctx context.Context, m permission.Maintenance) error {
	host := m.Plan.Replacement
	var next string
	switch m.Phase {
	case permission.Retiring:
		if e := m.Stopped(ctx, a.DB); e != nil {
			return e
		}
		// The preview can be made while the old host is disconnected.
		// Observe it again after its stop receipt, before authorizing removal.
		live, ok := a.live(host.NodeID)
		if !ok || live.InstanceID != host.Previous {
			return wire.ErrReconcile
		}
		host.Direct = append(host.Direct, directAddresses(host.Addresses, live.LocalAddresses)...)
		slices.Sort(host.Direct)
		host.Direct = slices.Compact(host.Direct)
		next = permission.Retired
	case permission.Restoring:
		i, ok := a.info(host.NodeID)
		if !ok || !i.Active || i.Instance != host.Next || host.Next == "" {
			return wire.ErrReconcile
		}
		next = permission.Completed
	default:
		return nil
	}
	var pending error
	for _, r := range m.Plan.Rules {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var e error
		if m.Phase == permission.Retiring {
			e = a.retireForReplacement(ctx, m.ID, r)
		} else {
			e = a.resumeReplacement(ctx, m, r)
		}
		if e != nil {
			pending = e
		}
	}
	if pending != nil {
		return pending
	}
	return a.DB.Tx(ctx, func(tx *sql.Tx) error {
		if next == permission.Retired {
			if e := closedMachine(ctx, tx, host.NodeID); e != nil {
				return e
			}
		} else if e := forbid(ctx, tx, "仍在恢复规则", "SELECT 1 FROM rule_intent WHERE scope_ref=?", m.ID); e != nil {
			return e
		}
		return m.AdvanceReplacement(ctx, tx, next, millis())
	})
}

func (a *App) retireForReplacement(ctx context.Context, job string, r permission.ModeRule) error {
	o := r.Owner
	guard := a.ownerClaim(nft.OwnerRef{Kind: o.OwnerKind, ID: o.OwnerID})
	if !guard.claimBackground(o.OwnerID) {
		return wire.ErrReconcile
	}
	defer guard.release(o.OwnerID)
	ts, e := permission.Targets(ctx, a.DB, o)
	if e != nil {
		return e
	}
	reviewed := func(s wire.Scope) bool {
		for _, n := range r.Nodes {
			if s.Object.Site == n.Site && slices.Contains(n.Scopes, s) {
				return true
			}
		}
		return false
	}
	for _, t := range ingressFirst(ts) {
		if !reviewed(t.Scope) {
			return wire.ErrConflict
		}
		if e = a.retire(ctx, t, wire.Fingerprint("replace-retire", []any{job, t.Scope.Key()})); e != nil {
			return e
		}
	}
	return a.DB.Tx(ctx, func(tx *sql.Tx) error {
		it, e := permission.ReadIntent(ctx, tx, o)
		if e != nil {
			return e
		}
		if it.S("scope_ref") != job {
			return store.ErrConflict
		}
		if e = forbid(ctx, tx, "原机仍有待核实的资源或计量终点", `SELECT 1 FROM resource_authority WHERE owner_kind=? AND owner_id=? AND purpose<>'retired'
  UNION ALL SELECT 1 FROM meter_stream WHERE owner_kind=? AND owner_id=? AND (state<>'ended' OR gap IS NOT NULL OR final_proof IS NULL OR last_seq=0)`, o.OwnerKind, o.OwnerID, o.OwnerKind, o.OwnerID); e != nil {
			return e
		}
		return closeReplacedKernel(ctx, tx, o, r.Nodes)
	})
}

// Retain the rule's port ownership and the historical usage bindings.
// An unpublished generation or an unconfirmed endpoint stops the handoff.
func closeReplacedKernel(ctx context.Context, tx *sql.Tx, o wire.Owner, nodes []permission.ModeNode) error {
	rows, e := store.Rows(ctx, tx, "SELECT * FROM engine_resource WHERE owner_kind=? AND owner_id=? FOR UPDATE", o.OwnerKind, o.OwnerID)
	if e != nil || len(rows) == 0 {
		return e
	}
	for _, v := range rows {
		if !slices.ContainsFunc(nodes, func(n permission.ModeNode) bool {
			return n.Site.NodeID == v.I("node_id") && slices.ContainsFunc(n.Scopes, func(s wire.Scope) bool {
				return s.Object.Engine == "nftables" && s.Object.Generation == v.I("generation") && int64(s.Object.Port) == v.I("port")
			})
		}) {
			return wire.ErrConflict
		}
	}
	at := millis()
	if e = store.RetireBindings(ctx, tx, rows, false, at); e != nil {
		return e
	}
	if _, e = tx.ExecContext(ctx, "UPDATE engine_operation SET phase='DONE',updated_at=? WHERE owner_kind=? AND owner_id=? AND phase='CONFIRMED'", at, o.OwnerKind, o.OwnerID); e != nil {
		return e
	}
	if _, e = tx.ExecContext(ctx, "DELETE FROM engine_resource WHERE owner_kind=? AND owner_id=?", o.OwnerKind, o.OwnerID); e != nil {
		return e
	}
	if _, e = tx.ExecContext(ctx, "DELETE FROM node_port_reservation WHERE owner_kind=? AND owner_id=? AND BINARY phase='DRAINING'", o.OwnerKind, o.OwnerID); e != nil {
		return e
	}
	_, e = tx.ExecContext(ctx, "UPDATE node_port_reservation SET resource_ref=NULL WHERE owner_kind=? AND owner_id=? AND phase='ACTIVE'", o.OwnerKind, o.OwnerID)
	return e
}

// Only the original, still enabled rule can exchange its freeze for a
// new publication. A pause, revocation or credit stop supersedes that choice.
type replacementResume struct {
	id    string
	epoch int64
}

func (c *Call) takeReplacement(tx *sql.Tx, o wire.Owner) error {
	if c.replacing == nil {
		return nil
	}
	v := c.replacing
	return store.RequireOne(c.Ctx, tx, `UPDATE rule_intent SET scope_ref=NULL,updated_at=? WHERE owner_kind=? AND owner_id=? AND scope_ref=? AND intent='enabled' AND policy_epoch=?
 AND EXISTS(SELECT 1 FROM operation_request WHERE kind='mode' AND request_id=? AND stage='restoring')`, millis(), o.OwnerKind, o.OwnerID, v.id, v.epoch, v.id)
}

func (a *App) resumeReplacement(ctx context.Context, m permission.Maintenance, r permission.ModeRule) error {
	o := r.Owner
	it, e := permission.ReadIntent(ctx, a.DB, o)
	if e != nil {
		return e
	}
	if it.S("scope_ref") == m.ID {
		if !r.Running || it.S("intent") != permission.Enabled || it.I("policy_epoch") != r.PolicyEpoch {
			return store.RequireOne(ctx, a.DB, "UPDATE rule_intent SET scope_ref=NULL,updated_at=? WHERE owner_kind=? AND owner_id=? AND scope_ref=? AND intent=? AND policy_epoch=?", millis(), o.OwnerKind, o.OwnerID, m.ID, it.S("intent"), it.I("policy_epoch"))
		}
		c := &Call{App: a, Ctx: ctx, Body: Row{"id": o.OwnerID}, replacing: &replacementResume{m.ID, r.PolicyEpoch}}
		var result Result
		if o.OwnerKind == "chain" {
			result = c.changeChain("resume")
		} else {
			result = c.changeForward("resume", "")
		}
		if result.Code != 0 && result.Code != 202 {
			return errors.New(result.Msg)
		}
		return wire.ErrReconcile
	}
	if it.S("intent") != permission.Enabled {
		return nil
	}
	ts, e := permission.Targets(ctx, a.DB, o)
	if e != nil {
		return e
	}
	if len(ts) == 0 {
		return wire.ErrReconcile
	}
	host := m.Plan.Replacement
	for _, t := range ts {
		if t.Purpose != "current" || t.Scope.Object.Site.NodeID == host.NodeID && t.Scope.Object.Site.InstanceID != host.Next {
			return wire.ErrReconcile
		}
	}
	ok, e := permission.Confirmed(ctx, a.DB, ts, millis(), false)
	if e != nil {
		return e
	}
	if !ok {
		return wire.ErrReconcile
	}
	return nil
}
