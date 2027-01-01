package httpapi

import (
	"context"
	"log/slog"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/session"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
)

type inventoryCheck struct {
	Proof  map[string]wire.Observation
	At     int64
	SID    string
	Node   int64
	Names  map[string]bool
	Chains map[string]bool
}
type repair struct {
	Check   *inventoryCheck
	Updated int64
	Retry   time.Time
}

func (a *App) inventory(ctx context.Context, i session.Info, v wire.Inventory) error {
	list := &inventoryCheck{At: millis(), SID: i.ID, Node: i.NodeID, Names: map[string]bool{}, Chains: map[string]bool{}}
	for _, s := range v.Services {
		if s == nil || s.Name == "" {
			return wire.ErrInvalid
		}
		if !gost.IsManagedForward(s.Name) {
			continue
		}
		if _, ok := list.Names[s.Name]; ok {
			return wire.ErrInvalid
		}
		list.Names[s.Name] = s.Metadata["paused"] != true && s.Status != nil && (s.Status.State == "ready" || s.Status.State == "running")
	}
	for _, r := range v.Chains {
		if r != nil {
			list.Chains[r.Name] = true
		}
	}
	if v.Authority != nil {
		list.Proof = make(map[string]wire.Observation, len(v.Authority.Items))
		for _, proof := range v.Authority.Items {
			if proof.Scope.Object.Site.InstanceID == i.Instance && proof.Scope.Object.Site.NodeID == i.NodeID {
				list.Proof[permission.Key(proof.Scope)] = proof
			}
		}
		if e := a.permissions.Observe(ctx, i.ID, *v.Authority); e != nil {
			return e
		}
		if e := a.receiveGaps(ctx, *v.Authority); e != nil {
			return e
		}
	}
	if a.inspectNFT != nil {
		if err := a.inspectNFT(ctx, i, v); err != nil {
			return err
		}
	}
	if a.chainInventory != nil {
		if err := a.chainInventory(ctx, i, v); err != nil {
			return err
		}
	}
	if !a.current(i.NodeID, i.ID) {
		return session.ErrUnknown
	}
	if e := a.observeLimits(ctx, i, v.Config); e != nil {
		return e
	}
	if e := a.observeReferences(ctx, i, v.Services); e != nil {
		return e
	}
	if v.Authority != nil && v.Authority.Page.Complete && a.current(i.NodeID, i.ID) {
		prior, _ := a.lastInventory.Swap(i.NodeID, list)
		previous, _ := prior.(*inventoryCheck)
		auditInventory(previous, list, i.Connected.UnixMilli())
	}
	a.inventories.Store(i.NodeID, list)
	return nil
}

// Positive ownership requires the persisted rule, its tunnel, and its grant.
// Unknown objects are never deleted on the basis of a name alone. Detach and
// quota cleanup have their own durable intents, independent of this snapshot.
func (a *App) checkInventory(ctx context.Context, l *inventoryCheck) error {
	if !a.current(l.Node, l.SID) {
		return nil
	}
	rows, err := store.Rows(ctx, a.DB, `SELECT f.*,g.id AS grant_id,t.in_node_id,t.out_node_id,t.type FROM forward f
 JOIN tunnel t ON t.id=f.tunnel_id LEFT JOIN user_tunnel g ON g.user_id=f.user_id AND g.tunnel_id=t.id
 LEFT JOIN forward_operation o ON o.forward_id=f.id
 WHERE o.forward_id IS NULL AND NOT EXISTS(SELECT 1 FROM resource_authority a WHERE a.owner_kind='forward' AND a.owner_id=f.id AND a.purpose<>'retired') AND f.effective_engine='gost' AND f.forward_engine='gost' AND f.status IN (0,1,-1)
 AND (t.in_node_id=? OR (t.type=2 AND t.out_node_id=?)) AND f.updated_time<=?`, l.Node, l.Node, l.At)
	if err != nil {
		return err
	}
	for _, f := range rows {
		id := f.I("id")
		d := end(id, f.I("user_id"), f.I("grant_id"), f)
		tcp, udp, tls := l.Names[d.Name+"_tcp"], l.Names[d.Name+"_udp"], l.Names[d.Name+"_tls"]
		complete := d.Entry != l.Node || tcp && udp && (d.Exit == 0 || l.Chains[d.Name+"_chains"])
		complete = complete && (d.Exit != l.Node || tls)
		if f.I("status") == 1 {
			if !complete {
				a.repairs.Store(id, &repair{Check: l, Updated: f.I("updated_time")})
			}
		} else if d.Entry == l.Node && (tcp || udp) || d.Exit == l.Node && tls {
			if _, err = a.DB.ExecContext(ctx, "UPDATE forward SET status=-2 WHERE id=? AND status IN (0,-1) AND updated_time=?", id, f.I("updated_time")); err != nil {
				return err
			}
		}
	}
	return nil
}
func (a *App) repairForwards(ctx context.Context) error {
	a.inventories.Range(func(k, v any) bool {
		if a.checkInventory(ctx, v.(*inventoryCheck)) == nil {
			a.inventories.CompareAndDelete(k, v)
		}
		return ctx.Err() == nil
	})
	var todo []Row
	a.repairs.Range(func(k, v any) bool {
		if r := v.(*repair); time.Now().After(r.Retry) {
			todo = append(todo, Row{"id": k, "repair": r})
		}
		return true
	})
	dispatch(ctx, todo, 4, func(ctx context.Context, item Row) {
		id := item.I("id")
		r := item["repair"].(*repair)
		if !a.current(r.Check.Node, r.Check.SID) {
			a.repairs.CompareAndDelete(id, r)
			return
		}
		c := &Call{App: a, Ctx: ctx, Body: Row{"id": id}}
		f, e := c.owned("forward", id)
		if e == nil && f.I("status") == 1 && f.I("updated_time") == r.Updated && f.S("effective_engine") == "gost" {
			c.Body["inventoryCheck"] = r.Updated
			if res := c.changeForward("repair", ""); res.Code == 0 {
				a.repairs.CompareAndDelete(id, r)
				return
			}
			a.reasons.Store(id, "等待节点恢复后重新核实监听")
		} else if e == nil {
			a.repairs.CompareAndDelete(id, r)
			return
		}
		next := *r
		next.Retry = time.Now().Add(3 * time.Second)
		a.repairs.CompareAndSwap(id, r, &next)
	})
	return ctx.Err()
}

// Only log transitions from verified complete inventories. Normalize remote
// labels before logging: a node must never supply arbitrary log text.
func blockedReason(o wire.Observation) string {
	if o.Available || o.DenyRev > 0 && o.DenyRev >= o.AppliedRev {
		return ""
	}
	switch o.Reason {
	case "balance_protection", "reconcile", "sampling", "expired", "policy_deadline", "meter_unverified", "persistence", "missing", "checkpoint", "unverified", "recovered", "reconnect_restricted":
		return o.Reason
	}
	return "unverified"
}
func auditInventory(prior, next *inventoryCheck, connected int64) {
	if prior == nil || prior.SID != next.SID {
		slog.Info("complete authority inventory", "node", next.Node, "members", len(next.Proof), "after_connect_ms", max(0, next.At-connected))
	}
	for key, o := range next.Proof {
		why, old := blockedReason(o), ""
		if prior != nil {
			if prev, ok := prior.Proof[key]; ok {
				old = blockedReason(prev)
			}
		}
		if why == old {
			continue
		}
		scope := o.Scope
		if why == "" {
			if o.Available && o.ActualDigest == scope.ConfigDigest {
				slog.Info("resource confirmed again", "node", next.Node, "owner", scope.Owner.OwnerKind, "id", scope.Owner.OwnerID, "generation", scope.Object.Generation, "previous", old, "until", o.AppliedUntil)
			}
		} else {
			slog.Warn("resource awaiting confirmation", "node", next.Node, "owner", scope.Owner.OwnerKind, "id", scope.Owner.OwnerID, "generation", scope.Object.Generation, "reason", why, "checked_at", next.At)
		}
	}
}
