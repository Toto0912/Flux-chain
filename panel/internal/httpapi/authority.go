package httpapi

import (
	"context"

	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// The caller supplies a pinned session, never an unversioned node-wide
// renewal. Reassemble replies only for the same session and complete set.
func (a *App) syncAuthority(ctx context.Context, sid string, x wire.SyncAuthority) (wire.AuthorityReceipt, error) {
	if a.maintenance() {
		if err := a.checkTakeoverCommand(ctx, x); err != nil {
			return wire.AuthorityReceipt{}, err
		}
	}
	if len(x.Items) > 0 && x.Wallet == nil {
		return wire.AuthorityReceipt{}, wire.ErrInvalid
	}
	pages, e := wire.SplitSync(x, permission.SyncPageSize)
	if e != nil {
		return wire.AuthorityReceipt{}, e
	}
	var reply wire.AuthorityReceipt
	for _, p := range pages {
		reply = wire.AuthorityReceipt{}
		if sid == "" || !a.current(p.Site.NodeID, sid) {
			return reply, wire.ErrReconcile
		}
		if e = a.rpc(ctx, p.Site.NodeID, sid, "SyncAuthority", p, &reply); e != nil {
			return reply, e
		}
		if reply.Site != x.Site || reply.BatchID != p.Page.BatchID || reply.SyncRev != p.Page.SyncRev || reply.Complete != p.Page.Complete {
			return reply, wire.ErrReconcile
		}
	}
	if x.Operation != nil {
		if !a.current(x.Site.NodeID, sid) || len(reply.Items) != 1 {
			return reply, wire.ErrReconcile
		}
		return reply, nil
	}
	if len(reply.Items) != len(x.Items) || !a.current(x.Site.NodeID, sid) {
		return reply, wire.ErrReconcile
	}
	for i, item := range x.Items {
		result := reply.Items[i]
		if result.ClosedFor(item.Scope, item.Step) {
			continue
		}
		if result.Closed != nil || result.Scope != item.Scope || result.Step != item.Step || result.Result != "APPLIED" && result.Result != "UNCONFIRMED" {
			return reply, wire.ErrConflict
		}
		if result.Result == "APPLIED" {
			until, err := item.Permit.Deadline(item.Scope, *x.Wallet)
			if err != nil || result.AppliedUntil <= item.Permit.IssuedAt || result.AppliedUntil > until || result.AppliedRev != item.Permit.AuthorityRev || result.Proof == "" {
				return reply, wire.ErrConflict
			}
		}
	}
	return reply, nil
}

func (a *App) restrictAuthority(ctx context.Context, sid string, x wire.RestrictAuthority) (wire.AuthorityReceipt, error) {
	var reply wire.AuthorityReceipt
	if sid == "" || !a.current(x.Site.NodeID, sid) {
		return reply, wire.ErrReconcile
	}
	if err := a.rpc(ctx, x.Site.NodeID, sid, "RestrictAuthority", x, &reply); err != nil {
		return reply, err
	}
	if !reply.Complete || reply.Site != x.Site || len(reply.Items) != len(x.Items) || !a.current(x.Site.NodeID, sid) {
		return reply, wire.ErrReconcile
	}
	for i, item := range x.Items {
		result := reply.Items[i]
		if result.ClosedFor(item.Scope, item.Step) {
			continue
		}
		if result.Closed != nil || result.Scope != item.Scope || result.Step != item.Step || result.Result != "BLOCKED" && result.Result != "UNCONFIRMED" || result.Result == "BLOCKED" && (result.Proof == "" || result.AppliedRev != item.DenyRev) {
			return reply, wire.ErrConflict
		}
	}
	return reply, nil
}

func (a *App) reclaimAuthority(ctx context.Context, sid string, q wire.ReclaimAuthority) (wire.ReclaimReceipt, error) {
	var result wire.ReclaimReceipt
	if sid == "" || !q.Valid() || a.maintenance() || !a.current(q.Site.NodeID, sid) {
		return result, wire.ErrRestricted
	}
	if err := a.rpc(ctx, q.Site.NodeID, sid, "ReclaimAuthority", q, &result); err != nil {
		return result, err
	}
	if result.Site != q.Site || a.maintenance() || !a.current(q.Site.NodeID, sid) {
		return wire.ReclaimReceipt{}, wire.ErrReconcile
	}
	return result, nil
}
