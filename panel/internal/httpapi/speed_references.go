package httpapi

import (
	"context"
	"database/sql"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/session"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
)

type limiterReadback struct{ Session, Name, ID string }

func referenceTasks(ctx context.Context, tx *sql.Tx, g Row) error {
	_, e := tx.ExecContext(ctx, `INSERT INTO node_authority_sync(node_id,scope_kind,scope_id,state,reason,due_at,updated_at)
 SELECT t.in_node_id,'reference',f.id,'due','speed',?,? FROM forward f JOIN tunnel t ON t.id=f.tunnel_id
 WHERE f.user_id=? AND f.tunnel_id=? AND f.status=1 AND f.effective_engine='gost'
 ON DUPLICATE KEY UPDATE sync_rev=sync_rev+1,state='due',attempt=0,due_at=VALUES(due_at),updated_at=VALUES(updated_at)`, millis(), millis(), g.I("user_id"), g.I("tunnel_id"))
	return e
}
func (a *App) observeReferences(ctx context.Context, i session.Info, services []*gost.ServiceConfig) error {
	byName := map[string]string{}
	for _, svc := range services {
		if svc != nil && svc.Status != nil && (svc.Status.State == "running" || svc.Status.State == "ready") {
			byName[svc.Name] = svc.Limiter
		}
	}
	rs, e := store.Rows(ctx, a.DB, `SELECT f.id,f.user_id,g.id grant_id,g.speed_id,t.in_node_id,t.out_node_id,t.type FROM forward f JOIN tunnel t ON t.id=f.tunnel_id LEFT JOIN user_tunnel g ON g.tunnel_id=t.id AND g.user_id=f.user_id WHERE t.in_node_id=? AND f.status=1 AND f.effective_engine='gost'`, i.NodeID)
	if e != nil {
		return e
	}
	for _, r := range rs {
		id := r.I("id")
		name := end(id, r.I("user_id"), r.I("grant_id"), r).Name
		x, one := byName[name+"_tcp"]
		y, two := byName[name+"_udp"]
		if !a.current(i.NodeID, i.ID) {
			return wire.ErrReconcile
		}
		if !one || !two {
			a.speedRefs.Delete(id)
			continue
		}
		if x == y && x == r.S("speed_id") {
			a.speedRefs.Store(id, limiterReadback{i.ID, name, x})
			continue
		}
		a.speedRefs.Delete(id)
		_, e = a.DB.ExecContext(ctx, `INSERT INTO node_authority_sync(node_id,scope_kind,scope_id,state,reason,due_at,updated_at)
 VALUES(?,'reference',?,'due','speed',?,?) ON DUPLICATE KEY UPDATE sync_rev=sync_rev+1,state='due',due_at=VALUES(due_at),updated_at=VALUES(updated_at)`, i.NodeID, id, millis(), millis())
		if e != nil {
			return e
		}
	}
	return nil
}
func (a *App) bindSpeed(ctx context.Context, s forwardSpec) error {
	id, node := s.Rule.I("id"), s.Entry.I("id")
	i, ok := a.info(node)
	if !ok || !i.Active {
		return session.ErrOffline
	}
	// The matching reference alone says nothing about the live rate.
	if e := a.ensureSpeed(ctx, s); e != nil {
		return e
	}
	want := limiterReadback{i.ID, s.name(), s.Grant.S("speed_id")}
	rev, e := store.Scalar(ctx, a.DB, "SELECT COALESCE(MAX(sync_rev),0) FROM node_authority_sync WHERE scope_kind='reference' AND scope_id=? AND node_id=?", id, node)
	if e != nil {
		return e
	}
	same, e := exists(ctx, a.DB, `SELECT 1 FROM forward f JOIN tunnel t ON t.id=f.tunnel_id LEFT JOIN user_tunnel g ON g.user_id=f.user_id AND g.tunnel_id=f.tunnel_id LEFT JOIN rule_intent r ON r.owner_kind='forward' AND r.owner_id=f.id
 WHERE f.id=? AND f.status=1 AND f.policy_epoch=? AND f.tunnel_id=? AND t.in_node_id=? AND COALESCE(g.id,0)=? AND COALESCE(g.speed_id,0)=? AND (r.intent IS NULL OR r.intent='enabled')`, id, s.Rule.I("policy_epoch"), s.Tunnel.I("id"), node, s.Grant.I("id"), s.Grant.I("speed_id"))
	if e != nil {
		return e
	}
	if !same {
		return store.ErrConflict
	}
	if got, ok := a.speedRefs.Load(id); !ok || got != want {
		key := wire.Owner{OwnerKind: "forward", OwnerID: id}.Key()
		if e = a.readyKeys(ctx, node, i.ID, key); e != nil {
			return e
		}
		if a.managed {
			e = a.setReference(ctx, s)
		} else {
			e = a.rpc(session.WithScope(ctx, key), node, i.ID, "UpdateService", s.ingress(a.Auth.Keys.EchoKey()), nil)
		}
		if e != nil {
			return e
		}
	}
	if !a.current(node, i.ID) {
		return session.ErrUnknown
	}
	if speed := s.Grant.I("speed_id"); speed != 0 {
		if yes, e := exists(ctx, a.DB, `SELECT 1`+limitJoin+`WHERE s.id=? AND t.in_node_id=? AND s.status=1 AND s.speed=l.rate_mbps AND l.definition_rev=l.applied_rev AND l.session_id=?`, speed, node, i.ID); e != nil || !yes {
			return wire.ErrReconcile
		}
	}
	if rev != 0 {
		e = store.RequireOne(ctx, a.DB, `UPDATE node_authority_sync SET state='idle',applied_rev=sync_rev,due_at=NULL,attempt=0,updated_at=? WHERE scope_kind='reference' AND scope_id=? AND node_id=? AND sync_rev=?`, millis(), id, node, rev)
		if e != nil {
			return e
		}
	}
	a.speedRefs.Store(id, want)
	return nil
}
func (a *App) retryReferences(ctx context.Context) error {
	rows, e := store.Rows(ctx, a.DB, `SELECT s.node_id,s.scope_id AS id,s.sync_rev,f.status,f.effective_engine,t.in_node_id,o.token FROM node_authority_sync s LEFT JOIN forward f ON f.id=s.scope_id LEFT JOIN tunnel t ON f.tunnel_id=t.id LEFT JOIN forward_operation o ON o.forward_id=f.id WHERE s.scope_kind='reference' AND s.state='due' AND s.due_at<=? ORDER BY s.due_at LIMIT 100`, millis())
	if e != nil {
		return e
	}
	dispatch(ctx, rows, 4, func(ctx context.Context, r Row) {
		id := r.I("id")
		if !a.rules.claim(id) {
			return
		}
		defer a.rules.release(id)
		if r.I("status") == 0 || r.I("in_node_id") != r.I("node_id") || r.S("effective_engine") != "gost" {
			_, _ = a.DB.ExecContext(ctx, "DELETE FROM node_authority_sync WHERE scope_kind='reference' AND scope_id=? AND node_id=? AND sync_rev=?", id, r.I("node_id"), r.I("sync_rev"))
			return
		}
		_, _ = a.DB.ExecContext(ctx, "UPDATE node_authority_sync SET due_at=?,attempt=attempt+1 WHERE scope_kind='reference' AND scope_id=? AND node_id=? AND sync_rev=? AND state='due'", millis()+10000, id, r.I("node_id"), r.I("sync_rev"))
		if r.I("status") == 1 && r["token"] == nil && a.online(r.I("node_id")) {
			ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			_ = a.refresh(ctx, id, "speed")
		}
	})
	return nil
}
