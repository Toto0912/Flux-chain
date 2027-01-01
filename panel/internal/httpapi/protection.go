package httpapi

import (
	"context"
	"database/sql"
	"strconv"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// The two inputs form a single compare-and-save operation. Do not
// invalidate an offline node's last receipt on a no-op browser save.
func (c *Call) saveProtection(tx *sql.Tx, values Row, p wire.ProtectionPolicy) error {
	if !values.Has(permission.Hours) && !values.Has(permission.CapMiB) {
		return nil
	}
	if c.Body.S("protectionRevision") != strconv.FormatInt(p.Revision, 10) {
		return editConflict("保护设置")
	}
	at := millis()
	rev := max(p.Revision+1, at)
	changed := false
	for _, key := range []string{permission.Hours, permission.CapMiB} {
		if !values.Has(key) {
			continue
		}
		v := values.S(key)
		n, e := permission.Setting(key, v)
		if e != nil {
			return reject("离线有效期须为 1–24 小时，未确认流量上限须为 1–4096 MiB，均为整数")
		}
		if key == permission.Hours && n == p.Hours || key == permission.CapMiB && n == p.MiB {
			continue
		}
		changed = true
		r, e := tx.ExecContext(c.Ctx, "UPDATE vite_config SET value=?,time=? WHERE name=?", v, rev, key)
		if e != nil {
			return e
		}
		if rows, _ := r.RowsAffected(); rows == 0 {
			if _, e = store.Insert(c.Ctx, tx, "vite_config", Row{"name": key, "time": rev, "value": v}); e != nil {
				return e
			}
		}
	}
	if !changed {
		return nil
	}
	_, e := tx.ExecContext(c.Ctx, `INSERT INTO node_authority_sync(node_id,scope_kind,scope_id,sync_rev,state,reason,due_at,updated_at)
 SELECT id,'limits',0,?,'due','settings',?,? FROM node
 ON DUPLICATE KEY UPDATE sync_rev=VALUES(sync_rev),state='due',reason='settings',attempt=0,due_at=VALUES(due_at),updated_at=VALUES(updated_at)`, rev, at, at)
	return e
}

func protectionState(c *Call) Result {
	p, e := permission.Protection(c.Ctx, c.DB)
	if e != nil {
		return Failure(e)
	}
	rows, e := c.Rows(`SELECT n.id,n.name,s.sync_rev,s.applied_rev,s.reason,s.updated_at,s.due_at FROM node n
 LEFT JOIN node_authority_sync s ON s.node_id=n.id AND s.scope_kind='limits' AND s.scope_id=0 ORDER BY n.name,n.id`)
	if e != nil {
		return Failure(e)
	}
	pending := []Row{}
	for _, v := range rows {
		if v.I("applied_rev") != p.Revision {
			pending = append(pending, Row{"name": v.S("name"), "nodeId": v.I("id"), "online": c.online(v.I("id")), "retryAt": v.I("due_at"), "reason": v.S("reason")})
		}
	}
	return OK(Row{"policy": p, "total": len(rows), "pending": pending})
}
func retryProtection(c *Call) Result {
	return c.local(func(tx *sql.Tx) error {
		_, e := tx.ExecContext(c.Ctx, "UPDATE node_authority_sync SET attempt=0,due_at=? WHERE scope_kind='limits' AND state='due' AND applied_rev<sync_rev", millis())
		return e
	})
}

// Each authenticated session applies the revision at handshake. Confirm
// once through the durable outbox, including nodes created after the edit.
func (a *App) ensureProtection(ctx context.Context, node int64) error {
	p, e := permission.Protection(ctx, a.DB)
	if e != nil {
		return e
	}
	at := millis()
	_, e = a.DB.ExecContext(ctx, `INSERT INTO node_authority_sync(node_id,scope_kind,scope_id,sync_rev,state,reason,due_at,updated_at)
 SELECT id,'limits',0,?,'due','connected',?,? FROM node WHERE id=?
 ON DUPLICATE KEY UPDATE state=IF(applied_rev<VALUES(sync_rev),'due',state),sync_rev=GREATEST(sync_rev,VALUES(sync_rev))`, p.Revision, at, at, node)
	return e
}
func (a *App) syncProtection(ctx context.Context) error {
	rows, e := store.Rows(ctx, a.DB, `SELECT s.node_id,s.sync_rev,s.attempt FROM node_authority_sync s JOIN node n ON n.id=s.node_id
 WHERE s.state='due' AND s.scope_kind='limits' AND s.due_at<=? ORDER BY s.due_at LIMIT 64`, millis())
	if e != nil || len(rows) == 0 {
		return e
	}
	p, e := permission.Protection(ctx, a.DB)
	if e != nil {
		return e
	}
	dispatch(ctx, rows, 8, func(ctx context.Context, v Row) {
		id := v.I("node_id")
		if v.I("sync_rev") != p.Revision {
			return
		}
		site, sid, ok := a.permissions.Connected(id)
		reason := "offline"
		if ok {
			reason = "receipt"
			send, cancel := context.WithTimeout(ctx, 6*time.Second)
			defer cancel()
			msg := wire.SyncAuthority{Site: site, Policy: &p, Page: wire.Part{BatchID: wire.ID(), Full: true, Part: 1, Parts: 1, Complete: true, SyncRev: p.Revision}}
			reply, e := a.syncAuthority(send, sid, msg)
			if e == nil && reply.Policy != nil && *reply.Policy == p && a.current(id, sid) && a.confirmProtection(ctx, site, p) == nil {
				return
			}
		}
		at := millis()
		_, _ = a.DB.ExecContext(ctx, `UPDATE node_authority_sync SET attempt=attempt+1,reason=?,due_at=?,updated_at=? WHERE node_id=? AND scope_kind='limits' AND sync_rev=? AND state='due'`, reason, at+(1000<<min(v.I("attempt"), 6)), at, id, p.Revision)
	})
	return nil
}

func (a *App) confirmProtection(ctx context.Context, site wire.Site, p wire.ProtectionPolicy) error {
	return a.DB.Tx(ctx, func(tx *sql.Tx) error {
		at := millis()
		if e := store.RequireOne(ctx, tx, `UPDATE node_authority_sync SET state='idle',reason=NULL,due_at=NULL,updated_at=?,applied_rev=sync_rev
 WHERE scope_kind='limits' AND node_id=? AND state='due' AND sync_rev=?`, at, site.NodeID, p.Revision); e != nil {
			return e
		}
		// Preserve the original receipt for audit. This observed cutoff can
		// only move earlier, and only on the instance which confirmed it.
		if _, e := tx.ExecContext(ctx, `UPDATE resource_authority SET applied_until=LEAST(applied_until,
        COALESCE(CAST(JSON_UNQUOTE(JSON_EXTRACT(receipt,'$.baseAt')) AS UNSIGNED)+?,applied_until))
        WHERE node_id=? AND instance_id=? AND applied_until>0 AND purpose<>'retired' AND blocked_at IS NULL AND receipt IS NOT NULL`, p.Duration(), site.NodeID, site.InstanceID); e != nil {
			return e
		}
		// A new permit still goes through all normal checks. Never supersede
		// an in-flight action, a freeze, or a queued prohibition.
		_, e := tx.ExecContext(ctx, `UPDATE node_authority_sync SET sync_rev=sync_rev+1,state='due',reason='limits',attempt=0,due_at=?,updated_at=?,next_refresh_at=NULL
        WHERE node_id=? AND scope_kind IN ('forward','chain') AND state='idle' AND pending IS NULL AND approved_after>=deny_rev`, at, at, site.NodeID)
		return e
	})
}
