package httpapi

import (
	"context"
	"database/sql"
	"fmt"
	"github.com/Toto0912/Flux-chain/panel/internal/session"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
	"slices"
	"time"
)

// The desired definition and its retry are one commit. An installation may
// have the same ID on a previous entry while it is waiting for cleanup.
func wantLimiter(ctx context.Context, q store.Queryer, node, id, mbps int64, changed bool) error {
	_, e := q.ExecContext(ctx, `INSERT INTO limiter_sync(node_id,speed_id,definition_rev,rate_mbps,next_retry_at,reason)
 VALUES(?,?,1,?,?,'pending') ON DUPLICATE KEY UPDATE
 definition_rev=definition_rev+IF(? OR rate_mbps<>VALUES(rate_mbps),1,0),
 rate_mbps=VALUES(rate_mbps),next_retry_at=IF(definition_rev<>applied_rev,VALUES(next_retry_at),next_retry_at),
 reason=IF(definition_rev<>applied_rev,'pending',reason)`, node, id, mbps, millis(), changed)
	return e
}

const limitJoin = ` FROM speed_limit s JOIN tunnel t ON t.id=s.tunnel_id LEFT JOIN limiter_sync l ON l.node_id=t.in_node_id AND l.speed_id=s.id `
const limitTarget = `SELECT s.id,s.status,s.speed,s.tunnel_id,t.in_node_id AS node_id,l.definition_rev,l.applied_rev,l.session_id,l.rate_mbps,l.reason` + limitJoin

func limiterKey(node, id int64) string { return wire.Fingerprint("limiter", []int64{node, id}) }
func (a *App) pushSpeed(ctx context.Context, id int64, force bool) error {
	if !a.speeds.claim(id) {
		return store.ErrConflict
	}
	defer a.speeds.release(id)
	return a.pushClaimed(ctx, id, force)
}
func (a *App) pushClaimed(ctx context.Context, id int64, force bool) error {
	r, e := store.One(ctx, a.DB, limitTarget+"WHERE s.id=?", id)
	if e != nil {
		return e
	}
	node, rate, rev := r.I("node_id"), r.I("speed"), r.I("definition_rev")
	if rev == 0 || r.I("rate_mbps") != rate {
		if e = wantLimiter(ctx, a.DB, node, id, rate, false); e != nil {
			return e
		}
		r, e = store.One(ctx, a.DB, limitTarget+"WHERE s.id=?", id)
		if e != nil {
			return e
		}
		rev = r.I("definition_rev")
	}
	i, ok := a.info(node)
	if ok && i.Active && !force && r.I("applied_rev") == rev && r.I("status") == 1 && r.S("session_id") == i.ID {
		return nil
	}
	if !ok || !i.Active {
		e = session.ErrOffline
	} else {
		key := limiterKey(node, id)
		if e = a.readyKeys(ctx, node, i.ID, key); e == nil {
			e = a.setLimiter(session.WithScope(ctx, key), node, id, rate, i.ID)
		}
	}
	if e == nil && !a.current(node, i.ID) {
		e = wire.ErrReconcile
	}
	if e != nil {
		_, _ = a.DB.ExecContext(ctx, `UPDATE limiter_sync l JOIN speed_limit s ON s.id=l.speed_id JOIN tunnel t ON t.id=s.tunnel_id AND t.in_node_id=l.node_id SET l.reason='unconfirmed',l.next_retry_at=?,s.status=0 WHERE l.node_id=? AND l.speed_id=? AND l.definition_rev=? AND s.speed=?`, millis()+10000, node, id, rev, rate)
		return e
	}
	// The session pins one request and its exact successful result. A reply for
	// an older deployment, tunnel or rate must not mark the new row complete.
	return a.ackLimiter(ctx, node, id, rev, rate, i.ID)
}
func (a *App) ackLimiter(ctx context.Context, node, id, rev, rate int64, sid string) error {
	if !a.current(node, sid) {
		return wire.ErrReconcile
	}
	return a.DB.Tx(ctx, func(tx *sql.Tx) error {
		if e := store.RequireOne(ctx, tx, `UPDATE limiter_sync SET applied_rev=?,session_id=?,reason=NULL,next_retry_at=NULL WHERE node_id=? AND speed_id=? AND definition_rev=? AND rate_mbps=?`, rev, sid, node, id, rev, rate); e != nil {
			return e
		}
		return store.RequireOne(ctx, tx, `UPDATE speed_limit SET status=1 WHERE id=? AND speed=? AND tunnel_id IN(SELECT id FROM tunnel WHERE in_node_id=?)`, id, rate, node)
	})
}
func (a *App) observeLimits(ctx context.Context, i session.Info, cfg gost.Config) error {
	actual := make(map[string][]string)
	for _, x := range cfg.Limiters {
		if x != nil {
			actual[x.Name] = x.Limits
		}
	}
	rs, e := store.Rows(ctx, a.DB, limitTarget+"WHERE t.in_node_id=?", i.NodeID)
	if e != nil {
		return e
	}
	for _, r := range rs {
		if !a.current(i.NodeID, i.ID) {
			return wire.ErrReconcile
		}
		node, id, rate, rev := i.NodeID, r.I("id"), r.I("speed"), r.I("definition_rev")
		desired := limitConfig(id, rate)
		if rev == 0 {
			if e = wantLimiter(ctx, a.DB, node, id, rate, false); e != nil {
				return e
			}
			continue
		}
		if slices.Equal(actual[fmt.Sprint(id)], desired.Limits) && r.I("applied_rev") == rev {
			if r.S("session_id") != i.ID || r.I("status") != 1 {
				if e = a.ackLimiter(ctx, node, id, rev, rate, i.ID); e != nil {
					return e
				}
			}
		} else {
			_, e = a.DB.ExecContext(ctx, `UPDATE limiter_sync l JOIN speed_limit s ON s.id=l.speed_id SET s.status=0,l.next_retry_at=?,l.reason='definition' WHERE l.node_id=? AND l.speed_id=? AND l.definition_rev=?`, millis(), node, id, rev)
			if e != nil {
				return e
			}
		}
	}
	return nil
}
func (a *App) retryLimits(ctx context.Context) error {
	rows, e := store.Rows(ctx, a.DB, `SELECT speed_id,node_id FROM limiter_sync WHERE next_retry_at<=? ORDER BY next_retry_at LIMIT 128`, millis())
	if e != nil {
		return e
	}
	dispatch(ctx, rows, 6, func(ctx context.Context, r Row) {
		ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
		defer cancel()
		_ = a.pushSpeed(ctx, r.I("speed_id"), false)
	})
	return nil
}
func (c *Call) limitResult(id int64, previous int64) Result {
	r, e := store.One(c.Ctx, c.DB, limitTarget+"WHERE s.id=?", id)
	if e != nil {
		return Failure(e)
	}
	data := Row{"id": id, "definitionRev": r.I("definition_rev"), "appliedRev": r.I("applied_rev"), "status": r.I("status"), "reason": r.S("reason")}
	if r.I("status") != 1 || r.I("definition_rev") == 0 || r.I("definition_rev") != r.I("applied_rev") {
		return Reply(1, "已保存，节点限速待同步", data)
	}
	if previous != 0 && previous != r.I("node_id") {
		if e = c.dropLimit(c.Ctx, previous, id); e != nil {
			return Reply(1, "限速已保存，旧节点待清理", data)
		}
	}
	return OK(data)
}
