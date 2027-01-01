package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
)

func limitTunnels(c *Call) Result {
	return listed(c.Rows("SELECT * FROM tunnel WHERE status=1 ORDER BY id"))
}
func listLimits(c *Call) Result {
	return listed(c.Rows("SELECT s.id,s.name,s.speed,s.tunnel_id,s.tunnel_name,s.status,s.created_time,s.updated_time,l.definition_rev,l.applied_rev,l.reason" + limitJoin + "ORDER BY s.id"))
}
func createLimit(c *Call) Result { return c.saveLimit(true) }
func updateLimit(c *Call) Result { return c.saveLimit(false) }
func limitConfig(id, speed int64) gost.LimiterConfig {
	// Panel rates are decimal megabits/s. GOST parses MB in base 2.
	// Exact bytes/s also avoid rounding fractional megabytes at low rates.
	const bytesPerMegabit = 1_000_000 / 8
	rate := fmt.Sprintf("%dB", speed*bytesPerMegabit)
	return gost.LimiterConfig{Name: fmt.Sprint(id), Limits: []string{"$ " + rate + " " + rate}}
}
func (a *App) setLimiter(ctx context.Context, node, id, speed int64, sid string) error {
	cfg := limitConfig(id, speed)
	e := a.rpc(ctx, node, sid, "UpdateLimiters", gost.UpdateLimiterRequest{Limiter: cfg.Name, Data: cfg}, nil)
	var re *wire.RemoteError
	if wire.Missing(e) || errors.As(e, &re) && (re.Kind == "limiterMissing" || re.Message == "limiter "+cfg.Name+" not found") {
		e = a.rpc(ctx, node, sid, "AddLimiters", cfg, nil)
	}
	return e
}
func (c *Call) saveLimit(create bool) Result {
	b := c.Body
	if !create && b.Has("retry") {
		if len(b) != 2 || b["retry"] != true || b.I("id") <= 0 {
			return Fail("重试仅接受限速标识和重试指令")
		}
		id := b.I("id")
		_ = c.pushSpeed(c.Ctx, id, false)
		return c.limitResult(id, 0)
	}
	// Only a definite validation failure, before insertion or after a
	// rejected transaction, lets the client retire this create request ID.
	invalid := func(msg string, refresh bool) Result {
		if !create {
			return Fail(msg)
		}
		return Reply(-1, msg, Row{"createState": "rejected", "requestId": b.S("requestId"), "refreshTunnels": refresh})
	}
	if create && (input(b, "name") == "" || !validNumber(b, "speed", 1, math.MaxInt32)) {
		return invalid("请检查限速名称和速度", false)
	}
	tid, id := b.I("tunnelId"), b.I("id")
	var edit partialEdit
	if !create {
		var err error
		edit, err = readEdit(b, "id", "expectedTunnelId", "expectedTunnelName")
		if err != nil {
			return Failure(err)
		}
		if edit.changes.Has("name") {
			name, ok := edit.changes["name"].(string)
			if !ok {
				return Fail("无效的限速名称")
			}
			edit.changes["name"] = strings.TrimSpace(name)
		}
		for key, upper := range map[string]int64{"speed": math.MaxInt32, "tunnelId": math.MaxInt64} {
			if edit.changes.Has(key) {
				if !validNumber(edit.changes, key, 1, upper) {
					return Fail("请检查限速值和隧道")
				}
				edit.changes[key] = edit.changes.I(key)
			}
		}
		if edit.changes.Has("speed") {
			if !validNumber(b, "expectedTunnelId", 1, math.MaxInt64) {
				return Failure(editConflict("编辑页面版本"))
			}
			if edit.changes.Has("tunnelId") && !sameEditValue(edit.original["tunnelId"], b.I("expectedTunnelId")) {
				return Failure(editConflict("限速规则绑定的隧道"))
			}
		}
		if !c.speeds.claim(id) {
			return Fail("限速正在同步")
		}
		defer c.speeds.release(id)
	}
	var node, previous int64
	replay := false
	request := b.S("requestId")
	if request == "" {
		request = wire.ID()
	}
	if len(request) > 96 {
		return invalid("请求标识过长", false)
	}
	refreshTunnels := false
	digest := wire.Fingerprint("create-limit", []any{tid, input(b, "name"), b.I("speed"), b.S("tunnelName")})
	// Publish desired state before the RPC. Failed pushes remain visible and
	// are retried on reconnect, including cleanup at a prior owner.
	res := c.local(func(tx *sql.Tx) error {
		var prev, delta Row
		if create {
			_, e := tx.ExecContext(c.Ctx, `INSERT INTO operation_request(actor_id,kind,request_id,digest,result_id,created_at) VALUES(?,'limit',?,?,0,?) ON DUPLICATE KEY UPDATE request_id=request_id`, c.Actor.ID, request, digest, millis())
			if e != nil {
				return e
			}
			original, e := store.One(c.Ctx, tx, `SELECT digest,result_id FROM operation_request WHERE actor_id=? AND kind='limit' AND request_id=? FOR UPDATE`, c.Actor.ID, request)
			if e != nil {
				return e
			}
			if original.S("digest") != digest {
				return reject("同一请求标识的内容有变化，请核实原记录")
			}
			if id = original.I("result_id"); id > 0 {
				replay = true
				return nil
			}
		} else {
			var err error
			prev, err = store.One(c.Ctx, tx, "SELECT s.name,s.tunnel_id,s.speed,t.in_node_id FROM speed_limit s LEFT JOIN tunnel t ON t.id=s.tunnel_id WHERE s.id=? FOR UPDATE", id)
			if err != nil {
				return err
			}
			b, delta, err = edit.merge(Row{"name": prev.S("name"), "tunnelId": prev.I("tunnel_id"), "speed": prev.I("speed")},
				map[string]string{"name": "限速名称", "tunnelId": "限速隧道", "speed": "限速值"})
			if err != nil {
				return err
			}
			// A rate belongs to the tunnel seen when editing began. A move
			// already committed with the entire requested change is a safe replay.
			if edit.changes.Has("speed") && c.Body.I("expectedTunnelId") != prev.I("tunnel_id") {
				if len(delta) != 0 || edit.changes.I("tunnelId") != prev.I("tunnel_id") || edit.changes.I("speed") != prev.I("speed") {
					return editConflict("限速规则绑定的隧道")
				}
			}
			if input(b, "name") == "" || !validNumber(b, "speed", 1, math.MaxInt32) || !validNumber(b, "tunnelId", 1, math.MaxInt64) {
				return reject("请检查限速名称、速度和隧道")
			}
			if !delta.Has("speed") && !delta.Has("tunnelId") {
				// A rename must not republish a rate, even when sync is pending.
				replay = true
				if !delta.Has("name") {
					return nil
				}
				return store.Update(c.Ctx, tx, "speed_limit", Row{"name": b.S("name"), "updated_time": millis()}, "id=?", id)
			}
			tid = b.I("tunnelId")
		}
		t, e := store.One(c.Ctx, tx, "SELECT * FROM tunnel WHERE id=? LOCK IN SHARE MODE", tid)
		if e != nil {
			refreshTunnels = errors.Is(e, sql.ErrNoRows)
			return e
		}
		if !create && delta.Has("tunnelId") && c.Body.S("expectedTunnelName") != t.S("name") {
			return editConflict("隧道名称")
		}
		if create && t.S("name") != b.S("tunnelName") {
			refreshTunnels = true
			return reject("隧道名称已变化，请刷新")
		}
		node = t.I("in_node_id")
		v := Row{"name": input(b, "name"), "speed": b.I("speed"), "tunnel_id": tid, "tunnel_name": t.S("name"), "status": 0, "updated_time": millis()}
		if create {
			v["created_time"] = v["updated_time"]
			id, e = store.Insert(c.Ctx, tx, "speed_limit", v)
			if e != nil {
				return e
			}
			if e = wantLimiter(c.Ctx, tx, node, id, b.I("speed"), false); e != nil {
				return e
			}
			return store.RequireOne(c.Ctx, tx, `UPDATE operation_request SET result_id=? WHERE actor_id=? AND kind='limit' AND request_id=? AND result_id=0`, id, c.Actor.ID, request)
		}
		if prev.I("tunnel_id") != tid {
			if e = limitUnused(c.Ctx, tx, id); e != nil {
				return e
			}
			previous = prev.I("in_node_id")
			if previous > 0 && previous != node {
				if e = enqueueLimiter(c.Ctx, tx, previous, id); e != nil {
					return e
				}
			}
		}
		if _, e = tx.ExecContext(c.Ctx, "DELETE FROM limiter_cleanup WHERE node_id=? AND limiter_id=?", node, id); e != nil {
			return e
		}
		if previous > 0 && previous != node {
			if _, e = tx.ExecContext(c.Ctx, "DELETE FROM limiter_sync WHERE speed_id=? AND node_id=?", id, previous); e != nil {
				return e
			}
		}
		if !delta.Has("name") {
			delete(v, "name")
		}
		if !delta.Has("speed") {
			delete(v, "speed")
		}
		if !delta.Has("tunnelId") {
			delete(v, "tunnel_id")
			delete(v, "tunnel_name")
		}
		if e = wantLimiter(c.Ctx, tx, node, id, b.I("speed"), true); e != nil {
			return e
		}
		return store.Update(c.Ctx, tx, "speed_limit", v, "id=?", id)
	})
	if res.Code != 0 {
		if create && refreshTunnels {
			return invalid("隧道已变更，请重新选择", true)
		}
		return res
	}
	if !replay {
		if create {
			_ = c.pushSpeed(c.Ctx, id, false)
		} else {
			_ = c.pushClaimed(c.Ctx, id, false)
		}
	}
	return c.limitResult(id, previous)
}
func limitUnused(ctx context.Context, tx *sql.Tx, id int64) error {
	return forbid(ctx, tx, "限速仍被授权使用", "SELECT 1 FROM user_tunnel WHERE speed_id=?", id)
}
func enqueueLimiter(ctx context.Context, q store.Queryer, node, id int64) error {
	_, e := q.ExecContext(ctx, "INSERT INTO limiter_cleanup(node_id,limiter_id,version) VALUES(?,?,?) ON DUPLICATE KEY UPDATE version=VALUES(version)", node, id, wire.ID())
	return e
}
func deleteLimit(c *Call) Result {
	id := c.Body.I("id")
	if !c.speeds.claim(id) {
		return Fail("限速正在同步")
	}
	defer c.speeds.release(id)
	var node int64
	result := c.local(func(tx *sql.Tx) error {
		if e := limitUnused(c.Ctx, tx, id); e != nil {
			return e
		}
		r, e := store.One(c.Ctx, tx, "SELECT t.in_node_id FROM speed_limit s LEFT JOIN tunnel t ON t.id=s.tunnel_id WHERE s.id=?", id)
		if e != nil {
			return e
		}
		node = r.I("in_node_id")
		if node > 0 {
			if e = enqueueLimiter(c.Ctx, tx, node, id); e != nil {
				return e
			}
		}
		if _, e = tx.ExecContext(c.Ctx, "DELETE FROM limiter_sync WHERE speed_id=?", id); e != nil {
			return e
		}
		return store.RequireOne(c.Ctx, tx, "DELETE FROM speed_limit WHERE id=?", id)
	})
	if result.Code == 0 && node > 0 {
		if e := c.dropLimit(c.Ctx, node, id); e != nil {
			return Reply(1, "已删除，节点限速待清理", nil)
		}
	}
	return result
}
func (a *App) dropLimit(ctx context.Context, node, id int64) error {
	r, e := store.One(ctx, a.DB, "SELECT version FROM limiter_cleanup WHERE node_id=? AND limiter_id=?", node, id)
	if errors.Is(e, sql.ErrNoRows) {
		return nil
	}
	if e != nil {
		return e
	}
	used, e := exists(ctx, a.DB, "SELECT 1 FROM speed_limit s JOIN tunnel t ON t.id=s.tunnel_id WHERE s.id=? AND t.in_node_id=?", id, node)
	if e != nil {
		return e
	}
	if !used {
		err := a.rpc(ctx, node, "", "DeleteLimiters", gost.DeleteLimiterRequest{Limiter: fmt.Sprint(id)}, nil)
		var re *wire.RemoteError
		if err != nil && !wire.Missing(err) && (!errors.As(err, &re) || re.Message != fmt.Sprintf("limiter %d not found", id)) {
			return err
		}
	}
	_, e = a.DB.ExecContext(ctx, "DELETE FROM limiter_cleanup WHERE node_id=? AND limiter_id=? AND version=?", node, id, r.S("version"))
	return e
}
func (a *App) oldLimiters(ctx context.Context) error {
	rows, err := store.Rows(ctx, a.DB, "SELECT * FROM limiter_cleanup")
	if err != nil {
		return err
	}
	for _, r := range rows {
		id, node := r.I("limiter_id"), r.I("node_id")
		if a.online(node) && a.speeds.claim(id) {
			_ = a.dropLimit(ctx, node, id)
			a.speeds.release(id)
		}
	}
	return nil
}

func (c *Call) syncSpeed(id, expectedUserID int64, ids []int64) Result {
	grant, e := c.One("SELECT user_id,tunnel_id FROM user_tunnel WHERE id=? AND user_id=?", id, expectedUserID)
	if e != nil {
		return Failure(grantLookupError(e))
	}
	rs, e := c.Rows("SELECT id,name FROM forward WHERE user_id=? AND tunnel_id=? ORDER BY id", grant.I("user_id"), grant.I("tunnel_id"))
	if e != nil {
		return Failure(e)
	}
	names := map[int64]string{}
	order := []int64{}
	for _, f := range rs {
		names[f.I("id")] = f.S("name")
		order = append(order, f.I("id"))
	}
	if ids != nil {
		order = ids
	}
	ctx, cancel := context.WithTimeout(c.Ctx, 7*time.Second)
	defer cancel()
	shown := map[int64]string{}
	synced, pending, paused := []int64{}, []int64{}, []int64{}
	reasons := map[int64]string{}
	for _, fid := range order {
		name, ok := names[fid]
		if !ok {
			continue
		}
		delete(names, fid)
		shown[fid] = name
		reason := "节点未确认限速更新"
		if ctx.Err() == nil && c.rules.claim(fid) {
			f, err := store.One(ctx, c.DB, `SELECT f.status,f.effective_engine,o.token,g.speed_id FROM forward f JOIN user_tunnel g ON g.user_id=f.user_id AND g.tunnel_id=f.tunnel_id LEFT JOIN forward_operation o ON o.forward_id=f.id WHERE f.id=? AND g.id=?`, fid, id)
			if errors.Is(err, sql.ErrNoRows) || f.S("effective_engine") == "nftables" {
				c.rules.release(fid)
				continue
			}
			if err == nil && f["token"] == nil {
				if f.I("status") == 0 {
					paused = append(paused, fid)
					c.rules.release(fid)
					continue
				}
				if f.I("status") == 1 && c.refresh != nil && c.refresh(ctx, fid, "speed") == nil {
					synced = append(synced, fid)
					c.rules.release(fid)
					continue
				}
			} else if f["token"] != nil {
				reason = "规则变更待确认"
			}
			c.rules.release(fid)
		} else {
			reason = "配置操作繁忙或等待超时"
		}
		pending = append(pending, fid)
		reasons[fid] = reason
	}
	data := Row{"synced": synced, "pending": pending, "paused": paused, "ruleNames": shown, "reasons": reasons}
	if len(pending) > 0 {
		return Reply(1, "面板已保存，部分规则限速待同步", data)
	}
	return OK(data)
}

// A duplicate save can read back outstanding references. Only a new binding
// or the explicit retry endpoint may initiate a synchronization here.
func (c *Call) pendingSpeed(id int64) Result {
	rows, err := c.Rows(`SELECT f.id, f.name FROM user_tunnel g
 JOIN forward f ON f.user_id=g.user_id AND f.tunnel_id=g.tunnel_id
 JOIN tunnel t ON t.id=g.tunnel_id
 JOIN node_authority_sync s ON s.scope_kind='reference' AND s.scope_id=f.id AND s.node_id=t.in_node_id
 WHERE g.id=? AND f.status=1 AND f.effective_engine='gost' AND s.state='due' ORDER BY f.id`, id)
	if err != nil {
		return Failure(err)
	}
	if len(rows) == 0 {
		return OK(nil)
	}
	pending := make([]int64, 0, len(rows))
	names := map[int64]string{}
	for _, r := range rows {
		pending = append(pending, r.I("id"))
		names[r.I("id")] = r.S("name")
	}
	return Reply(1, "面板已保存，部分规则限速待同步", Row{"pending": pending, "ruleNames": names, "synced": []int64{}, "paused": []int64{}})
}
