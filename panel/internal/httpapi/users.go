package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/auth"
	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
)

func limits(r Row) (Row, error) {
	if !validNumber(r, "flow", 0, math.MaxInt64) || !validNumber(r, "num", 0, math.MaxInt32) || !validNumber(r, "expTime", 0, math.MaxInt64) || !validNumber(r, "flowResetTime", 0, 31) {
		return nil, reject("请检查流量、转发数量、到期时间或重置日")
	}
	v := Row{"flow": r.I("flow"), "num": r.I("num"), "exp_time": r.I("expTime"), "flow_reset_time": r.I("flowResetTime")}
	if r["status"] != nil {
		if !validNumber(r, "status", 0, 1) {
			return nil, reject("无效状态")
		}
		v["status"] = r.I("status")
	}
	return v, nil
}
func newUserInput(r Row) (Row, error) {
	v, e := limits(r)
	if e != nil {
		return nil, e
	}
	name, nameOK := r["user"].(string)
	pass, passOK := r["pwd"].(string)
	if !nameOK || !passOK {
		return nil, reject("请填写用户名和密码")
	}
	if err := auth.ValidateNewUsername(name); err != nil {
		return nil, reject("%s", err)
	}
	if err := auth.ValidateNewPassword(pass); err != nil {
		return nil, reject("%s", err)
	}
	v["user"] = name
	v["updated_time"] = millis()
	v["pwd"] = auth.Hash(pass)
	return v, nil
}
func listUsers(c *Call) Result {
	rows, e := c.Rows("SELECT id,user,role_id,exp_time,status,flow,in_flow,out_flow,num,flow_reset_time,created_time,updated_time FROM user WHERE role_id<>0 ORDER BY id")
	return listed(rows, e)
}
func createUser(c *Call) Result {
	v, err := newUserInput(c.Body)
	if err != nil {
		return Failure(err)
	}
	v["role_id"] = 1
	v["created_time"] = v["updated_time"]
	if !v.Has("status") {
		v["status"] = 1
	}
	v["settled_period"] = billing.Baseline(time.Now(), v.I("flow_reset_time"))
	return c.local(func(tx *sql.Tx) error {
		_, err := billing.CreateSubject(c.Ctx, tx, v, millis())
		if store.Duplicate(err) {
			return reject("用户名已存在")
		}
		return err
	})
}
func saveLimits(l *billing.Ledger, r, delta Row) error {
	var nextDay *int64
	if delta.Has("flow_reset_time") {
		day := delta.I("flow_reset_time")
		nextDay = &day
	}
	if err := l.Settle(r, nextDay); err != nil {
		return err
	}
	if err := l.Apply(r, delta, false); err != nil {
		return err
	}
	if !billing.Valid(r, l.Now.UnixMilli()) {
		return l.Block(r)
	}
	return nil
}
func updateUser(c *Call) Result { return c.editAccount(billing.User) }

const grantConflict editConflict = "授权记录或归属"

func expectedGrantOwner(body Row) (int64, error) {
	if !validNumber(body, "expectedUserId", 1, math.MaxInt64) {
		return 0, grantConflict
	}
	return body.I("expectedUserId"), nil
}

func grantLookupError(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return grantConflict
	}
	return err
}

// Lock the selected user first. Ledger.Grant matches both user_id and the
// original grant id, even after the same tunnel has been granted again.
func grantLock(ctx context.Context, tx *sql.Tx, id, expectedUserID int64) (*billing.Ledger, Row, error) {
	l, err := billing.Lock(ctx, tx, expectedUserID)
	if err != nil {
		return nil, nil, grantLookupError(err)
	}
	g, err := l.Grant(id)
	return l, g, grantLookupError(err)
}

func reset(c *Call) Result {
	var req struct{ ID, Type int64 }
	if c.Decode(&req) != nil || req.ID <= 0 || (req.Type != 1 && req.Type != 2) {
		return Fail("无效的重置对象或类型")
	}
	id, user := req.ID, req.Type == 1
	var owner int64
	if !user {
		var err error
		owner, err = expectedGrantOwner(c.Body)
		if err != nil {
			return Failure(err)
		}
		// Inspect node counters only for the selected user's grant. Recheck under lock below.
		if _, err = c.One("SELECT id FROM user_tunnel WHERE id=? AND user_id=?", id, owner); err != nil {
			return Failure(grantLookupError(err))
		}
	}
	positions, e := c.resetPositions(id, user)
	if e != nil {
		return Failure(e)
	}
	return c.local(func(tx *sql.Tx) error {
		var l *billing.Ledger
		var r Row
		var e error
		if user {
			l, e = billing.Lock(c.Ctx, tx, id)
			if e != nil {
				return e
			}
			r = l.Owner
		} else {
			l, r, e = grantLock(c.Ctx, tx, id, owner)
			if e != nil {
				return e
			}
		}
		err := l.Clear(r, c.Actor.ID, positions)
		if errors.Is(err, billing.ErrResetClock) {
			return reject(err.Error())
		}
		return err
	})
}

const grantView = `SELECT g.id,g.user_id,g.tunnel_id,g.flow,g.in_flow,g.out_flow,g.num,g.flow_reset_time,g.exp_time,g.speed_id,g.status,t.name AS tunnel_name,t.type AS tunnel_type,t.flow AS tunnel_flow,t.in_ip,t.protocol,s.name AS speed_limit_name,s.speed`
const grantJoin = ` FROM user_tunnel g LEFT JOIN tunnel t ON t.id=g.tunnel_id LEFT JOIN speed_limit s ON s.id=g.speed_id WHERE g.user_id=? ORDER BY g.id`

func listGrants(c *Call) Result {
	return listed(c.Rows(grantView+",t.out_ip,t.type"+grantJoin, c.Body.I("userId")))
}
func userPackage(c *Call) Result {
	id := c.Actor.ID
	u, e := c.One("SELECT id,user,status,flow,in_flow,out_flow,num,exp_time,flow_reset_time,created_time,updated_time FROM user WHERE id=?", id)
	if e != nil {
		return Failure(e)
	}
	permissions, e := c.Rows(grantView+grantJoin, id)
	if e != nil {
		return Failure(e)
	}
	forwards, e := c.Rows(`SELECT f.id,f.name,f.tunnel_id,t.name AS tunnel_name,t.in_ip,f.in_port,f.remote_addr,f.in_flow,f.out_flow,f.status,f.created_time FROM forward f LEFT JOIN tunnel t ON t.id=f.tunnel_id WHERE f.user_id=? ORDER BY f.created_time DESC`, id)
	if e != nil {
		return Failure(e)
	}
	const unit = 3600000
	hour := millis() / unit
	// Legacy samples can have a millisecond offset or duplicate rows.
	// Keep their last displayed value, then prefer an actual v2 posting.
	rows, e := c.Rows(`SELECT id,user_id,flow,total_flow,created_time FROM statistics_flow
 WHERE user_id=? AND created_time>=? AND created_time<? ORDER BY source_version,id`, id, (hour-23)*unit, (hour+1)*unit)
	if e != nil {
		return Failure(e)
	}
	samples := make([]Row, 24)
	for _, r := range rows {
		samples[r.I("created_time")/unit-hour+23] = r.View()
	}
	for i, r := range samples {
		if r == nil {
			r = Row{"userId": id, "flow": 0, "totalFlow": 0}
			samples[i] = r
		}
		end := (hour + int64(i) - 23) * unit
		r["createdTime"] = end
		r["time"] = time.UnixMilli(end).In(billing.Zone).Format("15:04")
	}
	u["flowUnlimited"], u["numUnlimited"] = c.Admin(), c.Admin()
	for _, grant := range permissions {
		grant["flowUnlimited"], grant["numUnlimited"] = false, false
	}
	return OK(Row{"userInfo": u.View(), "tunnelPermissions": views(permissions), "forwards": views(forwards), "statisticsFlows": samples})
}

func checkSpeed(ctx context.Context, tx *sql.Tx, v, body Row, tid int64) error {
	v["speed_id"] = nil
	if body["speedId"] == nil {
		return nil
	}
	if !validNumber(body, "speedId", 1, math.MaxInt32) {
		return reject("无效限速")
	}
	ok, e := exists(ctx, tx, "SELECT 1 FROM speed_limit WHERE id=? AND tunnel_id=?", body.I("speedId"), tid)
	if e != nil {
		return e
	}
	if !ok {
		return reject("限速不存在或不属于此隧道，请更换或清除")
	}
	v["speed_id"] = body.I("speedId")
	return nil
}
func assign(c *Call) Result {
	v, e := limits(c.Body)
	if e != nil {
		return Failure(e)
	}
	uid, tid := c.Body.I("userId"), c.Body.I("tunnelId")
	v["user_id"] = uid
	v["tunnel_id"] = tid
	v["status"] = 1
	return c.local(func(tx *sql.Tx) error {
		l, err := billing.Lock(c.Ctx, tx, uid)
		if err != nil {
			return err
		}
		if l.Owner.I("role_id") == 0 {
			return reject("管理员无需授权")
		}
		if _, err = store.One(c.Ctx, tx, "SELECT id FROM tunnel WHERE id=?", tid); err != nil {
			return err
		}
		if err = forbid(c.Ctx, tx, "该隧道已授权", "SELECT 1 FROM user_tunnel WHERE user_id=? AND tunnel_id=?", uid, tid); err != nil {
			return err
		}
		if err = checkSpeed(c.Ctx, tx, v, c.Body, tid); err != nil {
			return err
		}
		v["settled_period"] = billing.Baseline(l.Now, v.I("flow_reset_time"))
		id, err := billing.CreateSubject(c.Ctx, tx, v, l.Now.UnixMilli())
		if err != nil {
			return err
		}
		v["id"] = id
		return l.Plan(v, nil, false)
	})
}
func updateGrant(c *Call) Result { return c.editAccount(billing.Grant) }

func (c *Call) changeSpeed(tx *sql.Tx, l *billing.Ledger, g, v, changes Row) error {
	if err := checkSpeed(c.Ctx, tx, v, changes, g.I("tunnel_id")); err != nil {
		return err
	}
	if v["speed_id"] != nil {
		if err := forbid(c.Ctx, tx, "该授权包含 nftables 规则，请先迁回 GOST 再绑定限速", `SELECT 1 FROM forward f LEFT JOIN forward_operation o ON o.forward_id=f.id WHERE user_id=? AND (f.tunnel_id=? OR o.target_tunnel=?) AND (f.effective_engine='nftables' OR f.forward_engine='nftables' OR o.engine_op_id IS NOT NULL)`, g.I("user_id"), g.I("tunnel_id"), g.I("tunnel_id")); err != nil {
			return err
		}
	}

	if err := referenceTasks(c.Ctx, tx, g); err != nil {
		return err
	}
	return l.SpeedChanged(g)
}

func deleteUser(c *Call) Result {
	uid := c.Body.I("id")
	var revoked revocation
	res := c.local(func(tx *sql.Tx) error {
		l, err := billing.Lock(c.Ctx, tx, uid)
		if err != nil {
			return err
		}
		if l.Owner.I("role_id") == 0 {
			return reject("不能删除管理员")
		}
		if err = revoked.detachOwner(c, l, 0); err != nil {
			return err
		}
		if err = l.Suspend(l.Owner, true); err != nil {
			return err
		}
		for _, q := range []string{"DELETE FROM user_tunnel WHERE user_id=?", "DELETE FROM statistics_flow WHERE user_id=?"} {
			if _, err = tx.ExecContext(c.Ctx, q, uid); err != nil {
				return err
			}
		}
		return store.RequireOne(c.Ctx, tx, "DELETE FROM user WHERE id=? AND role_id<>0", uid)
	})
	return revoked.reply(c, res, "用户已删除", "user_id", uid)
}
func removeGrant(c *Call) Result {
	owner, err := expectedGrantOwner(c.Body)
	if err != nil {
		return Failure(err)
	}
	var revoked revocation
	res := c.local(func(tx *sql.Tx) error {
		l, g, err := grantLock(c.Ctx, tx, c.Body.I("id"), owner)
		if err != nil {
			return err
		}
		if err = revoked.detachOwner(c, l, g.I("tunnel_id")); err != nil {
			return err
		}
		if err = l.Suspend(g, true); err != nil {
			return err
		}
		return store.RequireOne(c.Ctx, tx, "DELETE FROM user_tunnel WHERE id=?", g.I("id"))
	})
	return revoked.reply(c, res, "隧道授权已撤销", "grant_id", c.Body.I("id"))
}

type revocation struct {
	detached []any
}

func (v *revocation) detachOwner(c *Call, l *billing.Ledger, tid int64) error {
	sqlText := "SELECT * FROM forward WHERE user_id=?"
	args := []any{l.Owner.I("id")}
	if tid != 0 {
		sqlText += " AND tunnel_id=?"
		args = append(args, tid)
		if _, err := l.Tx.ExecContext(l.Ctx, `UPDATE forward SET status=-2 WHERE user_id=? AND status IN (-3,-1) AND id IN (SELECT forward_id FROM forward_operation WHERE target_tunnel=?)`, l.Owner.I("id"), tid); err != nil {
			return err
		}
	}
	rows, err := store.Rows(l.Ctx, l.Tx, sqlText+" ORDER BY id FOR UPDATE", args...)
	if err != nil {
		return err
	}
	for _, r := range rows {
		if c.rules.busy(r.I("id")) {
			// The switch journal retains the candidate listeners if revocation races activation.
			busySwitch, err := exists(l.Ctx, l.Tx, "SELECT 1 FROM engine_switch WHERE owner_kind='forward' AND owner_id=? AND finished_at IS NULL", r.I("id"))
			if err != nil {
				return err
			}
			if !busySwitch {
				return reject("规则「%s」正在变更，请稍后重试", r.S("name"))
			}
		}
		if err = c.detach(l.Tx, r, nil); err != nil {
			return err
		}
		v.detached = append(v.detached, r.I("id"))
	}
	return nil
}

func retrySpeed(c *Call) Result {
	var req struct {
		ID      int64
		RuleIDs []int64
	}
	if c.Decode(&req) != nil || req.ID <= 0 || len(req.RuleIDs) > 4000 {
		return Fail("无效的重试参数")
	}
	owner, err := expectedGrantOwner(c.Body)
	if err != nil {
		return Failure(err)
	}
	return c.syncSpeed(req.ID, owner, req.RuleIDs)
}

// The transaction has already revoked access. Wait for evidence outside
// the account and configuration locks. A timeout must never cause a retry
// of a committed deletion, or be mistaken for proof that traffic stopped.
func (v *revocation) reply(c *Call, result Result, label, subject string, id int64) Result {
	if result.Code != 0 {
		return result
	}
	c.leases.changed()
	ctx, cancel := context.WithTimeout(c.Ctx, 2*time.Second)
	defer cancel()
	// An earlier grant can still own a drain on a rule that now uses a
	// different tunnel. For detached rules cover all engines and candidates.
	query := `SELECT COALESCE(MAX(pending),0) AS stopping,COUNT(*) AS cleanup FROM (
 SELECT ` + awaitingStop + ` AS pending FROM forward_operation o WHERE o.forward_id IN ` + store.In(len(v.detached)) + `
 UNION ALL
 SELECT (blocked_at IS NULL OR planned_until<>0) FROM resource_authority
 WHERE ` + store.Ident(subject) + `=? AND owner_kind='forward' AND purpose<>'retired') AS affected`
	args := append(v.detached, id)
	tick := time.NewTicker(125 * time.Millisecond)
	defer tick.Stop()
	stopping, cleanup := true, true
	for ctx.Err() == nil {
		r, err := store.One(ctx, c.DB, query, args...)
		if err != nil {
			break
		}
		stopping, cleanup = r.Bool("stopping"), r.I("cleanup") != 0
		if !stopping {
			break
		}
		select {
		case <-ctx.Done():
		case <-tick.C:
		}
	}
	if stopping {
		label += "，仍在等待节点确认停流"
	} else if cleanup || len(v.detached) > 0 {
		label += "，相关流量已停止"
	}
	if cleanup && len(v.detached) > 0 {
		label += "。资源清理进度见转发管理的「节点清理记录」"
	} else if cleanup {
		label += "。旧资源清理待确认"
	}
	return Reply(0, label, Row{"stopPending": stopping, "cleanupPending": cleanup})
}
