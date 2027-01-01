package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/panel/internal/session"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

var restoredEngine = errors.New("已恢复原转发服务")

func (c *Call) newGostSwitch(tx *sql.Tx, kind string, old, goal Row) (string, error) {
	id := old.I("id")
	if old.I("status") != 0 && old.I("status") != 1 {
		return "", store.ErrConflict
	}
	rows, e := store.Rows(c.Ctx, tx, "SELECT DISTINCT node_id FROM engine_resource WHERE owner_kind=? AND owner_id=?", kind, id)
	if e != nil {
		return "", e
	}
	for _, r := range rows {
		if _, e = c.peer(r.I("node_id")); e != nil {
			return "", reject("原 nftables 节点离线或能力未核实，尚未停用原规则")
		}
	}
	if old.I("status") == 1 && len(rows) == 0 {
		return "", reject("缺少原引擎的资源记录，请先核实部署")
	}
	goal = goal.Copy()
	goal["status"] = old.I("status")
	goal["effective_engine"] = "gost"
	return engine.StartSwitch(c.Ctx, tx, nft.OwnerRef{Kind: kind, ID: id}, "gost", old.I("desired_rev"), goal)
}

func (c *Call) chainToGost(mode string, old, next Row) Result {
	ctx, id := c.Ctx, old.I("id")
	if old.S("effective_engine") != "nftables" || next.S("chain_engine") != "gost" {
		return Fail("当前引擎状态待核实")
	}
	delete(next, "pending_operation")
	next["effective_engine"] = "gost"
	res := c.local(func(tx *sql.Tx) error {
		if e := c.lockChainChange(tx, mode, old); e != nil {
			return e
		}
		before, e := definition(ctx, tx, old)
		if e != nil {
			return e
		}
		d, e := definition(ctx, tx, next)
		if e != nil {
			return e
		}
		if e = c.checkMembers(ctx, tx, d); e != nil {
			return e
		}
		if _, e = chainDeadline(ctx, tx, next.I("user_id")); e != nil {
			return e
		}
		next["selected_path_index"] = route.Remap(before, d)
		taken, e := prepareChain(ctx, tx, &d, old)
		if e != nil {
			return e
		}
		if e = c.confirmChainReview(tx, mode, old, d); e != nil {
			return e
		}

		previous, e := route.Load(before)
		if e != nil {
			return reject("原链路探测端口待核实")
		}
		// The nftables companion TCP listeners are real sockets. They
		// stay alive until retirement, including while GOST is prepared.
		probes := occupied{}
		for _, ep := range previous.Endpoints {
			probes.add(ep.ID, int64(ep.Probe))
		}
		l, e := allocateChainPorts(d, taken, previousPorts(old, false), probes)
		if e != nil {
			return e
		}
		task, e := c.newGostSwitch(tx, "chain", old, next)
		if e != nil {
			return e
		}
		if e = reserveChain(ctx, tx, next, task); e != nil {
			return e
		}
		if e = createJournal(ctx, tx, id, "switch-gost", l.Resources(), old); e != nil {
			return e
		}
		if c.managed {
			for _, k := range []string{"status", "desired_rev", "confirmed_rev", "policy_epoch"} {
				l.Rule[k] = old.I(k)
			}
			plan, e := c.planChain(ctx, tx, l, "edit")
			if e != nil {
				return e
			}
			plan.Switch = task
			if e = saveChainPlan(ctx, tx, id, "switch-gost", old, plan); e != nil {
				return e
			}
			return store.RequireOne(ctx, tx, "UPDATE forward_chain SET status=IF(status=0,0,-3) WHERE id=?", id)
		}
		return store.RequireOne(ctx, tx, "UPDATE forward_chain SET status=0 WHERE id=?", id)
	})
	if res.Code != 0 {
		return res
	}
	c.routes.forget(id)
	return c.runSwitch("chain", id)
}

const switchToGostBudget = 25 * time.Second

func (c *Call) runSwitch(kind string, id int64) Result {
	// The journal survives a browser disconnect. Do not run past the HTTP
	// deadline if earlier checks or the initial transaction consumed the budget.
	deadline := time.Now().Add(switchToGostBudget)
	if end, ok := c.Ctx.Deadline(); ok && end.Add(-time.Second).Before(deadline) {
		deadline = end.Add(-time.Second)
	}
	ctx, cancel := context.WithDeadline(c.ctx, deadline)
	defer cancel()
	o := nft.OwnerRef{Kind: kind, ID: id}
	err := c.resumeToGost(ctx, o)
	if errors.Is(err, engine.ErrDraining) {
		// Most active connections only need one final counter upload.
		// Keep long drains out of the request path.
		select {
		case <-ctx.Done():
		case <-time.After(450 * time.Millisecond):
			err = c.resumeToGost(ctx, o)
		}
	}
	if errors.Is(err, wire.ErrListen) {
		return Fail("GOST 监听失败，已恢复原配置，请检查节点端口占用")
	}
	if errors.Is(err, restoredEngine) {
		return Fail("未能切换到 GOST，已恢复原配置")
	}
	if err != nil {
		return Reply(202, "切换正在等待核实，请查看引擎进度", Row{"pending": true, "id": id})
	}
	if kind == "chain" {
		return chainResult(c, id)
	}
	return OK(nil)
}

func finishToGost(ctx context.Context, tx *sql.Tx, kind string, owner Row, p *publication) error {
	id, rev := owner.I("id"), owner.I("desired_rev")
	t, e := engine.LoadSwitch(ctx, tx, nft.OwnerRef{Kind: kind, ID: id})
	if e != nil || t.Target != "gost" || t.Phase != "DEPLOYING_GOST" || t.Revision != rev {
		return store.ErrConflict
	}
	if p != nil {
		if t.ID != p.Switch || p.Revision <= rev || p.Transition != "held" && p.Transition != "editPaused" {
			return store.ErrConflict
		}
		if e = engine.RetirePrevious(ctx, tx, t.Owner, t.ID, "", owner.I("confirmed_rev"), p.Revision, millis()); e != nil {
			return e
		}
		if _, e = tx.ExecContext(ctx, "UPDATE engine_operation SET phase='DONE',updated_at=? WHERE owner_kind=? AND owner_id=? AND phase='CONFIRMED' AND rev<?", millis(), kind, id, p.Revision); e != nil {
			return e
		}
		if e = engine.FinishSwitch(ctx, tx, t.ID, "SUCCEEDED", p.Revision); e != nil {
			return e
		}
		return releaseSwitchedPorts(ctx, tx, t.Owner)
	}
	if e = forbid(ctx, tx, "节点回收未完成", "SELECT 1 FROM engine_resource WHERE owner_kind=? AND owner_id=?", kind, id); e != nil {
		return e
	}
	return engine.FinishSwitch(ctx, tx, t.ID, "SUCCEEDED", rev)
}

func cancelSwitch(ctx context.Context, tx *sql.Tx, kind string, id int64) error {
	_, e := tx.ExecContext(ctx, `UPDATE engine_switch SET phase='CANCELLED',finished_at=?,updated_at=?,node_details=JSON_REMOVE(node_details,'$.goal','$.waiting') WHERE owner_kind=? AND owner_id=? AND finished_at IS NULL`, millis(), millis(), kind, id)
	return e
}

func (a *App) resumeToGost(ctx context.Context, o nft.OwnerRef) error {
	t, e := engine.LoadSwitch(ctx, a.DB, o)
	if e != nil {
		return e
	}
	goal := t.Details.Goal
	if t.Target != "gost" || goal.I("id") != o.ID || goal.S("effective_engine") != "gost" {
		return store.ErrConflict
	}
	if a.managed {
		return a.resumeManagedSwitch(ctx, t)
	}
	resume := t.Phase != "RETIRING_NFT"
	if !resume {
		if e = a.retireResources(ctx, o, true, t); e != nil {
			return e
		}
	}
	if t.Phase == "RESTORING_NFT" {
		if millis()-t.Updated < 15000 {
			return engine.ErrEvidence
		}
		return a.restoreNft(ctx, t)
	}
	if t.Phase != "DEPLOYING_GOST" {
		return store.ErrConflict
	}
	if o.Kind == "chain" {
		return a.openGostChain(ctx, t, resume)
	}
	return a.openGostForward(ctx, t, resume)
}

func (a *App) openGostForward(ctx context.Context, t *engine.Transition, resume bool) error {
	goal, id := t.Details.Goal, t.Owner.ID
	op, e := store.One(ctx, a.DB, "SELECT * FROM forward_operation WHERE forward_id=? AND operation_type='deploy' AND engine_op_id=?", id, t.ID)
	if e != nil {
		return e
	}
	src, e := store.One(ctx, a.DB, "SELECT * FROM forward WHERE id=? AND status=-3 AND desired_rev=?", id, t.Revision)
	if e != nil {
		return e
	}
	old, e := loadSpec(ctx, a.DB, src, nil, false)
	if e != nil {
		return e
	}
	next, e := loadSpec(ctx, a.DB, goal, old.Owner, false)
	if e != nil {
		return e
	}
	d := deployment{Old: old, Next: next, Mode: "edit", Token: op.S("token"), PreviousStatus: goal.I("status")}
	dest := endpoint{op.I("new_entry"), op.I("new_exit"), op.S("new_name")}
	if resume {
		if e = a.dropEnd(ctx, dest, false); e != nil {
			return e
		}
	}
	if dest != next.end() || !a.validChange(ctx, d, next) {
		return a.denySwitch(ctx, t)
	}
	if goal.I("status") == 1 {
		if e = a.writeGost(ctx, next, true); e != nil {
			return a.gostFailed(ctx, t, e)
		}
	}
	if e = a.finishGost(ctx, d, next, goal.I("status")); e != nil {
		// Never tear down a listener on an ambiguous database commit.
		if ok, x := exists(ctx, a.DB, "SELECT 1 FROM forward WHERE id=? AND status=? AND desired_rev=? AND effective_engine='gost'", id, goal.I("status"), t.Revision); x == nil && ok {
			return nil
		}
		if !a.validChange(ctx, d, next) {
			return a.denySwitch(ctx, t)
		}
		return e
	}
	return nil
}
func (a *App) openGostChain(ctx context.Context, t *engine.Transition, resume bool) error {
	goal, id := t.Details.Goal, t.Owner.ID
	l, e := loadLayout(ctx, a.DB, goal)
	if e != nil || l.NFT {
		return store.ErrConflict
	}
	if _, e = chainDeadline(ctx, a.DB, goal.I("user_id")); e != nil {
		return e
	}
	if e = a.checkMembers(ctx, a.DB, l.Definition); e != nil {
		return e
	}
	if resume {
		if !a.drainChain(ctx, id, false) {
			return session.ErrUnknown
		}
		if e = a.recordChain(ctx, l); e != nil {
			return e
		}
	}
	if e = a.pushChain(ctx, l, nil); e != nil {
		return a.gostFailed(ctx, t, e)
	}
	e = a.DB.Tx(ctx, func(tx *sql.Tx) error {
		if _, err := chainDeadline(ctx, tx, goal.I("user_id")); err != nil {
			return err
		}
		r, err := store.One(ctx, tx, "SELECT * FROM forward_chain WHERE id=? AND status=0 AND desired_rev=? FOR UPDATE", id, t.Revision)
		if err != nil {
			return err
		}
		data := chainData(goal)
		for _, k := range []string{"policy_epoch", "desired_rev", "confirmed_rev"} {
			delete(data, k)
		}
		data["updated_time"] = max(r.I("updated_time")+1, millis())
		if err = finishToGost(ctx, tx, "chain", r, nil); err != nil {
			return err
		}
		if err = store.Update(ctx, tx, "forward_chain", data, "id=?", id); err != nil {
			return err
		}
		return finishJournal(ctx, tx, id, "switch-gost", false)
	})
	if e == nil {
		a.routes.forget(id)
		if goal.I("status") == 1 {
			a.routes.submit(id, false)
		}
	}
	return e
}
