package httpapi

import (
	"context"
	"database/sql"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/panel/internal/session"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
)

func (a *App) chainRoutes() {
	a.routes = newMonitor(a)
	a.chainInventory = a.checkChainInventory
	for path, h := range map[string]Handler{
		"list": listChains, "update-order": reorderChains, "topology": topology, "probe": manualProbe,
		"create": func(c *Call) Result { return c.changeChain("create") },
		"update": func(c *Call) Result { return c.changeChain("edit") },
		"delete": func(c *Call) Result { return c.changeChain("delete") },
		"set-status": func(c *Call) Result {
			if !validNumber(c.Body, "status", 0, 1) {
				return Fail("状态值无效")
			}
			if c.Body.I("status") == 0 {
				return c.changeChain("pause")
			}
			return c.changeChain("resume")
		},
	} {
		a.route("POST", "forward-chain/"+path, Admin, h)
	}
}
func listChains(c *Call) Result {
	if _, err := c.DB.ExecContext(c.Ctx, "UPDATE forward_chain SET user_id=? WHERE user_id IS NULL", c.Actor.ID); err != nil {
		return Failure(err)
	}
	rows, e := c.Rows(`SELECT c.*,u.user AS user_name,j.kind AS pending_operation,j.resources AS pending_resources
 FROM forward_chain c LEFT JOIN chain_cleanup j ON j.chain_id=c.id LEFT JOIN user u ON u.id=c.user_id
 ORDER BY c.sort_order,c.id DESC`)
	if e != nil {
		return Failure(e)
	}
	for _, r := range rows {
		r["edit_version"] = chainEditVersion(r)
		r["topology_summary"], r["manual_probe"] = c.routes.summary(r)
		if r.I("status") == 1 && r["pending_operation"] == nil && (r.S("strategy") == "round" || r.S("strategy") == "rand") {
			r["last_business_target"] = nullString(c.reportedTarget(r, false))
		}
	}
	if c.listEngine != nil {
		if err := c.listEngine(c, "chain", rows); err != nil {
			return Failure(err)
		}
	}
	if e = c.projectRules(c.Ctx, "chain", rows, true); e != nil {
		return Failure(e)
	}
	return OK(views(rows))
}
func reorderChains(c *Call) Result {
	var req struct{ IDs []int64 }
	if c.Decode(&req) != nil || len(req.IDs) == 0 {
		return Fail("缺少排序数据")
	}
	return c.local(func(tx *sql.Tx) error {
		rows, e := store.Rows(c.Ctx, tx, "SELECT id FROM forward_chain ORDER BY id FOR UPDATE")
		if e != nil {
			return e
		}
		ids := map[int64]bool{}
		for _, r := range rows {
			ids[r.I("id")] = true
		}
		if len(ids) != len(req.IDs) {
			return reject("转发链列表已变更，请刷新后重试")
		}
		for n, id := range req.IDs {
			if !ids[id] {
				return reject("转发链排序数据无效")
			}
			delete(ids, id)
			if err := store.RequireOne(c.Ctx, tx, "UPDATE forward_chain SET sort_order=? WHERE id=?", n, id); err != nil {
				return err
			}
		}
		return nil
	})
}
func (a *App) chain(ctx context.Context, id int64) (Row, error) {
	return store.One(ctx, a.DB, `SELECT c.*,j.kind AS pending_operation FROM forward_chain c LEFT JOIN chain_cleanup j ON j.chain_id=c.id WHERE c.id=?`, id)
}
func (c *Call) changeChain(mode string) Result {
	if mode == "create" {
		if r := c.startCreate("chain"); r != nil {
			return *r
		}
	}
	if c.Body.Bool("preview") && mode != "edit" {
		return Fail("仅支持预览编辑")
	}
	id := c.Body.I("id")
	var old, next Row
	var e error
	if mode != "create" {
		if id <= 0 {
			return Fail("请选择转发链")
		}
		if !c.chains.claimEdit(c.Ctx, id) {
			if mode == "pause" || mode == "delete" {
				return c.interruptRecovery("chain", mode)
			}
			return Reply(409, "转发链正在变更，请稍后重试", nil)
		}
		c.editGuard = &c.chains
		defer func() {
			if c.editGuard != nil {
				c.editGuard.release(id)
			}
		}()
		old, e = c.chain(c.Ctx, id)
		if e != nil {
			return Failure(e)
		}
		if mode == "edit" {
			if e := c.checkEdit("转发链配置", chainEditVersion(old)); e != nil {
				return Failure(e)
			}
		}
		if old.S("pending_operation") != "" {
			if c.managed && !isNFTChain(old) && (mode == "pause" || mode == "delete") {
				return c.interruptRecovery("chain", mode)
			}
			if c.nftChain != nil && (isNFTChain(old) || old.S("pending_operation") == "nft-deploy") && (mode == "delete" || mode == "pause") {
				return c.nftChain(c, mode, old, old.Copy())
			}
			// Only an intent actually recorded for this request can return 202.
			if (mode == "pause" || mode == "delete") && old.S("pending_operation") == mode {
				return Reply(202, "已提交，正在等待节点确认", nil)
			}
			return Reply(409, "转发链仍在协调资源，本次操作未提交，请稍后重试", nil)
		}
		if mode == "pause" && old.I("status") == 0 {
			result := c.persistPause("chain", old)
			if result.Code != 0 {
				return result
			}
			return chainResult(c, id)
		}
		if mode == "resume" && old.I("status") == 1 {
			return OK(old.View())
		}
		next = old.Copy()
	} else {
		id = 0
		next = Row{"status": 1, "effective_engine": "gost", "desired_rev": 0, "confirmed_rev": 0, "policy_epoch": 0, "in_flow": 0, "out_flow": 0, "selected_path_index": 0, "user_id": c.Actor.ID, "created_time": millis(), "paths_json": "[]", "endpoint_ports_json": "{}"}
	}
	if mode == "edit" || mode == "create" {
		data, err := c.chainProposal(old)
		if err != nil {
			return Failure(err)
		}
		if mode == "create" {

			c.identifyCreate(data)
		}
		if sameChain(old, data) {
			review := chainDisplayReview(old, data)
			if c.Body.Bool("preview") {
				return OK(Row{"impact": review})
			}
			rename := old.S("name") != data.S("name")
			updated := max(millis(), old.I("updated_time")+1)
			res := c.local(func(tx *sql.Tx) error {
				if e := c.lockChainChange(tx, mode, old); e != nil {
					return e
				}
				if e := c.recheck(review); e != nil || !rename {
					return e
				}
				return store.RequireOne(c.Ctx, tx, "UPDATE forward_chain SET name=?,updated_time=? WHERE id=? AND updated_time=?", data.S("name"), updated, id, old.I("updated_time"))
			})
			if res.Code != 0 {
				return res
			}
			if rename {
				c.routes.renamed(old, updated)
			}
			return chainResult(c, id)
		}
		delete(next, "in_port")
		for k, v := range data {
			next[k] = v
		}
	}
	if c.Body.Bool("preview") {
		return c.previewChain(old, next)
	}
	if mode == "pause" {
		next["status"] = 0
	}
	if mode == "resume" {
		next["status"] = 1
	}
	next["updated_time"] = max(millis(), old.I("updated_time")+1)
	next["last_probe_time"] = 0
	if isNFTChain(next) || isNFTChain(old) {
		if c.nftChain == nil {
			return Fail("全链路 nftables 尚未就绪")
		}
		return c.nftChain(c, mode, old, next)
	}
	if mode == "delete" || mode == "pause" {
		return c.endChain(old, mode)
	}
	var claimed bool
	defer func() {
		if claimed {
			c.chains.release(id)
		}
	}()
	var plan route.Layout
	var pub *publication
	res := c.local(func(tx *sql.Tx) error {
		if found, e := c.claimCreate(tx); found || e != nil {
			return e
		}
		if old != nil {
			if e := c.lockChainChange(tx, mode, old); e != nil {
				return e
			}
			if e = c.takeReplacement(tx, chainOwner(id)); e != nil {
				return e
			}
			before, err := definition(c.Ctx, tx, old)
			if err != nil {
				return err
			}
			if e = c.checkMembers(c.Ctx, tx, before); e != nil {
				return e
			}
			current, err := route.Define(next, nil)
			if err != nil {
				return reject("%s", err)
			}
			next["selected_path_index"] = route.Remap(before, current)
		}
		d, e := definition(c.Ctx, tx, next)
		if e != nil {
			return e
		}
		if e = c.checkMembers(c.Ctx, tx, d); e != nil {
			return e
		}
		u, e := prepareChain(c.Ctx, tx, &d, old)
		if e != nil {
			return e
		}
		if e = c.confirmChainReview(tx, mode, old, d); e != nil {
			return e
		}

		if id == 0 {
			id, e = c.stageRule(tx, "forward_chain", next)
			if e != nil {
				return e
			}
			if !c.chains.claimEdit(c.Ctx, id) {
				return store.ErrConflict
			}
			claimed = true
			next["id"] = id
			d.ID = id
		}
		if mode == "resume" && old.S("paths_json") != "[]" {
			plan, e = route.Load(d)
			if e != nil || len(plan.Paths) == 0 {
				return reject("链路配置缺失，请编辑转发链")
			}
		} else {
			plan, e = allocateChain(d, u, previousPorts(old, mode == "edit"))
			if e != nil {
				return e
			}
			if mode == "edit" {
				if e = reserveChain(c.Ctx, tx, old, wire.ID()); e != nil {
					return e
				}
			}
		}
		if err := store.Update(c.Ctx, tx, "forward_chain", chainData(next), "id=?", id); err != nil {
			return err
		}
		refs := plan.Resources()
		if mode == "edit" {
			prior, err := loadLayout(c.Ctx, tx, old)
			if err != nil {
				return err
			}
			refs = prior.Resources()
		}
		if e = createJournal(c.Ctx, tx, id, mode, refs, old); e != nil {
			return e
		}
		if c.managed {
			pub, e = c.planChain(c.Ctx, tx, plan, mode)
			if e != nil {
				return e
			}
			if e = saveChainPlan(c.Ctx, tx, id, mode, old, pub); e != nil {
				return e
			}
			return c.finishCreate(tx, next, pub.Op, pub.Revision, 0, false)
		}
		return c.finishCreate(tx, next, "", 0, 0, false)
	})
	if prev := c.reusing(); prev != nil {
		return *prev
	}
	if res.Code != 0 {
		return res
	}
	c.routes.forget(id)
	if pub != nil {
		return c.publishChainReply(id, mode, pub)
	}
	ctx, cancel := context.WithTimeout(c.ctx, 25*time.Second)
	defer cancel()
	switch mode {
	case "edit":
		if !c.drainChain(ctx, id, false) {
			return chainWaiting("旧服务仍在清理，将恢复原配置")
		}
		if e = c.recordChain(ctx, plan); e != nil {
			return Failure(e)
		}
	case "resume":
		if old.S("paths_json") != "[]" {
			var ack map[string]string
			name := plan.EntryName()
			e = c.call(ctx, plan.Entry, "ResumeService", gost.ResumeServicesRequest{Services: []string{name + "_tcp", name + "_udp"}}, &ack)
			if e == nil && ack["status"] == "resumed" {
				return c.finishChainReply(ctx, id, mode)
			}
			if !wire.Missing(e) {
				return c.recoverFailedChain(id, mode, session.ErrUnknown)
			}
			if !c.drainChain(ctx, id, false) {
				return chainWaiting("入口恢复待确认")
			}
			if e = c.recordChain(ctx, plan); e != nil {
				return Failure(e)
			}
		}
	}
	if e = c.pushChain(ctx, plan, nil); e != nil {
		return c.recoverFailedChain(id, mode, e)
	}
	return c.finishChainReply(ctx, id, mode)
}
func isNFTChain(r Row) bool {
	return r.S("chain_engine") == "nftables" || r.S("effective_engine") == "nftables"
}
func chainWaiting(msg string) Result { return Reply(202, msg+"，已保留记录及端口", nil) }
