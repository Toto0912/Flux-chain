package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"github.com/Toto0912/Flux-chain/shared/decision"
	"github.com/go-sql-driver/mysql"
	"maps"
	"slices"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

func identity(c capability) nft.Identity {
	return nft.Identity{BootID: c.BootID, InstanceID: c.InstanceID, NetNS: c.NetNS}
}
func (a *App) peer(id int64) (engine.Peer, error) {
	c, ok := a.live(id)
	if !ok || c.InstanceID == "" || c.BootID == "" || c.NetNS == "" {
		return engine.Peer{}, engine.ErrIdentity
	}
	return engine.Peer{Node: id, SID: c.SessionID, Identity: identity(c), RPC: a.rpc, Current: a.current}, nil
}

func (p *preflight) attach(j *engine.Job) {
	for id, c := range p.live {
		j.Origins[id] = identity(c)
	}
}
func registrationError(e error) error {
	if errors.Is(e, engine.ErrOccupied) {
		return reject("端口已被其他规则占用或仍在排空")
	}
	return e
}
func (a *App) registerForward(c *Call, mode, gen string, old, target Row) Result {
	if target.S("forward_engine") != "nftables" {
		return Fail("请先确认源引擎状态")
	}
	ctx := c.Ctx
	id := old.I("id")
	var j *engine.Job
	var p *preflight
	var impact *decision.Handoff
	var claimed bool
	defer func() {
		if claimed {
			c.rules.release(id)
		}
	}()
	result := c.withDomains(func(tx *sql.Tx, stage *domainStage) error {
		if found, e := c.claimCreate(tx); found || e != nil {
			return e
		}

		ledger, e := billing.Lock(ctx, tx, target.I("user_id"))
		if e != nil {
			return e
		}
		var prev endpoint
		if old != nil {
			r, e := store.One(ctx, tx, "SELECT * FROM forward WHERE id=? FOR UPDATE", id)
			if e != nil {
				return e
			}
			if e = c.checkForwardEdit(mode, r); e != nil {
				return e
			}
			for _, k := range []string{"user_id", "status", "updated_time", "desired_rev", "confirmed_rev", "policy_epoch"} {
				if old.I(k) != r.I(k) {
					return store.ErrConflict
				}
			}
			if e = c.takeReplacement(tx, wire.Owner{OwnerKind: "forward", OwnerID: id}); e != nil {
				return e
			}
			if e = c.replaceSwitchIntent(tx, "forward", id); e != nil {
				return e
			}
			if mode == "restore" {
				if e = store.RequireOne(ctx, tx, "UPDATE engine_operation SET phase='FAILED',updated_at=? WHERE op_id=? AND owner_kind='forward' AND owner_id=? AND phase='BLOCKED' AND failure_category IN (?, 'RESTORE_RETRY') AND rev=? AND policy_epoch=?", millis(), gen, id, expiredKernel, r.I("desired_rev"), r.I("policy_epoch")); e != nil {
					return e
				}
				if e = store.RequireOne(ctx, tx, "DELETE FROM forward_operation WHERE forward_id=? AND engine_op_id=? AND operation_type='deploy'", id, gen); e != nil {
					return e
				}
			}
			if e = forbid(ctx, tx, "规则正在变更", "SELECT 1 FROM forward_operation WHERE forward_id=?", id); e != nil {
				return e
			}
			if gen != "" && mode != "restore" {
				if _, e = store.One(ctx, tx, "SELECT generation FROM tunnel_sync WHERE generation=? AND forward_id=? AND tunnel_id=?", gen, id, old.I("tunnel_id")); e != nil {
					return store.ErrConflict
				}
			}
			prev, e = currentEnd(ctx, tx, r)
			if e != nil {
				return e
			}
		}
		target["user_name"] = ledger.Owner.S("user")
		target["effective_engine"] = "nftables"
		s, e := loadSpec(ctx, tx, target, ledger.Owner, true)
		if e != nil {
			return e
		}
		if e = settleSpec(ledger, s); e != nil {
			return e
		}
		if e = a.preconditions(ctx, tx, s, old, mode); e != nil {
			return e
		}
		if e = s.allocate(ctx, tx, old); e != nil {
			return e
		}
		p = a.forwardCheck(s)
		if e = p.err(); e != nil {
			return e
		}
		normalizeFamily(target, p)
		if mode == "edit" {
			before, err := loadSpec(ctx, tx, old, ledger.Owner, true)
			if err != nil {
				return err
			}
			impact, e = c.confirmHandoff(tx, before, s)
			if e != nil {
				return e
			}
		}
		now := millis()
		if old != nil && old.S("effective_engine") == "gost" && (!a.online(prev.Entry) || prev.Exit > 0 && !a.online(prev.Exit)) {
			return reject("原 GOST 服务节点离线，暂未切换")
		}
		if old != nil && mode == "edit" && sameRule(old, target) && old.S("effective_engine") == "nftables" && old.I("status") >= 0 {
			if target.S("name") == old.S("name") {
				return nil
			}
			return store.Update(ctx, tx, "forward", Row{"name": target.S("name"), "updated_time": now}, "id=?", id)
		}
		paused := (old != nil && old.I("status") == 0 && mode != "resume") || (c.restoring != "" && target.I("status") == 0)
		if p.Requires && !paused {
			stamp, err := preview(ctx, tx, "forward", old, false)
			if err != nil {
				return err
			}
			plans := p.ordinary(s, "").Compile(stamp)
			entry := s.Entry.I("id")
			draft, err := domainPlan(ctx, tx, p, nft.OwnerRef{Kind: "forward", ID: id}, stamp, plans, map[int64]Row{entry: s.Entry}, entry, target.I("user_id"), target.I("tunnel_id"), s.Grant.I("id"), c.recoveryGeneration())
			if err != nil {
				return err
			}
			if err = stage.require(p, draft); err != nil {
				return err
			}
		} else if stage.ticket != nil {
			return store.ErrConflict
		}
		if id == 0 {
			target["created_time"], target["updated_time"], target["status"] = now, now, -3
			id, e = c.stageRule(tx, "forward", target)
			if e != nil {
				return e
			}
			if !c.rules.claim(id) {
				return store.ErrConflict
			}
			claimed = true
			target["id"] = id
			prev = s.end()
		} else if e = store.RequireOne(ctx, tx, "UPDATE forward SET status=-3 WHERE id=? AND status=? AND desired_rev=?", id, old.I("status"), old.I("desired_rev")); e != nil {
			return e
		}
		target["status"] = 1
		if paused {
			target["status"] = 0
		}
		if a.managed {
			if e = permission.Editable(ctx, tx, wire.Owner{OwnerKind: "forward", OwnerID: id}); e != nil {
				return e
			}
		}
		j, e = engine.Begin(ctx, tx, "forward", id, mode, old, target, paused)
		if e != nil {
			return e
		}
		if e = attachSwitch(ctx, tx, j, old, c.restoring); e != nil {
			return e
		}
		j.Entry = s.Entry.I("id")
		j.Order = []int64{j.Entry}
		j.Items = p.ordinary(s, "").Compile(j.Stamp)
		p.attach(j)
		if e = c.bindRecovery(tx, j, p); e != nil {
			return e
		}
		op := intent(prev, s.end(), target, "deploy")
		op["engine_op_id"] = j.Op
		if impact != nil {
			op["switch_config"] = (deployment{Impact: impact, Mode: mode, Next: s, PreviousStatus: old.I("status")}).draft()
		}
		if _, e = store.Insert(ctx, tx, "forward_operation", op); e != nil {
			return e
		}
		binding := Row{"forward_id": id, "user_id": target.I("user_id"), "user_tunnel_id": nonzero(s.Grant.I("id")), "tunnel_id": target.I("tunnel_id"), "flow_mode": s.Tunnel.I("flow"), "traffic_ratio": s.Tunnel["traffic_ratio"], "settled_period": ledger.Owner["settled_period"]}
		if e = registrationError(j.Register(ctx, tx, engine.Ports{j.Entry: {int(target.I("in_port"))}}, binding, old)); e != nil {
			return e
		}
		if e = a.declareKernel(ctx, tx, j, nil); e != nil {
			return e
		}
		return c.finishCreate(tx, target, j.Op, j.Rev, s.Grant.I("id"), true)
	})
	if prev := c.reusing(); prev != nil {
		return *prev
	}
	if impact != nil && impact.Stamp != c.Body.S("handoffStamp") {
		return changedImpact(impact)
	}
	if result.Code != 0 || j == nil {
		return result
	}
	return c.publish(j, p)
}

func (a *App) registerChain(c *Call, mode string, old, next Row) Result {
	if mode == "pause" || mode == "delete" {
		return c.stopNFTChain(old, mode)
	}
	if next.S("chain_engine") != "nftables" {
		return c.chainToGost(mode, old, next)
	}
	ctx, id := c.Ctx, old.I("id")
	delete(next, "pending_operation")
	var claimed bool
	defer func() {
		if claimed {
			c.chains.release(id)
		}
	}()
	var j *engine.Job
	var p *preflight
	result := c.withDomains(func(tx *sql.Tx, stage *domainStage) error {
		if found, e := c.claimCreate(tx); found || e != nil {
			return e
		}

		if _, e := chainDeadline(ctx, tx, next.I("user_id")); e != nil {
			return e
		}
		d, e := definition(ctx, tx, next)
		if e != nil {
			return e
		}
		if old != nil {
			if e = c.replaceSwitchIntent(tx, "chain", id); e != nil {
				return e
			}
			if e = c.lockChainChange(tx, mode, old); e != nil {
				return e
			}
			if e = c.takeReplacement(tx, chainOwner(id)); e != nil {
				return e
			}
			before, e := route.Define(old, nil)
			if e != nil {
				return e
			}
			next["selected_path_index"] = route.Remap(before, d)
		}
		if e = a.checkMembers(ctx, tx, d); e != nil {
			return e
		}
		p = a.chainCheck(d)
		if e = p.err(); e != nil {
			return e
		}

		used, e := prepareChain(ctx, tx, &d, old)
		if e != nil {
			return e
		}
		if e = c.confirmChainReview(tx, mode, old, d); e != nil {
			return e
		}

		retired := previousPorts(old, mode == "edit")
		layout := func(def route.Definition, ports occupied) (route.Layout, error) {
			if (mode == "resume" || mode == "recover" || mode == engine.AutoRecover) && old.S("paths_json") != "[]" {
				return route.Load(def)
			}
			return allocateChain(def, ports, retired)
		}
		if p.Requires && next.I("status") != 0 {
			stamp, err := preview(ctx, tx, "chain", old, false)
			if err != nil {
				return err
			}
			shadow := d
			shadow.Rule = d.Rule.Copy()
			ports := occupied{}
			for node, taken := range used {
				ports[node] = maps.Clone(taken)
			}
			test, err := layout(shadow, ports)
			if err != nil {
				return err
			}
			if test.Selected() >= len(test.Paths) {
				return store.ErrConflict
			}
			plans, _, err := p.compiler(test, "").Compile(stamp, test.Selected(), test.Paths[test.Selected()].Active)
			if err != nil {
				return reject("%s", err)
			}
			draft, err := domainPlan(ctx, tx, p, nft.OwnerRef{Kind: "chain", ID: id}, stamp, plans, d.Nodes, d.Entry, next.I("user_id"), 0, 0, c.recoveryGeneration())
			if err != nil {
				return err
			}
			if err = stage.require(p, draft); err != nil {
				return err
			}
		} else if stage.ticket != nil {
			return store.ErrConflict
		}
		next["effective_engine"] = "nftables"
		if id == 0 {
			id, e = c.stageRule(tx, "forward_chain", next)
			if e != nil {
				return e
			}
			if !c.chains.claim(id) {
				return store.ErrConflict
			}
			claimed = true
			next["id"] = id
			d.ID = id
		}
		if a.managed {
			if e = permission.Editable(ctx, tx, wire.Owner{OwnerKind: "chain", OwnerID: id}); e != nil {
				return e
			}
		}
		j, e = engine.Begin(ctx, tx, "chain", id, mode, old, next, next.I("status") == 0)
		if e != nil {
			return e
		}
		if e = attachSwitch(ctx, tx, j, old, c.restoring); e != nil {
			return e
		}
		j.Entry = d.Entry
		j.Order = d.Members()
		slices.Reverse(j.Order)
		p.attach(j)
		if e = c.bindRecovery(tx, j, p); e != nil {
			return e
		}
		l, e := layout(d, used)
		if e != nil {
			return e
		}
		if l.Selected() >= len(l.Paths) {
			return store.ErrConflict
		}
		var claims engine.Ports
		j.Items, claims, e = p.compiler(l, "").Compile(j.Stamp, l.Selected(), l.Paths[l.Selected()].Active)
		if e != nil {
			return reject("%s", e)
		}
		meta := l.PortData()
		meta["deploymentId"], meta["confirmedRevision"], meta["policyEpoch"], meta["retiredPorts"] = j.Op, j.Rev, j.Epoch, retired
		next["endpoint_ports_json"] = route.Encode(meta)
		next["paths_json"] = route.Encode(l.Paths)
		var refs []route.Resource
		if j.FromGost {
			source, err := loadLayout(ctx, tx, old)
			if err != nil {
				return err
			}
			if err = a.checkMembers(ctx, tx, source.Definition); err != nil {
				return err
			}
			refs = source.Resources()
		}
		phase := "nft-deploy"
		if mode == engine.AutoRecover {
			phase = "lease_fence"
		}
		if e = createJournal(ctx, tx, id, phase, refs, old); e != nil {
			return e
		}
		if mode == "create" {
			if e = store.Update(ctx, tx, "forward_chain", Row{"endpoint_ports_json": next["endpoint_ports_json"], "paths_json": next["paths_json"], "status": 0}, "id=?", id); e != nil {
				return e
			}
		}
		if e = registrationError(j.Register(ctx, tx, claims, Row{"user_id": next.I("user_id")}, old)); e != nil {
			return e
		}
		if e = a.declareKernel(ctx, tx, j, &l); e != nil {
			return e
		}
		return c.finishCreate(tx, next, j.Op, j.Rev, 0, true)
	})
	if prev := c.reusing(); prev != nil {
		return *prev
	}

	if result.Code != 0 {
		return result
	}
	a.routes.forget(id)
	return c.publish(j, p)
}

func chainDeadline(ctx context.Context, q store.Queryer, uid int64) (int64, error) {
	deadline, e := store.Scalar(ctx, q, "SELECT exp_time FROM user WHERE id=? AND role_id=0 AND status=1", uid)
	if e != nil || deadline < millis()+1500 {
		return 0, reject("链路所属管理员不可用或授权即将到期")
	}
	return deadline, nil
}

func (c *Call) publish(j *engine.Job, p *preflight) Result {
	ctx, stop := context.WithTimeout(c.ctx, 55*time.Second)
	defer stop()
	e := c.publishJob(ctx, j, p, false)
	out := Row{"id": j.Owner.ID, "opId": j.Op, "revision": j.Rev}
	if e != nil {
		var rejected *notPublished
		if errors.As(e, &rejected) {
			out["phase"] = "FAILED"
			return Reply(-1, "节点拒绝部署，候选资源已清理。"+nftMessage(e), out)
		}
		out["pending"] = true
		return Reply(202, "部署等待核实，面板将根据实际状态继续处理。"+nftMessage(e), out)
	}
	if j.Chain() {
		return chainResult(c, j.Owner.ID)
	}
	out["phase"] = "CONFIRMED"
	return OK(out)
}

func nftMessage(e error) string {
	var failure *engine.Rejection
	var databaseError *mysql.MySQLError
	var f fault
	switch {
	case errors.As(e, &databaseError):
		return "面板数据库尚未确认提交"
	case errors.As(e, &failure):
		if failure.Code == wire.TailUnconfirmed {
			return "原 GOST 服务的最后一笔计量需要核对"
		}
		return "节点未确认计划，" + failure.Code
	case errors.Is(e, engine.ErrIdentity):
		return "节点会话或实例发生变化"
	case errors.Is(e, engine.ErrClock):
		return "时钟样本或可用租期不足"
	case errors.Is(e, engine.ErrEvidence):
		return "节点回执或内核清单尚不完整"
	case errors.Is(e, engine.ErrDraining):
		return "仍有连接排空或流量待结清"
	case errors.As(e, &f):
		return string(f)
	default:
		return explain(e)
	}
}

func (a *App) checkJob(ctx context.Context, q store.Queryer, j *engine.Job) (*preflight, int64, error) {
	id := j.Owner.ID
	r, e := store.One(ctx, q, "SELECT * FROM "+j.Table()+" WHERE id=?", id)
	if e != nil {
		return nil, 0, e
	}
	if r.I("policy_epoch") != j.Epoch || r.I("desired_rev") != j.Rev || r.I("user_id") != j.Next.I("user_id") {
		return nil, 0, store.ErrConflict
	}
	var p *preflight
	var current engine.Group
	var deadline int64
	if j.Switch != "" {
		task, err := engine.LoadSwitch(ctx, q, j.Owner)
		if err != nil || task.ID != j.Switch || task.Phase == "CANCELLING" {
			return nil, 0, store.ErrConflict
		}
	}
	if j.Chain() {
		step, err := store.One(ctx, q, "SELECT kind FROM chain_cleanup WHERE chain_id=?", id)
		if err != nil || j.Mode == engine.AutoRecover && !recoveryStage(step.S("kind")) ||
			j.Mode != engine.AutoRecover && step.S("kind") != "nft-deploy" {
			return nil, 0, store.ErrConflict
		}
		deadline, e = chainDeadline(ctx, q, j.Next.I("user_id"))
		if e != nil {
			return nil, 0, e
		}
		l, e := loadLayout(ctx, q, j.Next)
		if e != nil {
			return nil, 0, e
		}
		p = a.chainCheck(l.Definition)
		if e = p.err(); e != nil {
			return nil, 0, e
		}
		if len(l.Paths) == 0 {
			return nil, 0, store.ErrConflict
		}
		current, _, e = p.compiler(l, "").Compile(j.Stamp, l.Selected(), l.Paths[l.Selected()].Active)
		if e != nil {
			return nil, 0, e
		}
	} else {
		if r.I("status") != -3 {
			return nil, 0, store.ErrConflict
		}
		if _, e = store.One(ctx, q, "SELECT forward_id FROM forward_operation WHERE forward_id=? AND engine_op_id=? AND operation_type='deploy'", id, j.Op); e != nil {
			return nil, 0, store.ErrConflict
		}
		s, e := loadSpec(ctx, q, j.Next, nil, false)
		if e != nil {
			return nil, 0, e
		}
		p = a.forwardCheck(s)
		if e = p.err(); e != nil {
			return nil, 0, e
		}
		deadline = s.Owner.I("exp_time")
		if s.Grant != nil {
			deadline = min(deadline, s.Grant.I("exp_time"))
		}
		current = p.ordinary(s, "").Compile(j.Stamp)
	}
	if len(current) != len(j.Items) || !p.current(a) {
		return nil, 0, engine.ErrIdentity
	}
	for node, items := range current {
		if p.live[node].InstanceID != j.Origins[node].InstanceID || nft.ComputePlanDigest(items) != nft.ComputePlanDigest(j.Items[node]) {
			return nil, 0, engine.ErrIdentity
		}
	}
	if !j.Paused {
		if deadline < millis()+1500 {
			return nil, 0, engine.ErrClock
		}
		if e = forbid(ctx, q, "入口计量还在核实", "SELECT 1 FROM engine_resource WHERE owner_kind=? AND owner_id=? AND meter_blocked=1", j.Owner.Kind, id); e != nil {
			return nil, 0, e
		}
	}
	return p, min(deadline, millis()+int64(j.Lease)*1000), nil
}

func normalizeFamily(target Row, p *preflight) {
	// Store the effective family only for DNS targets. A literal supplies
	// its own family even when the caller omitted the parameter on edit.
	target["nft_target_family"] = nil
	if p.Domain {
		target["nft_target_family"] = int64(p.Family)
	}

}
