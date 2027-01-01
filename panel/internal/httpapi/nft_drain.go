package httpapi

import (
	"context"
	"database/sql"
	"strconv"
	"sync"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

// Drain and explicit rollback must take the same port, authority and
// observation checks as an edit. Refuse a stale UI decision under the claim.
func (a *App) toGost(ctx context.Context, o nft.OwnerRef, rev int64) Result {
	c := &Call{App: a, Ctx: ctx, Body: Row{"id": o.ID, "expectedRevision": rev}}
	if o.Kind == "forward" {
		return c.changeForward("rollback", "")
	}
	if o.Kind != "chain" {
		return Fail("不支持的规则类型")
	}
	if !a.chains.claimEdit(ctx, o.ID) {
		return Reply(409, "转发链正在变更，请稍后重试", nil)
	}
	defer a.chains.release(o.ID)
	r, e := a.chain(ctx, o.ID)
	if e != nil {
		return Failure(e)
	}
	if r.S("pending_operation") != "" {
		return Reply(409, "转发链仍在核实，请稍后重试", nil)
	}
	if rev != 0 && r.I("desired_rev") != rev {
		return Reply(409, "转发链版本已改变", nil)
	}
	if !isNFTChain(r) {
		return OK(nil)
	}
	next := r.Copy()
	next["chain_engine"] = "gost"
	next["updated_time"] = millis()
	next["last_probe_time"] = 0
	return c.chainToGost("rollback", r, next)
}

// Once a switch has been journalled it may continue under the application
// context. Reserve its full budget before starting another rule.
func canStartDrain(ctx context.Context) bool {
	deadline, limited := ctx.Deadline()
	return ctx.Err() == nil && (!limited || time.Until(deadline) >= switchToGostBudget+2*time.Second)
}

// Capture the revision together with node membership. A rule moved by a
// concurrent edit must not be switched on behalf of its former node.
type drainRule struct {
	owner       nft.OwnerRef
	name        string
	rev, status int64
}

func drainTarget(kind string, r Row) drainRule {
	return drainRule{nft.OwnerRef{Kind: kind, ID: r.I("id")}, r.S("name"), r.I("desired_rev"), r.I("status")}
}

// DRAINING is the durable work queue. Losing these hints on restart only
// advances the next check. Individual switches retain their own journals.
type drainProgress struct {
	epoch             int64
	remaining, cursor int
	since, next       time.Time
	delay             time.Duration
	message           string
	attention         bool
}

const (
	nodeDrainPeriod    = 2 * time.Second
	nodeDrainMaxDelay  = 30 * time.Second
	nodeDrainAttention = 3 * time.Minute
)

func (a *App) drainProgress(n Row) drainProgress {
	epoch := n.I("nft_policy_epoch")
	if v, ok := a.nodeDrains.Load(n.I("id")); ok {
		if p := v.(drainProgress); p.epoch == epoch {
			return p
		}
	}
	return drainProgress{epoch: epoch}
}

func (a *App) queueNodeDrain(id int64) Result {
	a.nodeDrains.Delete(id)
	return Reply(202, "正在后台将相关规则迁回 GOST，完成后将自动关闭 nftables", Row{"nodeId": id})
}

func (a *App) resumeNodeDrains(ctx context.Context) error {
	if !a.ready.Load() || a.maintenance() {
		return nil
	}
	nodes, err := store.Rows(ctx, a.DB, "SELECT id,nft_policy_epoch FROM node WHERE nft_enabled=0 AND nft_admin_state='DRAINING' ORDER BY id")
	if err != nil || len(nodes) == 0 {
		return err
	}
	due := nodes[:0]
	for _, n := range nodes {
		if !time.Now().Before(a.drainProgress(n).next) {
			due = append(due, n)
		}
	}
	if len(due) == 0 {
		return nil
	}
	counts, err := impacts(ctx, a.DB)
	if err != nil {
		return err
	}
	// A chain can belong to several nodes being disabled at once.
	var chains sync.Map
	dispatch(ctx, due, 3, func(ctx context.Context, n Row) {
		id := n.I("id")
		key := "node/" + strconv.FormatInt(id, 10)
		if !a.operations.claimBackground(key) {
			return
		}
		defer a.operations.release(key)
		if !a.ready.Load() || a.maintenance() {
			return
		}
		call, cancel := context.WithTimeout(ctx, switchToGostBudget+10*time.Second)
		defer cancel()
		a.drainNode(call, n, counts[id].rules, &chains)
	})
	return nil
}

// Guard both a stale scheduler snapshot and a concurrent node replacement.
// The node claim spans a bounded pass, but no SQL lock is held across RPCs.
func (a *App) drainNode(ctx context.Context, n Row, rules []drainRule, chains *sync.Map) {
	id := n.I("id")
	p := a.drainProgress(n)
	eligible, err := exists(ctx, a.DB, "SELECT 1 FROM node WHERE id=? AND nft_policy_epoch=? AND nft_enabled=0 AND nft_admin_state='DRAINING'", id, p.epoch)
	if err != nil || !eligible {
		return
	}
	if err = replacementGuard(ctx, a.DB, id); err != nil {
		p.wait(len(rules), Failure(err).Msg, time.Now())
		a.nodeDrains.Store(id, p)
		return
	}
	if len(rules) == 0 {
		res := a.finishNodeDrain(ctx, id, p.epoch)
		if res.Code == 0 {
			a.nodeDrains.Delete(id)
			return
		}
		p.wait(0, res.Msg, time.Now())
		if p.attention {
			// An authorized drain can legitimately outlast the warning
			// interval. It is still governed by its original deadline.
			active, err := exists(ctx, a.DB, `SELECT 1 FROM engine_resource r JOIN resource_authority u
				ON u.node_id=r.node_id AND u.owner_kind=r.owner_kind AND u.owner_id=r.owner_id AND u.generation=r.generation
				WHERE r.node_id=? AND r.state='draining' AND u.purpose='drain' AND u.applied_until>? AND u.blocked_at IS NULL`, id, millis())
			if err == nil && active {
				p.attention = false
				p.since = time.Time{}
			}
		}
		a.nodeDrains.Store(id, p)
		return
	}
	start := p.cursor % len(rules)
	p.cursor = 0
	progress := false
	var reason string
	for i := 0; i < len(rules); i++ {
		j := (start + i) % len(rules)
		if !a.ready.Load() || a.maintenance() || !canStartDrain(ctx) {
			p.cursor = j
			// Continue at the first deferred rule, even if a slow rule
			// at the front of the batch keeps timing out.
			break
		}
		r := rules[j]
		if r.status < 0 {
			if reason == "" {
				reason = "「" + r.name + "」等待原操作完成，请查看规则状态"
			}
			continue
		}
		switchRule := func() Result { return a.toGost(ctx, r.owner, r.rev) }
		if r.owner.Kind == "chain" {
			// Share the result as well as the attempt. Concurrent drains
			// must observe the same failure and back off together.
			once, _ := chains.LoadOrStore(r.owner.ID, sync.OnceValue(switchRule))
			switchRule = once.(func() Result)
		}
		res := switchRule()
		if res.Code == 0 {
			progress = true
			continue
		}
		if reason == "" || res.Code < 0 {
			reason = "「" + r.name + "」" + res.Msg
		}
	}
	if progress || reason == "" {
		p = drainProgress{epoch: p.epoch, cursor: p.cursor}
	} else {
		p.wait(len(rules), reason, time.Now())
	}
	a.nodeDrains.Store(id, p)
}

// Never give up on a transient failure. Surface persistent blockers without
// turning an ordinary switch or a brief reconnect into an operator task.
func (p *drainProgress) wait(remaining int, reason string, now time.Time) {
	if p.since.IsZero() || p.remaining != remaining {
		p.since = now
		p.delay = 0
	}
	p.delay = min(max(nodeDrainPeriod, 2*p.delay), nodeDrainMaxDelay)
	p.remaining, p.message = remaining, reason
	p.next = now.Add(p.delay)
	p.attention = reason != "" && now.Sub(p.since) >= nodeDrainAttention
}

func (a *App) finishNodeDrain(ctx context.Context, id, epoch int64) Result {
	return (&Call{App: a, Ctx: ctx}).local(func(tx *sql.Tx) error {
		if err := replacementGuard(ctx, tx, id); err != nil {
			return err
		}
		latest, err := impacts(ctx, tx)
		if err != nil {
			return err
		}
		if latest[id].count() != 0 {
			return store.ErrConflict
		}
		if err = forbid(ctx, tx, "旧资源尚未回收，请检查节点连接及计量结算状态", "SELECT 1 FROM engine_resource WHERE node_id=?", id); err != nil {
			return err
		}
		return store.RequireOne(ctx, tx, "UPDATE node SET nft_admin_state='OFF',updated_time=? WHERE id=? AND nft_enabled=0 AND nft_admin_state='DRAINING' AND nft_policy_epoch=?", millis(), id, epoch)
	})
}
