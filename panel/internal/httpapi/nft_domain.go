package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

type dnsSnapshot struct {
	// Non-nil on recovery replay. Nodes which already committed have no
	// fresh DNS check. A restarted candidate may use its own saved IPs.
	Checks                    map[int64]int64
	Owner                     nft.OwnerRef
	Revision, Epoch, Recovery int64
	User, Tunnel, Grant       int64
	Nodes                     map[int64]dnsNode
	Items                     engine.Group
	Endpoints                 []nft.GuardEndpoint
}
type dnsNode struct {
	ID                        nft.Identity
	Session, Name, Server, IP string
	Epoch                     int64
}
type dnsAnswer struct {
	ref     string
	expires time.Time
	node    int64
	err     error
}
type domainTicket struct {
	snapshot *dnsSnapshot
	attempt  string
	answers  map[int64]dnsAnswer
}
type domainStage struct {
	want   *dnsSnapshot
	ticket *domainTicket
}

var needAnswers = reject("正在核实出口解析")

// A dry transaction calculates the exact ports and DNS scope. Roll it
// back before waiting on the network. The second transaction repeats
// all authorization and ownership checks, including legacy port floors.
func (c *Call) withDomains(fn func(*sql.Tx, *domainStage) error) Result {
	var stage domainStage
	for pass := 0; pass < 2; pass++ {
		var check bool
		res := c.local(func(tx *sql.Tx) error {
			e := fn(tx, &stage)
			check = errors.Is(e, needAnswers)
			return e
		})
		if !check {
			return res
		}
		if pass != 0 || stage.want == nil {
			return Reply(409, "规则发生变化，请重新提交", nil)
		}
		// A slow lookup must not monopolize the owner either. An
		// intervening pause or delete wins; acquiring this claim again does
		// not substitute for the transactional re-read on the next pass.
		held, id := c.editGuard, stage.want.Owner.ID
		if held != nil && id > 0 {
			finish := c.domainChecks.track(stage.want)
			defer finish()
			held.release(id)
			c.editGuard = nil
		}
		ticket, e := c.resolve(c.Ctx, stage.want)
		if held != nil && id > 0 {
			if !held.claimEdit(c.Ctx, id) {
				return Reply(409, "规则在检查期间已变更", nil)
			}
			c.editGuard = held
		}
		if e != nil {
			return Reply(409, nftMessage(e), nil)
		}
		stage.ticket = ticket
	}
	return Reply(409, "域名检查未完成", nil)
}
func (s *domainStage) require(p *preflight, plan *dnsSnapshot) error {
	if s.ticket == nil {
		s.want = plan
		return needAnswers
	}
	if !reflect.DeepEqual(s.ticket.snapshot, plan) || !s.ticket.fresh(3*time.Second) {
		return store.ErrConflict
	}
	p.ticket = s.ticket
	return nil
}
func (t *domainTicket) fresh(remaining time.Duration) bool {
	if t == nil || len(t.answers) == 0 {
		return false
	}
	for _, r := range t.answers {
		if time.Until(r.expires) < remaining {
			return false
		}
	}
	return true
}
func (t *domainTicket) apply(q *nft.PlanRequest) error {
	if t == nil {
		return nil
	}
	r, ok := t.answers[q.NodeID]
	if !ok {
		return nil
	}
	s := t.snapshot
	if s.Owner.Kind != q.Owner.Kind || s.Owner.ID != 0 && s.Owner.ID != q.Owner.ID || s.Revision != q.Revision || s.Epoch != q.PolicyEpoch || s.Recovery != q.RecoveryGeneration ||
		s.Nodes[q.NodeID].Session != q.SessionID || time.Until(r.expires) < time.Second {
		return store.ErrConflict
	}
	if s.Checks != nil {
		q.RecoveryGeneration = s.Checks[q.NodeID]
	}
	q.AttemptID, q.ResolutionRef = t.attempt, r.ref
	return nil
}
func preview(ctx context.Context, tx *sql.Tx, kind string, old Row, paused bool) (engine.Stamp, error) {
	rev := max(old.I("desired_rev"), old.I("confirmed_rev"))
	epoch := old.I("policy_epoch")
	if old.I("id") > 0 {
		floor, err := store.One(ctx, tx, "SELECT * FROM engine_owner_floor WHERE owner_kind=? AND owner_id=?", kind, old.I("id"))
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return engine.Stamp{}, err
		}
		rev = max(rev, floor.I("max_rev"))
		epoch = max(epoch, floor.I("max_policy_epoch"))
	}
	lease := 90
	if kind == "chain" {
		lease = 120
	}
	return engine.Stamp{Rev: rev + 1, Epoch: epoch + 1, Lease: lease, Paused: paused}, nil
}
func domainPlan(ctx context.Context, q store.Queryer, p *preflight, owner nft.OwnerRef, stamp engine.Stamp, items engine.Group, nodes map[int64]Row, entry, uid, tid, gid, recovery int64) (*dnsSnapshot, error) {
	plan := &dnsSnapshot{Owner: owner, Revision: stamp.Rev, Epoch: stamp.Epoch, Recovery: recovery, User: uid, Tunnel: tid, Grant: gid, Nodes: map[int64]dnsNode{}, Items: items}
	for id, r := range nodes {
		c, ok := p.live[id]
		if !ok {
			return nil, engine.ErrIdentity
		}
		plan.Nodes[id] = dnsNode{identity(c), c.SessionID, r.S("name"), r.S("server_ip"), r.S("ip"), r.I("nft_policy_epoch")}
	}
	if len(items[entry]) == 0 {
		return nil, store.ErrConflict
	}
	endpoints, e := protection(ctx, q, owner, nodes[entry], items[entry][0].Listen.Port)
	if e != nil {
		return nil, e
	}
	plan.Endpoints = endpoints
	return plan, nil
}

func dnsBudget(groups engine.Group) time.Duration {
	ms := 4000
	for _, items := range groups {
		for _, it := range items {
			if h := it.TargetHealth; h != nil {
				timeout := h.TimeoutMs
				if timeout <= 0 {
					timeout = 1000 * h.TimeoutSeconds
				}
				ms = max(ms, timeout+2000)
			}
		}
	}
	return time.Duration(min(ms, 8000)) * time.Millisecond
}
func checkError(why string) string {
	switch why {
	case "TIMEOUT", "BUDGET_EXHAUSTED":
		return "域名查询或目标探活超时"
	case "FAMILY_MISMATCH", "NOT_FOUND", "NO_ADDRESS":
		return "未解析到所选地址族的可用地址"
	case "HEALTH_FAILED":
		return "新地址未通过目标健康检查"
	case "POLICY_REJECTED", "ECHO_REJECTED":
		return "域名返回了受限地址或指向转发入口"
	case "BINDING_CHANGED":
		return "监听或出口地址已不在节点网卡上，请检查地址绑定"
	case "STALE_CHECK", "NODE_NOT_READY", "BUSY":
		return "节点状态已变化，请重新检查"
	}
	return "暂时无法解析或验证目标"
}
func (a *App) resolve(ctx context.Context, s *dnsSnapshot) (*domainTicket, error) {
	ctx, cancel := context.WithTimeout(ctx, dnsBudget(s.Items))
	defer cancel()
	deadline, _ := ctx.Deadline()
	attempt, seq := wire.ID(), a.seq.Add(1)
	ticket := &domainTicket{snapshot: s, answers: map[int64]dnsAnswer{}, attempt: attempt}
	replies := make(chan dnsAnswer, len(s.Items))
	pending := 0
	for id, items := range s.Items {
		if len(items) == 0 || items[0].Role != "forward" && items[0].Role != "exit" {
			continue
		}
		generation := s.Recovery
		if s.Checks != nil {
			n, ok := s.Checks[id]
			if !ok {
				continue
			}
			generation = n
		}
		pending++
		go func() {
			peer, e := a.peer(id)
			dest := s.Nodes[id]
			if e != nil || peer.SID != dest.Session || peer.Identity != dest.ID {
				replies <- dnsAnswer{err: engine.ErrIdentity}
				return
			}
			g := nft.LoopGuard{GuardAck: nft.GuardAck{GuardScope: nft.GuardScope{OwnerKind: s.Owner.Kind, OwnerID: s.Owner.ID, DeploymentRef: attempt}, GuardSeq: seq}, Complete: true, Endpoints: s.Endpoints}
			start := time.Now()
			req := nft.DomainCheck{Schema: 2, NodeID: id, SessionID: peer.SID, Owner: s.Owner, Revision: s.Revision, PolicyEpoch: s.Epoch, RecoveryGeneration: generation, AttemptID: attempt, Guard: g, Items: a.materialize(items), BudgetMs: int(deadline.Sub(start).Milliseconds())}
			var r nft.DomainCheckReceipt
			if req.BudgetMs < 1 || peer.Call(ctx, "NftCheckDomainTargets", req, &r) != nil || r.NodeID != id || r.SessionID != peer.SID || r.AttemptID != attempt || r.GuardSeq != seq || r.InstanceID != peer.InstanceID {
				replies <- dnsAnswer{err: reject("节点「%s」域名检查未确认，请重试", dest.Name)}
				return
			}
			if !r.Success || r.Ref == "" || len(r.Ref) > 256 || r.RemainingMs <= 0 || r.RemainingMs > 30000 {
				replies <- dnsAnswer{err: reject("节点「%s」%s", dest.Name, checkError(r.Reason))}
				return
			}
			replies <- dnsAnswer{node: id, ref: r.Ref, expires: start.Add(time.Duration(r.RemainingMs) * time.Millisecond)}
		}()
	}
	for ; pending > 0; pending-- {
		select {
		case <-ctx.Done():
			return nil, reject("域名解析或目标探活超时，请稍后重试")
		case r := <-replies:
			if r.err != nil {
				return nil, r.err
			}
			ticket.answers[r.node] = r
		}
	}
	if ctx.Err() != nil || !ticket.fresh(3*time.Second) {
		return nil, reject("域名检查已过期，请稍后重试")
	}
	return ticket, nil
}

func (a *App) ticketForJob(ctx context.Context, j *engine.Job, p *preflight, l route.Layout, checks map[int64]int64) (*domainTicket, error) {
	if !p.Requires || j.Paused || (checks != nil && len(checks) == 0) {
		return nil, nil
	}
	nodes := l.Nodes
	if !j.Chain() {
		r, e := store.One(ctx, a.DB, "SELECT * FROM node WHERE id=?", j.Entry)
		if e != nil {
			return nil, e
		}
		nodes = map[int64]Row{j.Entry: r}
	}
	s, e := domainPlan(ctx, a.DB, p, j.Owner, j.Stamp, j.Items, nodes, j.Entry, j.Next.I("user_id"), j.Next.I("tunnel_id"), 0, j.Recovery)
	if e != nil {
		return nil, e
	}
	s.Checks = checks
	if t := p.ticket; checks == nil && t.fresh(3*time.Second) && reflect.DeepEqual(s.Nodes, t.snapshot.Nodes) && reflect.DeepEqual(s.Endpoints, t.snapshot.Endpoints) && s.Revision == t.snapshot.Revision && s.Epoch == t.snapshot.Epoch && s.Recovery == t.snapshot.Recovery {
		return t, nil
	}
	return a.resolve(ctx, s)
}
