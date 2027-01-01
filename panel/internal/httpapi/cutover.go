package httpapi

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/cutover"
	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
)

func groupKey(kind string, id int64) string { return fmt.Sprintf("%s:%d", kind, id) }
func (a *App) cutoverGroups(ctx context.Context) (map[string]cutover.Group, error) {
	groups := map[string]cutover.Group{}
	rows, e := store.Rows(ctx, a.DB, `SELECT f.*,t.in_node_id,t.out_node_id,t.type FROM forward f LEFT JOIN tunnel t ON f.tunnel_id=t.id`)
	if e != nil {
		return nil, e
	}
	add := func(kind string, r Row, nodes []int64) {
		id := r.I("id")
		groups[groupKey(kind, id)] = cutover.Group{Kind: kind, ID: id, Name: r.S("name"), Nodes: nodes, Engine: r.S("effective_engine"), Enabled: r.I("status") == 1, Revision: r.I("confirmed_rev"), Step: "review"}
	}
	for _, r := range rows {
		nodes := []int64{r.I("in_node_id")}
		if r.I("type") == 2 {
			nodes = append(nodes, r.I("out_node_id"))
		}
		add("forward", r, nodes)
	}
	rows, e = store.Rows(ctx, a.DB, "SELECT * FROM forward_chain")
	if e != nil {
		return nil, e
	}
	for _, r := range rows {
		d, e := route.Define(r, nil)
		if e != nil {
			return nil, fmt.Errorf("转发链 %s 拓扑无法读取", r.S("name"))
		}
		add("chain", r, d.Members())
	}
	// Historical deployments may involve nodes that the current configuration
	// no longer references. Preserve them as dependencies until cleanup.
	rows, e = store.Rows(ctx, a.DB, `SELECT owner_kind,owner_id,node_id FROM engine_resource WHERE state<>'retired'
 UNION SELECT owner_kind,owner_id,node_id FROM node_port_reservation`)
	if e != nil {
		return nil, e
	}
	for _, r := range rows {
		k := groupKey(r.S("owner_kind"), r.I("owner_id"))
		g, ok := groups[k]
		if !ok {
			g = cutover.Group{Kind: r.S("owner_kind"), ID: r.I("owner_id"), Name: "待退役资源", Step: "review"}
		}
		if !slices.Contains(g.Nodes, r.I("node_id")) {
			g.Nodes = append(g.Nodes, r.I("node_id"))
		}
		groups[k] = g
	}
	for k, g := range groups {
		slices.Sort(g.Nodes)
		g.Nodes = slices.Compact(g.Nodes)
		if g.Enabled {
			g.Configuration, e = a.currentConfiguration(ctx, g)
			if e != nil {
				return nil, e
			}
		}
		groups[k] = g
	}
	return groups, nil
}

type assessment struct {
	*cutover.Report
	pins    map[int64]cutover.Node
	groups  map[string]cutover.Group
	blocked bool
}

func (a *App) assess(ctx context.Context) (*assessment, error) {
	r := a.Control.Snapshot()
	rep := &assessment{Report: &cutover.Report{Installation: r.Installation, Decided: r.Decided, Database: r.Database, Phase: r.Phase, Batch: r.Batch, Started: r.Started, Authorized: r.Authorized, Completed: r.Completed,
		Plan: r.Plan, Rollback: r.Phase == cutover.Survey, Tasks: map[string]int64{}}, pins: map[int64]cutover.Node{}, groups: r.Groups}
	if r.Decision != nil {
		rep.Decision = r.Decision.ID()
		rep.Rounds = r.Rounds()
		rep.Held = r.Held
		rep.Participants = r.Decision.Participants
		if r.Phase == cutover.Taking {
			facts, err := r.Commits(ctx, a.DB)
			if err != nil {
				return nil, err
			}
			rep.Missing, err = r.Pending(facts)
			if err != nil {
				return nil, err
			}
		}
	}
	if r.Phase == cutover.Active {
		// This is the original cutover receipt. It must not be interpreted
		// as current node availability after normal operation has resumed.
		for _, g := range r.Groups {
			g.Sessions = ""
			rep.AtCutover = append(rep.AtCutover, g)
		}
		sort.Slice(rep.AtCutover, func(i, j int) bool {
			x, y := rep.AtCutover[i], rep.AtCutover[j]
			if x.Kind == y.Kind {
				return x.ID < y.ID
			}
			return x.Kind < y.Kind
		})
		return rep, nil
	}
	if r.Phase == cutover.Survey {
		var err error
		rep.groups, err = a.cutoverGroups(ctx)
		if err != nil {
			return nil, err
		}
	}
	nodes, e := store.Rows(ctx, a.DB, "SELECT id,name FROM node ORDER BY id")
	if e != nil {
		return nil, e
	}
	offline := map[int64]bool{}
	for _, node := range nodes {
		id := node.I("id")
		pin, pinned := r.Nodes[id]
		if pinned && pin.Admitted {
			rep.pins[id] = pin
		}
		view := cutover.NodeView{ID: id, Name: node.S("name"), State: "absent", Mode: "retain"}
		if peer, found := a.info(id); found {
			h := peer.Hello
			view.State = "restricted"
			view.Agent = h.Agent
			view.Instance = h.Startup.InstanceID
			if peer.Instance != "" {
				view.Instance = peer.Instance
			}
			view.Resources = h.Startup.Resources
			if h.Startup.Survey != nil {
				view.Queued = len(h.Startup.Survey.Tail)
			}
			for _, name := range h.Startup.Services {
				if gost.IsLocal(name) {
					view.Services = append(view.Services, name)
				}
			}
			sort.Strings(view.Services)
			switch {
			case pinned && peer.Active:
				view.State = "admitted"
			case pinned && pin.Admitted:
				view.Issue = "IDENTITY_OR_SESSION_CHANGED"
			default:
				view.Issue, e = cutover.Check(ctx, a.DB, h)
				if e != nil {
					return nil, e
				}
				if view.Issue == "" {
					rep.pins[id] = cutover.Node{Evidence: cutover.Evidence(h), Instance: h.Startup.InstanceID}
				}
			}
		} else {
			view.Issue = "NODE_NOT_CONNECTED"
		}
		offline[id] = view.Issue != ""
		if offline[id] {
			rep.blocked = true
		}
		rep.Nodes = append(rep.Nodes, view)
	}
	for name, q := range map[string]string{
		"forward":    "SELECT COUNT(*) FROM forward_operation",
		"switch":     "SELECT COUNT(*) FROM engine_switch WHERE finished_at IS NULL OR finished_at=0",
		"operations": "SELECT COUNT(*) FROM engine_operation WHERE phase NOT IN ('CONFIRMED','DONE','ROLLED_BACK','FAILED')",
		"cleanup":    "SELECT COUNT(*) FROM chain_cleanup",
		"tunnels":    "SELECT COUNT(*) FROM tunnel_sync",
		"limiters":   "SELECT COUNT(*) FROM limiter_cleanup",
	} {
		count, e := store.Scalar(ctx, a.DB, q)
		if e != nil {
			return nil, e
		}
		if count != 0 {
			rep.Tasks[name] = count
		}
	}
	if r.Phase == cutover.Survey {
		if err := a.checkLegacyTasks(ctx, rep); err != nil {
			return nil, err
		}
	}
	keys := make([]string, 0, len(rep.groups))
	for k := range rep.groups {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		g := rep.groups[k]
		for _, n := range g.Nodes {
			unavailable, found := offline[n]
			if unavailable || !found {
				if g.Issue == "" {
					g.Issue = "DEPENDENCY_MISSING"
				}
				rep.blocked = true
			}
		}
		rep.Groups = append(rep.Groups, g)
	}
	rep.Review = cutover.Fingerprint([]any{rep.Report, rep.pins})
	return rep, nil
}

func (a *App) Cutover(ctx context.Context, req cutover.Request) (*cutover.Report, error) {
	if a.Control == nil || !a.ready.Load() || a.ctx.Err() != nil {
		return nil, errors.New("接管控制器未就绪")
	}
	if req.Action != "status" || a.Control.Phase() == cutover.Taking {
		a.transferMu.Lock()
		defer a.transferMu.Unlock()
	}
	if e := a.CheckLock(ctx); e != nil {
		return nil, e
	}
	if e := a.observeDecision(ctx); e != nil {
		return nil, e
	}
	check, e := a.assess(ctx)
	if e != nil {
		return nil, reject("无法核对当前数据库、清单及依赖")
	}
	if req.Action == "status" {
		return check.Report, nil
	}
	if req.Batch == "" || req.Batch != check.Batch {
		return check.Report, cutover.ErrScope
	}
	if req.Action == "finish" && check.Decision != "" {
		if req.Flows != a.Control.Snapshot().Decision.Flows {
			return check.Report, cutover.ErrScope
		}
		return check.Report, nil
	}
	if req.Action == "commit" {
		r := a.Control.Snapshot()
		if e = r.ConfirmCommit(ctx, a.DB, a.Config.Secret, req); e != nil {
			return check.Report, e
		}
		fresh, err := a.assess(ctx)
		if err != nil {
			return nil, err
		}
		return fresh.Report, nil
	}
	if req.Review == "" || req.Review != check.Review {
		return check.Report, errors.New("核验结果已变化，请按当前批次重新核实")
	}
	switch req.Action {
	case "reapprove":
		if e = a.reapprove(ctx, check, req); e != nil {
			return check.Report, e
		}
	case "approve":
		if check.Phase != cutover.Survey && check.Phase != cutover.Taking {
			return nil, cutover.ErrScope
		}
		if !wire.ValidBatch(req.Isolation) {
			return nil, errors.New("请提供已核实的旧端隔离记录编号")
		}
		if len(check.Blockers) > 0 {
			return check.Report, errors.New("旧端任务或资源归属尚未核实，请在旧版本完成处理后重新备份和核验")
		}
		if check.blocked && !req.Partial {
			return check.Report, errors.New("仍有未确认节点，未签发接管许可")
		}
		if req.Partial && len(check.pins) == 0 {
			return check.Report, errors.New("没有可单独接管的节点")
		}
		if check.Phase == cutover.Survey {
			if _, err := cutover.Verify(ctx, a.DB, a.Config, check.Plan); err != nil {
				return nil, errors.New("数据库已偏离冻结检查点，禁止接管")
			}
		}
		keys, err := store.ParticipantKeys(ctx, a.DB, a.Config.Secret)
		if err != nil {
			return nil, err
		}
		e = a.Control.Update(ctx, func(r *cutover.Record) error {
			if err := r.ConfirmHosts(keys, check.pins, req); err != nil {
				return err
			}
			if r.Phase != check.Phase {
				return cutover.ErrScope
			}
			for id, pin := range check.pins {
				if old, ok := r.Nodes[id]; ok && old.Admitted {
					if old != pin {
						return cutover.ErrScope
					}
					continue
				}
				i, ok := a.info(id)
				if !ok || i.Active || cutover.Evidence(i.Hello) != pin.Evidence {
					return cutover.ErrScope
				}
				r.Nodes[id] = pin
			}
			r.Evidence = append(r.Evidence, cutover.Approval{At: millis(), Review: req.Review, Isolation: req.Isolation})
			if r.Phase == cutover.Survey {
				r.Phase = cutover.Armed
				r.Authorized = millis()
				r.Groups = check.groups
			}
			return nil
		})
		if e == nil && check.Phase == cutover.Survey {
			e = a.Control.Enter(ctx, a.DB, a.Config)
		}
		if e != nil {
			return nil, errors.New("写入边界待核实，请保留现状并检查接管批次，不可回降")
		}
		for id, n := range check.pins {
			if !n.Admitted {
				a.Hub.Drop(id)
			}
		}
	case "finish", "complete":
		if (req.Action == "complete") != (check.Decision != "") {
			return check.Report, cutover.ErrScope
		}
		if !wire.ValidBatch(req.Flows) || check.blocked || check.Phase != cutover.Taking {
			return check.Report, errors.New("必须核实全部依赖并提供业务验收记录编号")
		}
		if e = a.finishTakeover(ctx, check, req); e != nil {
			return check.Report, e
		}
	default:
		return nil, errors.New("cutover status | approve | reapprove | finish | commit | complete")
	}
	updated, e := a.assess(ctx)
	if e != nil {
		return nil, errors.New("接管结果待核实，请重新查询")
	}
	return updated.Report, nil
}

// The first write permit for each agent is persisted before the admission
// response. Later reconnects must have the same disk identity.
func (a *App) admitCutover(ctx context.Context, id int64, h wire.Hello) error {
	if a.Control.Phase() != cutover.Taking || h.Startup.Survey == nil || h.Agent != "2.0.0" || h.Startup.State == "unverified" {
		return cutover.ErrScope
	}
	// After admission, in-flight v2 operations can legitimately need
	// reconciliation, but corrupt local state still cannot be accepted.
	switch h.Startup.Survey.Problem {
	case "GOST_CONFIG", "UNSAFE_JOURNAL", "JOURNAL_UNVERIFIED", "TAIL_INVALID", "LEGACY_ARCHIVE_UNVERIFIED", "ARCHIVE_IDENTITY":
		return cutover.ErrScope
	}
	if n, ok := a.Control.Pin(id); ok && n.Admitted && changedInstance(n.Instance, h.Startup.InstanceID, h.Startup.State) {
		state := a.Control.Snapshot()
		if state.Decision != nil {
			d := cutover.Drift{}
			affectedNode(state, d, id)
			if state.Suspend(d) {
				if err := a.Control.Update(ctx, func(live *cutover.Record) error { live.Suspend(d); return nil }); err != nil {
					return err
				}
			}
			return cutover.ErrScope
		}
	}
	if active, ok := a.info(id); ok && active.Active {
		return cutover.ErrScope
	}
	return a.Control.Update(ctx, func(r *cutover.Record) error {
		pin, ok := r.Nodes[id]
		if !ok || r.Phase != cutover.Taking || h.Startup.State != "present" || pin.Instance == "" {
			return cutover.ErrScope
		}
		if !pin.Admitted {
			if pin.Instance != h.Startup.InstanceID || pin.Evidence != cutover.Evidence(h) {
				return cutover.ErrScope
			}
			pin.Admitted = true
		} else if pin.Instance != h.Startup.InstanceID {
			return cutover.ErrScope
		}
		r.Nodes[id] = pin
		return nil
	})
}

func (a *App) startTakeover() {
	a.worker("activation", 2*time.Second, a.runTakeover)
}
