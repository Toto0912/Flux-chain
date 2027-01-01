package httpapi

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func (b *probeCycle) current() bool {
	m := b.app.routes
	m.Lock()
	defer m.Unlock()
	return b.run.ctx.Err() == nil && m.active[b.ID] == b.run && m.connected(b.state.pinned) && m.fresh(b.state.stamps, b.state.pinned)
}

func (a *App) probeCycle(p *probeRun) Row {
	m := a.routes
	cancelled := probeStatus("CANCELLED", "链配置或节点会话已变更，本轮探测已取消")
	f, e := a.chain(p.ctx, p.id)
	if e != nil || f.I("status") != 1 || f.S("pending_operation") != "" {
		return cancelled
	}
	l, e := loadLayout(p.ctx, a.DB, f)
	if e != nil {
		return probeStatus("FAILED", "链路端口记录待核实")
	}
	g, e := route.Plan(l)
	if e != nil {
		return probeStatus("FAILED", "部署路径或端点配置不匹配，请核对链配置")
	}
	r := &record{id: wire.ID(), deploy: wire.ID(), rev: f.I("confirmed_rev"), updated: f.I("updated_time"), pinned: activeSessions{}, stamps: map[reportedSlot]string{}, started: millis(), round: 1}
	b := &probeCycle{Graph: g, app: a, run: p, state: r, decision: Row{}, result: route.Results{}, warnings: []string{}, budget: time.Duration(max(30000, min(120000, 2*g.Interval))) * time.Millisecond}
	b.segment = b.measure
	b.verify = b.whole
	ready := true
	for _, id := range g.Members() {
		i, on := a.info(id)
		if !on || !i.Active {
			r.pinned[id] = ""
			b.warnings = append(b.warnings, fmt.Sprintf("节点「%s」离线", l.Name(id)))
			if id == l.Entry {
				ready = false
			}
			continue
		}
		r.pinned[id] = i.ID
		if !wire.Has(i.Hello.Features, probeFeatures(l.Definition, id)...) {
			ready = false
			b.warnings = append(b.warnings, fmt.Sprintf("节点「%s」缺少分段探测能力", l.Name(id)))
		}
	}
	m.Lock()
	prev := m.cache[p.id]
	m.Unlock()
	if prev != nil && prev.updated == r.updated && prev.rev == r.rev && maps.Equal(prev.pinned, r.pinned) {
		b.estimate(prev.mean)
		r.deploy = prev.deploy
		r.round = prev.round + 1
		r.Stats = prev.Stats
	}
	if g.NFT {
		if a.nftProbe == nil || a.nftProbe(b) != nil {
			ready = false
			b.warnings = append(b.warnings, "nftables 探测端点或出口地址待确认")
		}
	}
	var v *route.Verification
	if ready {
		b.reuseSegments(prev)
		v = b.runChecks()
	} else {
		for _, e := range b.Primary {
			s := unavailable("UNSUPPORTED")
			s.Role = "PRIMARY"
			b.result[e.ID] = s
		}
		v = g.Decision(b.result, g.Paths[g.Selected()].Active, r.round)
		v.Uncertain = true
		r.sampled = millis()
	}
	if !a.chains.claimBackground(p.id) {
		return cancelled
	}
	defer a.chains.release(p.id)
	if !b.current() {
		return cancelled
	}
	idx, target, change := v.Outcome()
	paths := l.Paths
	if !v.Uncertain {
		paths = v.Save(idx, target)
	} else {
		b.warnings = append(b.warnings, "分段或整链证据不足，保留上次确认路径")
	}
	if change && a.managed {
		if e = a.beginPath(p.ctx, b, idx, target, paths); e != nil {
			return probeStatus("FAILED", "路径变更尚未确认，等待核实候选成员")
		}
	} else if change && l.NFT {
		if a.nftSwitch == nil || a.nftSwitch(p.ctx, b, idx, target, paths) != nil {
			return probeStatus("FAILED", "路径切换回执待核实")
		}
	} else {
		persist := paths
		if v.Uncertain {
			persist = nil
		}
		if e = b.persist(p.ctx, idx, target, persist, change); e != nil {
			return probeStatus("FAILED", "路径未确认，正在核对原配置")
		}
	}
	if !b.current() {
		return cancelled
	}
	b.decision["reason"] = v.Reason(change)
	r.Snapshot = v.Render(idx, paths[idx], b.result, b.decision, r.Stats)
	r.at = millis()
	r.Body["roundId"] = r.id
	r.Body["deploymentId"] = r.deploy
	r.Body["startedAt"] = r.started
	r.Body["sampledAt"] = r.sampled
	r.Body["warnings"] = b.warnings
	r.size = len(route.Encode(r.Body)) + len(route.Encode(r.Samples))
	if len(r.stamps) > 0 {
		r.results = b.result
		r.size += len(route.Encode(r.results))
	}
	m.Lock()
	if m.active[p.id] == p && p.ctx.Err() == nil && m.fresh(r.stamps, r.pinned) {
		m.evict(p.id)
		m.cache[p.id] = r
		m.order = append(m.order, p.id)
		m.bytes += r.size
		for m.bytes > 64<<20 && len(m.order) > 0 {
			m.evict(m.order[0])
		}
	}
	m.Unlock()
	switch {
	case v.Uncertain:
		return probeStatus("FAILED", "证据不足，保留上次确认路径")
	case change:
		return probeStatus("SWITCHED", "已切换至验证通过的路径")
	case !v.Verified():
		return probeStatus("KEPT", "没有测通可确认的路径，保留上次配置")
	default:
		return probeStatus("KEPT", "探测完成，当前路径保持不变")
	}
}

// Capture the incumbent before changing either service. In particular the
// result of a timed out UpdateService is unknown until reconciled.
func (b *probeCycle) persist(ctx context.Context, idx int, target string, paths []route.Path, change bool) error {
	a, r := b.app, b.state
	if change {
		err := a.DB.Tx(ctx, func(tx *sql.Tx) error {
			if e := lockChain(ctx, tx, b.Rule); e != nil {
				return e
			}
			old := b.Rule.Copy()
			old["candidate"] = idx
			return createJournal(ctx, tx, b.ID, "probe", nil, old)
		})
		if err != nil {
			return err
		}
		if !b.current() {
			return store.ErrConflict
		}
		if b.Strategy == "latency" && b.Multi() {
			n := b.Target(target)
			if n < 0 {
				return store.ErrConflict
			}
			if e := a.action(ctx, r.pinned, b.Pin(idx, n, a.Auth.Keys.EchoKey())); e != nil {
				return e
			}
		}
		if idx != b.Selected() || b.Paths[b.Selected()].PathPending || b.Paths[b.Selected()].PairPending {
			if e := a.action(ctx, r.pinned, b.Ingress(idx, true, false)); e != nil {
				return e
			}
		}
		r.updated = max(millis(), r.updated+1)
	}
	if !b.current() {
		return store.ErrConflict
	}
	return a.DB.Tx(ctx, func(tx *sql.Tx) error {
		if !change {
			if e := lockChain(ctx, tx, b.Rule); e != nil {
				return e
			}
		}
		raw := b.Rule.S("paths_json")
		if paths != nil {
			raw = route.Encode(paths)
		}
		if e := store.RequireOne(ctx, tx, `UPDATE forward_chain SET selected_path_index=?,paths_json=?,last_probe_time=?,updated_time=?
 WHERE id=? AND status=1 AND updated_time=? AND confirmed_rev <=> ? AND selected_path_index=?`,
			idx, raw, r.started, r.updated, b.ID, b.Rule.I("updated_time"), b.Rule["confirmed_rev"], b.Index()); e != nil {
			return e
		}
		if change {
			return finishJournal(ctx, tx, b.ID, "probe", false)
		}
		return nil
	})
}
func (a *App) restoreProbe(ctx context.Context, f, j Row) error {
	l, err := loadLayout(ctx, a.DB, f)
	if err != nil || len(l.Paths) == 0 || l.NFT {
		return store.ErrConflict
	}
	old, err := savedChain(j.S("previous_config"))
	if err != nil || old.I("id") != l.ID || old.I("updated_time") != f.I("updated_time") {
		return store.ErrConflict
	}
	idx := l.Selected()
	pinned := activeSessions{}
	nodes := []int64{l.Entry}
	if l.Multi() && l.Strategy == "latency" {
		nodes = append(nodes, l.Paths[idx].Exit().ID)
	}
	for _, id := range nodes {
		i, ok := a.info(id)
		if !ok || !i.Active {
			return store.ErrConflict
		}
		pinned[id] = i.ID
	}
	if l.Multi() && l.Strategy == "latency" {
		target := max(0, l.Target(l.Paths[idx].Active))
		if err = a.action(ctx, pinned, l.Pin(idx, target, a.Auth.Keys.EchoKey())); err != nil {
			if wire.Missing(err) {
				return a.rebuildProbe(ctx, l, nodes)
			}
			return err
		}
	}
	if err = a.action(ctx, pinned, l.Ingress(idx, true, false)); err != nil {
		if wire.Missing(err) {
			return a.rebuildProbe(ctx, l, []int64{l.Entry})
		}
		return err
	}
	if !a.currentAll(pinned) {
		return store.ErrConflict
	}
	a.routes.forget(l.ID)
	return a.finishJournal(ctx, l.ID, "probe", false)
}

// During recovery a restarted node may have lost its service file. A
// definitive missing-service receipt permits a targeted rebuild, while a
// transport error alone can only leave the old intent pending.
func (a *App) rebuildProbe(ctx context.Context, l route.Layout, nodes []int64) error {
	only := map[int64]bool{}
	for _, node := range nodes {
		only[node] = true
	}
	prev := l.Rule.View()
	prev["repairNodes"] = only
	err := store.RequireOne(ctx, a.DB, "UPDATE chain_cleanup SET kind='repair',resources=?,previous_config=? WHERE chain_id=? AND kind='probe'",
		route.Encode(filterRefs(l.Resources(), only)), route.Encode(prev), l.ID)
	if err == nil {
		a.routes.forget(l.ID)
	}
	return err
}
