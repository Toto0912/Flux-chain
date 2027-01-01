package httpapi

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/panel/internal/session"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

type reportedSlot struct {
	node       int64
	kind, name string
}
type reportedValue struct {
	session, address string
	at               int64
}
type probeRun struct {
	id              int64
	manual, running bool
	ctx             context.Context
	cancel          context.CancelFunc
}
type record struct {
	results route.Results
	route.Snapshot
	pinned                             activeSessions
	stamps                             map[reportedSlot]string
	id, deploy                         string
	at, started, sampled, updated, rev int64
	round, size                        int
	mean                               time.Duration
}
type routeMonitor struct {
	sync.Mutex
	app         *App
	inventories sync.Map
	reports     map[reportedSlot]reportedValue
	active      map[int64]*probeRun
	manual      map[int64]Row
	wake        chan struct{}
	queue       []*probeRun
	streak      int
	seen        map[int64]int64
	cache       map[int64]*record
	order       []int64
	bytes       int
	slots       probeSlots
}

func newMonitor(a *App) *routeMonitor {
	return &routeMonitor{app: a, active: map[int64]*probeRun{}, manual: map[int64]Row{}, wake: make(chan struct{}, 2), cache: map[int64]*record{}, seen: map[int64]int64{}, reports: map[reportedSlot]reportedValue{}, slots: newProbeSlots()}
}

// A display-only edit advances the row timestamp but leaves every probe
// endpoint unchanged. Keep the original readings and their expiry. Readers
// may still be using the previous record outside the monitor lock.
func (m *routeMonitor) renamed(old Row, updated int64) {
	m.Lock()
	defer m.Unlock()
	id := old.I("id")
	r := m.cache[id]
	if r == nil || r.updated != old.I("updated_time") || r.rev != old.I("confirmed_rev") {
		delete(m.seen, id)
		return
	}
	next := *r
	next.updated = updated
	m.cache[id] = &next
}

func (m *routeMonitor) forget(id int64) {
	m.Lock()
	defer m.Unlock()
	if p := m.active[id]; p != nil {
		p.cancel()
		m.queue = slices.DeleteFunc(m.queue, func(x *probeRun) bool { return x == p })
		delete(m.active, id)
	}
	delete(m.manual, id)
	delete(m.seen, id)
	m.evict(id)
}
func (m *routeMonitor) evict(id int64) {
	if old := m.cache[id]; old != nil {
		m.bytes -= old.size
		delete(m.cache, id)
		m.order = slices.DeleteFunc(m.order, func(i int64) bool { return i == id })
	}
}

var exitKey = regexp.MustCompile("^fcx_[0-9]+_[a-f0-9]+(_udp)?$")
var domainKey = regexp.MustCompile("^[0-9]{1,19}:[0-9]{1,19}:T[1-4]$")

func (m *routeMonitor) disconnected(i session.Info) {
	m.Lock()
	defer m.Unlock()
	maps.DeleteFunc(m.reports, func(k reportedSlot, v reportedValue) bool { return k.node == i.NodeID && v.session == i.ID })
}
func (m *routeMonitor) receive(i session.Info, o wire.Event) {
	kind, items := "fifo", o.FIFO
	if o.Business != nil {
		kind, items = "business", o.Business
	}
	if o.Domain != nil {
		kind, items = "domain", o.Domain
	}
	if len(items) > 64 {
		return
	}
	m.Lock()
	defer m.Unlock()
	if !m.app.current(i.NodeID, i.ID) {
		return
	}
	at := millis()
	for name, value := range items {
		if kind == "domain" {
			if !domainKey.MatchString(name) {
				continue
			}
			if v, err := strconv.ParseUint(value, 10, 64); value != "" && (err != nil || v == 0) {
				continue
			}
		} else if len(name) > 100 || len(value) > 320 || !exitKey.MatchString(name) {
			continue
		}
		key := reportedSlot{i.NodeID, kind, name}
		if value == "" {
			delete(m.reports, key)
			continue
		}
		if _, known := m.reports[key]; !known && len(m.reports) >= 65536 {
			continue
		}
		m.reports[key] = reportedValue{i.ID, value, at}
	}
}
func (m *routeMonitor) value(slot reportedSlot, sid string) string {
	v := m.reports[slot]
	if sid == "" || v.session != sid || slot.kind != "business" && millis()-v.at >= 20000 {
		return ""
	}
	return v.address
}
func (a *App) reportedTarget(f Row, fifo bool) string {
	if f.I("status") != 1 || f.S("pending_operation") != "" {
		return ""
	}
	kind := "business"
	if fifo {
		kind = "fifo"
		if f.S("strategy") != "fifo" || f.S("probe_mode") == "udp_stun" {
			return ""
		}
	} else if f.S("strategy") != "round" && f.S("strategy") != "rand" {
		return ""
	}
	d, err := route.Define(f, nil)
	if err != nil || !d.Multi() {
		return ""
	}
	paths, err := route.ReadPaths(f)
	if err != nil || d.Index() < 0 || d.Index() >= len(paths) {
		return ""
	}
	p := paths[d.Index()]
	if p.PairPending || p.PathPending || len(p.Hops) == 0 {
		return ""
	}
	exit := p.Exit()
	name := d.Service(exit)
	if fifo && d.Protocol == "udp" && d.Mode == "udp_echo" {
		name += "_udp"
	}
	i, ok := a.info(exit.ID)
	if !ok || !i.Active {
		return ""
	}
	m := a.routes
	m.Lock()
	address := m.value(reportedSlot{exit.ID, kind, name}, i.ID)
	m.Unlock()
	if j := d.Target(address); address != "" && j >= 0 {
		return d.Targets[j]
	}
	return ""
}
func (m *routeMonitor) fresh(stamps map[reportedSlot]string, sessions activeSessions) bool {
	for k, value := range stamps {
		if m.value(k, sessions[k.node]) != value {
			return false
		}
	}
	return true
}
func (m *routeMonitor) connected(sessions activeSessions) bool {
	for node, sid := range sessions {
		if sid == "" {
			if m.app.online(node) {
				return false
			}
		} else if !m.app.current(node, sid) {
			return false
		}
	}
	return true
}
func (m *routeMonitor) summary(f Row) (Row, Row) {
	data, manual, _ := m.get(f, false)
	return data, manual
}
func (m *routeMonitor) get(f Row, touch bool) (Row, Row, *record) {
	id := f.I("id")
	m.Lock()
	manual := m.manual[id]
	r := m.cache[id]
	if r != nil && (r.updated != f.I("updated_time") || r.rev != f.I("confirmed_rev") || !m.connected(r.pinned)) {
		r = nil
	}
	change := r != nil && !m.fresh(r.stamps, r.pinned)
	if change {
		r = nil
	}
	if r != nil && touch {
		m.order = append(slices.DeleteFunc(m.order, func(n int64) bool { return n == id }), id)
	}
	p := m.active[id]
	running := p != nil && p.running
	m.Unlock()
	now := millis()
	out := Row{"state": "WAITING", "effectivePlan": "segmented"}
	if r != nil {
		out["snapshotId"] = r.id
		out["finishedAt"] = r.at
		out["state"] = r.State
		if f.S("strategy") == "fifo" {
			out["serverTime"] = now
			if a := m.app.reportedTarget(f, true); a != "" {
				d, _ := route.Define(f, nil)
				col := (&route.Graph{Layout: route.Layout{Definition: d}, Measure: d.Targets})
				if d.Mode == "udp_echo" {
					col.Measure = d.Echoes()
				}
				if n := col.Column(a); n >= 0 {
					out["fifoTarget"] = Row{"address": a, "targetRef": fmt.Sprint("T", n+1)}
				}
			}
		}
	}
	switch {
	case f.I("status") != 1:
		out["state"] = "PAUSED"
	case change:
		out["dnsRefreshing"] = true
		out["serverTime"] = now
		out["confirmedRev"] = f.I("confirmed_rev")
	case f.S("pending_operation") != "":
		out["state"] = "PENDING"
	case r != nil && now-r.sampled > max(30000, 2*f.I("probe_interval_ms")):
		out["state"] = "STALE"
	case running:
		out["state"] = "RUNNING"
	}
	return out, manual, r
}
func topology(c *Call) Result {
	f, err := c.chain(c.Ctx, c.Body.I("id"))
	if err != nil {
		return Fail("转发链不存在")
	}
	out, _, r := c.routes.get(f, true)
	out["chainId"] = f.I("id")
	out["effectiveEngine"] = f.S("effective_engine")
	out["confirmedRev"] = f.I("confirmed_rev")
	out["serverTime"] = millis()
	out["lastBusinessTarget"] = nullString(c.reportedTarget(f, false))
	if snapshot := input(c.Body, "snapshotId"); snapshot != "" {
		if r == nil || r.id != snapshot {
			return Fail("快照已更换，请刷新拓扑")
		}
		if c.Body["cursor"] != nil && !validNumber(c.Body, "cursor", 0, int64(len(r.Samples))) {
			return Fail("分页参数无效")
		}
		offset := int(c.Body.I("cursor"))
		page, count := r.Page(input(c.Body, "logicalEdgeId"), offset)
		if offset > count {
			return Fail("分页参数无效")
		}
		out["samples"] = page
		out["total"] = count
	} else if r != nil {
		if r.id == c.Body.S("knownSnapshotId") {
			out["unchanged"] = true
		} else {
			maps.Copy(out, r.Body)
			out["comparisonStats"] = r.Stats.View()
		}
	} else {
		out["protocol"] = f.S("protocol")
		out["probeMode"] = f.S("probe_mode")
		out["strategy"] = f.S("strategy")
		why := "等待探测"
		if out.Bool("dnsRefreshing") {
			why = "出口地址已变化，正在补测"
		}
		l, e := loadLayout(c.Ctx, c.DB, f)
		if e != nil || len(l.Paths) == 0 {
			why = "等待部署有效路径"
		} else if g, e := route.Plan(l); e == nil {
			maps.Copy(out, g.Base(l.Selected(), l.Paths[l.Selected()], nil, nil))
			if out["selected"].(Row).Bool("pending") && f.I("status") == 1 {
				out["state"] = "PENDING"
			}
		} else {
			why = "部署路径或端点配置不匹配，请核对链配置"
		}
		out["warnings"] = []string{why}
	}
	return OK(out)
}

func probeStatus(state, message string) Row { return Row{"state": state, "message": message} }
func (m *routeMonitor) submit(id int64, manual bool) Row {
	m.Lock()
	defer m.Unlock()
	if m.app.ctx.Err() != nil {
		return probeStatus("BUSY", "探测任务已停止")
	}
	p := m.active[id]
	if p == nil {
		if len(m.queue) >= 32 || !manual && len(m.queue) >= 31 {
			return probeStatus("BUSY", "探测队列繁忙，请稍后重试")
		}
		ctx, cancel := context.WithCancel(m.app.ctx)
		p = &probeRun{id: id, ctx: ctx, cancel: cancel}
		m.active[id] = p
		m.queue = append(m.queue, p)
		select {
		case m.wake <- struct{}{}:
		default:
		}
	}
	if !manual {
		return nil
	}
	// A queued automatic job joins the manual queue in click order.
	if !p.manual && !p.running {
		if j := slices.Index(m.queue, p); j >= 0 && j < len(m.queue)-1 {
			copy(m.queue[j:], m.queue[j+1:])
			m.queue[len(m.queue)-1] = p
		}
	}
	p.manual = true
	if p.running {
		m.manual[id] = probeStatus("RUNNING", "手动探测中")
	} else {
		m.manual[id] = probeStatus("QUEUED", "等待探测")
	}
	return m.manual[id]
}
func manualProbe(c *Call) Result {
	id := c.Body.I("id")
	f, e := c.chain(c.Ctx, id)
	if e != nil {
		return Fail("转发链不存在")
	}
	if f.S("pending_operation") != "" {
		return Fail("转发链正在协调节点资源")
	}
	if f.I("status") != 1 {
		return Fail("转发链已暂停，请启用后再探测")
	}
	r := c.routes.submit(id, true)
	if r.S("state") == "BUSY" {
		return Fail(r.S("message"))
	}
	return OK(r)
}
func (m *routeMonitor) pop() *probeRun {
	m.Lock()
	defer m.Unlock()
	if len(m.queue) == 0 {
		return nil
	}
	index := 0
	for j, p := range m.queue {
		if p.manual == (m.streak < 2) {
			index = j
			break
		}
	}
	p := m.queue[index]
	if p.manual {
		m.streak++
		m.manual[p.id] = probeStatus("RUNNING", "手动探测中")
	} else {
		m.streak = 0
	}
	m.queue = slices.Delete(m.queue, index, index+1)
	p.running = true
	m.seen[p.id] = millis()
	return p
}
func (m *routeMonitor) execute(p *probeRun) {
	var result Row
	defer func() {
		if recover() != nil {
			slog.Error("chain probe failed")
			result = probeStatus("FAILED", "探测结果异常")
		}
		p.cancel()
		m.Lock()
		defer m.Unlock()
		if m.active[p.id] == p {
			if p.manual {
				m.manual[p.id] = result
			} else {
				delete(m.manual, p.id)
			}
			if result.S("state") == "CANCELLED" {
				delete(m.seen, p.id)
			}
			delete(m.active, p.id)
		}
	}()
	result = m.app.probeCycle(p)
}
func (a *App) startProbes() {
	m := a.routes
	for n := 0; n < 2; n++ {
		a.tasks.Add(1)
		go func() {
			defer a.tasks.Done()
			for a.ctx.Err() == nil {
				if p := m.pop(); p != nil {
					m.execute(p)
					continue
				}
				select {
				case <-m.wake:
				case <-a.ctx.Done():
					return
				}
			}
		}()
	}
	a.worker("chain-probes", time.Second, func(ctx context.Context) error {
		rows, e := store.Rows(ctx, a.DB, `SELECT c.id,c.probe_interval_ms,c.last_probe_time FROM forward_chain c LEFT JOIN chain_cleanup j ON j.chain_id=c.id WHERE c.status=1 AND j.chain_id IS NULL ORDER BY c.last_probe_time,c.id`)
		if e != nil {
			return e
		}
		now := millis()
		for _, f := range rows {
			id := f.I("id")
			m.Lock()
			t := m.seen[id]
			r := m.cache[id]
			changed := r != nil && (!m.connected(r.pinned) || !m.fresh(r.stamps, r.pinned))
			m.Unlock()
			if t == 0 || now-t >= max(5000, f.I("probe_interval_ms")) || changed && now-t >= 2000 {
				if status := m.submit(id, false); status != nil {
					break
				}
			}
		}
		return nil
	})
}

// A change to a domain stamp requires an entirely new round.
func domainSlot(node, id, rev int64, target string) reportedSlot {
	return reportedSlot{node, "domain", fmt.Sprintf("%d:%d:%s", id, rev, strings.ToUpper(target))}
}
