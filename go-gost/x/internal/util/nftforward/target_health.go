package nftforward

import (
	"context"
	"net"
	"strconv"
	"time"

	"github.com/go-gost/x/config"
	"github.com/go-gost/x/internal/util/forwardhealth"
)

type healthSettings = config.ForwardTargetHealthConfig

type targetMonitor struct {
	monitor *forwardhealth.Monitor
	cancel  context.CancelFunc
	last    int64
}

// An exit may use one configured probe for its TCP/UDP pair. Ordinary
// forwards, and exits with both probes enabled, keep protocol-local results.
func healthProtocol(it PlanItem) string {
	h := it.TargetHealth
	if it.Role == "exit" && h != nil && h.TCP != (h.UDPMode != "off") {
		if h.TCP {
			return "tcp"
		}
		return "udp"
	}
	return it.Transport
}

func healthKey(it PlanItem) string {
	if it.Role == "exit" {
		it.ResourceID = ""
		it.ServiceName = ""
		it.ProbePort = 0
		it.Transport = healthProtocol(it)
	}
	return ComputePlanDigest([]PlanItem{it})
}

func (c *Coordinator) healthGroupsLocked(now int64, mono time.Time) map[string][]string {
	groups := make(map[string][]string)
	for rid, pi := range c.state.Items {
		if pi.State != "active" || c.leaseLeftLocked(pi, now, mono) <= 0 || pi.Item.TargetHealth == nil || len(pi.Item.Targets) < 2 {
			continue
		}
		// STUN observes egress independently. It must never certify or
		// disable a business IP. DNS owns all direct probes for these rules.
		if pi.DNS != nil && (healthProtocol(pi.Item) != "udp" || pi.Item.TargetHealth.UDPMode != "stun") {
			continue
		}
		key := healthKey(pi.Item)
		groups[key] = append(groups[key], rid)
	}
	return groups
}

func healthHost(t TargetSpec) string {
	if t.IP == "" {
		return t.Host
	}
	return NormalizeAddr(t.IP)
}

func healthMonitor(it PlanItem) (*forwardhealth.Monitor, error) {
	if it.TargetHealth == nil || len(it.Targets) < 2 || (it.Role == "exit" && it.Strategy == "latency") {
		return nil, nil
	}
	nodes := make([]*config.ForwardNodeConfig, 0, len(it.Targets))
	for _, t := range it.Targets {
		nodes = append(nodes, &config.ForwardNodeConfig{Addr: net.JoinHostPort(healthHost(t), strconv.Itoa(t.Port))})
	}
	handler := healthProtocol(it)
	dial := func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		addr, err := it.TargetPolicy.Pin(ctx, endpoint)
		if err != nil {
			return nil, err
		}
		return (&net.Dialer{}).DialContext(ctx, network, addr)
	}
	return forwardhealth.New(it.TargetHealth, nodes, it.Strategy, handler, dial)
}

// Health decides admission of new flows only. An empty pool must leave the managed
// listener guard in place and must not remove existing connection accounting.
func applyHealth(it *PlanItem, s forwardhealth.Snapshot) bool {
	if s.LastProbeAt <= 0 || s.Egress != nil || len(s.Targets) != len(it.Targets) {
		return false
	}
	available := make(map[string]bool)
	for _, sample := range s.Targets {
		good := sample.Available && !s.AllUnavailable
		if it.Strategy == "latency" || it.Strategy == "fifo" {
			good = good && sample.Target == s.SelectedTarget
		}
		available[sample.Target] = good
	}
	targets := append([]TargetSpec(nil), it.Targets...)
	changed := false
	for i, t := range targets {
		good, ok := available[net.JoinHostPort(NormalizeAddr(t.IP), strconv.Itoa(t.Port))]
		if !ok {
			return false
		}
		if (t.Healthy == nil || *t.Healthy) != good {
			changed = true
		}
		targets[i].Healthy = &good
	}
	if changed {
		it.Targets = targets
	}
	return changed
}

func (c *Coordinator) TargetStatus(name string) map[string]forwardhealth.Snapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, pi := range c.state.Items {
		if pi.State == "active" && pi.Item.ServiceName == name && c.leaseLeftLocked(pi, c.wallNowMs(), c.monoNow()) > 0 {
			if pi.DNS != nil {
				if !c.readyDNSLocked(pi) {
					return nil
				}
				if ob := c.dns.live[groupName(pi.Item)]; ob != nil && len(ob.status[healthProtocol(pi.Item)].Targets) > 0 {
					return ob.status
				}
			}
			if h := c.health[healthKey(pi.Item)]; h != nil {
				return h.monitor.Status()
			}
		}
	}
	return nil
}

func (c *Coordinator) refreshTargets(ctx context.Context) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.journalCorrupt || ctx.Err() != nil {
		return
	}
	if c.health == nil {
		c.health = make(map[string]*targetMonitor)
	}
	now, mono := c.wallNowMs(), c.monoNow()
	groups := c.healthGroupsLocked(now, mono)
	for key, h := range c.health {
		if len(groups[key]) == 0 {
			h.cancel()
			delete(c.health, key)
		}
	}
	var next *LocalState
	versions := make(map[string]int64)
	var updates []string
	for key, ids := range groups {
		item := c.state.Items[ids[0]].Item
		h := c.health[key]
		if h == nil {
			monitor, err := healthMonitor(item)
			if err != nil || monitor == nil {
				continue
			}
			run, cancel := context.WithCancel(ctx)
			c.health[key] = &targetMonitor{monitor: monitor, cancel: cancel}
			go monitor.Run(run)
			continue
		}
		s, ok := h.monitor.Status()[healthProtocol(item)]
		if !ok || s.LastProbeAt < h.last || s.Egress != nil {
			continue
		}
		versions[key] = s.LastProbeAt
		for _, rid := range ids {
			pi := c.state.Items[rid]
			if c.leaseLeftLocked(pi, now, mono) < time.Second || !applyHealth(&pi.Item, s) {
				continue
			}
			if next == nil {
				copyState := cloneLocalState(c.state)
				next = &copyState
			}
			next.Items[rid] = pi
			updates = append(updates, rid)
		}
	}
	if next != nil {
		if _, err := c.applyStateLocked(ctx, *next, now, "", nil); err != nil {
			return
		}
		snap, err := c.backend.Inspect(ctx, next.InstanceID)
		if err != nil {
			return
		}
		for _, rid := range updates {
			if _, reason := snap.verify(next.Items[rid], true); reason != "" {
				return
			}
		}
		next.SnapshotGen++
		if c.journal != nil && c.journal.Path() != "" {
			if err := c.journal.SaveWithBackup(*next); err != nil {
				return
			}
		}
		c.state = *next
	}
	for key, version := range versions {
		c.health[key].last = version
	}
}
