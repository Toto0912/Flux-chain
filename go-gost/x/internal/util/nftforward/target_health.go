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
	monitor    *forwardhealth.Monitor
	cancel     context.CancelFunc
	generation int64
	last       int64
}

func healthMonitor(it PlanItem) (*forwardhealth.Monitor, error) {
	if it.TargetHealth == nil || len(it.Targets) < 2 || (it.Role == "exit" && it.Strategy == "latency") {
		return nil, nil
	}
	nodes := make([]*config.ForwardNodeConfig, 0, len(it.Targets))
	for _, t := range it.Targets {
		nodes = append(nodes, &config.ForwardNodeConfig{Addr: net.JoinHostPort(t.IP, strconv.Itoa(t.Port))})
	}
	handler := it.Transport
	if it.Role == "exit" {
		handler = "relay"
	}
	return forwardhealth.New(it.TargetHealth, nodes, it.Strategy, handler, (&net.Dialer{}).DialContext)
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
		good, ok := available[net.JoinHostPort(t.IP, strconv.Itoa(t.Port))]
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
	for rid, h := range c.health {
		pi, ok := c.state.Items[rid]
		if ok && pi.State == "active" && pi.Item.Generation == h.generation && pi.Item.ServiceName == name && pi.LeaseUntil > time.Now().UnixMilli() {
			return h.monitor.Status()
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
	now := time.Now().UnixMilli()
	for rid, h := range c.health {
		pi, ok := c.state.Items[rid]
		if !ok || pi.State != "active" || pi.Item.Generation != h.generation || pi.LeaseUntil <= now || len(pi.Item.Targets) < 2 || pi.Item.TargetHealth == nil {
			h.cancel()
			delete(c.health, rid)
		}
	}
	var next *LocalState
	updates := make(map[string]int64)
	for rid, pi := range c.state.Items {
		if pi.State != "active" || pi.LeaseUntil <= now || pi.Item.TargetHealth == nil || len(pi.Item.Targets) < 2 {
			continue
		}
		h := c.health[rid]
		if h == nil {
			monitor, err := healthMonitor(pi.Item)
			if err != nil || monitor == nil {
				continue
			}
			run, cancel := context.WithCancel(ctx)
			h = &targetMonitor{monitor: monitor, cancel: cancel, generation: pi.Item.Generation}
			c.health[rid] = h
			go monitor.Run(run)
			continue
		}
		for _, s := range h.monitor.Status() {
			if s.LastProbeAt <= h.last || s.Egress != nil {
				continue
			}
			if !applyHealth(&pi.Item, s) {
				h.last = s.LastProbeAt
				continue
			}
			if next == nil {
				copyState := cloneLocalState(c.state)
				next = &copyState
			}
			next.Items[rid] = pi
			updates[rid] = s.LastProbeAt
		}
	}
	if next == nil {
		return
	}
	active, leases := buildAppliedList(next.Items, now)
	if err := c.backend.Apply(ctx, next.InstanceID, active, next.FencedTokens, leases); err != nil {
		return
	}
	snap, err := c.backend.Inspect(ctx, next.InstanceID)
	if err != nil {
		return
	}
	for rid := range updates {
		if _, reason := snap.verify(next.Items[rid], true); reason != "" {
			return
		}
	}
	if c.journal != nil && c.journal.Path() != "" {
		if err := c.journal.SaveWithBackup(*next); err != nil {
			return
		}
	}
	c.state = *next
	for rid, version := range updates {
		c.health[rid].last = version
	}
}
