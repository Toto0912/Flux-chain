package nftforward

import (
	"context"
	"strings"
)

// FIFOTargets reports only the selected target for new connections.
func (c *Coordinator) FIFOTargets() map[string]string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := map[string]string{}
	now := c.wallNowMs()
	for _, pi := range c.state.Items {
		it := pi.Item
		if pi.State != "active" || c.leaseLeftLocked(pi, now, c.monoNow()) <= 0 || it.Role != "exit" || it.Strategy != "fifo" || it.ServiceName == "" {
			continue
		}
		if targets := activeTargets(it); len(targets) > 0 {
			if pi.DNS == nil || c.readyDNSLocked(pi) {
				out[it.ServiceName] = configuredDestination(targets[0])
			}
		}
	}
	return out
}

// BusinessTargets reports observed conntrack destinations, including old flows.
func (c *Coordinator) BusinessTargets(ctx context.Context) (map[string]string, error) {
	c.mu.Lock()
	exits := make([]PersistedItem, 0)
	for _, pi := range c.state.Items {
		if pi.Item.Role == "exit" && (pi.DNS == nil || c.readyDNSLocked(pi)) && pi.Item.ServiceName != "" && pi.State == "active" && c.leaseLeftLocked(pi, c.wallNowMs(), c.monoNow()) > 0 {
			exits = append(exits, pi)
		}
	}
	c.mu.Unlock()

	out := make(map[string]string)
	if len(exits) == 0 {
		return out, nil
	}
	flows, err := c.backend.ListConntrack(ctx)
	if err != nil {
		return nil, err
	}
	services := make(map[uint16]PersistedItem, len(exits))
	for _, pi := range exits {
		services[pi.Token] = pi
	}
	ambiguous := make(map[string]bool)
	for _, f := range flows {
		pi := services[f.Token]
		svc := strings.TrimSuffix(pi.Item.ServiceName, "_udp")
		if svc == "" || f.ReplySrc == "" || f.ReplyPort == 0 || ambiguous[svc] {
			continue
		}
		dst := businessDestination(pi, f)
		if prior, ok := out[svc]; dst == "" || ok && prior != dst {
			delete(out, svc)
			ambiguous[svc] = true
			continue
		}
		out[svc] = dst
	}
	return out, nil
}
