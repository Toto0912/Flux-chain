package nftforward

import (
	"context"
	"errors"
	"net"
	"strconv"
	"time"

	"github.com/go-gost/x/config"
	"github.com/go-gost/x/internal/util/forwardhealth"
	"github.com/go-gost/x/internal/util/stunprobe"
)

type domainDial func(context.Context, string, string) (net.Conn, error)

// A target can wait behind the per-node and per-rule probe limits.
// Recheck scope immediately before the numeric dial, outside the socket I/O.
func (c *Coordinator) checkedDial(dial domainDial, allowedLocked func() bool) domainDial {
	if dial == nil {
		dial = (&net.Dialer{}).DialContext
	}
	return func(ctx context.Context, network, dst string) (net.Conn, error) {
		c.mu.Lock()
		ok := ctx.Err() == nil && allowedLocked()
		c.mu.Unlock()
		if !ok {
			return nil, errors.New("probe scope changed")
		}
		return dial(ctx, network, dst)
	}
}

type dnsCandidate struct {
	IP, EchoIP, Reason string
	Attempt, Success   int64
	Pending            bool
}
type domainObservation struct {
	targets    map[string]dnsCandidate
	status     map[string]forwardhealth.Snapshot
	nextHealth time.Time
}

func (g domainGroup) candidate(i int, answers map[dnsKey]dnsAnswer, now int64) dnsCandidate {
	item := g.pair[0].Item
	t := item.Targets[i]
	old := g.pair[0].DNS.Addresses[t.TargetID]
	obs := g.candidates[t.TargetID]
	if !g.lookup {
		retry := obs.Pending
		obs.Pending = false
		if obs.Reason == "HEALTH_FAILED" {
			obs.Reason = ""
		}
		if retry && g.filter.accepts(obs.IP, t.Port) {
			if name, port := echoAddress(item, i); name == "" || g.filter.accepts(obs.EchoIP, port) {
				// The candidate was looked up then, not on this health tick.
				obs.Success = obs.Attempt
				return obs
			}
			obs.Reason = "ECHO_REJECTED"
		}
		obs.IP = t.IP
		obs.EchoIP = old.EchoIP
		return obs
	}
	data := dnsCandidate{IP: t.IP, Attempt: now, Success: max(old.Success, obs.Success)}
	host := domainName(t.Host)
	if host != "" {
		value, reason := g.filter.first(answers[dnsKey{item.Family, host}], t.Port)
		data.Reason = reason
		if value != "" {
			data.IP = value
			data.Success = now
		}
	} else {
		// A fixed business IP is not a successful DNS lookup. A separate
		// echo name has its own query and can fail independently.
		name, _ := echoAddress(item, i)
		if domainName(name) == "" {
			data.Attempt = 0
		}
	}
	if !g.filter.accepts(data.IP, t.Port) {
		data.IP = ""
		if data.Reason == "" {
			data.Reason = "POLICY_REJECTED"
		}
	}
	if name, port := echoAddress(item, i); name != "" {
		var reason string
		switch echo := domainName(name); {
		case echo != "" && echo == host:
			data.EchoIP = data.IP
		case echo != "":
			data.EchoIP, reason = g.filter.first(answers[dnsKey{item.Family, echo}], port)
			if data.EchoIP == "" {
				data.EchoIP = old.EchoIP
			}
		default:
			data.EchoIP = name
		}
		if !g.filter.accepts(data.EchoIP, port) {
			data.EchoIP = ""
			reason = "ECHO_REJECTED"
		}
		if host == "" && domainName(name) != "" && reason == "" {
			data.Success = now
		}
		if data.Reason == "" {
			data.Reason = reason
		}
	}
	return data
}

func healthApplicable(it PlanItem) bool {
	h := it.TargetHealth
	if h == nil || len(it.Targets) < 2 || it.Role == "exit" && it.Strategy == "latency" {
		return false
	}
	return healthProtocol(it) == "tcp" && h.TCP || healthProtocol(it) == "udp" && (h.UDPMode == "echo" || h.UDPMode == "echo_fixed")
}

// A separate echo host checks the echo service only. It never certifies
// a replacement business IP and is never written into a DNAT target.
func directCheck(it PlanItem, i int) bool {
	if !healthApplicable(it) {
		return false
	}
	if healthProtocol(it) == "tcp" {
		return true
	}
	name, _ := echoAddress(it, i)
	if name == "" {
		return true
	}
	t := it.Targets[i]
	return domainName(t.Host) != "" && domainName(name) == domainName(t.Host) || NormalizeAddr(name) == NormalizeAddr(t.IP)
}

func probeDomain(ctx context.Context, p PersistedItem, filter endpointFilter, dial domainDial) forwardhealth.Snapshot {
	it := p.Item
	if !healthApplicable(it) {
		return forwardhealth.Snapshot{}
	}
	h := *it.TargetHealth
	nodes := make([]*config.ForwardNodeConfig, len(it.Targets))
	if len(h.UDPTargets) > 0 {
		h.UDPTargets = make([]string, len(it.Targets))
	}
	for i, t := range it.Targets {
		// Disabled entries still occupy their configured slot. The restricted
		// dialer accepts only a numeric, checked address, including UDP echo.
		host := t.IP
		if host == "" {
			host = "unresolved.invalid"
		}
		nodes[i] = &config.ForwardNodeConfig{Addr: net.JoinHostPort(host, strconv.Itoa(t.Port))}
		if name, port := echoAddress(it, i); name != "" {
			echo := p.DNS.Addresses[t.TargetID].EchoIP
			if echo == "" || t.IP == "" {
				echo = "unresolved.invalid"
			}
			h.UDPTargets[i] = net.JoinHostPort(echo, strconv.Itoa(port))
		}
	}
	numeric := func(ctx context.Context, network, dst string) (net.Conn, error) {
		host, portRaw, e := net.SplitHostPort(dst)
		port, e2 := strconv.Atoi(portRaw)
		if e != nil || e2 != nil || !filter.accepts(host, port) {
			return nil, errors.New("unavailable domain target")
		}
		return dial(ctx, network, dst)
	}
	monitor, e := forwardhealth.New(&h, nodes, it.Strategy, healthProtocol(it), numeric)
	if e != nil || monitor == nil {
		return forwardhealth.Snapshot{}
	}
	return monitor.ProbeOnce(ctx)[healthProtocol(it)]
}

func probePair(ctx context.Context, g domainGroup, dial domainDial) [2]forwardhealth.Snapshot {
	var res [2]forwardhealth.Snapshot
	if healthProtocol(g.pair[0].Item) == healthProtocol(g.pair[1].Item) {
		res[0] = probeDomain(ctx, g.pair[0], g.filter, dial)
		res[1] = res[0]
		return res
	}
	done := make(chan forwardhealth.Snapshot, 1)
	go func() { done <- probeDomain(ctx, g.pair[0], g.filter, dial) }()
	res[1] = probeDomain(ctx, g.pair[1], g.filter, dial)
	res[0] = <-done
	return res
}

func eligibleAt(s forwardhealth.Snapshot, i int) bool {
	return i < len(s.Targets) && s.Targets[i].Available
}

func chooseMembers(p *PersistedItem, old PersistedItem, s forwardhealth.Snapshot) forwardhealth.Snapshot {
	it := &p.Item
	if !healthApplicable(*it) {
		return s
	}
	best, current := -1, -1
	for i, t := range it.Targets {
		good := t.IP != "" && eligibleAt(s, i)
		it.Targets[i].Healthy = &good
		if !good {
			continue
		}
		if best < 0 || it.Strategy == "latency" && *s.Targets[i].LatencyMs < *s.Targets[best].LatencyMs {
			best = i
		}
		if prev := old.Item.Targets[i]; prev.IP == t.IP && prev.Healthy != nil && *prev.Healthy {
			current = i
		}
	}
	s.AllUnavailable = best < 0
	s.SelectedTarget = ""
	if best >= 0 && (it.Strategy == "fifo" || it.Strategy == "latency") {
		if it.Strategy == "latency" && current >= 0 && *s.Targets[current].LatencyMs-*s.Targets[best].LatencyMs <= float64(it.TargetHealth.SwitchThresholdMs) {
			best = current
		}
		for i := range it.Targets {
			good := i == best
			it.Targets[i].Healthy = &good
		}
		s.SelectedTarget = configuredDestination(it.Targets[best])
	}
	// Health status is visible to rule owners. Addresses used by the
	// numeric dialer and its raw errors belong only in the admin DNS view.
	s.Targets = append([]forwardhealth.Sample(nil), s.Targets...)
	for i := range s.Targets {
		sample := &s.Targets[i]
		sample.Target = configuredDestination(it.Targets[i])
		sample.ProbeAddress = sample.Target
		if healthProtocol(*it) == "udp" {
			if host, port := echoAddress(*it, i); host != "" {
				sample.ProbeAddress = net.JoinHostPort(host, strconv.Itoa(port))
			} else if it.TargetHealth != nil && it.TargetHealth.UDPMode == "echo_fixed" {
				host, _, _ := net.SplitHostPort(sample.Target)
				port := stunprobe.EchoPort
				if it.TargetHealth.UDPEchoPort > 0 {
					port = strconv.Itoa(it.TargetHealth.UDPEchoPort)
				}
				sample.ProbeAddress = net.JoinHostPort(host, port)
			}
		}
		if sample.Error != "" {
			sample.Error = "目标探测失败"
		}
	}
	return s
}

// DNS changes and health admission produce a single final pool per protocol.
// Prospective samples have no access to the currently published monitor.
func evaluateGroup(ctx context.Context, old domainGroup, answers map[dnsKey]dnsAnswer, dial domainDial, initial bool) domainGroup {
	g := old
	now := time.Now()
	ob := &domainObservation{targets: map[string]dnsCandidate{}, status: map[string]forwardhealth.Snapshot{}}
	g.observation = ob
	changing := false
	for j := range g.pair {
		g.pair[j] = clonePersisted(old.pair[j])
	}
	for i, t := range old.pair[0].Item.Targets {
		proposed := old.candidate(i, answers, now.UnixMilli())
		ob.targets[t.TargetID] = proposed
		if t.IP != proposed.IP || old.pair[0].DNS.Addresses[t.TargetID].EchoIP != proposed.EchoIP {
			changing = true
		}
		for j := range g.pair {
			p := &g.pair[j]
			a := p.DNS.Addresses[t.TargetID]
			p.Item.Targets[i].IP = proposed.IP
			a.EchoIP = proposed.EchoIP
			p.DNS.Addresses[t.TargetID] = a
		}
	}
	var prior chan [2]forwardhealth.Snapshot
	if changing && !initial {
		prior = make(chan [2]forwardhealth.Snapshot, 1)
		go func() { prior <- probePair(ctx, old, dial) }()
	}
	samples := probePair(ctx, g, dial)
	var prev [2]forwardhealth.Snapshot
	if prior != nil {
		prev = <-prior
	}
	for i, t := range old.pair[0].Item.Targets {
		next := ob.targets[t.TargetID]
		retained := false
		if t.IP != "" && next.IP != t.IP && next.IP != "" && old.filter.accepts(t.IP, t.Port) && prior != nil {
			failed, usable := false, false
			for j, p := range g.pair {
				if directCheck(p.Item, i) {
					failed = failed || !eligibleAt(samples[j], i)
					usable = usable || eligibleAt(prev[j], i)
				}
			}
			if failed && usable {
				retained = true
				next.Pending = true
				next.Reason = "HEALTH_FAILED"
				// B has not been admitted. Its lookup cannot refresh the age of A.
				next.Success = max(old.pair[0].DNS.Addresses[t.TargetID].Success, old.candidates[t.TargetID].Success)
				for j := range g.pair {
					p := &g.pair[j]
					p.Item.Targets[i].IP = t.IP
					p.DNS.Addresses[t.TargetID] = old.pair[j].DNS.Addresses[t.TargetID]
					if i < len(samples[j].Targets) && i < len(prev[j].Targets) {
						samples[j].Targets[i] = prev[j].Targets[i]
					}
				}
			}
		}
		for j := range g.pair {
			p := &g.pair[j]
			a := p.DNS.Addresses[t.TargetID]
			if !retained {
				if t.IP != next.IP || a.Version == 0 && next.IP != "" {
					if t.IP != "" {
						p.DNS.remember(dnsHistory{EndpointAddr{t.IP, t.Port}, t.TargetID, a.Version})
						p.rememberDestinations(old.pair[j])
					}
					a.Changed = now.UnixMilli()
					a.Version++
				}
				if next.Success > 0 && next.Success == next.Attempt {
					a.Success = next.Success
					a.Cached = false
				}
				if directCheck(p.Item, i) && !eligibleAt(samples[j], i) && next.Reason == "" {
					next.Reason = "HEALTH_FAILED"
				}
			}
			p.DNS.Addresses[t.TargetID] = a
		}
		ob.targets[t.TargetID] = next
	}
	for j := range g.pair {
		p := &g.pair[j]
		if healthApplicable(p.Item) {
			ob.status[healthProtocol(p.Item)] = chooseMembers(p, old.pair[j], samples[j])
			ob.nextHealth = now.Add(time.Duration(p.Item.TargetHealth.IntervalSeconds) * time.Second)
		}
	}
	return g
}
