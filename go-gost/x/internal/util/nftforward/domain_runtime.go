package nftforward

import (
	"errors"
	"slices"
	"strconv"
	"time"
)

const defaultDNSSeconds = 300

// Accessed under Coordinator.mu. Guard versions and resolver references are session-specific.
type domainRuntime struct {
	permits      func(string, string, string, uint16) bool
	keys         map[string]string
	resolver     dnsLookup
	refs         map[string]*checkedDomains
	live         map[string]*domainObservation
	probing      map[string]map[string]int64
	retry        map[string]dnsRetry
	urgent       bool
	save         func(LocalState) error
	afterGroup   func(string)
	dial         domainDial
	busy         bool
	cleanup      map[uint16]bool
	unknown      map[string]bool
	readRetry    dnsBackoff
	cleanupRetry dnsBackoff
	reviewAt     time.Time
	round        uint64

	configSeq int64
	initial   int
	guards    map[GuardScope]LoopGuard
	wake      chan struct{}
}

func (d *domainRuntime) resetSession() {
	d.configSeq, d.initial = 0, 0
	d.guards = nil
	d.refs = nil
	d.live = nil
	d.probing = nil
	d.retry = nil
	d.notify()
}

func (d *domainRuntime) notify() {
	select {
	case d.wake <- struct{}{}:
	default:
	}
}

func validInterval(seconds int) bool { return seconds >= 30 && seconds <= 3600 }

func (c *Coordinator) dnsSecondsLocked() int {
	if validInterval(c.dns.initial) {
		return c.dns.initial
	}
	if validInterval(c.state.DNSRefreshSeconds) {
		return c.state.DNSRefreshSeconds
	}
	return defaultDNSSeconds
}

func (c *Coordinator) SetDNSInitial(session string, seconds int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if session != "" && session == c.sessionID && c.dns.configSeq == 0 && validInterval(seconds) {
		c.dns.initial = seconds
		c.dns.notify()
	}
}

func scopeFor(it PlanItem) GuardScope {
	return GuardScope{it.OwnerKind, it.OwnerID, strconv.FormatInt(it.Generation, 10)}
}

func (c *Coordinator) UpdateRuntimeConfig(req RuntimeConfig) (RuntimeAck, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ack := RuntimeAck{NodeID: c.authNodeID, SessionID: c.sessionID}
	if c.journalCorrupt || req.Schema != 2 || req.NodeID <= 0 || req.NodeID != c.authNodeID || req.SessionID == "" || req.SessionID != c.sessionID {
		return ack, errors.New("runtime configuration session unavailable")
	}
	if req.Guard != nil {
		req.Guards = append(req.Guards, *req.Guard)
	}
	if len(req.Guards) > 64 || (req.DNSRefreshSeconds == nil && (len(req.Guards) == 0 || req.ConfigSeq != 0)) {
		return ack, errors.New("invalid runtime configuration")
	}
	seen := make(map[GuardScope]bool, len(req.Guards))
	for _, g := range req.Guards {
		prev := c.dns.guards[g.GuardScope]
		if !g.Valid() || seen[g.GuardScope] || g.GuardSeq < prev.GuardSeq || (g.GuardSeq == prev.GuardSeq && !slices.Equal(g.Endpoints, prev.Endpoints)) {
			return ack, errors.New("invalid or stale loop guard")
		}
		seen[g.GuardScope] = true
	}
	if s := req.DNSRefreshSeconds; s != nil {
		if !validInterval(*s) || req.ConfigSeq <= 0 || req.ConfigSeq < c.dns.configSeq ||
			(req.ConfigSeq == c.dns.configSeq && c.dnsSecondsLocked() != *s) {
			return ack, errors.New("invalid or stale DNS interval")
		}
		if c.state.DNSRefreshSeconds != *s {
			next := c.state
			next.DNSRefreshSeconds = *s
			if c.journal == nil || c.journal.Path() == "" {
				return ack, errors.New("DNS configuration persistence unavailable")
			}
			if err := c.journal.SaveWithBackup(next); err != nil {
				return ack, err
			}
			c.state = next
		}
		c.dns.configSeq, c.dns.initial = req.ConfigSeq, 0
	}
	if c.dns.guards == nil {
		c.dns.guards = make(map[GuardScope]LoopGuard)
	}
	for _, g := range req.Guards {
		g.Endpoints = slices.Clone(g.Endpoints)
		if c.dns.guards[g.GuardScope].GuardSeq != g.GuardSeq {
			for key, v := range c.dns.refs {
				// Before Prepare the reference has no generation binding yet.
				// A newer public endpoint on the serving generation can still
				// invalidate that candidate. Other owners remain independent.
				if v.owner == (OwnerRef{g.OwnerKind, g.OwnerID}) &&
					(v.bound == g.GuardScope || g.GuardSeq > v.guard.GuardSeq) {
					delete(c.dns.refs, key)
				}
			}
		}
		c.dns.guards[g.GuardScope] = g
		ack.Guards = append(ack.Guards, g.GuardAck)
	}
	if len(req.Guards) > 0 {
		if c.unified {
			next := cloneLocalState(c.state)
			changed := false
			for id, pi := range next.Items {
				if pi.DNS == nil || !seen[scopeFor(pi.Item)] {
					continue
				}
				guard := c.dns.guards[scopeFor(pi.Item)]
				if pi.Loop != nil && pi.Loop.Complete == guard.Complete && slices.Equal(pi.Loop.Endpoints, guard.Endpoints) {
					continue
				}
				pi.Loop = &guard
				next.Items[id] = pi
				changed = true
			}
			if changed {
				next.SnapshotGen++
				c.state = next
				if e := c.saveDNSLocked(next); e != nil {
					c.checkpointDirty = true
					_ = c.reviewAddressesLocked()
					return ack, e
				}
			}
		}
		if err := c.reviewAddressesLocked(); err != nil {
			return ack, err
		}
		// An idempotent retry must not turn a failed fence into a positive
		// acknowledgement before the local lease worker verifies it.
		if len(c.retryFences) > 0 || c.checkpointDirty {
			for _, p := range c.state.Items {
				if p.DNS != nil && seen[scopeFor(p.Item)] && p.Item.Paused && (c.checkpointDirty || slices.Contains(c.retryFences, p.Token)) {
					return ack, errors.New("loop guard pending local enforcement")
				}
			}
		}
	}
	ack.ConfigSeq, ack.DNSRefreshSeconds = c.dns.configSeq, c.dnsSecondsLocked()
	ack.Success, ack.Persisted = true, true
	c.dns.notify()
	return ack, nil
}

func (c *Coordinator) BindDomainPermit(permit func(string, string, string, uint16) bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.dns.permits = permit
}
func (c *Coordinator) savedGuardsLocked() {
	if !c.unified {
		return
	}
	for _, p := range c.state.Items {
		if p.DNS == nil || p.Loop == nil || !p.Loop.Complete || p.Loop.GuardScope != scopeFor(p.Item) {
			continue
		}
		if c.dns.guards == nil {
			c.dns.guards = map[GuardScope]LoopGuard{}
		}
		g := *p.Loop
		// A new authenticated connection starts its own guard sequence.
		g.GuardSeq = 0
		if _, ok := c.dns.guards[g.GuardScope]; !ok {
			c.dns.guards[g.GuardScope] = g
		}
	}
}
func (c *Coordinator) rememberPairLocked(key, step string, pair [2]PersistedItem) {
	c.liveSteps[key] = step
	if pair[0].DNS == nil {
		return
	}
	if c.dns.keys == nil {
		c.dns.keys = map[string]string{}
	}
	for _, p := range pair {
		c.dns.keys[p.Item.ResourceID] = key
	}
	c.dns.notify()
}
func (c *Coordinator) authorizedDNSLocked(p PersistedItem) bool {
	if !c.unified {
		return c.sessionID != ""
	}
	key := c.dns.keys[p.Item.ResourceID]
	return key != "" && c.dns.permits != nil && c.dns.permits(key, c.liveSteps[key], p.Item.ResourceID, p.Token)
}
