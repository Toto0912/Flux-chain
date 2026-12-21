package nftforward

import (
	"errors"
	"net/netip"
	"slices"
	"strconv"
	"time"
)

const defaultDNSSeconds = 300

type RuntimeConfig struct {
	Schema            int         `json:"schema"`
	NodeID            int64       `json:"nodeId"`
	SessionID         string      `json:"sessionId"`
	ConfigSeq         int64       `json:"configSeq,omitempty"`
	DNSRefreshSeconds *int        `json:"dnsRefreshSeconds,omitempty"`
	Guard             *LoopGuard  `json:"loopGuard,omitempty"`
	Guards            []LoopGuard `json:"loopGuards,omitempty"`
}

type GuardEndpoint struct {
	IngressNodeID int64  `json:"ingressNodeId"`
	Family        int    `json:"family"`
	IP            string `json:"ip"`
	Port          int    `json:"port"`
	Protocol      string `json:"protocol"`
}

type GuardScope struct {
	OwnerKind     string `json:"ownerKind"`
	OwnerID       int64  `json:"ownerId"`
	DeploymentRef string `json:"deploymentRef"`
}

type GuardAck struct {
	GuardScope
	GuardSeq int64 `json:"guardSeq"`
}

type LoopGuard struct {
	GuardAck
	Complete  bool            `json:"complete"`
	Endpoints []GuardEndpoint `json:"endpoints"`
}

type RuntimeAck struct {
	NodeID            int64      `json:"nodeId"`
	SessionID         string     `json:"sessionId"`
	ConfigSeq         int64      `json:"configSeq"`
	DNSRefreshSeconds int        `json:"dnsRefreshSeconds"`
	Success           bool       `json:"success"`
	Persisted         bool       `json:"persisted"`
	Guards            []GuardAck `json:"guards,omitempty"`
}

// Accessed under Coordinator.mu. Only the interval survives a control session.
type domainRuntime struct {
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

func (g LoopGuard) valid() bool {
	if !g.Complete || g.GuardSeq <= 0 || g.OwnerID <= 0 || (g.OwnerKind != "chain" && g.OwnerKind != "forward") ||
		g.DeploymentRef == "" || len(g.DeploymentRef) > 128 || g.Endpoints == nil || len(g.Endpoints) > 4096 {
		return false
	}
	for _, ep := range g.Endpoints {
		ip, err := netip.ParseAddr(ep.IP)
		if err != nil || ip.Zone() != "" || (ep.Family != 4 && ep.Family != 6) || ip.Unmap().Is4() != (ep.Family == 4) ||
			ep.IngressNodeID <= 0 || ep.Port < 1 || ep.Port > 65535 || (ep.Protocol != "tcp" && ep.Protocol != "udp") {
			return false
		}
	}
	return true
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
		if !g.valid() || seen[g.GuardScope] || g.GuardSeq < prev.GuardSeq || (g.GuardSeq == prev.GuardSeq && !slices.Equal(g.Endpoints, prev.Endpoints)) {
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
