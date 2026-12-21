package nftforward

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sort"
	"strconv"
	"time"

	"github.com/go-gost/x/internal/util/stunprobe"
)

// ProbeTarget is a selector, never authority to resolve a supplied host.
// A shared echo column may represent several business slots.
type ProbeTarget struct {
	Owner       OwnerRef `json:"owner"`
	Revision    int64    `json:"revision"`
	PolicyEpoch int64    `json:"policyEpoch"`
	Service     string   `json:"service,omitempty"`
	IDs         []string `json:"targetIds"`
	Version     uint64   `json:"addressVersion,omitempty"`
	Versions    []uint64 `json:"addressVersions,omitempty"`
	Family      int      `json:"family"`
	Echo        bool     `json:"echo,omitempty"`
}

type DomainQuery struct {
	Schema      int      `json:"schema"`
	NodeID      int64    `json:"nodeId"`
	SessionID   string   `json:"sessionId"`
	Owner       OwnerRef `json:"owner"`
	Revision    int64    `json:"revision"`
	PolicyEpoch int64    `json:"policyEpoch"`
}

type DomainStatusRow struct {
	ID        string `json:"targetId"`
	Host      string `json:"host"`
	Port      int    `json:"port"`
	IP        string `json:"ip,omitempty"`
	Family    int    `json:"family"`
	Transport string `json:"transport"`
	Version   uint64 `json:"addressVersion"`
	Attempt   int64  `json:"attemptAt,omitempty"`
	Success   int64  `json:"successAt,omitempty"`
	Changed   int64  `json:"changedAt,omitempty"`
	Candidate bool   `json:"candidate"`
	Cached    bool   `json:"cached"`
	Pending   bool   `json:"pending"`
	Guarded   bool   `json:"guarded"`
	Member    bool   `json:"member"`
	Reason    string `json:"reason,omitempty"`
}
type DomainStatus struct {
	DomainQuery
	Targets []DomainStatusRow `json:"targets"`
}

var errNoTarget = errors.New("no confirmed target for this deployment")

func (c *Coordinator) readyDNSLocked(p PersistedItem) bool {
	if c.journalCorrupt || c.rollbackPending || c.sessionID == "" || !c.activeDomainLocked(p) {
		return false
	}
	if _, ok := c.state.PendingDNS[groupName(p.Item)]; ok {
		return false
	}
	return c.dns.guards[scopeFor(p.Item)].Complete
}

func (c *Coordinator) matchesOwner(p PersistedItem, owner OwnerRef, rev, policy int64) bool {
	it := p.Item
	return p.DNS != nil && it.OwnerID == owner.ID && it.OwnerKind == owner.Kind && it.Generation == rev &&
		(it.Role == "exit" && owner.Kind == "chain" || it.Role == "forward" && owner.Kind == "forward") &&
		rev > 0 && policy > 0 && c.state.OwnerPolicyEpochs[ownerKeyOf(owner)] == policy
}

func (c *Coordinator) validQueryLocked(q DomainQuery) bool {
	return q.Schema == 2 && q.NodeID > 0 && q.NodeID == c.authNodeID && q.SessionID != "" && q.SessionID == c.sessionID && !c.journalCorrupt
}

// Read only the last confirmed view. A changed address in pendingDns is
// intentionally invisible to callers until its final checkpoint.
func (c *Coordinator) DomainStatus(q DomainQuery) (DomainStatus, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := DomainStatus{DomainQuery: q}
	if !c.validQueryLocked(q) {
		return out, errNoTarget
	}
	local, err := localIPs()
	if err != nil {
		return out, errNoTarget
	}
	for _, p := range c.state.Items {
		it := p.Item
		if !c.matchesOwner(p, q.Owner, q.Revision, q.PolicyEpoch) || it.Draining || p.State == "prepared" {
			continue
		}
		guard := c.dns.guards[scopeFor(it)]
		pending := !c.readyDNSLocked(p) || !(domainGroup{pair: [2]PersistedItem{p, p}}).safe(local, guard)
		key := groupName(it)
		live := c.dns.live[key]
		for i, t := range it.Targets {
			r := DomainStatusRow{ID: t.TargetID, Host: t.Host, Port: t.Port, Family: it.Family, Transport: it.Transport, Pending: pending, Guarded: guard.Complete}
			if !pending {
				a := p.DNS.Addresses[t.TargetID]
				r.IP, r.Version, r.Changed, r.Success = t.IP, a.Version, a.Changed, a.Success
				r.Cached = a.Cached
				for _, m := range activeTargets(it) {
					if m.TargetID == t.TargetID {
						r.Member = true
					}
					if it.Strategy == "" || it.Strategy == "fifo" || it.Strategy == "latency" {
						break
					}
				}
				if live != nil {
					ob := live.targets[t.TargetID]
					r.Attempt, r.Success, r.Candidate, r.Reason = ob.Attempt, max(ob.Success, a.Success), ob.Pending, ob.Reason
					// Candidate admission is shared. Once admitted, a failing
					// probe only describes the protocol that uses that sample.
					if r.Reason == "HEALTH_FAILED" && !r.Candidate &&
						(!directCheck(it, i) || eligibleAt(live.status[healthProtocol(it)], i)) {
						r.Reason = ""
					}
					r.Cached = r.Cached || t.IP != "" && (ob.Pending || ob.Reason != "" && ob.Reason != "HEALTH_FAILED")
				}
				if attempt, ok := c.dns.retry[key].attempts[t.TargetID]; ok {
					r.Reason, r.Attempt, r.Cached, r.Candidate = c.dns.retry[key].reason, attempt, t.IP != "", false
				}
				if attempt, ok := c.dns.probing[key][t.TargetID]; ok {
					r.Reason, r.Attempt, r.Candidate, r.Cached = "", attempt, true, t.IP != ""
				}
			}
			out.Targets = append(out.Targets, r)
		}
	}
	if len(out.Targets) == 0 {
		return out, errNoTarget
	}
	sort.Slice(out.Targets, func(i, j int) bool {
		a, b := out.Targets[i], out.Targets[j]
		return a.ID < b.ID || a.ID == b.ID && a.Transport < b.Transport
	})
	return out, nil
}

// WS change reports contain ordinals and generations only. The panel uses
// them to expire affected samples without polling every rule.
func (c *Coordinator) DomainVersions() map[string]string {
	c.mu.Lock()
	defer c.mu.Unlock()
	values := map[string]string{}
	// A shared UDP echo index cannot identify one of two different destination
	// IPs. Withdraw the affected slots until they agree, even for whole-path
	// verification where the client would otherwise see only a timeout.
	type echoColumn struct {
		ip    string
		slots []string
	}
	echo := map[string]*echoColumn{}
	for _, p := range c.state.Items {
		it := p.Item
		if it.Role != "exit" || (it.Transport == "udp") != (it.DomainEchoPort > 0) || p.DNS == nil || !c.readyDNSLocked(p) {
			continue
		}
		for _, t := range it.Targets {
			key := fmt.Sprintf("%d:%d:%s", it.OwnerID, it.Generation, t.TargetID)
			if v := p.DNS.Addresses[t.TargetID].Version; t.IP != "" && v > 0 {
				values[key] = strconv.FormatUint(v, 10)
				if name := domainName(t.Host); it.DomainEchoPort > 0 && name != "" {
					k := fmt.Sprintf("%d:%d:%s:%s", it.OwnerID, it.Generation, it.DomainBase, name)
					col := echo[k]
					if col == nil {
						col = &echoColumn{ip: t.IP}
						echo[k] = col
					}
					col.slots = append(col.slots, key)
					if col.ip != t.IP {
						col.ip = ""
					}
				}
			}
		}
	}
	for _, col := range echo {
		if col.ip == "" {
			for _, key := range col.slots {
				delete(values, key)
			}
		}
	}
	return values
}

func sameHost(a, b string) bool {
	if name := domainName(a); name != "" {
		return name == domainName(b)
	}
	left, e := netip.ParseAddr(a)
	right, e2 := netip.ParseAddr(b)
	return e == nil && e2 == nil && left.Unmap() == right.Unmap()
}

// SnapshotTarget verifies a configured business endpoint (or the explicitly
// configured echo port) immediately before and after a probe. No caller can
// substitute another numeric address or silently select a different slot.
func (c *Coordinator) SnapshotTarget(q ProbeTarget, host string, port int) (string, uint64, error) {
	ip, versions, err := c.snapshotVersions(q, host, port)
	if err != nil {
		return "", 0, err
	}
	return ip, versions[0], nil
}

// Persistent echo relays carry slot IDs only.
func (c *Coordinator) BindEchoTarget(q ProbeTarget, host string, port int) (string, func() bool, error) {
	if !q.Echo {
		return "", nil, errNoTarget
	}
	ip, _, valid, err := c.bindProbeTarget(q, host, port)
	return ip, valid, err
}

// Pin all slots for one probe. The first version is a compatibility field,
// not a substitute for the other ports' independently changing versions.
func (c *Coordinator) bindProbeTarget(q ProbeTarget, host string, port int) (string, uint64, func() bool, error) {
	ip, versions, err := c.snapshotVersions(q, host, port)
	if err != nil {
		return "", 0, nil, err
	}
	q.Version = versions[0]
	if q.Echo {
		q.Versions = versions
	}
	return ip, q.Version, func() bool {
		current, _, err := c.SnapshotTarget(q, host, port)
		return err == nil && current == ip
	}, nil
}

func (c *Coordinator) snapshotVersions(q ProbeTarget, host string, port int) (string, []uint64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(q.IDs) < 1 || len(q.IDs) > 256 || !q.Echo && len(q.IDs) != 1 || q.Owner.ID <= 0 ||
		len(q.Versions) > 0 && (!q.Echo || len(q.Versions) != len(q.IDs) || q.Version == 0 || q.Version != q.Versions[0]) {
		return "", nil, errNoTarget
	}
	local, err := localIPs()
	if err != nil {
		return "", nil, errNoTarget
	}
	index := map[string]int{}
	for i, id := range q.IDs {
		index[id] = i
	}
	if len(index) != len(q.IDs) {
		return "", nil, errNoTarget
	}
	var picked string
	versions := make([]uint64, len(q.IDs))
	for _, p := range c.state.Items {
		it := p.Item
		if !c.matchesOwner(p, q.Owner, q.Revision, q.PolicyEpoch) || it.Family != q.Family ||
			(it.Transport == "udp") != q.Echo || (it.Role == "exit" && (it.DomainBase == "" || it.DomainBase != q.Service)) ||
			!c.readyDNSLocked(p) {
			continue
		}
		f := newFilter([2]PersistedItem{p, p}, c.dns.guards[scopeFor(it)], local)
		for _, t := range it.Targets {
			i, need := index[t.TargetID]
			if !need {
				continue
			}
			a := p.DNS.Addresses[t.TargetID]
			expectedPort := t.Port
			if q.Echo {
				expectedPort = it.DomainEchoPort
			}
			expected := q.Version
			if len(q.Versions) > 0 {
				expected = q.Versions[i]
			}
			if versions[i] != 0 || port != expectedPort || !sameHost(t.Host, host) || !f.accepts(t.IP, t.Port) || !f.accepts(t.IP, port) ||
				a.Version == 0 || q.Version != 0 && expected != a.Version || picked != "" && picked != t.IP {
				return "", nil, errNoTarget
			}
			picked, versions[i] = t.IP, a.Version
		}
	}
	for _, v := range versions {
		if v == 0 {
			return "", nil, errNoTarget
		}
	}
	return picked, versions, nil
}

type DiagnosticRequest struct {
	DomainQuery
	Target    ProbeTarget `json:"target"`
	Host      string      `json:"host"`
	Port      int         `json:"port"`
	EchoKey   string      `json:"echoKey,omitempty"`
	TimeoutMs int         `json:"timeoutMs"`
}

// Diagnose only what is already installed. Preserve the TCP and authenticated
// UDP probe contracts, but never send an actual address in a user-facing error.
func (c *Coordinator) Diagnose(ctx context.Context, r DiagnosticRequest) (map[string]any, error) {
	c.mu.Lock()
	valid := c.validQueryLocked(r.DomainQuery)
	c.mu.Unlock()
	q := r.Target
	if !valid || r.Owner.Kind != "forward" || r.Owner != q.Owner || r.Revision != q.Revision || r.PolicyEpoch != q.PolicyEpoch ||
		r.TimeoutMs < 1000 || r.TimeoutMs > 5000 {
		return nil, errNoTarget
	}
	ip, v, current, e := c.bindProbeTarget(q, r.Host, r.Port)
	if e != nil {
		return nil, errNoTarget
	}
	addr := net.JoinHostPort(ip, strconv.Itoa(r.Port))
	d := net.Dialer{}
	var total time.Duration
	attempts, passed := 2, 0
	if q.Echo {
		attempts = 1
	}
	for range attempts {
		if !current() {
			return nil, errNoTarget
		}
		run, cancel := context.WithTimeout(ctx, time.Duration(r.TimeoutMs)*time.Millisecond)
		if q.Echo {
			key, e := stunprobe.ParseEchoKey(r.EchoKey)
			if e != nil {
				cancel()
				return nil, errNoTarget
			}
			duration, e := stunprobe.ProbeFixedEcho(run, addr, key, func(ctx context.Context, endpoint string) (net.Conn, error) {
				return d.DialContext(ctx, "udp", endpoint)
			})
			if e == nil {
				total += duration
				passed++
			}
		} else {
			start := time.Now()
			conn, e := d.DialContext(run, "tcp", addr)
			if e == nil {
				total += time.Since(start)
				conn.Close()
				passed++
			}
		}
		cancel()
	}
	if !current() {
		return nil, errNoTarget
	}
	out := map[string]any{"success": passed > 0, "packetLoss": 100 * (attempts - passed) / attempts, "addressVersion": v}
	if passed > 0 {
		ms := float64(total) / float64(time.Millisecond) / float64(passed)
		out["averageTime"], out["latencyMs"] = ms, ms
	} else {
		out["errorMessage"] = "当前目标未响应"
	}
	return out, nil
}

func configuredDestination(t TargetSpec) string {
	host := t.IP
	if domainName(t.Host) != "" {
		host = domainName(t.Host)
	}
	return net.JoinHostPort(host, strconv.Itoa(t.Port))
}

// A token identifies one resource, not necessarily one target. Multiple
// generations of T1 are attributable; two different slots sharing the same
// endpoint are not. An empty result clears the previous observation.
func businessDestination(p PersistedItem, f ConntrackFlow) string {
	if p.DNS == nil {
		return net.JoinHostPort(f.ReplySrc, strconv.Itoa(int(f.ReplyPort)))
	}
	ids := map[string]bool{}
	for _, t := range p.Item.Targets {
		if t.Port == int(f.ReplyPort) && NormalizeAddr(t.IP) == NormalizeAddr(f.ReplySrc) {
			ids[t.TargetID] = true
		}
	}
	for _, h := range p.DNS.History {
		if h.Port == int(f.ReplyPort) && NormalizeAddr(h.IP) == NormalizeAddr(f.ReplySrc) {
			ids[h.ID] = true
		}
	}
	if len(ids) == 1 {
		for _, t := range p.Item.Targets {
			if ids[t.TargetID] {
				return configuredDestination(t)
			}
		}
	}
	return ""
}

func (c *Coordinator) DomainExit(chainID int64, service string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, p := range c.state.Items {
		it := p.Item
		if it.OwnerKind == "chain" && it.OwnerID == chainID && it.Role == "exit" && it.DomainBase != "" &&
			(it.DomainBase == service || it.ServiceName == service) && !it.Draining && p.State == "active" {
			return true
		}
	}
	return false
}

// Only the terminal listener may bind a business slot. Keep the ticket wire
// format unchanged and bind the exact version to the one-use grant locally.
func (c *Coordinator) IssueTcpGrant(q *ProbeTarget, grant TcpProbeGrant) (string, error) {
	if grant.TargetHost == "" {
		if q != nil {
			return "", errNoTarget
		}
		return c.TcpProbeServer().IssueGrant(grant)
	}
	c.mu.Lock()
	var base string
	for _, p := range c.state.Items {
		it := p.Item
		if it.OwnerKind == "chain" && it.OwnerID == grant.Scope.ChainID && it.Generation == grant.Scope.Revision &&
			it.Transport == "tcp" && it.Role == "exit" && it.ProbePort == grant.ListenPort && !it.Draining && p.State == "active" {
			base = it.DomainBase
			break
		}
	}
	c.mu.Unlock()
	if q == nil {
		if base != "" {
			return "", errNoTarget
		}
		return c.TcpProbeServer().IssueGrant(grant)
	}
	if base == "" || q.Service != base || q.Owner.Kind != "chain" || q.Owner.ID != grant.Scope.ChainID ||
		q.Revision != grant.Scope.Revision || q.Version == 0 || q.Echo {
		return "", errNoTarget
	}
	host, port := grant.TargetHost, grant.TargetPort
	ip, _, current, err := c.bindProbeTarget(*q, host, port)
	if err != nil {
		return "", errNoTarget
	}
	grant.TargetHost = ip
	grant.validTarget = current
	return c.TcpProbeServer().IssueGrant(grant)
}
