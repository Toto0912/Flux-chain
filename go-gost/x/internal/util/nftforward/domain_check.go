package nftforward

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"maps"
	"net/netip"
	"reflect"
	"slices"
	"time"
)

// The panel supplies only static configuration. References never confer a
// lease, and are valid on one authenticated connection on one node only.

type checkedDomains struct {
	expires                      time.Time
	instance, attempt, operation string
	owner                        OwnerRef
	revision, policy, recovery   int64
	guard                        LoopGuard
	bound                        GuardScope
	groups                       map[int]domainGroup
}

type DNSAddress struct {
	Version uint64 `json:"version"`
	Changed int64  `json:"changedAt,omitempty"`
	Success int64  `json:"successAt,omitempty"`
	EchoIP  string `json:"echoIp,omitempty"`
	Cached  bool   `json:"cached,omitempty"`
}
type dnsHistory struct {
	EndpointAddr
	ID      string `json:"targetId"`
	Version uint64 `json:"version"`
}
type DNSData struct {
	Addresses map[string]DNSAddress `json:"addresses"`
	History   []dnsHistory          `json:"history,omitempty"`
}

func (d *DNSData) remember(h dnsHistory) {
	for j, old := range d.History {
		if old.EndpointAddr == h.EndpointAddr && old.ID == h.ID {
			// A rotating DNS answer can reuse the same endpoint. Conntrack
			// cannot distinguish those generations, so mark it ambiguous.
			if old.Version != h.Version {
				d.History[j].Version = 0
			}
			return
		}
	}
	d.History = append(d.History, h)
}

func clonePersisted(v PersistedItem) PersistedItem {
	if v.DNS != nil {
		cp := *v.DNS
		cp.Addresses = maps.Clone(cp.Addresses)
		cp.History = slices.Clone(cp.History)
		v.DNS = &cp
	}
	v.Item.Targets = slices.Clone(v.Item.Targets)
	v.Item.AllowedPeers = slices.Clone(v.Item.AllowedPeers)
	if v.Item.Next != nil {
		n := *v.Item.Next
		v.Item.Next = &n
	}
	if h := v.Item.TargetHealth; h != nil {
		cp := *h
		cp.UDPTargets = slices.Clone(cp.UDPTargets)
		v.Item.TargetHealth = &cp
	}
	v.PriorDestinations = slices.Clone(v.PriorDestinations)
	return v
}

type domainGroup struct {
	pair        [2]PersistedItem // TCP then UDP
	filter      endpointFilter
	lookup      bool
	guard       LoopGuard
	policy      int64
	candidates  map[string]dnsCandidate
	observation *domainObservation
}

func groupName(it PlanItem) string {
	return fmt.Sprintf("%s:%d:%d:%d:%d", it.OwnerKind, it.OwnerID, it.Generation, it.Family, it.Listen.Port)
}

func groupItems(items []PersistedItem) (map[string]domainGroup, bool) {
	groups := make(map[string]domainGroup)
	for _, pi := range items {
		it := pi.Item
		if !domainItem(it) {
			continue
		}
		k := groupName(it)
		group := groups[k]
		i := 0
		if it.Transport == "udp" {
			i = 1
		}
		if group.pair[i].Item.ResourceID != "" {
			return nil, false
		}
		group.pair[i] = pi
		groups[k] = group
	}
	for _, g := range groups {
		a, b := g.pair[0].Item, g.pair[1].Item
		if a.ResourceID == "" || b.ResourceID == "" || a.DomainBase != b.DomainBase || a.DomainEchoPort != b.DomainEchoPort || a.Role != b.Role || a.Strategy != b.Strategy ||
			a.Paused != b.Paused || len(a.Targets) != len(b.Targets) || !reflect.DeepEqual(a.TargetHealth, b.TargetHealth) {
			return nil, false
		}
		for i, t := range a.Targets {
			u := b.Targets[i]
			if u.TargetID != t.TargetID || u.Host != t.Host || u.Port != t.Port || t.Priority != u.Priority || u.IP != t.IP {
				return nil, false
			}
		}
	}
	return groups, true
}

func domainShape(it PlanItem) string {
	return ComputePlanDigest([]PlanItem{{Role: it.Role, DomainEchoPort: it.DomainEchoPort, Transport: it.Transport, Family: it.Family, Listen: it.Listen,
		Targets: it.Targets, TargetPolicy: it.TargetPolicy, TargetHealth: it.TargetHealth, Strategy: it.Strategy, AllowedPeers: it.AllowedPeers, SNAT: it.SNAT}})
}

func sameDNSShape(a, b [2]PersistedItem) bool {
	return domainShape(a[0].Item) == domainShape(b[0].Item) && domainShape(a[1].Item) == domainShape(b[1].Item)
}

// A reconnect batch for another owner must not invalidate an in-flight
// request. A newer guard on this rule, including its serving generation,
// does invalidate a check made against the old ingress endpoints.
func (c *Coordinator) guardVersionLocked(owner OwnerRef) int64 {
	if owner.ID == 0 {
		return 0
	}
	var seq int64
	for key, g := range c.dns.guards {
		if key.OwnerKind == owner.Kind && key.OwnerID == owner.ID {
			seq = max(seq, g.GuardSeq)
		}
	}
	return seq
}

func (c *Coordinator) validCheckLocked(req DomainCheck) bool {
	if c.journalCorrupt || c.rollbackPending || req.Schema != 2 || req.NodeID <= 0 || req.NodeID != c.authNodeID ||
		req.SessionID == "" || req.SessionID != c.sessionID || req.AttemptID == "" || len(req.AttemptID) > 128 ||
		req.Owner.ID < 0 || req.Revision <= 0 || req.PolicyEpoch <= 0 || req.Guard.OwnerID != req.Owner.ID ||
		req.Guard.OwnerKind != req.Owner.Kind || req.Guard.DeploymentRef != req.AttemptID {
		return false
	}
	guard := req.Guard
	if req.Owner.ID == 0 {
		if req.RecoveryGeneration != 0 {
			return false
		}
		guard.OwnerID = 1 // new, no database id assigned yet
	}
	key := ownerKeyOf(req.Owner)
	if !guard.Valid() || req.Revision < c.state.OwnerFloors[key] || req.PolicyEpoch < c.state.OwnerPolicyEpochs[key] {
		return false
	}
	if req.Owner.ID != 0 {
		for _, intent := range c.state.PendingIntents {
			if intent.Owner == req.Owner {
				return false
			}
		}
	}
	return true
}

// Chain recovery may retire a fenced exit and finish accounting in
// different passes, or span a panel restart. Keep only numeric evidence,
// never the old authorization, probe keys, or an uncommitted candidate.
type retiredDNS struct {
	Owner              OwnerRef
	NodeID, Generation int64
	Instance, Shape    string
	Addresses          map[string]DNSAddress
	IPs                map[string]string
}

func (st *LocalState) keepRecoveryDNS(req PlanRequest, pi PersistedItem) {
	it := pi.Item
	// During an automatic retry the panel names the previously confirmed
	// generation even when cleaning a newer, half-published candidate. Keep
	// at most one validated generation per service and never adopt the failed
	// candidate as its replacement. A normal retirement discards this backup.
	if saved, ok := st.RecoveryDNS[it.ServiceName]; ok && saved.Owner == req.Owner &&
		it.Generation >= saved.Generation && saved.Generation != req.RecoveryGeneration {
		delete(st.RecoveryDNS, it.ServiceName)
	}
	if req.RecoveryGeneration <= 0 || req.NodeID <= 0 || !req.DeleteConntrack || req.Owner.Kind != "chain" ||
		it.OwnerKind != "chain" || it.OwnerID != req.Owner.ID || it.Generation != req.RecoveryGeneration ||
		pi.DNS == nil || it.Role != "exit" || it.Transport != "tcp" || it.ServiceName == "" || pi.ProtocolFenced ||
		pi.State == "prepared" || pi.LeaseVersion < 2 {
		return
	}
	if _, waiting := st.PendingDNS[groupName(it)]; waiting {
		return
	}
	r := retiredDNS{Owner: req.Owner, Instance: st.InstanceID, NodeID: req.NodeID, Generation: it.Generation,
		Shape: domainShape(it), Addresses: maps.Clone(pi.DNS.Addresses), IPs: map[string]string{}}
	for _, t := range it.Targets {
		r.IPs[t.TargetID] = t.IP
	}
	if st.RecoveryDNS == nil {
		st.RecoveryDNS = map[string]retiredDNS{}
	}
	st.RecoveryDNS[it.ServiceName] = r
}

// A trusted recovery request may refer to one previously confirmed generation
// on this instance. Never search for a matching hostname on unrelated rules.
func (c *Coordinator) restoreCacheLocked(req DomainCheck, g *domainGroup) {
	if req.RecoveryGeneration <= 0 {
		return
	}
	item := g.pair[0].Item
	if cached, ok := c.state.RecoveryDNS[item.ServiceName]; ok && req.Owner.Kind == "chain" &&
		cached.Owner == req.Owner && cached.Instance == c.state.InstanceID && cached.NodeID == req.NodeID &&
		cached.Generation == req.RecoveryGeneration && cached.Shape == domainShape(item) {
		for i, t := range item.Targets {
			if domainName(t.Host) == "" || !g.filter.accepts(cached.IPs[t.TargetID], t.Port) {
				continue
			}
			a := cached.Addresses[t.TargetID]
			if a.Version == 0 {
				continue
			}
			a.Cached = true
			for j := range g.pair {
				g.pair[j].Item.Targets[i].IP = cached.IPs[t.TargetID]
				g.pair[j].DNS.Addresses[t.TargetID] = a
			}
		}
		return
	}
	for _, pi := range c.state.Items {
		it := pi.Item
		if pi.DNS == nil || it.OwnerKind != req.Owner.Kind || it.OwnerID != req.Owner.ID || it.Generation != req.RecoveryGeneration ||
			it.Transport != "tcp" || pi.Finalized || pi.State == "prepared" || pi.State == "draining" || pi.ProtocolFenced ||
			domainShape(it) != domainShape(g.pair[0].Item) {
			continue
		}
		if _, pending := c.state.PendingDNS[groupName(it)]; pending {
			continue
		}
		for i, t := range it.Targets {
			addr := pi.DNS.Addresses[t.TargetID]
			business := domainName(t.Host) != ""
			name, port := echoAddress(it, i)
			if domainName(name) == "" || !g.filter.accepts(addr.EchoIP, port) {
				addr.EchoIP = ""
			}
			if !g.filter.accepts(t.IP, t.Port) || (!business && addr.EchoIP == "") {
				continue
			}
			addr.Cached = business
			for j := range g.pair {
				p := &g.pair[j]
				p.Item.Targets[i].IP = t.IP
				p.DNS.Addresses[t.TargetID] = addr
			}
		}
		return
	}
}

func (c *Coordinator) CheckDomainTargets(ctx context.Context, req DomainCheck) (out DomainCheckReceipt) {
	out = DomainCheckReceipt{NodeID: req.NodeID, SessionID: req.SessionID, AttemptID: req.AttemptID, GuardSeq: req.Guard.GuardSeq, Reason: "INVALID_PLAN"}
	if req.BudgetMs <= 0 || req.BudgetMs > 8000 || len(req.Items) < 2 || len(req.Items) > 8192 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, time.Duration(req.BudgetMs)*time.Millisecond)
	defer cancel()
	c.mu.Lock()
	if !c.validCheckLocked(req) {
		c.mu.Unlock()
		out.Reason = "NODE_NOT_READY"
		return
	}
	out.InstanceID = c.state.InstanceID
	resolver, epoch := c.dns.resolver, c.guardVersionLocked(req.Owner)
	if req.Guard.GuardSeq < epoch {
		c.mu.Unlock()
		out.Reason = "STALE_CHECK"
		return
	}
	key := ownerKeyOf(req.Owner)
	revision, policy := c.state.OwnerFloors[key], c.state.OwnerPolicyEpochs[key]
	current := func() bool {
		return c.validCheckLocked(req) && c.state.InstanceID == out.InstanceID && c.guardVersionLocked(req.Owner) == epoch &&
			c.state.OwnerFloors[key] == revision && c.state.OwnerPolicyEpochs[key] == policy
	}
	dial := c.checkedDial(c.dns.dial, current)
	c.mu.Unlock()
	var items []PersistedItem
	for _, it := range req.Items {
		if it.OwnerKind != req.Owner.Kind || it.OwnerID != req.Owner.ID || it.Generation != req.Revision || it.Paused || it.Draining ||
			it.Next != nil || len(it.Targets) == 0 || len(it.Targets) > 256 || !domainItem(it) ||
			!(it.OwnerKind == "chain" && it.Role == "exit" || it.OwnerKind == "forward" && it.Role == "forward") || wireTargetCheck(it) != nil {
			return
		}
		if _, e := ValidatePlanItem(it); e != nil {
			return
		}
		if _, e := healthMonitor(it); e != nil {
			return
		}
		ids := map[string]bool{}
		for _, t := range it.Targets {
			if t.TargetID == "" || ids[t.TargetID] || t.Healthy != nil {
				return
			}
			ids[t.TargetID] = true
		}
		items = append(items, clonePersisted(PersistedItem{Item: it, DNS: &DNSData{Addresses: map[string]DNSAddress{}}}))
	}
	groups, ok := groupItems(items)
	if !ok || len(groups) == 0 {
		return
	}
	local, e := localIPs()
	if e != nil {
		out.Reason = "NODE_NOT_READY"
		return
	}
	batch := make([]domainGroup, 0, len(groups))
	c.mu.Lock()
	for _, k := range sortedKeys(groups) {
		g := groups[k]
		g.lookup = true
		g.guard = req.Guard
		g.filter = newFilter(g.pair, g.guard, local)
		c.restoreCacheLocked(req, &g)
		batch = append(batch, g)
	}
	c.mu.Unlock()
	answers := resolveNames(ctx, resolver, batch)
	c.mu.Lock()
	valid := current()
	c.mu.Unlock()
	if !valid {
		out.Reason = "STALE_CHECK"
		return
	}
	local, e = localIPs()
	if e != nil {
		out.Reason = "NODE_NOT_READY"
		return
	}
	ref := &checkedDomains{owner: req.Owner, attempt: req.AttemptID, instance: out.InstanceID, revision: req.Revision, policy: req.PolicyEpoch, recovery: req.RecoveryGeneration, guard: req.Guard, groups: map[int]domainGroup{}}
	out.Targets = map[string]string{}
	for _, g := range batch {
		if ctx.Err() != nil {
			out.Reason = "BUDGET_EXHAUSTED"
			return
		}
		g.filter = newFilter(g.pair, g.guard, local)
		candidate := evaluateGroup(ctx, g, answers, dial, true)
		if ctx.Err() != nil {
			out.Reason = "BUDGET_EXHAUSTED"
			return
		}
		it := candidate.pair[0].Item
		for _, t := range it.Targets {
			reason := candidate.observation.targets[t.TargetID].Reason
			if reason == "" {
				reason = "READY"
			}
			out.Targets[t.TargetID] = reason
		}
		for _, p := range candidate.pair {
			if len(activeTargets(p.Item)) == 0 {
				out.TargetID = it.Targets[0].TargetID
				out.Reason = out.Targets[out.TargetID]
				out.FailureCode = "DNS_RESOLVE_FAILED"
				if out.Reason == "READY" {
					out.Reason = "HEALTH_FAILED"
				}
				return
			}
		}
		ref.groups[it.Listen.Port] = candidate
	}
	if !c.boundHere(req.Items) {
		out.Reason = "BINDING_CHANGED"
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !current() {
		out.Reason = "STALE_CHECK"
		return
	}
	if ctx.Err() != nil {
		out.Reason = "BUDGET_EXHAUSTED"
		return
	}
	var id [24]byte
	if _, e = rand.Read(id[:]); e != nil {
		return
	}
	if c.dns.refs == nil {
		c.dns.refs = map[string]*checkedDomains{}
	}
	now := c.monoNow()
	for k, v := range c.dns.refs {
		if !now.Before(v.expires) {
			delete(c.dns.refs, k)
		}
	}
	if len(c.dns.refs) >= 256 {
		out.Reason = "BUSY"
		return
	}
	out.RemainingMs = 30000
	ref.expires = now.Add(time.Duration(out.RemainingMs) * time.Millisecond)
	out.Ref = hex.EncodeToString(id[:])
	c.dns.refs[out.Ref] = ref
	out.Success, out.Reason = true, ""
	return
}

func (g domainGroup) safe(local mapAddrSet, guard LoopGuard) bool {
	filter := newFilter(g.pair, guard, local)
	for _, p := range g.pair {
		for i, t := range p.Item.Targets {
			if t.IP != "" && !filter.accepts(t.IP, t.Port) {
				return false
			}
			if p.DNS != nil {
				if echo := p.DNS.Addresses[t.TargetID].EchoIP; echo != "" {
					_, port := echoAddress(p.Item, i)
					if !filter.accepts(echo, port) {
						return false
					}
				}
			}
		}
	}
	return true
}

// A literal may have both Host and IP. Check the actual destination even
// when a display name is present. Unresolved names go through the DNS filter.
func permittedTargets(items []PlanItem) error {
	var local mapAddrSet
	for _, it := range items {
		if it.TargetPolicy == nil || it.Draining {
			continue
		}
		if local == nil {
			var e error
			local, e = localIPs()
			if e != nil {
				return fmt.Errorf("node addresses unavailable")
			}
		}
		if !permittedItem(it, local) {
			return fmt.Errorf("target outside permitted network")
		}
	}
	return nil
}

func permittedItem(it PlanItem, local mapAddrSet) bool {
	for _, target := range it.Targets {
		if target.IP == "" && domainName(target.Host) != "" {
			continue
		}
		ip, err := netip.ParseAddr(target.IP)
		if err != nil || !it.TargetPolicy.Allows(ip) || local[ip.Unmap()] {
			return false
		}
	}
	return true
}

func (c *Coordinator) resolvePlanLocked(req *PlanRequest, activate bool, r *PlanReceipt, resolved map[string]*DNSData) bool {
	var need []PersistedItem
	if err := permittedTargets(req.Items); err != nil {
		return r.Reject(ErrCodeInvalidPlan, ErrCatDefiniteNotApplied, err.Error())
	}
	for _, it := range req.Items {
		if domainItem(it) && !it.Paused {
			if it.Generation != req.Revision || req.Owner.ID <= 0 || it.OwnerID != req.Owner.ID || it.OwnerKind != req.Owner.Kind ||
				it.Draining || req.LeaseVersion != 2 || req.NodeID <= 0 || req.SessionID == "" || req.Schema != 2 {
				return r.Reject(ErrCodeInvalidPlan, ErrCatDefiniteNotApplied, "invalid domain deployment")
			}
			need = append(need, PersistedItem{Item: it})
		}
	}
	if len(need) == 0 {
		return true
	}
	req.Items = slices.Clone(req.Items)

	groups, ok := groupItems(need)
	if !ok {
		return r.Reject(ErrCodeInvalidPlan, ErrCatDefiniteNotApplied, "incomplete TCP/UDP domain pair")
	}
	local, err := localIPs()
	if err != nil {
		return r.Reject(ErrCodePolicyConflict, ErrCatConflict, "interface addresses unavailable")
	}
	if pending, exists := c.state.PendingIntents[r.CommandID]; exists {
		// No re-resolution of an operation whose effect is unknown.
		prev, ok := groupItems(pending.NewItems)
		if !ok || len(prev) != len(groups) {
			return r.Reject(ErrCodePolicyConflict, ErrCatUnconfirmed, "pending group changed")
		}
		for key, g := range groups {
			old := prev[key]
			guard := c.dns.guards[scopeFor(g.pair[0].Item)]
			if !guard.Complete || !sameDNSShape(g.pair, old.pair) || !old.safe(local, guard) {
				return r.Reject(ErrCodePolicyConflict, ErrCatUnconfirmed, "pending domain deployment requires inspection")
			}
		}
		copyDomainResults(req, prev, resolved)
		return true
	}
	deny := func() bool {
		return r.Reject("DNS_CHECK_REQUIRED", ErrCatDefiniteNotApplied, "DNS check expired or deployment changed")
	}
	ref := c.dns.refs[req.ResolutionRef]
	if ref == nil || ref.instance != c.state.InstanceID || ref.attempt != req.AttemptID || ref.owner.Kind != req.Owner.Kind ||
		ref.owner.ID != 0 && ref.owner.ID != req.Owner.ID || ref.revision != req.Revision || ref.policy != req.PolicyEpoch || ref.recovery != req.RecoveryGeneration ||
		ref.operation != "" && ref.operation != req.OperationID || !ref.expires.After(c.monoNow().Add(defaultCommitSlack)) {
		return deny()
	}
	scope := scopeFor(need[0].Item)
	if old := c.dns.guards[scope]; old.GuardSeq > ref.guard.GuardSeq ||
		old.GuardSeq == ref.guard.GuardSeq && !slices.Equal(old.Endpoints, ref.guard.Endpoints) {
		return deny()
	}
	for k, g := range groups {
		checked, found := ref.groups[g.pair[0].Item.Listen.Port]
		if !found || !sameDNSShape(g.pair, checked.pair) || !checked.safe(local, ref.guard) {
			return deny()
		}
		for j, p := range g.pair {
			if p.Item.Role == "exit" && activate {
				prepared, ok := c.state.Items[p.Item.ResourceID]
				if !ok || !validExitActivation(*req, prepared, p.Item, checked.pair[j].Item) {
					return deny()
				}
			}
		}
		groups[k] = checked
	}
	ref.owner = req.Owner
	ref.bound = scope
	ref.operation = req.OperationID
	guard := ref.guard
	guard.GuardScope = scope
	if c.dns.guards == nil {
		c.dns.guards = map[GuardScope]LoopGuard{}
	}
	c.dns.guards[scope] = guard
	copyDomainResults(req, groups, resolved)
	return true
}

// A standby is still the same confirmed deployment. Replacing an inactive
// exit cannot consume an ordinary (non-recovery) check or lift an admin fence.
func validExitActivation(req PlanRequest, old PersistedItem, next, checked PlanItem) bool {
	if old.DNS == nil || old.Item.Generation != req.Revision || domainShape(old.Item) != domainShape(next) {
		return false
	}
	if old.State == "prepared" {
		return reflect.DeepEqual(old.Item.Targets, checked.Targets)
	}
	if req.Owner.Kind != "chain" || req.ExpectedRevision != req.Revision || req.RecoveryGeneration != req.Revision || old.State != "paused" ||
		!old.Item.Paused || old.Item.Draining || old.ProtocolFenced || (old.PauseReason != PauseReasonRestartUnverified && old.PauseReason != PauseReasonLeaseExpired) {
		return false
	}
	previous := old.Item
	previous.Paused = false
	return ComputePlanDigest([]PlanItem{previous}) == ComputePlanDigest([]PlanItem{next})
}

func copyDomainResults(req *PlanRequest, groups map[string]domainGroup, resolved map[string]*DNSData) {
	for i, it := range req.Items {
		if g, ok := groups[groupName(it)]; ok && domainItem(it) {
			j := 0
			if it.Transport == "udp" {
				j = 1
			}
			p := clonePersisted(g.pair[j])
			req.Items[i].Targets = p.Item.Targets
			resolved[it.ResourceID] = p.DNS
		}
	}
}

func (c *Coordinator) recordDeploymentLocked(req PlanRequest) {
	ref := c.dns.refs[req.ResolutionRef]
	if ref == nil {
		return
	}
	if c.dns.live == nil {
		c.dns.live = map[string]*domainObservation{}
	}
	for _, it := range req.Items {
		if !domainItem(it) || it.Paused {
			continue
		}
		g, ok := ref.groups[it.Listen.Port]
		if !ok {
			continue
		}
		c.dns.live[groupName(it)] = g.observation
		for _, addr := range g.pair[0].DNS.Addresses {
			if addr.Cached {
				c.dns.urgent = true
			}
		}
	}
	c.dns.notify()
}
