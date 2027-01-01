package nftforward

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"reflect"
	"slices"
	"time"
)

// Immutable intent. Only changed destination data is checkpointed. The
// current lifecycle, policy, meter and monotonic deadline always win.
type dnsVersion struct {
	Targets []TargetSpec   `json:"targets"`
	DNS     *DNSData       `json:"dns"`
	Prior   []EndpointAddr `json:"prior,omitempty"`
}
type dnsDelta struct {
	ID         string     `json:"resourceId"`
	Token      uint16     `json:"token"`
	Generation int64      `json:"generation"`
	Before     dnsVersion `json:"before"`
	After      dnsVersion `json:"after"`
}
type dnsChange struct {
	Round         uint64 `json:"round"`
	Instance      string `json:"instance"`
	Guard, Policy int64
	Pair          [2]dnsDelta `json:"pair"`
}

func versionOf(pi PersistedItem) dnsVersion {
	p := clonePersisted(pi)
	return dnsVersion{p.Item.Targets, p.DNS, p.PriorDestinations}
}
func (v dnsVersion) overlay(p PersistedItem) PersistedItem {
	p.Item.Targets, p.DNS, p.PriorDestinations = v.Targets, v.DNS, v.Prior
	return clonePersisted(p)
}

func (delta dnsDelta) matches(p PersistedItem) bool {
	return delta.ID == p.Item.ResourceID && delta.Token == p.Token && delta.Generation == p.Item.Generation
}

// Conntrack may contain flows from either side of a lost acknowledgement.
// Widen only the cleanup history, never the pool used to admit new flows.
func (st LocalState) withPendingDestinations(p PersistedItem) PersistedItem {
	if len(st.PendingDNS) == 0 {
		return p
	}
	change, ok := st.PendingDNS[groupName(p.Item)]
	if ok && change.Instance == st.InstanceID {
		for _, delta := range change.Pair {
			if delta.matches(p) {
				p.PriorDestinations = slices.Clone(p.PriorDestinations)
				p.rememberDestinations(delta.Before.overlay(p))
				p.rememberDestinations(delta.After.overlay(p))
				break
			}
		}
	}
	return p
}

func (st *LocalState) finishPendingDNS(key string) {
	for _, delta := range st.PendingDNS[key].Pair {
		if p, ok := st.Items[delta.ID]; ok && delta.matches(p) {
			st.Items[delta.ID] = st.withPendingDestinations(p)
		}
	}
	delete(st.PendingDNS, key)
}

func (d dnsChange) versions(st LocalState, after bool) (pair [2]PersistedItem, ok bool) {
	if d.Instance != st.InstanceID {
		return
	}
	for j, delta := range d.Pair {
		p, found := st.Items[delta.ID]
		if !found || !delta.matches(p) || p.DNS == nil {
			return
		}
		if after {
			pair[j] = delta.After.overlay(p)
		} else {
			pair[j] = delta.Before.overlay(p)
		}
	}
	return pair, true
}

func changedPair(old, next domainGroup) bool {
	for j, p := range old.pair {
		n := next.pair[j]
		if !reflect.DeepEqual(p.Item.Targets, n.Item.Targets) {
			return true
		}
		for k, a := range n.DNS.Addresses {
			oldA := p.DNS.Addresses[k]
			if oldA.EchoIP != a.EchoIP || oldA.Version != a.Version || oldA.Cached != a.Cached {
				return true
			}
		}
	}
	return false
}

type domainPublisher interface {
	changeDomain(context.Context, string, [2]PersistedItem, func() error) error
	collectDomains(context.Context, string, map[uint16]bool) error
}

func (c *Coordinator) saveDNSLocked(st LocalState) error {
	if c.dns.save != nil {
		return c.dns.save(st)
	}
	if c.journal == nil || c.journal.Path() == "" {
		return errors.New("DNS checkpoint unavailable")
	}
	return c.journal.SaveWithBackup(st)
}

func (c *Coordinator) markForGCLocked(d dnsChange) {
	if c.dns.cleanup == nil {
		c.dns.cleanup = map[uint16]bool{}
	}
	for _, p := range d.Pair {
		c.dns.cleanup[p.Token] = true
	}
}

// Confirm ambiguous writes promptly. A persistently unavailable kernel
// or state directory must not cause a full read and checkpoint every tick.
type dnsBackoff struct {
	at    time.Time
	delay time.Duration
}

func (b *dnsBackoff) postpone(now time.Time) {
	b.delay = min(30*time.Second, max(time.Second, 2*b.delay))
	b.at = now.Add(b.delay)
}

func (c *Coordinator) collectDNSLocked(ctx context.Context) {
	if len(c.dns.cleanup) == 0 || c.journalCorrupt || c.monoNow().Before(c.dns.cleanupRetry.at) {
		return
	}
	if backend, ok := c.backend.(domainPublisher); ok {
		if err := backend.collectDomains(ctx, c.state.InstanceID, c.dns.cleanup); err != nil {
			c.dns.cleanupRetry.postpone(c.monoNow())
			return
		}
	}
	c.dns.cleanup = nil
	c.dns.cleanupRetry = dnsBackoff{}
}

func verifyDNS(s InspectSnapshot, pair [2]PersistedItem, restart bool) bool {
	for _, p := range pair {
		if restart {
			// Inspect the mappings as found, before startup rebuilds paused
			// objects. The kernel fence, not this copy, controls admission.
			p.Item.Paused = false
			p.Item.Draining = false
			p.State = "active"
			s.FencedTokens = nil
		}
		if _, reason := s.verify(p, !restart); reason != "" {
			return false
		}
	}
	return true
}

func identifyDNS(st LocalState, d dnsChange, snap InspectSnapshot, restart bool) (pair [2]PersistedItem, ok bool) {
	before, ok := d.versions(st, false)
	if !ok || snap.ForeignConflict {
		return pair, false
	}
	after, _ := d.versions(st, true)
	// Invisible changes (e.g. an unused FIFO backup) cannot be positively
	// attributed after a crash. Keep the last confirmed address in that case.
	if restart && verifyDNS(snap, before, true) {
		return before, true
	}
	if verifyDNS(snap, after, restart) {
		return after, true
	}
	if verifyDNS(snap, before, restart) {
		return before, true
	}
	return pair, false
}

func putPair(st *LocalState, pair [2]PersistedItem) {
	for _, p := range pair {
		st.Items[p.Item.ResourceID] = p
	}
}

func (c *Coordinator) recoverDNSStartLocked(ctx context.Context, snap InspectSnapshot) error {
	var tokens []uint16
	for _, d := range c.state.PendingDNS {
		for _, delta := range d.Pair {
			if p, found := c.state.Items[delta.ID]; found && d.Instance == c.state.InstanceID && delta.matches(p) && snap.TokensPresent[p.Token] {
				tokens = addFence(tokens, p.Token)
			}
		}
	}
	if snap.ForeignConflict {
		return errors.New("cannot recover foreign DNS mappings")
	}
	if len(tokens) > 0 {
		if err := c.backend.FenceTokens(ctx, c.state.InstanceID, tokens, nil); err != nil {
			return err
		}
	}
	for k, d := range c.state.PendingDNS {
		before, ok := d.versions(c.state, false)
		if !ok {
			c.state.finishPendingDNS(k)
			continue
		}
		found, confirmed := identifyDNS(c.state, d, snap, true)
		if !confirmed {
			missing := before[0].Item.Family == 4 && !snap.IPv4TableOwned || before[0].Item.Family == 6 && !snap.IPv6TableOwned
			found = before
			if !missing {
				// Ambiguous and still present. No recovery cache is trusted.
				for i := range found {
					found[i].DNS = nil
				}
			}
		}
		for j := range found {
			p := &found[j]
			p.Item.Paused = true
			p.State = "paused"
			if p.PauseReason == "" {
				p.PauseReason = PauseReasonRestartUnverified
			}
			c.state.FencedTokens = addFence(c.state.FencedTokens, p.Token)
		}
		putPair(&c.state, found)
		c.state.finishPendingDNS(k)
	}
	return nil
}

// A protocol fence can stop TCP while UDP continues to carry traffic.
// Require one consistent version across all surviving active resources.
// Never use a paused mapping to infer the address, or change its lifecycle.
func (d dnsChange) liveReadback(st LocalState, snap InspectSnapshot) (live []PersistedItem, known bool) {
	if d.Instance != st.InstanceID {
		return nil, true
	}
	var before, after []PersistedItem
	beforeOK, afterOK := !snap.ForeignConflict, !snap.ForeignConflict
	for _, delta := range d.Pair {
		p, ok := st.Items[delta.ID]
		if !ok || !delta.matches(p) || p.State != "active" || p.Item.Paused || p.Item.Draining || p.Finalized {
			continue
		}
		live = append(live, p)
		a, b := delta.Before.overlay(p), delta.After.overlay(p)
		before, after = append(before, a), append(after, b)
		_, oldErr := snap.verify(a, true)
		_, newErr := snap.verify(b, true)
		beforeOK = beforeOK && oldErr == ""
		afterOK = afterOK && newErr == ""
	}
	if afterOK || len(live) == 0 {
		return after, true
	}
	if beforeOK {
		return before, true
	}
	return live, false
}

// A failed readback cannot let an unrelated full-table rebuild silently
// reinstall the older address. Fences and retirement still take precedence.
func (c *Coordinator) protectUnknownLocked(ctx context.Context, st *LocalState) error {
	if len(c.dns.unknown) == 0 {
		return nil
	}
	snap, err := c.backend.Inspect(ctx, c.state.InstanceID)
	if err != nil {
		return err
	}
	for key := range c.dns.unknown {
		d, ok := c.state.PendingDNS[key]
		if !ok {
			continue
		}
		pair, ok := d.liveReadback(c.state, snap)
		if !ok {
			for _, delta := range d.Pair {
				if p := st.Items[delta.ID]; delta.matches(p) && p.State == "active" && !p.Item.Paused {
					return errors.New("pending DNS readback")
				}
			}
			continue
		}
		for _, observed := range pair {
			p, found := st.Items[observed.Item.ResourceID]
			if found && p.Token == observed.Token && p.Item.Generation == observed.Item.Generation {
				st.Items[p.Item.ResourceID] = versionOf(observed).overlay(p)
			}
		}
	}
	return nil
}

func (c *Coordinator) reconcileDNSLocked(ctx context.Context) {
	if len(c.state.PendingDNS) == 0 || c.dns.busy || c.journalCorrupt || c.monoNow().Before(c.dns.readRetry.at) {
		return
	}
	defer func() {
		if len(c.state.PendingDNS) == 0 {
			c.dns.readRetry = dnsBackoff{}
		} else {
			c.dns.readRetry.postpone(c.monoNow())
		}
	}()
	snap, e := c.backend.Inspect(ctx, c.state.InstanceID)
	if e != nil {
		return
	}
	next := cloneLocalState(c.state)
	var done []dnsChange
	for k, d := range c.state.PendingDNS {
		pair, known := d.liveReadback(c.state, snap)
		if !known {
			// Do not guess which half was switched. Fail closed only
			// for this owned pair and advertise an unverified state.
			var tokens []uint16
			for _, it := range pair {
				if snap.TokensPresent[it.Token] && !snap.ForeignConflict {
					tokens = append(tokens, it.Token)
				}
			}
			if len(tokens) > 0 {
				for _, p := range pair {
					c.expireItemLocked(p.Item.ResourceID, p, PauseReasonRestartUnverified)
				}
				c.state.SnapshotGen++
				_ = c.enforceFencesLocked(ctx, tokens)
				return
			}
			continue
		}
		for _, p := range pair {
			next.Items[p.Item.ResourceID] = p
		}
		done = append(done, d)
		next.finishPendingDNS(k)
	}
	if len(done) == 0 {
		return
	}
	next.SnapshotGen++
	if c.saveDNSLocked(next) != nil {
		return
	}
	c.state = next
	for key := range c.dns.unknown {
		if _, exists := next.PendingDNS[key]; !exists {
			delete(c.dns.unknown, key)
		}
	}
	for _, d := range done {
		// A recovered publication has no corresponding in-memory health
		// proof. Never describe B using A's last samples. Recheck it now.
		if pair, ok := d.versions(next, false); ok {
			key := groupName(pair[0].Item)
			delete(c.dns.live, key)
			delete(c.dns.retry, key)
		}
		c.markForGCLocked(d)
	}
}

func (c *Coordinator) activeDomainLocked(p PersistedItem) bool {
	if p.DNS == nil || p.State != "active" || p.Item.Paused || p.Item.Draining || p.ProtocolFenced || p.Finalized ||
		slices.Contains(c.state.FencedTokens, p.Token) || c.leaseLeftLocked(p, c.wallNowMs(), c.monoNow()) < time.Second+defaultCommitSlack {
		return false
	}
	for _, intent := range c.state.PendingIntents {
		if intent.Owner == (OwnerRef{p.Item.OwnerKind, p.Item.OwnerID}) {
			return false
		}
	}
	return true
}

func (c *Coordinator) currentGroupLocked(g domainGroup, session string, local mapAddrSet) bool {
	if c.journalCorrupt || c.rollbackPending || session == "" && !c.unified || session != c.sessionID {
		return false
	}
	a := g.pair[0].Item
	guard := c.dns.guards[scopeFor(a)]
	if !guard.Complete || guard.GuardSeq != g.guard.GuardSeq || !g.safe(local, guard) ||
		g.policy != c.state.OwnerPolicyEpochs[ownerKeyOf(OwnerRef{a.OwnerKind, a.OwnerID})] {
		return false
	}
	for _, old := range g.pair {
		current, ok := c.state.Items[old.Item.ResourceID]
		if !ok || current.Token != old.Token || current.Item.Generation != old.Item.Generation || !c.activeDomainLocked(current) || !c.authorizedDNSLocked(current) ||
			!reflect.DeepEqual(current.Item.Targets, old.Item.Targets) || !reflect.DeepEqual(current.DNS, old.DNS) {
			return false
		}
	}
	return true
}

// One complete post-publication conntrack dump serves the whole DNS
// round. A failed or partial dump must never evict a live destination.
func (c *Coordinator) historyFlows(ctx context.Context, st LocalState, keys []string, done map[string]bool) map[uint16][]ConntrackFlow {
	const reviewAt = 64
	needed := map[uint16][]ConntrackFlow{}
	for _, k := range keys {
		if !done[k] {
			continue
		}
		for _, p := range st.PendingDNS[k].Pair {
			if len(p.After.Prior) >= reviewAt || len(p.After.DNS.History) >= reviewAt {
				needed[p.Token] = nil
			}
		}
	}
	if len(needed) == 0 {
		return nil
	}
	flows, e := c.backend.ListConntrack(ctx)
	if e != nil || ctx.Err() != nil {
		return nil
	}
	for _, f := range flows {
		if _, ok := needed[f.Token]; ok {
			needed[f.Token] = append(needed[f.Token], f)
		}
	}
	return needed
}

func pruneDNSHistory(p PersistedItem, flows []ConntrackFlow) PersistedItem {
	live := map[EndpointAddr]bool{}
	proto := uint8(6)
	if p.Item.Transport == "udp" {
		proto = 17
	}
	for _, f := range flows {
		if f.Token != p.Token {
			continue
		}
		reply, e := netip.ParseAddr(f.ReplySrc)
		_, original := netip.ParseAddr(f.OrigDst)
		if e != nil || original != nil || f.Family == 0 || f.Proto == 0 || f.ReplyPort == 0 || f.OrigPort == 0 {
			return p
		}
		if f.Family == p.Item.Family && f.Proto == proto && int(f.OrigPort) == p.Item.Listen.Port {
			// Be conservative when several local addresses share a port.
			live[EndpointAddr{reply.Unmap().String(), int(f.ReplyPort)}] = true
		}
	}
	p = clonePersisted(p)
	unused := func(ep EndpointAddr) bool {
		ep.IP = NormalizeAddr(ep.IP)
		return !live[ep]
	}
	p.PriorDestinations = slices.DeleteFunc(p.PriorDestinations, unused)
	p.DNS.History = slices.DeleteFunc(p.DNS.History, func(h dnsHistory) bool { return unused(h.EndpointAddr) })
	return p
}

func (c *Coordinator) unknownDNSLocked(k string) bool {
	if c.dns.unknown == nil {
		c.dns.unknown = map[string]bool{}
	}
	c.dns.unknown[k] = true
	return false
}

func (c *Coordinator) commitDNSGroup(ctx context.Context, session, k string, old, next domainGroup, round uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	d, exists := c.state.PendingDNS[k]
	if !exists || d.Round != round {
		return false
	}
	check := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		local, e := localIPs()
		if e != nil || !c.currentGroupLocked(old, session, local) || !next.safe(local, old.guard) {
			return fmt.Errorf("DNS candidate no longer current")
		}
		return nil
	}
	if check() != nil {
		return true
	}
	pair, ok := d.versions(c.state, true)
	if !ok {
		return true
	}
	snap, err := c.backend.Inspect(ctx, c.state.InstanceID)
	if err != nil {
		return true
	}
	if !verifyDNS(snap, old.pair, false) {
		return c.unknownDNSLocked(k)
	}
	if pub, ok := c.backend.(domainPublisher); ok {
		// An error may be a lost ACK. The post-state, not the return code,
		// determines the outcome of this group.
		_ = pub.changeDomain(ctx, c.state.InstanceID, pair, check)
	} else {
		st := cloneLocalState(c.state)
		putPair(&st, pair)
		_, _ = c.applyStateLocked(ctx, st, c.wallNowMs(), "", nil)
	}
	snap, err = c.backend.Inspect(ctx, c.state.InstanceID)
	if err == nil {
		if observed, known := identifyDNS(c.state, d, snap, false); known {
			putPair(&c.state, observed)
			return true
		}
	}
	return c.unknownDNSLocked(k)
}

// The old mapping is known to have survived. Do not call this on an
// ambiguous write: pendingDNS owns that case until readback is conclusive.
type dnsRetry struct {
	at       time.Time
	delay    time.Duration
	reason   string
	attempts map[string]int64
}

func (r dnsRetry) due(now time.Time) bool {
	return !r.at.IsZero() && !now.Before(r.at)
}

func (c *Coordinator) retryPublicationLocked(key string, old, next domainGroup) {
	if c.dns.retry == nil {
		c.dns.retry = map[string]dnsRetry{}
	}
	delay := min(time.Minute, max(5*time.Second, c.dns.retry[key].delay*2))
	r := dnsRetry{at: c.monoNow().Add(delay), delay: delay, reason: "PUBLISH_FAILED", attempts: map[string]int64{}}
	if next.observation == nil {
		r.reason = "BUDGET_EXHAUSTED"
		for _, t := range old.pair[0].Item.Targets {
			r.attempts[t.TargetID] = c.wallNowMs()
		}
	} else {
		for j, p := range next.pair {
			prior := old.pair[j]
			for i, t := range p.Item.Targets {
				a, prev := p.DNS.Addresses[t.TargetID], prior.DNS.Addresses[t.TargetID]
				if a.EchoIP != prev.EchoIP || a.Version != prev.Version || a.Cached != prev.Cached || !reflect.DeepEqual(t, prior.Item.Targets[i]) {
					r.attempts[t.TargetID] = next.observation.targets[t.TargetID].Attempt
				}
			}
		}
	}
	c.dns.retry[key] = r
	if c.shouldLog("dns-write:"+key, time.Minute) {
		fmt.Printf("[nft] DNS mapping unchanged: group=%s reason=%s retry=%s\n", key, r.reason, delay)
	}
}

func (c *Coordinator) recordObservationLocked(key string, g domainGroup) {
	if g.lookup {
		delete(c.dns.retry, key)
	}
	c.dns.live[key] = g.observation
	for id, a := range g.observation.targets {
		if a.Reason != "" && c.shouldLog("dns:"+key+":"+id+":"+a.Reason, time.Minute) {
			fmt.Printf("[nft] DNS target: group=%s target=%s reason=%s\n", key, id, a.Reason)
		}
	}
}

func (c *Coordinator) publishDNS(ctx context.Context, session string, old, next map[string]domainGroup) {
	c.mu.Lock()
	c.dns.probing = nil
	local, err := localIPs()
	if err != nil || ctx.Err() != nil || c.journalCorrupt {
		c.mu.Unlock()
		return
	}
	st := cloneLocalState(c.state)
	c.dns.round++
	round := c.dns.round
	if c.dns.live == nil {
		c.dns.live = map[string]*domainObservation{}
	}
	var keys []string
	for key, g := range old {
		if _, ok := next[key]; !ok && c.currentGroupLocked(g, session, local) {
			c.retryPublicationLocked(key, g, domainGroup{})
		}
	}
	for _, k := range sortedKeys(next) {
		g := next[k]
		if _, pending := st.PendingDNS[k]; pending || !c.currentGroupLocked(old[k], session, local) || !g.safe(local, g.guard) {
			continue
		}
		if !changedPair(old[k], g) {
			c.recordObservationLocked(k, g)
			continue
		}
		d := dnsChange{Round: round, Instance: st.InstanceID, Guard: g.guard.GuardSeq, Policy: g.policy}
		for j, p := range g.pair {
			d.Pair[j] = dnsDelta{p.Item.ResourceID, p.Token, p.Item.Generation, versionOf(old[k].pair[j]), versionOf(p)}
		}
		keys = append(keys, k)
		st.PendingDNS[k] = d
	}
	if len(keys) == 0 || c.saveDNSLocked(st) != nil {
		for _, k := range keys {
			c.retryPublicationLocked(k, old[k], next[k])
		}
		c.mu.Unlock()
		return
	}
	c.state = st
	hook := c.dns.afterGroup
	c.mu.Unlock()
	done := map[string]bool{}
	for _, k := range keys {
		done[k] = c.commitDNSGroup(ctx, session, k, old[k], next[k], round)
		if hook != nil {
			hook(k)
		}
	}
	flows := c.historyFlows(ctx, st, keys, done)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.journalCorrupt {
		return
	}
	final := cloneLocalState(c.state)
	final.SnapshotGen++
	for _, k := range keys {
		if done[k] && final.PendingDNS[k].Round == round {
			for _, delta := range final.PendingDNS[k].Pair {
				p := final.Items[delta.ID]
				if fs, ok := flows[p.Token]; ok && p.Token == delta.Token && p.DNS != nil && p.Item.Generation == delta.Generation && reflect.DeepEqual(p.Item.Targets, delta.After.Targets) {
					final.Items[delta.ID] = pruneDNSHistory(p, fs)
				}
			}
			delete(final.PendingDNS, k)
		}
	}
	if c.saveDNSLocked(final) != nil {
		c.dns.readRetry = dnsBackoff{}
		return
	}
	c.state = final
	for _, k := range keys {
		if !done[k] {
			c.dns.readRetry = dnsBackoff{}
			continue
		}
		change := st.PendingDNS[k]
		c.markForGCLocked(change)
		g := next[k]
		valid := session == c.sessionID
		for _, p := range g.pair {
			v := c.state.Items[p.Item.ResourceID]
			if v.Token != p.Token || v.State != "active" || v.DNS == nil || v.Item.Generation != p.Item.Generation ||
				!reflect.DeepEqual(v.Item.Targets, p.Item.Targets) || !reflect.DeepEqual(v.DNS.Addresses, p.DNS.Addresses) {
				valid = false
			}
		}
		if valid && c.dns.live != nil {
			c.recordObservationLocked(k, g)
		} else if c.currentGroupLocked(old[k], session, local) {
			c.retryPublicationLocked(k, old[k], g)
		}
	}
	c.collectDNSLocked(ctx)
}
