package nftforward

import (
	"context"
	"maps"
	"slices"
	"time"
)

func (c *Coordinator) blockedDomainLocked(p PersistedItem) bool {
	if _, pending := c.state.PendingDNS[groupName(p.Item)]; pending {
		return true
	}
	local, e := localIPs()
	guard := c.dns.guards[scopeFor(p.Item)]
	return e != nil || !guard.Complete || !(domainGroup{pair: [2]PersistedItem{p, p}}).safe(local, guard)
}

// Guard or interface changes invalidate unsafe cached addresses immediately;
// a subsequent successful lookup alone may never reactivate a fenced rule.
func (c *Coordinator) reviewAddressesLocked() error {
	if c.journalCorrupt {
		return c.journalErr
	}
	active := map[string]bool{}
	var tokens []uint16
	var local mapAddrSet
	var e error
	used := map[string]bool{}
	for _, p := range c.state.Items {
		if p.DNS == nil || p.State != "active" {
			continue
		}
		key := groupName(p.Item)
		used[key] = true
		if local == nil && e == nil {
			local, e = localIPs()
		}
		guard := c.dns.guards[scopeFor(p.Item)]
		// Local interface conflicts still matter while a session is offline or
		// public endpoints are being synchronized. New work requires a full guard.
		if e != nil || !(domainGroup{pair: [2]PersistedItem{p, p}}).safe(local, guard) {
			active[key] = true
		}
		if d, ok := c.state.PendingDNS[key]; ok {
			if pair, found := d.versions(c.state, true); found && !(domainGroup{pair: pair}).safe(local, guard) {
				active[key] = true
			}
		}
	}
	for key := range c.dns.live {
		if !used[key] {
			delete(c.dns.live, key)
		}
	}
	for key := range c.dns.retry {
		if !used[key] {
			delete(c.dns.retry, key)
		}
	}
	for id, p := range c.state.Items {
		if p.State != "active" || p.DNS == nil || !active[groupName(p.Item)] {
			continue
		}
		c.expireItemLocked(id, p, PauseReasonRestartUnverified)
		tokens = addFence(tokens, p.Token)
	}
	if len(tokens) > 0 {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		c.state.SnapshotGen++
		return c.enforceFencesLocked(ctx, tokens)
	}
	return nil
}

func (c *Coordinator) refreshDomains(ctx context.Context, lookup bool) {
	c.refreshDomainPass(ctx, lookup, 25*time.Second)
}

func (c *Coordinator) refreshDomainPass(ctx context.Context, lookup bool, budget time.Duration) {
	c.mu.Lock()
	c.reconcileDNSLocked(ctx)
	c.collectDNSLocked(ctx)
	if c.dns.busy || c.journalCorrupt || c.rollbackPending || ctx.Err() != nil {
		c.mu.Unlock()
		return
	}
	now := c.monoNow()
	if lookup || now.After(c.dns.reviewAt) {
		c.reviewAddressesLocked()
		c.dns.reviewAt = now.Add(3 * time.Second)
	}
	if c.sessionID == "" && !c.unified {
		c.mu.Unlock()
		return
	}
	for k, ref := range c.dns.refs {
		if !now.Before(ref.expires) {
			delete(c.dns.refs, k)
		}
	}
	var batch []domainGroup
	old := map[string]domainGroup{}
	byKey := map[string][]PersistedItem{}
	for _, p := range c.state.Items {
		if p.DNS == nil || !c.activeDomainLocked(p) || !c.authorizedDNSLocked(p) {
			continue
		}
		k := groupName(p.Item)
		if _, pending := c.state.PendingDNS[k]; pending {
			continue
		}
		if !lookup {
			retry, obs := c.dns.retry[k], c.dns.live[k]
			// A failed checkpoint leaves the previous health deadline in the
			// past. Do not let it bypass the group's publication backoff.
			if now.Before(retry.at) {
				continue
			}
			firstRun := obs == nil && retry.at.IsZero()
			healthDue := obs != nil && !obs.nextHealth.IsZero() && !obs.nextHealth.After(now)
			if !firstRun && !healthDue && !retry.due(now) {
				continue
			}
		}
		byKey[k] = append(byKey[k], clonePersisted(p))
	}
	if len(byKey) == 0 {
		c.mu.Unlock()
		return
	}
	local, err := localIPs()
	if err != nil {
		c.mu.Unlock()
		return
	}
	keys := sortedKeys(byKey)
	slices.SortStableFunc(keys, func(a, b string) int {
		x, y := c.dns.retry[a].at, c.dns.retry[b].at
		if x.IsZero() != y.IsZero() {
			if x.IsZero() {
				return 1
			}
			return -1
		}
		return x.Compare(y)
	})
	for _, k := range keys {
		groups, ok := groupItems(byKey[k])
		if !ok {
			continue
		}
		g, ok := groups[k]
		if !ok {
			continue
		}
		it := g.pair[0].Item
		g.policy = c.state.OwnerPolicyEpochs[ownerKeyOf(OwnerRef{it.OwnerKind, it.OwnerID})]
		g.guard = c.dns.guards[scopeFor(it)]
		if !g.guard.Complete || !g.safe(local, g.guard) {
			continue
		}
		g.lookup = lookup || c.dns.live[k] == nil || c.dns.retry[k].due(now)
		g.filter = newFilter(g.pair, g.guard, local)
		if ob := c.dns.live[k]; ob != nil {
			g.candidates = maps.Clone(ob.targets)
		}
		batch = append(batch, g)
		old[k] = g
	}
	if len(batch) == 0 {
		c.mu.Unlock()
		return
	}
	c.dns.busy = true
	session, resolver, dial := c.sessionID, c.dns.resolver, c.dns.dial
	c.mu.Unlock()
	defer func() { c.mu.Lock(); c.dns.busy = false; c.dns.probing = nil; c.mu.Unlock() }()
	// Bound a whole pass. A stalled DNS server cannot build a permanent queue
	// of stale candidates, and the renewal and fence paths never wait here.
	round, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	// A provider outage must leave time for healthy groups to finish
	// admission. Lookups still have an individual three-second limit.
	query, stopQuery := context.WithTimeout(round, budget*2/3)
	answers := resolveNames(query, resolver, batch)
	stopQuery()
	// A delayed lookup must not start new health traffic after a pause,
	// changed ingress protection, expired lease, or control reconnect.
	c.mu.Lock()
	local, err = localIPs()
	if err != nil {
		c.mu.Unlock()
		return
	}
	valid := batch[:0]
	for _, g := range batch {
		if c.currentGroupLocked(g, session, local) {
			g.filter = newFilter(g.pair, g.guard, local)
			// Publish the waiting state only. The prospective IP and its samples
			// are never returned as the address of a serving target.
			if healthApplicable(g.pair[0].Item) || healthApplicable(g.pair[1].Item) {
				for i, t := range g.pair[0].Item.Targets {
					a := g.candidate(i, answers, time.Now().UnixMilli())
					if a.IP == "" || (a.IP == t.IP && a.EchoIP == g.pair[0].DNS.Addresses[t.TargetID].EchoIP) {
						continue
					}
					k := groupName(g.pair[0].Item)
					if c.dns.probing == nil {
						c.dns.probing = map[string]map[string]int64{}
					}
					if c.dns.probing[k] == nil {
						c.dns.probing[k] = map[string]int64{}
					}
					c.dns.probing[k][t.TargetID] = a.Attempt
				}
			}
			valid = append(valid, g)
		}
	}
	c.mu.Unlock()
	batch = valid
	jobs := make(chan domainGroup, len(batch))
	results := make(chan domainGroup, len(batch))
	// A group with no applicable probes should not sit behind occupied
	// probe slots. Within each class prefer groups deferred last round.
	for _, health := range []bool{false, true} {
		for _, g := range batch {
			if health == (healthApplicable(g.pair[0].Item) || healthApplicable(g.pair[1].Item)) {
				jobs <- g
			}
		}
	}
	close(jobs)
	for range min(8, len(batch)) {
		go func() {
			for g := range jobs {
				if round.Err() != nil {
					results <- domainGroup{}
					continue
				}
				checked := c.checkedDial(dial, func() bool {
					return c.currentGroupLocked(g, session, local)
				})
				result := evaluateGroup(round, g, answers, checked, false)
				// Cancellation can leave a probe snapshot empty. It is not
				// evidence that every member has failed.
				if round.Err() != nil {
					result = domainGroup{}
				}
				results <- result
			}
		}()
	}
	next := map[string]domainGroup{}
	for range batch {
		g := <-results
		if g.observation != nil {
			next[groupName(g.pair[0].Item)] = g
		}
	}
	if ctx.Err() == nil {
		// Commit only complete groups, even if others missed this pass.
		// The parent context and each lease are checked again at commit.
		c.publishDNS(ctx, session, old, next)
	}
}

func (c *Coordinator) dnsRefreshLoop(ctx context.Context) {
	last := c.monoNow()
	for ctx.Err() == nil {
		c.mu.Lock()
		now := c.monoNow()
		due := c.dns.urgent || now.Sub(last) >= time.Duration(c.dnsSecondsLocked())*time.Second
		c.dns.urgent = false
		if due {
			last = now
		}
		wake := c.dns.wake
		c.mu.Unlock()
		c.refreshDomains(ctx, due)
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-wake:
			timer.Stop()
		case <-timer.C:
		}
	}
}
