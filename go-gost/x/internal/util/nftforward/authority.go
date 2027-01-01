package nftforward

import (
	"context"
	"errors"
	"fmt"
	"time"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/go-gost/x/meter"
)

func (c *Coordinator) pairLocked(s wire.Scope, k wire.KernelPair) ([2]PersistedItem, error) {
	var pair [2]PersistedItem
	if !c.started || !c.unified || c.book == nil || c.journalCorrupt || c.backend == nil || c.state.InstanceID != s.Object.Site.InstanceID || c.book.Site != s.Object.Site || !k.Matches(s) {
		return pair, wire.ErrReconcile
	}
	for i, v := range k.Items {
		pi, ok := c.state.Items[v.ResourceID]
		it := pi.Item
		if !ok || pi.Finalized || pi.Archived || pi.Token != v.Token || it.OwnerKind != s.Owner.OwnerKind || it.OwnerID != s.Owner.OwnerID || it.Generation != s.Object.Generation || it.Role != s.Object.Role || it.Listen.Port != s.Object.Port || it.Transport != [2]string{"tcp", "udp"}[i] || c.state.Legacy.reserved(v.ResourceID) {
			return pair, wire.ErrConflict
		}
		pair[i] = pi
	}
	if wire.KernelDigest([]PlanItem{pair[0].Item, pair[1].Item}) != k.Digest {
		return pair, wire.ErrConflict
	}
	return pair, nil
}
func nftOwner(s wire.Scope) OwnerRef           { return OwnerRef{Kind: s.Owner.OwnerKind, ID: s.Owner.OwnerID} }
func itemsOf(pair [2]PersistedItem) []PlanItem { return []PlanItem{pair[0].Item, pair[1].Item} }

// A positive inspection always includes the actual mappings and the two
// counters. An intact, fenced preparation may be armed but is never live.
func (c *Coordinator) validateLocked(s wire.Scope, pair [2]PersistedItem, snap InspectSnapshot, live bool) error {
	return c.verifyPairLocked(s, pair, snap, live, false)
}
func (c *Coordinator) verifyPairLocked(s wire.Scope, pair [2]PersistedItem, snap InspectSnapshot, live, allowAbsent bool) error {
	if c.rollbackPending || snap.Digest == "" || !c.boundHere(itemsOf(pair)) {
		return wire.ErrReconcile
	}
	for _, p := range pair {
		if live && (p.Item.Paused || p.State != "active" && p.State != "draining" || c.leaseLeftLocked(p, c.wallNowMs(), c.monoNow()) <= 0) {
			return wire.ErrRestricted
		}
		if p.ProtocolFenced || p.Item.Transport == "tcp" && (c.protocolFailed[p.Item.Family] || snap.ProtocolMismatch[p.Item.Family]) {
			return wire.ErrRestricted
		}
		if _, why := snap.verifyBinding(p, !p.Item.Paused, allowAbsent); why != "" {
			return fmt.Errorf("kernel %s: %s", p.Item.ResourceID, why)
		}
		for _, v := range c.state.PendingIntents {
			if _, found := v.AllocatedTokens[p.Item.ResourceID]; found {
				return wire.ErrReconcile
			}
		}
	}
	if domainItem(pair[0].Item) {
		guard := c.dns.guards[scopeFor(pair[0].Item)]
		local, e := localIPs()
		if e != nil || !guard.Complete || !(domainGroup{pair: pair}).safe(local, guard) {
			return wire.ErrRestricted
		}
	}
	return nil
}
func (c *Coordinator) CheckPair(s wire.Scope, k wire.KernelPair) error {
	return c.checkPair(s, k, false)
}

// RestartFenced requires an affirmative fence on each original token,
// not merely a missing listener, missing lease or an inactive local row.
func (c *Coordinator) RestartFenced(s wire.Scope, k wire.KernelPair) bool {
	return c.checkPair(s, k, true) == nil
}

func (c *Coordinator) checkPair(s wire.Scope, k wire.KernelPair, stopped bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	pair, e := c.pairLocked(s, k)
	if e != nil {
		return e
	}
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	snap, e := c.backend.Inspect(ctx, c.state.InstanceID)
	if e != nil {
		return e
	}
	// A literal address can become local after activation. Recheck the
	// current targets without making proof of a restart fence depend on them.
	// InstallPair rechecks prepared targets before reopening the listener.
	if !stopped && !domainItem(pair[0].Item) {
		for _, v := range pair {
			if v.State == "active" && !v.Item.Paused {
				if err := permittedTargets(itemsOf(pair)); err != nil {
					return fmt.Errorf("%w: %s", wire.ErrRestricted, err)
				}
				break
			}
		}
	}
	if stopped {
		for _, v := range pair {
			if !v.Item.Paused || v.CounterIssue != "" || !snap.FencedTokens[v.Token] || snap.LeasedTokens[v.Token] {
				return wire.ErrReconcile
			}
		}
	}
	return c.verifyPairLocked(s, pair, snap, false, true)
}

func (c *Coordinator) kernelMeterLocked(a wire.Authority, w wire.Wallet, pair [2]PersistedItem, snap InspectSnapshot) error {
	for i, m := range a.Meters {
		pi := pair[i]
		if !identityMatches(pi.Item, m) {
			return wire.ErrConflict
		}
		if k, ok := c.streams[m.ResourceID]; ok && k != m.Stream {
			return wire.ErrConflict
		}
		n := snap.Counters[pi.Token]
		if !n.Present {
			return meter.ErrUnknown
		}
		now, bound := c.measured()
		r := meter.Read{At: now, UncertaintyMS: bound, Stream: m.Stream, Physical: wire.Position{D: n.OrigBytes, U: n.ReplyBytes}}
		v, known := c.book.State(m.Stream)
		price := a.Price
		if known {
			if v.Meter != m || v.Ended || v.Gap != nil || v.Price.PricingRev < a.Price.PricingRev {
				return wire.ErrReconcile
			}
			price = v.Price
		} else if pi.State != "prepared" || !pi.Item.Paused || !snap.FencedTokens[pi.Token] || r.Physical != (wire.Position{}) {
			return meter.ErrUnknown
		}
		terms, e := meter.FromWallet(m, price, a.Scope.PolicyEpoch, w)
		if e != nil {
			return e
		}
		if known {
			if e = c.book.Renew(r, terms); e != nil {
				return e
			}
		} else if e = c.book.Register(m, terms, r.Physical, r.At); e != nil {
			return e
		}
		c.streams[m.ResourceID] = m.Stream
		if !v.Running {
			if !pi.Item.Paused {
				return wire.ErrReconcile
			}
			if e = c.book.BeginReading(r); e != nil {
				return e
			}
		} else if e = c.book.Estimate(r); e != nil {
			return e
		}
	}
	return nil
}

// InstallPair is called under the authority manager's generation lock.
// First activation consumes only the already checked preparation. Neither
// a DNS answer nor an unscoped plan can substitute another deployment.
func (c *Coordinator) InstallPair(a wire.Authority, k wire.KernelPair, w wire.Wallet, until int64, now func() int64, allow func() bool, change *wire.Repoint) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ctx, stop := context.WithTimeout(context.Background(), 7*time.Second)
	defer stop()
	c.checkWallClockLocked()
	s := a.Scope
	owner := nftOwner(s)
	pair, e := c.pairLocked(s, k)
	redirect := false
	if e != nil && a.Permit.Mode == wire.Candidate && change != nil && change.Next != nil {
		pair, e = c.routePairLocked(s, k, *change)
		redirect = e == nil
	}
	if e != nil {
		return "", e
	}
	// Re-evaluate after preparation: local addresses can change while a
	// rule is paused. Do this before repairing an ingress or renewing a lease.
	if a.Permit.DrainUntil == 0 {
		if err := permittedTargets(itemsOf(pair)); err != nil {
			return "", fmt.Errorf("%w: %s", wire.ErrRestricted, err)
		}
	}
	if c.liveSteps == nil {
		c.liveSteps = map[string]string{}
	}
	if !allow() || now() >= until || s.PolicyEpoch < c.state.OwnerPolicyEpochs[ownerKeyOf(owner)] && a.Permit.DrainUntil == 0 {
		return "", wire.ErrRestricted
	}
	snap, e := c.backend.Inspect(ctx, c.state.InstanceID)
	if e != nil {
		return "", e
	}
	missing := c.validateLocked(s, pair, snap, false) != nil
	if missing && (a.Permit.Mode == wire.Candidate || a.Permit.DrainUntil != 0 || c.verifyPairLocked(s, pair, snap, true, true) != nil) {
		return "", wire.ErrReconcile
	}
	if e = c.kernelMeterLocked(a, w, pair, snap); e != nil {
		return "", e
	}
	if !allow() {
		return "", wire.ErrRestricted
	}
	if missing {
		b, ok := c.backend.(interface {
			repairIngress(context.Context, string, [2]PersistedItem, func() bool) error
		})
		if !ok {
			return "", wire.ErrReconcile
		}
		if host, ok := c.backend.(interface{ checkHostPort(PlanItem) error }); ok {
			for _, v := range pair {
				if e := host.checkHostPort(v.Item); e != nil {
					return "", e
				}
			}
		}
		if err := b.repairIngress(ctx, c.state.InstanceID, pair, func() bool { return allow() && until-now() > 1500 }); err != nil {
			return "", err
		}
		fresh, err := c.backend.Inspect(ctx, c.state.InstanceID)
		if err != nil || c.validateLocked(s, pair, fresh, true) != nil || !allow() {
			return "", wire.ErrReconcile
		}
	}
	mono := c.monoNow()
	left := until - now()
	if left < 1500 {
		return "", wire.ErrRestricted
	}
	q := PlanRequest{Schema: 2, NodeID: s.Object.Site.NodeID, SessionID: c.sessionID, LeaseVersion: 2, OperationID: a.Step.OpID, CommandID: a.Step.CommandID, Owner: owner, Revision: s.Object.Generation, PolicyEpoch: s.PolicyEpoch, ClockEpoch: c.clockEpoch, NodeMonoDeadlineMs: mono.Sub(c.procStart).Milliseconds() + left}
	if !redirect && !pair[0].Item.Paused && !pair[1].Item.Paused {
		q.LeaseEpochs = map[string]int64{}
		q.DrainOnly = map[string]bool{}
		endpoints := map[string]time.Time{}
		for _, pi := range pair {
			id := pi.Item.ResourceID
			if pi.Item.Draining != (a.Permit.DrainUntil > 0) {
				return "", wire.ErrRestricted
			}
			q.ResourceIDs = append(q.ResourceIDs, id)
			q.LeaseEpochs[id] = max(s.PolicyEpoch, c.state.OwnerPolicyEpochs[ownerKeyOf(owner)])
			q.DrainOnly[id] = pi.Item.Draining
			endpoints[id] = mono.Add(time.Duration(left) * time.Millisecond)
		}
		out := c.renewLocked(ctx, q, endpoints)
		if !out.Success || len(out.ResourceResults) != 2 || !out.ResourceResults[0].Verified || !out.ResourceResults[1].Verified {
			return "", fmt.Errorf("lease: %s %v", out.Message, out.ResourceResults)
		}
		c.rememberPairLocked(s.Key(), a.Step.CommandID, pair)
		return wire.Fingerprint("kernel-renewal", []any{a.Step, k, out.ResourceResults}), nil
	}
	if a.Permit.DrainUntil > 0 {
		return "", wire.ErrRestricted
	}
	q.Items = itemsOf(pair)
	dns := map[string]*DNSData{}
	for i, pi := range pair {
		if redirect {
			q.Items[i].Next = change.Next
			// Only a separately approved restoration can reactivate the
			// exact published pair after the trial was fenced on expiry.
			if change.Restore {
				q.Items[i].Paused = false
			}
			q.RequireActive = !change.Restore
			q.Action = "activate"
			continue
		}
		if pi.Item.Draining || (pi.State != "prepared" && pi.State != "paused") || !pi.Item.Paused {
			return "", wire.ErrReconcile
		}
		if pi.State == "prepared" && a.Permit.Mode != wire.Candidate {
			return "", wire.ErrRestricted
		}
		q.Items[i].Paused = false
		if pi.DNS != nil {
			dns[pi.Item.ResourceID] = pi.DNS
		}
	}
	if !c.boundHere(q.Items) {
		return "", wire.ErrConflict
	}
	if host, ok := c.backend.(interface{ checkHostPort(PlanItem) error }); ok {
		for _, it := range q.Items {
			if e := host.checkHostPort(it); e != nil {
				return "", e
			}
		}
	}
	receipt := PlanReceipt{CommandID: a.Step.CommandID, RequestDigest: a.Step.Digest, OperationID: a.Step.OpID, Action: "activate", StepID: a.Step.StepID, NodeID: q.NodeID, InstanceID: c.state.InstanceID, SessionID: c.sessionID, BootID: c.state.BootID, NetNS: c.state.NetNS, Owner: owner, Revision: q.Revision, PolicyEpoch: s.PolicyEpoch, Phase: "ACTIVE", ObservedAt: c.wallNowMs()}
	plan := c.stagePlan(q, true, &receipt, dns)
	if plan == nil {
		return "", errors.New(receipt.Message)
	}
	for _, ref := range k.Items {
		if plan.intent.AllocatedTokens[ref.ResourceID] != ref.Token {
			return "", wire.ErrConflict
		}
	}
	if !allow() {
		return "", wire.ErrRestricted
	}
	out := c.applyStaged(ctx, plan, receipt)
	if !out.Success {
		return "", fmt.Errorf("%s: %s", out.FailureCode, out.Message)
	}
	c.rememberPairLocked(s.Key(), a.Step.CommandID, pair)
	return wire.Fingerprint("kernel-activation", []any{a.Step, k, out.ActualDigest}), nil
}

func (c *Coordinator) readPairLocked(s wire.Scope, k wire.KernelPair, snap InspectSnapshot, at int64) (*wire.KernelRead, error) {
	pair, e := c.pairLocked(s, k)
	if e != nil {
		return nil, e
	}
	if e = c.validateLocked(s, pair, snap, true); e != nil {
		return nil, e
	}
	end := at + 120000
	for _, p := range pair {
		end = min(end, at+c.leaseLeftLocked(p, c.wallNowMs(), c.monoNow()).Milliseconds())
	}
	if end <= at {
		return nil, wire.ErrRestricted
	}
	return &wire.KernelRead{Pair: k, LeaseUntil: end, ObservedAt: at}, nil
}

func (c *Coordinator) InspectPair(s wire.Scope, k wire.KernelPair, at int64) (*wire.KernelRead, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.backend == nil {
		return nil, wire.ErrReconcile
	}
	ctx, stop := context.WithTimeout(context.Background(), 4*time.Second)
	defer stop()
	snap, e := c.backend.Inspect(ctx, c.state.InstanceID)
	if e != nil {
		return nil, e
	}
	return c.readPairLocked(s, k, snap, at)
}

// The original pair must still be live. Compute the new digest over the
// *actual* items with just the two next hops replaced. No token, listener,
// accounting binding, address family or source policy can change here.
func (c *Coordinator) routePairLocked(s wire.Scope, k wire.KernelPair, x wire.Repoint) ([2]PersistedItem, error) {
	if s.Owner.OwnerKind != "chain" || x.From.Key() != s.Key() || x.Prior == nil || !k.Matches(s) || k.Items != x.Prior.Items {
		return [2]PersistedItem{}, wire.ErrInvalid
	}
	pair, e := c.pairLocked(x.From, *x.Prior)
	if e != nil && x.Restore {
		// Validate the physical identity even when the entry is still pointed
		// at the rejected destination. The original digest must match after
		// changing *only* the next hop.
		old := k
		old.Digest = wire.KernelDigest([]PlanItem{c.state.Items[k.Items[0].ResourceID].Item, c.state.Items[k.Items[1].ResourceID].Item})
		existing := s
		existing.ConfigDigest = (wire.Bundle{Kernel: &old}).Digest()
		pair, e = c.pairLocked(existing, old)
	}
	if e != nil {
		return pair, e
	}
	items := itemsOf(pair)
	for i, v := range pair {
		if v.Item.Draining || (!x.Restore && (v.State != "active" || v.Item.Paused || c.leaseLeftLocked(v, c.wallNowMs(), c.monoNow()) <= 0)) || x.Restore && v.State != "active" && v.State != "paused" {
			return pair, wire.ErrRestricted
		}
		if x.Next != nil {
			if v.Item.Role != "entry" || v.Item.Next == nil {
				return pair, wire.ErrConflict
			}
			items[i].Next = x.Next
		}
	}
	if wire.KernelDigest(items) != k.Digest || !c.boundHere(items) {
		return pair, wire.ErrConflict
	}
	return pair, nil
}
func (c *Coordinator) CheckRoute(s wire.Scope, k wire.KernelPair, x wire.Repoint) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, e := c.routePairLocked(s, k, x)
	return e
}
