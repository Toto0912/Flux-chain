package nftforward

import (
	"context"
	"errors"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"time"
)

// Only the validated authority manager can provide this snapshot. A protected
// node can still renew within its original budget. The independent guard
// actively fences a user when its local allowance is reached.
type PermitReader func(func(wire.Scope, wire.KernelPair, string, int64))
type renewalPair struct {
	scope wire.Scope
	pair  wire.KernelPair
	until int64
}

func (c *Coordinator) Maintain(ctx context.Context, now func() int64, permits PermitReader) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.started || c.journalCorrupt || c.book == nil || c.backend == nil || len(c.state.Items) == 0 {
		return 0, nil
	}
	c.checkWallClockLocked()
	if c.rollbackPending {
		return 0, wire.ErrRestricted
	}
	var active []renewalPair
	permits(func(s wire.Scope, k wire.KernelPair, cmd string, end int64) {
		if c.liveSteps[s.Key()] == cmd && cmd != "" {
			active = append(active, renewalPair{s, k, end})
		}
	})
	return c.maintainLocked(ctx, now, active)
}

// Session loss can race either side of the renewal write. Accept only
// those two command identities. maintainLocked verifies both live mappings
// and reinstates the old cutoff without reopening a missing or fenced token.
func (c *Coordinator) RetainPair(s wire.Scope, k wire.KernelPair, previous, attempted string, until int64, now func() int64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	live := c.liveSteps[s.Key()]
	if previous == "" || attempted == "" || (live != previous && live != attempted) || !c.started || c.journalCorrupt || c.book == nil || c.rollbackPending {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3500*time.Millisecond)
	defer cancel()
	n, e := c.maintainLocked(ctx, now, []renewalPair{{s, k, until}})
	if n != 2 || e != nil {
		return false
	}
	c.liveSteps[s.Key()] = previous
	return true
}

func (c *Coordinator) maintainLocked(ctx context.Context, now func() int64, active []renewalPair) (int, error) {
	if len(active) == 0 {
		return 0, nil
	}
	snap, e := c.backend.Inspect(ctx, c.state.InstanceID)
	if e != nil {
		return 0, e
	}
	q := PlanRequest{Schema: 2, NodeID: c.nodeID, LeaseVersion: 2, ClockEpoch: c.clockEpoch, LeaseEpochs: map[string]int64{}, DrainOnly: map[string]bool{}}
	local := map[string]time.Time{}
	mono, at := c.monoNow(), now()
	var errs []error
	for _, v := range active {
		s := v.scope
		epoch := c.state.OwnerPolicyEpochs[ownerKeyOf(nftOwner(s))]
		if v.until-at < 1500 || epoch < s.PolicyEpoch {
			continue
		}
		pair, e := c.pairLocked(s, v.pair)
		if e == nil {
			// A higher activation epoch belongs to the successor. Only the
			// original authenticated, already draining pair can survive it.
			if epoch > s.PolicyEpoch && (!pair[0].Item.Draining || !pair[1].Item.Draining) {
				continue
			}
			e = c.validateLocked(s, pair, snap, true)
		}
		if e != nil {
			errs = append(errs, e)
			continue
		}
		for _, p := range pair {
			id := p.Item.ResourceID
			q.ResourceIDs = append(q.ResourceIDs, id)
			q.LeaseEpochs[id] = epoch
			q.DrainOnly[id] = p.Item.Draining
			local[id] = mono.Add(time.Duration(v.until-at) * time.Millisecond)
		}
	}
	if len(local) == 0 {
		return 0, errors.Join(errs...)
	}
	receipt := c.renewLocked(ctx, q, local)
	n := 0
	for _, v := range receipt.ResourceResults {
		if v.Verified && v.LeaseRemaining > 0 {
			n++
		}
	}
	if !receipt.Success || n != len(local) {
		errs = append(errs, wire.ErrReconcile)
	}
	return n, errors.Join(errs...)
}

func (c *Coordinator) ReadPairs(pairs map[wire.Scope]wire.KernelPair, at int64) map[string]*wire.KernelRead {
	if len(pairs) == 0 {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.backend == nil {
		return nil
	}
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	snap, e := c.backend.Inspect(ctx, c.state.InstanceID)
	if e != nil {
		return nil
	}
	out := map[string]*wire.KernelRead{}
	for s, k := range pairs {
		if r, e := c.readPairLocked(s, k, snap, at); e == nil {
			out[s.Key()] = r
		} else if pair, err := c.pairLocked(s, k); err == nil && c.verifyPairLocked(s, pair, snap, true, true) == nil && c.validateLocked(s, pair, snap, true) != nil {
			// This is positive evidence of an absent key. An unknown read
			// does not add a map entry and cannot request repair.
			out[s.Key()] = nil
		}
	}
	return out
}
