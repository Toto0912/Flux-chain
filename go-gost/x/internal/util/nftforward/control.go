package nftforward

import (
	"context"
	"fmt"
	"slices"
	"time"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/go-gost/x/meter"
)

func (c *Coordinator) pairRequestLocked(s wire.Scope, k wire.KernelPair, op string) PlanRequest {
	o := nftOwner(s)
	return PlanRequest{Schema: 2, OperationID: op, Owner: o, NodeID: c.nodeID, SessionID: c.sessionID, PolicyEpoch: max(s.PolicyEpoch, c.state.OwnerPolicyEpochs[ownerKeyOf(o)]), Revision: s.Object.Generation, ResourceIDs: []string{k.Items[0].ResourceID, k.Items[1].ResourceID}, DeleteConntrack: true}
}
func (c *Coordinator) BlockPair(s wire.Scope, prep wire.ResourceCommand) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ctx, stop := context.WithTimeout(context.Background(), 7*time.Second)
	defer stop()
	return c.blockPairLocked(ctx, s, prep)
}
func (c *Coordinator) blockPairLocked(ctx context.Context, s wire.Scope, prep wire.ResourceCommand) (string, error) {
	k := *prep.Bundle.Kernel
	if !k.Matches(s) || s.Object != prep.Scope.Object || c.book == nil || c.book.Site != s.Object.Site {
		return "", wire.ErrConflict
	}
	for _, ref := range k.Items {
		if pi, ok := c.state.Items[ref.ResourceID]; ok && (pi.Token != ref.Token || pi.Item.Generation != s.Object.Generation) {
			return "", wire.ErrConflict
		}
	}
	q := c.pairRequestLocked(s, k, wire.Fingerprint("fence", s))
	delete(c.liveSteps, s.Key())
	out := c.fenceLocked(ctx, q, true)
	if !out.Success {
		return "", fmt.Errorf("block: %s", out.Message)
	}
	// Protection and pause are reusable checkpoints. Even when delivery is
	// down the meter must be closed after the kernel fence was read back.
	for _, m := range prep.Meters {
		v, ok := c.book.State(m.Stream)
		if !ok || !v.Running || v.Gap != nil || v.Ended {
			continue
		}
		r, e := c.meterReadLocked(ctx, m.ResourceID, c.wallNowMs())
		if e != nil {
			return "", e
		}
		if e = c.book.Seal(r, false, "", ""); e != nil {
			return "", e
		}
	}
	return wire.Fingerprint("kernel-blocked", []any{s, k, out.ResourceResults}), nil
}

func (c *Coordinator) ControlPair(x, prep wire.ResourceCommand) (wire.ResourceProof, error) {
	var answer wire.ResourceProof
	c.mu.Lock()
	defer c.mu.Unlock()
	ctx, stop := context.WithTimeout(context.Background(), 8*time.Second)
	defer stop()
	k := *prep.Bundle.Kernel
	s := x.Scope
	if !k.Matches(s) || s.Object != prep.Scope.Object || c.book == nil || c.book.Site != s.Object.Site {
		return answer, wire.ErrConflict
	}
	q := c.pairRequestLocked(s, k, x.Step.CommandID)
	op := x.Step.Action
	switch op {
	case "retire", "hold":
		proof, e := c.blockPairLocked(ctx, s, prep)
		if e != nil {
			return answer, e
		}
		if op == "hold" {
			if x.YieldPort {
				return answer, c.yieldPairLocked(ctx, s, k)
			}
			return answer, nil
		}
		released := map[string]bool{}
		for _, g := range x.Gaps {
			v, ok := c.book.State(g.Stream)
			if !ok || v.Gap == nil || v.Running || v.Ended || !g.Permanent || g.Reason == "" || !slices.Contains(prep.Meters, v.Meter) {
				return answer, wire.ErrConflict
			}
			evidence := *v.Gap
			evidence.Permanent = true
			if evidence.Reason == "" {
				evidence.Reason = g.Reason
			}
			if evidence != g || released[v.Meter.ResourceID] {
				return answer, wire.ErrConflict
			}
			if !v.Gap.Permanent {
				if _, e = c.book.Missing(g.Stream, g.Missing, g.Available, g.Reason, true); e != nil {
					return answer, e
				}
			}
			released[v.Meter.ResourceID] = true
		}
		for _, m := range prep.Meters {
			if released[m.ResourceID] {
				continue
			}
			v, ok := c.book.State(m.Stream)
			pi, found := c.state.Items[m.ResourceID]
			unopened := x.Origin != nil && found && pi.State == "prepared" && pi.Item.Paused && identityMatches(pi.Item, m)
			if !ok {
				if !unopened {
					return answer, wire.ErrReconcile
				}
				o := x.Origin
				t := meter.Terms{User: o.User, Grant: o.Grant, Price: o.Price, PolicyEpoch: s.PolicyEpoch, Restricted: m.GrantID != 0}
				if e = c.book.Register(m, t, m.Origin, o.At); e != nil {
					return answer, e
				}
				c.streams[m.ResourceID] = m.Stream
				v, _ = c.book.State(m.Stream)
			}
			if v.Meter != m || v.Gap != nil || v.Running {
				return answer, wire.ErrReconcile
			}
			if !v.Ended {
				now, _ := c.measured()
				// A cancelled preparation can register and seal in the same
				// step. Only that untouched origin permits a zero-length end,
				// including retry after a durable register but before the seal.
				if unopened && now > 0 && v.At == x.Origin.At && v.Order == 0 && v.Cursor.Seq == 0 &&
					v.Pending == 0 && len(v.Origins) == 0 && v.Physical == m.Origin && v.Raw == m.Origin {
					now = max(now, v.At)
				}
				if e = c.book.Seal(meter.Read{Stream: m.Stream, Physical: v.Physical, At: now}, true, x.Step.CommandID, proof); e != nil {
					return answer, e
				}
			}
		}
		// The normal retirement path retains the objects until every final
		// acknowledgement is durable. A retry can find an already removed pair.
		for _, m := range prep.Meters {
			if released[m.ResourceID] {
				continue
			}
			v, _ := c.book.State(m.Stream)
			if !v.Cursor.Final {
				return answer, wire.ErrReconcile
			}
		}
		if v := c.retireConfirmedLocked(ctx, q, released); !v.Success {
			return answer, fmt.Errorf("retire: %s", v.Message)
		}
		for _, m := range prep.Meters {
			if released[m.ResourceID] {
				at, _ := c.measured()
				answer.Released = append(answer.Released, wire.PhysicalRelease{Stream: m.Stream, BindingID: m.BindingID, ResourceID: m.ResourceID, Generation: m.Generation, StepID: x.Step.CommandID, At: at, Preserved: true, Revoked: true, Stopped: true, Drained: true, KernelClear: true, Exclusive: true})
			}
		}
		for _, ref := range k.Items {
			delete(c.dns.keys, ref.ResourceID)
			delete(c.streams, ref.ResourceID)
		}
		return answer, nil
	case "price", "inspect", "drain":
	default:
		return answer, wire.ErrInvalid
	}
	pair, e := c.pairLocked(s, k)
	if e != nil {
		return answer, e
	}
	if op == "inspect" && x.Step.StepID != wire.ReadReset || op == "drain" {
		q.DeleteConntrack = false
		if op == "drain" {
			if e = c.drainPairLocked(ctx, pair, x.Until); e != nil {
				return answer, e
			}
		}
		left, reason := c.cleanupFlows(ctx, q)
		if reason != "" {
			return answer, wire.ErrReconcile
		}
		for _, n := range left {
			answer.Active += n
		}
	}
	for _, m := range prep.Meters {
		r, err := c.meterReadLocked(ctx, m.ResourceID, c.wallNowMs())
		if err != nil {
			return answer, err
		}
		switch op {
		case "inspect":
			if x.Step.StepID == wire.ReadReset {
				if pt, err := c.book.ClearPoint(m, r); err == nil {
					answer.Positions = append(answer.Positions, pt)
				}
			}
		case "drain":
			d, err := c.book.Drain(r, x.Step.CommandID)
			if err != nil {
				return answer, err
			}
			answer.Drains = append(answer.Drains, d)
		case "price":
			for _, v := range x.Prices {
				if v.Stream != m.Stream || v.BindingID != m.BindingID {
					continue
				}
				pt, err := c.book.ChangePrice(r, v)
				if err != nil {
					return answer, err
				}
				answer.Prices = append(answer.Prices, pt)
			}
		}
	}
	if op == "price" && (len(x.Prices) != len(answer.Prices) || slices.ContainsFunc(x.Prices, func(v wire.PriceChange) bool { return !v.Valid() })) {
		return answer, wire.ErrInvalid
	}
	return answer, nil
}

func (c *Coordinator) drainPairLocked(ctx context.Context, pair [2]PersistedItem, until int64) error {
	now, bounds := c.measured()
	if until <= now+bounds {
		return wire.ErrRestricted
	}
	limit := c.monoNow().Add(time.Duration(until-now-bounds) * time.Millisecond)
	staged := cloneLocalState(c.state)
	for _, pi := range pair {
		if pi.Item.Paused || pi.State != "active" && pi.State != "draining" {
			return wire.ErrRestricted
		}
		id := pi.Item.ResourceID
		pi.Item.Draining = true
		pi.State = "draining"
		if c.monoDeadlines[id].After(limit) {
			c.monoDeadlines[id] = limit
		}
		pi.LeaseUntil = min(pi.LeaseUntil, until)
		staged.Items[id] = pi
	}
	return c.writeInactivePair(ctx, staged, pair, true)
}
func (c *Coordinator) writeInactivePair(ctx context.Context, staged LocalState, pair [2]PersistedItem, lease bool) error {
	staged.SnapshotGen++
	if c.journal != nil {
		if err := c.journal.SaveWithBackup(staged); err != nil {
			return err
		}
	}
	c.state = staged
	if _, e := c.applyStateLocked(ctx, staged, c.wallNowMs(), "", nil); e != nil {
		return e
	}
	snap, e := c.backend.Inspect(ctx, staged.InstanceID)
	if e != nil {
		return e
	}
	for _, pi := range pair {
		if _, why := snap.verify(staged.Items[pi.Item.ResourceID], lease); why != "" {
			return wire.ErrReconcile
		}
	}
	return nil
}

// A normal pause keeps the managed-port drop for new packets. During an
// engine handoff only, remove that lookup after fencing both tokens and
// verifying conntrack cleanup. Keep counters, token fences and the journal
// intact until retirement. A rollback still requires a fresh activation.
func (c *Coordinator) yieldPairLocked(ctx context.Context, s wire.Scope, k wire.KernelPair) error {
	pair, e := c.pairLocked(s, k)
	if e != nil {
		return e
	}
	staged := cloneLocalState(c.state)
	for _, pi := range pair {
		if pi.State != "paused" || !pi.Item.Paused || pi.Item.Draining || !slices.Contains(staged.FencedTokens, pi.Token) {
			return wire.ErrRestricted
		}
		pi.Yielded = true
		staged.Items[pi.Item.ResourceID] = pi
	}
	return c.writeInactivePair(ctx, staged, pair, false)
}
