package nftforward

import (
	"context"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/go-gost/x/meter"
	"time"
)

func (c *Coordinator) InitialDigest() string { return c.initialDigest }

// Only the contents actually written to disk can be referenced from a
// signed, one-use shutdown marker. All coordinator workers are stopped.
func (c *Coordinator) ClosedDigest() (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.started || c.journalCorrupt || c.checkpointDirty || c.journal == nil {
		return "", wire.ErrReconcile
	}
	st, e := c.journal.Load()
	if e != nil {
		return "", e
	}
	if st.InstanceID != c.state.InstanceID || len(st.PendingIntents) > 0 || len(st.PendingDNS) > 0 {
		return "", wire.ErrReconcile
	}
	for _, pi := range st.Items {
		if !pi.Item.Paused && (pi.State == "active" || pi.State == "draining") {
			return "", wire.ErrReconcile
		}
	}
	return computeStateChecksum(st), nil
}

// Start must remember an absent original object before the coordinator
// recreates its (fenced) tables. Otherwise, a second crash could make the
// zero of a fresh counter indistinguishable from a valid zero reading.
func (c *Coordinator) captureSourcesLocked(s InspectSnapshot) bool {
	changed := false
	for id, p := range c.state.Items {
		if p.CounterIssue != "" || p.Finalized || p.Archived || p.State == "prepared" || !p.metered() || p.Item.Role != "entry" && p.Item.Role != "forward" {
			continue
		}
		owned := p.Item.Family == 4 && s.IPv4TableOwned || p.Item.Family == 6 && s.IPv6TableOwned
		switch {
		case !s.StructuredReadback || s.ForeignConflict:
			p.CounterIssue = "unverified"
		case !owned && !s.TokensPresent[p.Token]:
			p.CounterIssue = "table"
		case !s.TokensPresent[p.Token] || !s.Counters[p.Token].Present || s.AcctMapped[p.Token] != 3:
			p.CounterIssue = "counter"
		default:
			continue
		}
		c.state.Items[id] = p
		changed = true
	}
	return changed
}

// RecoverAccounting runs after the running marker is durable and before
// any admission. A surviving counter is sampled behind the startup fence.
// A whole-table reset is admissible only after a verified clean shutdown.
func (c *Coordinator) RecoverAccounting(clean bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.book == nil {
		return meter.ErrUnknown
	}
	if len(c.streams) == 0 {
		return nil
	}
	if c.backend == nil || c.journalCorrupt {
		return wire.ErrReconcile
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	snap, e := c.backend.Inspect(ctx, c.state.InstanceID)
	if e != nil {
		return e
	}
	at, uncertainty := c.measured()
	changed := false
	for id, k := range c.streams {
		v, ok := c.book.State(k)
		if !ok {
			return meter.ErrUnknown
		}
		if v.Gap != nil || v.Ended {
			continue
		}
		p, found := c.state.Items[id]
		counter := snap.Counters[p.Token]
		current := wire.Position{U: counter.ReplyBytes, D: counter.OrigBytes}
		read := meter.Read{Stream: k, At: max(at, v.At), DueAt: max(at, v.At), UncertaintyMS: uncertainty, Physical: current}
		var problem string
		switch {
		case !found || !identityMatches(p.Item, v.Meter):
			problem = "启动时未找到原计量绑定"
		case !p.Item.Paused || !snap.FencedTokens[p.Token] || snap.LeasedTokens[p.Token]:
			return wire.ErrReconcile
		case !counter.Present || snap.AcctMapped[p.Token] != 3:
			problem = "启动时原始计数器或计量映射缺失"
		case p.CounterIssue == "table" && clean && !v.Running && current == (wire.Position{}):
			if e = c.book.RebaseClosed(read); e != nil {
				return e
			}
			p.CounterIssue = ""
			c.state.Items[id] = p
			changed = true
		case p.CounterIssue != "":
			problem = "重建前原表或计数器不完整，缺少末段读数"
		case current.D < v.Physical.D || current.U < v.Physical.U || !v.Running && current != v.Physical:
			problem = "内核计数与最后一次持久读数不连续"
		case v.Running:
			if e = c.book.Seal(read, false, "", ""); e != nil {
				return e
			}
		}
		if problem != "" {
			if _, e = c.book.Missing(k, problem, "原计量身份、末次可信位置和未确认账单", "", false); e != nil {
				return e
			}
		}
	}
	if changed {
		c.state.SnapshotGen++
		return c.journal.SaveWithBackup(c.state)
	}
	return nil
}
