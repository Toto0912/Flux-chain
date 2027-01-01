package nftforward

import (
	"context"
	"errors"
	"time"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/go-gost/x/meter"
)

// AttachLedger switches a live v2 coordinator to the node's single book.
// Legacy positions remain readable but never create packets in this book.
func (c *Coordinator) AttachLedger(b *meter.Book) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.unified = true
	if b == nil || b.Site.InstanceID != c.state.InstanceID || b.Site.NodeID != c.nodeID && c.nodeID > 0 {
		return meter.ErrUnknown
	}
	if c.book != nil && c.book != b {
		return wire.ErrReconcile
	}
	c.book = b
	c.savedGuardsLocked()
	c.streams = make(map[string]wire.StreamKey)
	for _, s := range b.All() {
		m := s.Meter
		if m.Engine != "nftables" || s.Cursor.Final || s.Gap != nil && s.Gap.Permanent && c.state.Items[m.ResourceID].Token == 0 {
			continue
		}
		if _, exists := c.streams[m.ResourceID]; exists {
			return wire.ErrReconcile
		}
		c.streams[m.ResourceID] = m.Stream
	}
	return nil
}
func (c *Coordinator) MeasureWith(fn func() (int64, int64)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.measure = fn
	c.nextSample = c.monoNow().Add(usageSampleInterval)
}
func (c *Coordinator) measured() (int64, int64) {
	if c.measure != nil {
		return c.measure()
	}
	return c.wallNowMs(), 0
}
func (c *Coordinator) RequireLedger() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.unified = true
}
func identityMatches(i PlanItem, m wire.Meter) bool {
	return m.Engine == "nftables" && m.ResourceID == i.ResourceID && m.Owner.OwnerID == i.OwnerID && m.Owner.OwnerKind == i.OwnerKind && m.ServiceName == i.ServiceName && m.BindingID == i.BindingID && m.Generation == i.Generation && m.Stream.MeterEpoch == i.MeterEpoch && (i.Role == "forward" || i.Role == "entry")
}

// ArmMeter must run before the entry can receive a new lease. Physical
// origin is the verified kernel reading, which may be non-zero at takeover.
func (c *Coordinator) ArmMeter(m wire.Meter, t meter.Terms, physical wire.Position, at int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.book == nil || m.Engine != "nftables" || m.Stream.Site != c.book.Site {
		return meter.ErrUnknown
	}
	if pi, ok := c.state.Items[m.ResourceID]; ok && !identityMatches(pi.Item, m) {
		return wire.ErrReconcile
	}
	if key, ok := c.streams[m.ResourceID]; ok && key != m.Stream {
		return wire.ErrReconcile
	}
	if err := c.book.Register(m, t, physical, at); err != nil {
		return err
	}
	c.streams[m.ResourceID] = m.Stream
	if s, ok := c.book.State(m.Stream); ok && s.Running {
		return nil
	}
	return c.book.Begin(m.Stream, physical, at)
}
func (c *Coordinator) meterReadLocked(ctx context.Context, id string, now int64) (meter.Read, error) {
	pi, ok := c.state.Items[id]
	if !ok || c.book == nil || c.backend == nil {
		return meter.Read{}, meter.ErrUnknown
	}
	k := c.streams[id]
	v, ok := c.book.State(k)
	if !ok || !identityMatches(pi.Item, v.Meter) {
		return meter.Read{}, meter.ErrUnknown
	}
	rows, e := c.backend.ReadCounters(ctx, c.state.InstanceID, []uint16{pi.Token})
	if e != nil {
		return meter.Read{}, e
	}
	n, ok := rows[pi.Token]
	if !ok || !n.Present {
		return meter.Read{}, meter.ErrUnknown
	}
	var errMS int64
	if c.measure != nil {
		now, errMS = c.measured()
	}
	return meter.Read{Stream: k, At: now, DueAt: now, UncertaintyMS: errMS, Physical: wire.Position{D: n.OrigBytes, U: n.ReplyBytes}}, nil
}
func (c *Coordinator) MeterRead(ctx context.Context, id string) (meter.Read, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.meterReadLocked(ctx, id, c.wallNowMs())
}

// counterReadError marks a failed batch read, never an absent counter,
// invalid measurement, or a failure to commit a sample.
type counterReadError struct{ error }

func (e *counterReadError) Unwrap() error { return e.error }

func (c *Coordinator) sampleBookLocked(ctx context.Context, due, at int64, estimate bool) error {
	if c.book == nil {
		return meter.ErrUnknown
	}
	var bounds int64
	if c.measure != nil {
		wait := max(int64(0), at-due)
		at, bounds = c.measured()
		if at <= 0 {
			return wire.ErrReconcile
		}
		due = at - wait
	}
	var tokens []uint16
	var reads []meter.Read
	var unverified []error
	bad := map[string]bool{}
	result := func() error {
		if err := errors.Join(unverified...); err != nil {
			return &meter.Unverified{Resources: bad, Cause: err}
		}
		return nil
	}
	type counter struct {
		id    string
		token uint16
		key   wire.StreamKey
	}
	var active []counter
	for id, pi := range c.state.Items {
		if !pi.metered() || pi.Item.Role != "entry" && pi.Item.Role != "forward" {
			continue
		}
		key, ok := c.streams[id]
		state, found := c.book.State(key)
		if !ok && pi.State == "prepared" && pi.Item.Paused {
			continue
		}
		if !ok || !found || !identityMatches(pi.Item, state.Meter) {
			bad[id] = true
			unverified = append(unverified, meter.ErrUnknown)
			continue
		}
		if !state.Running {
			continue
		}
		active = append(active, counter{id, pi.Token, key})
		tokens = append(tokens, pi.Token)
	}
	if len(tokens) == 0 {
		return result()
	}
	rows, e := c.backend.ReadCounters(ctx, c.state.InstanceID, tokens)
	if e != nil {
		for _, v := range active {
			bad[v.id] = true
		}
		if len(unverified) == 0 {
			e = &counterReadError{e}
		}
		unverified = append(unverified, e)
		return result()
	}
	for _, item := range active {
		n, ok := rows[item.token]
		if !ok || !n.Present {
			bad[item.id] = true
			_, e = c.book.Missing(item.key, "缺少原始内核计数器", "末次检查点与原始确认位置", "", false)
			unverified = append(unverified, meter.ErrUnknown, e)
			continue
		}
		r := meter.Read{Stream: item.key, At: at, DueAt: due, UncertaintyMS: bounds, Physical: wire.Position{D: n.OrigBytes, U: n.ReplyBytes}}
		if estimate {
			if e = c.book.Estimate(r); e != nil {
				bad[item.id] = true
				unverified = append(unverified, e)
			}
		} else {
			reads = append(reads, r)
		}
	}
	if len(reads) > 0 {
		for k, e := range c.book.Sample(reads...) {
			if v, ok := c.book.State(k); ok {
				bad[v.Meter.ResourceID] = true
			}
			if errors.Is(e, meter.ErrUnknown) {
				_, _ = c.book.Missing(k, "内核计数不连续", "上次双向读数", "", false)
			}
			unverified = append(unverified, e)
		}
	}
	return result()
}
func (c *Coordinator) SampleForProtection(ctx context.Context, at int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.backend == nil || len(c.state.Items) == 0 {
		return nil
	}
	return c.sampleBookLocked(ctx, at, at, true)
}
func (c *Coordinator) bookViewLocked(v ownerMeterView, at int64) ownerMeterView {
	for id, x := range c.state.Items {
		if !x.metered() || x.Item.Role != "entry" && x.Item.Role != "forward" {
			continue
		}
		blocked := true
		if c.book != nil {
			if s, ok := c.book.State(c.streams[id]); ok && identityMatches(x.Item, s.Meter) {
				blocked = s.Gap != nil || c.book.Health(s.Meter.Stream) != nil
				v.resCount[id] = s.Pending
				if s.Due > 0 {
					v.resOldestAgeMs[id] = max(0, at-s.Due)
				}
			}
		}
		if blocked {
			v.resBlocked[id] = true
			v.ownerBlocked[ownerKeyOf(OwnerRef{Kind: x.Item.OwnerKind, ID: x.Item.OwnerID})] = true
		}
	}
	return v
}
func (c *Coordinator) checkpointBookLocked(ctx context.Context) error {
	if c.book == nil {
		return nil
	}
	var failures []error
	for id, key := range c.streams {
		v, ok := c.book.State(key)
		if !ok || !v.Running {
			continue
		}
		r, e := c.meterReadLocked(ctx, id, c.wallNowMs())
		if e == nil {
			e = c.book.Seal(r, false, "", "")
		}
		if e != nil {
			failures = append(failures, e)
		}
	}
	return errors.Join(failures...)
}
func (c *Coordinator) finalBookLocked(ctx context.Context, pi PersistedItem, step string) bool {
	if c.book == nil {
		return false
	}
	m, ok := c.streams[pi.Item.ResourceID]
	if !ok {
		return pi.State == "prepared"
	}
	v, ok := c.book.State(m)
	if !ok || v.Gap != nil || !identityMatches(pi.Item, v.Meter) {
		return false
	}
	if v.Cursor.Final {
		return true
	}
	if v.Ended {
		return false
	}
	r := meter.Read{Stream: m, Physical: v.Physical, At: c.wallNowMs()}
	if v.Running {
		var e error
		r, e = c.meterReadLocked(ctx, pi.Item.ResourceID, r.At)
		if e != nil {
			return false
		}
	}
	if step == "" {
		step = wire.Fingerprint("retire", m)
	}
	_ = c.book.Seal(r, true, step, wire.Fingerprint("fenced", []any{pi.Token, pi.Item.Generation, m, r.Physical}))
	return false
}
func (c *Coordinator) sampleClock(ctx context.Context) {
	ticker := time.NewTicker(usageSampleInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case due := <-ticker.C:
			c.collect(ctx, due.UnixMilli())
		case <-c.usageWake:
			c.collect(ctx, c.wallNowMs())
		}
	}
}
func (c *Coordinator) collect(ctx context.Context, due int64) {
	c.mu.Lock()
	if !c.unified {
		c.mu.Unlock()
		c.SampleAndFlushUsage(ctx)
		return
	}
	defer c.mu.Unlock()
	if c.measure != nil {
		return
	} // the guard owns the regular and protection schedule
	if c.backend != nil && !c.journalCorrupt && c.book != nil {
		if e := c.sampleBookLocked(ctx, due, c.wallNowMs(), false); e != nil {
			c.sampleError = e
		} else {
			c.sampleError = nil
		}
	}
}

// MeterTick is called by the local guard. Persistent collection replaces
// (and supplies) the live estimate when both fall on the same tick.
func (c *Coordinator) MeterTick(ctx context.Context, protected bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.backend == nil || c.book == nil || c.measure == nil || c.journalCorrupt {
		return nil
	}
	mono := c.monoNow()
	at, _ := c.measured()
	if at == 0 {
		return nil
	}
	scheduled := !mono.Before(c.nextSample)
	var readErr *counterReadError
	retry := errors.As(c.sampleError, &readErr)
	// Retry a failed read on the short guard interval. A successful live
	// estimate cannot clear an outstanding checkpoint or evidence error.
	estimate := protected && c.sampleError == nil
	if !scheduled && (mono.Before(c.nextEstimate) || !retry && !estimate) {
		return c.sampleError
	}
	due := at
	if scheduled {
		due -= mono.Sub(c.nextSample).Milliseconds()
		c.nextSample = c.nextSample.Add((1 + mono.Sub(c.nextSample)/usageSampleInterval) * usageSampleInterval)
	}
	c.nextEstimate = mono.Add(900 * time.Millisecond)
	if len(c.state.Items) > 0 {
		c.sampleError = c.sampleBookLocked(ctx, due, at, !scheduled && !retry)
	} else {
		c.sampleError = nil
	}
	return c.sampleError
}
