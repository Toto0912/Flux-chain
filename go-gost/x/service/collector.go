package service

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/go-gost/core/observer/stats"
	"github.com/go-gost/core/service"
	"github.com/go-gost/x/config"
	"github.com/go-gost/x/meter"
)

// A listener owns its original counter reference through the last accepted
// connection. A name is used only for admission to an explicitly armed point.
type point struct {
	key                       wire.StreamKey
	detached                  wire.Position
	detachedAt, detachedError int64
	sources                   map[*TrafficTail]bool
}
type Collector struct {
	Seal         func() error
	CloseControl func() error
	Book         *meter.Book
	mu           sync.Mutex
	armed        map[string]*point
	points       map[wire.StreamKey]*point
	Measure      func() (int64, int64)
	Failure      func(wire.StreamKey, error)
}

var currentCollector atomic.Pointer[Collector]

func NewCollector(book *meter.Book) *Collector {
	return &Collector{Book: book, Measure: func() (int64, int64) { return time.Now().UnixMilli(), 0 }, armed: map[string]*point{}, points: map[wire.StreamKey]*point{}}
}
func SetCollector(c *Collector)    { currentCollector.Store(c) }
func CurrentCollector() *Collector { return currentCollector.Load() }

func (c *Collector) Arm(m wire.Meter, t meter.Terms, at int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if m.Engine != "gost" || strings.HasSuffix(m.ServiceName, "_tls") || !(config.IsManagedForward(m.ServiceName) || config.IsChainIngress(m.ServiceName)) {
		return wire.ErrInvalid
	}
	if known := c.armed[m.ServiceName]; known != nil && known.key != m.Stream {
		return wire.ErrReconcile
	}
	if v, ok := c.Book.State(m.Stream); ok {
		if v.Meter != m || v.Gap != nil || v.Ended {
			return meter.ErrUnknown
		}
		r, err := c.readLocked(m.Stream, at)
		if err != nil {
			return err
		}
		if err = c.Book.Renew(r, t); err != nil {
			return err
		}
	} else {
		if at == 0 {
			at, _ = c.Measure()
		}
		if e := c.Book.Register(m, t, wire.Position{}, at); e != nil {
			return e
		}
	}
	if c.points[m.Stream] == nil {
		c.points[m.Stream] = &point{key: m.Stream, sources: map[*TrafficTail]bool{}}
	}
	c.armed[m.ServiceName] = c.points[m.Stream]
	return nil
}

// BindTraffic runs after counter construction and before registry publication.
func BindTraffic(s service.Service) error {
	c := CurrentCollector()
	if c == nil {
		return nil
	}
	a, ok := s.(*defaultService)
	if !ok || strings.HasSuffix(a.name, "_tls") || !config.IsManagedForward(a.name) && !config.IsChainIngress(a.name) {
		return nil
	}
	if a.tail == nil {
		return meter.ErrUnknown
	}
	return c.Attach(a.tail)
}
func (c *Collector) Attach(t *TrafficTail) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if t == nil || t.counters == nil {
		return meter.ErrUnknown
	}
	p := c.armed[t.name]
	if p == nil || t.collector != nil && t.collector != c {
		return meter.ErrUnknown
	}
	if p.sources[t] {
		return nil
	}
	s, ok := c.Book.State(p.key)
	if !ok || s.Ended || s.Gap != nil || s.Drain != nil {
		return meter.ErrUnknown
	}
	if !s.Running {
		at, u := c.Measure()
		if e := c.Book.BeginReading(meter.Read{Stream: p.key, Physical: p.detached, At: at, UncertaintyMS: u}); e != nil {
			return e
		}
	} else if len(p.sources) == 0 {
		// A previous process's open interval requires an explicit recovery proof.
		return meter.ErrUnknown
	}
	if len(p.sources) == 0 {
		p.detachedAt, p.detachedError = 0, 0
	}
	t.collector, t.point = c, p
	p.sources[t] = true
	return nil
}
func (t *TrafficTail) position() wire.Position {
	return wire.Position{D: t.counters.Get(stats.KindInputBytes), U: t.counters.Get(stats.KindOutputBytes)}
}

type closeReading struct {
	pos             wire.Position
	at, uncertainty int64
}

// A large set of listeners can finish in the same second. Each terminal
// observation has its own time, independent of the order of disk writes.
func (t *TrafficTail) captureClose() {
	if t.collector != nil {
		t.counters.Socket.Seal()
		pos := t.position()
		at, u := t.collector.Measure()
		t.closed.CompareAndSwap(nil, &closeReading{pos: pos, at: at, uncertainty: u})
	}
}

func (p *point) read(at, u int64) (meter.Read, error) {
	pos := p.detached
	closed := len(p.sources) > 0
	last, lastError := p.detachedAt, p.detachedError
	for t := range p.sources {
		var value wire.Position
		if cut := t.closed.Load(); cut != nil {
			value = cut.pos
			last = max(last, cut.at)
			lastError = max(lastError, cut.uncertainty)
		} else {
			value = t.position()
			closed = false
		}
		var e error
		pos, e = pos.Plus(value)
		if e != nil {
			return meter.Read{}, e
		}
	}
	// Sampling may run between completion and detach. Never describe
	// the already-frozen last interval as spanning the time in the queue.
	if closed {
		at, u = last, lastError
	}
	return meter.Read{Stream: p.key, Physical: pos, At: at, DueAt: at, UncertaintyMS: u}, nil
}
func (c *Collector) detach(t *TrafficTail) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	p := t.point
	if p == nil || !p.sources[t] {
		return nil
	}
	cut := t.closed.Load()
	if cut == nil {
		return meter.ErrUnknown
	}
	at := max(p.detachedAt, cut.at)
	u := max(p.detachedError, cut.uncertainty)
	total, e := p.detached.Plus(cut.pos)
	if e != nil {
		return e
	}
	if len(p.sources) == 1 {
		if e = c.Book.Seal(meter.Read{Stream: p.key, Physical: total, At: at, DueAt: at, UncertaintyMS: u}, false, "", ""); e != nil {
			return e
		}
	}
	p.detached, p.detachedAt, p.detachedError = total, at, u
	delete(p.sources, t)
	return nil
}

// Disarm prevents another listener from attaching while existing connections
// finish. Their counter objects remain reachable via points until sealed.
func (c *Collector) Disarm(m wire.Meter) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if p := c.armed[m.ServiceName]; p != nil && p.key == m.Stream {
		delete(c.armed, m.ServiceName)
	}
}
func (c *Collector) Retire(m wire.Meter, step, proof string, at int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.points[m.Stream]
	if p != nil && len(p.sources) != 0 {
		return ErrTailUnconfirmed
	}
	s, ok := c.Book.State(m.Stream)
	if !ok || s.Meter != m || s.Running {
		return meter.ErrUnknown
	}
	if at == 0 {
		at, _ = c.Measure()
		at = max(at, s.At)
	}
	if e := c.Book.Seal(meter.Read{Stream: m.Stream, At: at, Physical: s.Physical}, true, step, proof); e != nil {
		return e
	}
	if a := c.armed[m.ServiceName]; a != nil && a.key == m.Stream {
		delete(c.armed, m.ServiceName)
	}
	delete(c.points, m.Stream)
	return nil
}
func (c *Collector) Read(k wire.StreamKey, at int64) (meter.Read, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if p := c.points[k]; p != nil {
		return p.read(at, 0)
	}
	return meter.Read{}, meter.ErrUnknown
}

// Estimate uses the same counter lock as a sampling or pricing cut.
// Read the time inside it so a concurrent cut cannot make the read stale.
func (c *Collector) Estimate() map[wire.StreamKey]error { return c.Tick(0, 0, true) }
func (c *Collector) Tick(at, due int64, estimate bool) map[wire.StreamKey]error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var u int64
	if at == 0 {
		at, u = c.Measure()
		due = at
	}
	return c.collect(at, u, due, estimate)
}

// Preserve the original due time across contention with a close or reprice.
func (c *Collector) sample(due time.Time) map[wire.StreamKey]error {
	c.mu.Lock()
	defer c.mu.Unlock()
	at, u := c.Measure()
	return c.collect(at, u, at-time.Since(due).Milliseconds(), false)
}

func (c *Collector) collect(at, u, due int64, estimate bool) map[wire.StreamKey]error {
	var reads []meter.Read
	failed := map[wire.StreamKey]error{}
	for k, p := range c.points {
		if len(p.sources) == 0 {
			continue
		}
		r, e := p.read(at, u)
		if e == nil {
			r.DueAt = due
			if estimate {
				e = c.Book.Estimate(r)
			} else {
				reads = append(reads, r)
			}
		}
		if e != nil {
			failed[k] = e
		}
	}
	if len(reads) > 0 {
		for k, e := range c.Book.Sample(reads...) {
			failed[k] = e
		}
	}
	return failed
}
func (c *Collector) Run(ctx context.Context) {
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case due := <-tick.C:
			for k, e := range c.sample(due) {
				if c.Failure != nil {
					c.Failure(k, e)
				}
			}
		}
	}
}
func (c *Collector) Flush(ctx context.Context) error {
	c.mu.Lock()
	var list []*TrafficTail
	for _, p := range c.points {
		for t := range p.sources {
			list = append(list, t)
		}
	}
	c.mu.Unlock()
	var failures []error
	for _, t := range list {
		if e := t.Flush(ctx); e != nil {
			failures = append(failures, e)
		}
	}
	return errors.Join(failures...)
}

// Read and record cut points under the sampling lock. No RPC is made with
// this lock held. A stopped stream retains its last physical position.
func (c *Collector) readLocked(k wire.StreamKey, at int64) (meter.Read, error) {
	v, ok := c.Book.State(k)
	if !ok || v.Gap != nil || v.Ended {
		return meter.Read{}, meter.ErrUnknown
	}
	var u int64
	if at == 0 {
		at, u = c.Measure()
	}
	if at < v.At {
		u += v.At - at
		at = v.At
	}
	if !v.Running {
		return meter.Read{Stream: k, At: at, DueAt: at, Physical: v.Physical, UncertaintyMS: u}, nil
	}
	p := c.points[k]
	if p == nil || len(p.sources) == 0 {
		return meter.Read{}, meter.ErrUnknown
	}
	return p.read(at, u)
}
func (c *Collector) Reprice(ch wire.PriceChange) (wire.PricePoint, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, e := c.readLocked(ch.Stream, 0)
	if e != nil {
		return wire.PricePoint{}, e
	}
	return c.Book.ChangePrice(r, ch)
}
func (c *Collector) Drain(k wire.StreamKey, step string) (wire.DrainPoint, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, e := c.readLocked(k, 0)
	if e != nil {
		return wire.DrainPoint{}, e
	}
	return c.Book.Drain(r, step)
}

// ClearPoints takes the live readings at the explicit clear operation.
// Unavailable streams remain on the time-based reconciliation path.
func (c *Collector) ClearPoints(meters []wire.Meter) []wire.ClearPoint {
	c.mu.Lock()
	defer c.mu.Unlock()
	var points []wire.ClearPoint
	for _, m := range meters {
		r, e := c.readLocked(m.Stream, 0)
		if e != nil {
			continue
		}
		if v, e := c.Book.ClearPoint(m, r); e == nil {
			points = append(points, v)
		}
	}
	return points
}
