package meter

import (
	"encoding/json"
	"errors"
	"sync"

	"github.com/Toto0912/Flux-chain/shared/decision"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// The terms of a segment are frozen before it is queued. A renewal or an
// engine handoff never edits a previously sampled interval.
type Terms struct {
	Price       wire.Price
	PolicyEpoch int64
	User, Grant wire.Period
	Restricted  bool
}

func (t Terms) matches(m wire.Meter) bool {
	return t.Price.Valid() && t.PolicyEpoch > 0 && t.User.Valid() && t.User.SubjectID == m.UserID && (m.GrantID == 0 && t.Grant.SubjectID == 0 || m.GrantID > 0 && t.Grant.Valid() && t.Grant.SubjectID == m.GrantID) && (!m.StatsOnly || !t.Restricted)
}
func FromWallet(m wire.Meter, p wire.Price, policy int64, w wire.Wallet) (Terms, error) {
	var t Terms
	if !m.Valid() || !w.Valid() {
		return t, wire.ErrInvalid
	}
	t = Terms{Price: p, PolicyEpoch: policy, User: w.UserBalance.Period, Restricted: *w.UserBalance.Limited && !m.StatsOnly}
	if m.GrantID > 0 {
		g, ok := w.Grant(m.GrantID)
		if !ok {
			return Terms{}, wire.ErrReconcile
		}
		t.Grant = g.Period
		t.Restricted = t.Restricted || *g.Limited
	}
	if !t.matches(m) {
		return Terms{}, wire.ErrInvalid
	}
	return t, nil
}

type part struct {
	Sample wire.MeterSample
	Terms  int
	Due    int64
	Amount wire.Position
}

// PhysicalOrigin preserves the last counter and its replacement. Raw is
// the unchanged logical cursor at which the kernel namespace was recreated.
type PhysicalOrigin struct {
	Before, After, Raw wire.Position
	At                 int64
}
type stream struct {
	// Volatile. After reopen, retain every point until a fresh wallet agrees.
	coveredOrigins int
	Origins        []PhysicalOrigin `json:",omitempty"`
	Meter          wire.Meter
	Terms
	Rates                []Terms
	Order, At            int64
	AtError              int64 `json:",omitempty"`
	Raw, Physical, Carry wire.Position
	Cursor               wire.Cursor
	Running              bool
	Pending              []part
	Last                 *wire.SettlementACK
	Buckets              []bucket
	Out                  *wire.Settlement
	Confirmed            []decision.Debt
	Prices               []wire.PricePoint
	Draining             *wire.DrainPoint
	Stop                 *wire.StopEvidence
	Gap                  *wire.MeterGap
}
type checkpoint struct {
	Site    wire.Site
	Streams map[string]*stream
}
type Book struct {
	mu        sync.Mutex
	finalWait map[string]chan struct{}
	checkpoint
	journal   *journal
	estimates map[string]wire.Position
	failed    map[string]error
}
type change struct {
	Replacement *PhysicalOrigin `json:",omitempty"`
	Key         string
	NewOrigin   *wire.Position      `json:",omitempty"`
	Start       *stream             `json:",omitempty"`
	Reading     *reading            `json:",omitempty"`
	Tariff      *wire.PricePoint    `json:",omitempty"`
	Policy      *Terms              `json:",omitempty"`
	Drain       *wire.DrainPoint    `json:",omitempty"`
	Stop        *wire.StopEvidence  `json:",omitempty"`
	Send        *wire.Settlement    `json:",omitempty"`
	Ack         *wire.SettlementACK `json:",omitempty"`
	Covered     int64               `json:",omitempty"`
	Gap         *wire.MeterGap      `json:",omitempty"`
	Restore     *wire.Continuity    `json:",omitempty"`
}
type reading struct {
	At, Due, Error       int64
	Physical             wire.Position
	Pause, Resume, Remap bool
}

func (v *stream) logical(raw wire.Position) (wire.Position, error) {
	d, e := raw.Delta(v.Physical)
	if e != nil {
		return d, ErrUnknown
	}
	d, e = d.Plus(v.Carry)
	if e != nil {
		return d, e
	}
	return v.Raw.Plus(d)
}
func (v *stream) measure(r reading) error {
	if r.At < v.At || r.Error < 0 || r.Error > v.At || v.Stop != nil || v.Gap != nil {
		return ErrUnknown
	}
	if r.Resume {
		if v.Running {
			return ErrUnknown
		}
		if v.Meter.Engine == "nftables" && v.Physical != r.Physical {
			v.Origins = append(v.Origins, PhysicalOrigin{Before: v.Physical, After: r.Physical, Raw: v.Raw, At: r.At})
		}
		v.Physical, v.At, v.AtError, v.Running = r.Physical, r.At, r.Error, true
		return nil
	}
	if !v.Running {
		return ErrUnknown
	}
	end, e := v.logical(r.Physical)
	if e != nil {
		return e
	}
	amount, e := v.Price.Cost(v.Meter.Engine, v.Raw, end)
	if e != nil {
		return e
	}
	if r.Remap {
		v.Carry, e = end.Delta(v.Raw)
		return e
	}
	if v.Raw != end {
		if r.Due <= 0 {
			return wire.ErrInvalid
		}
		v.Order++
		sample := wire.MeterSample{Order: v.Order, StartAt: v.At, EndAt: r.At, UncertaintyMS: max(r.Error, v.AtError), Raw: end}
		if v.Meter.Engine == "gost" {
			sample.Raw, _ = end.Delta(v.Raw)
		}
		p := part{sample, len(v.Rates) - 1, r.Due, amount}
		v.Pending = append(v.Pending, p)
		v.track(p)
	}
	v.Raw, v.Physical, v.Carry, v.At, v.AtError = end, r.Physical, wire.Position{}, r.At, r.Error
	if r.Pause {
		v.Running = false
	}
	return nil
}
func (v *stream) rate(t Terms) {
	if v.Terms == t {
		return
	}
	v.Terms = t
	v.Rates = append(v.Rates, t)
}
func (v *stream) apply(c change) error {
	if c.Reading != nil {
		if e := v.measure(*c.Reading); e != nil {
			return e
		}
	}
	if c.Replacement != nil {
		point := *c.Replacement
		if v.Running || v.Gap != nil || v.Stop != nil || v.Meter.Engine != "nftables" || point.Before != v.Physical || point.Raw != v.Raw || point.At < v.At {
			return ErrUnknown
		}
		v.Origins = append(v.Origins, point)
		// This closed checkpoint is not a billing sample. BeginReading
		// supplies a new start time and uncertainty before measuring again.
		v.Physical, v.At, v.AtError = point.After, point.At, 0
	}
	if c.NewOrigin != nil {
		v.Physical = *c.NewOrigin
	}
	if c.Policy != nil {
		v.rate(*c.Policy)
	}
	if c.Tariff != nil {
		if v.Draining != nil {
			return ErrDraining
		}
		p := *c.Tariff
		if p.Base != v.Raw || p.Change.Previous != v.Price.PricingRev {
			return ErrUnknown
		}
		v.Prices = append(v.Prices, p)
		t := v.Terms
		t.Price = p.Change.Price(p.Base)
		v.rate(t)
	}
	if c.Drain != nil {
		v.Draining = c.Drain
	}
	if c.Stop != nil {
		if v.Running || v.Gap != nil || c.Stop.Final != v.Raw {
			return ErrUnknown
		}
		v.Stop = c.Stop
	}
	if c.Send != nil {
		p := c.Send
		if v.Out != nil || p.Validate() != nil || p.Seq != v.Cursor.Seq+1 || p.RawStart != v.Cursor.Raw || p.Meter != v.Meter {
			return ErrUnknown
		}
		amount, e := p.Cost()
		if e != nil {
			return e
		}
		if e = v.freeze(len(p.Samples), amount.Total()); e != nil {
			return e
		}
		v.Out = p
	}
	if c.Ack != nil {
		if e := v.confirm(*c.Ack); e != nil {
			return e
		}
	}
	if c.Covered > 0 {
		n := 0
		for n < len(v.Confirmed) && v.Confirmed[n].Seq <= c.Covered {
			n++
		}
		v.Confirmed = v.Confirmed[n:]
	}
	if c.Gap != nil {
		v.Gap = c.Gap
		v.coveredOrigins = 0
		v.Running = false
	}
	if c.Restore != nil {
		if v.Gap == nil || !c.Restore.For(v.Meter, *v.Gap) || v.Raw != c.Restore.Trusted {
			return ErrUnknown
		}
		// The delta is attributed to the original open interval.
		v.Gap = nil
		v.Running = true
		if e := v.measure(reading{At: c.Restore.At, Due: c.Restore.At, Physical: c.Restore.Reported, Pause: true}); e != nil {
			return e
		}
	}
	return nil
}
func (b *Book) write(changes ...change) error {
	if len(changes) == 0 {
		return nil
	}
	return b.update(changes, true)
}
func (b *Book) replay(data []byte) error {
	var changes []change
	if json.Unmarshal(data, &changes) != nil || len(changes) == 0 {
		return ErrUnknown
	}
	return b.update(changes, false)
}

// Stage only the touched streams. Immutable prefixes are shared with the
// old state until the complete frame has reached durable storage.
func (b *Book) update(changes []change, persist bool) error {
	staged := make(map[string]*stream, len(changes))
	for _, c := range changes {
		s := staged[c.Key]
		if s == nil {
			s = b.Streams[c.Key]
		}
		if c.Start != nil {
			if s != nil || c.Start.Meter.Stream.Key() != c.Key {
				return ErrUnknown
			}
			s = c.Start
		}
		if s == nil {
			return ErrUnknown
		}
		v := *s
		v.Buckets = append([]bucket(nil), s.Buckets...)
		if e := v.apply(c); e != nil {
			return e
		}
		staged[c.Key] = &v
	}
	if persist {
		data, e := json.Marshal(changes)
		if e != nil {
			return e
		}
		if e = b.journal.append(data); e != nil {
			for k := range staged {
				b.failed[k] = e
			}
			return e
		}
	}
	for k, v := range staged {
		b.Streams[k] = v
		delete(b.failed, k)
	}
	for _, c := range changes {
		if c.Reading != nil {
			delete(b.estimates, c.Key)
		}
	}
	if persist && b.journal.size >= 8<<20 && b.journal.enough() {
		if e := b.compact(); e != nil {
			b.journal.fault = e
			return errors.Join(ErrStorage, e)
		}
	}
	return nil
}
func (b *Book) Register(m wire.Meter, t Terms, physical wire.Position, at int64) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !m.Valid() || m.Stream.Site != b.Site || !t.matches(m) || t.Price.Base != m.Origin || at <= 0 {
		return wire.ErrInvalid
	}
	key := m.Stream.Key()
	if v := b.Streams[key]; v != nil {
		if v.Meter != m || v.Stop != nil || v.Gap != nil {
			return ErrUnknown
		}
		if v.Terms != t {
			return wire.ErrReconcile
		}
		return nil
	}
	if !b.journal.enough() {
		return ErrWater
	}
	v := &stream{Meter: m, Terms: t, Rates: []Terms{t}, Raw: m.Origin, Physical: physical, At: at, Cursor: wire.Cursor{Stream: m.Stream, Raw: m.Origin}}
	return b.write(change{Key: key, Start: v})
}
func (b *Book) Begin(k wire.StreamKey, physical wire.Position, at int64) error {
	return b.BeginReading(Read{Stream: k, Physical: physical, At: at})
}
func (b *Book) BeginReading(r Read) error {
	k, physical, at := r.Stream, r.Physical, r.At
	b.mu.Lock()
	defer b.mu.Unlock()
	v := b.Streams[k.Key()]
	if v == nil || v.Stop != nil || v.Gap != nil {
		return ErrUnknown
	}
	if v.Running {
		if v.Physical == physical {
			return nil
		}
		return ErrUnknown
	}
	if !b.journal.enough() {
		return ErrWater
	}
	return b.write(change{Key: k.Key(), Reading: &reading{At: at, Physical: physical, Error: r.UncertaintyMS, Resume: true}})
}

type Read struct {
	Stream                   wire.StreamKey
	Physical                 wire.Position
	At, DueAt, UncertaintyMS int64
}

func (r Read) read() *reading {
	return &reading{At: r.At, Physical: r.Physical, Due: r.DueAt, Error: r.UncertaintyMS}
}

// Sample batches one clock tick for all entries in one append and fsync.
// Broken or stalled readers are isolated before a common commit is attempted.
func (b *Book) Sample(items ...Read) map[wire.StreamKey]error {
	b.mu.Lock()
	defer b.mu.Unlock()
	failed := map[wire.StreamKey]error{}
	var batch []change
	low := !b.journal.enough()
	for _, r := range items {
		key := r.Stream.Key()
		v := b.Streams[key]
		if v == nil || !v.Running || r.At < v.At || r.DueAt <= 0 || r.UncertaintyMS < 0 || r.UncertaintyMS > v.At || !r.Physical.Covers(v.Physical) {
			failed[r.Stream] = ErrUnknown
			continue
		}
		if low {
			failed[r.Stream] = ErrWater
			continue
		}
		batch = append(batch, change{Key: key, Reading: r.read()})
	}
	if e := b.write(batch...); e != nil {
		for _, c := range batch {
			failed[b.Streams[c.Key].Meter.Stream] = e
		}
	}
	for k, e := range failed {
		b.failed[k.Key()] = e
	}
	return failed
}

// Estimate reads cumulative counters without splitting the billing interval.
func (b *Book) Estimate(r Read) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	v := b.Streams[r.Stream.Key()]
	if v == nil || !v.Running || r.At < v.At {
		return ErrUnknown
	}
	end, e := v.logical(r.Physical)
	if e != nil {
		return e
	}
	amount, e := v.Price.Cost(v.Meter.Engine, v.Raw, end)
	if e != nil {
		return e
	}
	b.estimates[r.Stream.Key()] = amount
	return nil
}

// Remap carries a partial interval across a physical counter replacement.
// Only the physical origin moves; its rounding point and due time stay put.
func (b *Book) Remap(r Read, replacement wire.Position) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	point := r.read()
	point.Remap = true
	return b.write(change{Key: r.Stream.Key(), Reading: point, NewOrigin: &replacement})
}
func (b *Book) Seal(r Read, final bool, step, proof string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	key := r.Stream.Key()
	v := b.Streams[key]
	if v == nil || v.Gap != nil {
		return ErrUnknown
	}
	if v.Stop != nil {
		if final && v.Stop.StepID == step && v.Stop.Proof == proof {
			return nil
		}
		return ErrStopped
	}
	c := change{Key: key}
	end := v.Raw
	if v.Running {
		var e error
		end, e = v.logical(r.Physical)
		if e != nil {
			return e
		}
		c.Reading = r.read()
		c.Reading.Pause = true
		c.Reading.Due = r.At
	} else if !final {
		return nil
	}
	if final {
		if step == "" || proof == "" || r.At < v.At {
			return wire.ErrInvalid
		}
		c.Stop = &wire.StopEvidence{StepID: step, StoppedAt: r.At, Proof: proof, Final: end}
	}
	return b.write(c)
}

// RebaseClosed never starts a new billing interval. A closed stream can
// move to a fresh counter only with the coordinator's clean-stop proof.
func (b *Book) RebaseClosed(r Read) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	v := b.Streams[r.Stream.Key()]
	if v == nil || v.Running || v.Gap != nil || v.Stop != nil || r.Physical != (wire.Position{}) || v.Meter.Engine != "nftables" {
		return ErrUnknown
	}
	if v.Physical == r.Physical && len(v.Origins) > 0 {
		return nil
	}
	return b.write(change{Key: r.Stream.Key(), Replacement: &PhysicalOrigin{Before: v.Physical, After: r.Physical, At: r.At, Raw: v.Raw}})
}
