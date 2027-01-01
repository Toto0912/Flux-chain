package meter

import (
	"errors"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"slices"
)

type State struct {
	Sent    *wire.Cursor `json:",omitempty"` // Populated only by Inspect on a stopped backup.
	Origins []PhysicalOrigin
	Meter   wire.Meter
	Terms
	Raw, Physical  wire.Position
	Cursor         wire.Cursor
	Running, Ended bool
	At, Due, Order int64
	Pending        int
	Gap            *wire.MeterGap
	Stop           *wire.StopEvidence
	Drain          *wire.DrainPoint
	Prices         []wire.PricePoint
}

func (v *stream) view() State {
	s := State{Origins: slices.Clone(v.Origins), Meter: v.Meter, Terms: v.Terms, Raw: v.Raw, Physical: v.Physical, Cursor: v.Cursor, Running: v.Running, Ended: v.Stop != nil, At: v.At, Due: v.due(), Order: v.Order, Pending: len(v.Pending), Prices: slices.Clone(v.Prices)}
	if v.Gap != nil {
		g := *v.Gap
		s.Gap = &g
	}
	if v.Stop != nil {
		p := *v.Stop
		s.Stop = &p
	}
	if v.Draining != nil {
		d := *v.Draining
		s.Drain = &d
	}
	return s
}
func (b *Book) State(k wire.StreamKey) (State, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	v := b.Streams[k.Key()]
	if v == nil {
		return State{}, false
	}
	return v.view(), true
}
func (b *Book) All() []State {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]State, 0, len(b.Streams))
	for _, v := range b.Streams {
		out = append(out, v.view())
	}
	return out
}

// ChangePrice returns the original cut even when the stream has entered
// drain since the change was first applied.
func (b *Book) ChangePrice(r Read, c wire.PriceChange) (wire.PricePoint, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	key := r.Stream.Key()
	v := b.Streams[key]
	var result wire.PricePoint
	if !c.Valid() || v == nil || c.Stream != r.Stream || c.BindingID != v.Meter.BindingID {
		return result, wire.ErrInvalid
	}
	for _, x := range v.Prices {
		if x.Change == c {
			return x, nil
		}
		if x.Change.CommandID == c.CommandID || x.Change.PricingRev == c.PricingRev {
			return result, wire.ErrReconcile
		}
	}
	if v.Draining != nil {
		return result, ErrDraining
	}
	if v.Stop != nil || v.Gap != nil || v.Price.PricingRev != c.Previous || r.At < v.At {
		return result, ErrUnknown
	}
	result = wire.PricePoint{Change: c, At: r.At, Base: v.Raw}
	op := change{Key: key, Tariff: &result}
	if v.Running {
		var e error
		result.Base, e = v.logical(r.Physical)
		if e != nil {
			return result, e
		}
		op.Reading = r.read()
		op.Reading.Due = r.At
	}
	return result, b.write(op)
}
func (b *Book) Drain(r Read, step string) (wire.DrainPoint, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var d wire.DrainPoint
	key := r.Stream.Key()
	v := b.Streams[key]
	if v == nil || step == "" {
		return d, wire.ErrInvalid
	}
	if v.Draining != nil {
		if v.Draining.StepID != step {
			return d, wire.ErrReconcile
		}
		return *v.Draining, nil
	}
	if v.Stop != nil || v.Gap != nil || r.At < v.At {
		return d, ErrUnknown
	}
	raw := v.Raw
	if v.Running {
		var e error
		raw, e = v.logical(r.Physical)
		if e != nil {
			return d, e
		}
	}
	d = wire.DrainPoint{Stream: r.Stream, BindingID: v.Meter.BindingID, StepID: step, PricingRev: v.Price.PricingRev, At: r.At, Raw: raw}
	return d, b.write(change{Key: key, Drain: &d})
}
func (b *Book) Renew(r Read, t Terms) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	key := r.Stream.Key()
	v := b.Streams[key]
	if v == nil || v.Stop != nil || v.Gap != nil || !t.matches(v.Meter) || t.Price != v.Price || t.PolicyEpoch < v.PolicyEpoch || t.User.PeriodID < v.User.PeriodID || t.User.ResetEpoch < v.User.ResetEpoch || t.Grant.PeriodID < v.Grant.PeriodID || t.Grant.ResetEpoch < v.Grant.ResetEpoch {
		return wire.ErrReconcile
	}
	if t == v.Terms {
		return nil
	}
	op := change{Key: key, Policy: &t}
	if v.Running && (!v.User.Same(t.User) || !v.Grant.Same(t.Grant)) {
		op.Reading = r.read()
		op.Reading.Due = r.At
	}
	return b.write(op)
}
func (b *Book) Missing(k wire.StreamKey, problem, known, reason string, permanent bool) (wire.MeterGap, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	v := b.Streams[k.Key()]
	var g wire.MeterGap
	if v == nil || problem == "" || v.Cursor.Final || permanent && reason == "" {
		return g, ErrUnknown
	}
	if v.Gap != nil && (v.Gap.Permanent || !permanent) {
		return *v.Gap, nil
	}
	g = wire.MeterGap{Stream: k, BindingID: v.Meter.BindingID, LastTrusted: v.Raw, LastAt: v.At, LastACK: v.Cursor.Seq, Missing: problem, Available: known, Permanent: permanent, Reason: reason}
	return g, b.write(change{Key: k.Key(), Gap: &g})
}

// Recover checks the previous durable position before matching a surviving
// physical meter. A missing volatile source can only be marked for review.
func (b *Book) Recover(k wire.StreamKey, proof wire.Continuity) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	v := b.Streams[k.Key()]
	if v == nil || v.Gap == nil || !proof.For(v.Meter, *v.Gap) {
		return ErrUnknown
	}
	return b.write(change{Key: k.Key(), Restore: &proof})
}
func (b *Book) Health(k wire.StreamKey) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	v := b.Streams[k.Key()]
	if v == nil || v.Gap != nil {
		return ErrUnknown
	}
	if b.journal.wal == nil {
		return ErrStorage
	}
	if e := errors.Join(b.journal.fault, b.failed[k.Key()]); e != nil {
		return e
	}
	if !b.journal.enough() {
		return ErrWater
	}
	return nil
}

// CaughtUp is an admission check, never a synthetic ACK. A newer wallet
// cannot erase a local outbox or make a retired stream payable a second time.
func (b *Book) CaughtUp(w wire.Wallet, through int64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.journal.fault != nil || b.cover(w, false) != nil {
		return false
	}
	known := map[wire.StreamKey]int64{}
	for _, c := range w.Cursors {
		known[c.Stream] = c.Seq
	}
	for k, v := range b.Streams {
		if v.Meter.UserID != w.UserBalance.Period.SubjectID {
			continue
		}
		// cover already rejected any omission other than a fully covered terminal.
		seq, present := known[v.Meter.Stream]
		if v.Gap != nil || b.failed[k] != nil || present && seq < v.Cursor.Seq {
			return false
		}
		if d := v.due(); d > 0 && d <= through {
			return false
		}
	}
	return true
}

// Unverified is scoped to the failed reads. A missing kernel counter cannot
// revoke unrelated GOST services on the same machine.
type Unverified struct {
	Resources map[string]bool
	Cause     error
}

func (u *Unverified) Error() string { return u.Cause.Error() }
func (u *Unverified) Unwrap() error { return u.Cause }

// ClearPoint projects a measured position without consuming a sample,
// resetting rounding, or changing any data already queued for delivery.
func (b *Book) ClearPoint(m wire.Meter, r Read) (wire.ClearPoint, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out wire.ClearPoint
	v := b.Streams[m.Stream.Key()]
	if v == nil || v.Meter != m || v.Stop != nil || v.Gap != nil || r.Stream != m.Stream || r.At < v.At || b.failed[m.Stream.Key()] != nil {
		return out, ErrUnknown
	}
	pos := v.Raw
	if v.Running {
		raw, e := v.logical(r.Physical)
		if e != nil {
			return out, e
		}
		pos = raw
	} else if v.Physical != r.Physical {
		return out, ErrUnknown
	}
	return wire.ClearPoint{UncertaintyMS: r.UncertaintyMS, Stream: m.Stream, BindingID: m.BindingID, At: r.At, Raw: pos, User: v.User, Grant: v.Grant}, nil
}

// UnsettledUsers returns a read-only dependency set for control-state
// collection. The journal, price cuts, final ACKs and gap evidence remain
// entirely owned by Book.
func (b *Book) UnsettledUsers() map[int64]bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	pending := map[int64]bool{}
	for key, v := range b.Streams {
		if !v.Cursor.Final || v.Stop == nil || v.Gap != nil || v.Running || len(v.Pending) > 0 || b.failed[key] != nil || b.journal.fault != nil {
			pending[v.Meter.UserID] = true
		}
	}
	return pending
}
