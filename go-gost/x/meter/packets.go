package meter

import (
	"context"
	"math"
	"slices"
	"sort"

	"github.com/Toto0912/Flux-chain/shared/decision"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func clone(p wire.Settlement) wire.Settlement {
	p.Samples = slices.Clone(p.Samples)
	if p.GrantPeriod != nil {
		g := *p.GrantPeriod
		p.GrantPeriod = &g
	}
	if p.Stop != nil {
		s := *p.Stop
		p.Stop = &s
	}
	return p
}
func (v *stream) due() int64 {
	if v.Out != nil {
		return v.Out.DueAt
	}
	if len(v.Pending) > 0 {
		return v.Pending[0].Due
	}
	if v.Stop != nil && !v.Cursor.Final && v.Gap == nil {
		return v.Stop.StoppedAt
	}
	return 0
}
func (v *stream) build(n int) (wire.Settlement, error) {
	p := wire.Settlement{Meter: v.Meter, Seq: v.Cursor.Seq + 1, RawStart: v.Cursor.Raw, RawEnd: v.Cursor.Raw, DueAt: v.due()}
	t := v.Terms
	if n > 0 {
		t = v.Rates[v.Pending[0].Terms]
	}
	p.Price, p.PolicyEpoch, p.UserPeriod = t.Price, t.PolicyEpoch, t.User
	if t.Grant.SubjectID != 0 {
		p.GrantPeriod = &t.Grant
	}
	for _, part := range v.Pending[:n] {
		if v.Meter.Engine == "gost" {
			var e error
			p.RawEnd, e = p.RawEnd.Plus(part.Sample.Raw)
			if e != nil {
				return p, e
			}
		} else {
			p.RawEnd = part.Sample.Raw
		}
		p.Samples = append(p.Samples, part.Sample)
	}
	if n == len(v.Pending) && v.Stop != nil && t.Price == v.Price && v.Gap == nil {
		p.Stop = v.Stop
		p.StreamFinal = true
	}
	p.Digest = p.Sum()
	return p, p.Validate()
}

// Packet persists a single immutable request before the caller can send it.
// fits measures the actual encrypted transport envelope. An upper-bound search
// keeps encoding work proportional to one packet even for a day's backlog.
func (b *Book) Packet(k wire.StreamKey, fits func(wire.Settlement) bool) (wire.Settlement, bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var zero wire.Settlement
	v := b.Streams[k.Key()]
	if v == nil || fits == nil {
		return zero, false, ErrUnknown
	}
	if v.Out != nil {
		return clone(*v.Out), true, nil
	}
	if v.due() == 0 {
		return zero, false, nil
	}
	var chosen wire.Settlement
	if len(v.Pending) == 0 {
		var e error
		chosen, e = v.build(0)
		if e != nil {
			return zero, false, e
		}
		if !fits(chosen) {
			return zero, false, ErrEnvelope
		}
	} else {
		maxN := 1
		// Each ordered sample occupies more than one byte; this bound is only
		// for the search. Acceptance always uses the final serialized length.
		for maxN < len(v.Pending) && maxN < wire.SettleLimit && v.Pending[maxN].Terms == v.Pending[0].Terms {
			maxN++
		}
		lo, hi := 0, maxN+1
		for n := min(256, maxN); lo+1 < hi; {
			p, e := v.build(n)
			if e != nil {
				return zero, false, e
			}
			if fits(p) {
				chosen, lo = p, n
				if hi == maxN+1 && n < maxN {
					n = min(n*2, maxN)
					continue
				}
			} else {
				hi = n
			}
			n = lo + (hi-lo)/2
		}
		if lo == 0 {
			b.failed[k.Key()] = ErrEnvelope
			return zero, false, ErrEnvelope
		}
	}
	if e := b.write(change{Key: k.Key(), Send: &chosen}); e != nil {
		return zero, false, e
	}
	return clone(chosen), true, nil
}
func debt(m wire.Meter, t Terms, seq int64, amount uint64) decision.Debt {
	d := decision.Debt{Stream: m.Stream, Seq: seq, Amount: amount, User: t.User, Restricted: t.Restricted}
	if t.Grant.SubjectID != 0 {
		d.Grant = &t.Grant
	}
	return d
}
func (v *stream) confirm(a wire.SettlementACK) error {
	if v.Out == nil || !a.Matches(*v.Out) {
		return ErrUnknown
	}
	p := v.Out
	amt, e := p.Cost()
	if e != nil || amt != a.Charged {
		return ErrUnknown
	}
	n := len(p.Samples)
	if n > len(v.Pending) {
		return ErrUnknown
	}
	if n > 0 && !v.Meter.StatsOnly && amt.Total() != 0 {
		d := debt(v.Meter, v.Rates[v.Pending[0].Terms], p.Seq, amt.Total())
		d.Confirmed = true
		v.Confirmed = append(v.Confirmed, d)
	}
	total, e := v.Cursor.Charged.Plus(amt)
	if e != nil {
		return e
	}
	v.Last = &a
	if n > 0 {
		if len(v.Buckets) == 0 || v.Buckets[0].Count != n {
			return ErrUnknown
		}
		v.Buckets = v.Buckets[1:]
	}
	v.Pending = v.Pending[n:]
	if len(v.Pending) == 0 {
		v.Pending = nil
	}
	v.Cursor = wire.Cursor{Stream: a.Stream, Seq: a.Seq, Digest: a.Digest, Raw: a.RawEnd, Charged: total, Final: a.StreamFinal}
	v.Out = nil
	return nil
}
func (b *Book) Confirm(a wire.SettlementACK) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	v := b.Streams[a.Stream.Key()]
	if v == nil {
		return ErrUnknown
	}
	if a.Seq > 0 && v.Last != nil && *v.Last == a {
		return nil
	}
	key := a.Stream.Key()
	if e := b.write(change{Key: key, Ack: &a}); e != nil {
		return e
	}
	if wake := b.finalWait[key]; a.StreamFinal && wake != nil {
		delete(b.finalWait, key)
		close(wake)
	}
	return nil
}

// Checkpoint coverage may release confirmed deltas only. It cannot ack an
// outstanding packet, even if the server's balance already includes it.
// A covered terminal stream has neither outstanding work nor a gap.
func (v *stream) coveredTerminal() bool {
	return v.Cursor.Final && v.Gap == nil && v.Out == nil && len(v.Confirmed) == 0 && len(v.Pending) == 0
}

func (b *Book) cover(w wire.Wallet, prune bool) error {
	if !w.Valid() || w.SnapshotID != w.Sum() {
		return wire.ErrReconcile
	}
	covered := map[string]wire.Cursor{}
	for _, c := range w.Cursors {
		if c.Stream.Site != b.Site {
			return wire.ErrReconcile
		}
		k := c.Stream.Key()
		v := b.Streams[k]
		if v == nil {
			if c.Seq > 0 && !c.Final {
				return wire.ErrReconcile
			}
			continue
		}
		if v.Meter.UserID != w.UserBalance.Period.SubjectID || c.Seq > v.Cursor.Seq+1 {
			return wire.ErrReconcile
		}
		if c.Seq == v.Cursor.Seq && c != v.Cursor {
			return wire.ErrReconcile
		}
		if c.Seq > v.Cursor.Seq {
			p := v.Out
			if p == nil || p.Digest != c.Digest || p.RawEnd != c.Raw || p.StreamFinal != c.Final {
				return wire.ErrReconcile
			}
			n, e := p.Cost()
			if e != nil {
				return e
			}
			n, e = v.Cursor.Charged.Plus(n)
			if e != nil || n != c.Charged {
				return wire.ErrReconcile
			}
		}
		covered[k] = c
	}
	var changes []change
	for k, v := range b.Streams {
		if v.Meter.UserID != w.UserBalance.Period.SubjectID {
			continue
		}
		c, ok := covered[k]
		if !ok && (!v.coveredTerminal() || b.failed[k] != nil) {
			return wire.ErrReconcile
		}
		if prune && len(v.Confirmed) > 0 && v.Confirmed[0].Seq <= c.Seq {
			changes = append(changes, change{Key: k, Covered: c.Seq})
		}
	}
	if err := b.write(changes...); err != nil {
		return err
	}
	if prune && b.journal.fault == nil {
		for k, c := range covered {
			if b.failed[k] == nil {
				b.Streams[k].markOrigins(c)
			}
		}
	}
	return nil
}
func (b *Book) Cover(w wire.Wallet) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.cover(w, true)
}
func (b *Book) Quota(w wire.Wallet) (decision.Quota, error) {
	return b.inspect(w, nil)
}

type Usage struct {
	Charged map[int64]uint64
	Oldest  int64
	Pending uint64
}

// Observe the same non-overlapping buckets used for local enforcement.
// Sum each stream's cumulatives before aggregating by grant, so an ACK
// moving bytes into its cursor never creates fictitious transfer speed.
func (b *Book) Usage(w wire.Wallet) (Usage, decision.Quota, error) {
	u := Usage{Charged: map[int64]uint64{}}
	q, e := b.inspect(w, &u)
	return u, q, e
}
func (b *Book) inspect(w wire.Wallet, summary *Usage) (decision.Quota, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if e := b.cover(w, false); e != nil {
		return decision.Quota{}, e
	}
	var debts []decision.Debt
	for k, v := range b.Streams {
		if v.Meter.StatsOnly || v.Meter.UserID != w.UserBalance.Period.SubjectID {
			continue
		}
		if v.Gap != nil || b.failed[k] != nil || b.journal.fault != nil {
			return decision.Quota{}, ErrUnknown
		}
		if summary != nil {
			left := b.estimates[k].Total()
			for _, bucket := range v.Buckets {
				left += bucket.Charged
			}
			summary.Charged[v.Meter.GrantID] += v.Cursor.Charged.Total() + left
			summary.Pending += left
			summary.Oldest = wire.Earliest(summary.Oldest, v.due())
		}
		debts = append(debts, v.Confirmed...)
		seq := v.Cursor.Seq + 1
		n := 0
		if v.Out != nil {
			n = len(v.Out.Samples)
		}
		for _, bucket := range v.Buckets {
			if bucket.Charged > 0 {
				debts = append(debts, debt(v.Meter, v.Rates[bucket.Terms], seq, bucket.Charged))
			}
			seq++
		}
		if n > 0 {
			seq = v.Cursor.Seq + 2
		}
		if amt := b.estimates[k].Total(); amt > 0 {
			debts = append(debts, debt(v.Meter, v.Terms, seq, amt))
		}
	}
	return decision.Available(w, debts)
}

// Bucket totals are updated only when terms change, a packet is frozen,
// or an ACK consumes a prefix. Per-second protection never scans an offline day.
type bucket struct {
	Terms, Count int
	Charged      uint64
}

func (v *stream) track(p part) {
	n := len(v.Buckets)
	if n == 0 || v.Buckets[n-1].Terms != p.Terms || n == 1 && v.Out != nil {
		v.Buckets = append(v.Buckets, bucket{Terms: p.Terms})
		n++
	}
	k := &v.Buckets[n-1]
	k.Charged += min(math.MaxUint64-k.Charged, p.Amount.Total())
	k.Count++
}
func (v *stream) freeze(n int, charged uint64) error {
	if n == 0 {
		return nil
	}
	if len(v.Buckets) == 0 || v.Buckets[0].Count < n || v.Buckets[0].Charged < charged {
		return ErrUnknown
	}
	head := v.Buckets[0]
	if n == head.Count {
		return nil
	}
	tail := bucket{Terms: head.Terms, Count: head.Count - n, Charged: head.Charged - charged}
	v.Buckets = append([]bucket{{Terms: head.Terms, Count: n, Charged: charged}, tail}, v.Buckets[1:]...)
	return nil
}

type Due struct {
	Stream     wire.StreamKey
	UserID, At int64
}

func (b *Book) Due() []Due {
	b.mu.Lock()
	defer b.mu.Unlock()
	var list []Due
	for _, v := range b.Streams {
		if at := v.due(); at > 0 {
			list = append(list, Due{v.Meter.Stream, v.Meter.UserID, at})
		}
	}
	sort.Slice(list, func(i, j int) bool { return list[i].At < list[j].At })
	return list
}

// AwaitFinal is called after the listener and collector locks have been
// released. A final read, or the panel balance already including a packet,
// cannot substitute for the local durable acknowledgement.
func (b *Book) AwaitFinal(ctx context.Context, m wire.Meter) error {
	key := m.Stream.Key()
	b.mu.Lock()
	v := b.Streams[key]
	if v == nil || v.Meter != m || v.Stop == nil || v.Gap != nil {
		b.mu.Unlock()
		return wire.ErrReconcile
	}
	if v.Cursor.Final {
		b.mu.Unlock()
		return nil
	}
	if b.finalWait == nil {
		b.finalWait = map[string]chan struct{}{}
	}
	wake := b.finalWait[key]
	if wake == nil {
		wake = make(chan struct{})
		b.finalWait[key] = wake
	}
	b.mu.Unlock()
	select {
	case <-wake:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// FinalCovered is stronger than Cover: a wallet can arrive ahead of the
// settlement ACK. Never authorize omission while that ACK or its debt remains.
func (b *Book) FinalCovered(w wire.Wallet) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.journal.fault != nil {
		return false
	}
	found := false
	for _, c := range w.Cursors {
		if !c.Final {
			continue
		}
		found = true
		k := c.Stream.Key()
		v := b.Streams[k]
		if v == nil || c.Stream.Site != b.Site || v.Meter.UserID != w.UserBalance.Period.SubjectID || b.failed[k] != nil || v.Cursor != c || !v.coveredTerminal() {
			return false
		}
	}
	return found
}
