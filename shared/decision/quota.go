package decision

import (
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"math"
)

// Debt records a non-overlapping range. A persisted receipt releases the
// shared offline cap, but does not by itself increase the spendable balance.
type Debt struct {
	Stream                wire.StreamKey
	Seq                   int64
	Amount                uint64
	User                  wire.Period
	Grant                 *wire.Period
	Confirmed, Restricted bool
}
type Quota struct {
	User         uint64
	Grants       map[int64]uint64
	Unconfirmed  uint64
	Offline      uint64
	UserLimited  bool
	GrantLimited map[int64]bool
}

func minus(a, b uint64) uint64 {
	if a > b {
		return a - b
	}
	return 0
}
func Available(w wire.Wallet, debts []Debt) (Quota, error) {
	var q Quota
	if !w.Valid() {
		return q, wire.ErrReconcile
	}
	q.UserLimited = *w.UserBalance.Limited
	q.User = math.MaxUint64
	if q.UserLimited {
		q.User = w.UserBalance.RemainingBytes
	}
	q.Grants = map[int64]uint64{}
	q.GrantLimited = map[int64]bool{}
	for _, g := range w.GrantBalances {
		id := g.Period.SubjectID
		q.GrantLimited[id] = *g.Limited
		if *g.Limited {
			q.Grants[id] = g.RemainingBytes
		} else {
			q.Grants[id] = math.MaxUint64
		}
	}
	q.Offline = w.OfflineCapBytes
	covered := map[wire.StreamKey]int64{}
	for _, c := range w.Cursors {
		covered[c.Stream] = c.Seq
	}
	for _, d := range debts {
		if d.User.SubjectID != w.UserBalance.Period.SubjectID || d.Seq < 1 || !d.Stream.Valid() {
			return Quota{}, wire.ErrReconcile
		}
		if !d.Confirmed && d.Restricted {
			q.Offline = minus(q.Offline, d.Amount)
			q.Unconfirmed += min(d.Amount, math.MaxUint64-q.Unconfirmed)
		}
		if covered[d.Stream] >= d.Seq {
			continue
		}
		if q.UserLimited && d.User.Same(w.UserBalance.Period) {
			q.User = minus(q.User, d.Amount)
		}
		if d.Grant != nil {
			if g, ok := w.Grant(d.Grant.SubjectID); ok && *g.Limited && g.Period.Same(*d.Grant) {
				q.Grants[d.Grant.SubjectID] = minus(q.Grants[d.Grant.SubjectID], d.Amount)
			}
		}
	}
	return q, nil
}

// TightenOffline recalculates available bytes against the original debt.
// Offline already holds a remainder, not the ceiling on the wallet.
func (q *Quota) TightenOffline(cap uint64) {
	q.Offline = min(q.Offline, minus(cap, q.Unconfirmed))
}

func (q Quota) Remaining(grant int64, protected bool) uint64 {
	n := q.User
	if grant != 0 {
		n = min(n, q.Grants[grant])
	}
	if protected && (q.UserLimited || q.GrantLimited[grant]) {
		n = min(n, q.Offline)
	}
	return n
}

// ValidReplacement checks the complete, immutable member set separately
// from the last confirmed position. Missing pages never delete a stream.
func ValidReplacement(old, next wire.Wallet, required []wire.StreamKey) bool {
	if !next.Valid() {
		return false
	}
	valid := func(a, b wire.Balance) bool {
		if !a.Valid() {
			return true
		}
		if a.Period.SubjectID != b.Period.SubjectID || b.Period.PeriodID < a.Period.PeriodID || b.Period.ResetEpoch < a.Period.ResetEpoch || b.BalanceRev < a.BalanceRev {
			return false
		}
		return b.BalanceRev != a.BalanceRev || wire.Fingerprint("balance", a) == wire.Fingerprint("balance", b)
	}
	if !valid(old.UserBalance, next.UserBalance) {
		return false
	}
	for _, b := range next.GrantBalances {
		if a, ok := old.Grant(b.Period.SubjectID); ok && !valid(a, b) {
			return false
		}
	}
	have := map[wire.StreamKey]wire.Cursor{}
	for _, c := range next.Cursors {
		have[c.Stream] = c
	}
	for _, k := range required {
		if _, ok := have[k]; !ok {
			return false
		}
	}
	for _, c := range old.Cursors {
		n, ok := have[c.Stream]
		if !ok && c.Final {
			continue
		}
		if !ok || n.Seq < c.Seq || n.Seq == c.Seq && n != c || !n.Raw.Covers(c.Raw) || !n.Charged.Covers(c.Charged) || c.Final && n != c {
			return false
		}
	}
	return true
}
