package authority

import (
	"errors"
	"github.com/Toto0912/Flux-chain/shared/decision"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"

	"sort"
	"time"
)

// Identity verifies the signed store before the first connection attempt.
// It does not authorize opening any listener or consume the clean marker.
func Identity(dir string) (wire.Site, error) {
	s, _, e := readEvidence(dir)
	return s.Site, e
}
func (m *Manager) Calibrate(server int64, sent, received time.Time) {
	if server <= 0 || received.Before(sent) {
		return
	}
	// The server sampled during this exchange. Include wire transit and
	// millisecond quantisation, not local activation or startup afterwards.
	c := Clock{At: received, Lower: server - 1, Upper: server + received.Sub(sent).Milliseconds() + 1}
	m.mu.Lock()
	m.data.Measured = &MeterBounds{LowOffset: c.Lower - received.UnixMilli(), HighOffset: c.Upper - received.UnixMilli()}
	m.aligned.Store(c)
	m.mu.Unlock()
	m.CheckExpiry()
}

// MeterTime retains an interval around the measured time. Authorization
// always uses the conservative upper bound instead. Monotonic elapsed
// time preserves the interval when the wall clock is adjusted.
func (m *Manager) MeterTime() (int64, int64) {
	c, ok := m.aligned.Load().(Clock)
	now := time.Now()
	if !ok {
		// No panel calibration exists before first admission. Never
		// start a chargeable interval at an unverified time.
		return 0, 0
	}
	elapsed := now.Sub(c.At).Milliseconds()
	lower, upper := c.Lower+elapsed, c.Upper+elapsed
	mid := lower + (upper-lower)/2
	for {
		prev := m.lastSample.Load()
		at := max(prev, mid)
		if at == prev || m.lastSample.CompareAndSwap(prev, at) {
			return at, max(at-lower, upper-at)
		}
	}
}

func (m *Manager) records() []decision.Record {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]decision.Record, 0, len(m.data.Records))
	for _, v := range m.data.Records {
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i].Authority.Scope, out[j].Authority.Scope
		if a.Object.Role != b.Object.Role {
			return a.Object.Role > b.Object.Role
		}
		return a.Key() < b.Key()
	})
	return out
}

// Restore reuses only accepted deadlines and cursors. The first open after
// an unsealed run identifies volatile intervals with no recoverable counter.
func (m *Manager) Restore(clean bool) error {
	if m.Guard == nil || m.Adapter == nil {
		return wire.ErrInvalid
	}
	b := m.Guard.Book
	for _, state := range b.All() {
		if !state.Ended && state.At > m.lastSample.Load() {
			m.lastSample.Store(state.At)
		}
		if state.Running && state.Meter.Engine == "gost" && state.Gap == nil {
			if _, e := b.Missing(state.Meter.Stream, "进程异常退出后缺少 GOST 末段计数", "上次本地检查点、未确认的原始段和结算记录", "", false); e != nil {
				return e
			}
		}
	}
	// A second, orderly stop before reconciliation must not turn a permit
	// recovered from a crash (or a partial backup) into a clean permit.
	m.mu.Lock()
	changed := m.closeReplacedRenewals("")
	for key, r := range m.data.Records {
		if (!clean || r.Authority.Scope.Object.Engine == "nftables" && m.KernelChanged) && !r.Stopped {
			// A known copy or uncertain startup needs a fresh online decision.
			// An unqualified "stopped" is also used for explicit holds and
			// denials, which must never be interpreted as a repair request.
			r.Stopped = true
			r.StopReason = "recovered"
			m.data.Records[key] = r
			m.resource(key)
			changed = true
		}
	}
	if changed {
		if err := m.persist(); err != nil {
			m.mu.Unlock()
			return err
		}
	}
	m.mu.Unlock()
	m.protect(0, 0, "restart")
	var problems []error
	for _, v := range m.records() {
		a := v.Authority
		s := a.Scope
		if v.Stopped || v.Expired {
			continue
		}
		m.arm(v)
		if !clean || m.aligned.Load() == nil || a.Permit.DrainUntil != 0 {
			continue
		}
		allow := func() bool {
			m.mu.Lock()
			defer m.mu.Unlock()
			cur, ok := m.data.Records[s.Key()]
			p := m.data.Bundles[s.Key()]
			return ok && !m.disk.failed && !m.disk.run.Sealed && m.Clock() < stopAt(cur, m.data.Wallets[a.Permit.UserID]) && m.canStart(a) && p.DrainUntil == 0 && cur.Authority.Step == a.Step && cur.Eligible(m.Clock(), m.data.Floors[s.Owner.Key()], true) && m.modeAllows(a)
		}
		if !allow() {
			continue
		}
		m.mu.Lock()
		w := m.data.Wallets[a.Permit.UserID]
		m.mu.Unlock()
		q, e := b.Quota(w)
		if e != nil || q.Remaining(a.Permit.GrantID, true) == 0 {
			continue
		}
		if !m.Adapter.ReadBack(a) {
			problems = append(problems, wire.ErrReconcile)
			continue
		}
		unlock := m.lock(s)
		if allow() {
			if _, e = m.Adapter.Install(a, w, v.UntilAt(0), allow); e != nil {
				problems = append(problems, e)
			}
		}
		unlock()
	}
	m.CheckExpiry()
	return errors.Join(problems...)
}

// Checkpoint is called after the application has closed data traffic and
// flushed the collector. Shutdown does not terminate reusable streams.
func (m *Manager) Checkpoint() error { return m.CheckpointWithKernel("") }
func (m *Manager) CheckpointWithKernel(ref string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.disk.run.Sealed {
		return nil
	}
	m.sid = ""
	m.timers.Range(func(k, v any) bool { v.(*time.Timer).Stop(); return true })
	if m.Guard == nil || m.disk.failed {
		return wire.ErrReconcile
	}
	for _, s := range m.Guard.Book.All() {
		if s.Running {
			return wire.ErrReconcile
		}
	}
	var pending bool
	m.failedStops.Range(func(k, v any) bool { pending = true; return false })
	if pending {
		return wire.ErrReconcile
	}
	m.data.KernelRef = ref
	if e := m.persist(); e != nil {
		return e
	}
	return m.disk.Seal(m.data, m.Guard.Book.Reference(), m.Clock())
}
