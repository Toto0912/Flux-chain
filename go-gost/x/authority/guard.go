package authority

import (
	"context"
	"errors"
	"github.com/Toto0912/Flux-chain/shared/decision"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/go-gost/x/meter"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Protection is per user on this installation. Each individual resource
// retains the earlier of its own deadline and its frozen one.
type Protection struct {
	Since, Due int64
	Reason     string
	Initial    uint64
}
type Guard struct {
	Manager   *Manager
	Book      *meter.Book
	Sample    func(int64) error
	Collect   func(bool) error
	ReadLive  func()
	Notify    func()
	trigger   chan struct{}
	once      sync.Once
	reportDue atomic.Bool
}

func (g *Guard) events() chan struct{} {
	g.once.Do(func() { g.trigger = make(chan struct{}, 1) })
	return g.trigger
}
func (g *Guard) Kick() {
	select {
	case g.events() <- struct{}{}:
	default:
	}
}

// Each ACK has already been stored independently. Only the follow-up
// inventory can be shared. Never defer stop evidence or session changes.
func (g *Guard) Confirmed(ack wire.SettlementACK) {
	if g.reportDue.Load() {
		return
	}
	if v, ok := g.Book.State(ack.Stream); ok {
		if _, protected := g.Manager.Protection(v.Meter.UserID); protected {
			g.reportDue.Store(true)
		}
	}
}
func (g *Guard) reportRecovery() {
	if g.reportDue.Swap(false) && g.Notify != nil {
		g.Notify()
	}
}
func (g *Guard) Trouble(d meter.Due, e error) {
	if g == nil {
		return
	}
	flag := "settlement"
	if e == context.DeadlineExceeded {
		flag = "ack_deadline"
	}
	g.Manager.protect(d.UserID, d.At, flag)
	g.Kick()
}
func (g *Guard) Failure(k wire.StreamKey, e error) {
	if v, ok := g.Book.State(k); ok {
		g.Manager.protect(v.Meter.UserID, v.Due, "sampling")
		g.Manager.interrupt(v.Meter.UserID, "sampling")
	}
}
func (m *Manager) protect(uid, due int64, reason string) {
	m.mu.Lock()
	if m.disk.run.Sealed {
		m.mu.Unlock()
		return
	}
	if m.data.Protected == nil {
		m.data.Protected = map[int64]Protection{}
	}
	at := m.Clock()
	changed := false
	for id := range m.data.Wallets {
		if uid != 0 && id != uid {
			continue
		}
		p, exists := m.data.Protected[id]
		if !exists {
			p = Protection{Since: at, Due: due, Reason: reason}
			changed = true
		} else if due > 0 && (p.Due == 0 || p.Due > due) {
			p.Due = due
			changed = true
		}
		m.data.Protected[id] = p
		m.wallet(id)
	}
	for k, r := range m.data.Records {
		if uid != 0 && r.Authority.Permit.UserID != uid || r.Stopped || r.Expired {
			continue
		}
		if end := r.UntilAt(0); end > 0 && r.ProtectedUntil != end {
			r.ProtectedUntil = end
			m.data.Records[k] = r
			m.resource(k)
			changed = true
		}
	}
	var e error
	if changed {
		e = m.persist()
	}
	m.mu.Unlock()
	if changed {
		slog.Info("protection entered", "at_ms", at, "user", uid, "reason", reason, "due_ms", due)
	}
	if e != nil {
		m.interrupt(uid, "persistence")
	}
}
func (m *Manager) Protection(uid int64) (Protection, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.data.Protected[uid]
	return p, ok
}
func (m *Manager) interrupt(uid int64, reason string) {
	m.mu.Lock()
	var list []decision.Record
	for _, v := range m.data.Records {
		if uid == 0 || v.Authority.Permit.UserID == uid {
			list = append(list, v)
		}
	}
	m.mu.Unlock()
	for _, r := range list {
		m.halt(r, reason)
	}
}

// A stale timer may not tear down a newly authorised deployment. Mark the
// old record first; perform the external close outside the journal lock.
func (m *Manager) halt(r decision.Record, reason string) {
	s := r.Authority.Scope
	release := m.lock(s)
	defer release()
	m.mu.Lock()
	now := m.Clock()
	current, ok := m.data.Records[s.Key()]
	if !ok || current.Authority.Step != r.Authority.Step || current.Stopped || current.Expired || m.disk.run.Sealed {
		m.mu.Unlock()
		return
	}
	if reason == "expired" {
		if now < stopAt(current, m.data.Wallets[current.Authority.Permit.UserID]) {
			m.mu.Unlock()
			return
		}
		current.Expired = true
	} else {
		current.Stopped = true
	}
	current.StopReason = reason
	m.data.Records[s.Key()] = current
	m.resource(s.Key())
	m.mu.Unlock()
	slog.Info("stopping resource", "at_ms", now, "owner", s.Owner.OwnerKind, "id", s.Owner.OwnerID, "generation", s.Object.Generation, "reason", reason)
	if m.Adapter != nil {
		m.stopUnconfirmed(r, reason)
	}
	m.mu.Lock()
	_ = m.persist()
	m.mu.Unlock()
	if m.Guard != nil && m.Guard.Notify != nil {
		m.Guard.Notify()
	}
}

// Called with the generation lock held. Keep an unconfirmed physical stop
// even when the first permit never made it into the committed records.
func (m *Manager) stopUnconfirmed(r decision.Record, reason string) {
	s := r.Authority.Scope
	if proof, e := m.Adapter.Stop(wire.Restriction{Scope: s, ModeEpoch: r.Authority.Permit.ModeEpoch, At: m.Clock(), Reason: reason}); e != nil || proof == "" {
		m.failedStops.Store(s.Key(), r)
	}
}
func (m *Manager) retryStop(r decision.Record) {
	s := r.Authority.Scope
	release := m.lock(s)
	defer release()
	pending, ok := m.failedStops.Load(s.Key())
	if !ok || pending.(decision.Record).Authority.Step != r.Authority.Step || m.Adapter == nil {
		return
	}
	// A failed stop blocks admission of another permit for this generation.
	// A successful independent stop removes the request under this same lock.
	if proof, e := m.Adapter.Stop(wire.Restriction{Scope: s, ModeEpoch: r.Authority.Permit.ModeEpoch, At: m.Clock(), Reason: "stop_retry"}); e == nil && proof != "" {
		m.failedStops.Delete(s.Key())
	}
}

// Close metered listeners and kernel pairs one protection tick before a
// natural reset. Kernel lease expiry alone doesn't prove which period owns
// an increment read after the cutoff. Leave time for in-flight I/O, a
// verified fence and a genuine final read in the old period.
// The permit itself is unchanged. A late/uncertain read remains subject
// to normal reconciliation; never rewrite its timestamp to the boundary.
const protectionTick = time.Second

func stopAt(r decision.Record, w wire.Wallet) int64 {
	a := r.Authority
	until := r.UntilAt(0)
	if len(a.Meters) == 0 {
		return until
	}
	boundary := wire.Earliest(w.UserBalance.Period.NextResetAt, a.Permit.PlannedResetAt)
	if g, ok := w.Grant(a.Permit.GrantID); ok {
		boundary = wire.Earliest(boundary, g.Period.NextResetAt)
	}
	if boundary > 0 && until == boundary {
		return until - protectionTick.Milliseconds()
	}
	return until
}
func (m *Manager) CheckExpiry() {
	m.mu.Lock()
	now := m.Clock()
	var due []decision.Record
	for _, r := range m.data.Records {
		if !r.Stopped && !r.Expired && now >= stopAt(r, m.data.Wallets[r.Authority.Permit.UserID]) {
			due = append(due, r)
		}
	}
	m.mu.Unlock()
	for _, r := range due {
		m.halt(r, "expired")
	}
	m.failedStops.Range(func(_, v any) bool { m.retryStop(v.(decision.Record)); return true })
}
func (m *Manager) arm(r decision.Record) {
	if m.Guard == nil {
		return
	}
	key := r.Authority.Scope.Key()
	m.mu.Lock()
	defer m.mu.Unlock()
	if current, ok := m.data.Records[key]; !ok || current.Authority.Step != r.Authority.Step || current.Expired || current.Stopped || m.data.Bundles[key].Retired || m.disk.run.Sealed {
		return
	}
	m.disarm(key)
	until := stopAt(m.data.Records[key], m.data.Wallets[r.Authority.Permit.UserID])
	remaining := max(0, until-m.Clock())
	alarm := time.AfterFunc(time.Duration(remaining)*time.Millisecond, func() {
		m.alarmGate.RLock()
		defer m.alarmGate.RUnlock()
		if !m.stopping {
			m.halt(r, "expired")
		}
	})
	m.timers.Store(key, alarm)
}
func (m *Manager) disarm(key string) {
	if old, ok := m.timers.LoadAndDelete(key); ok {
		old.(*time.Timer).Stop()
	}
}

// Reject a lagging shared snapshot before collecting per-resource evidence.
// Recheck after the slow read as settlement can change during inspection.
func (g *Guard) caughtUp(w wire.Wallet, p Protection, at int64) bool {
	return g.Book.CaughtUp(w, max(p.Since, at-5000))
}
func (g *Guard) CanApply(a wire.Authority, w wire.Wallet, at int64) bool {
	if g == nil {
		return true
	}
	id := a.Permit.UserID
	p, frozen := g.Manager.Protection(id)
	if frozen && (!g.caughtUp(w, p, at) || a.Permit.IssuedAt <= p.Since) {
		return false
	}
	q, e := g.Book.Quota(w)
	return e == nil && q.Remaining(a.Permit.GrantID, false) > 0
}

// Do not combine a snapshot copied before an installation with the
// meter set after it. A real missing counter still fails on the current
// snapshot, and a newer wallet never acknowledges a local packet.
func (g *Guard) quota(w wire.Wallet) (decision.Quota, error) {
	for {
		q, e := g.Book.Quota(w)
		if e == nil {
			q.TightenOffline(g.Manager.effectiveCap(w.UserBalance.Period.SubjectID, w.OfflineCapBytes))
			return q, nil
		}
		m := g.Manager
		m.mu.Lock()
		current := m.data.Wallets[w.UserBalance.Period.SubjectID]
		m.mu.Unlock()
		if current.SnapshotID == w.SnapshotID || current.SnapshotID == "" {
			return q, e
		}
		w = current
	}
}

func (g *Guard) Check() {
	m := g.Manager
	m.mu.Lock()
	now := m.Clock()
	active := len(m.data.Protected) > 0
	m.mu.Unlock()
	// GOST exposes in-memory counters even when the control plane is
	// healthy. Estimate without creating a new billing segment; keep the
	// more expensive kernel read on its normal protection schedule.
	if g.ReadLive != nil {
		g.ReadLive()
	}
	if g.Collect != nil || active && g.Sample != nil {
		var err error
		if g.Collect != nil {
			err = g.Collect(active)
		} else {
			err = g.Sample(now)
		}
		if err != nil {
			var failed *meter.Unverified
			if !errors.As(err, &failed) || len(failed.Resources) == 0 {
				m.interrupt(0, "unverified")
				return
			}
			users := map[int64]bool{}
			m.mu.Lock()
			for _, r := range m.data.Records {
				o := r.Authority.Scope.Object
				if o.Engine == "nftables" && (failed.Resources[o.ResourceID] || slices.ContainsFunc(r.Authority.Meters, func(m wire.Meter) bool { return failed.Resources[m.ResourceID] })) {
					users[r.Authority.Permit.UserID] = true
				}
			}
			m.mu.Unlock()
			for uid := range users {
				m.interrupt(uid, "unverified")
			}
		}
	}
	m.mu.Lock()
	records := map[int64][]decision.Record{}
	wallets := map[int64]wire.Wallet{}
	flags := map[int64]Protection{}
	for _, r := range m.data.Records {
		if r.Stopped || r.Expired || len(r.Authority.Meters) == 0 {
			continue
		}
		id := r.Authority.Permit.UserID
		records[id] = append(records[id], r)
		wallets[id] = m.data.Wallets[id]
		if flag, ok := m.data.Protected[id]; ok {
			flags[id] = flag
		}
	}
	m.mu.Unlock()
	for uid, list := range records {
		q, e := g.quota(wallets[uid])
		if e != nil {
			m.interrupt(uid, "meter_unverified")
			continue
		}
		flag, restricted := flags[uid]
		if restricted && flag.Initial == 0 && q.Unconfirmed > 0 {
			m.mu.Lock()
			if p, ok := m.data.Protected[uid]; ok && p.Since == flag.Since {
				p.Initial = q.Unconfirmed
				m.data.Protected[uid] = p
				m.wallet(uid)
				_ = m.persist()
			}
			m.mu.Unlock()
		}
		for _, r := range list {
			if q.Remaining(r.Authority.Permit.GrantID, restricted) == 0 {
				slog.Info("allowance reached", "at_ms", m.Clock(), "user", uid, "unconfirmed_bytes", q.Unconfirmed, "protected", restricted)
				m.halt(r, "balance_protection")
				if !restricted && g.Notify != nil {
					g.Notify()
				}
			}
		}
	}
}
func (g *Guard) Run(ctx context.Context) {
	// Expiration timers are independent from both the engine sample and the HTTP queue.
	t := time.NewTicker(protectionTick)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			g.reportRecovery()
		case <-g.events():
		}
		g.Manager.CheckExpiry()
		g.Check()
	}
}

// QuiesceTimers runs after command and sampling workers have joined. Drain
// callbacks already inside the engine before its kernel backend is closed.
func (m *Manager) QuiesceTimers() {
	m.alarmGate.Lock()
	defer m.alarmGate.Unlock()
	m.stopping = true
	m.timers.Range(func(k, v any) bool { v.(*time.Timer).Stop(); return true })
}
