package authority

import (
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Toto0912/Flux-chain/shared/decision"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// Adapter may inspect an existing listener or update a timer, but must not
// treat an RPC reply as evidence of a bound port. Call fence again at the
// last write boundary to reject an intervening stop or session change.
type Adapter interface {
	ReadBack(wire.Authority) bool
	Install(wire.Authority, wire.Wallet, int64, func() bool) (string, error)
	Stop(wire.Restriction) (string, error)
}
type Manager struct {
	changed             changes
	policyMu            sync.RWMutex
	KernelChanged       bool
	aligned             atomic.Value
	lastSample          atomic.Int64
	Guard               *Guard
	timers, failedStops sync.Map
	alarmGate           sync.RWMutex
	stopping            bool
	mu                  sync.Mutex
	disk                *Disk
	data                Snapshot
	sid                 string
	gate                wire.AdmissionScope
	assembly            *historyPages
	urgent              atomic.Int32
	executing           map[*wire.Applied]bool
	pages               map[string]*wire.Pages
	Clock               func() int64
	Adapter             Adapter
	// Serialise conflicts, not independent resources or network round trips.
	locksMu      sync.Mutex
	locks        map[string]*memberLock
	sweepSession string
	sweepBacklog int
	sweepErrors  int
}

func New(d *Disk, s Snapshot, adapter Adapter) *Manager {
	now := time.Now()
	base := Clock{At: now, Upper: now.UnixMilli(), Floor: s.LastTime}
	var clockMu sync.Mutex
	m := &Manager{disk: d, data: s, Adapter: adapter}
	if v := s.Measured; v != nil {
		m.aligned.Store(Clock{At: now, Lower: now.UnixMilli() + min(0, v.LowOffset), Upper: v.upper(now.UnixMilli())})
	}
	m.Clock = func() int64 {
		clockMu.Lock()
		defer clockMu.Unlock()
		stamp := time.Now()
		v := base.Now(stamp)
		if a, ok := m.aligned.Load().(Clock); ok {
			v = max(v, a.Now(stamp))
		}
		base.Floor = v
		return v
	}
	return m
}
func (m *Manager) Session(sid string, site wire.Site) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if site != m.data.Site || sid == "" {
		return wire.ErrInvalid
	}
	m.assembly = &historyPages{}
	m.sweepSession = ""
	m.sid = sid
	m.gate = wire.AdmissionScope{State: "RECONCILING", Revision: 1, ModeEpoch: max(1, m.data.ModeEpoch)}
	m.pages = map[string]*wire.Pages{}
	return nil
}
func (m *Manager) Disconnect(sid string) {
	m.mu.Lock()
	affected := m.sid == sid && sid != ""
	if affected {
		m.sid = ""
		m.gate = wire.AdmissionScope{}
		m.pages = nil
		m.assembly = nil
		m.sweepSession = ""
	}
	m.mu.Unlock()
	if affected && m.Guard != nil {
		m.protect(0, 0, "control")
		m.Guard.Kick()
	}
}
func (m *Manager) Allows(sid, scope, action string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return sid != "" && m.sid == sid && m.gate.Allows(scope, action, wire.Features())
}
func (m *Manager) Live(scope wire.Scope, restart bool) (decision.Record, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r := m.data.Records[scope.Key()]
	return r, !m.disk.failed && !m.disk.run.Sealed && m.modeAllows(r.Authority) && r.Authority.Scope == scope && r.Eligible(m.Clock(), m.data.Floors[scope.Owner.Key()], restart)
}

// Count holders and waiters before releasing the index lock. The index
// lock itself never waits for engine work or for the manager lock.
type memberLock struct {
	sync.Mutex
	refs int
}

func (m *Manager) lock(scope wire.Scope) func() {
	k := scope.Object.Key()
	m.locksMu.Lock()
	if m.locks == nil {
		m.locks = map[string]*memberLock{}
	}
	l := m.locks[k]
	if l == nil {
		l = &memberLock{}
		m.locks[k] = l
	}
	l.refs++
	m.locksMu.Unlock()
	l.Lock()
	return func() {
		l.Unlock()
		m.locksMu.Lock()
		l.refs--
		if l.refs == 0 {
			delete(m.locks, k)
		}
		m.locksMu.Unlock()
	}
}

func (m *Manager) occupied(s wire.Scope) bool {
	m.locksMu.Lock()
	defer m.locksMu.Unlock()
	return m.locks[s.Object.Key()] != nil
}

func (m *Manager) start(sid string, x wire.SyncAuthority) (*wire.SyncAuthority, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sid == "" || m.sid != sid || m.data.Site != x.Site || m.disk.failed || m.disk.run.Sealed {
		return nil, wire.ErrRestricted
	}
	key := x.Page.BatchID
	if m.pages[key] == nil {
		if len(m.pages) >= 64 {
			return nil, wire.ErrReconcile
		}
		m.pages[key] = &wire.Pages{}
	}
	full, e := m.pages[key].Add(x)
	if e != nil || full != nil {
		delete(m.pages, key)
	}
	if e != nil || full == nil {
		return nil, e
	}
	if full.Policy != nil || full.Operation != nil {
		return full, nil
	}
	if g := full.Gate; g != nil {
		if err := m.gate.Next(*g); err != nil {
			return nil, err
		}
		if g.ModeEpoch < m.data.ModeEpoch {
			return nil, wire.ErrRestricted
		}
		if len(full.Items) > 0 || full.Wallet != nil {
			return nil, wire.ErrInvalid
		}
		if g.ModeEpoch > m.data.ModeEpoch {
			m.data.ModeEpoch = g.ModeEpoch
			if e = m.persist(); e != nil {
				return nil, e
			}
		}
		m.gate = *g
	} else if w := full.Wallet; w != nil {
		uid := w.UserBalance.Period.SubjectID
		old := m.data.Wallets[uid]
		var required []wire.StreamKey
		for _, a := range full.Items {
			if a.Permit.UserID != uid || a.Scope.Object.Site != full.Site {
				return nil, wire.ErrInvalid
			}
			if m.data.History.Current.Check(a.Scope, a.Step, m.Clock()) != wire.Executable {
				continue
			}
			for _, b := range a.Meters {
				required = append(required, b.Stream)
			}
		}
		if !decision.ValidReplacement(old, *w, required) {
			return full, errRefreshWallet
		}
	} else {
		return nil, wire.ErrInvalid
	}
	return full, nil
}

var errRefreshWallet = fmt.Errorf("%w: wallet superseded", wire.ErrReconcile)

// A reply lost after installation is recovered from its durable step. Never
// reissue an activation or an ambiguous step as a fresh authorization.
func (m *Manager) staleWallet(sid string, a wire.Authority) wire.Applied {
	r := wire.Applied{Scope: a.Scope, Step: a.Step, Result: "UNCONFIRMED", Reason: wire.ErrReconcile.Error()}
	leave, result, err := m.enter(sid, wire.Applied{Scope: a.Scope, Step: a.Step})
	if leave == nil {
		if err == nil {
			return result
		}
		return r
	}
	defer leave()
	release := m.lock(a.Scope)
	defer release()
	m.mu.Lock()
	defer m.mu.Unlock()
	if sid != m.sid || sid == "" || m.disk.failed || m.disk.run.Sealed {
		return r
	}
	old, ok, e := m.data.Steps.Find(a.Scope, a.Step)
	if e != nil {
		return r
	}
	if ok {
		live := m.data.Records[a.Scope.Key()]
		if old.Result == "APPLIED" && live.Authority.Step == old.Step && live.Eligible(m.Clock(), m.data.Floors[a.Scope.Owner.Key()], false) {
			old.AppliedUntil = min(old.AppliedUntil, live.UntilAt(0))
			return old
		}
		if old.Result == "UNCONFIRMED" && old.Reason == "wallet_obsolete" {
			return old
		}
		// A reboot can interrupt a batch after some renewals reached
		// durable success and while another still had only an intent.
		// Resolve the original step under its generation lock. Never
		// report a prior successful receipt as a live authorization.
		checker, checkable := m.Adapter.(interface{ RestartFenced(wire.Authority) bool })
		if !checkable || !recoveredRenewal(live, a, old) {
			return r
		}
		m.mu.Unlock()
		stopped := checker.RestartFenced(a)
		m.mu.Lock()
		current := m.data.Records[a.Scope.Key()]
		if !stopped || sid != m.sid || m.disk.failed || m.disk.run.Sealed || !recoveredRenewal(current, a, old) {
			return r
		}
		r.Reason = "wallet_obsolete"
		// Keep an applied step as historical evidence. Its exact revision
		// cannot restart a stopped record. Tombstone an interrupted step
		// before consenting to the panel's new wallet and higher revision.
		if old.Result == "PENDING" && (m.remember(r) != nil || m.persist() != nil) {
			r.Reason = wire.ErrReconcile.Error()
		}
	} else if a.Permit.Mode == wire.Candidate {
		// Consent to superseding exactly this never-executed command.
		// Keep a tombstone so even a delayed original cannot be started.
		if live, exists := m.data.Records[a.Scope.Key()]; exists && live.Authority.Step.OpID == a.Step.OpID {
			return r
		}
		r.Reason = "wallet_obsolete"
		if m.remember(r) != nil || m.persist() != nil {
			r.Reason = wire.ErrReconcile.Error()
		}
	} else if a.Permit.Committed {
		r.Reason = "wallet_obsolete"
	}
	return r
}

// Only a renewal with unchanged identity and accounting can be retired
// this way. Preparation, candidate activation, drain, and explicit stops
// require their own decisions and evidence.
func recoveredRenewal(live decision.Record, a wire.Authority, saved wire.Applied) bool {
	prev := live.Authority
	if !live.Stopped || live.StopReason != "recovered" || !prev.Permit.Committed || prev.Permit.Mode != a.Permit.Mode || a.Permit.DrainUntil != 0 ||
		!decision.SameGrant(prev, a) || !a.Step.Matches(a.Scope, a.Payload()) || a.Step.TargetRev != a.Permit.AuthorityRev {
		return false
	}
	return saved.Result == "PENDING" && a.Permit.AuthorityRev > prev.Permit.AuthorityRev ||
		saved.Result == "APPLIED" && prev.Step == a.Step && saved.AppliedRev == a.Permit.AuthorityRev
}

func (m *Manager) Sync(sid string, x wire.SyncAuthority) (wire.AuthorityReceipt, error) {
	out := wire.AuthorityReceipt{Site: x.Site, BatchID: x.Page.BatchID, SyncRev: x.Page.SyncRev}
	if !x.Bound() {
		return out, wire.ErrInvalid
	}
	full, err := m.start(sid, x)
	if full == nil {
		return out, err
	}
	if full.Policy != nil {
		if e := m.ApplyPolicy(sid, *full.Policy); e != nil {
			return out, e
		}
		out.Policy = full.Policy
		out.Complete = true
		return out, nil
	}
	if full.Operation != nil {
		v, e := m.execute(sid, *full.Operation)
		if e != nil {
			return out, e
		}
		out.Items = []wire.Applied{v}
		out.Complete = true
		return out, nil
	}
	if w := full.Wallet; err == nil && w != nil && m.Guard != nil {
		if p, frozen := m.Protection(w.UserBalance.Period.SubjectID); frozen && !m.Guard.caughtUp(*w, p, m.Clock()) {
			err = errRefreshWallet
		}
	}
	for _, a := range full.Items {
		var r wire.Applied
		e := err
		if e == nil {
			r, e = m.apply(sid, a, *full.Wallet, full.Page.Full)
		}
		if e == errRefreshWallet {
			r = m.staleWallet(sid, a)
		} else if e != nil {
			r = wire.Applied{Scope: a.Scope, Step: a.Step, Result: "UNCONFIRMED", Reason: e.Error()}
		}
		out.Items = append(out.Items, r)
	}
	if w := full.Wallet; w != nil && len(full.Items) > 0 && m.Guard != nil && m.Guard.Book != nil {
		all := true
		for _, v := range out.Items {
			if v.Result != "APPLIED" {
				all = false
				break
			}
		}
		if all {
			m.mu.Lock()
			current := m.data.Wallets[w.UserBalance.Period.SubjectID].SnapshotID
			m.mu.Unlock()
			if current == w.SnapshotID && m.Guard.Book.FinalCovered(*w) {
				out.FinalCoverage = current
			}
		}
	}
	out.Complete = true
	return out, nil
}
func (m *Manager) apply(sid string, a wire.Authority, w wire.Wallet, full bool) (wire.Applied, error) {
	m.policyMu.RLock()
	defer m.policyMu.RUnlock()
	r := wire.Applied{Scope: a.Scope, Step: a.Step, Result: "PENDING"}
	if !a.Step.Matches(a.Scope, a.Payload()) || a.Permit.Mode != a.Step.Action {
		return r, wire.ErrInvalid
	}
	leave, res, gateErr := m.enter(sid, r)
	if leave == nil {
		return res, gateErr
	}
	defer leave()
	if e := a.Validate(w); e != nil {
		return r, e
	}
	release := m.lock(a.Scope)
	defer release()
	owner, key, uid := a.Scope.Owner.Key(), a.Scope.Key(), a.Permit.UserID
	action := a.Permit.Mode
	if action == wire.Candidate {
		action = "activate"
	}
	if m.Adapter == nil {
		return r, wire.ErrReconcile
	}
	// Potentially slow evidence collection happens without the state lock.
	verified := m.Adapter.ReadBack(a)
	protected, wasProtected := m.Protection(uid)
	if !m.Guard.CanApply(a, w, m.Clock()) {
		if wasProtected {
			return r, errRefreshWallet
		}
		return r, wire.ErrReconcile
	}
	m.mu.Lock()
	if p := m.data.Policy; p != nil {
		if a.Permit.PolicyRev < p.Revision {
			m.mu.Unlock()
			return r, errRefreshWallet
		}
		if a.Permit.PolicyRev != p.Revision || a.Permit.BaseAt <= 0 || a.Permit.BaseAt > a.Permit.IssuedAt || w.OfflineCapBytes != p.Cap() {
			m.mu.Unlock()
			return r, wire.ErrReconcile
		}
	}
	if current, ok := m.data.Protected[uid]; ok != wasProtected || current != protected {
		m.mu.Unlock()
		return r, wire.ErrReconcile
	}
	if sid != "" && sid == m.sid && m.gate.Allows(owner, action, wire.Features()) {
		m.adoptMode(a, full)
	}
	next, err := decision.Accept(m.data.Records[key], m.data.Floors[owner], a, w, decision.Approval{
		Now: m.Clock(), Full: full, Ready: sid != "" && sid == m.sid && m.modeAllows(a) && m.gate.Allows(owner, action, wire.Features()), ReadBack: verified, Reconciled: verified,
	})
	if err != nil {
		m.mu.Unlock()
		return r, err
	}
	if p := m.data.Policy; p != nil {
		next.Until = min(next.Until, a.Permit.BaseAt+p.Duration())
	}
	if !m.data.History.Current.AllowsUntil(a.Scope, a.Step, next.UntilAt(0)) || m.Clock() >= stopAt(next, w) {
		m.mu.Unlock()
		return r, wire.ErrRestricted
	}
	prev, known, err := m.data.Steps.Find(a.Scope, a.Step)
	if err != nil {
		m.mu.Unlock()
		return r, err
	}
	if known && (prev.Result == "APPLIED" || prev.Result == "UNCONFIRMED" && prev.Reason == "wallet_obsolete") {
		m.mu.Unlock()
		return prev, nil
	}
	if known {
		p := m.data.Pending[a.Step.CommandID]
		if !m.pendingStep(a.Scope, a.Step) || p.Grant == nil || p.Grant.Step != a.Step || p.Grant.Scope != a.Scope || p.Until <= 0 {
			m.mu.Unlock()
			return r, wire.ErrReconcile
		}
		next.Until = min(next.Until, p.Until)
		if m.Clock() >= stopAt(next, w) {
			m.mu.Unlock()
			return r, wire.ErrRestricted
		}
	}
	if !decision.ValidReplacement(m.data.Wallets[uid], w, nil) {
		m.mu.Unlock()
		return r, errRefreshWallet
	}
	if a.Scope.Owner.OwnerKind == "chain" && a.Permit.Mode == wire.Candidate {
		if old, ok := m.data.Records[key]; ok && old.Authority.Scope.PathRev != a.Scope.PathRev {
			p := m.data.Bundles[key]
			// A retry after the intent write must use exactly the same staged
			// configuration. A delayed different route cannot replace it.
			if p.Command.Scope != a.Scope || p.Command.Step.OpID != a.Step.OpID {
				if p.Staged == nil || p.Staged.Route == nil || p.Staged.Scope != a.Scope || p.Staged.Step.OpID != a.Step.OpID || !p.Staged.Route.Restore && p.Staged.Route.From != old.Authority.Scope || p.Retired || p.Hold != "" || p.DrainUntil != 0 {
					m.mu.Unlock()
					return r, wire.ErrReconcile
				}
				if p.Published == nil {
					prior := p.Command
					p.Published = &prior
				}
				p.Command = *p.Staged
				p.Staged = nil
				m.data.Bundles[key] = p
				m.resource(key)
			}
			// A crash after the write cannot restore the former long permission
			// over the candidate's configuration. Limit the live predecessor too.
			old.Until = min(old.Until, next.Until)
			m.data.Records[key] = old
			m.resource(key)
		}
	}
	if err = m.begin(r, Attempt{Grant: &a, Until: next.Until}); err == nil {
		// The checked wallet already covers the new streams. Publish its
		// cursors before the adapter registers them. Installation still
		// needs a live fence and read-back before committing the permit.
		if v := m.data.Modes[owner]; v.Epoch > 0 && v.Active == "" && a.Permit.Committed {
			v.Active = a.Permit.Mode
			m.data.Modes[owner] = v
			m.owner(owner)
		}
		m.data.Wallets[uid] = w
		m.wallet(uid)
		err = m.persist()
	}
	m.mu.Unlock()
	if err != nil {
		return r, err
	}
	fence := func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.pendingStep(a.Scope, a.Step) && m.allowed(sid, next, owner, action) && m.data.Protected[uid] == protected
	}
	if !fence() {
		if !known && a.Permit.Committed {
			m.rejectPending(r)
		}
		return r, wire.ErrRestricted
	}
	proof, err := m.Adapter.Install(a, w, next.Until, fence)
	if err != nil || proof == "" {
		// A disconnect can cancel a renewal inside the adapter, before
		// it writes anything. Resolve only this new attempt, and only
		// after the adapter proves the previous grant is still in force.
		if verified && !known && (err == wire.ErrRestricted || err == wire.ErrReconcile) {
			m.retainOnDisconnect(sid, next, w, r)
		}
		return r, wire.ErrReconcile
	}
	if a.Scope.Object.Engine == "nftables" {
		obs, ok := m.Adapter.(kernelObserver)
		if !ok {
			return r, wire.ErrReconcile
		}
		kr, e := obs.KernelEvidence(a.Scope)
		if e != nil {
			return r, e
		}
		kr.LeaseUntil = min(kr.LeaseUntil, next.Until)
		r.Details = &wire.ResourceProof{Kernel: kr}
	}
	m.mu.Lock()
	if !m.pendingStep(a.Scope, a.Step) || !m.allowed(sid, next, owner, action) || m.data.Protected[uid] != protected || !decision.ValidReplacement(m.data.Wallets[uid], w, nil) {
		m.mu.Unlock()
		if verified && m.retainOnDisconnect(sid, next, w, r) {
			return r, wire.ErrReconcile
		}
		m.stopUnconfirmed(next, "approval changed")
		return r, wire.ErrRestricted
	}
	r.Proof = proof
	r.Result = "APPLIED"
	r.AppliedRev = a.Permit.AuthorityRev
	r.AppliedUntil = next.Until
	r.BaseAt = a.Permit.BaseAt
	prevRecord := m.data.Records[key]
	next.Renewal = !prevRecord.Stopped && !prevRecord.Expired && decision.Renewal(prevRecord.Authority, a)
	m.data.Records[key] = next
	m.resource(key)
	if a.Permit.Committed {
		if p, found := m.data.Bundles[key]; found && p.Published != nil {
			p.Published = nil
			m.data.Bundles[key] = p
			m.resource(key)
		}
	}
	delete(m.data.Protected, uid)
	m.wallet(uid)
	delete(m.data.CapCeilings, uid)
	m.wallet(uid)
	if err = m.remember(r); err == nil {
		m.success(a, r)
		err = m.persist()
	}
	m.mu.Unlock()
	if err != nil {
		m.stopUnconfirmed(next, "persistence")
		return r, err
	}
	if wasProtected {
		slog.Info("protection cleared", "at_ms", m.Clock(), "user", uid, "since_ms", protected.Since)
	}
	if m.Guard != nil {
		m.arm(next)
		if e := m.Guard.Book.Cover(w); e != nil {
			go m.halt(next, "checkpoint")
			return r, e
		}
	}
	return r, nil
}

// The caller holds the resource lock. Only a command known not to have
// installed a new permit can be replaced after reconnect. Leaving a
// PENDING step would force the panel to retry a pre-disconnect wallet
// forever. A never-applied confirmation must not become valid later.
func (m *Manager) rejectPending(r wire.Applied) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.disk.failed || m.disk.run.Sealed {
		return
	}
	r.Result, r.Reason, r.Details = "UNCONFIRMED", "wallet_obsolete", nil
	if m.remember(r) == nil {
		_ = m.persist()
	}
}

// The caller still holds the generation lock. Read the original cutoff
// under the state lock, then check both the runtime and the actual limit
// without blocking other resources. Never acknowledge the attempted grant.
func (m *Manager) retainOnDisconnect(sid string, next decision.Record, w wire.Wallet, r wire.Applied) bool {
	m.mu.Lock()
	old := m.data.Records[r.Scope.Key()]
	retain := m.sid != sid && m.keepExisting(old, next, w)
	end := stopAt(old, w)
	m.mu.Unlock()
	if !retain {
		return false
	}
	k, ok := m.Adapter.(interface {
		Retain(wire.Authority, wire.Step, int64) bool
	})
	if !ok || !k.Retain(old.Authority, r.Step, end) {
		return false
	}
	m.rejectPending(r)
	return true
}

// keepExisting runs with the per-generation lock and m.mu held. A lost
// connection during read-back must not fence a still-valid unchanged
// predecessor, or extend it using the unconfirmed request.
func (m *Manager) keepExisting(prev, next decision.Record, w wire.Wallet) bool {
	p, a := prev.Authority, next.Authority
	if !decision.SameGrant(p, a) {
		return false
	}
	at := m.Clock()
	return !m.disk.failed && !m.disk.run.Sealed && m.modeAllows(p) && m.canStart(p) &&
		prev.Eligible(at, m.data.Floors[p.Scope.Owner.Key()], false) && stopAt(prev, w) > at && stopAt(next, w) >= stopAt(prev, w)
}
func (m *Manager) allowed(sid string, r decision.Record, owner, action string) bool {
	return m.canStart(r.Authority) && !m.disk.failed && !m.disk.run.Sealed && sid == m.sid && sid != "" && m.modeAllows(r.Authority) &&
		m.gate.Allows(owner, action, wire.Features()) && r.Eligible(m.Clock(), m.data.Floors[owner], false)
}

func (m *Manager) Restrict(sid string, b wire.RestrictAuthority) (wire.AuthorityReceipt, error) {
	out := wire.AuthorityReceipt{Site: b.Site, Complete: true}
	if !b.Bound() || len(b.Items) == 0 {
		return out, wire.ErrInvalid
	}
	for _, x := range b.Items {
		r, e := m.restrict(sid, b.Site, x)
		if e != nil {
			r = wire.Applied{Scope: x.Scope, Step: x.Step, Result: "UNCONFIRMED", Reason: e.Error()}
		}
		out.Items = append(out.Items, r)
	}
	return out, nil
}
func (m *Manager) restrict(sid string, site wire.Site, x wire.Restriction) (wire.Applied, error) {
	r := wire.Applied{Scope: x.Scope, Step: x.Step, Result: "PENDING"}
	if !x.Valid() || site != x.Scope.Object.Site || x.Step.Action != "restrict" {
		return r, wire.ErrInvalid
	}
	m.urgent.Add(1)
	defer m.urgent.Add(-1)
	leave, res, gateErr := m.enter(sid, r)
	if leave == nil {
		return res, gateErr
	}
	defer leave()
	m.mu.Lock()
	if sid == "" || sid != m.sid || site != m.data.Site || !x.Valid() || x.Scope.Object.Site != site {
		m.mu.Unlock()
		return r, wire.ErrInvalid
	}
	before, known, e := m.data.Steps.Find(x.Scope, x.Step)
	if e != nil {
		m.mu.Unlock()
		return r, e
	}
	// A failure in another, already running write cannot consume this
	// verified request to close a generation. Never acknowledge it without
	// durable evidence. A prior attempt already owns any physical retry.
	if m.disk.run.Sealed || (m.disk.failed && (m.data.Restrictions[x.Scope.Key()] == x || known && before.Result == "BLOCKED")) {
		m.mu.Unlock()
		return r, wire.ErrReconcile
	}
	if known && before.Result == "BLOCKED" {
		m.mu.Unlock()
		return before, nil
	}
	k := x.Scope.Owner.Key()
	old := m.data.Floors[k]
	key := x.Scope.Key()
	if r, ok := m.data.Restrictions[key]; ok && r.DenyRev == x.DenyRev && r != x {
		m.mu.Unlock()
		return wire.Applied{}, wire.ErrConflict
	}
	if v, ok := m.data.Records[key]; ok && v.Authority.Permit.AuthorityRev >= x.DenyRev {
		m.mu.Unlock()
		return wire.Applied{}, wire.ErrRestricted
	}
	if x.DenyRev < old.DeniedThrough || x.ModeEpoch < max(m.data.ModeEpoch, old.ModeEpoch) || x.Scope.PolicyEpoch < old.PolicyEpoch {
		m.mu.Unlock()
		return r, wire.ErrRestricted
	}
	if m.data.Restrictions == nil {
		m.data.Restrictions = map[string]wire.Restriction{}
	}
	m.data.Restrictions[key] = x
	m.resource(key)
	// Raise the in-memory floor before waiting for an in-flight operation.
	m.data.Floors[k] = decision.Floor{ModeEpoch: x.ModeEpoch, DeniedThrough: x.DenyRev, PolicyEpoch: x.Scope.PolicyEpoch}
	m.owner(k)
	for key, v := range m.data.Records {
		if v.Authority.Scope.Owner == x.Scope.Owner && !v.Eligible(m.Clock(), m.data.Floors[k], false) {
			v.Stopped = true
			m.data.Records[key] = v
			m.resource(key)
		}
	}
	if m.disk.failed {
		e = wire.ErrReconcile
	} else if e = m.remember(r); e == nil {
		e = m.persist()
	}
	preErr := e
	m.mu.Unlock()
	release := m.lock(x.Scope)
	defer release()
	var proof string
	if m.Adapter != nil {
		proof, e = m.Adapter.Stop(x)
	} else {
		e = wire.ErrReconcile
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if e != nil || proof == "" {
		cur, ok := m.data.Records[key]
		if !ok {
			cur.Authority = wire.Authority{Scope: x.Scope, Step: x.Step}
		}
		m.failedStops.Store(key, cur)
	} else {
		m.failedStops.Delete(key)
	}
	if preErr != nil {
		return wire.Applied{}, preErr
	}
	if e == nil && proof != "" {
		r.Proof = proof
		r.Result = "BLOCKED"
		r.AppliedRev = x.DenyRev
		if e = m.remember(r); e != nil {
			return r, e
		}
		if m.data.Restrictions[key] == x {
			if m.data.Stops == nil {
				m.data.Stops = make(map[string]wire.Applied)
			}
			m.data.Stops[key] = r
			m.resource(key)
		}
		// A crash may have left a grant in flight. Once this exact
		// generation is verified stopped at a higher revision, the
		// old grant can never run again. Persist both outcomes together
		// so it cannot obstruct a clean stop for independent users.
		for _, pending := range m.data.Steps.Results {
			if pending.Result != "PENDING" || pending.Scope.Owner != x.Scope.Owner || pending.Scope.Object != x.Scope.Object ||
				pending.Step.TargetRev >= x.DenyRev || pending.Scope.PolicyEpoch > x.Scope.PolicyEpoch ||
				m.data.History.Current.Check(pending.Scope, pending.Step, 0) != wire.Executable {
				continue
			}
			switch pending.Step.Action {
			case wire.Candidate, wire.Online, wire.Autonomous:
				stale := wire.Applied{Scope: pending.Scope, Step: pending.Step, Result: "UNCONFIRMED", Reason: "wallet_obsolete"}
				if e = m.remember(stale); e != nil {
					return wire.Applied{}, e
				}
			}
		}
	}
	if save := m.persist(); save != nil {
		return wire.Applied{}, save
	}
	if r.Result != "BLOCKED" {
		return r, wire.ErrReconcile
	}
	return r, nil
}

func (m *Manager) CanSend(c wire.CommandMessage) bool {
	// A queued plan from the previous writer has no current mode or
	// wallet proof. Only SyncAuthority may start or extend kernel service.
	// Raw preparation never removes a fence. Stops and reads stay usable.
	if c.Type == "NftActivatePlan" || c.Type == "NftRenewLease" {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return c.ControlSession == m.sid && m.sid != "" && m.gate.CanSend(c.Type, c.ScopeKey, c.GateRev, wire.Features())
}

// ReconnectFloor invalidates old admissions before the first report on
// this control session. It never acknowledges a stop on the panel's behalf.
func (m *Manager) ReconnectFloor(sid string, denied map[string]int64) error {
	if len(denied) == 0 {
		return nil
	}
	m.mu.Lock()
	if sid == "" || sid != m.sid || m.disk.failed || m.disk.run.Sealed {
		m.mu.Unlock()
		return wire.ErrReconcile
	}
	for k, rev := range denied {
		v := m.data.Floors[k]
		v.DeniedThrough = max(v.DeniedThrough, rev)
		m.data.Floors[k] = v
		m.owner(k)
	}
	var matches []decision.Record
	for _, r := range m.data.Records {
		if rev, ok := denied[r.Authority.Scope.Owner.Key()]; ok && r.Authority.Permit.AuthorityRev <= rev {
			matches = append(matches, r)
		}
	}
	e := m.persist()
	m.mu.Unlock()
	for _, r := range matches {
		m.halt(r, "reconnect_restricted")
	}
	return e
}
