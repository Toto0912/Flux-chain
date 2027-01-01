package authority

import (
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"sync"
)

// Only the last attempt and last successful checkpoint are durable. A
// rejected batch is not a new predecessor. No chain of old manifests.
type History struct {
	Current    wire.Manifest
	Commit     int64
	Confirmed  bool
	Rejected   *wire.Boundary `json:",omitempty"`
	Difference string         `json:",omitempty"`
	Highest    int64
	Cursor     string `json:",omitempty"`
}

type historyPages struct {
	sync.Mutex
	wire.Assembly
}

func (h History) checkpoint() *wire.Checkpoint {
	if h.Commit == 0 {
		return nil
	}
	return &wire.Checkpoint{Boundary: h.Current.Boundary, Commit: h.Commit}
}
func (h History) valid(s wire.Site, version int64) bool {
	if h.Highest < 0 || h.Commit < 0 || h.Commit > version {
		return false
	}
	if h.Commit == 0 {
		if h.Current.BatchNo != 0 || h.Current.Through != 0 || h.Current.Digest != "" || len(h.Current.Keep) > 0 || h.Confirmed || h.Cursor != "" {
			return false
		}
	} else if !h.Current.Valid() || h.Current.Site != s || h.Current.Through > h.Highest {
		return false
	}
	if b := h.Rejected; b != nil {
		return b.Valid() && b.Site == s && b.BatchNo > h.Current.BatchNo && b.Previous == h.Current.Digest && h.Difference != "" && (h.Commit == 0 || h.Confirmed)
	}
	return h.Difference == ""
}
func (h History) reply(s wire.Site, result string) wire.ReclaimReceipt {
	return wire.ReclaimReceipt{Site: s, Result: result, Applied: h.checkpoint(), Highest: h.Highest, Confirmed: h.Confirmed, Rejected: h.Rejected, Difference: h.Difference}
}

// Every state-changing path registers its use before looking at results
// or inspecting an engine. Never hold the journal mutex during engine I/O.
func (m *Manager) enter(sid string, r wire.Applied) (func(), wire.Applied, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if sid == "" || sid != m.sid || !r.Step.Root.Valid() || r.Step.IntentDigest != wire.IntentID(r.Step.OpID, r.Scope) || r.Scope.Object.Site != m.data.Site || (m.disk.failed && r.Step.Action != "restrict") || m.disk.run.Sealed {
		return nil, r, wire.ErrRestricted
	}
	h := m.data.History
	switch h.Current.Check(r.Scope, r.Step, m.Clock()) {
	case wire.Closed:
		r.Result = wire.OperationClosed
		r.Closed = h.checkpoint()
		return nil, r, nil
	case wire.ReceiptOnly:
		// A proof may be read. It is never a fresh permission to run.
		x, ok, err := m.data.Steps.Find(r.Scope, r.Step)
		if err != nil {
			return nil, r, err
		}
		if ok && (x.Result == "DONE" || x.Result == "BLOCKED" || x.Result == "REJECTED") {
			return nil, x, nil
		}
		return nil, r, wire.ErrReconcile
	}
	if m.executing == nil {
		m.executing = map[*wire.Applied]bool{}
	}
	m.executing[&r] = true
	return func() { m.mu.Lock(); delete(m.executing, &r); m.mu.Unlock() }, r, nil
}

func (m *Manager) canCollect(sid string, revision int64, site wire.Site) bool {
	return sid != "" && sid == m.sid && site == m.data.Site && !m.disk.failed && !m.disk.run.Sealed && m.gate.CanSend(wire.ReclaimKind, "", revision, wire.Features())
}
func (m *Manager) setHistory(v History, result string) (wire.ReclaimReceipt, error) {
	before := m.data.History
	m.data.History = v
	m.changed.history = true
	if err := m.persist(); err != nil {
		m.data.History = before
		return wire.ReclaimReceipt{}, err
	}
	return v.reply(m.data.Site, result), nil
}

// Session-local assembly and hashing run outside the journal lock. Check
// the gate, old checkpoint and all references again at the commit point.
func (m *Manager) Reclaim(sid string, revision int64, q wire.ReclaimAuthority) (wire.ReclaimReceipt, error) {
	empty := wire.ReclaimReceipt{Site: q.Site}
	if !q.Valid() {
		return empty, wire.ErrInvalid
	}
	m.mu.Lock()
	if !m.canCollect(sid, revision, q.Site) {
		m.mu.Unlock()
		return empty, wire.ErrRestricted
	}
	m.sweepSession = sid
	h := m.data.History
	if q.Action == "query" {
		status := h.reply(q.Site, "PROGRESS")
		// Only forgetResource can release the last restriction after all
		// generations close. Report the durable result under that same lock.
		if h.Confirmed && h.Commit > 0 {
			for _, owner := range q.CheckOwners {
				k := owner.Key()
				_, guarded := m.data.Floors[k]
				_, managed := m.data.Modes[k]
				if !guarded && !managed {
					status.ReleasedOwners = append(status.ReleasedOwners, owner)
				}
			}
		}
		m.mu.Unlock()
		return status, nil
	}
	if q.Action == "confirm" {
		defer m.mu.Unlock()
		if c := h.checkpoint(); c == nil || *c != *q.Confirm {
			return h.reply(q.Site, "PROGRESS"), nil
		}
		if h.Confirmed {
			return h.reply(q.Site, wire.Committed), nil
		}
		h.Confirmed = true
		h.Cursor = "#"
		return m.setHistory(h, wire.Committed)
	}
	pages := m.assembly
	m.mu.Unlock()
	if pages == nil {
		return empty, wire.ErrRestricted
	}
	pages.Lock()
	defer pages.Unlock()
	v, e := pages.Add(sid, q)
	if e != nil {
		return empty, e
	}
	extends := v != nil && v.Extends(h.Current)
	m.mu.Lock()
	defer m.mu.Unlock()
	if pages != m.assembly || !m.canCollect(sid, revision, q.Site) {
		return empty, wire.ErrRestricted
	}
	if v == nil {
		empty.Result = "PART"
		empty.Part = q.Part
		empty.PageDigest = q.PageDigest
		return empty, nil
	}
	if h.Commit != m.data.History.Commit {
		return empty, wire.ErrReconcile
	}
	h = m.data.History
	if b := h.Rejected; b != nil && v.BatchNo == b.BatchNo {
		if v.Boundary != *b {
			return empty, wire.ErrConflict
		}
		return h.reply(q.Site, wire.NeedsRecheck), nil
	}
	if v.BatchNo == h.Current.BatchNo {
		if v.Boundary != h.Current.Boundary {
			return empty, wire.ErrConflict
		}
		return h.reply(q.Site, wire.Committed), nil
	}
	if v.BatchNo < h.Current.BatchNo || h.Rejected != nil && v.BatchNo < h.Rejected.BatchNo {
		return h.reply(q.Site, "PROGRESS"), nil
	}
	if !extends {
		return empty, wire.ErrConflict
	}
	if h.Commit != 0 && !h.Confirmed || m.urgent.Load() != 0 {
		return empty, wire.ErrReconcile
	}
	for x := range m.executing {
		if v.Check(x.Scope, x.Step, m.Clock()) != wire.Executable ||
			((x.Step.Action == wire.Online || x.Step.Action == wire.Autonomous || x.Step.Action == wire.Candidate) && !v.AllowsUntil(x.Scope, x.Step, 0)) {
			return empty, wire.ErrReconcile
		}
	}
	if diff := m.differenceLocked(*v); diff != "" {
		h.Difference = diff
		h.Rejected = &v.Boundary
		return m.setHistory(h, wire.NeedsRecheck)
	}
	if m.urgent.Load() != 0 {
		return empty, wire.ErrReconcile
	}
	h = History{Current: *v, Commit: m.data.Version + 1, Highest: max(h.Highest, v.Through)}
	return m.setHistory(h, wire.Committed)
}

func (m *Manager) Progress() wire.ReclaimReceipt {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.data.History.reply(m.data.Site, "PROGRESS")
}
