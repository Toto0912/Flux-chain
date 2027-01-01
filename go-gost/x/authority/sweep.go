package authority

import (
	"context"
	"log/slog"
	"slices"
	"strconv"
	"time"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

const sweepLimit = 32

// Sweep is a separate background writer. In particular it does not run
// inside the confirm RPC, the usage collector or the expiration watchdog.
func (m *Manager) Collect(ctx context.Context) {
	timer := time.NewTicker(2 * time.Second)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			n, e := m.sweep()
			if e != nil {
				m.mu.Lock()
				site := m.data.Site
				m.mu.Unlock()
				slog.Warn("节点授权历史清理等待存储核实", "node", site.NodeID, "instance", site.InstanceID, "class", "storage")
			}
			if n > 0 {
				slog.Debug("节点已回收授权记录", "count", n)
			}
		}
	}
}
func (m *Manager) sweepable() bool {
	h := &m.data.History
	return m.sweepSession != "" && m.sweepSession == m.sid && m.gate.State == "READY" && h.Commit > 0 && h.Confirmed && h.Cursor != "" && !m.disk.failed && !m.disk.run.Sealed && m.urgent.Load() == 0
}

type garbage struct {
	ids        []string
	busy, tail bool
}

func (g *garbage) mark(kind, key string) {
	g.ids = append(g.ids, kind+key)
}

// Only a confirmed close of a generation, or a newer verifiable outcome
// for that generation, may make a control record redundant. No time-based
// eviction. Independent physical proofs live in Records/Restrictions.
func (m *Manager) candidates(unsettled map[int64]bool) garbage {
	var g garbage
	s := &m.data
	v := s.History.Current
	refs := referenced(v)
	hold := make(map[string]bool)
	used := make(map[int64]bool)
	blocked := make(map[string]bool)
	for x := range m.executing {
		blocked[x.Scope.Key()] = true
	}
	for _, x := range s.Steps.Results {
		key := x.Scope.Key()
		if x.Step.OpSeq > v.Through || !x.Step.Root.Valid() || v.Check(x.Scope, x.Step, 0) != wire.Closed {
			hold[key] = true
		}
	}
	for key, p := range s.Bundles {
		if p.Retired && !hold[key] && v.Check(p.Command.Scope, p.Command.Step, 0) == wire.Closed {
			_, failed := m.failedStops.Load(key)
			if failed || blocked[key] || m.occupied(p.Command.Scope) {
				g.busy = true
				blocked[key] = true
			}
		}
	}
	for id, x := range s.Steps.Results {
		key := x.Scope.Key()
		seq := x.Step.OpSeq
		drop := seq > 0 && seq <= v.Through && v.Check(x.Scope, x.Step, 0) == wire.Closed
		if !drop && seq > 0 && seq <= v.Through && x.Result == "UNCONFIRMED" && x.Reason == "wallet_obsolete" && (x.Step.Action == wire.Online || x.Step.Action == wire.Autonomous) && v.Check(x.Scope, x.Step, 0) == wire.Executable {
			if s.resolved(x) {
				drop = true
			} else {
				g.tail = true
			}
		}
		if x.Result == "PENDING" && !s.resolved(x) {
			drop = false
		}
		if !s.Bundles[key].Retired {
			span := s.Successes[key]
			if span.First == id || span.Latest == id || s.Records[key].Authority.Step.CommandID == id {
				drop = false
			}
		}
		if drop && !blocked[key] {
			g.mark("1", id)
			continue
		}
		if blocked[key] && drop {
			g.busy = true
		}
		refs.plans[x.Step.OpID] = true
		hold[key] = true
	}
	for op, r := range s.Steps.Roots {
		if r.Valid() && r.OpSeq <= v.Through && !refs.plans[op] {
			g.mark("2", op)
		}
	}
	for key, p := range s.Bundles {
		if !p.Retired || hold[key] || blocked[key] || v.Check(p.Command.Scope, p.Command.Step, 0) != wire.Closed {
			continue
		}
		if r := s.Records[key]; r.Authority.Step.Root.Valid() && v.Check(r.Authority.Scope, r.Authority.Step, 0) != wire.Closed {
			continue
		}
		if x := s.Restrictions[key]; x.Step.Root.Valid() && v.Check(x.Scope, x.Step, 0) != wire.Closed {
			continue
		}
		g.mark("3", key)
	}
	for _, r := range s.Records {
		used[r.Authority.Permit.UserID] = true
	}
	for _, p := range s.Pending {
		if p.Grant != nil {
			used[p.Grant.Permit.UserID] = true
		}
	}
	for _, p := range s.Bundles {
		for _, b := range p.Command.Meters {
			used[b.UserID] = true
		}
	}
	if len(m.executing) == 0 {
		for uid := range s.Wallets {
			if used[uid] {
				continue
			}
			if unsettled[uid] {
				g.tail = true
				continue
			}
			// Non-final meters (including gaps), a protection cap, or any live
			// owner retain their complete shared version and cursor set.
			if _, ok := s.Protected[uid]; ok {
				continue
			}
			if _, ok := s.CapCeilings[uid]; ok {
				continue
			}
			g.mark("4", strconv.FormatInt(uid, 10))
		}
	} else {
		g.busy = true
	}
	slices.Sort(g.ids)
	return g
}

// Once the last physical generation of an owner is gone, a prior denial
// is subsumed by the installation boundary. Preserve the floor of every
// surviving, pending or frozen owner, including a subsequently added peer.
func (m *Manager) forgetResource(key string) {
	s := &m.data
	owner := s.Bundles[key].Command.Scope.Owner
	m.disarm(key)
	delete(s.Bundles, key)
	delete(s.Successes, key)
	delete(s.Records, key)
	delete(s.Restrictions, key)
	delete(s.Stops, key)
	m.resource(key)
	k := owner.Key()
	if x := s.Modes[k]; x.Frozen || x.Prepared != "" {
		return
	}
	for _, v := range s.Bundles {
		if v.Command.Scope.Owner == owner {
			return
		}
	}
	for _, v := range s.Records {
		if v.Authority.Scope.Owner == owner {
			return
		}
	}
	for _, v := range s.Restrictions {
		if v.Scope.Owner == owner {
			return
		}
	}
	for _, v := range s.Steps.Results {
		if v.Scope.Owner == owner {
			return
		}
	}
	for v := range m.executing {
		if v.Scope.Owner == owner {
			return
		}
	}
	delete(s.Floors, k)
	delete(s.Modes, k)
	m.owner(k)
}

func (m *Manager) sweep() (int, error) {
	m.mu.Lock()
	if !m.sweepable() {
		m.mu.Unlock()
		return 0, nil
	}
	version := m.data.Version
	m.mu.Unlock()
	var unsettled map[int64]bool
	if m.Guard != nil && m.Guard.Book != nil {
		unsettled = m.Guard.Book.UnsettledUsers()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if version != m.data.Version || !m.sweepable() {
		return 0, nil
	}
	g := m.candidates(unsettled)
	if m.urgent.Load() != 0 {
		return 0, nil
	}
	h := &m.data.History
	n := 0
	more := false
	for _, id := range g.ids {
		if id <= h.Cursor {
			more = true
			continue
		}
		if n >= sweepLimit {
			more = true
			break
		}
		key := id[1:]
		switch id[0] {
		case '1':
			delete(m.data.Steps.Results, key)
			delete(m.data.Pending, key)
			touch(&m.changed.result, key)
		case '2':
			delete(m.data.Steps.Roots, key)
			delete(m.data.Steps.Intents, key)
			touch(&m.changed.intent, key)
		case '3':
			m.forgetResource(key)
			// Recheck newly unreferenced shared wallets in a later short write.
			g.busy = true
		case '4':
			user, _ := strconv.ParseInt(key, 10, 64)
			delete(m.data.Wallets, user)
			m.wallet(user)
		}
		n++
		h.Cursor = id
	}
	if !more {
		if g.busy || g.tail {
			if n == 0 && h.Cursor == "#" {
				return 0, nil
			}
			h.Cursor = "#"
		} else {
			h.Cursor = ""
		}
	} else if n == 0 {
		h.Cursor = "#"
	}
	m.changed.history = true
	m.sweepBacklog = len(g.ids) - n
	if err := m.persist(); err != nil {
		m.sweepErrors++
		return 0, err
	}
	return n, nil
}
