package authority

import (
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"log/slog"
	"maps"
	"os"
)

// No sampling or network I/O under the manager lock. These are already
// measured, rated counters. Group by charge subject, including old tails.
func (m *Manager) Usage() []wire.MeterOverview {
	if m.Guard == nil {
		return nil
	}
	at, _ := m.MeterTime()
	if at <= 0 {
		return nil
	}
	m.mu.Lock()
	wallets := maps.Clone(m.data.Wallets)
	protected := maps.Clone(m.data.Protected)
	m.mu.Unlock()
	var pages []wire.MeterOverview
	for uid, w := range wallets {
		if len(w.Cursors) == 0 {
			continue
		}
		v, q, e := m.Guard.Book.Usage(w)
		row := wire.AccountSample{UserID: uid, Known: e == nil, Protected: protected[uid].Reason, Pending: v.Pending, Oldest: v.Oldest}
		if e == nil {
			q.TightenOffline(m.effectiveCap(uid, w.OfflineCapBytes))
			row.UserLimited = q.UserLimited
			row.UserLeft = q.User
			row.Unconfirmed = q.Unconfirmed
			row.OfflineLeft = q.Offline
			for id, c := range v.Charged {
				row.UserCharged += c
				if q.UserLimited || q.GrantLimited[id] {
					row.RestrictedCharged += c
				}
			}
		}
		put := func(id int64) {
			row.GrantID = id
			row.Charged = v.Charged[id]
			row.GrantLimited = q.GrantLimited[id]
			row.GrantLeft = q.Grants[id]
			if len(pages) == 0 || len(pages[len(pages)-1].Samples) >= wire.UsagePageSize {
				pages = append(pages, wire.MeterOverview{At: at})
			}
			p := &pages[len(pages)-1]
			p.Samples = append(p.Samples, row)
		}
		put(0)
		for _, g := range w.GrantBalances {
			put(g.Period.SubjectID)
		}
	}
	return pages
}

// One summary per maintenance interval, including while disconnected.
// Use the metering book; never collect counters a second time for logging.
func (m *Manager) LogActivity(confirmed, lastOK int64) {
	m.logStorage()
	if m.Guard != nil && m.Guard.Book != nil {
		h := m.Guard.Book.History()
		slog.Info("节点计量历史与存储", "open", h.Active, "terminal", h.Terminal, "gaps", h.Gaps,
			"origins", h.Origins, "origins_waiting", h.UnverifiedOrigins,
			"waiting_ack", h.WaitingACK, "waiting_wallet", h.WaitingWallet, "waiting_recovery", h.WaitingRecovery,
			"rates", h.Rates, "prices", h.Prices,
			"checkpoint_bytes", h.SnapshotBytes, "wal_bytes", h.WALBytes)
	}
	var active, blocked, unknown int
	var pending uint64
	var end, oldest int64
	for _, v := range m.records() {
		if v.Stopped || v.Expired {
			blocked++
			continue
		}
		active++
		end = wire.Earliest(end, v.UntilAt(0))
		o := v.Authority.Scope
		slog.Debug("local authority", "owner", o.Owner.OwnerKind, "id", o.Owner.OwnerID, "generation", o.Object.Generation, "until", v.UntilAt(0))
	}
	for _, part := range m.Usage() {
		for _, s := range part.Samples {
			if s.GrantID != 0 {
				continue
			}
			if !s.Known {
				unknown++
				continue
			}
			pending += s.Pending
			oldest = wire.Earliest(oldest, s.Oldest)
		}
	}
	if active+blocked+unknown > 0 || pending > 0 {
		slog.Info("local authority summary", "eligible_records", active, "stopped_records", blocked, "earliest_until", end, "unknown_accounts", unknown, "pending_bytes", pending, "oldest_due", oldest, "kernel_renewals", confirmed, "last_kernel_ok", lastOK)
	}
}

// One sample at the existing ten-minute interval, without a read transaction.
// Counts include retired keys awaiting a batch. Standby relations and the
// oldest hold are reported by the panel using its live dependency projection.
func (m *Manager) logStorage() {
	m.mu.Lock()
	d := m.disk
	if d.db == nil {
		m.mu.Unlock()
		return
	}
	s := d.db.Stats()
	site, h := m.data.Site, m.data.History
	failed, backlog, n := d.failed, m.sweepBacklog, m.sweepErrors
	path := d.path(StateFile)
	grants, configs, results, intents, wallets := len(m.data.Records), len(m.data.Bundles), len(m.data.Steps.Results), len(m.data.Steps.Intents), len(m.data.Wallets)
	waiting := 0
	for _, r := range m.data.Steps.Results {
		if r.Result == "PENDING" {
			waiting++
		}
	}
	m.mu.Unlock()
	var size int64 = -1
	if f, e := os.Stat(path); e == nil {
		size = f.Size()
	}
	slog.Info("节点授权历史与存储", "node", site.NodeID, "instance", site.InstanceID,
		"records", grants, "bundles", configs, "wallets", wallets, "results", results, "intents", intents,
		"pending", waiting, "through", h.Current.Through, "confirmed", h.Confirmed, "retained", len(h.Current.Keep), "backlog", backlog,
		"sweep_errors", n, "failed", failed, "file_bytes", size, "free_pages", s.FreePageN, "pending_pages", s.PendingPageN)
}
