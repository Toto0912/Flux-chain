package permission

import (
	"context"
	"database/sql"
	"errors"
	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"log/slog"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

type Runner struct {
	coverage finalCoverage
	queried  sync.Map
	outgoing transmissions
	Reclaim  func(context.Context, string, wire.ReclaimAuthority) (wire.ReclaimReceipt, error)
	Normal   func() bool

	Replace                                         func(context.Context, Maintenance) error
	Opening                                         func(wire.Owner) bool
	scanned, authorizations, restrictions, failures atomic.Uint64
	inbox                                           sync.Map // node ID -> *inventoryCursor
	Kernel                                          func(string, wire.Scope, *wire.KernelRead, int64, int64)
	VerifyLimit                                     func(context.Context, *Target) error
	SyncPrices                                      bool
	DB                                              *store.DB
	Clock                                           func() int64
	Connected                                       func(int64) (wire.Site, string, bool)
	Send                                            func(context.Context, string, wire.SyncAuthority) (wire.AuthorityReceipt, error)
	Restrict                                        func(context.Context, string, wire.RestrictAuthority) (wire.AuthorityReceipt, error)
	Ready                                           func(context.Context, int64, string, ...string) error
	Enabled                                         func() bool
	OnError                                         func(error)
	mu                                              sync.Mutex
	busy                                            map[slot]bool
	group                                           sync.WaitGroup
}
type slot struct {
	node  int64
	block bool
}

func (r *Runner) now() int64 {
	if r.Clock != nil {
		return r.Clock()
	}
	return time.Now().UnixMilli()
}
func (r *Runner) report(e error) {
	if e != nil && !errors.Is(e, context.Canceled) && !errors.Is(e, sql.ErrNoRows) && !errors.Is(e, store.ErrConflict) && r.OnError != nil {
		r.failures.Add(1)
		r.OnError(e)
	}
}
func (r *Runner) due(ctx context.Context, block bool, at int64) ([]Work, error) {
	cmp := "<="
	if block {
		cmp = ">"
	}
	// Look up due work in deadline order. A retry never reserves capacity
	// while waiting on its timer. Restrict and grant have separate budgets.
	list, e := store.Rows(ctx, r.DB, `SELECT node_id,scope_kind,scope_id,sync_rev,deny_rev,applied_rev FROM node_authority_sync WHERE state='due' AND scope_kind IN ('forward','chain') AND due_at<=? AND deny_rev`+cmp+`applied_rev ORDER BY due_at,node_id,scope_kind,scope_id LIMIT 1024`, at)
	if e == nil && len(list) == 1024 {
		// MySQL 5.7 has no per-partition LIMIT. Only if the first page is
		// saturated, reserve the remaining worker slots for other due nodes.
		seen := map[int64]bool{}
		for _, row := range list {
			seen[row.I("node_id")] = true
		}
		if len(seen) < 8 {
			args := []any{at}
			for id := range seen {
				args = append(args, id)
			}
			filter := "state='due' AND scope_kind IN ('forward','chain') AND due_at<=? AND deny_rev" + cmp + "applied_rev"
			missing, err := store.Rows(ctx, r.DB, "SELECT node_id,MIN(due_at) AS oldest FROM node_authority_sync WHERE "+filter+" AND node_id NOT IN (?"+strings.Repeat(",?", len(seen)-1)+") GROUP BY node_id ORDER BY oldest,node_id LIMIT 8", args...)
			if err != nil {
				return nil, err
			}
			for _, node := range missing {
				more, err := store.Rows(ctx, r.DB, "SELECT node_id,scope_kind,scope_id,sync_rev,deny_rev,applied_rev FROM node_authority_sync WHERE "+filter+" AND node_id=? ORDER BY due_at,scope_kind,scope_id LIMIT 64", at, node.I("node_id"))
				if err != nil {
					return nil, err
				}
				list = append(list, more...)
			}
		}
	}
	var out []Work
	for _, v := range list {
		out = append(out, work(v))
	}
	return out, e
}
func (r *Runner) Wake(ctx context.Context, at int64) error {
	_, e := r.DB.ExecContext(ctx, `UPDATE node_authority_sync SET sync_rev=sync_rev+1,due_at=?,updated_at=?,state='due',attempt=0,reason='refresh',next_refresh_at=NULL,pending=NULL WHERE next_refresh_at<=? AND state IN ('idle','expired','dependency') ORDER BY next_refresh_at LIMIT 512`, at, at, at)
	return e
}
func (r *Runner) ConnectedAgain(ctx context.Context, node int64) error {
	if r.Reclaim != nil && r.Normal != nil && r.Normal() {
		_, _ = r.DB.ExecContext(ctx, "UPDATE authority_reclaim SET next_check=0 WHERE node_id=?", node)
	}
	_, e := r.DB.ExecContext(ctx, `UPDATE node_authority_sync SET due_at=?,attempt=0 WHERE node_id=? AND state='due'`, r.now(), node)
	return e
}
func (r *Runner) reserve(s slot) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.busy == nil {
		r.busy = map[slot]bool{}
	}
	count := 0
	for x := range r.busy {
		if x.block == s.block {
			count++
		}
	}
	if r.busy[s] || count >= 8 {
		return false
	}
	r.busy[s] = true
	return true
}
func (r *Runner) free(s slot) { r.mu.Lock(); delete(r.busy, s); r.mu.Unlock() }
func (r *Runner) Tick(ctx context.Context, block bool) error {
	if r.Enabled != nil && !r.Enabled() {
		return nil
	}
	now := r.now()
	if !block {
		if e := r.Wake(ctx, now); e != nil {
			return e
		}
	}
	due, e := r.due(ctx, block, now)
	if e != nil {
		return e
	}
	r.scanned.Add(uint64(len(due)))
	grouped := map[int64][]Work{}
	var order []int64
	for _, k := range due {
		if len(grouped[k.Node]) == 0 {
			order = append(order, k.Node)
		}
		if len(grouped[k.Node]) < 64 {
			grouped[k.Node] = append(grouped[k.Node], k)
		}
	}
	for _, node := range order {
		s := slot{node, block}
		if !r.reserve(s) {
			continue
		}
		r.group.Add(1)
		go func(s slot, jobs []Work) {
			defer r.group.Done()
			defer r.free(s)
			defer r.guardWorker(s.node)
			r.dispatch(ctx, jobs)
		}(s, grouped[node])
	}
	return nil
}
func (r *Runner) Wait() { r.group.Wait() }
func (r *Runner) Run(ctx context.Context, block bool) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		r.report(r.Tick(ctx, block))
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
func (r *Runner) later(ctx context.Context, k Work, reason string) {
	v, e := k.read(ctx, r.DB, false)
	if e == nil && v.S("state") == "due" && work(v) == k {
		r.report(k.retry(ctx, r.DB, v.I("attempt"), r.now(), reason))
	}
}
func (r *Runner) dispatch(ctx context.Context, jobs []Work) {
	if len(jobs) == 0 {
		return
	}
	node := jobs[0].Node
	site, sid, ok := r.Connected(node)
	if !ok || sid == "" || !site.Valid() {
		for _, k := range jobs {
			r.later(ctx, k, "offline")
		}
		return
	}
	defer r.finishInventory(ctx, node, sid)
	ws := map[walletKey]*wire.Wallet{}
	bundles := map[string][]batch{}
	var order []string
	for _, k := range jobs {
		if ctx.Err() != nil {
			return
		}
		b, e := r.prepare(ctx, k, site, sid, r.now(), ws)
		if e != nil {
			if !errors.Is(e, store.ErrConflict) && !errors.Is(e, sql.ErrNoRows) {
				r.report(e)
			}
			r.later(ctx, k, "recheck")
			continue
		}
		if len(b.Items) > 0 && r.Opening != nil && !r.Opening(k.Owner) {
			// Held permits must not stall other groups sharing the same wallet.
			r.later(ctx, k, "review")
			continue
		}
		if len(b.Items)+len(b.Stops) == 0 {
			continue
		}
		id := "deny"
		if b.Wallet != nil {
			id = b.Wallet.SnapshotID
		}
		if len(bundles[id]) == 0 {
			order = append(order, id)
		}
		bundles[id] = append(bundles[id], b)
	}
	// Independent accounts must not wait for another wallet's network timeout.
	queue := make(chan string, len(order))
	for _, id := range order {
		queue <- id
	}
	close(queue)
	var wg sync.WaitGroup
	for i := 0; i < min(4, len(order)); i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer r.guardWorker(node)
			for id := range queue {
				r.sendBundle(ctx, site, sid, bundles[id])
			}
		}()
	}
	wg.Wait()
}

// A full balance may span several pages, but the node only returns the
// final receipt after applying and reading back all resources. Keep refresh
// commands small enough to confirm between groups, including on large nft
// tables. Each group rechecks its jobs and carries the same complete wallet.
// A single owner's steps stay together. Restrictions use their priority lane.
func (r *Runner) sendBundle(ctx context.Context, site wire.Site, sid string, parts []batch) {
	const maxGrants = 8
	start, grants := 0, 0
	for i, p := range parts {
		if grants > 0 && grants+len(p.Items) > maxGrants {
			r.transmit(ctx, site, sid, parts[start:i])
			if ctx.Err() != nil {
				return
			}
			start, grants = i, 0
		}
		grants += len(p.Items)
	}
	r.transmit(ctx, site, sid, parts[start:])
}

const SyncPageSize = 64
const singleRequestBudget = 3500 * time.Millisecond

// SyncBudget includes the initial admission call. Give each additional
// sequential page half a second. Restrictions never wait on this budget.
func SyncBudget(msg wire.SyncAuthority) time.Duration {
	extra := wire.SyncPageCount(msg, SyncPageSize) - 1
	return min(15*time.Second, singleRequestBudget+time.Duration(extra)*500*time.Millisecond)
}

func (r *Runner) transmit(ctx context.Context, site wire.Site, sid string, parts []batch) {
	var b []batch
	var keys []string
	var items []wire.Authority
	var stops []wire.Restriction
	var revision int64
	// Pending is immutable. Do not re-sign or drop members while assembling
	// the transport bundle. Local holds occupy their original response slot.
	u := &use{site: site}
	for _, b := range parts {
		for _, a := range b.Items {
			u.items = append(u.items, wire.Applied{Scope: a.Scope, Step: a.Step})
		}
		for _, a := range b.Stops {
			u.items = append(u.items, wire.Applied{Scope: a.Scope, Step: a.Step})
		}
	}
	done := r.outgoing.begin(u)
	defer done()
	w, e := control.ReadWindow(ctx, r.DB, site, false)
	if e != nil {
		for _, p := range parts {
			r.later(ctx, p.Work, "history")
		}
		return
	}
	var slots []wire.Applied
	send := func(s wire.Scope, step wire.Step) bool {
		x := wire.Applied{Scope: s, Step: step}
		switch w.Check(s, step, r.now()) {
		case nil:
			if u.hold.Check(s, step, 0) != wire.Executable {
				x.Result = "UNCONFIRMED"
				x.Reason = "history_pending"
			}
		case wire.ErrClosed:
			x.Result = wire.OperationClosed
			x.Closed = &wire.Checkpoint{Boundary: w.Current.Boundary, Commit: w.Commit}
		default:
			x.Result = "UNCONFIRMED"
			x.Reason = "history_pending"
		}
		slots = append(slots, x)
		return x.Result == ""
	}
	for _, p := range parts {
		row, e := p.Work.read(ctx, r.DB, false)
		if e != nil || row.S("state") != "due" || work(row) != p.Work || row.S("pending") != jsonText(p) {
			continue
		}
		b = append(b, p)
		revision = max(revision, p.Work.Rev)
		for _, a := range p.Items {
			if send(a.Scope, a.Step) {
				items = append(items, a)
			}
		}
		for _, s := range p.Stops {
			if send(s.Scope, s.Step) {
				stops = append(stops, s)
			}
		}
		if key := p.Work.Owner.Key(); !slices.Contains(keys, key) {
			keys = append(keys, key)
		}
	}
	if len(b) == 0 {
		return
	}
	var ans wire.AuthorityReceipt
	var err error
	if len(stops)+len(items) == 0 {
		ans = wire.AuthorityReceipt{Site: site, Complete: true}
	} else if len(stops) > 0 {
		request, cancel := context.WithTimeout(ctx, singleRequestBudget)
		defer cancel()
		r.restrictions.Add(1)
		ans, err = r.Restrict(request, sid, wire.RestrictAuthority{Site: site, Items: stops})
	} else {
		msg := wire.SyncAuthority{Site: site, Page: wire.Part{Full: true, Complete: true, Part: 1, Parts: 1, BatchID: wire.ID(), SyncRev: revision}, Wallet: b[0].Wallet, Items: items}
		request, cancel := context.WithTimeout(ctx, SyncBudget(msg))
		defer cancel()
		if err = r.Ready(request, site.NodeID, sid, keys...); err == nil {
			r.authorizations.Add(1)
			ans, err = r.Send(request, sid, msg)
		}
		if err == nil && (ans.SyncRev != revision || ans.BatchID != msg.Page.BatchID) {
			err = wire.ErrConflict
		}
	}
	current, other, active := r.Connected(site.NodeID)
	if err != nil || !active || current != site || sid != other || ans.Site != site || !ans.Complete || len(ans.Items) != len(items)+len(stops) {
		for _, p := range b {
			r.later(ctx, p.Work, "unconfirmed")
		}
		return
	}
	if len(items) > 0 && b[0].Wallet != nil {
		r.coverage.observe(site, sid, *b[0].Wallet, ans)
	}
	i := 0
	for k, x := range slots {
		if x.Result != "" {
			continue
		}
		slots[k] = ans.Items[i]
		i++
	}
	ans.Items = slots
	offset := 0
	for _, p := range b {
		end := offset + len(p.Items) + len(p.Stops)
		if e := r.ack(ctx, p, ans.Items[offset:end], r.now()); e != nil {
			r.report(e)
			r.later(ctx, p.Work, "receipt")
		} else if r.Kernel != nil {
			for _, v := range ans.Items[offset:end] {
				if v.Scope.Object.Engine == "nftables" && v.Result == "APPLIED" && v.Details != nil {
					r.Kernel(sid, v.Scope, v.Details.Kernel, v.AppliedRev, v.AppliedUntil)
				}
			}
		}
		offset = end
	}
}

// Operational counters only. Recovery and rate limits never consume these.
func (r *Runner) LogActivity() {
	rows, allow, deny := r.scanned.Swap(0), r.authorizations.Swap(0), r.restrictions.Swap(0)
	errors := r.failures.Swap(0)
	if rows+allow+deny+errors > 0 {
		slog.Info("authority activity", "due_rows", rows, "sync_messages", allow, "restriction_messages", deny, "deferred_attempts", errors)
	}
}

// Persisted jobs remain due for normal receipt reconciliation. Never
// resubmit an unknown result directly from the panic handler.
func (r *Runner) guardWorker(node int64) {
	if recover() != nil {
		r.failures.Add(1)
		slog.Error("authority worker interrupted; pending jobs retained", "node", node, "stack", string(debug.Stack()))
	}
}
