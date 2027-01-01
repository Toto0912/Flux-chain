package permission

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// A plan exists only for the lifetime of the consistent read. The cursor
// and all deletions it represents are committed in the same short write.
const maxSweepRows = wire.MaxOwnerChecks

type sweepPlan struct {
	cursor, reason string
	last           int64
	busy           map[int64]bool
	regs           []control.Registration
	items          []oldStep
}

func (p *sweepPlan) start(v Row) {
	p.cursor = v.S("sweep_cursor")
	p.reason = v.S("reason")
	p.last = v.I("last_confirmed")
	p.busy = map[int64]bool{}
}

type oldStep struct {
	control.Decision
	state, prep string
}

func (p *sweepPlan) observe(r *retention, x control.Decision, v Row) {
	if r.before.Commit == 0 || x.Step.OpSeq > r.before.Current.Through {
		return
	}
	old := oldStep{Decision: x, state: v.S("state")}
	if x.Step.Action == "prepare" && v.S("prep_cmd") == x.Step.CommandID {
		old.prep = v.S("prep_state")
	}
	p.items = append(p.items, old)
}

type sweepUnit struct {
	key      string
	rows     int
	step     *oldStep
	resource *dependency
	member   *control.Registration
}

func (r *retention) deletions() []sweepUnit {
	p, v := &r.sweep, r.before.Current
	var out []sweepUnit
	// A member can share its physical scope across roots and path changes.
	// Protect the exact registration while any retained action or result
	// needs it, and the retirement facts until all earlier sends are settled.
	type ref struct {
		seq      int64
		op, slot string
	}
	held := map[ref]bool{}
	used := map[string]bool{}
	for _, k := range v.Keep {
		held[ref{k.OpSeq, k.OpID, k.Member}] = true
	}
	for _, m := range p.regs {
		if m.Provisional {
			continue
		}
		if m.Root.OpSeq > v.Through || m.Busy || r.awaiting[m.Root.OpSeq] || p.busy[m.Root.OpSeq] || held[ref{m.Root.OpSeq, m.Op, wire.MemberKey(m.Scope)}] {
			used[Key(m.Scope)] = true
		}
	}
	for i := range p.items {
		x := &p.items[i]
		st, s := x.Step, x.Scope
		k := Key(s)
		d := r.resources[k]
		settled := v.Check(s, st, 0) == wire.Closed
		// Only ordinary, superseded versions in a still renewable family
		// have a separate higher-version rejection path.
		if !settled && (st.Action == wire.Online || st.Action == wire.Autonomous) && (x.state == "superseded" || x.state == "planned") && d.covers(st) && v.Check(s, st, 0) == wire.Executable {
			settled = true
		}
		if d != nil {
			if d.retired && (!d.terminal || d.busy) || d.removing && (st.Action == "restrict" || st.Action == "retire") {
				settled = false
			}
			// The terminal proof is collected on a later pass, after the
			// generation has been detached transactionally.
			if d.retired && x.state == "applied" && st.Action == "retire" {
				held[ref{st.OpSeq, st.OpID, wire.MemberKey(s)}] = true
				if !settled {
					used[k] = true
				}
				continue
			}
		}
		if !settled || r.evidence[st.CommandID] || r.awaiting[st.OpSeq] || p.busy[st.OpSeq] || x.state == "verify" {
			held[ref{st.OpSeq, st.OpID, wire.MemberKey(s)}] = true
			used[k] = true
			continue
		}
		n := 1
		if d == nil && x.prep != "" {
			if x.prep != "cancelled" && x.prep != "rejected" {
				held[ref{st.OpSeq, st.OpID, wire.MemberKey(s)}] = true
				continue
			}
			n++
		}
		// Remove the member and a retired generation only on the next
		// scan. A partial batch cannot strand an unverifiable command.
		held[ref{st.OpSeq, st.OpID, wire.MemberKey(s)}] = true
		used[k] = true
		out = append(out, sweepUnit{key: "1" + st.CommandID, rows: n, step: x})
	}
	for k, d := range r.resources {
		if !used[k] && d.detachable() {
			out = append(out, sweepUnit{key: "2" + k, rows: 3, resource: d})
		}
	}
	for i := range p.regs {
		m := &p.regs[i]
		if m.Root.OpSeq > v.Through || m.Busy || r.awaiting[m.Root.OpSeq] || p.busy[m.Root.OpSeq] || held[ref{m.Root.OpSeq, m.Op, wire.MemberKey(m.Scope)}] {
			continue
		}
		out = append(out, sweepUnit{key: fmt.Sprintf("3%019d", m.Root.OpSeq) + wire.Fingerprint("finished-member", []any{m.Root, m.Op, m.Scope.Slot()}), rows: 2, member: m})
	}
	slices.SortFunc(out, func(a, b sweepUnit) int { return strings.Compare(a.key, b.key) })
	return out
}

func (u sweepUnit) erase(ctx context.Context, tx *sql.Tx, s wire.Site) error {
	if x := u.step; x != nil {
		st := x.Step
		if u.rows == 2 {
			if e := store.RequireOne(ctx, tx, "DELETE FROM resource_preparation WHERE scope_key=? AND command_id=? AND digest=? AND state=? AND published IS NULL", Key(x.Scope), st.CommandID, st.Digest, x.prep); e != nil {
				return e
			}
		}
		return store.RequireOne(ctx, tx, `DELETE FROM resource_step WHERE command_id=? AND op_seq=? AND site_key=? AND digest=? AND scope_key=? AND state=?`, st.CommandID, st.OpSeq, s.Key(), st.Digest, Key(x.Scope), x.state)
	}
	if d := u.resource; d != nil {
		return detach(ctx, tx, d, s)
	}
	m := u.member
	ik := store.InstallationKey(s.InstallationID)
	row, e := store.One(ctx, tx, "SELECT root_digest FROM authority_operation WHERE installation_key=? AND op_seq=? FOR UPDATE", ik, m.Root.OpSeq)
	if e != nil {
		return e
	}
	if row.S("root_digest") != m.Root.RootDigest {
		return wire.ErrConflict
	}
	if e := store.RequireOne(ctx, tx, `DELETE FROM authority_member WHERE installation_key=? AND op_seq=? AND site_key=? AND slot_key=? AND op_id=? AND generation=?`, ik, m.Root.OpSeq, s.Key(), m.Scope.Slot(), m.Op, m.Scope.Object.Generation); e != nil {
		return e
	}
	// Serializing on the shared root means two concurrent last members
	// cannot both leave it behind. No new members may be added to a root.
	_, e = tx.ExecContext(ctx, `DELETE FROM authority_operation WHERE installation_key=? AND op_seq=? AND root_digest=?
 AND NOT EXISTS(SELECT 1 FROM authority_member WHERE installation_key=? AND op_seq=?)`, ik, m.Root.OpSeq, m.Root.RootDigest, ik, m.Root.OpSeq)
	return e
}

// Filter stable blockers per owner before choosing the batch. pin still
// checks for new operations under lock, before any deletion or cursor write.
func (d *dependency) detachable() bool {
	return d.retired && d.terminal && !d.busy && !d.removing && d.row.S("pending") == ""
}

// Lock the business key before the site, as in registration and removal.
// Do not lock another owner's scheduler or scan unrelated nodes for update.
func (d *dependency) pin(ctx context.Context, tx *sql.Tx) error {
	s := d.t.Scope
	o := s.Owner
	if o.OwnerKind == "forward" {
		v, e := store.Rows(ctx, tx, "SELECT token FROM forward_operation WHERE forward_id=? FOR UPDATE", o.OwnerID)
		if e != nil {
			return e
		}
		if len(v) > 0 {
			return wire.ErrReconcile
		}
	}
	rows, e := store.Rows(ctx, tx, "SELECT sync_rev,pending FROM node_authority_sync WHERE node_id=? AND scope_kind=? AND scope_id=? FOR UPDATE", s.Object.Site.NodeID, o.OwnerKind, o.OwnerID)
	if e != nil {
		return e
	}
	if len(rows) == 0 && d.row.I("sync_rev") != 0 || len(rows) > 0 && (rows[0].I("sync_rev") != d.row.I("sync_rev") || rows[0].S("pending") != "") {
		return wire.ErrReconcile
	}
	return nil
}
func detach(ctx context.Context, tx *sql.Tx, d *dependency, site wire.Site) error {
	s := d.t.Scope
	if !d.detachable() || s.Object.Site != site {
		return wire.ErrConflict
	}
	k, o := Key(s), s.Owner
	if e := store.RequireOne(ctx, tx, `DELETE FROM resource_authority WHERE scope_key=? AND owner_kind=? AND owner_id=? AND node_id=? AND BINARY instance_id=? AND generation=? AND purpose='retired' AND blocked_at=? AND applied_until=0 AND planned_until=0 AND authority_rev=?`, k, o.OwnerKind, o.OwnerID, site.NodeID, site.InstanceID, s.Object.Generation, d.row.I("blocked_at"), d.row.I("authority_rev")); e != nil {
		return e
	}
	if id := d.row.S("prepared"); id != "" {
		if e := store.RequireOne(ctx, tx, "DELETE FROM resource_preparation WHERE scope_key=? AND command_id=? AND state=?", k, id, d.row.S("preparation")); e != nil {
			return e
		}
	}
	if d.row.S("scheduler") != "blocked" || d.row.S("sync_reason") != "retired" {
		return nil
	}
	_, e := tx.ExecContext(ctx, `DELETE FROM node_authority_sync WHERE node_id=? AND scope_kind=? AND scope_id=? AND sync_rev=? AND pending IS NULL AND state='blocked' AND reason='retired'
 AND NOT EXISTS(SELECT 1 FROM resource_authority WHERE owner_kind=? AND owner_id=? AND node_id=?)`, site.NodeID, o.OwnerKind, o.OwnerID, d.row.I("sync_rev"), o.OwnerKind, o.OwnerID, site.NodeID)
	return e
}

// A confirmed manifest closes old commands. The node removes its owner
// floor later, in a bounded local sweep. Until then keep the old revision
// space. A missing reply is never evidence that a floor has been released.
func (c collection) checkFloors(ctx context.Context, r retention, page []sweepUnit) ([]sweepUnit, error) {
	// Keep at most one otherwise disposable generation for each scheduler.
	// A paused business can still pin its latest generation for a long time.
	last := make(map[wire.Owner]*dependency)
	for _, u := range page {
		d := u.resource
		if d != nil && d.row.S("scheduler") == "blocked" && d.row.S("sync_reason") == "retired" && d.row.I("deny_rev") > 0 {
			last[d.t.Scope.Owner] = d
		}
	}
	if len(last) == 0 {
		return page, nil
	}
	removing := make(map[*dependency]bool)
	for _, u := range page {
		if u.resource != nil {
			removing[u.resource] = true
		}
	}
	for _, d := range r.resources {
		if !removing[d] {
			delete(last, d.t.Scope.Owner)
		}
	}
	if len(last) == 0 {
		return page, nil
	}
	owners := make([]wire.Owner, 0, len(last))
	for owner := range last {
		owners = append(owners, owner)
	}
	z, err := c.progress(ctx, r.before, owners)
	if err != nil {
		return nil, err
	}
	if !z.Confirmed || z.Rejected != nil {
		return nil, wire.ErrReconcile
	}
	// The cursor still advances across deferred owners. A slow cleanup of
	// one rule must not pin the history of another one on the same node.
	for _, owner := range z.ReleasedOwners {
		if last[owner] == nil {
			return nil, wire.ErrConflict
		}
		delete(last, owner)
	}
	return slices.DeleteFunc(page, func(u sweepUnit) bool {
		return u.resource != nil && last[u.resource.t.Scope.Owner] == u.resource
	}), nil
}

func (c collection) idle(ctx context.Context, r retention) error {
	p := &r.sweep
	var work []sweepUnit
	if r.before.Commit > 0 {
		v := r.before.Current
		if r.through < v.Through || !v.Covers(r.keep) {
			return wire.ErrReconcile
		}
		work = r.deletions()
	}
	start := 0
	for start < len(work) && work[start].key <= p.cursor {
		start++
	}
	if start == len(work) {
		start = 0
	}
	next := c.now() + 60000
	reason, cursor := r.delayed, ""
	n := 0
	end := start
	for _, u := range work[start:] {
		if n+u.rows > maxSweepRows {
			break
		}
		cursor = u.key
		n += u.rows
		end++
	}
	page, err := c.checkFloors(ctx, r, work[start:end])
	if err != nil {
		return err
	}
	if len(page) > 0 {
		release, err := c.outgoing.fence(r.before.Current)
		if err != nil {
			return err
		}
		defer release()
		next = 0
		reason = "sweeping"
	} else if n != 0 {
		reason = "awaiting_node"
		// Give the node a sweep interval, then fall back to the normal
		// idle cadence if nothing can move. A publication wakes us early.
		if p.reason != reason || end < len(work) {
			next = c.now() + 2000
		}
	}
	err = c.DB.Tx(ctx, func(tx *sql.Tx) error {
		for _, u := range page {
			if u.resource != nil {
				if e := u.resource.pin(ctx, tx); e != nil {
					return e
				}
			}
		}
		row, e := control.Progress(ctx, tx, c.s, true)
		if e != nil {
			return e
		}
		w, e := control.DecodeWindow(row, c.s)
		if e != nil {
			return e
		}
		if !c.current() || w.Revision != r.before.Revision || w.Number != r.before.Number || w.Current.Boundary != r.before.Current.Boundary ||
			w.Commit != r.before.Commit || w.Due || w.Pending.BatchNo != 0 || w.Disputed || row.S("sweep_cursor") != p.cursor {
			return wire.ErrReconcile
		}
		for _, u := range page {
			if e = u.erase(ctx, tx, c.s); e != nil {
				return e
			}
		}
		return store.RequireOne(ctx, tx, "UPDATE authority_reclaim SET next_check=?,sweep_cursor=NULLIF(?,''),scanned_rev=ref_rev,reason=NULLIF(?,'') WHERE site_key=?", next, cursor, reason, c.s.Key())
	})
	if err == nil && (p.reason != reason || len(page) > 0) {
		slog.Info("授权历史核实进度", "node", c.s.NodeID, "instance", c.s.InstanceID, "current", r.current, "standby", r.standby, "pending", r.open, "reason", reason, "oldest", r.oldest, "through", r.before.Current.Through, "retained", len(r.before.Current.Keep), "backlog", len(work), "confirmed", p.last)
	}
	return err
}
