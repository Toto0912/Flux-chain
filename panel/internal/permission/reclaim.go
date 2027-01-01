package permission

import (
	"context"
	"database/sql"
	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"log/slog"
	"sync"
	"time"
)

// One outstanding proposal per installation / node instance. The only
// write lock taken by the handshake is the instance row. Never retain it
// across a network request or while examining business state.
type collection struct {
	*Runner
	s   wire.Site
	sid string
}

func (r *Runner) normal() bool { return r.Reclaim != nil && r.Normal != nil && r.Normal() }
func (c collection) current() bool {
	if !c.normal() {
		return false
	}
	s, id, ok := c.Connected(c.s.NodeID)
	return ok && s == c.s && id == c.sid && id != ""
}
func (c collection) send(ctx context.Context, q wire.ReclaimAuthority) (wire.ReclaimReceipt, error) {
	if q.Site != c.s || !q.Valid() || !c.current() {
		return wire.ReclaimReceipt{}, wire.ErrRestricted
	}
	result, e := c.Reclaim(ctx, c.sid, q)
	if e != nil {
		return result, e
	}
	if !c.current() || result.Site != c.s {
		return wire.ReclaimReceipt{}, wire.ErrReconcile
	}
	return result, nil
}
func (c collection) locked(ctx context.Context, fn func(*sql.Tx, control.Window) error) error {
	return c.DB.Tx(ctx, func(tx *sql.Tx) error {
		w, e := control.ReadWindow(ctx, tx, c.s, true)
		if e != nil {
			return e
		}
		if !c.current() {
			return wire.ErrReconcile
		}
		return fn(tx, w)
	})
}

func (c collection) arm(ctx context.Context, r retention, v wire.Manifest) error {
	if !v.Extends(r.before.Current) || v.Site != c.s || v.BatchNo != r.number+1 || v.Through > r.through || !v.Covers(r.keep) {
		return wire.ErrConflict
	}
	end, e := c.outgoing.fence(v)
	if e != nil {
		return e
	}
	defer end()
	body := jsonText(control.Proposal{Manifest: v, Revision: r.before.Revision})
	return c.locked(ctx, func(tx *sql.Tx, w control.Window) error {
		if w.Current.Boundary != r.before.Current.Boundary || w.Revision != r.before.Revision || w.Number != r.number || w.Pending.BatchNo != 0 || w.Due || w.Disputed {
			return wire.ErrReconcile
		}
		return store.RequireOne(ctx, tx, "UPDATE authority_reclaim SET pending=?,batch_no=?,scanned_rev=ref_rev,reason='awaiting_node',next_check=? WHERE site_key=?", body, v.BatchNo, c.now()+5000, c.s.Key())
	})
}
func (c collection) accept(ctx context.Context, w control.Window, z wire.ReclaimReceipt) error {
	v := w.Pending
	if v.Through == 0 || z.Site != c.s || z.Applied == nil || z.Applied.Boundary != v.Boundary || z.Applied.Commit <= w.Commit || z.Confirmed || z.Rejected != nil ||
		(z.Result != wire.Committed && z.Result != "PROGRESS") {
		return wire.ErrConflict
	}
	counter, e := store.Allocation(ctx, c.DB, false)
	if e != nil {
		return e
	}
	if e = w.Match(c.s, counter.Last, z); e != nil {
		return e
	}
	// If a newer decision arrived, compare actual dependencies, not just
	// the counter. An independent new operation can proceed concurrently.
	snapshot, e := project(ctx, c.DB, c.s)
	if e != nil {
		return e
	}
	disputed := snapshot.through < v.Through || !v.Covers(snapshot.keep)
	body := jsonText(control.Confirmation{Manifest: v, Commit: z.Applied.Commit, Highest: z.Highest, Disputed: disputed})
	return c.locked(ctx, func(tx *sql.Tx, latest control.Window) error {
		if latest.Pending.Boundary != v.Boundary || latest.Current.Boundary != w.Current.Boundary || latest.Revision != snapshot.before.Revision {
			return wire.ErrReconcile
		}
		reason := "awaiting_notice"
		if disputed {
			reason = "reference_conflict"
		}
		return store.RequireOne(ctx, tx, `UPDATE authority_reclaim SET confirmed=?,closed_through=?,last_confirmed=?,pending=NULL,rejected=NULL,confirm_due=1,reason=?,next_check=0,sweep_cursor=NULL WHERE site_key=?`, body, v.Through, c.now(), reason, c.s.Key())
	})
}
func (c collection) decline(ctx context.Context, w control.Window, z wire.ReclaimReceipt) error {
	if z.Rejected == nil || *z.Rejected != w.Pending.Boundary || (z.Result != wire.NeedsRecheck && z.Result != "PROGRESS") {
		return wire.ErrConflict
	}
	counter, e := store.Allocation(ctx, c.DB, false)
	if e != nil {
		return e
	}
	if e = w.Match(c.s, counter.Last, z); e != nil {
		return e
	}
	return c.locked(ctx, func(tx *sql.Tx, latest control.Window) error {
		if latest.Pending.Boundary != w.Pending.Boundary {
			return wire.ErrReconcile
		}
		return store.RequireOne(ctx, tx, "UPDATE authority_reclaim SET pending=NULL,rejected=?,reason='node_difference',next_check=? WHERE site_key=?", jsonText(z.Rejected), c.now()+60000, c.s.Key())
	})
}
func (c collection) notice(ctx context.Context, w control.Window, z wire.ReclaimReceipt) error {
	if w.Disputed || !w.Due || w.Commit <= 0 {
		return wire.ErrReconcile
	}
	cp := wire.Checkpoint{Boundary: w.Current.Boundary, Commit: w.Commit}
	if !z.Confirmed {
		var err error
		z, err = c.send(ctx, wire.ReclaimAuthority{Site: c.s, Action: "confirm", Confirm: &cp})
		if err != nil {
			return err
		}
	}
	if z.Site != c.s || !z.Confirmed || z.Applied == nil || *z.Applied != cp || z.Rejected != nil || z.Difference != "" || z.Highest < cp.Through || z.Result != wire.Committed && z.Result != "PROGRESS" {
		return wire.ErrReconcile
	}
	return c.locked(ctx, func(tx *sql.Tx, latest control.Window) error {
		if latest.Current.Boundary != w.Current.Boundary || latest.Commit != cp.Commit || !latest.Due || latest.Disputed {
			return wire.ErrReconcile
		}
		return store.RequireOne(ctx, tx, "UPDATE authority_reclaim SET confirm_due=0,reason=NULL,next_check=0 WHERE site_key=?", c.s.Key())
	})
}
func (c collection) push(ctx context.Context, w control.Window, z wire.ReclaimReceipt) error {
	v := w.Pending
	if z.Rejected != nil && *z.Rejected == v.Boundary {
		return c.decline(ctx, w, z)
	}
	if z.Applied == nil || z.Applied.Boundary != v.Boundary {
		parts, e := v.Split()
		if e != nil {
			return e
		}
		for _, q := range parts {
			z, e = c.send(ctx, q)
			if e != nil {
				return e
			}
			if q.Part < v.Parts && (z.Result != "PART" || z.Applied != nil || z.Part != q.Part || z.PageDigest != q.PageDigest) {
				return wire.ErrConflict
			}
		}
	}
	if z.Rejected != nil && *z.Rejected == v.Boundary {
		return c.decline(ctx, w, z)
	}
	if e := c.accept(ctx, w, z); e != nil {
		return e
	}
	next, e := control.ReadWindow(ctx, c.DB, c.s, false)
	if e != nil {
		return e
	}
	return c.notice(ctx, next, z)
}

// Use the same session and durable checkpoint checks for manifest changes
// and for positive confirmation of a local owner release.
func (c collection) progress(ctx context.Context, w control.Window, owners []wire.Owner) (wire.ReclaimReceipt, error) {
	z, e := c.send(ctx, wire.ReclaimAuthority{Site: c.s, Action: "query", CheckOwners: owners})
	if e != nil {
		return z, e
	}
	if z.Result != "PROGRESS" {
		return z, wire.ErrConflict
	}
	high, e := store.Allocation(ctx, c.DB, false)
	if e != nil {
		return z, e
	}
	return z, w.Match(c.s, high.Last, z)
}

func (c collection) round(ctx context.Context) error {
	w, e := control.ReadWindow(ctx, c.DB, c.s, false)
	if e != nil {
		return e
	}
	if w.Disputed {
		if e = c.recheck(ctx, w); e != nil {
			return e
		}
		w, e = control.ReadWindow(ctx, c.DB, c.s, false)
		if e != nil {
			return e
		}
	}
	if !c.current() {
		return wire.ErrRestricted
	}
	if w.Pending.BatchNo == 0 && !w.Due {
		r, e := project(ctx, c.DB, c.s)
		if e != nil {
			return e
		}
		if r.before.Pending.BatchNo != 0 || r.before.Due || r.before.Disputed {
			return wire.ErrReconcile
		}
		v, e := r.proposal()
		if e != nil {
			return e
		}
		if v.BatchNo == 0 {
			if seen, _ := c.queried.Load(c.s.NodeID); w.Commit > 0 && seen != c.sid {
				// A reconnect after delivery of the last notice may still have a
				// durable node cursor. Re-establish collection admission without
				// minting a batch or opening a business scope.
				if e = c.Ready(ctx, c.s.NodeID, c.sid); e != nil {
					return e
				}
				progress, e := c.send(ctx, wire.ReclaimAuthority{Site: c.s, Action: "query"})
				if e != nil {
					return e
				}
				if progress.Result != "PROGRESS" || control.ValidatePeer(ctx, c.DB, c.s, progress) != nil {
					return wire.ErrReconcile
				}
				c.queried.Store(c.s.NodeID, c.sid)
			}
			return c.idle(ctx, r)
		}
		if err := c.arm(ctx, r, v); err != nil {
			return err
		}
		w, e = control.ReadWindow(ctx, c.DB, c.s, false)
		if e != nil {
			return e
		}
	}
	if e = c.Ready(ctx, c.s.NodeID, c.sid); e != nil {
		return e
	}
	z, e := c.progress(ctx, w, nil)
	if e != nil {
		return e
	}
	c.queried.Store(c.s.NodeID, c.sid)
	if w.Due {
		return c.notice(ctx, w, z)
	}
	return c.push(ctx, w, z)
}

// A replacement is only a scheduling hint. Keep the old site, its refusal
// boundary and all receipts. A disconnect or a new session is never proof.
func (r *Runner) replaced(ctx context.Context, s wire.Site) bool {
	row, err := store.One(ctx, r.DB, `SELECT request_id FROM operation_request
 WHERE kind='mode' AND stage='completed' AND result_id=?
 AND BINARY JSON_UNQUOTE(JSON_EXTRACT(detail,'$.replacement.previous'))=? LIMIT 1`, s.NodeID, s.InstanceID)
	if err != nil {
		return false
	}
	m, err := ModeStatus(ctx, r.DB, row.S("request_id"))
	h := m.Plan.Replacement
	if err != nil || m.Phase != Completed || h == nil || h.NodeID != s.NodeID || h.Previous != s.InstanceID ||
		h.Next == "" || h.Next == h.Previous || h.RetiredAt <= 0 || h.RetiredBy <= 0 || h.ApprovedAt <= 0 || h.ApprovedBy <= 0 {
		return false
	}
	for _, rule := range m.Plan.Rules {
		for _, n := range rule.Nodes {
			if n.Site == s {
				return r.retirementSettled(ctx, s)
			}
		}
	}
	return false
}

func (r *Runner) retirementSettled(ctx context.Context, s wire.Site) bool {
	state, err := project(ctx, r.DB, s)
	w := state.before
	if err != nil || w.Due || w.Disputed || w.Pending.BatchNo != 0 || w.Rejected.BatchNo != 0 ||
		state.delayed != "" || len(state.keep) != 0 || len(state.pending) != 0 {
		return false
	}
	for _, d := range state.resources {
		if !d.detachable() {
			return false
		}
	}
	unconfirmed, err := store.Scalar(ctx, r.DB, `SELECT EXISTS(SELECT 1 FROM meter_stream
 WHERE node_id=? AND BINARY instance_id=? AND (state<>'ended' OR gap IS NOT NULL OR final_proof IS NULL OR last_seq=0))`, s.NodeID, s.InstanceID)
	return err == nil && unconfirmed == 0
}

// Separate maintenance loop. It consumes neither priority stop slots nor
// renewal slots. Each offline instance has its own backoff.
func (r *Runner) Collect(ctx context.Context) error {
	if !r.normal() {
		return nil
	}
	rows, e := store.Rows(ctx, r.DB, "SELECT site_key,installation,node_id,instance_id,reason,batch_no,ref_rev FROM authority_reclaim WHERE next_check<=? ORDER BY next_check,site_key LIMIT 8", r.now())
	if e != nil {
		return e
	}
	var group sync.WaitGroup
	for _, v := range rows {
		group.Add(1)
		go func(v Row) {
			defer group.Done()
			s := wire.Site{InstallationID: v.S("installation"), NodeID: v.I("node_id"), InstanceID: v.S("instance_id")}
			current, sid, ok := r.Connected(s.NodeID)
			issue := "offline"
			retry := int64(60000)
			if ok && current == s && sid != "" {
				c := collection{Runner: r, s: s, sid: sid}
				limit, cancel := context.WithTimeout(ctx, 8*time.Second)
				err := c.round(limit)
				cancel()
				if err == nil {
					return
				}
				issue = "history_check"
				if err == wire.ErrRestricted {
					issue = "admission_check"
				}
				retry = 10000
			} else if ok && current != s || !ok && v.S("reason") == "replaced" {
				if ok {
					issue = "other_instance"
				}
				// Changed references and reconnects still set next_check=0.
				if v.S("reason") != "reference_conflict" && r.replaced(ctx, s) {
					retry, issue = (24 * time.Hour).Milliseconds(), "replaced"
				}
			}
			if !r.normal() {
				return
			}
			_, _ = r.DB.ExecContext(ctx, `UPDATE authority_reclaim SET next_check=?,reason=IF(reason='reference_conflict',reason,?) WHERE site_key=? AND next_check<=? AND ref_rev=? AND batch_no=?`, r.now()+retry, issue, s.Key(), r.now(), v.I("ref_rev"), v.I("batch_no"))
			if issue != "replaced" && v.S("reason") != issue && v.S("reason") != "reference_conflict" {
				slog.Warn("授权历史等待核实，请检查节点连接与两端进度", "node", s.NodeID, "instance", s.InstanceID, "reason", issue)
			}
		}(v)
	}
	group.Wait()
	return nil
}

// Preserve the original commitment on a reference race. Reconciliation
// may remove a disputed reference only after independent business evidence
// was recorded. It cannot reintroduce a previously closed action.
func (c collection) recheck(ctx context.Context, w control.Window) error {
	r, e := project(ctx, c.DB, c.s)
	if e != nil {
		return e
	}
	if !w.Due || w.Current.Through > r.through || !w.Current.Covers(r.keep) {
		return wire.ErrReconcile
	}
	body := jsonText(control.Confirmation{Manifest: w.Current, Commit: w.Commit, Highest: w.Highest})
	return c.locked(ctx, func(tx *sql.Tx, now control.Window) error {
		if now.Current.Boundary != w.Current.Boundary || now.Commit != w.Commit || now.Revision != r.before.Revision || !now.Disputed || !now.Due {
			return wire.ErrReconcile
		}
		return store.RequireOne(ctx, tx, "UPDATE authority_reclaim SET confirmed=?,reason='awaiting_notice' WHERE site_key=?", body, c.s.Key())
	})
}
