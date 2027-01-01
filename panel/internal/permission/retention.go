package permission

import (
	"context"
	"database/sql"
	"encoding/json"
	"slices"

	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"github.com/Toto0912/Flux-chain/shared/decision"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// Build a projection, not a second journal. The caller compares the reference
// version before persisting the proposal. Nothing is locked during the scan.
type retention struct {
	site                    wire.Site
	sweep                   sweepPlan
	before                  control.Window
	through, number, oldest int64
	resources               map[string]*dependency
	pending                 map[string]wire.Step
	keep                    []wire.Retained
	evidence                map[string]bool
	awaiting                map[int64]bool
	delayed                 string
	current, standby, open  int
}
type dependency struct {
	t                                 Target
	row                               Row
	retired, busy, removing, terminal bool
	lastStopped                       bool
	active                            effective
}

func (r *retention) wait(at int64, why string) {
	if r.oldest == 0 || at > 0 && at < r.oldest {
		r.oldest = at
		r.delayed = why
	}
}
func (r *retention) facts(ctx context.Context, tx *sql.Tx) error {
	rows, e := store.Rows(ctx, tx, `SELECT a.*,n.deny_rev,n.approved_after,n.pending,n.sync_rev,n.applied_rev AS synced,n.state AS scheduler,n.reason AS sync_reason,
 f.forward_id AS operation_owner, IF(f.operation_type='remove' OR v.id IS NULL,f.token,NULL) AS removal,
 (v.effective_engine='gost' AND v.confirmed_rev=a.generation AND v.status IN (0,-2,-3)) AS last_stopped,
 p.command_id AS prepared,p.state AS preparation
 FROM resource_authority a
 LEFT JOIN node_authority_sync n ON n.node_id=a.node_id AND n.scope_kind=a.owner_kind AND n.scope_id=a.owner_id
 LEFT JOIN resource_preparation p ON a.scope_key=p.scope_key
 LEFT JOIN forward_operation f ON a.owner_kind='forward' AND f.forward_id=a.owner_id
 LEFT JOIN forward v ON a.owner_kind='forward' AND v.id=a.owner_id
 WHERE a.node_id=? AND BINARY a.instance_id=?`, r.site.NodeID, r.site.InstanceID)
	if e != nil {
		return e
	}
	tasks := map[wire.Owner]bool{}
	for _, v := range rows {
		t, err := Decode(v)
		s := t.Scope
		if err != nil || s.Object.Site != r.site || s.Object.Generation != v.I("generation") || s.Owner.OwnerKind != v.S("owner_kind") || s.Owner.OwnerID != v.I("owner_id") {
			return wire.ErrConflict
		}
		// Removal pins the stop receipts even after the parent row has gone.
		// A paused edit must also keep the node's denial floor until the
		// next generation is confirmed. Pin just the last deployed generation
		// through the edit and resume, never one per saved revision.
		d := &dependency{t: t, row: v, retired: v.S("purpose") == "retired",
			busy: v.I("operation_owner") != 0, removing: v.S("removal") != "",
			lastStopped: v.I("last_stopped") != 0 && s.Object.Engine == "gost"}
		r.resources[Key(s)] = d
		if !d.retired {
			if t.Standby {
				r.standby++
			} else {
				r.current++
			}
		}
		if raw := v.S("effective"); raw != "" {
			if json.Unmarshal([]byte(raw), &d.active) != nil {
				return wire.ErrReconcile
			}
			a := d.active.Grant
			if a.Scope.Key() != s.Key() || a.Step != d.active.Receipt.Step || d.active.Receipt.Scope != a.Scope || d.active.Receipt.Result != "APPLIED" || !a.Permit.Committed || !a.Step.Matches(a.Scope, a.Payload()) {
				return wire.ErrConflict
			}
		}
		if raw := v.S("successes"); raw != "" && !d.retired {
			var span decision.Successes
			if json.Unmarshal([]byte(raw), &span) != nil || span.Latest != d.active.Grant.Step.CommandID {
				return wire.ErrReconcile
			}
			for _, id := range []string{span.First, span.Previous, span.Latest} {
				if id != "" {
					r.evidence[id] = true
				}
			}
		}
		if d.removing && d.retired {
			r.wait(v.I("blocked_at"), "removal")
		} else if d.busy && d.retired {
			r.wait(v.I("blocked_at"), "operation")
		}
		if raw := v.S("pending"); raw != "" && !tasks[s.Owner] {
			tasks[s.Owner] = true
			var b batch
			if json.Unmarshal([]byte(raw), &b) != nil || b.Work.Owner != s.Owner || b.Work.Node != r.site.NodeID || b.Work.Rev != v.I("sync_rev") {
				return wire.ErrReconcile
			}
			if b.Site != r.site {
				if !d.retired {
					return wire.ErrReconcile
				}
				continue
			}
			for _, a := range b.Items {
				r.pending[a.Step.CommandID] = a.Step
			}
			for _, a := range b.Stops {
				r.pending[a.Step.CommandID] = a.Step
			}
		}
	}
	return nil
}

// Restrict and retire are different steps. A stopped current deployment
// still needs its original approval and the exact post-stop cleanup slot.
func (d *dependency) need(m control.Registration, action string) (string, int64) {
	if d == nil || d.retired {
		return "", 0
	}
	t, s := d.t, d.t.Scope
	if m.Op == d.active.Grant.Step.OpID && m.Op != t.OpID && d.active.Grant.Step.Action == action &&
		!stopped(d.row, s, d.active.Grant.Step.TargetRev) {
		// The former target remains the source of truth while the new one
		// awaits confirmation. Keep its last receipt, not a new grant.
		return "prior", 0
	}
	if action == "retire" && t.ClosingOp == m.ID {
		if t.Purpose == "drain" && m.Op == "drain-"+m.ID || t.Purpose == "held" && (m.Op == control.CloseID(s, m.ID) || m.Op == "close-"+m.ID) {
			return "finish", 0
		}
	}
	if m.Op == t.OpID {
		if action == wire.Autonomous || action == wire.Online {
			if t.Purpose == "drain" {
				return "renew", t.DrainUntil
			}
			return "renew", 0
		}
		if action == wire.Candidate && t.Purpose == "candidate" {
			return "finish", t.ActivationUntil
		}
	}
	if rev := d.row.I("deny_rev"); rev > 0 {
		if action == "restrict" && m.Op == control.StopID(s, rev) && !stopped(d.row, s, rev) && d.row.I("synced") < rev {
			return "finish", 0
		}
		end := control.RetireID(s, rev)
		if action == "retire" && (m.Op == end || m.Op == control.ReturnedID(end)) && (d.row.I("synced") < rev || d.row.I("blocked_at") > 0) {
			return "finish", 0
		}
	}
	return "", 0
}

func (r *retention) registrations(ctx context.Context, tx *sql.Tx, regs []control.Registration) error {
	for _, m := range regs {
		r.through = max(r.through, m.Root.OpSeq)
		if m.Busy && m.Provisional {
			// An engine identity not yet bound cannot be represented as a wildcard.
			r.through = m.Root.OpSeq - 1
			if r.through < r.before.Current.Through {
				return wire.ErrConflict
			}
			r.wait(m.At, "binding")
			break
		}
	}
	for _, m := range regs {
		if m.Root.OpSeq > r.through {
			break
		}
		if m.Provisional {
			continue
		}
		d := r.resources[Key(m.Scope)]
		if m.Purpose == "price" && d != nil && !d.retired {
			for _, meter := range d.t.Meters {
				n, e := store.Scalar(ctx, tx, "SELECT COUNT(*) FROM meter_price WHERE stream_key=? AND command_id=? AND state='pending'", meter.Stream.Key(), m.ID)
				if e != nil {
					return e
				}
				if n > 0 {
					m.Busy = true
					break
				}
			}
		}
		if m.Busy {
			r.sweep.busy[m.Root.OpSeq] = true
			r.wait(m.At, "operation")
			r.open++
		}
		for _, action := range m.Actions {
			purpose, end := d.need(m, action)
			if purpose == "prior" {
				prior := d.active.Grant
				r.keep = append(r.keep, wire.Retain(prior.Scope, prior.Step, "receipt", 0))
				continue
			}
			if m.Busy && purpose == "" && (d == nil || !d.retired) {
				purpose = "finish"
			}
			if purpose != "" {
				r.keep = append(r.keep, wire.Retain(m.Scope, m.Step(action), purpose, end))
			}
			if action == "limiter" && d != nil && !d.retired && d.t.PendingLimit != nil && d.t.PendingLimit.Step.OpID == m.Op {
				cmd := d.t.PendingLimit
				if cmd.Step.Root != m.Root || !cmd.Valid() {
					return wire.ErrConflict
				}
				r.keep = append(r.keep, wire.Retain(cmd.Scope, cmd.Step, "retry", 0))
				r.wait(m.At, "limiter")
			}
		}
	}
	return nil
}

func (d *dependency) covers(st wire.Step) bool {
	if d == nil {
		return false
	}
	if d.retired && d.terminal {
		return true
	}
	switch st.Action {
	case wire.Online, wire.Autonomous, wire.Candidate, "restrict":
		return d.active.Grant.Permit.AuthorityRev > st.TargetRev || stopped(d.row, d.t.Scope, st.TargetRev)
	}
	return false
}
func (r *retention) history(ctx context.Context, tx *sql.Tx) error {
	rows, e := store.Rows(ctx, tx, `SELECT s.*,p.state AS prep_state,p.command_id AS prep_cmd
 FROM resource_step s FORCE INDEX(idx_resource_close) LEFT JOIN resource_preparation p ON p.scope_key=s.scope_key
 WHERE s.site_key=? AND s.op_seq<=? ORDER BY s.op_seq,s.command_id`, r.site.Key(), r.through)
	if e != nil {
		return e
	}
	// A physical termination is independent of order in the command table.
	for _, v := range rows {
		if v.S("action") != "retire" || v.S("state") != "applied" {
			continue
		}
		d := r.resources[v.S("scope_key")]
		if d == nil || !d.retired {
			continue
		}
		var proof wire.Applied
		if json.Unmarshal([]byte(v.S("receipt")), &proof) != nil || proof.Result != "DONE" || proof.Proof == "" || proof.Scope.Key() != d.t.Scope.Key() || proof.Step.CommandID != v.S("command_id") || proof.Step.Digest != v.S("digest") {
			return wire.ErrReconcile
		}
		d.terminal = true
	}
	for _, v := range rows {
		x, e := control.ReadDecision(v, r.site)
		if e != nil {
			return e
		}
		st := x.Step
		r.sweep.observe(r, x, v)
		d := r.resources[v.S("scope_key")]
		state := v.S("state")
		switch state {
		case "applied", "planned", "rejected", "superseded", "verify":
		default:
			return wire.ErrReconcile
		}
		// Physical retirement can outlive the stop revision which initiated
		// it. Only its exact request may be retried until a durable reply.
		if d != nil && !d.retired && st.Action == "retire" && x.Scope == d.t.Scope && (state == "planned" || state == "applied") {
			allowed := r.before.Current.Check(x.Scope, st, 0)
			var proof wire.Applied
			if allowed == wire.Closed || state == "applied" && !operationReceipt(v.S("receipt"), wire.ResourceCommand{Scope: x.Scope, Step: st}, &proof) {
				return wire.ErrReconcile
			}
			use := "receipt"
			if state == "planned" && allowed == wire.Executable {
				use = "retry"
			}
			r.keep = append(r.keep, wire.Retain(x.Scope, st, use, 0))
			r.wait(v.I("updated_at"), "retirement")
			continue
		}
		if d != nil && state == "applied" && (d.removing && (st.Action == "retire" || st.Action == "restrict") ||
			d.lastStopped && d.retired && st.Action == "retire") {
			if r.before.Current.Check(x.Scope, st, 0) == wire.Closed {
				// Closing before this deletion request does not allow reopening. The
				// original stop proof lives independently on resource_authority.
				continue
			}
			r.keep = append(r.keep, wire.Retain(x.Scope, st, "receipt", 0))
			continue
		}
		if pending, ok := r.pending[st.CommandID]; ok {
			if pending != st {
				return wire.ErrConflict
			}
			r.evidence[st.CommandID] = true
			delete(r.pending, st.CommandID)
			// Normal renewals already have exact successor coverage; never make
			// a new manifest just because their version changed.
			if d != nil && !d.retired && d.t.OpID == st.OpID && (st.Action == wire.Online || st.Action == wire.Autonomous) {
				continue
			}
			k := wire.Retain(x.Scope, st, "retry", 0)
			if d != nil && st.Action == wire.Candidate && d.t.OpID == st.OpID {
				k.Until = d.t.ActivationUntil
			}
			r.keep = append(r.keep, k)
			continue
		}
		if state == "applied" {
			if st.Action == "prepare" && v.S("prep_cmd") == st.CommandID && v.S("prep_state") == "ready" && (d == nil || !d.retired) {
				r.wait(v.I("updated_at"), "preparation")
				r.keep = append(r.keep, wire.Retain(x.Scope, st, "receipt", 0))
			}
			var proof wire.Applied
			if wire.Strict([]byte(v.S("receipt")), &proof) != nil || proof.Scope != x.Scope || proof.Step != st || proof.Proof == "" || proof.AppliedRev != st.TargetRev {
				return wire.ErrReconcile
			}
			// The publication journal can disappear before the final member's ACK.
			// Keep the exact operation receipts independently of its desired path.
			if r.awaiting[st.OpSeq] && (st.Action == "prepare" || st.Action == wire.Candidate) {
				r.keep = append(r.keep, wire.Retain(x.Scope, st, "receipt", 0))
			}
			continue
		}
		if state == "rejected" {
			var rejected wire.Applied
			if wire.Strict([]byte(v.S("receipt")), &rejected) != nil || !rejected.RejectedListen(x.Scope, st) {
				return wire.ErrReconcile
			}
			continue
		}
		if state != "verify" && (d.covers(st) || st.Action == "prepare" && v.S("prep_state") == "cancelled" && v.S("prep_cmd") == st.CommandID) {
			continue
		}
		// Never guess that an orphaned or superseded send failed. Keep its
		// original body and deadline, without independently allowing execution.
		r.wait(v.I("updated_at"), "unverified")
		r.keep = append(r.keep, wire.Retain(x.Scope, st, "receipt", 0))
	}
	for _, st := range r.pending {
		if st.OpSeq <= r.through && r.before.Current.Through < st.OpSeq {
			return wire.ErrReconcile
		}
	}
	return nil
}

func project(ctx context.Context, db *store.DB, site wire.Site) (retention, error) {
	r := retention{site: site, resources: map[string]*dependency{}, pending: map[string]wire.Step{}, evidence: map[string]bool{}}
	tx, e := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if e != nil {
		return r, e
	}
	defer tx.Rollback()
	c, e := store.Allocation(ctx, tx, false)
	if e != nil {
		return r, e
	}
	if c.Installation != site.InstallationID {
		return r, wire.ErrConflict
	}
	progress, e := control.Progress(ctx, tx, site, false)
	if e != nil {
		return r, e
	}
	if r.before, e = control.DecodeWindow(progress, site); e != nil {
		return r, e
	}
	r.through = r.before.Current.Through
	r.number = progress.I("batch_no")
	r.sweep.start(progress)
	regs, e := control.Registrations(ctx, tx, site, c.Last)
	if e != nil {
		return r, e
	}
	r.sweep.regs = regs
	if e = r.facts(ctx, tx); e != nil {
		return r, e
	}
	if e = r.registrations(ctx, tx, regs); e != nil {
		return r, e
	}
	if e = r.participants(ctx, tx); e != nil {
		return r, e
	}
	if e = r.history(ctx, tx); e != nil {
		return r, e
	}
	if e = tx.Commit(); e != nil {
		return r, e
	}
	return r, nil
}

func (r *retention) proposal() (wire.Manifest, error) {
	old := r.before.Current
	if r.through == 0 {
		return wire.Manifest{}, nil
	}
	limit, items := r.through, r.keep
	m, e := wire.NewManifest(r.site, r.number+1, limit, old.Digest, items)
	// Never truncate an exception list. Reduce the covered prefix at
	// root boundaries, or retain the last valid state until it will fit.
	if e == wire.ErrRestricted {
		cut := slices.Clone(items)
		slices.SortFunc(cut, func(a, b wire.Retained) int {
			if a.OpSeq < b.OpSeq {
				return -1
			}
			if a.OpSeq > b.OpSeq {
				return 1
			}
			return 0
		})
		for e == wire.ErrRestricted && limit > old.Through && len(cut) > 0 {
			i := 0
			for i < len(cut) && cut[i].OpSeq <= old.Through {
				i++
			}
			if i == len(cut) {
				break
			}
			limit = cut[i+(len(cut)-i)/2].OpSeq - 1
			if limit == 0 {
				break
			}
			for len(cut) > 0 && cut[len(cut)-1].OpSeq > limit {
				cut = cut[:len(cut)-1]
			}
			r.wait(0, "manifest_limit")
			m, e = wire.NewManifest(r.site, r.number+1, limit, old.Digest, cut)
		}
	}
	if e != nil {
		return m, e
	}
	if !m.Extends(old) {
		return wire.Manifest{}, wire.ErrReconcile
	}
	if old.Through == m.Through && slices.Equal(old.Keep, m.Keep) {
		return wire.Manifest{}, nil
	}
	return m, nil
}

// The durable member rows identify the complete participant set. Consult
// the other sites in this same consistent read, without locking them.
func (r *retention) participants(ctx context.Context, tx *sql.Tx) error {
	rows, e := store.Rows(ctx, tx, `SELECT b.op_seq,b.op_id,a.* FROM
 (SELECT DISTINCT installation_key,op_seq FROM authority_member FORCE INDEX(idx_member_sweep) WHERE site_key=? AND op_seq<=?) local_ops
 JOIN authority_member b USING(installation_key,op_seq)
 JOIN resource_authority a ON a.scope_key=b.scope_key
 WHERE a.purpose<>'retired' AND BINARY JSON_UNQUOTE(JSON_EXTRACT(a.goal,'$.opId'))=b.op_id`, r.site.Key(), r.through)
	if e != nil {
		return e
	}
	r.awaiting = map[int64]bool{}
	for _, v := range rows {
		t, e := Decode(v)
		if e != nil {
			return e
		}
		if stopped(v, t.Scope, 1) {
			continue
		}
		var completed effective
		if x := v.S("effective"); x != "" {
			if json.Unmarshal([]byte(x), &completed) != nil {
				return wire.ErrConflict
			}
			a := completed.Grant
			if a.Step.OpID == t.OpID && a.Step.OpSeq == v.I("op_seq") && a.Scope.Key() == t.Scope.Key() && a.Permit.Committed && completed.Receipt.Step == a.Step && completed.Receipt.Proof != "" {
				continue
			}
		}
		r.awaiting[v.I("op_seq")] = true
	}
	return nil
}
