package permission

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"github.com/Toto0912/Flux-chain/panel/internal/control"

	"slices"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

type Work struct {
	Node  int64
	Owner wire.Owner
	Rev   int64
	Block bool
}

func work(r Row) Work {
	return Work{r.I("node_id"), wire.Owner{OwnerKind: r.S("scope_kind"), OwnerID: r.I("scope_id")}, r.I("sync_rev"), r.I("deny_rev") > r.I("applied_rev")}
}

type batch struct {
	Work    Work
	Wallet  *wire.Wallet
	Site    wire.Site
	Items   []wire.Authority
	Stops   []wire.Restriction
	Due     int64
	Until   int64
	Waiting []string
}

const byWork = `node_id=? AND scope_kind=? AND scope_id=? AND sync_rev=?`

func (k Work) args() []any { return []any{k.Node, k.Owner.OwnerKind, k.Owner.OwnerID, k.Rev} }
func (k Work) update(ctx context.Context, q store.Queryer, values Row) error {
	return store.Update(ctx, q, "node_authority_sync", values, byWork, k.args()...)
}
func (k Work) read(ctx context.Context, q store.Queryer, lock bool) (Row, error) {
	s := "SELECT * FROM node_authority_sync WHERE " + byWork
	if lock {
		s += " FOR UPDATE"
	}
	return store.One(ctx, q, s, k.args()...)
}
func resources(ctx context.Context, q store.Queryer, o wire.Owner) ([]Row, error) {
	return store.Rows(ctx, q, `SELECT * FROM resource_authority WHERE owner_kind=? AND owner_id=? AND purpose<>'retired' ORDER BY node_id,scope_key`, o.OwnerKind, o.OwnerID)
}

// recordStep fixes the payload before any send. The immutable command ID
// outlives an entire transport batch and its connection.
func recordStep(ctx context.Context, tx *sql.Tx, s wire.Scope, st wire.Step, value any, at int64) error {
	if len(st.OpID) > 96 || !st.Valid() || !st.Root.Valid() || st.Action == "inspect" || st.IntentDigest != wire.IntentID(st.OpID, s) {
		return wire.ErrInvalid
	}
	w, e := control.ReadWindow(ctx, tx, s.Object.Site, true)
	if e != nil {
		return e
	}
	if e = w.Check(s, st, at); e != nil {
		return e
	}
	root, e := control.ResumeIntent(ctx, tx, s, st.OpID, st.Action)
	if e != nil {
		return e
	}
	if root != st.Root {
		return wire.ErrConflict
	}
	ins, e := tx.ExecContext(ctx, `INSERT INTO resource_step(site_key,op_seq,command_id,op_id,intent_digest,step_id,node_id,scope_key,action,target_rev,digest,decision,state,updated_at)
 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,'planned',?) ON DUPLICATE KEY UPDATE command_id=command_id`, s.Object.Site.Key(), st.OpSeq, st.CommandID, st.OpID, st.IntentDigest, st.StepID, s.Object.Site.NodeID, Key(s), st.Action, st.TargetRev, st.Digest, jsonText(value), at)
	if e != nil {
		return e
	}
	r, e := store.One(ctx, tx, "SELECT digest FROM resource_step WHERE command_id=? AND op_seq=? AND site_key=? AND scope_key=? AND BINARY op_id=?", st.CommandID, st.OpSeq, s.Object.Site.Key(), Key(s), st.OpID)
	if e != nil {
		return e
	}
	if r.S("digest") != st.Digest {
		return wire.ErrConflict
	}
	if n, err := ins.RowsAffected(); err != nil {
		return err
	} else if n != 0 && (st.Action != wire.Online && st.Action != wire.Autonomous || w.Current.Check(s, st, at) != wire.Executable || st.OpSeq > w.Current.Through) {
		return control.Changed(ctx, tx, s.Object.Site)
	}
	return nil
}
func shorter(ctx context.Context, q store.Queryer, t Target) (int64, error) {
	return store.Scalar(ctx, q, `SELECT COALESCE(MIN(planned_limit),0) FROM billing_balance_state WHERE (subject_kind='user' AND subject_id=?) OR (subject_kind='grant' AND subject_id=?)`, t.UserID, t.GrantID)
}
func fence(ctx context.Context, q store.Queryer, r Row, t Target, epoch, at int64) (wire.Restriction, error) {
	rev := r.I("deny_rev")
	// A coalesced higher allowance cannot silently change the digest of a
	// revocation that might already have reached the node.
	saved, e := store.One(ctx, q, `SELECT stop_decision AS decision FROM resource_authority WHERE scope_key=? AND stop_decision IS NOT NULL`, Key(t.Scope))
	if e == nil {
		var x wire.Restriction
		if json.Unmarshal([]byte(saved.S("decision")), &x) != nil || !x.Valid() || !x.Step.Root.Valid() {
			return x, wire.ErrConflict
		}
		if x.Scope.Key() != t.Scope.Key() || x.DenyRev > rev {
			return x, wire.ErrConflict
		}
		if x.DenyRev == rev {
			return x, nil
		}
	}
	if e != nil && !errors.Is(e, sql.ErrNoRows) {
		return wire.Restriction{}, e
	}
	s := t.Scope
	s.PolicyEpoch = max(epoch, s.PolicyEpoch)
	x := wire.Restriction{Scope: s, ModeEpoch: max(t.ModeEpoch, r.I("mode_epoch")), DenyRev: rev, Reason: r.S("reason"), At: at}
	op := control.StopID(s, rev)
	x.Step = wire.NewStep(op, wire.IntentID(op, s), "stop", "restrict", s, rev, x.Payload())
	return x, nil
}
func (r *Runner) prepare(ctx context.Context, k Work, site wire.Site, sid string, at int64, wallets map[walletKey]*wire.Wallet) (batch, error) {
	b := batch{Work: k, Site: site}
	v, e := k.read(ctx, r.DB, false)
	if e != nil {
		return b, e
	}
	if v.S("state") != "due" || k != work(v) {
		return b, store.ErrConflict
	}
	if raw := v.S("pending"); raw != "" {
		if json.Unmarshal([]byte(raw), &b) != nil || b.Work != k || b.Site != site {
			return b, wire.ErrConflict
		}
		if !k.Block && b.Until <= at {
			return b, r.expired(ctx, k, at)
		}
		return b, nil
	}
	rows, e := resources(ctx, r.DB, k.Owner)
	if e != nil {
		return b, e
	}
	proofs := lookupReceipts(rows)
	it, e := ReadIntent(ctx, r.DB, k.Owner)
	if e != nil {
		return b, e
	}
	var l Limits
	if !k.Block {
		if ref := it.S("scope_ref"); ref != "" {
			m, err := loadMode(ctx, r.DB, ref, false)
			if err != nil {
				return b, err
			}
			if m.Phase != Checking && (m.Phase != Preparing || m.Plan.To != wire.Autonomous) {
				return b, k.blocked(ctx, r.DB, at)
			}
		}
		if it.S("intent") != Enabled || v.I("approved_after") < v.I("deny_rev") {
			return b, k.blocked(ctx, r.DB, at)
		}
		l, e = ReadLimits(ctx, r.DB)
		if e != nil {
			return b, e
		}
		// Use the same policy ceiling when deciding which dependencies
		// advanced and when actually issuing their parents' permits.
		for key, proof := range proofs {
			if proof.BaseAt > 0 {
				proof.AppliedUntil = min(proof.AppliedUntil, proof.BaseAt+l.Duration)
				proofs[key] = proof
			}
		}
	}
	for _, x := range rows {
		if x.I("node_id") != k.Node {
			continue
		}
		t, err := Decode(x)
		if err != nil {
			return b, err
		}
		if t.Scope.Object.Site != site {
			return b, wire.ErrRestricted
		}
		if k.Block {
			if x.I("applied_rev") >= v.I("deny_rev") && x.I("blocked_at") > 0 {
				continue
			}
			deny, err := fence(ctx, r.DB, v, t, it.I("policy_epoch"), at)
			if err != nil {
				return b, err
			}
			b.Stops = append(b.Stops, deny)
			continue
		}
		// A new confirmed downstream edge wakes its referring endpoints
		// only. Preserve the refresh clock for unrelated ports and probes.
		if v.S("reason") == "dependency" && x.I("verified_at") > 0 && x.I("blocked_at") == 0 && x.I("applied_until") > at {
			if proof, ok := proofs[t.Scope.Key()]; ok {
				down, e := deadline(t, proofs, at)
				if len(t.Required) == 0 || e == nil && proof.AppliedUntil >= down {
					b.Due = wire.Earliest(b.Due, v.I("next_refresh_at"), proof.AppliedUntil)
					continue
				}
			}
		}
		if v.S("reason") == "repair" && x.I("verified_at") > 0 {
			b.Due = wire.Earliest(b.Due, v.I("next_refresh_at"))
			continue
		}
		if x.I("applied_rev") == k.Rev && x.I("blocked_at") == 0 {
			b.Due = wire.Earliest(b.Due, v.I("next_refresh_at"))
			continue
		}
		// A held generation cannot be refreshed. An active drain may only
		// acknowledge a strictly earlier calendar cutoff, never a later
		// deadline or a new admission. A missing ACK blocks the calendar edit.
		if t.Purpose == "held" {
			continue
		}
		limit, err := shorter(ctx, r.DB, t)
		if err != nil {
			return b, err
		}
		if t.Purpose == "drain" && (limit <= at || limit >= x.I("applied_until") || limit >= t.DrainUntil || x.I("blocked_at") > 0) {
			continue
		}
		if t.Purpose == "candidate" && t.ActivationUntil <= at {
			return b, wire.ErrRestricted
		}
		if err = Check(ctx, r.DB, t, at); err != nil {
			return b, err
		}
		base := at
		for _, ref := range t.Required {
			if proof := proofs[ref.Key()]; proof.BaseAt > 0 {
				base = min(base, proof.BaseAt)
			}
		}
		down, err := deadline(t, proofs, at)
		if err != nil {
			b.Waiting = append(b.Waiting, x.S("scope_key"))
			continue
		}
		if r.VerifyLimit != nil && t.Purpose != "drain" {
			if err = r.VerifyLimit(ctx, &t); err != nil {
				return b, err
			}
		}
		if r.SyncPrices && t.Purpose == "current" {
			if err = r.Reprice(ctx, &t); err != nil {
				return b, err
			}
		}
		wk := walletKey{site, t.UserID, l.Cap}
		w := wallets[wk]
		if w == nil {
			snap, err := billing.Snapshot(ctx, r.DB, site, t.UserID, l.Cap)
			if err != nil {
				return b, err
			}
			r.coverage.reduce(site, sid, &snap)
			w = &snap
			wallets[wk] = w
		}
		if b.Wallet != nil && b.Wallet != w {
			return b, wire.ErrConflict
		}
		b.Wallet = w
		item, end, err := issue(t, *w, l, base, down, limit, k.Rev, v.I("deny_rev"), v.I("approved_after"), at)
		if err != nil {
			return b, err
		}
		b.Items = append(b.Items, item)
		b.Due = wire.Earliest(b.Due, Refreshed(l, t, at, end))
		b.Until = wire.Earliest(b.Until, end)
	}
	e = r.DB.Tx(ctx, func(tx *sql.Tx) error {
		// Serialize the final grant with a concurrent reset-day edit. Both
		// transactions lock the balance before the outbox. No network call here.
		for _, a := range b.Items {
			cutoff, e := store.Rows(ctx, tx, "SELECT next_reset_at,planned_limit FROM billing_balance_state WHERE (subject_kind='user' AND subject_id=?) OR (subject_kind='grant' AND subject_id=?) ORDER BY subject_kind DESC FOR UPDATE", a.Permit.UserID, a.Permit.GrantID)
			if e != nil {
				return e
			}
			end, e := a.Permit.Deadline(a.Scope, *b.Wallet)
			if e != nil {
				return e
			}
			for _, row := range cutoff {
				if limit := wire.Earliest(row.I("next_reset_at"), row.I("planned_limit")); limit > 0 && end > limit {
					return store.ErrConflict
				}
			}
		}
		current, e := k.read(ctx, tx, true)
		if e != nil {
			return e
		}
		if current.S("state") != "due" || current.S("pending") != "" || work(current) != k {
			return store.ErrConflict
		}
		if len(b.Stops) == 0 && len(b.Items) == 0 {
			if len(b.Waiting) > 0 {
				return k.wait(ctx, tx, b.Waiting, at, b.Due)
			}
			return k.update(ctx, tx, Row{"state": "idle", "due_at": nil, "next_refresh_at": store.OptionalTime(b.Due), "applied_rev": k.Rev, "updated_at": at})
		}
		for i, a := range b.Items {
			root, err := control.ResumeIntent(ctx, tx, a.Scope, a.Step.OpID, a.Step.Action)
			if err != nil {
				return err
			}
			a.Step = a.Step.Bind(root, a.Scope, a.Payload())
			b.Items[i] = a
			if e = recordStep(ctx, tx, a.Scope, a.Step, a, at); e != nil {
				return e
			}
			end, err := a.Permit.Deadline(a.Scope, *b.Wallet)
			if err != nil {
				return err
			}
			// The previous effective deadline is not reduced until receipt. A lost
			// command may already run, so include every outstanding exposure.
			if e = store.RequireOne(ctx, tx, `UPDATE resource_authority SET authority_rev=?,planned_until=GREATEST(planned_until,?),blocked_at=NULL WHERE scope_key=? AND authority_rev<=? AND policy_epoch=? AND mode_epoch=? AND purpose<>'retired'`, k.Rev, end, Key(a.Scope), k.Rev, a.Scope.PolicyEpoch, a.Permit.ModeEpoch); e != nil {
				return e
			}
		}
		for i, x := range b.Stops {
			root, err := control.ResumeIntent(ctx, tx, x.Scope, x.Step.OpID, x.Step.Action)
			if err != nil {
				return err
			}
			if x.Step.Root != (wire.Root{}) && x.Step.Root != root {
				return wire.ErrConflict
			}
			x.Step = x.Step.Bind(root, x.Scope, x.Payload())
			b.Stops[i] = x
			if e = recordStep(ctx, tx, x.Scope, x.Step, x, at); e != nil {
				return e
			}
			if e = store.RequireOne(ctx, tx, "UPDATE resource_authority SET stop_decision=?,stop_proof=NULL WHERE scope_key=? AND instance_id=? AND purpose<>'retired'", jsonText(x), Key(x.Scope), site.InstanceID); e != nil {
				return e
			}
		}
		return k.update(ctx, tx, Row{"pending": jsonText(b), "updated_at": at})
	})
	return b, e
}

// Downstream ACKs can land while this node is preparing other ports.
// Re-read under the task lock: an earlier wake is then visible here, a
// later one must wait for our committed dependency marker. Keep the same
// sync revision so that successful siblings do not run a second time.
func (k Work) wait(ctx context.Context, q store.Queryer, keys []string, at, due int64) error {
	rows, e := resources(ctx, q, k.Owner)
	if e != nil {
		return e
	}
	receipts := lookupReceipts(rows)
	for _, v := range rows {
		if v.I("node_id") != k.Node || !slices.Contains(keys, v.S("scope_key")) {
			continue
		}
		t, err := Decode(v)
		if err != nil {
			return err
		}
		if _, err = deadline(t, receipts, at); err == nil {
			return k.update(ctx, q, Row{"state": "due", "due_at": at, "updated_at": at, "next_refresh_at": store.OptionalTime(due), "pending": nil})
		}
	}
	return k.update(ctx, q, Row{"state": "dependency", "due_at": nil, "next_refresh_at": wire.Earliest(at+60000, due), "updated_at": at, "pending": nil})
}
func (k Work) blocked(ctx context.Context, q store.Queryer, at int64) error {
	if e := k.update(ctx, q, Row{"state": "blocked", "due_at": nil, "next_refresh_at": nil, "updated_at": at, "pending": nil}); e != nil {
		return e
	}
	return wire.ErrRestricted
}
func (r *Runner) expired(ctx context.Context, k Work, at int64) error {
	if e := k.update(ctx, r.DB, Row{"state": "expired", "due_at": nil, "next_refresh_at": at + time.Second.Milliseconds(), "updated_at": at, "pending": nil}); e != nil {
		return e
	}
	return wire.ErrRestricted
}

type walletKey struct {
	site wire.Site
	user int64
	cap  uint64
}
