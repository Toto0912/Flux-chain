package permission

import (
	"context"
	"database/sql"
	"encoding/json"
	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"slices"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func verify(x wire.Applied, s wire.Scope, step wire.Step, until, at int64, stop bool) bool {
	if x.Closed != nil || x.Scope != s || x.Step != step || x.Proof == "" || x.AppliedRev != step.TargetRev {
		return false
	}
	if stop {
		return x.Result == "BLOCKED"
	}
	return x.Result == "APPLIED" && x.AppliedUntil > at && x.AppliedUntil <= until
}
func (k Work) retry(ctx context.Context, q store.Queryer, attempt, at int64, reason string) error {
	// A pending receipt can hold an entire published dependency chain.
	// Retry that exact step on a live connection between settlement ticks.
	// Disconnected nodes keep the longer backoff and wake on reconnect.
	delay := min(int64(30000), 500<<min(6, attempt))
	if reason == "unconfirmed" || reason == "receipt" {
		delay = min(delay, 5000)
	}
	_, e := q.ExecContext(ctx, `UPDATE node_authority_sync SET due_at=?,attempt=attempt+1,reason=?,updated_at=? WHERE state='due' AND `+byWork, append([]any{at + delay, reason, at}, k.args()...)...)
	return e
}
func (r *Runner) ack(ctx context.Context, b batch, results []wire.Applied, at int64) error {
	k := b.Work
	if len(results) != len(b.Stops)+len(b.Items) {
		return wire.ErrReconcile
	}
	var wake []wire.Scope
	var completed bool
	e := r.DB.Tx(ctx, func(tx *sql.Tx) error {
		v, e := k.read(ctx, tx, true)
		if e != nil {
			return e
		}
		if work(v) != k || v.S("state") != "due" || v.S("pending") != jsonText(b) {
			return store.ErrConflict
		}
		if k.Block {
			for _, result := range results {
				if result.Result == wire.OperationClosed || v.S("reason") == "history_check" {
					// retryStop may register a new root. Take the sequence row before
					// NoteClosed locks the reclaim window, matching BeginIntent.
					if _, e = store.Allocation(ctx, tx, true); e != nil {
						return e
					}
					break
				}
			}
		}
		next := b
		next.Items = nil
		next.Stops = nil
		applied := k.Rev
		if k.Block {
			applied = v.I("deny_rev")
		}
		var stale []wire.Authority
		var closed bool
		for i, x := range results {
			if x.Result == wire.OperationClosed {
				var s wire.Scope
				var st wire.Step
				if k.Block {
					s, st = b.Stops[i].Scope, b.Stops[i].Step
				} else {
					s, st = b.Items[i].Scope, b.Items[i].Step
				}
				if !x.ClosedFor(s, st) {
					return wire.ErrConflict
				}
				if _, e = control.NoteClosed(ctx, tx, x, at, true); e != nil {
					return e
				}
				closed = true
				continue
			}
			if k.Block {
				s := b.Stops[i]
				if !verify(x, s.Scope, s.Step, 0, at, true) {
					next.Stops = append(next.Stops, s)
					continue
				}
				e = store.RequireOne(ctx, tx, `UPDATE resource_authority SET applied_rev=?,applied_until=0,planned_until=0,blocked_at=?,verified_at=?,receipt=?,stop_proof=? WHERE scope_key=? AND instance_id=? AND authority_rev<?`, applied, at, at, jsonText(x), jsonText(x), Key(x.Scope), b.Site.InstanceID, applied)
			} else {
				a := b.Items[i]
				end, err := a.Permit.Deadline(a.Scope, *b.Wallet)
				if err != nil {
					return err
				}
				if !verify(x, a.Scope, a.Step, end, at, false) {
					if x.Result == "UNCONFIRMED" && x.Scope == a.Scope && x.Step == a.Step && (a.Permit.Mode == wire.Candidate || a.Permit.Committed) && x.Reason == "wallet_obsolete" {
						stale = append(stale, a)
						continue
					}
					next.Items = append(next.Items, a)
					continue
				}
				e = store.RequireOne(ctx, tx, `UPDATE resource_authority SET applied_rev=?,applied_until=?,planned_until=?,blocked_at=NULL,verified_at=?,receipt=? WHERE scope_key=? AND instance_id=? AND authority_rev=? AND policy_epoch=? AND mode_epoch=? AND purpose<>'retired'`, applied, x.AppliedUntil, x.AppliedUntil, at, jsonText(x), Key(x.Scope), b.Site.InstanceID, k.Rev, x.Scope.PolicyEpoch, a.Permit.ModeEpoch)
				if a.Permit.Mode != wire.Candidate {
					next.Due = wire.Earliest(next.Due, x.AppliedUntil)
				}
				wake = append(wake, x.Scope)
			}
			if e != nil {
				return e
			}
			if k.Block || x.Step.Action == wire.Candidate {
				if e = control.OwnerChanged(ctx, tx, k.Owner.OwnerKind, k.Owner.OwnerID); e != nil {
					return e
				}
			}
			if e = kernelAck(ctx, tx, x, at); e != nil {
				return e
			}
			if e = store.RequireOne(ctx, tx, `UPDATE resource_step SET receipt=?,state='applied',updated_at=? WHERE command_id=? AND digest=? AND target_rev=?`, jsonText(x), at, x.Step.CommandID, x.Step.Digest, x.AppliedRev); e != nil {
				return e
			}
			if !k.Block {
				if e = saveEffective(ctx, tx, b.Items[i], x); e != nil {
					return e
				}
			}
		}
		if closed || v.S("reason") == "history_check" {
			// Do not redeliver this member. Other members have been committed
			// independently; preserve the exact undecided requests as evidence.
			if k.Block {
				return retryStop(ctx, tx, k, v, at)
			}
			if len(next.Items) > 0 {
				next.Items = append(next.Items, stale...)
				return k.update(ctx, tx, Row{"pending": jsonText(next), "reason": "history_check", "updated_at": at, "due_at": at + 500})
			}
			return k.update(ctx, tx, Row{"state": "verify", "reason": "history_check", "updated_at": at, "pending": nil, "due_at": nil})
		}
		// Unknown results retain their original command. Only a positive
		// not-started response permits rebuilding a superseded wallet.
		if len(stale) > 0 && len(next.Items) == 0 {
			for _, key := range b.Waiting {
				if e = store.RequireOne(ctx, tx, "UPDATE resource_authority SET verified_at=NULL WHERE scope_key=?", key); e != nil {
					return e
				}
			}
			for _, a := range stale {
				if a.Permit.Mode == wire.Candidate {
					// The node durably rejected this individual command.
					// Replace only its wallet, never the original execution window.
					row, e := store.One(ctx, tx, "SELECT * FROM resource_authority WHERE scope_key=? AND authority_rev=? AND purpose='candidate' FOR UPDATE", Key(a.Scope), a.Step.TargetRev)
					if e != nil {
						return e
					}
					t, e := Decode(row)
					if e != nil {
						return e
					}
					until, e := a.Permit.Deadline(a.Scope, *b.Wallet)
					if e != nil {
						return e
					}
					t.ActivationUntil = min(t.ActivationUntil, until)
					if e = store.RequireOne(ctx, tx, "UPDATE resource_authority SET goal=? WHERE scope_key=? AND authority_rev=?", jsonText(t), Key(a.Scope), a.Step.TargetRev); e != nil {
						return e
					}
				}
				if e = store.RequireOne(ctx, tx, "UPDATE resource_authority SET verified_at=NULL WHERE scope_key=? AND authority_rev=?", Key(a.Scope), a.Step.TargetRev); e != nil {
					return e
				}
				if e = store.RequireOne(ctx, tx, "UPDATE resource_step SET state='superseded',updated_at=? WHERE command_id=? AND digest=?", at, a.Step.CommandID, a.Step.Digest); e != nil {
					return e
				}
			}
			return k.update(ctx, tx, Row{"state": "due", "sync_rev": k.Rev + 1, "due_at": at + min(int64(5000), 500<<min(4, v.I("attempt"))), "next_refresh_at": store.OptionalTime(next.Due), "reason": "repair", "pending": nil, "attempt": v.I("attempt") + 1, "updated_at": at})
		}
		next.Items = append(next.Items, stale...)
		if len(next.Stops)+len(next.Items) > 0 {
			if e = k.update(ctx, tx, Row{"pending": jsonText(next)}); e != nil {
				return e
			}
			return k.retry(ctx, tx, v.I("attempt"), at, "unconfirmed")
		}
		if len(b.Waiting) > 0 {
			return k.wait(ctx, tx, b.Waiting, at, next.Due)
		}
		// A second physical port may have disappeared during this batch.
		// Its observation was retained independently of the first receipt.
		if !k.Block {
			left, e := store.Scalar(ctx, tx, `SELECT COUNT(*) FROM resource_authority WHERE node_id=? AND owner_kind=? AND owner_id=? AND purpose='current' AND blocked_at IS NULL AND verified_at IS NULL AND applied_rev>0`, k.Node, k.Owner.OwnerKind, k.Owner.OwnerID)
			if e != nil {
				return e
			}
			if left > 0 {
				return k.update(ctx, tx, Row{"sync_rev": k.Rev + 1, "state": "due", "reason": "repair", "attempt": 0, "due_at": at, "updated_at": at, "pending": nil, "next_refresh_at": store.OptionalTime(next.Due)})
			}
		}
		state := "idle"
		if k.Block {
			state = "blocked"
		}
		value := Row{"applied_rev": applied, "state": state, "attempt": 0, "updated_at": at, "reason": nil, "due_at": nil, "next_refresh_at": store.OptionalTime(next.Due), "pending": nil}
		if k.Block && applied < k.Rev && v.I("approved_after") >= applied {
			value["state"] = "due"
			value["due_at"] = at
		}
		completed = state == "idle"
		return k.update(ctx, tx, value)
	})
	if e != nil || len(wake) == 0 {
		return e
	}
	// Re-evaluate only direct parents when a member's confirmed deadline changed.
	rows, e := resources(ctx, r.DB, k.Owner)
	if e != nil {
		return e
	}
	proofs := lookupReceipts(rows)
	var notified []int64
	for _, s := range wake {
		for _, node := range affected(rows, s, proofs) {
			if slices.Contains(notified, node) {
				continue
			}
			notified = append(notified, node)
			_, e = r.DB.ExecContext(ctx, `UPDATE node_authority_sync SET sync_rev=sync_rev+IF(state='dependency',0,1),reason=IF(state='dependency',reason,'dependency'),state='due',attempt=0,due_at=?,updated_at=?,pending=NULL WHERE node_id=? AND scope_kind=? AND scope_id=? AND state IN ('idle','dependency','expired') AND deny_rev<=applied_rev`, at, at, node, k.Owner.OwnerKind, k.Owner.OwnerID)
			if e != nil {
				return e
			}
		}
	}
	if completed {
		return r.recheckDownstream(ctx, k, rows, proofs, at)
	}
	return nil
}

// A child can finish while its parent still has an immutable command in
// flight. The child's wake cannot replace that command. After the parent
// commits, compare the new proof with the deadline used to build it.
func (r *Runner) recheckDownstream(ctx context.Context, k Work, rows []Row, proofs map[string]wire.Applied, at int64) error {
	for _, row := range rows {
		if row.I("node_id") != k.Node || row.I("applied_rev") != k.Rev || row.S("purpose") != "current" {
			continue
		}
		t, err := Decode(row)
		if err != nil || len(t.Required) == 0 || t.Mode == wire.Candidate {
			continue
		}
		prev, ok := proofs[t.Scope.Key()]
		down, err := deadline(t, proofs, at)
		if !ok || err != nil || down <= prev.AppliedUntil {
			continue
		}
		// The first part of a batch may already have been acknowledged
		// before a retry. Its original decision also distinguishes a local
		// cutoff from an actual change in the downstream proof.
		var current effective
		if json.Unmarshal([]byte(row.S("effective")), &current) != nil ||
			current.Grant.Step != prev.Step || current.Grant.Scope != t.Scope || current.Receipt.Step != prev.Step ||
			!slices.Equal(current.Required, t.Required) || !current.Grant.Step.Matches(t.Scope, current.Grant.Payload()) {
			return wire.ErrConflict
		}
		if current.Grant.Permit.DownstreamUntil != prev.AppliedUntil {
			continue
		}
		_, err = r.DB.ExecContext(ctx, `UPDATE node_authority_sync SET sync_rev=sync_rev+1,reason='dependency',state='due',attempt=0,due_at=?,updated_at=?
 WHERE node_id=? AND scope_kind=? AND scope_id=? AND sync_rev=? AND state='idle' AND deny_rev<=applied_rev`, at, at, k.Node, k.Owner.OwnerKind, k.Owner.OwnerID, k.Rev)
		return err
	}
	return nil
}

// A still-required restriction is an independent new decision. A closed
// result cannot satisfy it, or reactivate any previously disabled member.
func retryStop(ctx context.Context, tx *sql.Tx, k Work, v Row, at int64) error {
	if !k.Block || v.I("deny_rev") <= v.I("applied_rev") {
		return wire.ErrConflict
	}
	var members []control.Member
	rows, e := store.Rows(ctx, tx, "SELECT scope_key,instance_id,goal FROM resource_authority WHERE node_id=? AND owner_kind=? AND owner_id=? AND purpose<>'retired' ORDER BY scope_key", k.Node, k.Owner.OwnerKind, k.Owner.OwnerID)
	if e != nil {
		return e
	}
	rev := k.Rev + 1
	for _, row := range rows {
		t, e := Decode(row)
		if e != nil {
			return e
		}
		s := t.Scope
		members = append(members, control.StopMembers(s, rev)...)
	}
	if len(members) == 0 {
		return k.update(ctx, tx, Row{"state": "verify", "pending": nil, "reason": "history_check", "due_at": nil})
	}
	if e = k.update(ctx, tx, Row{"deny_rev": rev, "sync_rev": rev, "pending": nil, "due_at": at, "reason": "stop_recheck", "updated_at": at}); e != nil {
		return e
	}
	_, e = control.BeginIntent(ctx, tx, control.Plan{ID: wire.ID(), Owner: k.Owner, Purpose: "restrict", Members: members, Digest: wire.Fingerprint("stop-recheck", []any{k, rev, at})}, at)
	return e
}
