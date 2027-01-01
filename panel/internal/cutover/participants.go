package cutover

import (
	"context"
	"fmt"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"github.com/Toto0912/Flux-chain/shared/handoff"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// Reopening an active converted site uses the sealed decision and the
// original SQL receipts. Do not require the old keys or currently online
// nodes here. Both can legitimately change after normal management resumes.
func (r Record) verifyActivation(ctx context.Context, q store.Queryer) error {
	if r.Batch == "new" {
		if r.Backup != "" || r.Origin != nil || r.Decision != nil || r.Phase != Active && r.Phase != Armed {
			return ErrScope
		}
		return nil
	}
	if r.Origin == nil || r.Origin.Batch != r.Batch || r.Origin.Plan != r.Plan || r.Origin.Backup != r.Backup || r.Origin.Server != r.Server || r.Origin.Database != r.Database {
		return ErrScope
	}
	if r.Phase != Active {
		return nil
	}
	if r.Decision == nil || r.Decided <= 0 || r.Completed < r.Decided || r.ReceiptHash == "" {
		return ErrScope
	}
	r.Phase = Taking
	if r.CheckScope() != nil {
		return ErrScope
	}
	facts, e := r.Commits(ctx, q)
	if e != nil || Fingerprint(facts) != r.ReceiptHash {
		return ErrScope
	}
	missing, e := r.Pending(facts)
	if e != nil || len(missing) != 0 {
		return ErrScope
	}
	return nil
}

func (r *Record) ConfirmHosts(keys map[int64]string, pins map[int64]Node, req Request) error {
	v := r.Origin
	if v == nil || r.Decision != nil || req.Isolation != v.Isolation || v.Check(keys) != nil {
		return ErrScope
	}
	if r.Onsite == nil {
		r.Onsite = map[int64]handoff.Result{}
	}
	for _, x := range req.Records {
		n := x.Request.Node
		if x.Request.Step != handoff.Activate || x.Request.Scope != v.Activation() || !x.Follows(v.Stopped[n]) || x.Check(keys[n], v.Package, x.Request) != nil {
			return fmt.Errorf("%w (%s)", handoff.ErrMismatch, handoff.Participant(n))
		}
		if old, ok := r.Onsite[n]; ok && old != x {
			return handoff.ErrMismatch
		}
		if n == 0 && x.Instance != r.Installation {
			return ErrScope
		}
		r.Onsite[n] = x
	}
	if _, ok := r.Onsite[0]; !ok {
		return handoff.ErrMismatch
	}
	for n, p := range pins {
		x, ok := r.Onsite[n]
		if !ok || p.Instance == "" || p.Instance != x.Instance {
			return fmt.Errorf("节点 %d 实际实例与交接材料不符", n)
		}
	}
	if !req.Partial && (len(pins)+1 != len(keys) || len(r.Onsite) != len(keys)) {
		return ErrScope
	}
	return nil
}

func (r Record) ConfirmCommit(ctx context.Context, db *store.DB, secret string, req Request) error {
	v := r.Origin
	if v == nil || r.Decision == nil || len(req.Records) != 1 || !req.Verified || r.Phase != Taking || req.Batch != r.Batch {
		return ErrScope
	}
	x := req.Records[0]
	n := x.Request.Node
	participant := handoff.Participant(n)
	keys, e := store.ParticipantKeys(ctx, db, secret)
	if e != nil {
		return e
	}
	want := r.expected(participant)
	if x.Request.Step != handoff.Commit || x.Request.Round != want.Number || x.Request.Sent < want.Since || x.Request.Scope != want.Scope || !x.Follows(r.Onsite[n]) || x.Check(keys[n], v.Package, x.Request) != nil || x.Instance != r.Decision.Participants[participant] {
		return fmt.Errorf("%w (%s)", handoff.ErrMismatch, participant)
	}
	return r.Commit(ctx, db, wire.LocalCommit{Batch: r.Batch, Participant: participant, DecisionDigest: want.Scope, InstanceID: x.Instance, RunningVersion: v.Package.Version, Committed: true, VerifiedAt: x.Request.Sent, RecordDigest: handoff.Hash(x)})
}
