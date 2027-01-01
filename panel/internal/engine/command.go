package engine

import (
	"context"
	"database/sql"
	"errors"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"strings"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

// Log the exact command before handing it to the transport. The request
// digest commits to the ephemeral keys but the request itself is not stored.
func (j *Job) StartCommand(ctx context.Context, db *store.DB, p Peer, q nft.PlanRequest) error {
	now := time.Now().UnixMilli()
	return db.Tx(ctx, func(tx *sql.Tx) error {
		if e := store.RequireOne(ctx, tx, `UPDATE engine_operation_node SET phase='PLANNED',session_id=?,boot_id=?,expected_digest=?,ack=0,updated_at=?
 WHERE op_id=? AND node_id=?`, p.SID, p.BootID, q.PlanDigest, now, j.Op, p.Node); e != nil {
			return e
		}
		_, e := tx.ExecContext(ctx, `INSERT INTO engine_operation_command(command_id,op_id,node_id,action,step_id,request_digest,expected_digest,session_id,boot_id,phase,attempt_count,updated_at) VALUES(?,?,?,?,?,?,?,?,?,'PLANNED',1,?) ON DUPLICATE KEY UPDATE phase='PLANNED',session_id=VALUES(session_id),boot_id=VALUES(boot_id),updated_at=VALUES(updated_at),attempt_count=attempt_count+1`, q.CommandID, j.Op, p.Node, q.Action, q.StepID, q.RequestDigest, q.PlanDigest, p.SID, p.BootID, now)
		if e != nil {
			return e
		}
		r, e := store.One(ctx, tx, "SELECT request_digest FROM engine_operation_command WHERE command_id=? AND op_id=? AND node_id=?", q.CommandID, j.Op, p.Node)
		if e != nil {
			return e
		}
		if r.S("request_digest") != q.RequestDigest {
			return store.ErrConflict
		}
		return nil
	})
}

func (j *Job) FinishCommand(ctx context.Context, db *store.DB, q nft.PlanRequest, r nft.PlanReceipt, until int64, err error) error {
	now := time.Now().UnixMilli()
	phase, state := "CONFIRMED", "active"
	if q.Action == "prepare" {
		phase, state = "PREPARED", "prepared"
		if j.Paused {
			state = "paused"
		}
	}
	var category, code any
	if err != nil {
		phase = "APPLY_UNCONFIRMED"
		category = nft.ErrCatUnconfirmed
		code = nft.ErrCodeApplyUnconfirmed
		var rejected *Rejection
		if errors.As(err, &rejected) {
			code, category = rejected.Code, rejected.Category
			if category == nft.ErrCatDefiniteNotApplied {
				phase = "FAILED"
			}
		}
	}
	// Only store the correlated readback. Untrusted remote messages may
	// contain target details or credentials and are not diagnostic records.
	r.Message = ""
	var body, digest any
	if err == nil {
		body, digest = encode(r), r.ActualDigest
	}
	return db.Tx(ctx, func(tx *sql.Tx) error {
		if e := store.RequireOne(ctx, tx, `UPDATE engine_operation_node SET phase=?,actual_digest=?,error=?,ack=?,updated_at=? WHERE op_id=? AND node_id=? AND session_id=? AND expected_digest=?`, phase, digest, code, err == nil, now, j.Op, q.NodeID, q.SessionID, q.PlanDigest); e != nil {
			return e
		}
		if e := store.RequireOne(ctx, tx, `UPDATE engine_operation_command SET phase=?,actual_digest=?,failure_code=?,failure_category=?,last_receipt=?,updated_at=? WHERE command_id=? AND op_id=? AND session_id=? AND request_digest=?`, phase, digest, code, category, body, now, q.CommandID, j.Op, q.SessionID, q.RequestDigest); e != nil {
			return e
		}
		if err != nil {
			return nil
		}
		for _, res := range r.ResourceResults {
			if e := store.RequireOne(ctx, tx, `UPDATE engine_resource SET token=?,state=?,lease_until=?,updated_at=? WHERE node_id=? AND resource_id=? AND op_id=? AND generation=? AND state NOT IN ('draining','retired')`, res.Token, state, until, now, q.NodeID, res.ResourceID, j.Op, j.Rev); e != nil {
				return e
			}
		}
		return nil
	})
}

type ResumeStep struct {
	Action, Command, Digest string
	// For a chain entry both transports must agree about the *current* DNAT
	// destination. The readback digest binds the evidence to this inspection.
	EntryTarget, Readback string
}

func (step ResumeStep) SkipPrepare() bool {
	return step.Action == "activate" || step.Action == "restart"
}
func (step ResumeStep) Apply(q *nft.PlanRequest) error {
	if step.Action != q.Action && !(step.Action == "restart" && q.Action == "activate") {
		return nil
	}
	if step.Digest != "" && step.Digest != q.PlanDigest {
		return ErrEvidence
	}
	if step.Action == "restart" {
		q.StepID = wire.ID()
		q.CommandID = ""
		q.CommandID = nft.BuildCommandKey(q.Action, *q)
		q.ExpectedRevision = q.Revision
	} else if step.Command != "" {
		prefix := strings.TrimSuffix(q.CommandID, "0")
		id, ok := strings.CutPrefix(step.Command, prefix)
		if !ok || id == "" || len(id) > 32 || strings.Contains(id, ":") {
			return ErrEvidence
		}
		q.StepID, q.CommandID = id, step.Command
	}
	return nil
}
func (j *Job) InspectAction(ctx context.Context, p Peer) (ResumeStep, error) {
	q := p.Request(j.Owner, j.Op, "inspect", j.Rev, j.Epoch)
	q.OwnerFilter = &j.Owner
	q.SampleBeforeInspect = true
	want := map[string]nft.PlanItem{}
	for _, it := range j.Items[p.Node] {
		q.ResourceIDs = append(q.ResourceIDs, it.ResourceID)
		want[it.ResourceID] = it
	}
	r, e := p.Inspect(ctx, q)
	if e != nil {
		return ResumeStep{}, e
	}
	if r.ObservedRevision > j.Rev || r.OwnerAudit.PolicyEpoch > j.Epoch {
		return ResumeStep{}, ErrEvidence
	}
	audit := map[string]nft.OwnerAuditResource{}
	for _, row := range r.OwnerAudit.Resources {
		audit[row.ResourceID] = row
	}
	var step ResumeStep
	for _, s := range r.ResourceResults {
		item := want[s.ResourceID]
		phase := ResumeStep{Action: "absent"}
		switch {
		case s.PendingIntent:
			if s.PendingDigest == "" || s.Generation != j.Rev || s.PolicyEpoch != j.Epoch {
				return ResumeStep{}, ErrEvidence
			}
			phase.Command, phase.Digest = s.PendingCommand, s.PendingDigest
			switch {
			case s.PendingCommand == p.Request(j.Owner, j.Op, "prepare", j.Rev, j.Epoch).CommandID:
				phase.Action = "prepare"
			case !j.Paused && strings.HasPrefix(s.PendingCommand, strings.TrimSuffix(p.Request(j.Owner, j.Op, "activate", j.Rev, j.Epoch).CommandID, "0")):
				phase.Action = "activate"
			default:
				return ResumeStep{}, ErrEvidence
			}
		case s.Present:
			proof, ok := audit[s.ResourceID]
			if !ok || proof.Token != s.Token || proof.Transport != item.Transport || proof.BindingID != item.BindingID || proof.MeterEpoch != item.MeterEpoch || proof.Generation != j.Rev || proof.PolicyEpoch != j.Epoch || proof.PendingIntent || proof.HasCounterGap || proof.Finalized || s.Generation != j.Rev || s.PolicyEpoch != j.Epoch || r.ObservedRevision != j.Rev || s.Draining {
				return ResumeStep{}, ErrEvidence
			}
			switch {
			case s.State == "prepared" && s.Fenced:
				phase.Action = "prepare"
			case s.State == "active" && !s.Fenced && proof.Leased && s.LeaseRemaining > 0 && !j.Paused:
				phase.Action = "activate"
				if j.Chain() && p.Node == j.Entry {
					phase.EntryTarget, phase.Readback = s.ObservedTarget, r.ActualDigest
				}
			case s.State == "paused" && s.Fenced && !j.Paused && proof.Fenced && !proof.Leased && proof.Settled &&
				!r.OwnerAudit.AnyUnsettled && !r.OwnerAudit.AnyPendingIntent &&
				(s.PauseReason == "RESTART_UNVERIFIED" || s.PauseReason == "LEASE_EXPIRED"):
				// Lost session after apply but before the parent committed. Cached
				// success cannot reactivate a rebooted node. Reissue a fresh step for
				// the same resources only after authoritative pause and meter proof.
				phase.Action = "restart"
			default:
				return ResumeStep{}, ErrEvidence
			}
		case s.Token != 0 || s.Generation != 0 || s.State != "" || audit[s.ResourceID].ResourceID != "":
			return ResumeStep{}, ErrEvidence
		}
		if step.Action != "" && step != phase {
			return ResumeStep{}, ErrEvidence
		}
		step = phase
	}
	return step, nil
}
