package engine

import (
	"context"
	"errors"
	"fmt"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
	"strconv"
	"time"
)

var ErrEvidence = errors.New("node evidence is incomplete")
var ErrIdentity = errors.New("node identity changed")
var ErrClock = errors.New("no safe lease budget")
var ErrDraining = errors.New("waiting for active connections or settlement")

type RPC func(context.Context, int64, string, string, any, any) error
type Peer struct {
	Node int64
	SID  string
	nft.Identity
	RPC     RPC
	Current func(int64, string) bool
}

func (p Peer) Call(ctx context.Context, name string, in, out any) error {
	if p.Node <= 0 || p.SID == "" || !p.Current(p.Node, p.SID) {
		return ErrIdentity
	}
	err := p.RPC(ctx, p.Node, p.SID, name, in, out)
	if !p.Current(p.Node, p.SID) {
		return ErrIdentity
	}
	return err
}
func (p Peer) Request(owner nft.OwnerRef, op, action string, rev, epoch int64) nft.PlanRequest {
	q := nft.PlanRequest{Schema: 2, NodeID: p.Node, SessionID: p.SID, Owner: owner, Action: action, StepID: "0", OperationID: op, Revision: rev, PolicyEpoch: epoch}
	q.CommandID = nft.BuildCommandKey(action, q)
	return q
}
func (p Peer) matches(r nft.PlanReceipt, q nft.PlanRequest) bool {
	return r.NodeID == p.Node && r.SessionID == p.SID && r.Owner == q.Owner && r.CommandID == q.CommandID && r.OperationID == q.OperationID && r.Revision == q.Revision && r.PolicyEpoch == q.PolicyEpoch && r.Action == q.Action && r.InstanceID != "" && r.InstanceID == p.InstanceID && r.BootID != "" && r.BootID == p.BootID
}

// A page is never evidence of absence. Drop the entire snapshot if any
// response changed generation, session, total count or cursor sequence.
func (p Peer) Inspect(ctx context.Context, q nft.PlanRequest) (nft.PlanReceipt, error) {
	var all nft.PlanReceipt
	sample := q.SampleBeforeInspect
	fail := func() (nft.PlanReceipt, error) { return nft.PlanReceipt{}, ErrEvidence }
	q.Action = "inspect"
	q.Cursor = ""
	q.SnapshotGeneration = 0
	if q.PageSize <= 0 {
		q.PageSize = 128
	}
	seen := map[string]bool{}
	for {
		var r nft.PlanReceipt
		if e := p.Call(ctx, "NftInspectPlan", q, &r); e != nil {
			return nft.PlanReceipt{}, e
		}
		if !p.matches(r, q) || !r.Success || r.Phase != "INSPECTED" || r.NetNS != p.NetNS || r.ActualDigest == "" || r.TotalCount < 0 || r.TotalCount > 1<<18 || len(r.ResourceResults) > q.PageSize {
			return fail()
		}
		if q.Cursor == "" {
			all = r
			all.ResourceResults = nil
			q.SnapshotGeneration = r.SnapshotGeneration
		} else if r.SnapshotGeneration != all.SnapshotGeneration || r.TotalCount != all.TotalCount || r.ObservedRevision != all.ObservedRevision {
			return fail()
		}
		for _, row := range r.ResourceResults {
			if row.ResourceID == "" || seen[row.ResourceID] || row.Present && !row.PendingIntent && (!row.Verified || row.Token == 0 || row.Reason != "") {
				return fail()
			}
			seen[row.ResourceID] = true
			all.ResourceResults = append(all.ResourceResults, row)
		}
		if r.Complete {
			if r.NextCursor != "" || len(seen) != r.TotalCount {
				return fail()
			}
			if len(q.ResourceIDs) > 0 {
				if len(q.ResourceIDs) != len(seen) {
					return fail()
				}
				for _, rid := range q.ResourceIDs {
					if !seen[rid] {
						return fail()
					}
				}
			}
			if q.OwnerFilter != nil && (all.OwnerAudit == nil || all.OwnerAudit.Owner != *q.OwnerFilter || sample && !all.OwnerAudit.Sampled) {
				return fail()
			}
			all.NextCursor = ""
			all.Complete = true
			return all, nil
		}
		if len(r.ResourceResults) == 0 || len(seen) >= r.TotalCount || r.NextCursor != strconv.Itoa(len(seen)) {
			return fail()
		}
		q.Cursor = r.NextCursor
		q.SampleBeforeInspect = false
	}
}

func (p Peer) Lifecycle(ctx context.Context, owner nft.OwnerRef, action string, rev, epoch int64, ids []string, force bool) (nft.PlanReceipt, error) {
	return p.lifecycle(ctx, owner, action, rev, epoch, ids, force, 0)
}

// Only a controlled chain recovery may keep the last verified DNS
// generation across retirement. Ordinary deletes always discard it.
func (p Peer) RetirePrevious(ctx context.Context, j *Job, ids []string) (nft.PlanReceipt, error) {
	if !j.Chain() || j.Mode != AutoRecover || j.Recovery != j.Previous || j.Recovery <= 0 || j.Rev <= j.Previous || j.Epoch <= j.PreviousEpoch {
		return nft.PlanReceipt{}, ErrEvidence
	}
	return p.lifecycle(ctx, j.Owner, "retire", j.Previous, j.Epoch, ids, true, j.Recovery)
}

func (p Peer) lifecycle(ctx context.Context, owner nft.OwnerRef, action string, rev, epoch int64, ids []string, force bool, recovery int64) (nft.PlanReceipt, error) {
	method, phase := "NftFenceService", "FENCED"
	switch action {
	case "abort":
		method, phase = "NftAbortPlan", "ABORTED"
	case "retire":
		method, phase = "NftRetirePlan", "RETIRED"
	case "fence":
	default:
		return nft.PlanReceipt{}, ErrEvidence
	}
	q := p.Request(owner, wire.ID(), action, rev, epoch)
	q.ResourceIDs = ids
	q.DeleteConntrack = force
	q.RecoveryGeneration = recovery
	pending := map[string]bool{}
	for _, id := range ids {
		if id == "" || pending[id] {
			return nft.PlanReceipt{}, ErrEvidence
		}
		pending[id] = true
	}
	if len(pending) == 0 {
		return nft.PlanReceipt{}, ErrEvidence
	}
	var r nft.PlanReceipt
	err := p.Call(ctx, method, q, &r)
	if !p.matches(r, q) || r.Phase != phase {
		return nft.PlanReceipt{}, ErrEvidence
	}
	if !r.Success && r.ErrorCategory == nft.ErrCatCleanupPending {
		return r, ErrDraining
	}
	if err != nil || !r.Success {
		return r, ErrEvidence
	}
	for _, it := range r.ResourceResults {
		if !pending[it.ResourceID] || it.PendingIntent || it.Present && (action != "fence" || !it.Fenced || it.Token == 0) {
			return nft.PlanReceipt{}, ErrEvidence
		}
		delete(pending, it.ResourceID)
	}
	if len(pending) > 0 {
		return nft.PlanReceipt{}, ErrEvidence
	}
	return r, nil
}

// A bound is valid only for this node process, session and clock epoch.
// time.Time subtraction uses the panel's monotonic component.
type Clock struct {
	SID, Instance string
	Start, End    time.Time
	Mono          int64
	Epoch         uint64
}

func Continuous(anchor, now time.Time) bool {
	d := (now.UnixMilli() - anchor.UnixMilli()) - now.Sub(anchor).Milliseconds()
	return d >= -250 && d <= 250
}
func (p Peer) Sync(ctx context.Context) (Clock, error) {
	q := nft.PlanRequest{Schema: 2, NodeID: p.Node, SessionID: p.SID, SyncID: wire.ID()}
	var r nft.ClockSyncReceipt
	start := time.Now()
	if err := p.Call(ctx, "NftClockSync", q, &r); err != nil {
		return Clock{}, err
	}
	end := time.Now()
	if !r.Success || r.NodeID != p.Node || p.InstanceID == "" || r.InstanceID != p.InstanceID || r.SessionID != p.SID || r.SyncID != q.SyncID || r.ClockEpoch == 0 || r.NodeMonoMs < 0 || !Continuous(start, end) || end.Sub(start) > 2*time.Second {
		return Clock{}, ErrClock
	}
	return Clock{p.SID, p.InstanceID, start, end, r.NodeMonoMs, r.ClockEpoch}, nil
}
func (c Clock) Deadline(now time.Time, deadline int64) (int64, error) {
	age := now.Sub(c.End)
	if age < 0 || age > 120*time.Second || !Continuous(c.End, now) || c.Epoch == 0 || deadline <= now.UnixMilli() || deadline-now.UnixMilli() > 120000 {
		return 0, ErrClock
	}
	remaining := deadline - now.UnixMilli()
	drift := (age.Milliseconds() + remaining + 999) / 1000
	end := c.Mono + age.Milliseconds() + remaining - drift
	if end-c.Mono-now.Sub(c.Start).Milliseconds() < 1500 {
		return 0, ErrClock
	}
	return end, nil
}
func (j *Job) Request(p Peer, action string, items []nft.PlanItem) (nft.PlanRequest, error) {
	q := p.Request(j.Owner, j.Op, action, j.Rev, j.Epoch)
	q.ExpectedRevision = j.Expected[p.Node]
	if j.Chain() {
		q.ExpectedRevision = 0
	}
	if action == "activate" && j.Chain() {
		q.ExpectedRevision = j.Rev
	}
	q.Kind = "ActivatePlan"
	if action == "prepare" {
		q.Kind = "PreparePlan"
	}
	q.Items = items
	q.LeaseVersion = 2
	q.LeaseSeconds = j.Lease
	q.RecoveryGeneration = j.Recovery
	return q, nft.SignPlan(&q)
}
func (p Peer) Send(ctx context.Context, q nft.PlanRequest, deadline int64, recheck func() (int64, error)) (nft.PlanReceipt, int64, error) {
	var r nft.PlanReceipt
	method := "NftActivatePlan"
	if q.Action == "prepare" {
		method = "NftPreparePlan"
	}
	for attempt := 0; attempt < 2; attempt++ {
		clk, err := p.Sync(ctx)
		if err != nil {
			return r, 0, err
		}
		q.ClockEpoch = clk.Epoch
		// The intent or its grant may have changed during the journal write or
		// clock RPC. Only shorten the original deadline, including on retries.
		if q.Action == "activate" && recheck != nil {
			actual, err := recheck()
			if err != nil {
				return r, 0, err
			}
			deadline = min(deadline, actual)
		}
		started := time.Now()
		if q.Action == "activate" {
			q.NodeMonoDeadlineMs, err = clk.Deadline(started, deadline)
			if err != nil {
				return r, 0, err
			}
		}
		r = nft.PlanReceipt{}
		err = p.Call(ctx, method, q, &r)
		if !p.matches(r, q) || r.NetNS != p.NetNS || r.VerifyPlan(q, p.Identity) != nil {
			return r, 0, ErrEvidence
		}
		if !r.Success {
			if r.FailureCode == nft.ErrCodeClockEpochStale && attempt == 0 {
				continue
			}
			return r, 0, &Rejection{Code: r.FailureCode, Category: r.ErrorCategory}
		}
		if err != nil || !r.Complete || r.LeaseVersion != 2 || r.ClockEpoch != q.ClockEpoch || r.ObservedRevision != q.Revision || !Continuous(started, time.Now()) {
			return r, 0, ErrEvidence
		}
		if q.Action == "prepare" {
			return r, 0, nil
		}
		until := deadline
		for _, s := range r.ResourceResults {
			if s.LeaseRemaining <= 0 || s.LeaseRemaining > int64(q.LeaseSeconds) || s.PendingIntent {
				return r, 0, ErrEvidence
			}
			until = min(until, started.UnixMilli()+s.LeaseRemaining*1000)
		}
		if until <= time.Now().UnixMilli() {
			return r, 0, ErrEvidence
		}
		return r, until, nil
	}
	return r, 0, ErrClock
}

type Rejection struct{ Code, Category string }

func (e *Rejection) Error() string { return fmt.Sprintf("%s (%s)", e.Code, e.Category) }
