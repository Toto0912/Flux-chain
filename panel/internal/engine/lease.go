package engine

import (
	"context"
	"sort"
	"time"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

const (
	LeaseScan   = 5 * time.Second
	LeaseRPC    = 6 * time.Second
	MaxRenewals = 128
	minWindow   = 1500 // ms below which an authorization can only be revoked
)

type Resource struct {
	Node       int64
	ID         string
	Generation int64
}
type Grant struct {
	Resource
	Owner      nft.OwnerRef
	Epoch      int64
	Token      uint16
	Drain      bool
	End, Limit int64 // confirmed lease and authorization, on the panel wall clock
	Instance   string
	Blocked    bool
}

func (g Grant) Cap() int64 {
	if g.Owner.Kind == "chain" {
		return 120
	}
	return 90
}
func (g Grant) threshold() int64 {
	if g.Owner.Kind == "chain" {
		return 90000
	}
	return 65000
}

type Renewal struct {
	Until      int64
	Chain, Cut bool
	Rows       []Grant
}
type leaseClass struct {
	end        int64
	chain, cut bool
}

// Partition never mixes revocations and extensions. If obtaining a clock
// sample fails only the former can be turned into expireOnly requests.
func Partition(rows []Grant, now int64, possible func(Resource) int64) []Renewal {
	return PartitionInitial(rows, now, possible, nil)
}

// PartitionInitial can require one positive lease proof before a maintenance barrier opens.
// It does not alter the SQL compare-and-set deadline or override authorization.
func PartitionInitial(rows []Grant, now int64, possible func(Resource) int64, initial func(Resource) bool) []Renewal {
	var result []Renewal
	classes := map[leaseClass][]Grant{}
	for _, g := range rows {
		upper := max(g.End, possible(g.Resource))
		cut := upper > g.Limit || upper > 0 && g.Limit <= now+minWindow
		if g.Blocked && !cut {
			continue
		}
		if !cut && (g.End > now+g.threshold() && (initial == nil || !initial(g.Resource)) || g.Limit <= now+minWindow) {
			continue
		}
		cap := min(g.Limit, now+1000*g.Cap())
		if cap <= now+minWindow || g.Blocked {
			cap = 0
		}
		k := leaseClass{cap, g.Owner.Kind == "chain", cut}
		classes[k] = append(classes[k], g)
	}
	for k, v := range classes {
		for len(v) > 0 {
			n := min(len(v), MaxRenewals)
			result = append(result, Renewal{k.end, k.chain, k.cut, v[:n:n]})
			v = v[n:]
		}
	}
	sort.SliceStable(result, func(i, j int) bool {
		a, b := result[i], result[j]
		if a.Cut != b.Cut {
			return a.Cut
		}
		if a.Until != b.Until {
			return a.Until < b.Until
		}
		if a.Chain != b.Chain {
			return a.Chain
		}
		return len(a.Rows) > len(b.Rows)
	})
	return result
}

type Observation struct {
	Grant
	Confirmed, Fenced bool
	Until, Possible   int64
	Reason, Pause     string
	Pending           int
	Oldest            int64
}

func (b Renewal) diagnostic(reason string, possible int64) []Observation {
	result := make([]Observation, len(b.Rows))
	for i, g := range b.Rows {
		result[i] = Observation{Grant: g, Reason: reason, Possible: possible}
	}
	return result
}
func (b Renewal) request(p Peer) (nft.PlanRequest, error) {
	q := nft.PlanRequest{Schema: 2, NodeID: p.Node, SessionID: p.SID, OperationID: "lease-" + wire.ID(), Kind: "RenewLease", LeaseVersion: 2, LeaseEpochs: map[string]int64{}, DrainOnly: map[string]bool{}}
	if len(b.Rows) == 0 || len(b.Rows) > MaxRenewals {
		return q, ErrEvidence
	}
	for _, g := range b.Rows {
		if g.ID == "" || g.Node != p.Node || g.Epoch < 1 || g.Generation < 1 || g.Token == 0 || g.Blocked && (!b.Cut || b.Until != 0) || g.Instance != "" && g.Instance != p.InstanceID || q.LeaseEpochs[g.ID] != 0 || b.Chain != (g.Owner.Kind == "chain") || b.Until > g.Limit {
			return q, ErrEvidence
		}
		q.ResourceIDs = append(q.ResourceIDs, g.ID)
		q.LeaseEpochs[g.ID] = g.Epoch
		q.DrainOnly[g.ID] = g.Drain
	}
	return q, nil
}

// Renew never interprets a socket write, a partial snapshot, or a stale
// session as a grant. A rejected sibling does not cancel a verified row.
func (p Peer) Renew(ctx context.Context, b Renewal, clock *Clock) []Observation {
	ctx, cancel := context.WithTimeout(ctx, LeaseRPC)
	defer cancel()
	for attempt := 0; attempt < 2; attempt++ {
		q, err := b.request(p)
		if err != nil {
			return b.diagnostic("LEASE_SCOPE", 0)
		}
		now := time.Now()
		if b.Until > now.UnixMilli()+minWindow {
			if clock.SID == p.SID && clock.Instance == p.InstanceID {
				q.NodeMonoDeadlineMs, _ = clock.Deadline(now, b.Until)
			}
			if q.NodeMonoDeadlineMs == 0 {
				budget := min(2*time.Second, time.Until(time.UnixMilli(b.Until-minWindow)))
				syncCtx, stop := context.WithTimeout(ctx, budget)
				*clock, err = p.Sync(syncCtx)
				stop()
				if err == nil {
					q.NodeMonoDeadlineMs, _ = clock.Deadline(time.Now(), b.Until)
				}
			}
		}
		start := time.Now()
		var possible int64
		if q.NodeMonoDeadlineMs == 0 || b.Until <= start.UnixMilli()+minWindow || !Continuous(now, start) {
			if !b.Cut {
				return b.diagnostic("CLOCK_UNCONFIRMED", 0)
			}
			q.NodeMonoDeadlineMs = 0
			q.ExpireOnly = true
		} else {
			q.ClockEpoch = clock.Epoch
			q.LeaseUntil = b.Until
			q.LeaseSeconds = int(min(b.Rows[0].Cap(), (b.Until-start.UnixMilli()+999)/1000))
			possible = b.Until
		}
		var r nft.PlanReceipt
		err = p.Call(ctx, "NftRenewLease", q, &r)
		received := time.Now()
		if !p.Current(p.Node, p.SID) || r.Phase != "LEASE_RENEWED" || r.OperationID != q.OperationID || r.NodeID != p.Node || r.SessionID != p.SID || r.InstanceID != p.InstanceID || r.LeaseVersion != 2 || !Continuous(start, received) {
			*clock = Clock{}
			return b.diagnostic("LEASE_UNCONFIRMED", possible)
		}
		if !r.Success && r.FailureCode == nft.ErrCodeClockEpochStale && !q.ExpireOnly {
			*clock = Clock{}
			continue
		}
		if !q.ExpireOnly && r.ClockEpoch != q.ClockEpoch {
			*clock = Clock{}
			return b.diagnostic("CLOCK_UNCONFIRMED", possible)
		}
		return b.validate(q, r, err, start.UnixMilli(), received.UnixMilli(), possible)
	}
	return b.diagnostic("CLOCK_UNCONFIRMED", 0)
}
func (b Renewal) validate(q nft.PlanRequest, r nft.PlanReceipt, err error, start, received, possible int64) []Observation {
	bad := b.diagnostic("LEASE_UNCONFIRMED", possible)
	if len(r.ResourceResults) != len(b.Rows) {
		return bad
	}
	results := make(map[string]nft.ResourceStatus, len(b.Rows))
	for _, s := range r.ResourceResults {
		if q.LeaseEpochs[s.ResourceID] == 0 || results[s.ResourceID].ResourceID != "" {
			return bad
		}
		results[s.ResourceID] = s
	}
	for i, g := range b.Rows {
		s := results[g.ID]
		v := &bad[i]
		if !s.Present {
			v.Reason = "NOT_FOUND"
			continue
		}
		if s.Token != g.Token || s.Generation != g.Generation || s.PolicyEpoch != g.Epoch || s.Draining != g.Drain || s.PendingIntent {
			v.Reason = "LEASE_SCOPE"
			continue
		}
		v.Pending, v.Oldest = s.PendingUsageCount, s.OldestPendingAgeMs
		v.Pause = s.PauseReason
		if s.Reason != "" {
			v.Reason = s.Reason
		} else if v.Pause != "" {
			v.Reason = v.Pause
		}
		if s.Fenced && !s.Verified && s.LeaseUntil == 0 && s.LeaseRemaining == 0 && v.Pause == "LEASE_EXPIRED" {
			v.Fenced = true
			v.Possible = 0
			continue
		}
		if err != nil || !r.Success || r.FailureCode != "" || q.ExpireOnly || s.Reason != "" || s.PauseReason != "" || s.Fenced || !s.Verified || s.LeaseRemaining < 1 || s.LeaseRemaining > int64(q.LeaseSeconds) {
			continue
		}
		until := start + s.LeaseRemaining*1000
		if until <= received || until > b.Until {
			continue
		}
		v.Confirmed, v.Until, v.Possible, v.Reason = true, until, 0, ""
	}
	return bad
}
