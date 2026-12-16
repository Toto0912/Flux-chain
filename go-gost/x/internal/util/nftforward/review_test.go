package nftforward

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type restoreMeterBackend struct {
	*mockBackend
	exists bool
}

func (b *restoreMeterBackend) Inspect(ctx context.Context, id string) (InspectSnapshot, error) {
	s, err := b.mockBackend.Inspect(ctx, id)
	s.StructuredReadback = true
	s.IPv4TableOwned = b.exists
	return s, err
}

func TestMeterRecoveryPreservesOutstandingUsage(t *testing.T) {
	for _, tc := range []struct {
		name      string
		retained  bool
		newBytes  uint64
		wantTotal string
		wantGap   bool
	}{
		{"recreated", false, 5, "105", false},
		{"busy_before_first_read", false, 150, "250", false},
		{"ordinary_restart", true, 150, "150", false},
		{"unexpected_regression", true, 5, "100", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store := NewJournalStore(filepath.Join(t.TempDir(), "state"))
			b := &restoreMeterBackend{newMockBackend(), tc.retained}
			c := NewCoordinator(b.mockBackend, store, nil)
			c.ResetSession(1, "initial")
			item := stage1Item("flow")
			item.BindingID = "binding"
			req := stage1Req("install", "activate", 1, item)
			req.SessionID = "initial"
			if r := c.ActivatePlan(ctx, req); !r.Success {
				t.Fatal(r.Message)
			}
			tok := c.state.Items["flow"].Token
			b.counters[tok] = CounterReading{Token: tok, Present: true, OrigBytes: 100, ReplyBytes: 100}
			c.SampleAndFlushUsage(ctx)
			first := c.state.PendingBatches[0]
			c.Stop()
			if !tc.retained {
				b = &restoreMeterBackend{newMockBackend(), false}
			}
			c = NewCoordinator(b, store, nil)
			defer c.Stop()
			c.Start(ctx)
			saved, err := store.Load()
			if err != nil || saved.PendingBatches[0] != first || saved.MeterBaselines["flow:1"].AccumulatedD != 100 {
				t.Fatal("lost or changed an unacknowledged batch", err)
			}
			if !tc.retained && saved.MeterBaselines["flow:1"].LastKernelD != 0 {
				t.Fatal("rebuild not durably checkpointed")
			}
			b.counters[tok] = CounterReading{Token: tok, Present: true, OrigBytes: tc.newBytes, ReplyBytes: tc.newBytes}
			c.SampleAndFlushUsage(ctx)
			if len(c.state.PendingBatches) != 1 {
				t.Fatal("sampled before authentication")
			}
			c.ResetSession(1, "reconnected")
			var sent []UsageBatch
			c.SetUsageSender(func(_ context.Context, b UsageBatch) error {
				sent = append(sent, b)
				return nil
			})
			c.SampleAndFlushUsage(ctx)
			if len(sent) != 2 || sent[0] != first || sent[1].NodeID != 1 || sent[1].Seq != 2 ||
				sent[1].RawD != tc.wantTotal || sent[1].RawU != tc.wantTotal || sent[1].CounterGap != tc.wantGap {
				t.Fatal("incorrect accounting after restart", sent)
			}
		})
	}
}

func TestMeterGapNeedsHealthyReadBeforeRecovery(t *testing.T) {
	ctx := context.Background()
	b := newMockBackend()
	c := NewCoordinator(b, NewJournalStore(filepath.Join(t.TempDir(), "journal")), nil)
	defer c.Stop()
	c.SetNodeIdentity(1, "session")
	item := stage1Item("a")
	item.BindingID = "binding"
	if !c.ActivatePlan(ctx, stage1Req("install", "activate", 1, item)).Success {
		t.Fatal("activate")
	}
	tok := c.state.Items["a"].Token
	b.counters[tok] = CounterReading{Token: tok, Present: true, OrigBytes: 100}
	c.SetUsageSender(func(context.Context, UsageBatch) error { return nil })
	c.SampleAndFlushUsage(ctx)
	delete(b.counters, tok)
	var last UsageBatch
	c.SetUsageSender(func(_ context.Context, b UsageBatch) error {
		last = b
		return errors.New("unconfirmed")
	})
	c.SampleAndFlushUsage(ctx)
	c.SampleAndFlushUsage(ctx)
	if !last.CounterGap || last.CounterRecovered {
		t.Fatal("missing meter accepted", last)
	}
	original := last
	b.counters[tok] = CounterReading{Token: tok, Present: true, OrigBytes: 100}
	c.SampleAndFlushUsage(ctx)
	if !last.CounterRecovered || last.Digest != original.Digest || c.state.PendingBatches[0] != original {
		t.Fatal("invalid recovery envelope", last)
	}
	if c.RenewLease(ctx, PlanRequest{ResourceIDs: []string{"a"}, PolicyEpoch: 1}).Success {
		t.Fatal("renewed without panel acknowledgement")
	}
}

type finalPacketBackend struct {
	*mockBackend
	token uint16
}

func (b *finalPacketBackend) ListConntrack(ctx context.Context) ([]ConntrackFlow, error) {
	b.counters[b.token] = CounterReading{Token: b.token, OrigBytes: 123, Present: true}
	return nil, nil
}

func TestReviewRetireIncludesFinalPacket(t *testing.T) {
	b := &finalPacketBackend{mockBackend: newMockBackend()}
	c := NewCoordinator(b, NewJournalStore(filepath.Join(t.TempDir(), "journal")), nil)
	defer c.Stop()
	ctx := context.Background()
	if !c.ActivatePlan(ctx, stage1Req("install", "activate", 1, stage1Item("a"))).Success {
		t.Fatal("activate")
	}
	c.SetNodeIdentity(1, "")
	b.token = c.state.Items["a"].Token
	b.counters[b.token] = CounterReading{Token: b.token, Present: true}
	if r := c.RetirePlan(ctx, PlanRequest{ResourceIDs: []string{"a"}}); r.Success ||
		len(c.state.PendingBatches) != 1 || c.state.PendingBatches[0].RawD != "123" {
		t.Fatal("retired before final bytes were accounted for", r, c.state.PendingBatches)
	}
}

func TestReviewUsageCheckpointsBeforeNextSequence(t *testing.T) {
	store := NewJournalStore(filepath.Join(t.TempDir(), "journal"))
	c := NewCoordinator(newMockBackend(), store, nil)
	defer c.Stop()
	for _, rid := range []string{"a", "b"} {
		for i := int64(1); i <= 2; i++ {
			b := UsageBatch{ResourceID: rid, BindingID: "same", Seq: i, MeterEpoch: 4}
			b.Digest = ComputeUsageDigest(b)
			c.state.PendingBatches = append(c.state.PendingBatches, b)
		}
	}
	var sent []string
	c.SetUsageSender(func(_ context.Context, b UsageBatch) error {
		sent = append(sent, b.ResourceID)
		if b.ResourceID == "a" {
			return errors.New("no ACK")
		}
		if b.Seq == 2 {
			s, err := store.Load()
			if err != nil || s.MeterBaselines["b:4"].AckedSeq != 1 {
				t.Fatal("second batch left before durable ACK", err)
			}
		}
		return nil
	})
	c.SampleAndFlushUsage(context.Background())
	if strings.Join(sent, "") != "abb" || len(c.state.PendingBatches) != 2 {
		t.Fatal(sent)
	}
}

func TestReviewWALReplaysLargeIntent(t *testing.T) {
	w := NewWALStore(filepath.Join(t.TempDir(), "large.wal"))
	r := IntentRecord{CommandID: "bulk", State: "PENDING"}
	for i := 0; i < 10000; i++ {
		r.NewItems = append(r.NewItems, PersistedItem{Item: stage1Item(strings.Repeat("r", 90))})
	}
	if err := w.Append(r); err != nil {
		t.Fatal(err)
	}
	entries, err := w.Replay()
	if err != nil || len(entries["bulk"].NewItems) != len(r.NewItems) {
		t.Fatalf("could not replay own intent: %v", err)
	}
}

func TestReviewReplayUsesLiveState(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []string{"fenced", "lost", "expired", "changed"} {
		t.Run(mode, func(t *testing.T) {
			b := newMockBackend()
			c := NewCoordinator(b, NewJournalStore(filepath.Join(t.TempDir(), "state")), nil)
			defer c.Stop()
			req := stage1Req("deploy", "activate", 1, stage1Item("a"))
			if !c.ActivatePlan(ctx, req).Success {
				t.Fatal("initial activation failed")
			}
			pi := c.state.Items["a"]
			switch mode {
			case "fenced":
				if !c.FenceService(ctx, PlanRequest{ResourceIDs: []string{"a"}}).Success {
					t.Fatal("fence")
				}
			case "lost":
				b.applied = nil
			case "expired":
				pi.LeaseUntil = time.Now().UnixMilli() - 1
				c.state.Items["a"] = pi
			case "changed":
				other := stage1Item("a")
				other.Targets[0].Port++
				if !c.ActivatePlan(ctx, stage1Req("switch", "activate", 1, other)).Success {
					t.Fatal("target switch")
				}
			}
			before := b.applyCalls
			if r := c.ActivatePlan(ctx, req); r.Success || b.applyCalls != before {
				t.Fatalf("stale replay confirmed or reapplied, success=%v", r.Success)
			}
		})
	}
}

func TestReviewAbortScopeAndPendingIsolation(t *testing.T) {
	ctx := context.Background()
	b := newMockBackend()
	c := NewCoordinator(b, NewJournalStore(filepath.Join(t.TempDir(), "state")), nil)
	defer c.Stop()
	req := stage1Req("prep", "prepare", 1, stage1Item("a"))
	if !c.PreparePlan(ctx, req).Success {
		t.Fatal("prepare")
	}
	if c.AbortPlan(ctx, PlanRequest{ResourceIDs: []string{"a"}, Owner: OwnerRef{"chain", 2}}).Success || len(c.state.Items) != 1 {
		t.Error("another owner removed prepared resources")
	}
	b.applyErr = errors.New("unknown kernel result")
	req = stage1Req("missing", "activate", 2, stage1Item("b"))
	r := c.ActivatePlan(ctx, req)
	if r.Success || len(c.state.PendingIntents) != 1 {
		t.Fatal("expected unconfirmed plan")
	}
	b.applyErr = nil
	if c.RetirePlan(ctx, PlanRequest{Owner: req.Owner, ResourceIDs: []string{"b"}}).Success {
		t.Error("unresolved intent treated as absent")
	}
	req.Items[0].Targets[0].Port++
	if c.ActivatePlan(ctx, req).Success {
		t.Error("changed the plan of an unconfirmed command")
	}
}

func TestReviewPendingActivationRecovery(t *testing.T) {
	ctx := context.Background()
	b := newMockBackend()
	j := NewJournalStore(filepath.Join(t.TempDir(), "state"))
	c := NewCoordinator(b, j, nil)
	defer c.Stop()
	if !c.PreparePlan(ctx, stage1Req("prep", "prepare", 1, stage1Item("a"))).Success {
		t.Fatal("prepare failed")
	}
	req := stage1Req("deploy", "activate", 1, stage1Item("a"))
	req.RequestDigest = "original"
	b.applyErr = errors.New("unknown result")
	if c.ActivatePlan(ctx, req).Success {
		t.Fatal("unconfirmed activation")
	}
	b.applyErr = nil
	restarted := NewCoordinator(b, j, nil)
	defer restarted.Stop()
	r := restarted.InspectPlan(ctx, req)
	if !r.Success || len(r.ResourceResults) != 1 || !r.ResourceResults[0].PendingIntent ||
		r.ResourceResults[0].PendingDigest != "original" || r.ResourceResults[0].PendingCommand != BuildCommandKey("activate", req) {
		t.Fatalf("pending lost behind prepared item: %+v", r)
	}
	req.Items[0].Targets[0].Port++
	if restarted.ActivatePlan(ctx, req).Success {
		t.Fatal("changed payload under original digest")
	}
	req.Items[0].Targets[0].Port--
	if r = restarted.ActivatePlan(ctx, req); !r.Success || len(restarted.state.PendingIntents) != 0 {
		t.Fatalf("could not recover original activation: %+v", r)
	}
}

func TestReviewFencePendingBatch(t *testing.T) {
	ctx := context.Background()
	b := newMockBackend()
	j := NewJournalStore(filepath.Join(t.TempDir(), "journal"))
	c := NewCoordinator(b, j, nil)
	defer c.Stop()
	req := stage1Req("lost", "activate", 1, stage1Item("a"))
	other := stage1Item("b")
	other.Listen.Port++
	req.Items = append(req.Items, other)
	b.applyErr = errors.New("unknown")
	if c.ActivatePlan(ctx, req).Success {
		t.Fatal("unconfirmed")
	}
	b.applyErr = nil
	revoke := PlanRequest{Owner: req.Owner, PolicyEpoch: 2, ResourceIDs: []string{"a"}, DeleteConntrack: true}
	if c.FenceService(ctx, revoke).Success || len(c.state.PendingIntents) != 1 {
		t.Fatal("partial revocation")
	}
	revoke.ResourceIDs = []string{"a", "b"}
	if r := c.FenceService(ctx, revoke); !r.Success || len(c.state.PendingIntents) != 0 {
		t.Fatal("revoke", r)
	}
	c2 := NewCoordinator(b, j, nil)
	defer c2.Stop()
	if c2.ActivatePlan(ctx, req).Success || len(c2.state.PendingIntents) != 0 {
		t.Fatal("revoked plan restored on restart")
	}
	for _, rid := range revoke.ResourceIDs {
		if !c2.state.Items[rid].Item.Paused {
			t.Fatal("not paused", rid)
		}
	}
}

func TestReviewUnconfirmedSwitchRestoresCheckpoint(t *testing.T) {
	ctx := context.Background()
	b := newMockBackend()
	c := NewCoordinator(b, NewJournalStore(filepath.Join(t.TempDir(), "journal")), nil)
	defer c.Stop()
	it := stage1Item("entry")
	it.OwnerKind, it.Role, it.Billing = "chain", "entry", "chain"
	it.Targets = nil
	it.Next = &EndpointAddr{IP: "192.0.2.1", Port: 9100}
	if r := c.ActivatePlan(ctx, stage1Req("deploy", "activate", 1, it)); !r.Success {
		t.Fatal(r)
	}
	other := it
	other.Next = &EndpointAddr{IP: "192.0.2.2", Port: 9200}
	b.applyErr = errors.New("lost ACK")
	if c.ActivatePlan(ctx, stage1Req("switch-1", "activate", 1, other)).Success {
		t.Fatal("unknown outcome")
	}
	c.recoverSwitches(ctx)
	if len(c.state.PendingIntents) != 1 {
		t.Fatal("lost pending command during failed restoration")
	}
	b.applyErr = nil
	c.recoverSwitches(ctx)
	cur := c.state.Items["entry"]
	if len(c.state.PendingIntents) != 0 || *cur.Item.Next != *it.Next || len(cur.PriorDestinations) != 1 {
		t.Fatalf("bad restored checkpoint: %+v", cur)
	}
	if !c.ActivatePlan(ctx, stage1Req("switch-2", "activate", 1, other)).Success {
		t.Fatal("subsequent pair switch was blocked")
	}
}

func TestReviewLeaseDeadlineCaps(t *testing.T) {
	for billing, seconds := range map[string]int64{"account": 30, "diagnostic": 120} {
		item := PlanItem{Billing: billing, LeaseSeconds: 100000}
		if got := leaseDeadline(&item, PlanRequest{LeaseUntil: 99999999}, 1000); got != (seconds+1)*1000 {
			t.Fatal("unbounded lease", got)
		}
	}
}

func TestReviewStaleSessionAndPage(t *testing.T) {
	ctx := context.Background()
	b := newMockBackend()
	c := NewCoordinator(b, NewJournalStore(filepath.Join(t.TempDir(), "state")), nil)
	defer c.Stop()
	c.ResetSession(1, "new")
	req := stage1Req("install", "activate", 1, stage1Item("a"))
	if c.ActivatePlan(ctx, req).Success {
		t.Error("schema 2 command without an authenticated session accepted")
	}
	req.SessionID = "new"
	if !c.ActivatePlan(ctx, req).Success {
		t.Fatal("valid request")
	}
	req.Cursor = "bad"
	if c.InspectPlan(ctx, req).Success {
		t.Error("malformed cursor silently restarted pagination")
	}
	req.Cursor = ""
	c.ResetSession(0, "")
	c.SetNodeIdentity(1, "new")
	if c.ActivatePlan(ctx, req).Success {
		t.Error("disconnected session accepted")
	}
}

type retryFenceBackend struct {
	*mockBackend
	calls int
}

func (b *retryFenceBackend) FenceTokens(ctx context.Context, id string, add, del []uint16) error {
	b.calls++
	if b.calls == 1 {
		return errors.New("temporary netlink error")
	}
	return b.mockBackend.FenceTokens(ctx, id, add, del)
}

func TestReviewFailedExpiryFenceRetries(t *testing.T) {
	ctx := context.Background()
	b := &retryFenceBackend{mockBackend: newMockBackend()}
	c := NewCoordinator(b, NewJournalStore(filepath.Join(t.TempDir(), "state")), nil)
	defer c.Stop()
	if !c.ActivatePlan(ctx, stage1Req("install", "activate", 1, stage1Item("a"))).Success {
		t.Fatal("activate")
	}
	pi := c.state.Items["a"]
	pi.LeaseUntil = time.Now().UnixMilli() - 1
	c.state.Items["a"] = pi
	c.EnforceLocalLeases(ctx)
	c.EnforceLocalLeases(ctx)
	if !b.fenced[pi.Token] || b.calls != 2 {
		t.Fatal("failed expiry fence forgotten")
	}
}
