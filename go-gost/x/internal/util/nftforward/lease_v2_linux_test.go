//go:build linux

package nftforward

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestV2LeaseGrantPreFlushDelayAndShortening(t *testing.T) {
	requireRootNetnsTest(t)
	nsName := "v2_lease_delay"
	_ = runIP("netns", "del", nsName)
	if err := runIP("netns", "add", nsName); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = runIP("netns", "del", nsName) }()

	tmpDir := t.TempDir()
	err := runInNS(nsName, func() error {
		b, err := NewLinuxNetlinkBackend()
		if err != nil {
			return err
		}
		coord := NewCoordinator(b, NewJournalStore(filepath.Join(tmpDir, "state.json")), []byte("secret-v2-1"))
		defer coord.Stop()
		coord.ResetSession(10, "sess-v2-1")

		syncRec := coord.ClockSync(PlanRequest{Schema: 2, NodeID: 10, SessionID: "sess-v2-1", SyncID: "s1"})
		if !syncRec.Success || syncRec.ClockEpoch == 0 {
			return fmt.Errorf("clock sync failed: %+v", syncRec)
		}

		// 1. V2 account forward supports 90s cap (not legacy 30s).
		item := PlanItem{
			ResourceID: "fwd-100-tcp-g1", OwnerKind: "forward", OwnerID: 100, Role: "forward",
			Engine: EngineNftables, Family: 4, Transport: "tcp",
			Listen:  EndpointAddr{IP: "0.0.0.0", Port: 21001},
			Targets: []TargetSpec{{TargetID: "T1", IP: "198.51.100.10", Port: 31001}},
			Billing: "account", Generation: 1, MeterEpoch: 1, LeaseSeconds: 90,
		}
		act := coord.ActivatePlan(context.Background(), PlanRequest{
			Schema: 2, OperationID: "op-v2-90", NodeID: 10, SessionID: "sess-v2-1",
			Owner: OwnerRef{Kind: "forward", ID: 100}, Revision: 1, PolicyEpoch: 1,
			LeaseVersion: 2, LeaseSeconds: 90,
			NodeMonoDeadlineMs: syncRec.NodeMonoMs + 90_000,
			ClockEpoch:         syncRec.ClockEpoch,
			Items:              []PlanItem{item},
		})
		if !act.Success || act.LeaseVersion != 2 || len(act.ResourceResults) != 1 {
			return fmt.Errorf("v2 90s activate failed: %+v", act)
		}
		if act.ResourceResults[0].LeaseRemaining < 85 || act.ResourceResults[0].LeaseRemaining > 90 {
			return fmt.Errorf("expected ~89s V2 lease remaining, got %d", act.ResourceResults[0].LeaseRemaining)
		}

		// V2 timing must not be combined with legacy validation of policy epochs.
		for _, schema := range []int{0, 1, 2, 3} {
			before := coord.monoDeadlines[item.ResourceID]
			bad := PlanRequest{
				Schema: schema, OperationID: fmt.Sprintf("mixed-%d", schema), NodeID: 10, SessionID: "sess-v2-1",
				LeaseVersion: 2, LeaseSeconds: 5, ClockEpoch: syncRec.ClockEpoch,
				NodeMonoDeadlineMs: coord.monoNowMs() + 5_000, ResourceIDs: []string{item.ResourceID},
			}
			if schema == 3 {
				bad.PolicyEpoch = 1
			}
			if r := coord.RenewLease(context.Background(), bad); r.Success || !before.Equal(coord.monoDeadlines[item.ResourceID]) {
				return fmt.Errorf("schema %d changed an existing V2 lease: %+v", schema, r)
			}
			bad.Owner = OwnerRef{Kind: item.OwnerKind, ID: item.OwnerID}
			bad.Revision, bad.Items = 1, []PlanItem{item}
			if r := coord.ActivatePlan(context.Background(), bad); r.Success || !before.Equal(coord.monoDeadlines[item.ResourceID]) {
				return fmt.Errorf("invalid V2 activation (schema %d) changed a lease: %+v", schema, r)
			}
		}
		// 2. Shortening tolerance = 0: tighten existing ~89s lease down to 10s, then 8s (only 2s shorter!).
		nowMono := coord.monoNowMs()
		r10 := coord.RenewLease(context.Background(), PlanRequest{
			Schema: 2, OperationID: "ren-10", NodeID: 10, SessionID: "sess-v2-1",
			LeaseVersion: 2, LeaseSeconds: 90,
			NodeMonoDeadlineMs: nowMono + 10_000,
			ClockEpoch:         act.ClockEpoch,
			ResourceIDs:        []string{"fwd-100-tcp-g1"},
			LeaseEpochs:        map[string]int64{"fwd-100-tcp-g1": 1},
		})
		if !r10.Success || r10.ResourceResults[0].LeaseRemaining > 10 || r10.ResourceResults[0].LeaseRemaining < 8 {
			return fmt.Errorf("expected ~9s lease after tighten to 10s, got %+v", r10)
		}

		// Tighten by just 2 seconds via ActivatePlan (same-table Apply path, exercises netlink_diff shortening!).
		nowMono = coord.monoNowMs()
		itemShort := item
		itemShort.Targets = []TargetSpec{{TargetID: "T1", IP: "198.51.100.10", Port: 31001}}
		actShort := coord.ActivatePlan(context.Background(), PlanRequest{
			Schema: 2, OperationID: "op-short-7", NodeID: 10, SessionID: "sess-v2-1",
			Owner: OwnerRef{Kind: "forward", ID: 100}, Revision: 2, ExpectedRevision: 1, PolicyEpoch: 1,
			LeaseVersion: 2, LeaseSeconds: 90,
			NodeMonoDeadlineMs: nowMono + 7_000,
			ClockEpoch:         act.ClockEpoch,
			Items:              []PlanItem{itemShort},
		})
		if !actShort.Success || actShort.ResourceResults[0].LeaseRemaining > 7 {
			return fmt.Errorf("expected shortened <=7s lease, got %+v", actShort)
		}

		// 3. V-1: 5s remaining grant + 1.4s pre-flush delay -> kernel MUST receive <= 3s (5.0 - 1.4 - 0.5 = 3.1 -> 3s).
		b.beforeLeaseFlush = func() {
			time.Sleep(1400 * time.Millisecond)
		}
		defer func() { b.beforeLeaseFlush = nil }()

		deadlineMono := coord.monoNow().Add(5 * time.Second)
		nowMono = coord.monoNowMs()
		rDelay := coord.RenewLease(context.Background(), PlanRequest{
			Schema: 2, OperationID: "ren-delay-5s", NodeID: 10, SessionID: "sess-v2-1",
			LeaseVersion: 2, LeaseSeconds: 90,
			NodeMonoDeadlineMs: nowMono + 5_000,
			ClockEpoch:         act.ClockEpoch,
			ResourceIDs:        []string{"fwd-100-tcp-g1"},
			LeaseEpochs:        map[string]int64{"fwd-100-tcp-g1": 1},
		})
		afterCall := time.Now()
		if !rDelay.Success {
			return fmt.Errorf("delayed renew unexpectedly failed: %+v", rDelay)
		}
		rem := rDelay.ResourceResults[0].LeaseRemaining
		if rem < 1 || rem > 3 {
			return fmt.Errorf("expected kernel TTL in [1,3]s after 1.4s pre-flush delay + 0.5s commitSlack on 5s grant, got %ds", rem)
		}
		if afterCall.Add(time.Duration(rem) * time.Second).After(deadlineMono.Add(150 * time.Millisecond)) {
			return fmt.Errorf("kernel expiry %v would exceed grant deadline %v", afterCall.Add(time.Duration(rem)*time.Second), deadlineMono)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestV2LeasePostFlushOverrunCompensatingFence(t *testing.T) {
	requireRootNetnsTest(t)
	nsName := "v2_lease_overrun"
	_ = runIP("netns", "del", nsName)
	if err := runIP("netns", "add", nsName); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = runIP("netns", "del", nsName) }()

	tmpDir := t.TempDir()
	err := runInNS(nsName, func() error {
		b, err := NewLinuxNetlinkBackend()
		if err != nil {
			return err
		}
		coord := NewCoordinator(b, NewJournalStore(filepath.Join(tmpDir, "overrun.json")), []byte("secret-v2-2"))
		defer coord.Stop()
		coord.ResetSession(11, "sess-v2-2")

		syncRec := coord.ClockSync(PlanRequest{Schema: 2, NodeID: 11, SessionID: "sess-v2-2", SyncID: "s2"})
		item := PlanItem{
			ResourceID: "fwd-200-tcp-g1", OwnerKind: "forward", OwnerID: 200, Role: "forward",
			Engine: EngineNftables, Family: 4, Transport: "tcp",
			Listen:  EndpointAddr{IP: "0.0.0.0", Port: 21002},
			Targets: []TargetSpec{{TargetID: "T1", IP: "198.51.100.11", Port: 31002}},
			Billing: "account", Generation: 1, MeterEpoch: 1, LeaseSeconds: 90,
		}
		act := coord.ActivatePlan(context.Background(), PlanRequest{
			Schema: 2, OperationID: "op-overrun-init", NodeID: 11, SessionID: "sess-v2-2",
			Owner: OwnerRef{Kind: "forward", ID: 200}, Revision: 1, PolicyEpoch: 1,
			LeaseVersion: 2, LeaseSeconds: 90,
			NodeMonoDeadlineMs: syncRec.NodeMonoMs + 30_000,
			ClockEpoch:         syncRec.ClockEpoch,
			Items:              []PlanItem{item},
		})
		if !act.Success {
			return fmt.Errorf("initial activate failed: %+v", act)
		}
		tok := act.ResourceResults[0].Token

		// Inject a 1.2s stall during flush (> 500ms commitSlack) on a 3.0s remaining grant:
		// pre-flush writes 2s TTL (floor((3.0-0.5)/1)=2s), then afterFlush is at +1.2s -> 1.2+2=3.2s > 3.0s!
		// Must trigger compensating fence (delete lease_set + add drop_set) and reject renewal.
		b.afterLeaseFlush = func() {
			time.Sleep(1200 * time.Millisecond)
		}
		defer func() { b.afterLeaseFlush = nil }()

		nowMono := coord.monoNowMs()
		ren := coord.RenewLease(context.Background(), PlanRequest{
			Schema: 2, OperationID: "ren-overrun", NodeID: 11, SessionID: "sess-v2-2",
			LeaseVersion: 2, LeaseSeconds: 90,
			NodeMonoDeadlineMs: nowMono + 3_000,
			ClockEpoch:         syncRec.ClockEpoch,
			ResourceIDs:        []string{"fwd-200-tcp-g1"},
			LeaseEpochs:        map[string]int64{"fwd-200-tcp-g1": 1},
		})
		if ren.Success {
			return fmt.Errorf("expected overrun renew to fail, got success: %+v", ren)
		}
		if len(ren.ResourceResults) != 1 || ren.ResourceResults[0].Reason != "LEASE_BUDGET_EXHAUSTED" {
			return fmt.Errorf("expected LEASE_BUDGET_EXHAUSTED, got %+v", ren.ResourceResults)
		}
		snap, err := b.Inspect(context.Background(), coord.state.InstanceID)
		if err != nil {
			return err
		}
		if snap.LeasedTokens[tok] || !snap.FencedTokens[tok] {
			return fmt.Errorf("expected token %d fenced & removed from lease_set after overrun, leased=%v fenced=%v",
				tok, snap.LeasedTokens[tok], snap.FencedTokens[tok])
		}
		b.afterLeaseFlush = nil
		second := item
		second.ResourceID, second.OwnerID, second.Listen.Port = "fwd-201-tcp-g1", 201, 21003
		ctx := context.Background()
		other := coord.ActivatePlan(ctx, PlanRequest{
			Schema: 2, OperationID: "unrelated", NodeID: 11, SessionID: "sess-v2-2",
			Owner: OwnerRef{Kind: "forward", ID: 201}, Revision: 1, PolicyEpoch: 1,
			LeaseVersion: 2, LeaseSeconds: 90, NodeMonoDeadlineMs: coord.monoNowMs() + 30_000,
			ClockEpoch: syncRec.ClockEpoch, Items: []PlanItem{second},
		})
		if !other.Success {
			return fmt.Errorf("unrelated apply: %+v", other)
		}
		short := PlanRequest{
			Schema: 2, OperationID: "shorten", NodeID: 11, SessionID: "sess-v2-2", LeaseVersion: 2,
			NodeMonoDeadlineMs: coord.monoNowMs() + 1000, ClockEpoch: syncRec.ClockEpoch,
			ResourceIDs: []string{second.ResourceID}, PolicyEpoch: 2,
		}
		if stale := coord.RenewLease(ctx, short); stale.Success || coord.state.Items[second.ResourceID].Item.Paused {
			return fmt.Errorf("stale policy changed active lease: %+v", stale)
		}
		short.PolicyEpoch = 1
		if r := coord.RenewLease(ctx, short); r.Success || len(r.ResourceResults) != 1 || !r.ResourceResults[0].Fenced {
			return fmt.Errorf("late cut did not fence: %+v", r)
		}
		short.ExpireOnly, short.NodeMonoDeadlineMs = true, 0
		gen := coord.state.SnapshotGen
		if r := coord.RenewLease(ctx, short); r.Success || len(r.ResourceResults) != 1 || !r.ResourceResults[0].Fenced ||
			r.ResourceResults[0].PauseReason != PauseReasonLeaseExpired || coord.state.SnapshotGen != gen {
			return fmt.Errorf("repeated expiry did not confirm the existing fence: %+v", r)
		}
		snap, err = b.Inspect(ctx, coord.state.InstanceID)
		if err != nil {
			return err
		}
		for _, rid := range []string{item.ResourceID, second.ResourceID} {
			pi := coord.state.Items[rid]
			if !pi.Item.Paused || pi.PauseReason != PauseReasonLeaseExpired || snap.LeasedTokens[pi.Token] || !snap.FencedTokens[pi.Token] {
				return fmt.Errorf("expired resource %s remained available", rid)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestV2ClockSkewSmallRollbackAndRestartFailClosed(t *testing.T) {
	requireRootNetnsTest(t)
	nsName := "v2_clock_restart"
	_ = runIP("netns", "del", nsName)
	if err := runIP("netns", "add", nsName); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = runIP("netns", "del", nsName) }()

	tmpDir := t.TempDir()
	journalPath := filepath.Join(tmpDir, "clock.json")
	err := runInNS(nsName, func() error {
		b, err := NewLinuxNetlinkBackend()
		if err != nil {
			return err
		}
		wallOffsetMs := int64(-45_000) // Static -45s wall skew relative to real clock!
		coord := NewCoordinator(b, NewJournalStore(journalPath), []byte("secret-v2-3"))
		coord.nowWallFunc = func() int64 { return time.Now().UnixMilli() + wallOffsetMs }
		coord.lastClockSec = coord.wallNowMs() / 1000
		coord.wallAnchorMs = coord.wallNowMs()
		coord.ResetSession(12, "sess-v2-3")

		sync1 := coord.ClockSync(PlanRequest{Schema: 2, NodeID: 12, SessionID: "sess-v2-3", SyncID: "s-skew"})
		if !sync1.Success {
			return fmt.Errorf("sync under -45s skew failed: %+v", sync1)
		}

		// Activate 2 forwards: fwd-301 will stay active until restart; fwd-302 will be explicitly fenced.
		makeItem := func(id int64, port int) PlanItem {
			return PlanItem{
				ResourceID: fmt.Sprintf("fwd-%d-tcp-g1", id), OwnerKind: "forward", OwnerID: id, Role: "forward",
				Engine: EngineNftables, Family: 4, Transport: "tcp",
				Listen:  EndpointAddr{IP: "0.0.0.0", Port: port},
				Targets: []TargetSpec{{TargetID: "T1", IP: "198.51.100.12", Port: port + 1000}},
				Billing: "account", Generation: 1, MeterEpoch: 1, LeaseSeconds: 90,
			}
		}
		act1 := coord.ActivatePlan(context.Background(), PlanRequest{
			Schema: 2, OperationID: "op-301", NodeID: 12, SessionID: "sess-v2-3",
			Owner: OwnerRef{Kind: "forward", ID: 301}, Revision: 1, PolicyEpoch: 1,
			LeaseVersion: 2, LeaseSeconds: 90, NodeMonoDeadlineMs: sync1.NodeMonoMs + 90_000, ClockEpoch: sync1.ClockEpoch,
			Items: []PlanItem{makeItem(301, 21301)},
		})
		act2 := coord.ActivatePlan(context.Background(), PlanRequest{
			Schema: 2, OperationID: "op-302", NodeID: 12, SessionID: "sess-v2-3",
			Owner: OwnerRef{Kind: "forward", ID: 302}, Revision: 1, PolicyEpoch: 1,
			LeaseVersion: 2, LeaseSeconds: 90, NodeMonoDeadlineMs: sync1.NodeMonoMs + 90_000, ClockEpoch: sync1.ClockEpoch,
			Items: []PlanItem{makeItem(302, 21302)},
		})
		if !act1.Success || !act2.Success {
			return fmt.Errorf("v2 activate under -45s skew failed: %+v %+v", act1, act2)
		}

		// Explicitly fence fwd-302.
		fenceRec := coord.FenceService(context.Background(), PlanRequest{
			Schema: 2, OperationID: "op-fence-302", NodeID: 12, SessionID: "sess-v2-3",
			Owner: OwnerRef{Kind: "forward", ID: 302}, Revision: 1, PolicyEpoch: 2,
			ResourceIDs: []string{"fwd-302-tcp-g1"},
		})
		if !fenceRec.Success {
			return fmt.Errorf("fence 302 failed: %+v", fenceRec)
		}

		// Simulate 1.5s wall-clock rollback on node: clockEpoch MUST bump -> old epoch returns CLOCK_EPOCH_STALE!
		wallOffsetMs -= 1500
		staleRen := coord.RenewLease(context.Background(), PlanRequest{
			Schema: 2, OperationID: "ren-stale-epoch", NodeID: 12, SessionID: "sess-v2-3",
			LeaseVersion: 2, LeaseSeconds: 90, NodeMonoDeadlineMs: coord.monoNowMs() + 60_000,
			ClockEpoch:  sync1.ClockEpoch,
			ResourceIDs: []string{"fwd-301-tcp-g1"},
			LeaseEpochs: map[string]int64{"fwd-301-tcp-g1": 1},
		})
		if staleRen.Success || staleRen.FailureCode != ErrCodeClockEpochStale {
			return fmt.Errorf("expected CLOCK_EPOCH_STALE after 1.5s wall rollback, got %+v", staleRen)
		}

		// Re-sync gets a strictly higher clockEpoch and renews cleanly.
		sync2 := coord.ClockSync(PlanRequest{Schema: 2, NodeID: 12, SessionID: "sess-v2-3", SyncID: "s-resync"})
		if !sync2.Success || sync2.ClockEpoch <= sync1.ClockEpoch {
			return fmt.Errorf("expected incremented clockEpoch, got %+v vs %+v", sync2, sync1)
		}
		okRen := coord.RenewLease(context.Background(), PlanRequest{
			Schema: 2, OperationID: "ren-resync", NodeID: 12, SessionID: "sess-v2-3",
			LeaseVersion: 2, LeaseSeconds: 90, NodeMonoDeadlineMs: sync2.NodeMonoMs + 8_000,
			ClockEpoch:  sync2.ClockEpoch,
			ResourceIDs: []string{"fwd-301-tcp-g1"},
			LeaseEpochs: map[string]int64{"fwd-301-tcp-g1": 1},
		})
		if !okRen.Success {
			return fmt.Errorf("renew after clockEpoch resync failed: %+v", okRen)
		}
		// A wall-clock step can invalidate a sample, never the active monotonic grant.
		ctx := context.Background()
		rid := "fwd-301-tcp-g1"
		token := coord.state.Items[rid].Token
		wallOffsetMs += 10_000
		coord.EnforceLocalLeases(ctx)
		if _, err := coord.applyStateLocked(ctx, coord.state, coord.wallNowMs(), "", nil); err != nil {
			return err
		}
		live, err := b.Inspect(ctx, coord.state.InstanceID)
		if err != nil || !live.LeasedTokens[token] || live.FencedTokens[token] {
			return fmt.Errorf("wall step dropped live V2 lease: %v", err)
		}
		legacy := PlanRequest{Schema: 2, NodeID: 12, SessionID: "sess-v2-3", LeaseSeconds: 90,
			LeaseUntil: coord.wallNowMs() + 90_000, ResourceIDs: []string{rid}, PolicyEpoch: 1}
		if rr := coord.RenewLease(ctx, legacy); rr.Success {
			return fmt.Errorf("V2 session silently switched to V1")
		}
		coord.ResetSession(12, "legacy")
		legacy.SessionID = "legacy"
		rr := coord.RenewLease(ctx, legacy)
		if _, ok := coord.monoDeadlines[rid]; !rr.Success || ok || len(rr.ResourceResults) != 1 ||
			rr.ResourceResults[0].LeaseRemaining != 30 || coord.state.Items[rid].LeaseVersion != 0 {
			return fmt.Errorf("legacy renewal retained stale clock or wrong cap: %+v", rr)
		}
		coord.ResetSession(12, "v2-again")
		resync := coord.ClockSync(PlanRequest{Schema: 2, NodeID: 12, SessionID: "v2-again", SyncID: "fresh"})
		legacy.SessionID, legacy.LeaseVersion = "v2-again", 2
		legacy.ClockEpoch, legacy.NodeMonoDeadlineMs = resync.ClockEpoch, resync.NodeMonoMs+90_000
		if rr = coord.RenewLease(ctx, legacy); !rr.Success || coord.monoDeadlines[rid].IsZero() {
			return fmt.Errorf("V1 to V2 transition: %+v", rr)
		}
		coord.Stop()

		// Restart coordinator from journal: V2 active item MUST fail-closed as RESTART_UNVERIFIED,
		// while explicitly fenced item MUST keep EXPLICIT_FENCE!
		coord2 := NewCoordinator(b, NewJournalStore(journalPath), []byte("secret-v2-3"))
		coord2.Start(context.Background())
		defer coord2.Stop()
		coord2.ResetSession(12, "sess-v2-3b")

		pi301 := coord2.state.Items["fwd-301-tcp-g1"]
		pi302 := coord2.state.Items["fwd-302-tcp-g1"]
		if !pi301.Item.Paused || pi301.PauseReason != PauseReasonRestartUnverified {
			return fmt.Errorf("expected fwd-301 RESTART_UNVERIFIED after restart, got paused=%v reason=%q",
				pi301.Item.Paused, pi301.PauseReason)
		}
		if !pi302.Item.Paused || pi302.PauseReason != PauseReasonExplicitFence {
			return fmt.Errorf("expected fwd-302 to keep EXPLICIT_FENCE across restart, got paused=%v reason=%q",
				pi302.Item.Paused, pi302.PauseReason)
		}
		snap, err := b.Inspect(context.Background(), coord2.state.InstanceID)
		if err != nil {
			return err
		}
		if !snap.FencedTokens[pi301.Token] || snap.LeasedTokens[pi301.Token] {
			return fmt.Errorf("expected fwd-301 fenced in kernel on restart, leased=%v fenced=%v",
				snap.LeasedTokens[pi301.Token], snap.FencedTokens[pi301.Token])
		}

		// Now test >5s wall rollback -> CLOCK_ANOMALY preserved across restart!
		sync3 := coord2.ClockSync(PlanRequest{Schema: 2, NodeID: 12, SessionID: "sess-v2-3b", SyncID: "s3"})
		act3 := coord2.ActivatePlan(context.Background(), PlanRequest{
			Schema: 2, OperationID: "op-303", NodeID: 12, SessionID: "sess-v2-3b",
			Owner: OwnerRef{Kind: "forward", ID: 303}, Revision: 1, PolicyEpoch: 1,
			LeaseVersion: 2, LeaseSeconds: 90, NodeMonoDeadlineMs: sync3.NodeMonoMs + 90_000, ClockEpoch: sync3.ClockEpoch,
			Items: []PlanItem{makeItem(303, 21303)},
		})
		if !act3.Success {
			return fmt.Errorf("activate 303 failed: %+v", act3)
		}
		rollbackWall := time.Now().UnixMilli()
		coord2.nowWallFunc = func() int64 { return rollbackWall }
		coord2.EnforceLocalLeases(context.Background())
		rollbackWall -= 10_000 // -10s jump!
		coord2.EnforceLocalLeases(context.Background())
		if got := coord2.state.Items["fwd-303-tcp-g1"].PauseReason; got != PauseReasonClockAnomaly {
			return fmt.Errorf("expected CLOCK_ANOMALY after -10s rollback, got %q", got)
		}
		coord2.Stop()

		coord3 := NewCoordinator(b, NewJournalStore(journalPath), []byte("secret-v2-3"))
		coord3.Start(context.Background())
		defer coord3.Stop()
		if got := coord3.state.Items["fwd-303-tcp-g1"].PauseReason; got != PauseReasonClockAnomaly {
			return fmt.Errorf("expected CLOCK_ANOMALY preserved across restart, got %q", got)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestV2OwnerMeteringCap150sAndLockFreeConntrack(t *testing.T) {
	nowMono := time.Now()
	nowWall := time.Now().UnixMilli()

	// Wrap memory backend to test pure monotonic 150s owner cap + lock-free ListConntrack.
	baseBackend := newMockBackend()
	conntrackStarted := make(chan struct{})
	conntrackRelease := make(chan struct{})
	var ctOnce sync.Once
	wrapped := &conntrackBlockingBackend{
		Backend: baseBackend,
		onListConntrack: func() {
			ctOnce.Do(func() {
				close(conntrackStarted)
				<-conntrackRelease
			})
		},
	}

	coord := NewCoordinator(wrapped, NewJournalStore(filepath.Join(t.TempDir(), "meter.json")), []byte("secret-m"))
	coord.nowMonoFunc = func() time.Time { return nowMono }
	coord.nowWallFunc = func() int64 { return nowWall }
	coord.ResetSession(20, "sess-m")

	syncRec := coord.ClockSync(PlanRequest{Schema: 2, NodeID: 20, SessionID: "sess-m", SyncID: "sm"})
	if !syncRec.Success {
		t.Fatalf("sync failed: %+v", syncRec)
	}

	// Activate both TCP & UDP for forward #500, plus a chain entry #600.
	fwdItems := []PlanItem{
		{
			ResourceID: "fwd-500-tcp-g1", OwnerKind: "forward", OwnerID: 500, Role: "forward",
			Engine: EngineNftables, Family: 4, Transport: "tcp",
			Listen: EndpointAddr{IP: "0.0.0.0", Port: 22500}, Targets: []TargetSpec{{TargetID: "T1", IP: "198.51.100.5", Port: 32500}},
			Billing: "account", BindingID: "bind-500", Generation: 1, MeterEpoch: 1, LeaseSeconds: 90,
		},
		{
			ResourceID: "fwd-500-udp-g1", OwnerKind: "forward", OwnerID: 500, Role: "forward",
			Engine: EngineNftables, Family: 4, Transport: "udp",
			Listen: EndpointAddr{IP: "0.0.0.0", Port: 22500}, Targets: []TargetSpec{{TargetID: "T1", IP: "198.51.100.5", Port: 32500}},
			Billing: "account", BindingID: "bind-500", Generation: 1, MeterEpoch: 1, LeaseSeconds: 90,
		},
	}
	chainItem := PlanItem{
		ResourceID: "chain-600-tcp-g1", OwnerKind: "chain", OwnerID: 600, Role: "entry",
		Engine: EngineNftables, Family: 4, Transport: "tcp",
		Listen: EndpointAddr{IP: "0.0.0.0", Port: 22600}, Next: &EndpointAddr{IP: "198.51.100.6", Port: 32600},
		Billing: "chain", BindingID: "bind-600", Generation: 1, MeterEpoch: 1, LeaseSeconds: 120,
	}
	actFwd := coord.ActivatePlan(context.Background(), PlanRequest{
		Schema: 2, OperationID: "op-500", NodeID: 20, SessionID: "sess-m",
		Owner: OwnerRef{Kind: "forward", ID: 500}, Revision: 1, PolicyEpoch: 1,
		LeaseVersion: 2, LeaseSeconds: 90, NodeMonoDeadlineMs: syncRec.NodeMonoMs + 90_000, ClockEpoch: syncRec.ClockEpoch,
		Items: fwdItems,
	})
	actChain := coord.ActivatePlan(context.Background(), PlanRequest{
		Schema: 2, OperationID: "op-600", NodeID: 20, SessionID: "sess-m",
		Owner: OwnerRef{Kind: "chain", ID: 600}, Revision: 1, PolicyEpoch: 1,
		LeaseVersion: 2, LeaseSeconds: 120, NodeMonoDeadlineMs: syncRec.NodeMonoMs + 120_000, ClockEpoch: syncRec.ClockEpoch,
		Items: []PlanItem{chainItem},
	})
	if !actFwd.Success || !actChain.Success {
		t.Fatalf("activate failed: %+v %+v", actFwd, actChain)
	}

	// Simulate traffic ONLY on fwd-500-tcp-g1 and chain-600-tcp-g1, then sample (creates unacked batches with batchMono!).
	tcpTok := actFwd.ResourceResults[0].Token
	chainTok := actChain.ResourceResults[0].Token
	baseBackend.counters[tcpTok] = CounterReading{Token: tcpTok, Present: true, OrigBytes: 4096, ReplyBytes: 2048}
	baseBackend.counters[chainTok] = CounterReading{Token: chainTok, Present: true, OrigBytes: 8192, ReplyBytes: 4096}
	coord.mu.Lock()
	if err := coord.sampleCountersLocked(context.Background(), nowWall); err != nil {
		coord.mu.Unlock()
		t.Fatal(err)
	}
	coord.mu.Unlock()

	// Advance monotonic time by 80s, AND roll wall clock backward by 1.5s (pure monotonic must NOT grant extra 1.5s!).
	nowMono = nowMono.Add(80 * time.Second)
	nowWall += 80_000 - 1_500
	sync2 := coord.ClockSync(PlanRequest{Schema: 2, NodeID: 20, SessionID: "sess-m", SyncID: "sm2"})

	// Renew fwd-500-udp-g1 (sibling protocol with ZERO pending batches of its own!) AND chain-600-tcp-g1:
	// Both MUST be clamped by owner-level 150s monotonic ceiling: 150s - 80s = 70s -> -0.5s commitSlack = 69s!
	renClamp := coord.RenewLease(context.Background(), PlanRequest{
		Schema: 2, OperationID: "ren-clamp", NodeID: 20, SessionID: "sess-m",
		LeaseVersion: 2, LeaseSeconds: 120,
		NodeMonoDeadlineMs: sync2.NodeMonoMs + 120_000,
		ClockEpoch:         sync2.ClockEpoch,
		ResourceIDs:        []string{"fwd-500-udp-g1", "chain-600-tcp-g1"},
		LeaseEpochs:        map[string]int64{"fwd-500-udp-g1": 1, "chain-600-tcp-g1": 1},
	})
	if !renClamp.Success {
		t.Fatalf("clamped renew failed: %+v", renClamp)
	}
	for _, st := range renClamp.ResourceResults {
		if st.LeaseRemaining != 69 {
			t.Fatalf("expected pure monotonic 150s cap -> 69s for %s, got %ds", st.ResourceID, st.LeaseRemaining)
		}
	}

	// Verify STALE_POLICY is checked BEFORE USAGE_PENDING even past 120s!
	nowMono = nowMono.Add(45 * time.Second) // total 125s > 120s!
	nowWall += 45_000
	renOrder := coord.RenewLease(context.Background(), PlanRequest{
		Schema: 2, OperationID: "ren-order", NodeID: 20, SessionID: "sess-m",
		LeaseVersion: 2, LeaseSeconds: 90,
		NodeMonoDeadlineMs: coord.monoNowMs() + 90_000,
		ClockEpoch:         sync2.ClockEpoch,
		ResourceIDs:        []string{"fwd-500-udp-g1", "chain-600-tcp-g1"},
		LeaseEpochs:        map[string]int64{"fwd-500-udp-g1": 999, "chain-600-tcp-g1": 1},
	})
	if renOrder.Success {
		t.Fatalf("expected failure past 120s, got success")
	}
	if renOrder.ResourceResults[0].Reason != "STALE_POLICY" {
		t.Fatalf("expected STALE_POLICY before USAGE_PENDING, got %+v", renOrder.ResourceResults[0])
	}
	if renOrder.ResourceResults[1].Reason != "USAGE_PENDING" {
		t.Fatalf("expected USAGE_PENDING past 120s for chain entry, got %+v", renOrder.ResourceResults[1])
	}

	// Simulate restart losing in-memory batchMono: V2 renew MUST conservatively return USAGE_PENDING even if age < 120s!
	coord.mu.Lock()
	coord.batchMono = make(map[string]time.Time)
	coord.mu.Unlock()
	renLostMono := coord.RenewLease(context.Background(), PlanRequest{
		Schema: 2, OperationID: "ren-lost-mono", NodeID: 20, SessionID: "sess-m",
		LeaseVersion: 2, LeaseSeconds: 90,
		NodeMonoDeadlineMs: coord.monoNowMs() + 90_000,
		ClockEpoch:         sync2.ClockEpoch,
		ResourceIDs:        []string{"chain-600-tcp-g1"},
		LeaseEpochs:        map[string]int64{"chain-600-tcp-g1": 1},
	})
	if renLostMono.Success || renLostMono.ResourceResults[0].Reason != "USAGE_PENDING" {
		t.Fatalf("expected conservative USAGE_PENDING when batchMono lost across restart, got %+v", renLostMono)
	}

	// Test lock-free ListConntrack in EnforceLocalLeases:
	// Add a due tombstone and let fwd-500-tcp-g1 expire, then run EnforceLocalLeases concurrently with ClockSync.
	coord.mu.Lock()
	tombTok, _ := coord.tokens.Allocate(PlanItem{ResourceID: "tomb-res", Family: 4, Transport: "tcp", Listen: EndpointAddr{IP: "0.0.0.0", Port: 29999}})
	coord.tokens.MarkTombstone("tomb-res")
	coord.tokens.Quarantine(tombTok, nowWall-1000)
	coord.state.Tokens = coord.tokens.Snapshot()
	coord.monoDeadlines["fwd-500-tcp-g1"] = nowMono.Add(-time.Second) // expired!
	coord.mu.Unlock()

	doneEnforce := make(chan struct{})
	go func() {
		coord.EnforceLocalLeases(context.Background())
		close(doneEnforce)
	}()

	select {
	case <-conntrackStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("ListConntrack was not called")
	}

	// While ListConntrack is blocked, ClockSync MUST acquire c.mu without blocking,
	// AND expired token MUST ALREADY have been fenced!
	syncDone := make(chan ClockSyncReceipt, 1)
	go func() {
		syncDone <- coord.ClockSync(PlanRequest{Schema: 2, NodeID: 20, SessionID: "sess-m", SyncID: "concurrent"})
	}()
	select {
	case rec := <-syncDone:
		if !rec.Success {
			t.Fatalf("concurrent ClockSync failed: %+v", rec)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ClockSync deadlocked behind ListConntrack!")
	}

	coord.mu.Lock()
	if !coord.state.Items["fwd-500-tcp-g1"].Item.Paused || coord.state.Items["fwd-500-tcp-g1"].PauseReason != PauseReasonLeaseExpired {
		coord.mu.Unlock()
		t.Fatalf("expired item was not fenced BEFORE ListConntrack!")
	}
	coord.mu.Unlock()

	close(conntrackRelease)
	<-doneEnforce

	// Tombstone should now be cleanly released after re-verification.
	coord.mu.Lock()
	for _, e := range coord.state.Tokens {
		if e.Token == tombTok && e.Tombstone {
			coord.mu.Unlock()
			t.Fatalf("expected tombstone token %d released after conntrack sweep", tombTok)
		}
	}
	coord.mu.Unlock()
}

type conntrackBlockingBackend struct {
	Backend
	onListConntrack func()
}

func (b *conntrackBlockingBackend) ListConntrack(ctx context.Context) ([]ConntrackFlow, error) {
	if b.onListConntrack != nil {
		b.onListConntrack()
	}
	return b.Backend.ListConntrack(ctx)
}

func TestV2InspectOwnerAuditSampleBeforeInspect(t *testing.T) {
	nowMono := time.Now()
	nowWall := time.Now().UnixMilli()
	mb := newMockBackend()
	coord := NewCoordinator(mb, NewJournalStore(filepath.Join(t.TempDir(), "audit.json")), []byte("secret-audit"))
	coord.nowMonoFunc = func() time.Time { return nowMono }
	coord.nowWallFunc = func() int64 { return nowWall }
	coord.ResetSession(30, "sess-audit")

	syncRec := coord.ClockSync(PlanRequest{Schema: 2, NodeID: 30, SessionID: "sess-audit", SyncID: "sa"})
	// Generation 1 TCP+UDP
	g1 := []PlanItem{
		{
			ResourceID: "fwd-700-tcp-g1", OwnerKind: "forward", OwnerID: 700, Role: "forward",
			Engine: EngineNftables, Family: 4, Transport: "tcp",
			Listen: EndpointAddr{IP: "0.0.0.0", Port: 23700}, Targets: []TargetSpec{{TargetID: "T1", IP: "198.51.100.7", Port: 33700}},
			Billing: "account", BindingID: "bind-700-g1", Generation: 1, MeterEpoch: 1, LeaseSeconds: 90,
		},
		{
			ResourceID: "fwd-700-udp-g1", OwnerKind: "forward", OwnerID: 700, Role: "forward",
			Engine: EngineNftables, Family: 4, Transport: "udp",
			Listen: EndpointAddr{IP: "0.0.0.0", Port: 23700}, Targets: []TargetSpec{{TargetID: "T1", IP: "198.51.100.7", Port: 33700}},
			Billing: "account", BindingID: "bind-700-g1", Generation: 1, MeterEpoch: 1, LeaseSeconds: 90,
		},
	}
	act1 := coord.ActivatePlan(context.Background(), PlanRequest{
		Schema: 2, OperationID: "op-700-g1", NodeID: 30, SessionID: "sess-audit",
		Owner: OwnerRef{Kind: "forward", ID: 700}, Revision: 1, PolicyEpoch: 1,
		LeaseVersion: 2, LeaseSeconds: 90, NodeMonoDeadlineMs: syncRec.NodeMonoMs + 90_000, ClockEpoch: syncRec.ClockEpoch,
		Items: g1,
	})
	if !act1.Success {
		t.Fatalf("g1 activate failed: %+v", act1)
	}
	g1TcpTok := act1.ResourceResults[0].Token

	// Activate generation 2 (drains g1!)
	g2 := []PlanItem{
		{
			ResourceID: "fwd-700-tcp-g2", OwnerKind: "forward", OwnerID: 700, Role: "forward",
			Engine: EngineNftables, Family: 4, Transport: "tcp",
			Listen: EndpointAddr{IP: "0.0.0.0", Port: 23700}, Targets: []TargetSpec{{TargetID: "T1", IP: "198.51.100.8", Port: 33700}},
			Billing: "account", BindingID: "bind-700-g2", Generation: 2, MeterEpoch: 2, LeaseSeconds: 90,
		},
		{
			ResourceID: "fwd-700-udp-g2", OwnerKind: "forward", OwnerID: 700, Role: "forward",
			Engine: EngineNftables, Family: 4, Transport: "udp",
			Listen: EndpointAddr{IP: "0.0.0.0", Port: 23700}, Targets: []TargetSpec{{TargetID: "T1", IP: "198.51.100.8", Port: 33700}},
			Billing: "account", BindingID: "bind-700-g2", Generation: 2, MeterEpoch: 2, LeaseSeconds: 90,
		},
	}
	act2 := coord.ActivatePlan(context.Background(), PlanRequest{
		Schema: 2, OperationID: "op-700-g2", NodeID: 30, SessionID: "sess-audit",
		Owner: OwnerRef{Kind: "forward", ID: 700}, Revision: 2, ExpectedRevision: 1, PolicyEpoch: 2,
		LeaseVersion: 2, LeaseSeconds: 90, NodeMonoDeadlineMs: syncRec.NodeMonoMs + 90_000, ClockEpoch: syncRec.ClockEpoch,
		Items: g2,
	})
	if !act2.Success {
		t.Fatalf("g2 activate failed: %+v", act2)
	}

	// Expire both generations via EnforceLocalLeases!
	nowMono = nowMono.Add(95 * time.Second)
	nowWall += 95_000
	coord.EnforceLocalLeases(context.Background())

	// Last-second traffic arrived on OLD draining generation g1 TCP BEFORE fencing, NOT yet sampled!
	mb.counters[g1TcpTok] = CounterReading{Token: g1TcpTok, Present: true, OrigBytes: 50000, ReplyBytes: 25000}

	// InspectPlan with SampleBeforeInspect=true MUST synchronously sample those bytes and report AnyUnsettled=true!
	owner := OwnerRef{Kind: "forward", ID: 700}
	insp1 := coord.InspectPlan(context.Background(), PlanRequest{
		Schema: 2, OperationID: "audit-1", NodeID: 30, SessionID: "sess-audit",
		Owner: owner, OwnerFilter: &owner, SampleBeforeInspect: true,
	})
	if !insp1.Success || insp1.OwnerAudit == nil || !insp1.OwnerAudit.Sampled {
		t.Fatalf("expected sampled OwnerAudit, got %+v", insp1)
	}
	if len(insp1.OwnerAudit.Resources) != 4 {
		t.Fatalf("expected all 4 resources across g1+g2 in OwnerAudit, got %d", len(insp1.OwnerAudit.Resources))
	}
	if !insp1.OwnerAudit.AnyUnsettled || insp1.OwnerAudit.TotalPendingUsage != 1 {
		t.Fatalf("expected old-gen unsampled bytes caught by SampleBeforeInspect, got %+v", insp1.OwnerAudit)
	}

	// Acknowledge the pending usage batch via SampleAndFlushUsage, then re-inspect!
	coord.SetUsageSender(func(ctx context.Context, batch UsageBatch) error { return nil })
	coord.SampleAndFlushUsage(context.Background())

	insp2 := coord.InspectPlan(context.Background(), PlanRequest{
		Schema: 2, OperationID: "audit-2", NodeID: 30, SessionID: "sess-audit",
		Owner: owner, OwnerFilter: &owner, SampleBeforeInspect: true,
	})
	if !insp2.Success || insp2.OwnerAudit == nil || !insp2.OwnerAudit.Sampled {
		t.Fatalf("second audit failed: %+v", insp2)
	}
	if insp2.OwnerAudit.AnyUnsettled || insp2.OwnerAudit.TotalPendingUsage != 0 || insp2.OwnerAudit.AnyCounterGap {
		t.Fatalf("expected fully settled OwnerAudit after ACK, got %+v", insp2.OwnerAudit)
	}
	for _, r := range insp2.OwnerAudit.Resources {
		if !r.Fenced || r.Leased || r.PauseReason != PauseReasonLeaseExpired || !r.Settled {
			t.Fatalf("unexpected settled resource state: %+v", r)
		}
	}
}
