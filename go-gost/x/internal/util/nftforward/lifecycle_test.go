package nftforward

import (
	"context"
	"errors"
	"github.com/go-gost/x/internal/util/forwardhealth"
	"path/filepath"
	"testing"
	"time"
)

func TestExitSharesOnlyMatchingSingleProtocolProbe(t *testing.T) {
	check := &healthSettings{TCP: true, UDPMode: "off"}
	it := PlanItem{Role: "exit", OwnerKind: "chain", OwnerID: 1, Generation: 4, Strategy: "fifo", Transport: "tcp",
		Listen: EndpointAddr{IP: "192.0.2.1", Port: 41003}, TargetHealth: check, ProbePort: 41004,
		Targets: []TargetSpec{{IP: "192.0.2.2", Port: 80}, {IP: "192.0.2.3", Port: 80}}}
	pair := func() (PlanItem, PlanItem) {
		a, b := it, it
		a.ResourceID = "tcp"
		a.ServiceName = "svc"
		b.ResourceID = "udp"
		b.ServiceName = "svc_udp"
		b.Transport = "udp"
		b.ProbePort = 0
		return a, b
	}
	for _, proto := range []string{"tcp", "udp"} {
		if proto == "udp" {
			check.TCP = false
			check.UDPMode = "echo_fixed"
		}
		a, b := pair()
		coord := &Coordinator{state: LocalState{Items: map[string]PersistedItem{
			"tcp": {State: "active", LeaseUntil: 2, Item: a},
			"udp": {State: "active", LeaseUntil: 2, Item: b},
		}}}
		groups := coord.healthGroupsLocked(1, time.Now())
		if len(groups) != 1 || healthProtocol(a) != proto || healthProtocol(b) != proto {
			t.Fatalf("exit pair did not share %s probe", proto)
		}
		b.Targets = append([]TargetSpec(nil), a.Targets...)
		b.Targets[0].Port++
		if healthKey(a) == healthKey(b) {
			t.Fatal("same generation target change retained old probe")
		}
	}
	check.TCP = true
	a, b := pair()
	if healthKey(a) == healthKey(b) || healthProtocol(a) != "tcp" || healthProtocol(b) != "udp" {
		t.Fatal("different enabled probes were merged")
	}
	it.Role = "forward"
	check.UDPMode = "off"
	a, b = pair()
	if healthKey(a) == healthKey(b) || healthProtocol(b) != "udp" {
		t.Fatal("ordinary forward probe unexpectedly shared")
	}
}

func TestReadbackTracksEffectiveState(t *testing.T) {
	key := IngressAnyKey{Family: 4, Proto: 17, Port: 21000}
	pi := PersistedItem{Token: 1, State: "active", Item: PlanItem{Family: 4, Transport: "udp",
		Listen: EndpointAddr{Port: 21000}, Targets: []TargetSpec{{IP: "192.0.2.1", Port: 443}}}}
	s := InspectSnapshot{StructuredReadback: true, BaseChainsOK: true, TokensPresent: map[uint16]bool{1: true},
		Counters:   map[uint16]CounterReading{1: {Token: 1, Present: true}},
		AcctMapped: map[uint16]uint8{1: 3}, ManagedAny: map[IngressAnyKey]bool{key: true},
		IngressAny: map[IngressAnyKey]uint16{key: 1}, MarkAny: map[IngressAnyKey]string{key: "m_1"},
		LeasedTokens: map[uint16]bool{1: true}, Masq: map[uint16]bool{1: true},
		DNATSingle: map[uint16]EndpointAddr{1: {IP: "192.0.2.1", Port: 443}}}
	check := func(want string) {
		t.Helper()
		if _, got := s.verify(pi, true); got != want {
			t.Fatalf("readback reason %q, want %q", got, want)
		}
	}
	check("")
	s.Counters = map[uint16]CounterReading{1: {Token: 1}}
	check("COUNTER_INCOMPLETE")
	s.Counters[1] = CounterReading{Token: 1, Present: true}
	healthy := false
	pi.Item.Targets[0].Healthy = &healthy
	check("INACTIVE_ITEM_STILL_IN_INGRESS")
	s.IngressAny, s.MarkAny = nil, nil
	check("")
	pi.Item.Paused, pi.State = true, "prepared"
	check("INACTIVE_FENCE_MISMATCH")
	s.FencedTokens, s.LeasedTokens = map[uint16]bool{1: true}, nil
	check("")
}

type cleanupBackend struct {
	*mockBackend
	lists, deletes int
	failRead       bool
}

func (b *cleanupBackend) ListConntrack(ctx context.Context) ([]ConntrackFlow, error) {
	b.lists++
	if b.failRead {
		return nil, errors.New("read error")
	}
	return b.mockBackend.ListConntrack(ctx)
}

func (b *cleanupBackend) DeleteConntrack(ctx context.Context, items map[uint16]PlanItem) error {
	b.deletes++
	return b.mockBackend.DeleteConntrack(ctx, items)
}

func TestPendingBatchKeepsTokenBindingsAcrossRestart(t *testing.T) {
	ctx := context.Background()
	b := newMockBackend()
	b.applyErr = errors.New("unconfirmed")
	store := NewJournalStore(filepath.Join(t.TempDir(), "pending.json"))
	c := NewCoordinator(b, store, nil)
	req := stage1Req("many", "activate", 1, stage1Item("a"))
	for _, name := range []string{"b", "c", "d", "e", "f", "g", "h"} {
		it := stage1Item(name)
		it.Listen.Port += len(req.Items)
		req.Items = append(req.Items, it)
	}
	r := c.ActivatePlan(ctx, req)
	intent := c.state.PendingIntents[r.CommandID]
	if r.Success || len(intent.NewItems) != len(req.Items) {
		t.Fatal(r)
	}
	check := func(c *Coordinator) {
		t.Helper()
		for id, want := range intent.AllocatedTokens {
			if got, ok := c.tokens.Lookup(id); !ok || got != want {
				t.Fatalf("%s: got token %d, want %d", id, got, want)
			}
		}
	}
	check(c)
	c.Stop()
	c = NewCoordinator(b, store, nil)
	defer c.Stop()
	check(c)
	b.applyErr = nil
	if r = c.ActivatePlan(ctx, req); !r.Success || len(c.state.PendingIntents) != 0 {
		t.Fatal(r)
	}
	check(c)
}

func TestBatchCleanupPreservesUnrelatedFlowsAndFailsClosed(t *testing.T) {
	ctx := context.Background()
	b := &cleanupBackend{mockBackend: newMockBackend()}
	c := NewCoordinator(b, NewJournalStore(filepath.Join(t.TempDir(), "c.json")), nil)
	defer c.Stop()
	req := stage1Req("create", "activate", 1, stage1Item("a"))
	for _, id := range []string{"b", "c"} {
		it := stage1Item(id)
		it.Listen.Port += len(req.Items)
		req.Items = append(req.Items, it)
	}
	if r := c.ActivatePlan(ctx, req); !r.Success {
		t.Fatal(r)
	}
	for _, pi := range c.state.Items {
		b.flows[pi.Token] = []ConntrackFlow{{Token: pi.Token}}
	}
	c.SetNodeIdentity(1, "")
	b.lists, b.deletes, b.failRead = 0, 0, true
	retire := PlanRequest{OperationID: "retire", ResourceIDs: []string{"a", "b"}, DeleteConntrack: true}
	r := c.RetirePlan(ctx, retire)
	if r.Success || r.FailureCode != ErrCodeCleanupPending || len(c.state.Items) != 3 ||
		b.lists != 1 || b.deletes != 1 || len(b.flows) != 1 || len(b.flows[c.state.Items["c"].Token]) != 1 {
		t.Fatal(r, b.lists, b.deletes, b.flows)
	}
	b.failRead = false
	retire.OperationID = "retry"
	if r = c.RetirePlan(ctx, retire); !r.Success || len(c.state.Items) != 1 || b.lists != 2 || b.deletes != 2 {
		t.Fatal(r, b.lists, b.deletes)
	}
}

func TestOldTargetsRetainedOnlyForCleanup(t *testing.T) {
	before := PersistedItem{Token: 10, Item: stage1Item("same")}
	after := PersistedItem{Token: 10, Item: stage1Item("same")}
	after.Item.Targets[0].Port++
	after.rememberDestinations(before)
	newer := PersistedItem{Token: 10, Item: after.Item}
	newer.rememberDestinations(after)
	if len(newer.cleanupItem().Targets) != 2 || len(activeTargets(newer.Item)) != 1 || activeTargets(newer.Item)[0].Port != 31001 {
		t.Fatal(newer)
	}
}

func TestTargetEligibilityAndRecovery(t *testing.T) {
	for _, strategy := range []string{"fifo", "latency", "round", "rand"} {
		it := stage1Item("fwd-1-udp-g1")
		it.Strategy = strategy
		it.Targets = append(it.Targets, TargetSpec{IP: "198.51.100.2", Port: 31000})
		s := forwardhealth.Snapshot{LastProbeAt: 1, SelectedTarget: "198.51.100.2:31000", Targets: []forwardhealth.Sample{
			{Target: "198.51.100.1:31000", Available: false},
			{Target: "198.51.100.2:31000", Available: true},
		}}
		if !applyHealth(&it, s) || len(activeTargets(it)) != 1 || activeTargets(it)[0].IP != "198.51.100.2" {
			t.Fatal(strategy, "wrong surviving target")
		}
		s.AllUnavailable = true
		if !applyHealth(&it, s) || len(activeTargets(it)) != 0 {
			t.Fatal(strategy, "empty pool must not admit new flows")
		}
		s.AllUnavailable = false
		s.Targets[0].Available = true
		s.SelectedTarget = s.Targets[0].Target
		applyHealth(&it, s)
		want := 1
		if strategy == "rand" || strategy == "round" {
			want = 2
		}
		if len(activeTargets(it)) != want || activeTargets(it)[0].IP != "198.51.100.1" {
			t.Fatal(strategy, "bad recovery")
		}
		s.Egress = &forwardhealth.Sample{Available: true}
		if applyHealth(&it, s) {
			t.Fatal("STUN is not evidence of target health")
		}
	}
}

func TestLifecycleLeaseScopesAndGeneration(t *testing.T) {
	ctx := context.Background()
	mb := newMockBackend()
	c := NewCoordinator(mb, NewJournalStore(filepath.Join(t.TempDir(), "journal")), nil)
	defer c.Stop()
	c.SetNodeIdentity(1, "live")
	old := stage1Item("fwd-1-udp-g1")
	if r := c.ActivatePlan(ctx, stage1Req("initial", "activate", 1, old)); !r.Success {
		t.Fatal(r)
	}
	next := stage1Item("fwd-1-udp-g2")
	next.Generation = 2
	if r := c.ActivatePlan(ctx, stage1Req("second", "activate", 2, next)); !r.Success {
		t.Fatal(r)
	}
	if !c.state.Items[old.ResourceID].Item.Draining {
		t.Fatal("previous generation accepts new flows")
	}
	req := PlanRequest{Schema: 2, NodeID: 1, SessionID: "live", LeaseUntil: time.Now().Add(29 * time.Second).UnixMilli(), PolicyEpoch: 2,
		ResourceIDs: []string{old.ResourceID, next.ResourceID, "missing"}}
	r := c.RenewLease(ctx, req)
	if !r.Success || len(r.ResourceResults) != 3 || r.ResourceResults[0].Reason != "DRAIN_SCOPE_MISMATCH" ||
		r.ResourceResults[1].LeaseUntil == 0 || r.ResourceResults[1].LeaseUntil > req.LeaseUntil ||
		r.ResourceResults[2].Reason != "NOT_FOUND" {
		t.Fatal(r)
	}
	req.SessionID = "stale"
	if c.RenewLease(ctx, req).Success {
		t.Fatal("stale session accepted")
	}
	req.SessionID = "live"
	req.LeaseUntil = time.Now().Add(-time.Second).UnixMilli()
	if c.RenewLease(ctx, req).Success {
		t.Fatal("past deadline accepted")
	}
	wrong := PlanRequest{Owner: OwnerRef{"forward", 2}, ResourceIDs: []string{next.ResourceID}}
	if c.RetirePlan(ctx, wrong).Success || c.FenceService(ctx, wrong).Success {
		t.Fatal("foreign owner changed rule")
	}
	if r := c.RetirePlan(ctx, PlanRequest{Owner: OwnerRef{"forward", 1}, ResourceIDs: []string{old.ResourceID}}); !r.Success {
		t.Fatal(r)
	}
	if len(c.state.Items) != 1 || c.state.Items[next.ResourceID].State != "active" {
		t.Fatal("new generation affected")
	}
}

func TestLifecycleUsageRetryBeforeRelease(t *testing.T) {
	ctx := context.Background()
	mb := newMockBackend()
	var received []UsageBatch
	c := NewCoordinator(mb, NewJournalStore(filepath.Join(t.TempDir(), "journal")), nil)
	c.SetUsageSender(func(_ context.Context, b UsageBatch) error {
		received = append(received, b)
		if len(received) == 1 {
			return errors.New("lost acknowledgement")
		}
		return nil
	})
	defer c.Stop()
	c.SetNodeIdentity(1, "live")
	it := stage1Item("fwd-1-udp-g1")
	it.BindingID = "bind-1"
	if r := c.ActivatePlan(ctx, stage1Req("install", "activate", 1, it)); !r.Success {
		t.Fatal(r)
	}
	tok := c.state.Items[it.ResourceID].Token
	mb.counters[tok] = CounterReading{Token: tok, Present: true, OrigBytes: 120, ReplyBytes: 240}
	c.SampleAndFlushUsage(ctx)
	req := PlanRequest{Owner: OwnerRef{"forward", 1}, ResourceIDs: []string{it.ResourceID}, DeleteConntrack: true}
	if r := c.RetirePlan(ctx, req); r.Success || len(c.state.Items) != 1 {
		t.Fatal("released before ACK", r)
	}
	c.SampleAndFlushUsage(ctx)
	if len(received) != 2 || received[0].Digest != received[1].Digest || len(c.state.PendingBatches) != 0 {
		t.Fatal(received)
	}
	if r := c.RetirePlan(ctx, req); !r.Success || len(c.state.Items) != 0 || len(c.state.FencedTokens) != 0 {
		t.Fatal(r)
	}
}

func TestLifecycleFencePropagatesConntrackFailure(t *testing.T) {
	ctx := context.Background()
	mb := failDeleteConntrackBackend{newMockBackend()}
	c := NewCoordinator(mb, NewJournalStore(filepath.Join(t.TempDir(), "journal")), nil)
	defer c.Stop()
	it := stage1Item("fwd-1-udp-g1")
	if r := c.ActivatePlan(ctx, stage1Req("install", "activate", 1, it)); !r.Success {
		t.Fatal(r)
	}
	r := c.FenceService(ctx, PlanRequest{Owner: OwnerRef{"forward", 1}, ResourceIDs: []string{it.ResourceID}, DeleteConntrack: true})
	if r.Success || !r.Retryable || !c.state.Items[it.ResourceID].Item.Paused || len(r.ResourceResults) != 1 || r.ResourceResults[0].Reason != CleanupDeleteFailed {
		t.Fatal(r)
	}
}

type lingeringFlowBackend struct{ *cleanupBackend }

func (b lingeringFlowBackend) DeleteConntrack(context.Context, map[uint16]PlanItem) error { return nil }
func TestLifecycleFenceReportsOnlyRemainingFlows(t *testing.T) {
	ctx := context.Background()
	mb := lingeringFlowBackend{&cleanupBackend{mockBackend: newMockBackend()}}
	c := NewCoordinator(mb, NewJournalStore(filepath.Join(t.TempDir(), "journal")), nil)
	defer c.Stop()
	it := stage1Item("fwd-1-udp-g1")
	if r := c.ActivatePlan(ctx, stage1Req("install", "activate", 1, it)); !r.Success {
		t.Fatal(r)
	}
	tok := c.state.Items[it.ResourceID].Token
	mb.flows[tok] = []ConntrackFlow{{Token: tok}, {Token: tok}}
	req := PlanRequest{Owner: OwnerRef{"forward", 1}, ResourceIDs: []string{it.ResourceID}, DeleteConntrack: true}
	mb.failRead = true
	if r := c.FenceService(ctx, req); r.Success || len(r.ResourceResults) != 1 || r.ResourceResults[0].Reason != CleanupListFailed || r.ResourceResults[0].ActiveFlows != -1 {
		t.Fatal(r)
	}
	mb.failRead = false
	if r := c.FenceService(ctx, req); r.Success || len(r.ResourceResults) != 1 || r.ResourceResults[0].Reason != CleanupFlows || r.ResourceResults[0].ActiveFlows != 2 {
		t.Fatal(r)
	}
	delete(mb.flows, tok)
	if r := c.FenceService(ctx, req); !r.Success || len(r.ResourceResults) != 1 || !r.ResourceResults[0].Fenced || r.ResourceResults[0].ActiveFlows != 0 {
		t.Fatal(r)
	}
}

// A healthy probe is not permission to reopen an entry after either
// protocol loses its lease during a panel restart.
func TestLifecycleRouteRequiresLivePair(t *testing.T) {
	c := NewCoordinator(newMockBackend(), NewJournalStore(filepath.Join(t.TempDir(), "journal")), nil)
	defer c.Stop()
	c.SetNodeIdentity(1, "live")
	owner := OwnerRef{"chain", 1}
	c.state.OwnerFloors[ownerKeyOf(owner)] = 2
	c.state.OwnerPolicyEpochs[ownerKeyOf(owner)] = 4
	req := PlanRequest{Schema: 2, NodeID: 1, SessionID: "live", Revision: 2, PolicyEpoch: 4, Owner: owner, Action: "activate", RequireActive: true}
	for i, proto := range []string{"tcp", "udp"} {
		it := PlanItem{OwnerKind: owner.Kind, OwnerID: 1, ResourceID: "ch-1-entry-" + proto + "-g2", Role: "entry", Generation: 2, Transport: proto}
		req.Items = append(req.Items, it)
		c.state.Items[it.ResourceID] = PersistedItem{Item: it, State: "active", LeaseVersion: 2, LeaseUntil: time.Now().Add(time.Minute).UnixMilli(), Token: uint16(i + 1)}
		c.monoDeadlines[it.ResourceID] = time.Now().Add(time.Minute)
	}
	check := func(want bool) {
		t.Helper()
		r := PlanReceipt{CommandID: "switch-local:activate", ObservedAt: time.Now().UnixMilli()}
		if got := c.checkPlanRevision(context.Background(), req, &r); got != want || !want && r.FailureCode != ErrCodePolicyConflict {
			t.Fatal(got, want, r)
		}
	}
	check(true)
	id := req.Items[1].ResourceID
	delete(c.monoDeadlines, id)
	check(false)
	c.monoDeadlines[id] = time.Now().Add(-time.Second)
	check(false)
	c.monoDeadlines[id] = time.Now().Add(time.Minute)
	item := c.state.Items[id]
	item.Item.Paused = true
	c.state.Items[id] = item
	check(false)
}
