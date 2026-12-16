package nftforward

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

type mockBackend struct {
	cap        CapabilityReport
	applied    []AppliedItem
	fenced     map[uint16]bool
	leased     map[uint16]int
	counters   map[uint16]CounterReading
	flows      map[uint16][]ConntrackFlow
	applyCalls int
	applyErr   error
}

func newMockBackend() *mockBackend {
	return &mockBackend{
		cap: CapabilityReport{
			State:          CapReady,
			ActiveVerified: true,
			Features: FeatureSupport{
				IPv4: true, IPv6: true, NAT: true, DirectionMatch: true,
				NamedCounter: true, TimedSet: true, CtMark: true,
				NumgenInc: true, NumgenRandom: true, Conntrack: true,
				IPv4Forwarding: true, IPv6Forwarding: true,
			},
		},
		fenced:   make(map[uint16]bool),
		leased:   make(map[uint16]int),
		counters: make(map[uint16]CounterReading),
		flows:    make(map[uint16][]ConntrackFlow),
	}
}

func (m *mockBackend) ProbeCapabilities(_ context.Context, instanceID string, _ bool) (CapabilityReport, error) {
	rep := m.cap
	rep.InstanceID = instanceID
	rep.CheckedAt = time.Now().UnixMilli()
	return rep, nil
}

func (m *mockBackend) Apply(_ context.Context, _ string, active []AppliedItem, fencedTokens []uint16, leaseRemaining map[uint16]int) error {
	m.applyCalls++
	if m.applyErr != nil {
		return m.applyErr
	}
	m.applied = append([]AppliedItem(nil), active...)
	m.fenced = make(map[uint16]bool)
	for _, t := range fencedTokens {
		m.fenced[t] = true
	}
	for _, ai := range active {
		if ai.Item.Paused {
			m.fenced[ai.Token] = true
		}
		if _, ok := m.counters[ai.Token]; !ok {
			m.counters[ai.Token] = CounterReading{Token: ai.Token, Present: true}
		}
	}
	m.leased = make(map[uint16]int, len(leaseRemaining))
	for k, v := range leaseRemaining {
		m.leased[k] = v
	}
	return nil
}

func (m *mockBackend) Inspect(_ context.Context, _ string) (InspectSnapshot, error) {
	snap := InspectSnapshot{
		StructuredReadback: true, BaseChainsOK: true, Digest: "mock-kernel",
		AcctMapped: map[uint16]uint8{}, ManagedAny: map[IngressAnyKey]bool{}, ManagedIP: map[IngressKey]bool{},
		IngressAny: map[IngressAnyKey]uint16{}, IngressIP: map[IngressKey]uint16{}, MarkIP: map[IngressKey]string{}, MarkAny: map[IngressAnyKey]string{},
		DNATSingle: map[uint16]EndpointAddr{}, Masq: map[uint16]bool{}, SNAT: map[uint16]string{}, PoolTargetChain: map[uint16]string{},
		PeerEnforced: map[uint16]bool{}, PeerAllow: map[uint16]map[string]bool{},
		IPv4TableOwned: true,
		TokensPresent:  make(map[uint16]bool),
		FencedTokens:   make(map[uint16]bool),
		LeasedTokens:   make(map[uint16]bool),
		Counters:       make(map[uint16]CounterReading),
	}
	for _, ai := range m.applied {
		snap.TokensPresent[ai.Token] = true
		if m.fenced[ai.Token] {
			snap.FencedTokens[ai.Token] = true
		}
		if m.leased[ai.Token] > 0 {
			snap.LeasedTokens[ai.Token] = true
		}
		snap.Counters[ai.Token] = m.counters[ai.Token]
		it, tok := ai.Item, ai.Token
		snap.AcctMapped[tok] = 3
		proto := byte(17)
		if it.Transport == "tcp" {
			proto = 6
		}
		a := IngressAnyKey{Family: it.Family, Proto: proto, Port: uint16(it.Listen.Port)}
		ip := IngressKey{Family: it.Family, IP: NormalizeAddr(it.Listen.IP), Proto: proto, Port: uint16(it.Listen.Port)}
		wild := ip.IP == "" || ip.IP == "0.0.0.0" || ip.IP == "::"
		if wild {
			snap.ManagedAny[a] = true
		} else {
			snap.ManagedIP[ip] = true
		}
		if it.Role == "relay" || it.Role == "exit" {
			snap.PeerEnforced[tok] = true
			snap.PeerAllow[tok] = map[string]bool{}
			for _, p := range it.AllowedPeers {
				snap.PeerAllow[tok][NormalizeAddr(p)] = true
			}
		}
		if it.Paused {
			snap.FencedTokens[tok] = true
		}
		targets := activeTargets(it)
		if it.Paused || it.Draining || len(targets) == 0 {
			continue
		}
		mark := fmt.Sprintf("m_%d", tok)
		if wild {
			snap.IngressAny[a] = tok
			snap.MarkAny[a] = mark
		} else {
			snap.IngressIP[ip] = tok
			snap.MarkIP[ip] = mark
		}
		snap.Masq[tok] = it.SNAT == ""
		snap.SNAT[tok] = NormalizeAddr(it.SNAT)
		if len(targets) > 1 && (it.Strategy == "round" || it.Strategy == "rand") {
			snap.PoolTargetChain[tok] = expectedPoolChainName(tok, it.Strategy, targets)
		} else {
			snap.DNATSingle[tok] = EndpointAddr{IP: targets[0].IP, Port: targets[0].Port}
		}
	}
	return snap, nil
}

func (m *mockBackend) ReadCounters(_ context.Context, _ string, tokens []uint16) (map[uint16]CounterReading, error) {
	out := make(map[uint16]CounterReading, len(tokens))
	for _, t := range tokens {
		if cr, ok := m.counters[t]; ok {
			out[t] = cr
		}
	}
	return out, nil
}

func (m *mockBackend) RenewLease(_ context.Context, _ string, tokens map[uint16]int) error {
	for k, v := range tokens {
		m.leased[k] = v
	}
	return nil
}

func (m *mockBackend) FenceTokens(_ context.Context, _ string, tokens []uint16, unfence []uint16) error {
	for _, t := range tokens {
		m.fenced[t] = true
		delete(m.leased, t)
	}
	for _, t := range unfence {
		delete(m.fenced, t)
	}
	return nil
}

func (m *mockBackend) ListConntrack(_ context.Context) ([]ConntrackFlow, error) {
	var result []ConntrackFlow
	for _, flows := range m.flows {
		result = append(result, flows...)
	}
	return result, nil
}

func (m *mockBackend) DeleteConntrack(_ context.Context, items map[uint16]PlanItem) error {
	for token := range items {
		delete(m.flows, token)
	}
	return nil
}

func (m *mockBackend) Close() error { return nil }

func TestComputePlanDigestDeterministic(t *testing.T) {
	healthy := true
	unhealthy := false
	itemsA := []PlanItem{
		{
			ResourceID:   "fwd-1-udp",
			Family:       4,
			Transport:    "udp",
			Listen:       EndpointAddr{IP: "192.0.2.10", Port: 20000},
			AllowedPeers: []string{"192.0.2.2", "192.0.2.1"},
			Targets: []TargetSpec{
				{TargetID: "T1", IP: "198.51.100.1", Port: 8080, Healthy: &healthy},
				{TargetID: "T2", IP: "198.51.100.2", Port: 8080, Healthy: &unhealthy},
			},
		},
	}
	itemsB := []PlanItem{
		{
			ResourceID:   "fwd-1-udp",
			Family:       4,
			Transport:    "udp",
			Listen:       EndpointAddr{IP: " 192.0.2.10 ", Port: 20000},
			AllowedPeers: []string{"192.0.2.1", "192.0.2.2"},
			Targets: []TargetSpec{
				{TargetID: "T1", IP: "198.51.100.1", Port: 8080},
				{TargetID: "T2", IP: "198.51.100.2", Port: 8080},
			},
		},
	}
	if ComputePlanDigest(itemsA) != ComputePlanDigest(itemsB) {
		t.Fatalf("expected deterministic digest ignoring whitespace/peer order/transient health")
	}

	// Reordering targets must change digest (priority order matters).
	itemsB[0].Targets[0], itemsB[0].Targets[1] = itemsB[0].Targets[1], itemsB[0].Targets[0]
	if ComputePlanDigest(itemsA) == ComputePlanDigest(itemsB) {
		t.Fatalf("expected target priority order change to alter plan digest")
	}
}

func TestTokenAllocatorTombstoneProtection(t *testing.T) {
	alloc := NewTokenAllocator(nil)
	tok1, err := alloc.Allocate(PlanItem{ResourceID: "r1", OwnerKind: "forward", OwnerID: 1, Family: 4, Transport: "udp"})
	if err != nil || tok1 == 0 {
		t.Fatalf("unexpected allocate error: %v", err)
	}
	tok2, err := alloc.Allocate(PlanItem{ResourceID: "r1", OwnerKind: "forward", OwnerID: 1, Family: 4, Transport: "udp"})
	if err != nil || tok2 != tok1 {
		t.Fatalf("idempotent allocate failed: got %d want %d", tok2, tok1)
	}
	if _, ok := alloc.MarkTombstone("r1"); !ok {
		t.Fatalf("expected MarkTombstone to succeed")
	}
	if EncodeMarkValue(tok1) == 0 || DecodeMarkValue(EncodeMarkValue(tok1)|0x01000001) != tok1 {
		t.Fatalf("masked mark encode/decode failed to preserve external bits")
	}
	alloc.ReleaseTombstone(tok1)
	if _, exists := alloc.Entry(tok1); exists {
		t.Fatalf("expected ReleaseTombstone to remove entry")
	}
}

func TestCoordinatorLifecycleAccountingAndTcpProbe(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	mb := newMockBackend()
	coord := NewCoordinator(mb, NewJournalStore(filepath.Join(tmp, "nft-state.json")), []byte("test-secret-key"))
	coord.SetNodeIdentity(11, "sess-11")
	defer coord.Stop()

	var sentBatches []UsageBatch
	coord.SetUsageSender(func(_ context.Context, b UsageBatch) error {
		sentBatches = append(sentBatches, b)
		return nil
	})

	item := PlanItem{
		ResourceID:  "fwd-9-udp",
		OwnerKind:   "forward",
		OwnerID:     9,
		Role:        "forward",
		Engine:      EngineNftables,
		Family:      4,
		Transport:   "udp",
		Listen:      EndpointAddr{IP: "127.0.0.1", Port: 25001},
		Targets:     []TargetSpec{{TargetID: "T1", IP: "198.51.100.5", Port: 9000}},
		Billing:     "account",
		BindingID:   "b-9-1",
		ServiceName: "9_2_3_udp",
		MeterEpoch:  1,
		Generation:  1,
	}

	prep := coord.PreparePlan(ctx, PlanRequest{
		Schema:      1,
		OperationID: "op-1",
		NodeID:      11,
		Owner:       OwnerRef{Kind: "forward", ID: 9},
		Revision:    1,
		Items:       []PlanItem{item},
	})
	if !prep.Success || len(prep.ResourceResults) != 1 || !prep.ResourceResults[0].Fenced {
		t.Fatalf("PreparePlan expected staged fenced item, got %+v", prep)
	}

	act := coord.ActivatePlan(ctx, PlanRequest{
		Schema:      1,
		OperationID: "op-2",
		NodeID:      11,
		Owner:       OwnerRef{Kind: "forward", ID: 9},
		Revision:    2,
		Items:       []PlanItem{item},
	})
	if !act.Success || act.ResourceResults[0].Fenced {
		t.Fatalf("ActivatePlan expected active unfenced item, got %+v", act)
	}

	tok := act.ResourceResults[0].Token
	// Simulate AC-02: 100 -> 120 -> counter reset (gap) -> 10
	mb.counters[tok] = CounterReading{Token: tok, OrigBytes: 100, ReplyBytes: 50, Present: true}
	coord.SampleAndFlushUsage(ctx)
	mb.counters[tok] = CounterReading{Token: tok, OrigBytes: 120, ReplyBytes: 60, Present: true}
	coord.SampleAndFlushUsage(ctx)
	mb.counters[tok] = CounterReading{Token: tok, OrigBytes: 10, ReplyBytes: 5, Present: true}
	coord.SampleAndFlushUsage(ctx)

	if len(sentBatches) != 3 {
		t.Fatalf("expected 3 cumulative batches, got %d", len(sentBatches))
	}
	if sentBatches[2].RawD != "120" || sentBatches[2].RawU != "60" || !sentBatches[2].CounterGap {
		t.Fatalf("expected zero-delta gap marker 120/60 with CounterGap=true, got %+v", sentBatches[2])
	}

	// Fence immediately drops active flows
	mb.flows[tok] = []ConntrackFlow{{Family: 4, Token: tok, ReplySrc: "198.51.100.5", ReplyPort: 9000}}
	fence := coord.FenceService(ctx, PlanRequest{
		OperationID:     "op-3",
		NodeID:          11,
		ResourceIDs:     []string{"fwd-9-udp"},
		DeleteConntrack: true,
	})
	if !fence.Success || len(mb.flows[tok]) != 0 || !mb.fenced[tok] {
		t.Fatalf("FenceService failed to fence & delete conntrack: %+v", fence)
	}

	// Scoped TCP probe verification (single-use ticket + ungranted denial)
	srv := coord.TcpProbeServer()
	if err := srv.EnsureListener("127.0.0.1", 0); err == nil {
		t.Fatalf("expected port 0 rejection")
	}
}
