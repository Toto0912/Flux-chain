package nftforward

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type domainLookupFunc func(context.Context, string, string) ([]netip.Addr, error)

func (fn domainLookupFunc) LookupNetIP(ctx context.Context, network, k string) ([]netip.Addr, error) {
	return fn(ctx, network, k)
}

func fakeDomains(byName map[string]string, queries *atomic.Int32) domainLookupFunc {
	return func(ctx context.Context, network, host string) ([]netip.Addr, error) {
		if queries != nil {
			queries.Add(1)
		}
		if !strings.HasSuffix(host, ".") || strings.HasSuffix(host, "..") || host != strings.ToLower(host) {
			return nil, errors.New("not absolute")
		}
		var result []netip.Addr
		for _, ip := range strings.Fields(byName[host]) {
			result = append(result, netip.MustParseAddr(ip))
		}
		return result, nil
	}
}

func testDomainNode(t *testing.T, b Backend, res dnsLookup) *Coordinator {
	t.Helper()
	c := NewCoordinator(b, NewJournalStore(filepath.Join(t.TempDir(), "state.json")), nil)
	c.ResetSession(9, "session")
	c.dns.resolver = res
	return c
}
func domainRequest(id int64, port int, names ...string) DomainCheck {
	a := fmt.Sprintf("attempt-%d", id)
	req := DomainCheck{Schema: 2, NodeID: 9, SessionID: "session", AttemptID: a, Owner: OwnerRef{"forward", id}, Revision: 1, PolicyEpoch: 1, BudgetMs: 4000,
		Guard: LoopGuard{GuardAck: GuardAck{GuardScope{"forward", id, a}, 1}, Complete: true, Endpoints: []GuardEndpoint{{9, 4, "192.0.2.22", port, "tcp"}}}}
	for _, proto := range []string{"tcp", "udp"} {
		it := PlanItem{ResourceID: fmt.Sprintf("fw-%d-%s", id, proto), Role: "forward", OwnerKind: "forward", OwnerID: id, Generation: 1, Family: 4, Engine: EngineNftables,
			Listen: EndpointAddr{"0.0.0.0", port}, Transport: proto, Strategy: "fifo", LeaseSeconds: 30, ServiceName: a + "-" + proto}
		for i, name := range names {
			target := TargetSpec{Host: name, Port: 8443, Priority: i + 1, TargetID: fmt.Sprintf("T%d", i+1)}
			if domainName(name) == "" {
				target.IP = name
			}
			it.Targets = append(it.Targets, target)
		}
		req.Items = append(req.Items, it)
	}
	return req
}

func checkDeployment(t *testing.T, c *Coordinator, q DomainCheck) PlanRequest {
	t.Helper()
	check := c.CheckDomainTargets(context.Background(), q)
	if !check.Success {
		t.Fatalf("domain check failed: %+v", check)
	}
	return PlanRequest{Schema: 2, NodeID: q.NodeID, SessionID: q.SessionID, Owner: q.Owner, OperationID: q.AttemptID, AttemptID: q.AttemptID, ResolutionRef: check.Ref, RecoveryGeneration: q.RecoveryGeneration,
		Revision: q.Revision, PolicyEpoch: q.PolicyEpoch, Items: q.Items, LeaseVersion: 2, LeaseSeconds: 30, ClockEpoch: c.clockEpoch, NodeMonoDeadlineMs: c.monoNowMs() + 30000}
}
func activateDomain(t *testing.T, c *Coordinator, q DomainCheck) PlanRequest {
	t.Helper()
	req := checkDeployment(t, c, q)
	if r := c.ActivatePlan(context.Background(), req); !r.Success {
		t.Fatalf("activate: %+v", r)
	}
	return req
}

func assertDomainPair(t *testing.T, c *Coordinator, req DomainCheck, want string) {
	t.Helper()
	snap, e := c.backend.Inspect(context.Background(), c.state.InstanceID)
	if e != nil {
		t.Fatal(e)
	}
	for _, it := range req.Items {
		p := c.state.Items[it.ResourceID]
		if p.Item.Targets[0].IP != want {
			t.Fatalf("got %s expected %s on %s", p.Item.Targets[0].IP, want, it.Transport)
		}
		if _, why := snap.verify(p, true); why != "" {
			t.Fatalf("missing kernel confirmation %s", why)
		}
	}
}

func TestDomainPreflightBindingAndReplay(t *testing.T) {
	b := newMockBackend()
	var queries atomic.Int32
	answers := map[string]string{"game.test.": ":: 0.1.1.1 ::ffff:127.0.0.1 255.1.2.3 fe80::1 224.1.2.3 169.254.0.1 192.0.2.22 192.0.2.23"}
	c := testDomainNode(t, b, fakeDomains(answers, &queries))
	q := domainRequest(3, 8443, "game.test")
	invalid := q
	invalid.SessionID = "old"
	ctx := context.Background()
	if c.CheckDomainTargets(ctx, invalid).Success || queries.Load() != 0 {
		t.Fatal("unauthorized lookup")
	}
	req := checkDeployment(t, c, q)
	if b.applyCalls != 0 || queries.Load() != 1 || len(c.state.Items) != 0 {
		t.Fatal("preflight changed state")
	}
	bad := req
	bad.ResolutionRef = ""
	if c.ActivatePlan(ctx, bad).Success {
		t.Fatal("unchecked activation")
	}
	q.Items[0].Targets[0].IP = "192.0.2.88"
	if c.ActivatePlan(ctx, req).Success || queries.Load() != 1 {
		t.Fatal("accepted remote resolved address")
	}
	q.Items[0].Targets[0].IP = ""
	if r := c.ActivatePlan(ctx, req); !r.Success {
		t.Fatal(r)
	}
	assertDomainPair(t, c, q, "192.0.2.23")
	before := ComputePlanDigest(req.Items)
	var adopted []PlanItem
	for _, it := range req.Items {
		adopted = append(adopted, c.state.Items[it.ResourceID].Item)
	}
	if ComputePlanDigest(adopted) != before {
		t.Fatal("dynamic IP changed static digest")
	}
	answers["game.test."] = "192.0.2.25 192.0.2.23"
	c.refreshDomains(ctx, true)
	assertDomainPair(t, c, q, "192.0.2.25")
	applied := b.applyCalls
	if r := c.ActivatePlan(ctx, req); !r.Success || applied != b.applyCalls || queries.Load() != 2 {
		t.Fatalf("replay changed plan: %+v", r)
	}
	g := c.dns.guards[scopeFor(req.Items[0])]
	g.GuardSeq++
	g.Endpoints = []GuardEndpoint{{9, 4, "192.0.2.25", 8443, "udp"}}
	if _, err := c.UpdateRuntimeConfig(RuntimeConfig{Schema: 2, NodeID: 9, SessionID: "session", Guard: &g}); err != nil {
		t.Fatal(err)
	}
	for _, it := range req.Items {
		if p := c.state.Items[it.ResourceID]; p.State == "active" || !b.fenced[p.Token] {
			t.Fatal("unsafe EIP left open")
		}
	}
}

func TestDomainRoundCheckpointsAndRecovery(t *testing.T) {
	for _, fail := range []int{0, 1, 2} {
		t.Run(fmt.Sprint("fail-", fail), func(t *testing.T) {
			ctx := context.Background()
			b := newMockBackend()
			answers := map[string]string{"a.test.": "192.0.2.1", "b.test.": "192.0.2.2"}
			var n atomic.Int32
			c := testDomainNode(t, b, fakeDomains(answers, &n))
			var groups []DomainCheck
			for i := 1; i <= 3; i++ {
				req := domainRequest(int64(i), 10000+i, "a.test", "b.test")
				if i == 2 {
					req.Items[0].Strategy = "round"
					req.Items[1].Strategy = "round"
				}
				activateDomain(t, c, req)
				groups = append(groups, req)
			}
			n.Store(0)
			var saves []int
			c.dns.save = func(st LocalState) error {
				saves = append(saves, len(st.PendingDNS))
				if len(saves) == fail {
					return errors.New("injected storage outage")
				}
				return c.journal.SaveWithBackup(st)
			}
			for range 3 {
				c.refreshDomains(ctx, true)
			}
			if n.Load() != 6 || len(saves) != 0 {
				t.Fatalf("unchanged saved %v queries=%d", saves, n.Load())
			}
			answers["a.test."] = ""
			answers["b.test."] = ""
			c.refreshDomains(ctx, true)
			if len(saves) != 0 {
				t.Fatal("failure changed checkpoint")
			}
			answers["a.test."] = "192.0.2.3"
			answers["b.test."] = "192.0.2.4"
			applied := b.applyCalls
			c.refreshDomains(ctx, true)
			if len(saves) < 1 || saves[0] != 3 {
				t.Fatalf("incorrect pending groups %v", saves)
			}
			if fail == 1 {
				if len(saves) != 1 || b.applyCalls != applied {
					t.Fatal("wrote kernel before journal")
				}
				return
			}
			if len(saves) != 2 || saves[1] != 0 {
				t.Fatalf("expected two saves [3,0] got %v", saves)
			}
			for _, req := range groups {
				assertDomainPair(t, c, req, "192.0.2.3")
			}
			if fail == 2 && len(c.state.PendingDNS) != 3 {
				t.Fatal("lost pending after failed write")
			}
			answers["a.test."] = "192.0.2.1"
			c.refreshDomains(ctx, true)
			for _, req := range groups {
				assertDomainPair(t, c, req, "192.0.2.1")
			}
			st, e := c.journal.Load()
			if e != nil || len(st.PendingDNS) > 0 {
				t.Fatalf("pending not resolved: %v", e)
			}
		})
	}
}

func TestDomainCandidateDoesNotPolluteFIFO(t *testing.T) {
	ctx := context.Background()
	answers := map[string]string{"a.test.": "192.0.2.1", "b.test.": "192.0.2.2"}
	b := newMockBackend()
	c := testDomainNode(t, b, fakeDomains(answers, nil))
	q := domainRequest(1, 13000, "a.test", "b.test")
	for i := range q.Items {
		q.Items[i].TargetHealth = &healthSettings{TCP: true, UDPMode: "off", TimeoutSeconds: 2, IntervalSeconds: 5, SwitchThresholdMs: 25}
	}
	unavailable := "192.0.2.3:8443"
	c.dns.dial = func(_ context.Context, network, dst string) (net.Conn, error) {
		if _, e := netip.ParseAddrPort(dst); e != nil || network != "tcp" {
			t.Error("non-numeric or unexpected dial")
		}
		if dst == unavailable {
			return nil, errors.New("test probe failure")
		}
		a, b := net.Pipe()
		b.Close()
		return a, nil
	}
	activateDomain(t, c, q)
	answers["a.test."] = "192.0.2.3 192.0.2.5"
	calls := b.applyCalls
	c.refreshDomains(ctx, true)
	assertDomainPair(t, c, q, "192.0.2.1")
	if calls != b.applyCalls {
		t.Fatal("temporary switch to backup")
	}
	unavailable = ""
	ob := c.dns.live[groupName(q.Items[0])]
	if !ob.targets["T1"].Pending {
		t.Fatal("missing pending B")
	}
	ob.nextHealth = c.monoNow().Add(-time.Second)
	c.refreshDomains(ctx, false)
	assertDomainPair(t, c, q, "192.0.2.3")
	if ob := c.dns.live[groupName(q.Items[0])].targets["T1"]; ob.Pending || ob.Reason != "" {
		t.Fatal("stale failure", ob)
	}
	if calls+1 != b.applyCalls {
		t.Fatalf("expected a single pool transition got %d", b.applyCalls-calls)
	}
}

func TestDomainHealthCannotBypassCheckpointRetry(t *testing.T) {
	ctx := context.Background()
	q := domainRequest(5, 14220, "a.test", "b.test")
	for i := range q.Items {
		q.Items[i].TargetHealth = &healthSettings{TCP: true, UDPMode: "off", TimeoutSeconds: 1, IntervalSeconds: 5, SwitchThresholdMs: 25}
	}
	c := testDomainNode(t, newMockBackend(), fakeDomains(map[string]string{"a.test.": "192.0.2.1", "b.test.": "192.0.2.2"}, nil))
	var failed atomic.Bool
	c.dns.dial = func(_ context.Context, network, dst string) (net.Conn, error) {
		if failed.Load() && strings.HasPrefix(dst, "192.0.2.1:") {
			return nil, errors.New("unavailable")
		}
		a, b := net.Pipe()
		b.Close()
		return a, nil
	}
	activateDomain(t, c, q)
	failed.Store(true)
	saves := 0
	c.dns.save = func(LocalState) error { saves++; return errors.New("checkpoint failed") }
	key := groupName(q.Items[0])
	now := c.dns.live[key].nextHealth
	c.nowMonoFunc = func() time.Time { return now }
	for range 5 {
		c.refreshDomains(ctx, false)
		now = now.Add(time.Second)
	}
	if saves != 1 || !c.dns.retry[key].due(now) {
		t.Fatalf("wrong retry schedule after %d saves", saves)
	}
	c.dns.save = nil
	c.refreshDomains(ctx, false)
	active := activeTargets(c.state.Items[q.Items[0].ResourceID].Item)
	if len(active) != 1 || active[0].IP != "192.0.2.2" || len(c.dns.retry) != 0 {
		t.Fatalf("backup not published after recovery: %v", active)
	}
}

func TestDomainLookupDoesNotBlockFenceOrRenew(t *testing.T) {
	ctx := context.Background()
	b := newMockBackend()
	c := testDomainNode(t, b, fakeDomains(map[string]string{"a.test.": "192.0.2.1"}, nil))
	q := domainRequest(5, 14000, "a.test")
	req := activateDomain(t, c, q)
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	c.dns.resolver = domainLookupFunc(func(_ context.Context, _, _ string) ([]netip.Addr, error) {
		close(entered)
		<-release
		return []netip.Addr{netip.MustParseAddr("192.0.2.2")}, nil
	})
	go func() { defer close(done); c.refreshDomains(ctx, true) }()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("no lookup")
	}
	if !c.mu.TryLock() {
		close(release)
		t.Fatal("lookup holding coordinator lock")
	}
	c.mu.Unlock()
	req.OperationID = "stop"
	req.CommandID = "stop"
	req.ResourceIDs = []string{q.Items[0].ResourceID, q.Items[1].ResourceID}
	req.Items = nil
	req.PolicyEpoch = 2
	r := c.FenceService(ctx, req)
	close(release)
	<-done
	if !r.Success {
		t.Fatal(r)
	}
	for _, it := range q.Items {
		p := c.state.Items[it.ResourceID]
		if p.State == "active" || p.Item.Targets[0].IP != "192.0.2.1" || !b.fenced[p.Token] {
			t.Fatal("stale lookup revived service")
		}
	}
}

func TestDomainRestartBetweenGroups(t *testing.T) {
	for stop := 0; stop < 3; stop++ {
		t.Run(fmt.Sprintf("committed-%d", stop), func(t *testing.T) {
			b := newMockBackend()
			ctx := context.Background()
			answers := map[string]string{"x.test.": "192.0.2.1", "y.test.": "192.0.2.2"}
			c := testDomainNode(t, b, fakeDomains(answers, nil))
			var requests []DomainCheck
			for i := 1; i <= 3; i++ {
				req := domainRequest(int64(i), 11000+i, "x.test", "y.test")
				for j := range req.Items {
					req.Items[j].Strategy = "round"
				}
				activateDomain(t, c, req)
				requests = append(requests, req)
			}
			answers["x.test."] = "192.0.2.3"
			var groups int
			crash := errors.New("simulated termination")
			c.dns.save = func(st LocalState) error {
				if e := c.journal.SaveWithBackup(st); e != nil {
					t.Fatal(e)
				}
				if stop == 0 {
					panic(crash)
				}
				return nil
			}
			c.dns.afterGroup = func(_ string) {
				groups++
				if groups == stop {
					panic(crash)
				}
			}
			// Capture the process image after the first checkpoint; no further
			// cleanup or finalization of this coordinator is permitted.
			if stop == 0 {
				c.dns.save = func(st LocalState) error {
					if e := c.journal.SaveWithBackup(st); e != nil {
						t.Fatal(e)
					}
					return crash
				}
				c.refreshDomains(ctx, true)
			} else {
				func() {
					defer func() {
						if p := recover(); p != crash {
							t.Fatalf("missed stop %v", p)
						}
					}()
					c.refreshDomains(ctx, true)
				}()
			}
			restored := NewCoordinator(b, c.journal, nil)
			if len(restored.state.PendingDNS) != 3 {
				t.Fatalf("missing intents: %+v", restored.journalErr)
			}
			restored.Start(ctx)
			defer restored.Stop()
			restored.mu.Lock()
			defer restored.mu.Unlock()
			if restored.journalCorrupt || len(restored.state.PendingDNS) > 0 {
				t.Fatal("pending journal not recovered")
			}
			for i, req := range requests {
				want := "192.0.2.1"
				if i < stop {
					want = "192.0.2.3"
				}
				for _, it := range req.Items {
					p := restored.state.Items[it.ResourceID]
					if !slices.Contains(restored.state.FencedTokens, p.Token) {
						t.Fatal("missing restart fence for", it.ResourceID)
					}
					if p.Item.Targets[0].IP != want || p.State == "active" || !b.fenced[p.Token] || b.leased[p.Token] > 0 {
						t.Fatalf("bad V2 restart at %d: expected fenced %s got %+v", i, want, p)
					}
				}
			}
		})
	}
}

func TestDomainRecoveryCacheOnlyForSameOwner(t *testing.T) {
	ctx := context.Background()
	b := newMockBackend()
	answers := map[string]string{"a.test.": "192.0.2.1"}
	c := testDomainNode(t, b, fakeDomains(answers, nil))
	q := domainRequest(1, 16000, "a.test")
	activateDomain(t, c, q)
	answers["a.test."] = ""
	if c.CheckDomainTargets(ctx, q).Success {
		t.Fatal("edit borrowed stale address")
	}
	q.RecoveryGeneration = 1
	if r := c.CheckDomainTargets(ctx, q); !r.Success {
		t.Fatal(r)
	}
	c.ResetSession(9, "replacement")
	if c.CheckDomainTargets(ctx, q).Success {
		t.Fatal("cache bypassed session")
	}
	wrong := domainRequest(2, 16000, "a.test")
	wrong.RecoveryGeneration = 1
	wrong.SessionID = "replacement"
	if c.CheckDomainTargets(ctx, wrong).Success {
		t.Fatal("cache shared between owners")
	}
}

type delayedReadback struct {
	*mockBackend
	loseRead bool
	reject   bool
	loseAck  bool
	retryGC  int
}

func (b *delayedReadback) Inspect(ctx context.Context, id string) (InspectSnapshot, error) {
	if b.loseRead {
		b.loseRead = false
		return InspectSnapshot{}, errors.New("readback timed out")
	}
	return b.mockBackend.Inspect(ctx, id)
}
func (b *delayedReadback) changeDomain(_ context.Context, _ string, pair [2]PersistedItem, check func() error) error {
	if e := check(); e != nil {
		return e
	}
	if b.reject {
		return errors.New("pool preparation failed")
	}
	for _, p := range pair {
		for i := range b.applied {
			if b.applied[i].Token == p.Token {
				b.applied[i].Item = p.Item
			}
		}
	}
	if b.loseAck {
		b.loseRead = true
		return errors.New("ack lost")
	}
	return nil
}
func (b *delayedReadback) collectDomains(_ context.Context, _ string, _ map[uint16]bool) error {
	if b.retryGC > 0 {
		b.retryGC--
		return errors.New("old pool busy")
	}
	return nil
}

func TestDomainPartialFenceKeepsLiveTargetAndCleanupHistory(t *testing.T) {
	ctx := context.Background()
	b := &delayedReadback{mockBackend: newMockBackend()}
	answers := map[string]string{"a.test.": "192.0.2.1"}
	c := testDomainNode(t, b, fakeDomains(answers, nil))
	req := domainRequest(1, 15001, "a.test")
	activateDomain(t, c, req)
	b.loseAck = true
	answers["a.test."] = "192.0.2.3"
	c.refreshDomains(ctx, true)
	if len(c.state.PendingDNS) != 1 {
		t.Fatal("missing uncertain change")
	}
	tcpID, udpID := req.Items[0].ResourceID, req.Items[1].ResourceID
	tcp := c.state.Items[tcpID]
	both := c.state.withPendingDestinations(tcp).cleanupItem().Targets
	if len(both) != 2 || both[1].IP != "192.0.2.3" {
		t.Fatal("missing candidate for conntrack cleanup", both)
	}
	tcp.Token++
	if len(c.state.withPendingDestinations(tcp).cleanupItem().Targets) != 1 {
		t.Fatal("cleanup widened to a different token")
	}
	c.failProtocol(4)
	c.reconcileDNSLocked(ctx)
	tcp, udp := c.state.Items[tcpID], c.state.Items[udpID]
	if len(c.state.PendingDNS) != 0 || !tcp.Item.Paused || !tcp.ProtocolFenced || udp.Item.Paused ||
		udp.Item.Targets[0].IP != "192.0.2.3" || len(tcp.cleanupItem().Targets) != 2 {
		t.Fatal("stale mapping, lost fence or lost cleanup history")
	}
	if _, err := c.applyStateLocked(ctx, c.state, c.wallNowMs(), "", nil); err != nil {
		t.Fatal(err)
	}
	snap, err := b.Inspect(ctx, c.state.InstanceID)
	if err != nil || snap.DNATSingle[udp.Token].IP != "192.0.2.3" || !snap.FencedTokens[tcp.Token] {
		t.Fatal("rebuild changed UDP or reopened TCP", err)
	}
}

func TestDomainUncertainReadbackDuringUnrelatedApply(t *testing.T) {
	ctx := context.Background()
	b := &delayedReadback{mockBackend: newMockBackend()}
	answers := map[string]string{"a.test.": "192.0.2.1", "b.test.": "192.0.2.2"}
	c := testDomainNode(t, b, fakeDomains(answers, nil))
	first := domainRequest(1, 15001, "a.test")
	activateDomain(t, c, first)
	answers["a.test."] = "192.0.2.3"
	b.reject = true
	c.refreshDomains(ctx, true)
	assertDomainPair(t, c, first, "192.0.2.1")
	b.reject = false
	b.loseAck = true
	c.refreshDomains(ctx, true)
	if len(c.state.PendingDNS) != 1 {
		t.Fatal("lost unknown group")
	}
	other := domainRequest(2, 15002, "b.test")
	activateDomain(t, c, other)
	assertDomainPair(t, c, first, "192.0.2.3")
	assertDomainPair(t, c, other, "192.0.2.2")
	b.retryGC = 1
	b.loseAck = false
	answers["a.test."] = "192.0.2.1"
	c.refreshDomains(ctx, true)
	if len(c.state.PendingDNS) != 0 {
		t.Fatal("pending remained after readback")
	}
	assertDomainPair(t, c, first, "192.0.2.1")
	assertDomainPair(t, c, other, "192.0.2.2")
}

func TestDomainRoundMaintainsLatestLeasesAndFences(t *testing.T) {
	ctx := context.Background()
	b := newMockBackend()
	answers := map[string]string{"game.test.": "192.0.2.1"}
	c := testDomainNode(t, b, fakeDomains(answers, nil))
	var plans []PlanRequest
	for i := 1; i <= 3; i++ {
		q := domainRequest(int64(i), 18000+i, "game.test")
		plans = append(plans, activateDomain(t, c, q))
	}
	first := plans[0].Items[0].ResourceID
	var expires int64
	c.dns.afterGroup = func(key string) {
		if !strings.HasPrefix(key, "forward:1:") {
			return
		}
		c.mu.Lock()
		p := c.state.Items[first]
		p.LeaseUntil += 4800
		expires = p.LeaseUntil
		c.state.Items[first] = p
		c.monoDeadlines[first] = c.monoDeadlines[first].Add(4800 * time.Millisecond)
		c.mu.Unlock()
		req := plans[1]
		req.PolicyEpoch++
		req.OperationID = "fence"
		req.CommandID = "fence"
		req.ResourceIDs = []string{req.Items[0].ResourceID, req.Items[1].ResourceID}
		req.Items = nil
		if r := c.FenceService(ctx, req); !r.Success {
			t.Fatal(r)
		}
	}
	answers["game.test."] = "192.0.2.2"
	c.refreshDomains(ctx, true)
	saved, err := c.journal.Load()
	if err != nil || expires == 0 || saved.Items[first].LeaseUntil != expires {
		t.Fatal("lost concurrent renewal")
	}
	second := saved.Items[plans[1].Items[0].ResourceID]
	if second.State == "active" || second.Item.Targets[0].IP != "192.0.2.1" || !b.fenced[second.Token] {
		t.Fatal("fenced group changed")
	}
	if saved.Items[plans[2].Items[0].ResourceID].Item.Targets[0].IP != "192.0.2.2" {
		t.Fatal("independent group stuck")
	}
}

func TestDomainScopedGuardsDuringCheck(t *testing.T) {
	for _, other := range []bool{true, false} {
		q := domainRequest(15, 12011, "demo.test")
		c := testDomainNode(t, newMockBackend(), nil)
		c.dns.resolver = domainLookupFunc(func(_ context.Context, _, _ string) ([]netip.Addr, error) {
			g := q.Guard
			g.DeploymentRef = "1"
			g.GuardSeq++
			if other {
				g.OwnerID++
			}
			if _, e := c.UpdateRuntimeConfig(RuntimeConfig{Schema: 2, NodeID: 9, SessionID: "session", Guard: &g}); e != nil {
				t.Error(e)
			}
			return []netip.Addr{netip.MustParseAddr("192.0.2.4")}, nil
		})
		if r := c.CheckDomainTargets(context.Background(), q); r.Success != other || !other && r.Reason != "STALE_CHECK" {
			t.Fatalf("other=%v %+v", other, r)
		}
	}
}

func TestDomainHistoryAfterPublication(t *testing.T) {
	b := newMockBackend()
	ctx := context.Background()
	answers := map[string]string{"a.test.": "192.0.2.1"}
	c := testDomainNode(t, b, fakeDomains(answers, nil))
	q := domainRequest(28, 12600, "a.test")
	activateDomain(t, c, q)
	for _, it := range q.Items {
		p := c.state.Items[it.ResourceID]
		for i := 2; i < 66; i++ {
			dst := EndpointAddr{fmt.Sprintf("192.0.2.%d", i), 8443}
			p.DNS.remember(dnsHistory{dst, "T1", uint64(i)})
			p.PriorDestinations = append(p.PriorDestinations, dst)
		}
		c.state.Items[it.ResourceID] = p
		if it.Transport == "tcp" {
			b.flows[p.Token] = []ConntrackFlow{{4, 6, p.Token, "192.0.2.22", 12600, "192.0.2.4", 8443}, {4, 6, p.Token, "192.0.2.22", 12600, "192.0.2.1", 8443}}
		} else {
			b.flows[p.Token] = []ConntrackFlow{{Token: p.Token}} // truncated
		}
	}
	answers["a.test."] = "192.0.2.99"
	c.refreshDomains(ctx, true)
	assertDomainPair(t, c, q, "192.0.2.99")
	st, e := c.journal.Load()
	if e != nil {
		t.Fatal(e)
	}
	for _, it := range q.Items {
		p := st.Items[it.ResourceID]
		count := 65
		if it.Transport == "tcp" {
			count = 2
		}
		if len(p.DNS.History) != count || len(p.PriorDestinations) != count {
			t.Fatalf("%s: history lost or stale %v", it.Transport, p.DNS.History)
		}
		if count == 2 && (p.PriorDestinations[0].IP != "192.0.2.4" || p.PriorDestinations[1].IP != "192.0.2.1") {
			t.Fatal("live flows lost")
		}
	}
}

func TestDomainFailureAndRecoveryPolicy(t *testing.T) {
	ctx := context.Background()
	q := domainRequest(17, 15871, "game.test")
	b := newMockBackend()
	table := map[string]string{"game.test.": "127.0.0.1 169.254.3.6 192.0.2.3 192.0.2.4"}
	c := testDomainNode(t, b, fakeDomains(table, nil))
	activateDomain(t, c, q)
	assertDomainPair(t, c, q, "192.0.2.3")
	previous := b.applyCalls
	for _, record := range []string{"", "2001:db8::55", "127.0.1.2", "169.254.5.3", "0.0.0.9", "224.0.0.1", "255.0.1.2", "::1"} {
		table["game.test."] = record
		if r := c.CheckDomainTargets(ctx, q); r.Success || r.FailureCode != "DNS_RESOLVE_FAILED" || r.TargetID != "T1" {
			t.Fatal("initial failure not classified", r)
		}
		for range 2 {
			c.refreshDomains(ctx, true)
			assertDomainPair(t, c, q, "192.0.2.3")
			if ob := c.dns.live[groupName(q.Items[0])].targets["T1"]; ob.Reason == "" {
				t.Fatal("missing warning", record)
			}
		}
	}
	if previous != b.applyCalls {
		t.Fatal("unnecessary publication after failed lookup")
	}
	table["game.test."] = "192.0.2.4 192.0.2.3"
	c.refreshDomains(ctx, true)
	assertDomainPair(t, c, q, "192.0.2.4")
	if ob := c.dns.live[groupName(q.Items[0])].targets["T1"]; ob.Reason != "" || ob.Pending {
		t.Fatal("failure retained", ob)
	}
}

func TestDomainEchoOnlyTrustedCache(t *testing.T) {
	q := domainRequest(9, 14841, "192.0.2.40", "192.0.2.41")
	b := newMockBackend()
	c := testDomainNode(t, b, nil)
	for i := range q.Items {
		q.Items[i].TargetHealth = &healthSettings{UDPMode: "echo", UDPTargets: []string{"echo.test:9001", "echo.test:9002"}, TimeoutSeconds: 1, IntervalSeconds: 5}
		it := q.Items[i]
		c.state.Items[it.ResourceID] = PersistedItem{Item: it, State: "paused", DNS: &DNSData{Addresses: map[string]DNSAddress{"T1": {EchoIP: "192.0.2.70"}, "T2": {EchoIP: "127.0.0.1"}}}}
	}
	q.RecoveryGeneration = 1
	g := domainGroup{pair: [2]PersistedItem{{Item: q.Items[0]}, {Item: q.Items[1]}}}
	for i := range g.pair {
		g.pair[i].DNS = &DNSData{Addresses: map[string]DNSAddress{}}
	}
	g.filter = newFilter(g.pair, q.Guard, nil)
	c.restoreCacheLocked(q, &g)
	for _, pi := range g.pair {
		if a := pi.DNS.Addresses["T1"]; a.EchoIP != "192.0.2.70" || a.Cached || pi.DNS.Addresses["T2"].EchoIP != "" || pi.Item.Targets[0].IP != "192.0.2.40" {
			t.Fatal("invalid echo cache or business fallback")
		}
	}
}

// Use actual probe reads/writes on an isolated in-memory peer. A UDP
// failure on B must not fork TCP and UDP onto two versions of T1.
func TestDomainPairedHealthAndEmptyPool(t *testing.T) {
	q := domainRequest(5, 14220, "game.test", "backup.test")
	for i := range q.Items {
		q.Items[i].Strategy = "round"
		q.Items[i].TargetHealth = &healthSettings{TCP: true, UDPMode: "echo", TimeoutSeconds: 1, IntervalSeconds: 5, SwitchThresholdMs: 1000}
	}
	answers := map[string]string{"game.test.": "192.0.2.1", "backup.test.": "192.0.2.2"}
	b := newMockBackend()
	c := testDomainNode(t, b, fakeDomains(answers, nil))
	blocked := map[string]bool{}
	c.dns.dial = func(ctx context.Context, network, dst string) (net.Conn, error) {
		if blocked[network+dst] {
			return nil, errors.New("test unavailable")
		}
		a, r := net.Pipe()
		if network == "udp" {
			go func() {
				defer r.Close()
				var data [64]byte
				n, e := r.Read(data[:])
				if e == nil {
					_, _ = r.Write(data[:n])
				}
			}()
		} else {
			r.Close()
		}
		return a, nil
	}
	ctx := context.Background()
	activateDomain(t, c, q)
	answers["game.test."] = "192.0.2.3"
	blocked["udp192.0.2.3:8443"] = true
	blocked["udp192.0.2.1:8443"] = true
	refresh := func(ip string, tcp, udp int) {
		t.Helper()
		c.refreshDomains(ctx, true)
		for i, it := range q.Items {
			p := c.state.Items[it.ResourceID].Item
			if p.Targets[0].IP != ip || len(activeTargets(p)) != []int{tcp, udp}[i] {
				t.Fatalf("%s expected %s tcp=%d udp=%d got %+v", it.Transport, ip, tcp, udp, p.Targets)
			}
		}
	}
	refresh("192.0.2.1", 2, 1)
	blocked["tcp192.0.2.1:8443"] = true
	refresh("192.0.2.3", 2, 1)
	checkStatus := func(tcpReason, udpReason string) {
		t.Helper()
		s, err := c.DomainStatus(DomainQuery{Schema: 2, SessionID: q.SessionID, NodeID: q.NodeID, Owner: q.Owner, Revision: 1, PolicyEpoch: 1})
		if err != nil || len(s.Targets) != 4 {
			t.Fatalf("read status: %+v %v", s, err)
		}
		for i, reason := range []string{tcpReason, udpReason} {
			row := s.Targets[i]
			if row.ID != "T1" || row.Transport != q.Items[i].Transport || row.Reason != reason || row.Candidate || row.Member != (reason == "") {
				t.Fatalf("expected %s reason %q for T1, got %+v", q.Items[i].Transport, reason, row)
			}
		}
	}
	checkStatus("", "HEALTH_FAILED")
	for _, network := range []string{"tcp", "udp"} {
		for _, end := range []string{"2", "3"} {
			blocked[network+"192.0.2."+end+":8443"] = true
		}
	}
	refresh("192.0.2.3", 0, 0)
	checkStatus("HEALTH_FAILED", "HEALTH_FAILED")
	clear(blocked)
	blocked["tcp192.0.2.3:8443"] = true
	refresh("192.0.2.3", 1, 2)
	checkStatus("HEALTH_FAILED", "")
	clear(blocked)
	refresh("192.0.2.3", 2, 2)
	checkStatus("", "")
}

func TestDomainLatencyCandidateUsesNewSample(t *testing.T) {
	q := domainRequest(3, 17500, "game.test", "alt.test")
	for i := range q.Items {
		q.Items[i].Strategy = "latency"
		q.Items[i].TargetHealth = &healthSettings{TCP: true, UDPMode: "off", TimeoutSeconds: 2, IntervalSeconds: 5, SwitchThresholdMs: 5}
	}
	answers := map[string]string{"game.test.": "192.0.2.1", "alt.test.": "192.0.2.2"}
	c := testDomainNode(t, newMockBackend(), fakeDomains(answers, nil))
	c.dns.dial = func(ctx context.Context, network, dst string) (net.Conn, error) {
		delay := map[string]int{"192.0.2.1:8443": 2, "192.0.2.2:8443": 45, "192.0.2.3:8443": 130}[dst]
		if delay == 0 {
			t.Errorf("unexpected probe %s", dst)
		}
		time.Sleep(time.Duration(delay) * time.Millisecond)
		a, b := net.Pipe()
		b.Close()
		return a, nil
	}
	activateDomain(t, c, q)
	check := func(id string) {
		t.Helper()
		active := activeTargets(c.state.Items[q.Items[0].ResourceID].Item)
		if len(active) != 1 || active[0].TargetID != id {
			t.Fatal("stale latency", active)
		}
	}
	check("T1")
	answers["game.test."] = "192.0.2.3"
	c.refreshDomains(context.Background(), true)
	check("T2")
}

func TestDomainForwardSharedEchoAfterAddressConvergence(t *testing.T) {
	// The public ingress guard filters .22 only on the first business port.
	answers := map[string]string{"game.test.": "192.0.2.22 192.0.2.23"}
	c := testDomainNode(t, newMockBackend(), fakeDomains(answers, nil))
	q := domainRequest(41, 8443, "game.test", "game.test")
	for i := range q.Items {
		q.Items[i].DomainEchoPort = 19302
		q.Items[i].Targets[1].Port = 9443
	}
	activateDomain(t, c, q)
	scope := ProbeTarget{Owner: q.Owner, Revision: 1, PolicyEpoch: 1, Family: 4, IDs: []string{"T1", "T2"}, Echo: true}
	if _, _, _, err := c.bindProbeTarget(scope, "game.test", 19302); err == nil {
		t.Fatal("shared diagnosis accepted different destination addresses")
	}
	answers["game.test."] = "192.0.2.23"
	c.refreshDomains(context.Background(), true)
	ip, first, current, err := c.bindProbeTarget(scope, "game.test", 19302)
	second := c.state.Items[q.Items[1].ResourceID].DNS.Addresses["T2"].Version
	if err != nil || first != 1 || second != 2 || ip != "192.0.2.23" || !current() {
		t.Fatalf("shared diagnosis after convergence: %s, versions %d/%d, %v", ip, first, second, err)
	}
	answers["game.test."] = "192.0.2.22 192.0.2.23"
	c.refreshDomains(context.Background(), true)
	if current() {
		t.Fatal("shared diagnosis remained valid after the second slot changed")
	}
}

func TestDomainScopedSnapshotsAndHistory(t *testing.T) {
	ctx := context.Background()
	var requests atomic.Int32
	answers := map[string]string{"a.test.": "192.0.2.7", "b.test.": "192.0.2.8"}
	b := newMockBackend()
	c := testDomainNode(t, b, fakeDomains(answers, &requests))
	q := domainRequest(41, 17010, "a.test", "a.test", "b.test")
	q.Owner.Kind, q.Guard.OwnerKind = "chain", "chain"
	for i := range q.Items {
		it := &q.Items[i]
		it.OwnerKind = "chain"
		it.Role = "exit"
		it.ServiceName = "fcx_41_abc"
		it.DomainBase = it.ServiceName
		if it.Transport == "udp" {
			it.ServiceName += "_udp"
		}
		it.DomainEchoPort = 19302
		it.AllowedPeers = []string{"192.0.2.6"}
		it.Targets[1].Port = 9443
	}
	r := checkDeployment(t, c, q)
	if result := c.PreparePlan(ctx, r); !result.Success {
		t.Fatal(result.Message)
	}
	r.ExpectedRevision = 1
	if result := c.ActivatePlan(ctx, r); !result.Success {
		t.Fatal(result.Message)
	}
	source := q.Items[0].ServiceName
	scope := ProbeTarget{Owner: q.Owner, Revision: 1, PolicyEpoch: 1, Service: source, Family: 4, IDs: []string{"T1", "T2"}, Echo: true, Version: 1}
	addr, v, e := c.SnapshotTarget(scope, "A.TEST.", 19302)
	if addr != "192.0.2.7" || v != 1 || e != nil {
		t.Fatal(addr, v, e)
	}
	lookup := func(s ProbeTarget, host string, port int, want string) {
		t.Helper()
		ip, _, e := c.SnapshotTarget(s, host, port)
		if ip != want || (e == nil) != (want != "") {
			t.Fatalf("target %q err=%v wanted %q", ip, e, want)
		}
	}
	lookup(scope, "b.test", 19302, "")
	lookup(scope, "a.test", 8443, "")
	second := scope
	second.IDs = []string{"T3"}
	lookup(second, "b.test", 19302, "192.0.2.8")
	for _, change := range []func(*ProbeTarget){
		func(s *ProbeTarget) { s.Owner.ID++ }, func(s *ProbeTarget) { s.Revision++ },
		func(s *ProbeTarget) { s.PolicyEpoch++ }, func(s *ProbeTarget) { s.Service += "1" },
		func(s *ProbeTarget) { s.Family = 6 }, func(s *ProbeTarget) { s.Version++ },
		func(s *ProbeTarget) { s.IDs = []string{"T1", "T3"} }, func(s *ProbeTarget) { s.IDs = []string{"T1", "T1"} },
	} {
		invalid := scope
		change(&invalid)
		lookup(invalid, "a.test", 19302, "")
	}
	query := DomainQuery{Schema: 2, Owner: q.Owner, Revision: 1, PolicyEpoch: 1, SessionID: q.SessionID, NodeID: q.NodeID}
	status, err := c.DomainStatus(query)
	if err != nil || len(status.Targets) != 6 || requests.Load() != 2 {
		t.Fatalf("unexpected status %v %v or lookup count %d", err, status.Targets, requests.Load())
	}
	query.SessionID = "stale"
	if _, e := c.DomainStatus(query); e == nil {
		t.Fatal("cross session status allowed")
	}
	p := c.state.Items[q.Items[0].ResourceID]
	b.flows[p.Token] = []ConntrackFlow{{Token: p.Token, Family: 4, ReplySrc: "192.0.2.7", ReplyPort: 8443}}
	if targets, readErr := c.BusinessTargets(ctx); readErr != nil || targets[source] != "a.test:8443" || c.FIFOTargets()[source] != "a.test:8443" {
		t.Fatal("observation lost configured identity")
	}
	answers["a.test."] = "192.0.2.9"
	c.refreshDomains(ctx, true)
	lookup(scope, "a.test", 19302, "")
	scope.Version = 2
	lookup(scope, "a.test", 19302, "192.0.2.9")
	// Both business ports use one echo address. Their counters need not
	// advance together when only one port had a failed publication.
	udp := c.state.Items[q.Items[1].ResourceID]
	secondAddress := udp.DNS.Addresses["T2"]
	secondAddress.Version++
	udp.DNS.Addresses["T2"] = secondAddress
	unequal := scope
	unequal.Versions = []uint64{2, 3}
	lookup(unequal, "a.test", 19302, "192.0.2.9")
	lookup(scope, "a.test", 19302, "")
	relay := scope
	relay.Version = 0
	_, valid, err := c.BindEchoTarget(relay, "a.test", 19302)
	if err != nil || !valid() {
		t.Fatal("matching echo endpoint rejected", err)
	}
	secondAddress.Version--
	udp.DNS.Addresses["T2"] = secondAddress
	if valid() {
		t.Fatal("changed second slot retained its grant")
	}
	lookup(unequal, "a.test", 19302, "")
	if v := c.DomainVersions(); v["41:1:T1"] != "2" || v["41:1:T3"] != "1" {
		t.Fatal("version changed for unrelated slot", v)
	}
	b.flows[p.Token] = append(b.flows[p.Token], ConntrackFlow{Token: p.Token, Family: 4, ReplySrc: "192.0.2.9", ReplyPort: 8443})
	if targets, readErr := c.BusinessTargets(ctx); readErr != nil || targets[source] != "a.test:8443" {
		t.Fatal("old and new IP for same target are ambiguous")
	}
	answers["b.test."] = "192.0.2.9"
	c.refreshDomains(ctx, true)
	targets, readErr := c.BusinessTargets(ctx)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if _, ok := targets[source]; ok {
		t.Fatal("guessed a target for overlapping endpoints")
	}
	if c.FIFOTargets()[source] != "a.test:8443" {
		t.Fatal("conntrack ambiguity changed FIFO")
	}
	r.OperationID, r.CommandID, r.PolicyEpoch = "pause", "pause", 2
	r.ResourceIDs = []string{q.Items[0].ResourceID, q.Items[1].ResourceID}
	r.Items = nil
	if receipt := c.FenceService(ctx, r); !receipt.Success {
		t.Fatal(receipt.Message)
	}
	scope.PolicyEpoch = 2
	lookup(scope, "a.test", 19302, "")
	if len(c.DomainVersions()) > 0 {
		t.Fatal("publishing a fenced address")
	}
}

func TestDomainExitActivationPreservesConfirmedCacheUntilRetire(t *testing.T) {
	ctx := context.Background()
	answers := map[string]string{"a.test.": "192.0.2.8"}
	c := testDomainNode(t, newMockBackend(), fakeDomains(answers, nil))
	q := domainRequest(42, 18080, "a.test")
	q.Owner.Kind, q.Guard.OwnerKind = "chain", "chain"
	q.RecoveryGeneration = 1
	q.Revision = 2
	q.PolicyEpoch = 2
	for i := range q.Items {
		it := &q.Items[i]
		it.Role, it.OwnerKind, it.Generation = "exit", "chain", 2
		it.ServiceName, it.DomainBase = "fcx_42_abc", "fcx_42_abc"
		if it.Transport == "udp" {
			it.ServiceName += "_udp"
		}
		it.AllowedPeers = []string{"192.0.2.6"}
	}
	confirmed := q.Items[0]
	confirmed.Targets = append([]TargetSpec(nil), confirmed.Targets...)
	confirmed.Generation = 1
	confirmed.Targets[0].IP = "192.0.2.7"
	retire := PlanRequest{Owner: q.Owner, NodeID: q.NodeID, RecoveryGeneration: 1, DeleteConntrack: true}
	c.state.keepRecoveryDNS(retire, PersistedItem{Item: confirmed, State: "draining", LeaseVersion: 2, DNS: &DNSData{Addresses: map[string]DNSAddress{"T1": {Version: 3}}}})
	command := checkDeployment(t, c, q)
	unbound := command
	unbound.CommandID, unbound.RecoveryGeneration = "unbound", 0
	if r := c.PreparePlan(ctx, unbound); r.Success || r.FailureCode != "DNS_CHECK_REQUIRED" || len(c.state.Items) != 0 {
		t.Fatal("unbound recovery check was accepted or changed the deployment", r)
	}
	if r := c.PreparePlan(ctx, command); !r.Success {
		t.Fatal(r.Message)
	}
	command.ExpectedRevision = 2
	if r := c.ActivatePlan(ctx, command); !r.Success {
		t.Fatal(r.Message)
	}
	persisted, err := c.journal.Load()
	if err != nil {
		t.Fatal(err)
	}
	candidate := persisted.Items[q.Items[0].ResourceID]
	if candidate.Item.Targets[0].IP != "192.0.2.8" {
		t.Fatal("candidate not installed")
	}
	// Losing the exit after activation must not make B a confirmed address.
	persisted.keepRecoveryDNS(retire, candidate)
	if cache := persisted.RecoveryDNS[confirmed.ServiceName]; cache.Generation != 1 || cache.IPs["T1"] != "192.0.2.7" {
		t.Fatalf("lost confirmed address: %+v", cache)
	}
	retire.RecoveryGeneration = 0
	persisted.keepRecoveryDNS(retire, candidate)
	if len(persisted.RecoveryDNS) != 0 {
		t.Fatal("normal retirement leaked recovery cache")
	}
}

func TestDomainPauseWakesFinalMeterWithoutWaitingForUpload(t *testing.T) {
	ctx := context.Background()
	b := newMockBackend()
	c := testDomainNode(t, b, fakeDomains(map[string]string{"a.test.": "192.0.2.1"}, nil))
	q := domainRequest(29, 14600, "a.test")
	q.Items[0].Billing = "account"
	q.Items[0].BindingID = "binding"
	q.Items[0].MeterEpoch = 1
	req := activateDomain(t, c, q)
	token := c.state.Items[q.Items[0].ResourceID].Token
	b.counters[token] = CounterReading{Token: token, OrigBytes: 103, ReplyBytes: 87, Present: true}
	req.Items = nil
	req.ResourceIDs = []string{q.Items[0].ResourceID, q.Items[1].ResourceID}
	req.PolicyEpoch = 2
	if r := c.FenceService(ctx, req); !r.Success {
		t.Fatal(r)
	}
	select {
	case <-c.usageWake:
	default:
		t.Fatal("meter still waiting for periodic tick")
	}
	if r := c.FenceService(ctx, req); !r.Success || len(c.usageWake) != 0 {
		t.Fatal("repeated fence requested a new upload", r)
	}
	c.SampleAndFlushUsage(ctx)
	if r := c.RetirePlan(ctx, req); r.Success || r.FailureCode != ErrCodeCleanupPending || len(c.state.PendingBatches) != 1 {
		t.Fatal("unsettled traffic lost", r)
	}
	var sent []UsageBatch
	c.SetUsageSender(func(ctx context.Context, b UsageBatch) error { sent = append(sent, b); return nil })
	c.SampleAndFlushUsage(ctx)
	if len(sent) != 1 || sent[0].RawD != "103" || sent[0].RawU != "87" || len(c.state.PendingBatches) > 0 {
		t.Fatal("final delta mismatch", sent)
	}
	if r := c.RetirePlan(ctx, req); !r.Success {
		t.Fatal("settled resource not released", r)
	}
}

func TestDomainGuardChangeBeforePrepare(t *testing.T) {
	c := testDomainNode(t, newMockBackend(), fakeDomains(map[string]string{"a.test.": "192.0.2.1", "b.test.": "192.0.2.2"}, nil))
	q := domainRequest(38, 8443, "a.test")
	activateDomain(t, c, q)
	update := domainRequest(38, 8443, "b.test")
	update.Revision, update.PolicyEpoch, update.Guard.GuardSeq = 2, 2, 2
	update.AttemptID = "edit-38"
	update.Guard.DeploymentRef = update.AttemptID
	for i := range update.Items {
		update.Items[i].Generation = 2
	}
	req := checkDeployment(t, c, update)
	fresh := c.dns.guards[scopeFor(q.Items[0])]
	fresh.GuardSeq = 3
	fresh.Endpoints = []GuardEndpoint{{9, 4, "192.0.2.2", 8443, "tcp"}}
	if _, e := c.UpdateRuntimeConfig(RuntimeConfig{Schema: 2, NodeID: 9, SessionID: "session", Guard: &fresh}); e != nil {
		t.Fatal(e)
	}
	if c.dns.refs[req.ResolutionRef] != nil {
		t.Fatal("candidate survived a newer public endpoint for its owner")
	}
	assertDomainPair(t, c, q, "192.0.2.1")
}

type domainFenceRetry struct {
	*mockBackend
	down bool
}

func (b *domainFenceRetry) FenceTokens(ctx context.Context, id string, tokens, unfence []uint16) error {
	if b.down {
		return errors.New("fence unavailable")
	}
	return b.mockBackend.FenceTokens(ctx, id, tokens, unfence)
}

func TestDomainGuardAckRequiresFencing(t *testing.T) {
	b := &domainFenceRetry{mockBackend: newMockBackend()}
	c := testDomainNode(t, b, fakeDomains(map[string]string{"a.test.": "192.0.2.8"}, nil))
	q := domainRequest(39, 8443, "a.test")
	activateDomain(t, c, q)
	fresh := c.dns.guards[scopeFor(q.Items[0])]
	fresh.GuardSeq++
	fresh.Endpoints = []GuardEndpoint{{9, 4, "192.0.2.8", 8443, "udp"}}
	config := RuntimeConfig{Schema: 2, NodeID: 9, SessionID: "session", Guard: &fresh}
	b.down = true
	for range 2 {
		if a, e := c.UpdateRuntimeConfig(config); e == nil || a.Success || a.Persisted {
			t.Fatal("acknowledged an unconfirmed guard", a)
		}
	}
	b.down = false
	c.EnforceLocalLeases(context.Background())
	if a, e := c.UpdateRuntimeConfig(config); e != nil || !a.Success || !a.Persisted {
		t.Fatal(a, e)
	}
	for _, it := range q.Items {
		p := c.state.Items[it.ResourceID]
		if !p.Item.Paused || !b.fenced[p.Token] || b.leased[p.Token] > 0 {
			t.Fatal("unsafe target admitted")
		}
	}
}

func TestDomainQueuedProbesStopOnPause(t *testing.T) {
	ctx := context.Background()
	answers := map[string]string{}
	var names []string
	for i := 1; i <= 8; i++ {
		name := fmt.Sprintf("game%d.test", i)
		names = append(names, name)
		answers[name+"."] = fmt.Sprintf("192.0.2.%d", i)
	}
	c := testDomainNode(t, newMockBackend(), fakeDomains(answers, nil))
	q := domainRequest(40, 18203, names...)
	for i := range q.Items {
		q.Items[i].TargetHealth = &healthSettings{TCP: true, UDPMode: "off", TimeoutSeconds: 2, IntervalSeconds: 5, SwitchThresholdMs: 25}
	}
	success := func(context.Context, string, string) (net.Conn, error) { a, b := net.Pipe(); b.Close(); return a, nil }
	c.dns.dial = success
	req := activateDomain(t, c, q)
	var calls atomic.Int32
	started, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	c.dns.dial = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if calls.Add(1) == 4 {
			close(started)
		}
		<-release
		return success(ctx, network, addr)
	}
	go func() { defer close(done); c.refreshDomains(ctx, true) }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("missing probe jobs")
	}
	req.OperationID, req.CommandID, req.PolicyEpoch = "pause", "pause", 2
	req.ResourceIDs = []string{req.Items[0].ResourceID, req.Items[1].ResourceID}
	req.Items = nil
	out := c.FenceService(ctx, req)
	close(release)
	<-done
	if !out.Success || calls.Load() != 4 {
		t.Fatal("queued probe dialed after pause", calls.Load(), out.Success)
	}
}

func TestDomainStatusKeepsEffectiveTimeWhileCandidateIsProbed(t *testing.T) {
	ctx := context.Background()
	answers := map[string]string{"a.test.": "192.0.2.1", "b.test.": "192.0.2.2"}
	c := testDomainNode(t, newMockBackend(), fakeDomains(answers, nil))
	q := domainRequest(42, 18400, "a.test", "b.test")
	for i := range q.Items {
		q.Items[i].TargetHealth = &healthSettings{TCP: true, UDPMode: "off", TimeoutSeconds: 3, IntervalSeconds: 5, SwitchThresholdMs: 25}
	}
	started, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	c.dns.dial = func(ctx context.Context, network, dst string) (net.Conn, error) {
		if dst == "192.0.2.3:8443" {
			close(started)
			<-release
			return nil, errors.New("new target down")
		}
		a, b := net.Pipe()
		b.Close()
		return a, nil
	}
	activateDomain(t, c, q)
	status := func() DomainStatusRow {
		s, e := c.DomainStatus(DomainQuery{Schema: 2, SessionID: q.SessionID, NodeID: q.NodeID, Owner: q.Owner, Revision: 1, PolicyEpoch: 1})
		if e != nil || len(s.Targets) != 4 {
			t.Fatalf("status %+v %v", s, e)
		}
		return s.Targets[0]
	}
	a := status()
	if a.Success == 0 || a.IP != "192.0.2.1" || !a.Member || a.Cached || a.Candidate {
		t.Fatal(a)
	}
	answers["a.test."] = "192.0.2.3"
	go func() { defer close(done); c.refreshDomains(ctx, true) }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("no probe")
	}
	pending := status()
	close(release)
	<-done
	failed := status()
	if pending.IP != a.IP || !pending.Candidate || !pending.Member || pending.Reason != "" || pending.Success != a.Success {
		t.Error("pending probe not distinguished", pending)
	}
	if failed.IP != a.IP || failed.Success != a.Success || !failed.Cached || !failed.Candidate || failed.Reason != "HEALTH_FAILED" {
		t.Error("failed address changed cache", a, failed)
	}
	answers["a.test."] = ""
	c.refreshDomains(ctx, true)
	if r := status(); r.IP != a.IP || r.Success != a.Success || r.Candidate || !r.Cached {
		t.Error("failed answer inherited candidate time", r)
	}
}

func TestDomainStatusNoFalseSuccessAfterWriteFailure(t *testing.T) {
	for _, failure := range []string{"disk", "kernel", "readback"} {
		t.Run(failure, func(t *testing.T) {
			b := &delayedReadback{mockBackend: newMockBackend()}
			answers := map[string]string{"a.test.": "192.0.2.1"}
			var queries atomic.Int32
			c := testDomainNode(t, b, fakeDomains(answers, &queries))
			q := domainRequest(66, 18266, "a.test")
			activateDomain(t, c, q)
			status := func() DomainStatusRow {
				s, e := c.DomainStatus(DomainQuery{Schema: 2, SessionID: q.SessionID, NodeID: q.NodeID, Owner: q.Owner, Revision: 1, PolicyEpoch: 1})
				if e != nil || len(s.Targets) != 2 {
					t.Fatal("status unavailable", e)
				}
				return s.Targets[0]
			}
			a := status()
			answers["a.test."] = "192.0.2.2"
			if failure == "disk" {
				c.dns.save = func(LocalState) error { return errors.New("read-only filesystem") }
			}
			b.reject = failure == "kernel"
			b.loseAck = failure == "readback"
			c.refreshDomains(context.Background(), true)
			r := status()
			if failure == "readback" {
				if !r.Pending || r.IP != "" {
					t.Fatal("ambiguous result treated as active", r)
				}
			} else if r.Success != a.Success || r.IP != a.IP || r.Reason != "PUBLISH_FAILED" || !r.Cached {
				t.Fatal("failure not visible", r)
			}
			c.dns.save = nil
			b.loseAck = false
			b.reject = false
			ctx := context.Background()
			calls := queries.Load()
			if failure != "readback" {
				c.refreshDomains(ctx, false)
				if queries.Load() != calls || status().Reason != "PUBLISH_FAILED" {
					t.Fatal("retried without backoff")
				}
				later := c.monoNow().Add(6 * time.Second)
				c.nowMonoFunc = func() time.Time { return later }
			}
			c.refreshDomains(ctx, false)
			if queries.Load() != calls+1 || len(c.dns.retry) != 0 {
				t.Fatalf("missing or duplicated retry: %d -> %d", calls, queries.Load())
			}
			assertDomainPair(t, c, q, "192.0.2.2")
			if r := status(); r.Pending || r.Cached || r.IP != "192.0.2.2" || r.Reason != "" {
				t.Fatal(r)
			}
		})
	}
}

// A DNS outage for one provider or a group of slow health checks must
// not discard unrelated, completed refreshes from the same round.
func TestDomainRoundDeadlineIsolatesCompletedGroups(t *testing.T) {
	for _, block := range []string{"dns", "probe"} {
		t.Run(block, func(t *testing.T) {
			b := newMockBackend()
			answers := map[string]string{"good.test.": "192.0.2.7", "slow.test.": "192.0.2.8", "second.test.": "192.0.2.9"}
			var stalled atomic.Bool
			res := fakeDomains(answers, nil)
			c := testDomainNode(t, b, domainLookupFunc(func(ctx context.Context, family, host string) ([]netip.Addr, error) {
				if stalled.Load() && block == "dns" && host == "slow.test." {
					<-ctx.Done()
					return nil, ctx.Err()
				}
				return res(ctx, family, host)
			}))
			c.dns.dial = func(ctx context.Context, network, dst string) (net.Conn, error) {
				if stalled.Load() && block == "probe" {
					<-ctx.Done()
					return nil, ctx.Err()
				}
				a, p := net.Pipe()
				p.Close()
				return a, nil
			}
			good, slow := domainRequest(31, 16661, "good.test"), domainRequest(32, 16662, "slow.test", "second.test")
			for j := range slow.Items {
				slow.Items[j].TargetHealth = &healthSettings{TCP: true, UDPMode: "off", TimeoutSeconds: 1, IntervalSeconds: 5, SwitchThresholdMs: 5}
			}
			activateDomain(t, c, good)
			activateDomain(t, c, slow)
			answers["good.test."] = "192.0.2.17"
			answers["slow.test."] = "192.0.2.18"
			stalled.Store(true)
			saves := 0
			c.dns.save = func(s LocalState) error { saves++; return c.journal.SaveWithBackup(s) }
			c.refreshDomainPass(context.Background(), true, 360*time.Millisecond)
			assertDomainPair(t, c, good, "192.0.2.17")
			assertDomainPair(t, c, slow, "192.0.2.8")
			if saves != 2 || len(c.state.PendingDNS) != 0 {
				t.Fatal("unexpected checkpoints", saves)
			}
			if len(activeTargets(c.state.Items[slow.Items[0].ResourceID].Item)) != 1 {
				t.Fatal("partial health run emptied a live pool")
			}
			stalled.Store(false)
			c.refreshDomains(context.Background(), true)
			assertDomainPair(t, c, slow, "192.0.2.18")
		})
	}
}

func TestDomainReadbackAndPoolCleanupRetries(t *testing.T) {
	ctx := context.Background()
	b := &delayedReadback{mockBackend: newMockBackend()}
	answers := map[string]string{"a.test.": "192.0.2.7"}
	c := testDomainNode(t, b, fakeDomains(answers, nil))
	q := domainRequest(67, 18267, "a.test")
	activateDomain(t, c, q)
	now := c.monoNow()
	c.nowMonoFunc = func() time.Time { return now }
	answers["a.test."] = "192.0.2.8"
	b.loseAck = true
	c.refreshDomains(ctx, true)
	if len(c.state.PendingDNS) != 1 {
		t.Fatal("readback evidence missing")
	}
	b.loseAck = false
	for _, gap := range []time.Duration{1, 2, 4} {
		b.loseRead = true
		c.refreshDomains(ctx, false)
		if b.loseRead || len(c.state.PendingDNS) != 1 {
			t.Fatal("missed readback deadline")
		}
		now = now.Add(gap*time.Second - time.Millisecond)
		c.refreshDomains(ctx, false)
		if len(c.state.PendingDNS) != 1 {
			t.Fatal("readback ignored backoff")
		}
		now = now.Add(time.Millisecond)
	}
	b.retryGC = 2
	c.refreshDomains(ctx, false)
	if len(c.state.PendingDNS) != 0 || b.retryGC != 1 || len(c.dns.cleanup) == 0 {
		t.Fatal("cleanup or confirmation lost")
	}
	assertDomainPair(t, c, q, "192.0.2.8")
	c.refreshDomains(ctx, false)
	if b.retryGC != 1 {
		t.Fatal("immediate GC loop")
	}
	now = now.Add(time.Second)
	c.refreshDomains(ctx, false)
	if b.retryGC != 0 || len(c.dns.cleanup) == 0 {
		t.Fatal("cleanup retried incorrectly")
	}
	now = now.Add(2 * time.Second)
	c.refreshDomains(ctx, false)
	if len(c.dns.cleanup) != 0 || c.dns.cleanupRetry.delay != 0 || c.dns.readRetry.delay != 0 {
		t.Fatal("cleanup did not finish")
	}
}

func TestDomainRenewalRequiresGuardOfThisSession(t *testing.T) {
	ctx := context.Background()
	b := newMockBackend()
	c := testDomainNode(t, b, fakeDomains(map[string]string{"game.test.": "192.0.2.7"}, nil))
	q := domainRequest(51, 12401, "game.test")
	peer := domainRequest(52, 12402, "game.test")
	first := activateDomain(t, c, q)
	second := activateDomain(t, c, peer)
	firstGuard := c.dns.guards[scopeFor(first.Items[0])]
	other := c.dns.guards[scopeFor(second.Items[0])]
	rid := first.Items[0].ResourceID
	old, previous := c.state.Items[rid], c.monoDeadlines[rid]
	lease := b.leased[old.Token]
	c.ResetSession(9, "renew-before-sync")
	restore := func(guards ...LoopGuard) {
		ack, err := c.UpdateRuntimeConfig(RuntimeConfig{Schema: 2, NodeID: 9, SessionID: c.sessionID, Guards: guards})
		if err != nil || !ack.Success || len(ack.Guards) != len(guards) {
			t.Fatal("guards not acknowledged", ack, err)
		}
	}
	restore(other)
	req := PlanRequest{Schema: 2, LeaseVersion: 2, SessionID: c.sessionID, NodeID: 9, ClockEpoch: c.clockEpoch,
		LeaseSeconds: 60, NodeMonoDeadlineMs: c.monoNowMs() + 60000, PolicyEpoch: 1}
	for _, plan := range []PlanRequest{first, second} {
		for _, item := range plan.Items {
			req.ResourceIDs = append(req.ResourceIDs, item.ResourceID)
		}
	}
	res := c.RenewLease(ctx, req)
	if !res.Success || len(res.ResourceResults) != 4 {
		t.Fatalf("unrelated renewal unavailable: %+v", res)
	}
	for i, st := range res.ResourceResults {
		if i < 2 && st.Reason != "DNS_GUARD_PENDING" || i >= 2 && (st.Reason != "" || !st.Verified) {
			t.Errorf("wrong renewal #%d: %+v", i, st)
		}
	}
	if c.state.Items[rid].LeaseUntil != old.LeaseUntil || c.monoDeadlines[rid] != previous || b.leased[old.Token] != lease || b.fenced[old.Token] {
		t.Fatal("missing guard changed the serving lease")
	}
	restore(firstGuard)
	res = c.RenewLease(ctx, req)
	if !res.Success || !res.ResourceResults[0].Verified || !c.monoDeadlines[rid].After(previous) {
		t.Fatalf("verified scope could not resume renewal: %+v", res)
	}
	// Expiration and revocation cannot wait for the missing guard.
	c.ResetSession(9, "revoke-before-sync")
	req.SessionID, req.ExpireOnly, req.ResourceIDs = c.sessionID, true, req.ResourceIDs[:2]
	c.RenewLease(ctx, req)
	if !b.fenced[old.Token] {
		t.Fatal("missing guard delayed revocation")
	}
}
