package nftforward

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type guardMock struct {
	*mockBackend
	failFamily  int
	failMask    int
	brokenGuard bool
	masks       map[int]int
}

func (m *guardMock) Apply(ctx context.Context, instance string, active []AppliedItem, fenced []uint16, leases map[uint16]int) error {
	if m.brokenGuard {
		for _, x := range active {
			if !x.Item.Paused && x.Item.Transport == "tcp" {
				return &protocolGuardError{family: x.Item.Family, err: errors.New("damaged test hook")}
			}
		}
	}
	return m.mockBackend.Apply(ctx, instance, active, fenced, leases)
}

func (m *guardMock) ConfigureProtocol(_ context.Context, _ string, mask int, families []int) error {
	for _, f := range families {
		if f == m.failFamily || mask == m.failMask {
			return errors.New("readback failed")
		}
		m.masks[f] = mask
	}
	return nil
}
func protocolFixture(t *testing.T) (*Coordinator, *guardMock) {
	b := &guardMock{mockBackend: newMockBackend(), failMask: -1, masks: map[int]int{}}
	b.cap.Features.ProtocolBlockIPv4 = true
	b.cap.Features.ProtocolBlockIPv6 = true
	c := NewCoordinator(b, NewJournalStore(filepath.Join(t.TempDir(), "state")), nil)
	c.cap = b.cap
	t.Cleanup(c.Stop)
	return c, b
}
func TestProtocolRollbackAndRecheck(t *testing.T) {
	ctx := context.Background()
	c, b := protocolFixture(t)
	it := stage1Item("tcp")
	it.Transport = "tcp"
	req := stage1Req("pb", "activate", 1, it)
	if a := c.ActivatePlan(ctx, req); !a.Success {
		t.Fatal(a)
	}
	saved := 0
	commit := func() error { saved++; return nil }
	if _, e := c.UpdateProtocol(ctx, "wrong", 1, commit); e == nil || saved != 0 {
		t.Fatal("stale session changed policy")
	}
	if _, e := c.UpdateProtocol(ctx, "", 3, commit); e != nil || saved != 1 {
		t.Fatal(e)
	}
	if _, e := c.UpdateProtocol(ctx, "", 7, func() error { return errors.New("disk full") }); e == nil || b.masks[4] != 3 || c.protocolMask != 3 {
		t.Fatal("lost old policy")
	}
	b.failMask = 1
	if _, e := c.UpdateProtocol(ctx, "", 1, commit); e == nil || saved != 1 || b.masks[4] != 3 {
		t.Fatal("committed failed change")
	}
	c.cap.Features.ProtocolBlockIPv4 = false
	if _, e := c.UpdateProtocol(ctx, "", 5, commit); e == nil {
		t.Fatal("missing feature")
	}
	c.cap = b.cap
	b.masks[4] = 0
	if !c.ActivatePlan(ctx, req).Success || b.masks[4] != 3 {
		t.Fatal("replayed without protection")
	}
	b.failFamily = 4
	if c.ActivatePlan(ctx, req).Success || !b.fenced[c.state.Items["tcp"].Token] {
		t.Fatal("unprotected replay")
	}
	if c.InspectPlan(ctx, req).Success {
		t.Fatal("inspection ignored failure")
	}
	b.failFamily = 0
	if _, e := c.UpdateProtocol(ctx, "", 0, commit); e != nil || b.masks[4] != 0 {
		t.Fatal("cannot clear")
	}
	if c.protocolState().Notice == "" || !c.state.Items["tcp"].Item.Paused {
		t.Fatal("silently unblocked isolated token")
	}
}
func TestProtocolRestartPreservesUDPWhenTCPGuardIsDamaged(t *testing.T) {
	c, b := protocolFixture(t)
	ctx := context.Background()
	tcp := stage1Item("t")
	tcp.Transport = "tcp"
	req := stage1Req("before-crash", "activate", 1, tcp)
	req.Items = append(req.Items, stage1Item("u"))
	if result := c.ActivatePlan(ctx, req); !result.Success {
		t.Fatal(result)
	}
	b.brokenGuard = true
	b.failFamily = 4
	next := NewCoordinator(b, c.journal, nil)
	defer next.Stop()
	next.InitializeProtocol(1)
	next.Start(ctx)
	next.mu.Lock()
	if next.journalCorrupt || !next.state.Items["t"].ProtocolFenced || next.state.Items["u"].Item.Paused {
		next.mu.Unlock()
		t.Fatal("optional hook failure affected journal or UDP")
	}
	next.mu.Unlock()
	out := next.RenewLease(ctx, PlanRequest{ResourceIDs: []string{"u", "t"}, LeaseSeconds: 20})
	if !out.Success || len(out.ResourceResults) != 2 || out.ResourceResults[0].LeaseUntil <= 0 || out.ResourceResults[1].LeaseUntil > 0 {
		t.Fatal(out)
	}
}

func TestProtocolSlowCommitIsolation(t *testing.T) {
	c, _ := protocolFixture(t)
	other, _ := protocolFixture(t)
	started, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		_, err := c.UpdateProtocol(context.Background(), "", 1, func() error { close(started); time.Sleep(200 * time.Millisecond); return nil })
		if err != nil {
			t.Error(err)
		}
	}()
	<-started
	before := time.Now()
	if _, err := other.UpdateProtocol(context.Background(), "", 2, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	t.Log("independent node", time.Since(before))
	var wg sync.WaitGroup
	for _, cmd := range []struct {
		name string
		fn   func(context.Context, PlanRequest) PlanReceipt
	}{{"renew", c.RenewLease}, {"fence", c.FenceService}} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cmd.fn(context.Background(), PlanRequest{})
			t.Log(cmd.name, time.Since(before))
		}()
	}
	wg.Wait()
	<-done
	c.journalCorrupt = true
	if _, e := c.UpdateProtocol(context.Background(), "", 0, func() error { t.Fatal("overwrote corrupt journal"); return nil }); e == nil {
		t.Fatal("accepted corrupt journal")
	}
}

func TestProtocolPartialRenewals(t *testing.T) {
	for _, n := range []int{1, 128, 129, 256} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			c, b := protocolFixture(t)
			c.protocolMask = 7
			req := PlanRequest{LeaseSeconds: 30}
			now := time.Now().UnixMilli()
			for i := 0; i < n; i++ {
				it := stage1Item(fmt.Sprint("r", i))
				if i%2 == 0 {
					it.Transport = "tcp"
					if i > 0 {
						it.Family = 6
					}
				}
				tok := uint16(i + 1)
				c.state.Items[it.ResourceID] = PersistedItem{Item: it, Token: tok, State: "active", LeaseUntil: now + 5000}
				b.applied = append(b.applied, AppliedItem{Token: tok, Item: it})
				b.counters[tok] = CounterReading{Token: tok, Present: true}
				req.ResourceIDs = append(req.ResourceIDs, it.ResourceID)
			}
			b.failFamily = 4
			r := c.RenewLease(context.Background(), req)
			if r.Success != (n > 1) || len(r.ResourceResults) != n || r.ResourceResults[0].Reason != "PROTOCOL_GUARD_UNCONFIRMED" || !b.fenced[1] {
				t.Fatal("bad isolation", n, r)
			}
			for _, s := range r.ResourceResults[1:] {
				if s.LeaseUntil <= now+5000 || s.Fenced {
					t.Fatal(s)
				}
			}
		})
	}
}
func TestProtocolConcurrentUpdateAndRestart(t *testing.T) {
	c, b := protocolFixture(t)
	ctx := context.Background()
	it := stage1Item("tcp")
	it.Transport = "tcp"
	req := stage1Req("start", "activate", 1, it)
	if !c.ActivatePlan(ctx, req).Success {
		t.Fatal("activation")
	}
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			if _, e := c.UpdateProtocol(ctx, "", 5, func() error { return nil }); e != nil {
				t.Error(e)
			}
		}()
		go func() {
			defer wg.Done()
			c.InspectPlan(ctx, req)
			c.RenewLease(ctx, PlanRequest{ResourceIDs: []string{"tcp"}, LeaseSeconds: 25})
		}()
	}
	wg.Wait()
	if c.protocolMask != 5 || b.masks[4] != 5 || b.applyCalls != 1 {
		t.Fatal("unexpected republish")
	}
	next := NewCoordinator(b, c.journal, nil)
	defer next.Stop()
	next.InitializeProtocol(5)
	next.Start(ctx)
	r := next.RenewLease(ctx, PlanRequest{ResourceIDs: []string{"tcp"}, LeaseSeconds: 25})
	if !r.Success || b.masks[4] != 5 {
		t.Fatal("restart not protected", r)
	}
}
