package nftforward

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	nft "github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

func TestPendingPlanRotation(t *testing.T) {
	ctx := context.Background()
	backend := newMockBackend()
	path := filepath.Join(t.TempDir(), "nft-state.json")
	journal := NewJournalStore(path)
	open := func() *Coordinator {
		t.Helper()
		c := NewCoordinator(backend, journal, nil)
		if c.journalCorrupt {
			t.Fatal(c.journalErr)
		}
		c.ResetSession(1, "session")
		return c
	}
	c := open()
	defer func() { c.Stop() }()
	plan := func(id string, owner int64) PlanRequest {
		t.Helper()
		a := stage1Item(id + "-tcp")
		a.Transport = "tcp"
		a.OwnerID = owner
		a.Listen.Port += int(owner)
		b := a
		b.Transport = "udp"
		b.ResourceID = id + "-udp"
		q := stage1Req(id, "prepare", 1, a)
		q.Items = []PlanItem{a, b}
		q.StepID = "0"
		q.LeaseVersion = 2
		q.ClockEpoch = c.clockEpoch
		q.SessionID = "session"
		q.Kind = "PreparePlan"
		q.CommandID = nft.BuildCommandKey(q.Action, q)
		if e := nft.SignPlan(&q); e != nil {
			t.Fatal(e)
		}
		return q
	}
	a := plan("a", 1)
	pending := func(q PlanRequest) {
		t.Helper()
		if r := c.PreparePlan(ctx, q); r.Success || !r.Retryable {
			t.Fatalf("expected unresolved operation: %+v", r)
		}
	}
	lines := func(want int) []byte {
		t.Helper()
		data, e := os.ReadFile(path + ".wal")
		if want == 0 && os.IsNotExist(e) {
			return nil
		}
		if e != nil || bytes.Count(data, []byte{'\n'}) != want {
			t.Fatalf("expected %d WAL records, size=%d, err=%v", want, len(data), e)
		}
		return data
	}
	backend.applyErr = errors.New("kernel readback unavailable")
	pending(a)
	original := lines(1)
	before, err := os.Stat(path + ".wal")
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 8; i++ {
		pending(a)
	}
	after, err := os.Stat(path + ".wal")
	if err != nil || !os.SameFile(before, after) || !bytes.Equal(lines(1), original) {
		t.Fatal("identical retries rewrote recovery proof")
	}
	// Simulate an old append-only log. Its replay must keep the exact token pair.
	c.Stop()
	if e := os.WriteFile(path+".wal", bytes.Repeat(original, 4), 0600); e != nil {
		t.Fatal(e)
	}
	c = open()
	pending(a)
	lines(1)
	tokens := c.state.PendingIntents[a.CommandID].AllocatedTokens
	changed := plan("a", 1)
	changed.Items[0].Targets[0].Port++
	if r := c.PreparePlan(ctx, changed); r.Success || r.FailureCode != ErrCodePolicyConflict {
		t.Fatalf("same ID with changed resource: %+v", r)
	}
	backend.applyErr = errors.New(ErrCodeTableNotOwned)
	pending(a) // a definite failure on retry cannot close a prior uncertain application
	for i := 0; i < 4; i++ {
		r := c.PreparePlan(ctx, plan("b", 2))
		if r.Success || r.ErrorCategory != ErrCatDefiniteNotApplied {
			t.Fatal(r)
		}
		lines(1)
	}
	backend.applyErr = nil
	if r := c.PreparePlan(ctx, plan("c", 3)); !r.Success {
		t.Fatal(r)
	}
	lines(1)
	c.Stop()
	c = open()
	if len(c.state.PendingIntents) != 1 || len(tokens) != 2 {
		t.Fatal("missing recovery proof")
	}
	for id, tok := range tokens {
		if actual, ok := c.tokens.Lookup(id); !ok || actual != tok {
			t.Fatal("unexpected token for", id)
		}
	}
	if r := c.PreparePlan(ctx, a); !r.Success {
		t.Fatal(r)
	}
	lines(0)
	backend.applyErr = errors.New(ErrCodeTableNotOwned)
	for i := 0; i < 3; i++ {
		if r := c.PreparePlan(ctx, plan("d", 4)); r.Success || r.ErrorCategory != ErrCatDefiniteNotApplied {
			t.Fatal(r)
		}
		lines(0)
	}
}

func TestRetryRequiresDurableIntent(t *testing.T) {
	b := newMockBackend()
	j := NewJournalStore(filepath.Join(t.TempDir(), "nft-state.json"))
	c := NewCoordinator(b, j, nil)
	defer c.Stop()
	q := stage1Req("plan", "activate", 1, stage1Item("tcp-one"))
	b.applyErr = errors.New("result unknown")
	c.ActivatePlan(context.Background(), q)
	if len(c.state.PendingIntents) != 1 {
		t.Fatal("expected pending intent")
	}
	path := c.wal.Path()
	data, e := os.ReadFile(path)
	if e != nil {
		t.Fatal(e)
	}
	if e := os.WriteFile(path, []byte("incomplete\n"), 0600); e != nil {
		t.Fatal(e)
	}
	n := b.applyCalls
	if r := c.ActivatePlan(context.Background(), q); r.Success || r.FailureCode != ErrCodeJournalFailed || b.applyCalls != n {
		t.Fatal("retry bypassed damaged evidence", r)
	}
	if e := os.WriteFile(path, data, 0600); e != nil {
		t.Fatal(e)
	}
	b.applyErr = nil
	if r := c.ActivatePlan(context.Background(), q); !r.Success {
		t.Fatal(r)
	}
}

func TestInterruptedWALCheckpoint(t *testing.T) {
	b := newMockBackend()
	j := NewJournalStore(filepath.Join(t.TempDir(), "state.json"))
	c := NewCoordinator(b, j, nil)
	q := stage1Req("deploy", "prepare", 1, stage1Item("udp"))
	b.applyErr = errors.New("unknown")
	c.PreparePlan(context.Background(), q)
	stale, e := os.ReadFile(c.wal.Path())
	if e != nil {
		t.Fatal(e)
	}
	b.applyErr = nil
	if r := c.PreparePlan(context.Background(), q); !r.Success {
		t.Fatal(r)
	}
	c.Stop()
	// Crash between durable checkpoint and WAL replacement.
	if e := os.WriteFile(j.Path()+".wal", stale, 0600); e != nil {
		t.Fatal(e)
	}
	c = NewCoordinator(b, j, nil)
	defer c.Stop()
	if c.journalCorrupt || len(c.state.PendingIntents) != 0 {
		t.Fatal("committed intent resurrected")
	}
	n := b.applyCalls
	c.PreparePlan(context.Background(), q)
	if b.applyCalls != n {
		t.Fatal("replayed a committed plan")
	}
}

func TestPendingCancellationAndIndependentRetry(t *testing.T) {
	ctx := context.Background()
	j := NewJournalStore(filepath.Join(t.TempDir(), "state.json"))
	b := newMockBackend()
	c := NewCoordinator(b, j, nil)
	create := func(id string, owner int64) PlanRequest {
		item := stage1Item(id)
		item.OwnerID = owner
		item.Listen.Port += int(owner)
		return stage1Req(id, "activate", 1, item)
	}
	q1, q2 := create("a", 1), create("b", 2)
	b.applyErr = errors.New("missing readback")
	for _, q := range []PlanRequest{q1, q2, q1, q2} {
		if r := c.ActivatePlan(ctx, q); r.Success || !r.Retryable {
			t.Fatal(r)
		}
	}
	walBefore, e := os.ReadFile(c.wal.Path())
	if e != nil || bytes.Count(walBefore, []byte{'\n'}) != 2 {
		t.Fatal("expected two independent intents", e)
	}
	token := c.state.PendingIntents[BuildCommandKey("activate", q2)].AllocatedTokens["b"]
	b.applyErr = nil
	cut := PlanRequest{Owner: q1.Owner, PolicyEpoch: 2, ResourceIDs: []string{"a"}, DeleteConntrack: true}
	if r := c.FenceService(ctx, cut); !r.Success {
		t.Fatal(r)
	}
	after, e := c.wal.Replay()
	if e != nil || len(after) != 1 || token == 0 || after[BuildCommandKey("activate", q2)].AllocatedTokens["b"] != token {
		t.Fatal("unrelated token lost", e)
	}
	c.Stop()
	// A crash can leave the WAL from before cancellation next to a new checkpoint.
	if e = os.WriteFile(j.Path()+".wal", walBefore, 0600); e != nil {
		t.Fatal(e)
	}
	c = NewCoordinator(b, j, nil)
	defer c.Stop()
	if c.journalCorrupt || len(c.state.PendingIntents) != 1 || c.ActivatePlan(ctx, q1).Success {
		t.Fatal("cancelled intent became executable")
	}
	if r := c.ActivatePlan(ctx, q2); !r.Success || c.state.Items["b"].Token != token {
		t.Fatal("surviving command failed", r)
	}
	if _, e = os.Stat(c.wal.Path()); !os.IsNotExist(e) {
		t.Fatal("completed WAL not cleared", e)
	}
}
