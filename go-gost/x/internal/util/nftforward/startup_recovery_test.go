package nftforward

import (
	"context"
	"errors"
	"syscall"
	"testing"
)

type delayedKernelRead struct {
	*mockBackend
	unavailable int
	attempts    int
}

func (b *delayedKernelRead) Inspect(ctx context.Context, id string) (InspectSnapshot, error) {
	b.attempts++
	if b.attempts <= b.unavailable {
		return InspectSnapshot{}, syscall.EAGAIN
	}
	return b.mockBackend.Inspect(ctx, id)
}

func TestRecoveryCapabilityWhileKernelNotReady(t *testing.T) {
	ctx := context.Background()
	b := &delayedKernelRead{mockBackend: newMockBackend(), unavailable: 3}
	c := NewCoordinator(b, nil, nil)
	c.state.Items["r"] = PersistedItem{Item: stage1Item("r"), Token: 1, State: "paused"}
	c.Start(ctx)
	defer c.Stop()
	rep, e := c.GetCapability(ctx, true)
	t.Logf("startup reads=%d state=%s verified=%t reason=%v", b.attempts, rep.State, rep.ActiveVerified, rep.Reasons)
	if e != nil || b.attempts != 3 || !errors.Is(c.journalErr, syscall.EAGAIN) || b.applyCalls != 0 {
		t.Fatal("unexpected setup", e)
	}
	if rep.ActiveVerified || rep.State != CapUnavailable || len(rep.Reasons) != 1 || rep.Reasons[0] != recoveryKernel {
		t.Fatal("capability advertised before successful restore")
	}
}
func TestStartupReadRecovery(t *testing.T) {
	ctx := context.Background()
	b := &delayedKernelRead{mockBackend: newMockBackend(), unavailable: 1}
	c := NewCoordinator(b, nil, nil)
	c.state.Items["r"] = PersistedItem{Item: stage1Item("r"), Token: 1, State: "paused"}
	c.Start(ctx)
	defer c.Stop()
	rep, e := c.GetCapability(ctx, true)
	if e != nil || c.journalCorrupt || b.attempts < 2 || !rep.ActiveVerified || rep.State != CapReady || b.applyCalls != 1 {
		t.Fatal(b.attempts, b.applyCalls, c.journalErr, rep.State, e)
	}
}

func TestStartupDependencyAndJournalAreDistinct(t *testing.T) {
	count := 0
	if e := startupRetry(context.Background(), func() error {
		count++
		if count == 1 {
			return syscall.EADDRNOTAVAIL
		}
		return nil
	}); e != nil || count != 2 {
		t.Fatal(count, e)
	}
	count = 0
	if e := startupRetry(context.Background(), func() error { count++; return syscall.EPERM }); e != syscall.EPERM || count != 1 {
		t.Fatal(count, e)
	}
	c := NewCoordinator(newMockBackend(), nil, nil)
	c.journalCorrupt = true
	rep, e := c.GetCapability(context.Background(), true)
	if e != nil || rep.State != CapUnavailable || rep.ActiveVerified || len(rep.Reasons) != 1 || rep.Reasons[0] != recoveryJournal {
		t.Fatal(e, rep)
	}
}
