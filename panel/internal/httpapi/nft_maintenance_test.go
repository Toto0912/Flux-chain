package httpapi

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/session"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/testkit"
)

func TestKernelReadbackCacheExpiry(t *testing.T) {
	current := session.Info{Session: wire.Session{NodeID: 12, ID: "s"}, Active: true}
	app := &App{managed: true, info: func(id int64) (session.Info, bool) { return current, true }}
	auth, _ := testkit.Sample()
	s := auth.Scope
	s.Object.Site.NodeID = 12
	s.Object.Engine = "nftables"
	s.Object.Protocol = "tcp+udp"
	cut := millis() + 600001
	for rev := int64(1); rev < 5; rev++ {
		k := wire.KernelPair{Digest: "digest", Items: [2]wire.KernelRef{{ResourceID: fmt.Sprintf("fwd-1-tcp-g%d", rev), Token: 21}, {ResourceID: fmt.Sprintf("fwd-1-udp-g%d", rev), Token: 22}}}
		s.Object.Generation = rev
		s.Object.ResourceID = k.Items[0].ResourceID
		s.Object.Token = k.Token()
		s.ConfigDigest = (wire.Bundle{Kernel: &k}).Digest()
		if !k.Matches(s) {
			t.Fatal("invalid")
		}
		now := millis()
		app.kernelReadback("s", s, &wire.KernelRead{Pair: k, LeaseUntil: now + 90000, ObservedAt: now}, rev, now+100000)
		app.leases.changed()
		if rev == 4 {
			app.leases.notes.Range(func(key, value any) bool {
				note := value.(leaseNote)
				if note.Applied == 4 {
					note.Seen = cut - 3000
				} else {
					note.Seen = cut - 601000
				}
				app.leases.notes.Store(key, note)
				return true
			})
			app.leases.expireNotes(cut)
		}
		n := 0
		app.leases.notes.Range(func(_, v any) bool {
			if rev == 4 && v.(leaseNote).Applied != rev {
				t.Fatal("stale readback was retained")
			}
			n++
			return true
		})
		t.Logf("generation=%d notes=%d", rev, n)
		if (rev < 4 && n != int(rev*2)) || (rev == 4 && n != 2) {
			t.Fatal("cache size changed")
		}
	}
}

func TestDrainSwitchBudget(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), switchToGostBudget+10*time.Second)
	defer cancel()
	short, end := context.WithTimeout(ctx, 20*time.Second)
	defer end()
	if !canStartDrain(ctx) || canStartDrain(short) || !canStartDrain(context.Background()) {
		t.Error("unexpected switch budget")
	}
	cancel()
	if canStartDrain(ctx) {
		t.Fatal("started another switch after cancellation")
	}
}

func TestNodeDrainBackoff(t *testing.T) {
	var p drainProgress
	start := time.Now()
	at := start
	for i, want := range []time.Duration{2, 4, 8, 16, 30, 30, 30, 30, 30, 30, 30} {
		p.wait(3, "出口离线", at)
		if p.next.Sub(at) != want*time.Second || p.attention != (at.Sub(start) >= 3*time.Minute) {
			t.Fatalf("pass %d after %s: %+v", i+1, at.Sub(start), p)
		}
		at = p.next
	}
	if !p.attention {
		t.Fatal("persistent issue was not surfaced")
	}
	p.wait(2, "原操作待核实", at)
	if p.attention || p.delay != nodeDrainPeriod || !p.since.Equal(at) {
		t.Fatal("progress must reset the warning and delay")
	}
}
