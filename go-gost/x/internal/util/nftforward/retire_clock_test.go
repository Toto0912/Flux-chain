package nftforward

import (
	"context"
	"errors"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/testkit"
	"github.com/go-gost/x/meter"
	"path/filepath"
	"testing"
)

func TestPreparedPairRetireTime(t *testing.T) {
	for _, mode := range []string{"new", "retry", "measured", "later"} {
		t.Run(mode, func(t *testing.T) {
			c := NewCoordinator(newMockBackend(), NewJournalStore(filepath.Join(t.TempDir(), "state.json")), nil)
			defer c.Stop()
			a, w := testkit.Sample()
			s := a.Scope
			s.Object.Site.InstanceID = c.state.InstanceID
			s.Object.Site.NodeID = 1
			s.Owner.OwnerID = 1
			s.Object.Engine = "nftables"
			s.Object.Role = "forward"
			s.Object.Generation = 1
			s.Object.Protocol = "tcp+udp"
			s.PolicyEpoch = 1
			now := int64(testkit.At - 50)
			c.MeasureWith(func() (int64, int64) { return now, 0 })
			b, e := meter.Open(t.TempDir(), s.Object.Site, true)
			if e != nil {
				t.Fatal(e)
			}
			defer b.Close()
			if e = c.AttachLedger(b); e != nil {
				t.Fatal(e)
			}
			var ms []wire.Meter
			var items []PlanItem
			for _, proto := range []string{"tcp", "udp"} {
				v := stage1Item("fwd-1-" + proto + "-g1")
				v.Transport = proto
				v.ServiceName = "1_7_2_" + proto
				v.BindingID = "clock-test"
				v.Paused = true
				items = append(items, v)
				m := a.Meters[0]
				m.Stream.Site = s.Object.Site
				m.Stream.StreamID = "s-" + proto
				m.Stream.MeterEpoch = v.MeterEpoch
				m.Owner = s.Owner
				m.ResourceID = v.ResourceID
				m.Generation = 1
				m.ServiceName = v.ServiceName
				m.BindingID = v.BindingID
				m.Engine = s.Object.Engine
				m.MeterBasis = "nft_ip_bytes"
				if !m.Valid() {
					t.Fatalf("invalid meter %v", m)
				}
				ms = append(ms, m)
			}
			req := stage1Req("trial", "prepare", 1, items[0])
			req.Items = items
			result := c.PreparePlan(context.Background(), req)
			if !result.Success {
				t.Fatalf("prepare %v %s", result.FailureCode, result.Message)
			}
			k := wire.KernelPair{Digest: wire.KernelDigest(items)}
			for i, v := range items {
				k.Items[i] = wire.KernelRef{ResourceID: v.ResourceID, Token: c.state.Items[v.ResourceID].Token}
			}
			s.Object.Token = k.Token()
			s.Object.ResourceID = k.Items[0].ResourceID
			bundle := wire.Bundle{Kernel: &k}
			s.ConfigDigest = bundle.Digest()
			prep := wire.ResourceCommand{Scope: s, Bundle: &bundle, Meters: ms}
			x := wire.ResourceCommand{Scope: s, Origin: &wire.MeterOrigin{Price: a.Price, User: w.UserBalance.Period, Grant: w.GrantBalances[0].Period, At: testkit.At}}
			x.Step.Action = "retire"
			x.Step.CommandID = "retire-paused"

			if mode == "later" {
				now = testkit.At + 50
			}
			if mode == "retry" || mode == "measured" {
				// A previous attempt may have persisted the registration before stopping.
				terms := meter.Terms{User: x.Origin.User, Grant: x.Origin.Grant, Price: x.Origin.Price, PolicyEpoch: s.PolicyEpoch, Restricted: true}
				if e = b.Register(ms[0], terms, ms[0].Origin, testkit.At); e != nil {
					t.Fatal(e)
				}
				if mode == "measured" {
					if e = b.Begin(ms[0].Stream, ms[0].Origin, testkit.At); e != nil {
						t.Fatal(e)
					}
					r := meter.Read{Stream: ms[0].Stream, At: testkit.At + 30, Physical: wire.Position{U: 8, D: 16}}
					if e = b.Seal(r, false, "", ""); e != nil {
						t.Fatal(e)
					}
					if _, e = c.ControlPair(x, prep); !errors.Is(e, wire.ErrInvalid) {
						t.Fatalf("regressing time accepted on used meter: %v", e)
					}
					v, _ := b.State(ms[0].Stream)
					if v.Ended || v.Pending != 1 || v.Raw != r.Physical {
						t.Fatal(v)
					}
					return
				}
			}
			if _, e = c.ControlPair(x, prep); !errors.Is(e, wire.ErrReconcile) {
				t.Fatalf("expected pending final ACKs, got %v", e)
			}
			for i, m := range ms {
				v, ok := b.State(m.Stream)
				if !ok || !v.Ended || v.Stop == nil || v.Stop.StoppedAt != max(now, int64(testkit.At)) || v.Cursor.Final || v.Raw != m.Origin {
					t.Fatal(v)
				}
				p, ok, e := b.Packet(m.Stream, func(wire.Settlement) bool { return true })
				if !ok || e != nil || !p.StreamFinal || len(p.Samples) != 0 {
					t.Fatal("missing or changed final", e)
				}
				cost, e := p.Cost()
				if e != nil || cost.Total() != 0 {
					t.Fatalf("unexpected charge %v: %v", cost, e)
				}
				if e = b.Confirm(p.ACK(cost)); e != nil {
					t.Fatal(e)
				}
				if i == 0 {
					if _, e = c.ControlPair(x, prep); !errors.Is(e, wire.ErrReconcile) {
						t.Fatalf("released with one missing ACK: %v", e)
					}
				}
			}
			if _, e = c.ControlPair(x, prep); e != nil {
				t.Fatal(e)
			}
		})
	}
}
