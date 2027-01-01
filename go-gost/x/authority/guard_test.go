package authority

import (
	"context"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/testkit"
	"github.com/go-gost/x/meter"
	"sync/atomic"
	"testing"
	"time"
)

func TestProtectionDeadline(t *testing.T) {
	for _, issue := range []string{"control", "queue", "transaction", "disk", "healthy", "idle", "neighbor"} {
		t.Run(issue, func(t *testing.T) {
			m, opt, a, w, engine := setup(t)
			var now atomic.Int64
			now.Store(testkit.At + 5)
			m.Clock = now.Load
			u := a.Permit.UserID
			w.UserBalance.RemainingBytes = 4 << 30
			w.GrantBalances[0].RemainingBytes = 2 << 30
			w.SnapshotID = w.Sum()
			a.Permit.SnapshotID = w.SnapshotID
			testkit.Sign(&a, "release")
			pt := a.Meters[0]
			k := pt.Stream
			dir := t.TempDir()
			book, e := meter.Open(dir, k.Site, true)
			if e != nil {
				t.Fatal(e)
			}
			must := func(e error) {
				if e != nil {
					t.Fatal(e)
				}
			}
			terms, e := meter.FromWallet(pt, a.Price, a.Scope.PolicyEpoch, w)
			must(e)
			must(book.Register(pt, terms, wire.Position{}, testkit.At))
			must(book.Begin(k, wire.Position{}, testkit.At))
			var estimates int
			g := &Guard{Manager: m, Book: book, Sample: func(at int64) error { estimates++; return nil }}
			m.Guard = g
			ready(t, m, a)
			accepted, e := m.apply("one", a, w, true)
			must(e)
			due := testkit.At + 5000
			now.Store(due)
			if issue == "neighbor" {
				g.Sample = func(int64) error {
					return &meter.Unverified{Resources: map[string]bool{"neighbor": true}, Cause: meter.ErrUnknown}
				}
				m.Disconnect("one")
				g.Check()
				if _, ok := m.Live(a.Scope, false); !ok || engine.stops > 0 {
					t.Fatal("one failed counter stopped unrelated traffic")
				}
				must(book.Close())
				return
			}
			if issue != "idle" {
				if bad := book.Sample(meter.Read{Stream: k, At: due, DueAt: due, Physical: wire.Position{D: 140 << 20}}); len(bad) != 0 {
					t.Fatal(bad)
				}
			}
			trouble := make(chan meter.Due, 2)
			release := make(chan struct{})
			done := make(chan struct{}, 2)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			d := meter.Delivery{Book: book, Workers: 1, Fits: func(wire.Settlement) bool { return true }, Now: func() time.Time { return time.UnixMilli(now.Load()) },
				Trouble:   func(v meter.Due, e error) { g.Trouble(v, e); trouble <- v },
				Confirmed: func(wire.SettlementACK) { done <- struct{}{} },
				BeforeConfirm: func(wire.SettlementACK) {
					if issue == "disk" {
						<-release
					}
				},
				Send: func(ctx context.Context, s wire.Settlement) (wire.SettlementACK, error) {
					if issue == "transaction" {
						return wire.SettlementACK{}, wire.ErrReconcile
					}
					if issue == "queue" {
						<-release
					}
					cost, e := s.Cost()
					return s.ACK(cost), e
				}}
			checked := func() {
				select {
				case x := <-trouble:
					if x.At != due {
						t.Fatal(x)
					}
				case <-time.After(3 * time.Second):
					t.Fatal("protection missing")
				}
			}
			if issue == "control" {
				m.Disconnect("one")
			} else {
				d.Tick(ctx, time.UnixMilli(due))
				if issue == "transaction" {
					checked()
				}
				if issue == "queue" || issue == "disk" {
					now.Store(due + 4999)
					d.Tick(ctx, time.UnixMilli(now.Load()))
					if _, ok := m.Protection(u); ok {
						t.Fatal("early")
					}
					now.Store(due + 5000)
					d.Tick(ctx, time.UnixMilli(now.Load()))
					checked()
				}
			}
			g.Check()
			p, ok := m.Protection(u)
			if issue == "healthy" || issue == "idle" {
				if issue == "healthy" {
					select {
					case <-done:
					case <-time.After(5 * time.Second):
						t.Fatal("missing ACK")
					}
				}
				if len(book.Due()) != 0 || engine.stops != 0 || ok || estimates != 0 {
					t.Fatal("healthy burst or idle blocked", p, engine.stops, estimates)
				}
				must(book.Close())
				return
			}
			if !ok || p.Initial != 140<<20 || estimates != 1 || engine.stops != 1 || p.Since != now.Load() {
				t.Fatalf("due=%d flag=%+v estimates=%d stops=%d", due, p, estimates, engine.stops)
			}
			reports := 0
			g.Notify = func() { reports++ }
			for i := 0; i < 100; i++ {
				g.Confirmed(wire.SettlementACK{Stream: k})
			}
			if reports != 0 {
				t.Error("each ACK requested a full inventory")
			}
			g.reportRecovery()
			g.reportRecovery()
			if reports != 1 {
				t.Fatal("lost or repeated recovery report", reports)
			}
			g.Notify = nil
			r, _ := m.Live(a.Scope, false)
			if r.ProtectedUntil != accepted.AppliedUntil || !r.Stopped {
				t.Fatal(r)
			}
			if issue == "control" {
				must(m.Session("one", opt.Site))
				ready(t, m, a)
			}
			now.Add(1800000)
			a.Permit.IssuedAt = now.Load()
			a.Permit.ValidUntil = now.Load() + 21600000
			a.Permit.AuthorityRev++
			testkit.Sign(&a, "refreshed")
			if _, e = m.apply("one", a, w, true); e == nil {
				t.Fatal("extended while outstanding")
			}
			req := wire.SyncAuthority{Site: opt.Site, Page: wire.Part{Full: true, Complete: true, Part: 1, Parts: 1, BatchID: "after-charge", SyncRev: a.Permit.AuthorityRev}, Items: []wire.Authority{a}, Wallet: &w}
			before := engine.reads
			res, e := m.Sync("one", req)
			if engine.reads != before {
				t.Error("stale wallet caused a redundant resource read")
			}
			must(e)
			if !res.Complete || len(res.Items) != 1 || res.Items[0].Result != "UNCONFIRMED" || res.Items[0].Reason != "wallet_obsolete" || engine.starts != 1 {
				t.Fatal("stale wallet must request replacement without a new start", res)
			}

			if issue == "transaction" || issue == "control" {
				must(book.Close())
				other, e := meter.Open(dir, k.Site, false)
				must(e)
				if len(other.Due()) != 1 || other.Due()[0].At != due {
					t.Fatal("oldest due changed")
				}
				q, e := other.Quota(w)
				must(e)
				if q.Unconfirmed != 140<<20 {
					t.Fatal(q)
				}
				must(other.Close())
				var saved Snapshot
				must(m.disk.loadInto(&saved))
				if saved.Protected[u] != p || saved.Records[a.Scope.Key()].ProtectedUntil != accepted.AppliedUntil {
					t.Fatal("not durable")
				}
				return
			}
			close(release)
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Fatal("ACK")
			}
			if _, e = m.apply("one", a, w, true); e == nil {
				t.Fatal("stale wallet released")
			}
			v, _ := book.State(k)
			w.Cursors[0] = v.Cursor
			w.UserBalance.BalanceRev++
			w.GrantBalances[0].BalanceRev++
			w.UserBalance.RemainingBytes -= 140 << 20
			w.GrantBalances[0].RemainingBytes -= 140 << 20
			w.SnapshotID = w.Sum()
			a.Permit.SnapshotID = w.SnapshotID
			testkit.Sign(&a, "confirmed")
			_, e = m.apply("one", a, w, true)
			must(e)
			if _, ok = m.Protection(u); ok || engine.starts != 2 {
				t.Fatal("fresh approval required")
			}
			now.Store(a.Permit.ValidUntil)
			m.CheckExpiry()
			now.Add(-180000)
			if _, live := m.Live(a.Scope, false); live {
				t.Fatal("rolled back expiry")
			}
			must(book.Close())
		})
	}
}

type registeringAdapter struct {
	*fakeEngine
	check func()
}

func (d *registeringAdapter) Install(a wire.Authority, w wire.Wallet, until int64, check func() bool) (string, error) {
	if d.check != nil {
		d.check()
	}
	return d.fakeEngine.Install(a, w, until, check)
}

// Exercise a protection tick between registration and the installation
// receipt. This is a normal window when adding a second forwarding rule.
func TestNewStreamDuringProtectionCheck(t *testing.T) {
	m, _, a, w, engine := setup(t)
	b, err := meter.Open(t.TempDir(), a.Scope.Object.Site, true)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	g := &Guard{Manager: m, Book: b}
	m.Guard = g
	ready(t, m, a)
	register := func(v wire.Authority, wallet wire.Wallet) {
		r := v.Meters[0]
		terms, e := meter.FromWallet(r, v.Price, v.Scope.PolicyEpoch, wallet)
		if e != nil {
			t.Fatal(e)
		}
		if e = b.Register(r, terms, wire.Position{}, testkit.At); e != nil {
			t.Fatal(e)
		}
		if e = b.Begin(r.Stream, wire.Position{}, testkit.At); e != nil {
			t.Fatal(e)
		}
	}
	register(a, w)
	if _, err = m.apply("one", a, w, true); err != nil {
		t.Fatal(err)
	}
	next := a
	next.Scope.Owner.OwnerID++
	next.Scope.Object.Port++
	next.Scope.Object.ResourceID = "other_tcp"
	z := a.Meters[0]
	z.Stream.StreamID = "other"
	z.Owner = next.Scope.Owner
	z.BindingID = "other"
	z.ResourceID = next.Scope.Object.ResourceID
	z.ServiceName = z.ResourceID
	next.Meters = []wire.Meter{z}
	w2 := w
	w2.Cursors = append(w2.Cursors, wire.Cursor{Stream: z.Stream})
	w2.SnapshotID = w2.Sum()
	next.Permit.SnapshotID = w2.SnapshotID
	testkit.Sign(&next, "second")
	m.gate.Ready = append(m.gate.Ready, z.Owner.Key())
	m.Adapter = &registeringAdapter{engine, func() {
		register(next, w2)
		if _, e := g.quota(w); e != nil {
			t.Fatal("in-flight protection check used stale wallet", e)
		}
		g.Check()
		if _, ok := m.Live(a.Scope, false); !ok || engine.stops != 0 {
			t.Fatal("existing rule stopped while adding another stream")
		}
	}}
	if _, err = m.apply("one", next, w2, true); err != nil {
		t.Fatal(err)
	}
	if _, ok := m.Live(a.Scope, false); !ok || engine.stops != 0 {
		t.Fatal("lost first rule")
	}
}

func TestRestoredRecordsRequestOnlineReapproval(t *testing.T) {
	for _, prior := range []string{"running", "held", "balance_protection"} {
		t.Run(prior, func(t *testing.T) {
			m, opt, a, w, engine := setup(t)
			ready(t, m, a)
			if _, e := m.apply("one", a, w, true); e != nil {
				t.Fatal(e)
			}
			b, e := meter.Open(t.TempDir(), opt.Site, true)
			if e != nil {
				t.Fatal(e)
			}
			defer b.Close()
			m.Guard = &Guard{Manager: m, Book: b}
			r := m.data.Records[a.Scope.Key()]
			want := "recovered"
			if prior != "running" {
				r.Stopped = true
				want = "stopped"
				if prior == "balance_protection" {
					r.StopReason = prior
					want = prior
				}
				m.data.Records[a.Scope.Key()] = r
				m.resource(a.Scope.Key())
				if e = m.persist(); e != nil {
					t.Fatal(e)
				}
			}
			for _, clean := range []bool{false, true} {
				if e = m.Restore(clean); e != nil {
					t.Fatal(e)
				}
				ev := m.Evidence()
				if len(ev.Items) != 1 || ev.Items[0].Reason != want || ev.Items[0].Available || engine.starts != 1 {
					t.Fatal("unconfirmed startup", ev.Items, engine.starts)
				}
				if _, ok := m.Live(a.Scope, true); ok {
					t.Fatal("replayed an old permit")
				}
				if _, e = m.apply("one", a, w, true); e == nil {
					t.Fatal("accepted the same permit before a new decision")
				}
			}
		})
	}
}
