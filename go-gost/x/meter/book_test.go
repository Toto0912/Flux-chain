package meter

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/testkit"
)

const at = testkit.At
const mib = 1 << 20

type harness struct {
	*testing.T
	*Book
	dir   string
	m     wire.Meter
	w     wire.Wallet
	terms Terms
}

func (h *harness) must(e error) {
	h.Helper()
	if e != nil {
		h.Fatal(e)
	}
}
func newBook(t *testing.T, engine, rate string) *harness {
	a, w := testkit.Sample()
	a.Price.Ratio = rate
	h := &harness{T: t, dir: t.TempDir(), m: a.Meters[0], w: w}
	if engine == "nftables" {
		h.m.Engine = engine
		h.m.MeterBasis = "nft_ip_bytes"
	}
	var e error
	h.terms, e = FromWallet(h.m, a.Price, 2, w)
	h.must(e)
	h.Book, e = Open(h.dir, h.m.Stream.Site, true)
	h.must(e)
	h.must(h.Register(h.m, h.terms, wire.Position{}, at))
	h.must(h.Begin(h.m.Stream, wire.Position{}, at))
	t.Cleanup(func() { h.Close() })
	return h
}
func (h *harness) restart() {
	h.Helper()
	h.must(h.Close())
	b, e := Open(h.dir, h.m.Stream.Site, false)
	h.must(e)
	h.Book = b
}
func (h *harness) read(dt int64, d, u uint64) Read {
	return Read{Stream: h.m.Stream, At: at + dt, DueAt: at + dt, Physical: wire.Position{D: d, U: u}}
}
func (h *harness) next() wire.Settlement {
	h.Helper()
	p, ok, e := h.Packet(h.m.Stream, func(wire.Settlement) bool { return true })
	h.must(e)
	if !ok {
		h.Fatal("no packet")
	}
	return p
}
func (h *harness) confirm(p wire.Settlement) {
	h.Helper()
	charge, e := p.Cost()
	h.must(e)
	h.must(h.Confirm(p.ACK(charge)))
}
func TestMeterRoundAndReplace(t *testing.T) {
	h := newBook(t, "gost", "0.5")
	for i := 1; i <= 5; i++ {
		h.must(h.Estimate(h.read(int64(i)*1000, uint64(i), uint64(i))))
		q, e := h.Quota(h.w)
		h.must(e)
		if q.Unconfirmed != 2*uint64(i/2) {
			t.Fatal(q)
		}
	}
	if f := h.Sample(h.read(5000, 5, 5)); len(f) > 0 {
		t.Fatal(f)
	}
	p := h.next()
	c, e := p.Cost()
	h.must(e)
	if c.D != 2 || c.U != 2 {
		t.Fatal(c)
	}
	h.confirm(p)
	h.must(h.Remap(h.read(7100, 5+1048577, 5), wire.Position{}))
	h.restart()
	if f := h.Sample(h.read(10000, 1048579, 0)); len(f) > 0 {
		t.Fatal(f)
	}
	p = h.next()
	c, e = p.Cost()
	h.must(e)
	if c.D != 1048578 || c.U != 0 || len(p.Samples) != 1 || p.Price.PricingRev != 1 {
		t.Fatal(c)
	}
	h.confirm(p)
	h.Sample(h.read(15000, 1048579+1048577, 1))
	h.Sample(h.read(20000, 1048579+1048577+1048579, 2))
	p = h.next()
	c, e = p.Cost()
	h.must(e)
	if c.D != 1048577 || c.U != 0 || len(p.Samples) != 2 {
		t.Fatal(c)
	}
}
func TestMeterMixed(t *testing.T) {
	h := newBook(t, "gost", "1")
	h.Sample(h.read(5000, 20*mib, 0))
	p := h.next()
	m := h.m
	m.Stream.StreamID = "nft"
	m.GrantID = 3
	m.BindingID = "nft"
	m.Engine = "nftables"
	m.MeterBasis = "nft_ip_bytes"
	w := h.w
	g := w.GrantBalances[0]
	g.Period.SubjectID = 3
	g.RemainingBytes = 500 * mib
	w.GrantBalances = append(w.GrantBalances, g)
	w.Cursors = append(w.Cursors, wire.Cursor{Stream: m.Stream})
	w.SnapshotID = w.Sum()
	terms, e := FromWallet(m, p.Price, 1, w)
	h.must(e)
	h.must(h.Register(m, terms, wire.Position{}, at))
	h.must(h.Begin(m.Stream, wire.Position{}, at))
	n := h.read(7000, 0, 70*mib)
	n.Stream = m.Stream
	if f := h.Sample(n); len(f) > 0 {
		t.Fatal(f)
	}
	h.restart()
	q, e := h.Quota(w)
	h.must(e)
	if q.Unconfirmed != 90*mib || q.Offline != 38*mib || q.User != 410*mib || q.Remaining(2, true) != 10*mib || q.Remaining(3, true) != 38*mib {
		t.Fatal(q)
	}
	if !reflect.DeepEqual(p, h.next()) || p.Deadline() != at+10000 {
		t.Fatal("mode or restart reset packet")
	}
	charge, _ := p.Cost()
	w.Cursors[0] = wire.Cursor{Stream: h.m.Stream, Seq: 1, Digest: p.Digest, Charged: charge, Raw: p.RawEnd}
	w.UserBalance.RemainingBytes -= 20 * mib
	w.GrantBalances[0].RemainingBytes -= 20 * mib
	w.UserBalance.BalanceRev++
	w.GrantBalances[0].BalanceRev++
	w.SnapshotID = w.Sum()
	h.must(h.Cover(w))
	q, e = h.Quota(w)
	h.must(e)
	if q.Unconfirmed != 90*mib || q.User != 410*mib {
		t.Fatal("snapshot released outstanding", q)
	}
	h.confirm(p)
	h.confirm(p)
	h.restart()
	q, e = h.Quota(w)
	h.must(e)
	if q.Unconfirmed != 70*mib || q.User != 410*mib {
		t.Fatal("double debit", q)
	}
	h.must(h.Cover(w))
	h.must(h.Estimate(h.read(9000, 30*mib, 0)))
	q, e = h.Quota(w)
	h.must(e)
	if q.Remaining(2, true) != 0 || q.Remaining(3, true) != 48*mib {
		t.Fatal("grant isolation", q)
	}
}
func TestMeterReplayAndStop(t *testing.T) {
	for _, engine := range []string{"gost", "nftables"} {
		for _, phase := range []string{"before-manifest", "after-manifest"} {
			t.Run(engine+"-"+phase, func(t *testing.T) {
				h := newBook(t, engine, "1")
				for i, n := range []uint64{8, 10, 14} {
					r := h.read(int64(i+1)*5000, n*mib, uint64(i))
					r.UncertaintyMS = int64(i)
					if f := h.Sample(r); len(f) != 0 {
						t.Fatal(f)
					}
				}
				p := h.next()
				h.journal.hook = func(op string) error {
					if op == phase {
						return os.ErrClosed
					}
					return nil
				}
				if !errors.Is(h.Compact(), os.ErrClosed) {
					t.Fatal("no interruption")
				}
				h.restart()
				if !reflect.DeepEqual(h.next(), p) {
					t.Fatal("packet content changed")
				}
				h.must(h.Seal(h.read(16000, 14*mib, 2), true, "delete", "stopped"))
				h.journal.hook = func(string) error { return os.ErrClosed }
				charge, _ := p.Cost()
				if h.Confirm(p.ACK(charge)) == nil {
					t.Fatal("ack before fsync")
				}
				h.restart()
				if !reflect.DeepEqual(h.next(), p) {
					t.Fatal("lost pending")
				}
				a := p.ACK(charge)
				a.Digest = "bad"
				if h.Confirm(a) == nil {
					t.Fatal("bad ack")
				}
				h.confirm(p)
				last := h.next()
				if !last.StreamFinal || last.RawEnd != p.RawEnd || last.RawStart != last.RawEnd || last.Seq != 2 {
					t.Fatal("empty end", last.Seq)
				}
				h.restart()
				if h.next().Digest != last.Digest {
					t.Fatal("lost final ack")
				}
				h.confirm(last)
				h.restart()
				if len(h.Due()) != 0 || h.Begin(h.m.Stream, wire.Position{}, at+18000) == nil {
					t.Fatal("resurrection")
				}
			})
		}
	}
}
func TestMeterStorageAndGap(t *testing.T) {
	h := newBook(t, "gost", "1")
	h.Sample(h.read(5000, 1, 2))
	h.journal.space = func(string) (uint64, error) { return 1024, nil }
	if len(h.Sample(h.read(10000, 3, 4))) == 0 || !errors.Is(h.Health(h.m.Stream), ErrWater) {
		t.Fatal("storage not protected")
	}
	h.must(h.Seal(h.read(10200, 3, 4), false, "", ""))
	h.restart()
	p := h.next()
	if len(p.Samples) != 2 || p.RawEnd.D != 3 || p.RawEnd.U != 4 {
		t.Fatal("lost last read")
	}
	_, e := h.Missing(h.m.Stream, "unknown interval", "checkpoint", "", false)
	h.must(e)
	g, e := h.Missing(h.m.Stream, "unknown interval", "checkpoint", "lost", true)
	h.must(e)
	h.restart()
	s, _ := h.State(h.m.Stream)
	if s.Gap == nil || *s.Gap != g || h.Seal(h.read(15000, 3, 4), true, "stop", "tail") == nil {
		t.Fatal("filled gap")
	}
	h.confirm(p)
	h.must(h.Compact())
	h.restart()
	if h.Health(h.m.Stream) == nil {
		t.Fatal("gap erased")
	}
	h.must(h.Close())
	h.must(os.WriteFile(filepath.Join(h.dir, indexFile), []byte("incomplete"), 0600))
	if _, e = Open(h.dir, h.m.Stream.Site, true); e == nil {
		t.Fatal("fell back to stale checkpoint")
	}
}
func TestMeterPriceOrder(t *testing.T) {
	for _, engine := range []string{"gost", "nftables"} {
		for _, first := range []bool{true, false} {
			h := newBook(t, engine, "0.5")
			change := wire.PriceChange{Stream: h.m.Stream, BindingID: h.m.BindingID, CommandID: "price", Previous: 1, PricingRev: 2, Ratio: "1.5", FlowMode: 1}
			r := h.read(2200, 2, 4)
			var expected wire.PricePoint
			var e error
			if first {
				expected, e = h.ChangePrice(r, change)
				h.must(e)
				h.restart()
			}
			d, e := h.Drain(h.read(2600, 3, 5), "drain")
			h.must(e)
			h.restart()
			prev, e := h.ChangePrice(h.read(2900, 4, 7), change)
			if first && (e != nil || prev != expected || d.PricingRev != 2) || !first && (!errors.Is(e, ErrDraining) || d.PricingRev != 1) {
				t.Fatal("wrong order", e)
			}
			h.must(h.Seal(h.read(4500, 8, 12), true, "retire", "done"))
			h.restart()
			for len(h.Due()) != 0 {
				p := h.next()
				h.confirm(p)
			}
			s, _ := h.State(h.m.Stream)
			if first && s.Cursor.Charged != (wire.Position{D: 10, U: 14}) || !first && s.Cursor.Charged != (wire.Position{D: 4, U: 6}) {
				t.Fatal(s.Cursor)
			}
		}
	}
}

func TestTerminalCursorNeedsAckAndCoverage(t *testing.T) {
	for _, engine := range []string{"gost", "nftables"} {
		h := newBook(t, engine, "1")
		h.must(h.Seal(h.read(5000, 45, 72), true, "delete", "stopped"))
		var total wire.Position
		w := h.w
		for {
			p := h.next()
			charge, e := p.Cost()
			h.must(e)
			total, e = total.Plus(charge)
			h.must(e)
			if !p.StreamFinal {
				h.confirm(p)
				continue
			}
			w.Cursors[0] = wire.Cursor{Stream: h.m.Stream, Seq: p.Seq, Digest: p.Digest, Raw: p.RawEnd, Charged: total, Final: true}
			w.SnapshotID = w.Sum()
			if h.FinalCovered(w) {
				t.Fatal("ACK still in flight")
			}
			h.confirm(p)
			break
		}
		if h.FinalCovered(w) {
			t.Fatal("not covered yet")
		}
		h.must(h.Cover(w))
		if !h.FinalCovered(w) {
			t.Fatal("coverage missing")
		}
		h.restart()
		if !h.FinalCovered(w) {
			t.Fatal("coverage not durable")
		}
		live := h.m
		live.Stream.StreamID += "-live"
		live.ResourceID += "-live"
		live.BindingID += "-live"
		h.must(h.Register(live, h.terms, wire.Position{}, at+6000))
		h.must(h.Begin(live.Stream, wire.Position{}, at+6000))
		w.Cursors = []wire.Cursor{{Stream: live.Stream}}
		w.SnapshotID = w.Sum()
		h.must(h.Cover(w))
		if !h.CaughtUp(w, at+6000) {
			t.Fatal("covered final cursor prevented recovery", engine)
		}
		w.Cursors = nil
		w.SnapshotID = w.Sum()
		if h.CaughtUp(w, at+6000) {
			t.Fatal("missing live cursor was accepted")
		}

	}
}

func TestObsoleteFileCleanupRetry(t *testing.T) {
	h := newBook(t, "gost", "1")
	h.must(h.Compact())
	h.journal.hook = func(op string) error {
		if op == "cleanup" {
			return os.ErrPermission
		}
		return nil
	}
	h.must(h.Compact())
	old := h.journal.file(h.journal.Generation-2, "wal")
	if _, err := os.Stat(old); err != nil {
		t.Fatal(err)
	}
	if v := h.Sample(h.read(5000, 45, 72)); len(v) > 0 {
		t.Fatal(v)
	}
	h.journal.hook = nil
	h.must(h.Compact())
	if _, err := os.Stat(old); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	h.restart()
	if h.next().RawEnd.Total() != 117 {
		t.Fatal("lost sample")
	}
}
func TestPartialMeterFrameIsPreserved(t *testing.T) {
	h := newBook(t, "gost", "1")
	name := h.journal.file(h.journal.Generation, "wal")
	h.must(h.Close())
	f, e := os.OpenFile(name, os.O_WRONLY|os.O_APPEND, 0600)
	h.must(e)
	_, e = f.WriteString("incomplete")
	h.must(e)
	h.must(f.Close())
	before, e := os.ReadFile(name)
	h.must(e)
	_, e = Open(h.dir, h.m.Stream.Site, false)
	if !errors.Is(e, ErrUnknown) || e == ErrUnknown {
		t.Fatal(e)
	}
	after, e := os.ReadFile(name)
	h.must(e)
	if !reflect.DeepEqual(before, after) {
		t.Fatal("changed evidence")
	}
}
