package meter

import (
	"errors"
	"os"
	"reflect"
	"testing"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func (h *harness) replacement(tick int64) {
	h.Helper()
	h.must(h.Seal(h.read(tick, 100, 25), false, "", ""))
	h.must(h.RebaseClosed(h.read(tick+1, 0, 0)))
	h.must(h.RebaseClosed(h.read(tick+1, 0, 0)))
	h.must(h.Begin(h.m.Stream, wire.Position{}, at+tick+2))
}

func (h *harness) matchingWallet() wire.Wallet {
	w := h.w
	w.Cursors = []wire.Cursor{h.Streams[h.m.Stream.Key()].Cursor}
	w.SnapshotID = w.Sum()
	return w
}

func TestHistoryRequiresWalletAndDurableACK(t *testing.T) {
	h := newBook(t, "nftables", "1")
	key := h.m.Stream.Key()
	for i := int64(1); i <= 4; i++ {
		h.replacement(i * 1000)
	}
	p := h.next()
	w := h.matchingWallet()
	charged, err := p.Cost()
	h.must(err)
	w.Cursors[0] = wire.Cursor{Stream: p.Meter.Stream, Raw: p.RawEnd, Seq: p.Seq, Digest: p.Digest, Charged: charged}
	w.SnapshotID = w.Sum()
	h.must(h.Cover(w))
	h.must(h.Compact())
	if st := h.History(); st.Origins != 4 || st.WaitingACK != 4 || !reflect.DeepEqual(p, h.next()) {
		t.Fatal("wallet replaced missing ACK")
	}
	h.confirm(p)
	_, _, err = h.Usage(w)
	h.must(err)
	h.must(h.Compact())
	if st := h.History(); st.Origins != 4 || st.WaitingWallet != 4 {
		t.Fatal("read-only query approved trimming")
	}
	h.must(h.Cover(w))
	h.replacement(5000)
	tail := h.next()
	h.must(h.Compact())
	if st := h.History(); st.Origins != 3 || st.UnverifiedOrigins != 1 {
		t.Fatal(st)
	}
	h.restart()
	if h.History().UnverifiedOrigins != 3 || !reflect.DeepEqual(tail, h.next()) {
		t.Fatal("lost packet or trusted stale mark")
	}
	h.confirm(tail)
	h.must(h.Cover(h.matchingWallet()))
	h.must(h.Compact())
	v := h.Streams[key]
	if len(v.Origins) != 2 || v.Origins[0].Raw != p.RawEnd || v.Cursor.Raw != (wire.Position{D: 500, U: 125}) {
		t.Fatal(v.Origins, v.Cursor)
	}
}

func TestHistoryCheckpointBoundary(t *testing.T) {
	for _, phase := range []string{"before-manifest", "after-manifest", "gap", "low-space"} {
		t.Run(phase, func(t *testing.T) {
			h := newBook(t, "nftables", "1")
			for i := int64(1); i <= 4; i++ {
				h.replacement(i * 1000)
			}
			h.confirm(h.next())
			h.must(h.Cover(h.matchingWallet()))
			want := 4
			switch phase {
			case "gap":
				_, e := h.Missing(h.m.Stream, "lost counters", "checkpoint", "", false)
				h.must(e)
				h.must(h.Compact())
				if st := h.History(); st.WaitingRecovery != 4 || st.WaitingACK+st.WaitingWallet != 0 {
					t.Fatal(st)
				}
			case "low-space":
				h.journal.space = func(string) (uint64, error) { return 1, nil }
				if !errors.Is(h.Compact(), ErrWater) {
					t.Fatal("accepted low space")
				}
			default:
				h.journal.hook = func(s string) error {
					if s == phase {
						return os.ErrPermission
					}
					return nil
				}
				if !errors.Is(h.Compact(), os.ErrPermission) {
					t.Fatal("hook")
				}
				if phase == "after-manifest" {
					want = 2
				}
			}
			last := h.Reference()
			if h.History().Origins != want {
				t.Fatal("wrong live generation")
			}
			h.restart()
			if h.History().Origins != want || last != h.Reference() || h.Streams[h.m.Stream.Key()].Cursor.Raw != (wire.Position{D: 400, U: 100}) {
				t.Fatal("wrong restored generation")
			}
		})
	}
}

func TestRatePrefixPreservesOutstandingPackets(t *testing.T) {
	for _, engine := range []string{"gost", "nftables"} {
		t.Run(engine, func(t *testing.T) {
			h := newBook(t, engine, "0.5")
			k := h.m.Stream.Key()
			terms := h.terms
			for i := 1; i <= 5; i++ {
				terms.PolicyEpoch++
				h.must(h.Renew(h.read(int64(i)*1000, 0, 0), terms))
			}
			h.must(h.Sample(h.read(6000, 120, 180))[h.m.Stream])
			sent := h.next()
			change := wire.PriceChange{Stream: h.m.Stream, BindingID: h.m.BindingID, CommandID: "price", Previous: 1, PricingRev: 2, Ratio: "1.5", FlowMode: 1}
			cut, err := h.ChangePrice(h.read(7000, 120, 180), change)
			h.must(err)
			h.must(h.Sample(h.read(8000, 246, 306))[h.m.Stream])
			_, err = h.Drain(h.read(9000, 246, 306), "drain")
			h.must(err)
			before, quota, err := h.Usage(h.w)
			h.must(err)
			pre := h.Streams[k]
			h.journal.hook = func(s string) error {
				if s == "before-manifest" {
					return os.ErrPermission
				}
				return nil
			}
			if !errors.Is(h.Compact(), os.ErrPermission) || len(pre.Rates) != 7 || pre.Buckets[0].Terms != 5 || pre.Pending[0].Terms != 5 {
				t.Fatal("edited live rate index before commit")
			}
			h.journal.hook = nil
			h.must(h.Compact())
			if h.Streams[k].Pending[0].Terms != 0 || h.Streams[k].Buckets[1].Terms != 1 {
				t.Fatal("old live references")
			}
			h.restart()
			v := h.Streams[k]
			if len(v.Rates) != 2 || v.Buckets[0].Terms != 0 || v.Pending[1].Terms != 1 || !reflect.DeepEqual(h.next(), sent) {
				t.Fatal("cut moved an outstanding packet")
			}
			u, q, e := h.Usage(h.w)
			h.must(e)
			if !reflect.DeepEqual(before, u) || !reflect.DeepEqual(quota, q) {
				t.Fatal("usage changed")
			}
			h.confirm(sent)
			h.must(h.Compact())
			h.restart()
			h.confirm(sent)
			next := h.next()
			if next.Price.PricingRev != 2 || next.RawStart != sent.RawEnd {
				t.Fatal(next)
			}
			h.confirm(next)
			h.must(h.Compact())
			h.restart()
			v = h.Streams[k]
			if len(v.Rates) != 1 || len(v.Confirmed) != 2 || v.Cursor.Charged != (wire.Position{D: 249, U: 279}) {
				t.Fatal(v.Cursor, v.Rates, v.Confirmed)
			}
			repeated, e := h.ChangePrice(h.read(10000, 246, 306), change)
			if e != nil || repeated != cut {
				t.Fatal("price evidence lost", e)
			}
			change.Ratio = "2"
			if _, e = h.ChangePrice(h.read(11000, 246, 306), change); !errors.Is(e, wire.ErrReconcile) {
				t.Fatal("conflict lost", e)
			}
		})
	}
}

func TestInvalidHistoryCannotReplaceCheckpoint(t *testing.T) {
	h := newBook(t, "nftables", "1")
	h.must(h.Sample(h.read(1000, 10, 12))[h.m.Stream])
	frozen := h.next()
	h.must(h.Compact())
	last := h.Reference()
	h.Streams[h.m.Stream.Key()].Buckets[0].Terms++
	if !errors.Is(h.Compact(), ErrUnknown) || h.Reference() != last {
		t.Fatal("inconsistent bucket replaced the last verified copy")
	}
	h.restart()
	if !reflect.DeepEqual(frozen, h.next()) {
		t.Fatal("lost packet")
	}
}

func TestHistoryCutLimitedToObservedPoints(t *testing.T) {
	h := newBook(t, "nftables", "1")
	for i := int64(1); i <= 4; i++ {
		h.replacement(i * 1000)
	}
	h.confirm(h.next())
	w := h.matchingWallet()
	h.journal.hook = func(step string) error {
		if step == "before-append" {
			return os.ErrPermission
		}
		return nil
	}
	if !errors.Is(h.Cover(w), os.ErrPermission) {
		t.Fatal("coverage write unexpectedly succeeded")
	}
	h.journal.hook = nil
	h.must(h.Compact())
	if h.History().UnverifiedOrigins != 4 {
		t.Fatal("failed coverage marked origins")
	}
	h.must(h.Cover(w))
	// No new charge. This resume still records a new physical origin.
	h.must(h.Seal(h.read(5100, 0, 0), false, "", ""))
	h.must(h.Begin(h.m.Stream, wire.Position{D: 23}, at+5200))
	h.must(h.Compact())
	if s := h.History(); s.UnverifiedOrigins != 1 || s.Origins != 3 {
		t.Fatal(s)
	}
	h.must(h.Cover(w))
	h.must(h.Compact())
	if s := h.History(); s.Origins != 2 || s.UnverifiedOrigins != 0 {
		t.Fatal(s)
	}
}

func TestClosedRebasePreservesPeriodAndResume(t *testing.T) {
	h := newBook(t, "nftables", "1")
	key := h.m.Stream.Key()
	h.must(h.Seal(h.read(2000, 100, 25), false, "", ""))
	previous := h.next()
	h.confirm(previous)
	h.must(h.RebaseClosed(h.read(5000, 0, 0)))
	h.restart() // replay the replacement from the WAL
	if st := h.History(); st.WaitingRecovery != 0 || st.WaitingWallet != 1 {
		t.Fatal(st)
	}
	h.must(h.Cover(h.matchingWallet()))
	v := h.Streams[key]
	if v.At != at+5000 || v.Running || v.Raw != previous.RawEnd || v.Cursor.Raw != previous.RawEnd ||
		len(v.Pending) != 0 || v.Terms != h.terms || h.History().UnverifiedOrigins != 0 {
		t.Fatal(v)
	}
	// Simulate a compacted checkpoint written by an older version.
	v.At = at + 2000
	h.must(h.Compact())
	h.restart()
	h.must(h.Cover(h.matchingWallet()))
	if st := h.History(); st.Origins != 1 || st.UnverifiedOrigins != 0 || h.Streams[key].At != at+5000 {
		t.Fatal(st)
	}

	begin := h.read(6000, 0, 0)
	begin.UncertaintyMS = 4
	h.must(h.BeginReading(begin))
	terms := h.terms
	terms.User.PeriodID = at + 7000
	terms.User.NextResetAt = 0
	terms.User.CutPosition = wire.Position{D: 110, U: 28}
	h.must(h.Renew(h.read(7000, 10, 3), terms))
	h.must(h.Seal(h.read(8000, 17, 5), true, "retire", "closed"))
	first := h.next()
	if !first.UserPeriod.Same(h.terms.User) || first.RawStart != previous.RawEnd || first.RawEnd != terms.User.CutPosition ||
		len(first.Samples) != 1 || first.Samples[0].StartAt != begin.At || first.Samples[0].EndAt != at+7000 ||
		first.Samples[0].UncertaintyMS != 4 {
		t.Fatal(first)
	}
	h.confirm(first)
	last := h.next()
	if !last.UserPeriod.Same(terms.User) || last.RawStart != first.RawEnd || !last.StreamFinal ||
		last.RawEnd != (wire.Position{D: 117, U: 30}) || len(last.Samples) != 1 || last.Samples[0].StartAt != at+7000 {
		t.Fatal(last)
	}
	h.confirm(last)
}
