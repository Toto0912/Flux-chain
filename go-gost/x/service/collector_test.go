package service

import (
	"context"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/testkit"
	"github.com/go-gost/core/observer/stats"
	"github.com/go-gost/x/meter"
	xstats "github.com/go-gost/x/observer/stats"
	"reflect"
	"testing"
)

// The handler finished before the reset. The collector was busy flushing
// other users until after it. Both sampling orders must record the same end.
func TestCloseReadingBeforeQueuedWrite(t *testing.T) {
	for _, mode := range []string{"flush", "tick-before-flush", "last-of-two"} {
		t.Run(mode, func(t *testing.T) {
			a, w := testkit.Sample()
			m := a.Meters[0]
			end := testkit.At + 5000
			w.UserBalance.Period.NextResetAt = end
			w.SnapshotID = w.Sum()
			terms, e := meter.FromWallet(m, a.Price, a.Scope.PolicyEpoch, w)
			if e != nil {
				t.Fatal(e)
			}
			book, e := meter.Open(t.TempDir(), a.Scope.Object.Site, true)
			if e != nil {
				t.Fatal(e)
			}
			defer book.Close()
			c := NewCollector(book)
			now := testkit.At
			c.Measure = func() (int64, int64) { return now, 0 }
			if e = c.Arm(m, terms, now); e != nil {
				t.Fatal(e)
			}
			makeTail := func(n int64) *TrafficTail {
				st := xstats.NewStats(false).(*xstats.Stats)
				v := &TrafficTail{name: m.ServiceName, done: make(chan struct{}), counters: st}
				if err := c.Attach(v); err != nil {
					t.Fatal(err)
				}
				st.Add(stats.KindInputBytes, n)
				return v
			}
			v := makeTail(123)
			var u *TrafficTail
			count := uint64(123)
			if mode == "last-of-two" {
				u = makeTail(56)
				count += 56
				now = end - 800
				u.captureClose()
				close(u.done)
			}
			now = end - 500
			v.captureClose()
			close(v.done)
			now = end + 76
			if mode == "tick-before-flush" {
				if bad := c.Tick(now, now, false); len(bad) > 0 {
					t.Fatal(bad)
				}
			}
			if e = v.Flush(context.Background()); e != nil {
				t.Fatal(e)
			}
			if u != nil {
				if e = u.Flush(context.Background()); e != nil {
					t.Fatal(e)
				}
			}
			s, ok, e := book.Packet(m.Stream, func(wire.Settlement) bool { return true })
			if e != nil || !ok || len(s.Samples) != 1 || s.RawEnd.D != count || s.Samples[0].EndAt != end-500 {
				t.Fatal(s, ok, e)
			}
			if v, e := book.State(m.Stream); !e || v.Running || v.At != end-500 {
				t.Fatal(v)
			}
		})
	}
}

// A live read may be followed by a cancelled admin operation. It cannot
// advance a segment or change what a pending settlement will send.
func TestClearObservationDoesNotCommit(t *testing.T) {
	a, w := testkit.Sample()
	m := a.Meters[0]
	terms, err := meter.FromWallet(m, a.Price, a.Scope.PolicyEpoch, w)
	if err != nil {
		t.Fatal(err)
	}
	book, err := meter.Open(t.TempDir(), a.Scope.Object.Site, true)
	if err != nil {
		t.Fatal(err)
	}
	defer book.Close()
	c := NewCollector(book)
	now := testkit.At
	uncertainty := int64(21)
	c.Measure = func() (int64, int64) { return now, uncertainty }
	if err = c.Arm(m, terms, now); err != nil {
		t.Fatal(err)
	}
	st := xstats.NewStats(false).(*xstats.Stats)
	tail := &TrafficTail{name: m.ServiceName, done: make(chan struct{}), counters: st}
	if err = c.Attach(tail); err != nil {
		t.Fatal(err)
	}
	st.Add(stats.KindInputBytes, 1024)
	now += 5000
	uncertainty = 4
	if bad := c.Tick(0, 0, false); len(bad) != 0 {
		t.Fatal(bad)
	}
	state, ok := book.State(m.Stream)
	if !ok || state.Raw.D != 1024 {
		t.Fatal(state)
	}
	st.Add(stats.KindInputBytes, 11)
	st.Add(stats.KindOutputBytes, 45)
	now += 800
	wrong := m
	wrong.BindingID = wire.ID()
	points := c.ClearPoints([]wire.Meter{wrong, m})
	if len(points) != 1 || points[0].UncertaintyMS != 4 || !points[0].Overlaps(now+3, now+10) || points[0].Overlaps(now+9, now+12) || points[0].BindingID != m.BindingID || points[0].At != now || points[0].Raw != (wire.Position{D: 1035, U: 45}) {
		t.Fatal(points)
	}
	if after, _ := book.State(m.Stream); !reflect.DeepEqual(after, state) {
		t.Fatal("read consumed data", after)
	}
	now += 500
	uncertainty = 8
	st.Add(stats.KindInputBytes, 17)
	tail.captureClose()
	close(tail.done)
	if err = tail.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	after, _ := book.State(m.Stream)
	if after.Raw != (wire.Position{D: 1052, U: 45}) || after.Order != state.Order+1 {
		t.Fatal(after)
	}

	packet, yes, err := book.Packet(m.Stream, func(wire.Settlement) bool { return true })
	if err != nil || !yes || len(packet.Samples) != 2 || packet.Samples[0].UncertaintyMS != 21 || packet.Samples[1].UncertaintyMS != 8 {
		t.Fatal(packet, err)
	}
}
