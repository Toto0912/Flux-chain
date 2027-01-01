package meter

import (
	"context"
	"fmt"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/testkit"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Use the production dispatch width and a single unresponsive stream.
// Wall time here is intentional. Skip disk benchmarks on CI's overlayfs.
func TestSettlementFairness(t *testing.T) {
	if testing.Short() {
		t.Skip("wall-clock dispatch test")
	}
	for _, users := range []int{1, 100} {
		t.Run(fmt.Sprintf("%d-users", users), func(t *testing.T) {
			t.Parallel()
			a, w := testkit.Sample()
			b, e := Open(t.TempDir(), a.Scope.Object.Site, true)
			if e != nil {
				t.Fatal(e)
			}
			defer b.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			terms, e := FromWallet(a.Meters[0], a.Price, 2, w)
			if e != nil {
				t.Fatal(e)
			}
			base := time.Now().UnixMilli() - 5000
			var streams []wire.StreamKey
			for i := 0; i <= 100; i++ {
				m := a.Meters[0]
				m.UserID += int64(i % users)
				terms.User.SubjectID = m.UserID
				m.GrantID += int64(i % users)
				terms.Grant.SubjectID = m.GrantID
				m.Stream.StreamID = fmt.Sprintf("stream-%03d", i)
				m.ResourceID = m.Stream.StreamID
				m.BindingID = m.Stream.StreamID
				m.ServiceName = m.Stream.StreamID
				if e = b.Register(m, terms, wire.Position{}, base); e != nil {
					t.Fatal(e)
				}
				if e = b.Begin(m.Stream, wire.Position{}, base); e != nil {
					t.Fatal(e)
				}
				streams = append(streams, m.Stream)
			}
			release := make(chan struct{})
			defer func() {
				select {
				case <-release:
				default:
					close(release)
				}
			}()
			var mu sync.Mutex
			var count, alarms atomic.Int64
			sent := map[wire.StreamKey]int64{}
			var firstAlarm atomic.Int64
			d := Delivery{Book: b, Workers: 4, Fits: func(wire.Settlement) bool { return true },
				Send: func(ctx context.Context, v wire.Settlement) (wire.SettlementACK, error) {
					if v.Meter.Stream == streams[0] {
						<-release
					} else {
						// RTT may be almost one whole scheduler tick. Free
						// slots must not wait an extra tick between sends.
						time.Sleep(80 * time.Millisecond)
					}
					mu.Lock()
					if sent[v.Meter.Stream]+1 != v.Seq {
						t.Errorf("out of order %d", v.Seq)
					}
					sent[v.Meter.Stream] = v.Seq
					mu.Unlock()
					charge, e := v.Cost()
					return v.ACK(charge), e
				},
				Trouble: func(v Due, e error) {
					if v.Stream != streams[0] {
						t.Errorf("healthy alarm %s %v", v.Stream.StreamID, e)
						return
					}
					firstAlarm.CompareAndSwap(0, time.Now().UnixMilli()-v.At)
					alarms.Add(1)
				},
				Confirmed: func(x wire.SettlementACK) {
					if x.Stream != streams[0] {
						count.Add(1)
					}
				},
			}
			go d.Run(ctx)
			start := time.Now()
			var worst time.Duration
			for round := 1; round <= 5; round++ {
				due := start.Add(time.Duration(round-1) * 5 * time.Second)
				if dt := time.Until(due); dt > 0 {
					<-time.After(dt)
				}
				var reads []Read
				for _, k := range streams {
					reads = append(reads, Read{Stream: k, At: due.UnixMilli(), DueAt: due.UnixMilli(), Physical: wire.Position{D: uint64(round * 25000)}})
				}
				if bad := b.Sample(reads...); len(bad) != 0 {
					t.Fatalf("sampling failed %d", len(bad))
				}
				for time.Since(due) < 5*time.Second && count.Load() < int64(100*round) {
					time.Sleep(5 * time.Millisecond)
				}
				if count.Load() != int64(round*100) {
					t.Fatalf("slow stream affected other streams: %d", count.Load())
				}
				worst = max(worst, time.Since(due))
			}
			if alarms.Load() != 1 || firstAlarm.Load() < 4990 || firstAlarm.Load() > 5400 {
				t.Fatal("deadline", alarms.Load(), firstAlarm.Load())
			}
			q := b.Due()
			if len(q) != 1 || q[0].At != start.UnixMilli() {
				t.Fatal("deadline reset", q)
			}
			close(release)
			for i := 0; i < 300 && len(b.Due()) != 0; i++ {
				time.Sleep(10 * time.Millisecond)
			}
			if len(b.Due()) > 0 {
				t.Fatal("replay did not finish")
			}
			t.Logf("D06 %d user(s), 100 healthy, 1 slow, 500 healthy ACKs, max round %v, first alarm in %d ms", users, worst, firstAlarm.Load())
		})
	}
}
func TestBacklogBeforeSend(t *testing.T) {
	h := newBook(t, "gost", "1")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	start := time.Now()
	v := h.read(5000, 1<<20, 0)
	v.At = start.UnixMilli()
	v.DueAt = v.At
	// fixture UTC can be later than the machine clock on a build host
	if v.At < at {
		v.At = at + 5000
	}
	if bad := h.Sample(v); len(bad) != 0 {
		t.Fatal(bad)
	}
	received := make(chan Due, 2)
	d := Delivery{Book: h.Book, Workers: 1, active: 1, Fits: func(wire.Settlement) bool { return true },
		Send: func(context.Context, wire.Settlement) (wire.SettlementACK, error) {
			t.Error("queue blocked")
			return wire.SettlementACK{}, wire.ErrReconcile
		},
		Trouble: func(v Due, e error) { received <- v }}
	d.Tick(ctx, start)
	select {
	case item := <-received:
		if item.At != start.UnixMilli() || time.Since(start) < 4980*time.Millisecond {
			t.Fatalf("wrong alarm %v", item)
		}
		t.Log("D06 sender queue fully occupied. No HTTP request. Protection after", time.Since(start))
	case <-time.After(5500 * time.Millisecond):
		t.Fatal("late queue alarm")
	}
}

func TestReadyOrderIncludesEachUser(t *testing.T) {
	q := []Due{{At: 1, UserID: 1}, {At: 2, UserID: 1}, {At: 3, UserID: 1}, {At: 4, UserID: 2}, {At: 5, UserID: 2}, {At: 6, UserID: 3}}
	fairOrder(q)
	for i, at := range []int64{1, 4, 6, 2, 5, 3} {
		if q[i].At != at {
			t.Fatalf("order %v", q)
		}
	}
}
