package httpapi

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestProbeQueue(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m := newMonitor(&App{ctx: ctx})
	for i := int64(1); i <= 31; i++ {
		for tick := 0; tick < 3; tick++ {
			if m.submit(i, false) != nil {
				t.Fatal("repeated clock tick rejected")
			}
		}
	}
	if m.submit(32, false).S("state") != "BUSY" || m.submit(32, true).S("state") != "QUEUED" || m.submit(33, true).S("state") != "BUSY" {
		t.Fatal("manual slot")
	}
	for j := 0; j < 100; j++ {
		if m.submit(3, true).S("state") != "QUEUED" {
			t.Fatal("duplicate manual click")
		}
	}
	m.submit(2, true)
	if len(m.queue) != 32 {
		t.Fatal("duplicate probe run")
	}
	for _, id := range []int64{32, 3, 1, 2} {
		p := m.pop()
		if p == nil || p.id != id {
			t.Fatalf("expected %d, got %v", id, p)
		}
		if m.submit(id, true).S("state") != "RUNNING" || m.active[id] != p {
			t.Fatal("started another probe")
		}
		m.forget(id)
		if p.ctx.Err() == nil || m.active[id] != nil || m.manual[id] != nil {
			t.Fatal("unused slot or result retained")
		}
	}
	if m.submit(33, true).S("state") != "QUEUED" {
		t.Fatal("slot not reusable")
	}
	cancel()
	if m.submit(34, true).S("state") != "BUSY" || m.submit(33, true).S("state") != "BUSY" {
		t.Fatal("shutdown accepted requests")
	}
}

func TestProbeParallelSharedLimits(t *testing.T) {
	s := newProbeSlots()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var mu sync.Mutex
	count, peak, total := 0, 0, 0
	per := map[int64]int{}
	var wg sync.WaitGroup
	for chain := 0; chain < 2; chain++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			pair := func(i int) (int64, int64) {
				left, right := int64(1+i%7), int64(9+i%9)
				if chain == 1 {
					return right, left
				}
				return left, right
			}
			s.parallel(ctx, 125, pair, func(i int) {
				a, b := pair(i)
				mu.Lock()
				count++
				per[a]++
				per[b]++
				peak = max(peak, count)
				if count > 16 || per[a] > 4 || per[b] > 4 {
					t.Error("node or process capacity exceeded")
				}
				mu.Unlock()
				time.Sleep(200 * time.Microsecond)
				mu.Lock()
				total++
				per[a]--
				per[b]--
				count--
				mu.Unlock()
			})
		}()
	}
	wg.Wait()
	if total != 250 || count != 0 || peak < 2 || s.running != 0 || len(s.perNode) != 0 {
		t.Fatal(total, count, peak, s.perNode)
	}
	cancel()
	s.parallel(ctx, 125, func(int) (int64, int64) { return 1, 2 }, func(int) { t.Error("started after shutdown") })
}
