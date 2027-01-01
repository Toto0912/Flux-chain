package meter

import (
	"context"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"sync"
	"time"
)

// Delivery never holds a bookkeeping or engine lock during a request. Each
// stream has one independently retried prefix, with its original deadline.
type Delivery struct {
	sends sync.WaitGroup
	// Observe every due stream, including work that has not left the queue.
	alarms        map[wire.StreamKey]*alarm
	BeforeConfirm func(wire.SettlementACK)
	Now           func() time.Time
	Book          *Book
	Fits          func(wire.Settlement) bool
	Send          func(context.Context, wire.Settlement) (wire.SettlementACK, error)
	Trouble       func(Due, error)
	Confirmed     func(wire.SettlementACK)
	Workers       int
	mu            sync.Mutex
	retry         map[wire.StreamKey]attempt
	active        int
	waiting       []Due
}
type attempt struct {
	next  time.Time
	delay time.Duration
	busy  bool
}

func (d *Delivery) Tick(ctx context.Context, now time.Time) {
	if d.Book == nil || d.Fits == nil || d.Send == nil {
		return
	}
	list := d.Book.Due()
	sampled := now
	if d.Now != nil {
		sampled = d.Now()
	}
	d.watch(ctx, list, sampled)
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.retry == nil {
		d.retry = map[wire.StreamKey]attempt{}
	}
	// Snapshot ready work once per tick. A completed send can immediately
	// fill its slot from this queue, without polling the book for every ACK.
	d.waiting = d.waiting[:0]
	for _, due := range list {
		a := d.retry[due.Stream]
		if !a.busy && !now.Before(a.next) {
			d.waiting = append(d.waiting, due)
		}
	}
	fairOrder(d.waiting)
	d.dispatch(ctx)
}

// Due is already oldest first. Keep that order per account, taking one
// stream from each before revisiting an account with several pending streams.
func fairOrder(q []Due) {
	if len(q) < 3 {
		return
	}
	counts := make(map[int64]int)
	rounds := make([]int, 0, len(q))
	for _, v := range q {
		i := counts[v.UserID]
		if len(rounds) == i {
			rounds = append(rounds, 0)
		}
		rounds[i]++
		counts[v.UserID]++
	}
	if len(counts) == 1 || len(counts) == len(q) {
		return
	}
	off := 0
	for i, n := range rounds {
		rounds[i], off = off, off+n
	}
	clear(counts)
	out := make([]Due, len(q))
	for _, v := range q {
		i := counts[v.UserID]
		out[rounds[i]] = v
		rounds[i]++
		counts[v.UserID]++
	}
	copy(q, out)
}

// Caller holds d.mu. A stream occurs once in Book.Due and is either queued
// or in flight. Reconnection and retry never change its original due time.
func (d *Delivery) dispatch(ctx context.Context) {
	for len(d.waiting) > 0 && d.active < max(d.Workers, 1) && ctx.Err() == nil {
		due := d.waiting[0]
		d.waiting = d.waiting[1:]
		a := d.retry[due.Stream]
		a.busy = true
		d.active++
		d.retry[due.Stream] = a
		d.sends.Add(1)
		go func(job Due) { defer d.sends.Done(); d.one(ctx, job) }(due)
	}
}
func (d *Delivery) one(ctx context.Context, due Due) {
	packet, ok, e := d.Book.Packet(due.Stream, d.Fits)
	var ack wire.SettlementACK
	if ok && e == nil {
		request, cancel := context.WithTimeout(ctx, 5*time.Second)
		ack, e = d.Send(request, packet)
		cancel()
		if e == nil {
			if d.BeforeConfirm != nil {
				d.BeforeConfirm(ack)
			}
			e = d.Book.Confirm(ack)
			if e == nil {
				d.confirmed(due)
			}
		}
	}
	d.mu.Lock()
	d.active--
	if e != nil {
		a := d.retry[due.Stream]
		a.busy = false
		a.delay = min(max(2*a.delay, time.Second), 30*time.Second)
		a.next = time.Now().Add(a.delay)
		d.retry[due.Stream] = a
	} else {
		delete(d.retry, due.Stream)
	}
	d.dispatch(ctx)
	d.mu.Unlock()
	if e != nil && d.Trouble != nil {
		d.Trouble(due, e)
	}
	if ok && e == nil && d.Confirmed != nil {
		d.Confirmed(ack)
	}
}
func (d *Delivery) Run(ctx context.Context) {
	t := time.NewTicker(100 * time.Millisecond)
	defer t.Stop()
	defer d.sends.Wait()
	for {
		select {
		case <-ctx.Done():
			d.watch(ctx, nil, time.Now()) // Disarm outstanding slow-delivery timers.
			return
		case now := <-t.C:
			d.Tick(ctx, now)
		}
	}
}

type alarm struct {
	due   Due
	timer *time.Timer
	fired bool
}

func (d *Delivery) watch(ctx context.Context, list []Due, now time.Time) {
	if d.Trouble == nil {
		return
	}
	d.mu.Lock()
	if d.alarms == nil {
		d.alarms = map[wire.StreamKey]*alarm{}
	}
	var notices []Due
	active := map[wire.StreamKey]bool{}
	for _, due := range list {
		active[due.Stream] = true
		a := d.alarms[due.Stream]
		if a == nil || a.due != due {
			if a != nil && a.timer != nil {
				a.timer.Stop()
			}
			a = &alarm{due: due}
			d.alarms[due.Stream] = a
			duration := time.Duration(due.At+5000-now.UnixMilli()) * time.Millisecond
			if duration > 0 {
				a.timer = time.AfterFunc(duration, func() {
					d.mu.Lock()
					fire := ctx.Err() == nil && d.alarms[a.due.Stream] == a && !a.fired
					a.fired = true
					d.mu.Unlock()
					if fire {
						d.Trouble(a.due, context.DeadlineExceeded)
					}
				})
			}
		}
		if !a.fired && now.UnixMilli() >= due.At+5000 {
			a.fired = true
			notices = append(notices, due)
		}
	}
	for k, a := range d.alarms {
		if !active[k] {
			if a.timer != nil {
				a.timer.Stop()
			}
			delete(d.alarms, k)
		}
	}
	d.mu.Unlock()
	for _, v := range notices {
		d.Trouble(v, context.DeadlineExceeded)
	}
}
func (d *Delivery) confirmed(due Due) {
	// Stop the clock only after the durable ACK, never after server response.
	d.mu.Lock()
	a := d.alarms[due.Stream]
	if a == nil || a.due != due {
		d.mu.Unlock()
		return
	}
	if a.timer != nil {
		a.timer.Stop()
	}
	delete(d.alarms, due.Stream)
	now := time.Now()
	if d.Now != nil {
		now = d.Now()
	}
	late := !a.fired && now.UnixMilli() >= due.At+5000
	d.mu.Unlock()
	if late {
		d.Trouble(due, context.DeadlineExceeded)
	}
}

// Reconnected does not change a packet or its alarm. Only reset the
// transport backoff from the old session, keeping one in-flight prefix.
func (d *Delivery) Reconnected() {
	d.mu.Lock()
	defer d.mu.Unlock()
	for k, a := range d.retry {
		d.retry[k] = attempt{busy: a.busy}
	}
}
