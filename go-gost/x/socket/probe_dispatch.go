package socket

import (
	"context"
	"sync"
	"time"
)

// No pending probe queue: a slow diagnostic must never stop WebSocket control
// commands, or leave work queued after the panel has already timed it out.
type boundedProbeDispatcher struct {
	ctx   context.Context
	slots chan struct{}
}

func newBoundedProbeDispatcher(ctx context.Context, concurrency int) *boundedProbeDispatcher {
	return &boundedProbeDispatcher{ctx: ctx, slots: make(chan struct{}, concurrency)}
}

func (d *boundedProbeDispatcher) trySubmit(probe func()) bool {
	select {
	case <-d.ctx.Done():
		return false
	default:
	}
	select {
	case d.slots <- struct{}{}:
		go func() {
			defer func() { <-d.slots }()
			select {
			case <-d.ctx.Done():
				return
			default:
				probe()
			}
		}()
		return true
	default:
		return false
	}
}

// A short FIFO absorbs overlaps with reconnect/config sync without letting
// a stalled mutation block the reader or start an expired command later.
type changeDispatcher struct {
	ctx     context.Context
	wait    time.Duration
	mu      sync.Mutex
	running bool
	pending []queuedChange
}

type queuedChange struct {
	run, busy func()
	deadline  time.Time
	timer     *time.Timer
}

func (d *changeDispatcher) trySubmit(run, busy func()) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.ctx.Err() != nil || len(d.pending) >= 4 {
		return false
	}
	if !d.running {
		d.running = true
		go d.drain(run)
		return true
	}
	expire := func() {
		if d.ctx.Err() == nil {
			busy()
		}
	}
	d.pending = append(d.pending, queuedChange{run, expire, time.Now().Add(d.wait), time.AfterFunc(d.wait, expire)})
	return true
}

func (d *changeDispatcher) drain(run func()) {
	for {
		if run != nil && d.ctx.Err() == nil {
			run()
		}
		d.mu.Lock()
		if len(d.pending) == 0 {
			d.running = false
			d.mu.Unlock()
			return
		}
		next := d.pending[0]
		d.pending[0] = queuedChange{}
		d.pending = d.pending[1:]
		d.mu.Unlock()
		run = nil
		// Only the worker OR the timer can claim a queued request.
		if next.timer.Stop() {
			if time.Now().Before(next.deadline) {
				run = next.run
			} else {
				next.busy()
			}
		}
	}
}
