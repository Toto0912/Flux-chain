package socket

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// This cache is only used by the topology display. Fencing, resource
// reclamation and routing still read the kernel directly.
type targetObserver struct {
	mu          sync.Mutex
	busy        bool
	failures    uint64
	lastWarning time.Time
	next, until time.Time
	values      map[string]string
}

func (o *targetObserver) sample(ctx context.Context, workers *sync.WaitGroup, read func(context.Context) (map[string]string, error)) map[string]string {
	o.mu.Lock()
	defer o.mu.Unlock()
	now := time.Now()
	if !o.busy && !now.Before(o.next) && ctx.Err() == nil {
		o.busy = true
		o.next = now.Add(6 * time.Second)
		workers.Add(1)
		go func() {
			defer workers.Done()
			probe, cancel := context.WithTimeout(ctx, 4*time.Second)
			defer cancel()
			values, err := read(probe)
			o.mu.Lock()
			o.busy = false
			// A failed dump is not evidence of an empty connection table.
			// Keep the last successful observation only until its original expiry.
			if err != nil || probe.Err() != nil {
				var report uint64
				if ctx.Err() == nil {
					o.failures++
					if now.Sub(o.lastWarning) >= time.Minute {
						o.lastWarning = now
						report = o.failures
					}
				}
				o.mu.Unlock()
				if report != 0 {
					slog.Warn("nftables 目标连接采样失败，等待下次核实", "consecutive", report)
				}
				return
			}
			o.failures = 0
			o.values = values
			o.until = now.Add(12 * time.Second)
			o.mu.Unlock()
		}()
	}
	if now.Before(o.until) {
		return o.values
	}
	return nil
}
