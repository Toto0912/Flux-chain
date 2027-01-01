package service

import (
	"context"
	"errors"
	"sync/atomic"

	xstats "github.com/go-gost/x/observer/stats"
)

// TrafficTail keeps only the counters of a detached listener. Before switching
// engines we must account for bytes since the last periodic observation.
type TrafficTail struct {
	name      string
	done      chan struct{}
	counters  *xstats.Stats
	collector *Collector
	point     *point
	closed    atomic.Pointer[closeReading]
}

func (s *defaultService) TrafficTail() *TrafficTail { return s.tail }

var ErrTailUnconfirmed = errors.New("原 GOST 服务计量结果待核对")

// WaitClosed also applies to unmetered relays. Their byte counters are
// diagnostics and must never be mistaken for unreported ingress usage.
func (t *TrafficTail) WaitClosed(ctx context.Context) error {
	if t == nil {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.done:
		return nil
	}
}

// Flush only waits for local counters and persistence, never for a remote ACK.
func (t *TrafficTail) Flush(ctx context.Context) error {
	if t == nil {
		return nil
	}
	if err := t.WaitClosed(ctx); err != nil {
		return err
	}
	if t.collector == nil {
		if t.position().Total() > 0 {
			return ErrTailUnconfirmed
		}
		return nil
	}
	return t.collector.detach(t)
}
