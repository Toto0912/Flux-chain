package stats

import (
	"sync"
	"sync/atomic"

	"github.com/go-gost/core/observer"
	"github.com/go-gost/core/observer/stats"
)

// Only listener sockets take this fence. Closing a listener interrupts
// blocked I/O independently of the fence. Do not hold it across the
// outer rate limiter, the handler or a meter journal transaction.
type SocketIO struct {
	mu     sync.RWMutex
	closed bool
}

func (s *SocketIO) Begin() bool {
	if s == nil {
		return true
	}
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return false
	}
	return true
}
func (s *SocketIO) End() {
	if s != nil {
		s.mu.RUnlock()
	}
}

// Seal is only called after the listener and handlers have stopped.
// A peer can receive data before the successful Write updates the counter.
func (s *SocketIO) Seal() {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
}

type Stats struct {
	Socket         SocketIO
	WithheldInput  atomic.Uint64
	WithheldOutput atomic.Uint64
	updated        atomic.Bool
	totalConns     atomic.Uint64
	currentConns   atomic.Uint64
	inputBytes     atomic.Uint64
	outputBytes    atomic.Uint64
	totalErrs      atomic.Uint64
}

// NewStats keeps the legacy argument for callers. Reading traffic counters never resets them.
func NewStats(_ bool) stats.Stats {
	return &Stats{}
}

func (s *Stats) Add(kind stats.Kind, n int64) {
	if s == nil {
		return
	}
	switch kind {
	case stats.KindTotalConns:
		if n > 0 {
			s.totalConns.Add(uint64(n))
		}
	case stats.KindCurrentConns:
		s.currentConns.Add(uint64(n))
	case stats.KindInputBytes:
		s.inputBytes.Add(uint64(n))
	case stats.KindOutputBytes:
		s.outputBytes.Add(uint64(n))
	case stats.KindTotalErrs:
		if n > 0 {
			s.totalErrs.Add(uint64(n))
		}
	}
	s.updated.Store(true)
}

func (s *Stats) Get(kind stats.Kind) uint64 {
	if s == nil {
		return 0
	}

	switch kind {
	case stats.KindTotalConns:
		return s.totalConns.Load()
	case stats.KindCurrentConns:
		return s.currentConns.Load()
	case stats.KindInputBytes:
		return s.inputBytes.Load() // 只获取，不自动清零
	case stats.KindOutputBytes:
		return s.outputBytes.Load() // 只获取，不自动清零
	case stats.KindTotalErrs:
		return s.totalErrs.Load()
	}
	return 0
}

// The service has one reporting loop. Subtract only the acknowledged sample;
// concurrent Add operations remain available to the next report.
func (s *Stats) AcknowledgeTraffic(input, output uint64) {
	s.inputBytes.Add(-input)
	s.outputBytes.Add(-output)
}

func (s *Stats) Reset() {
	s.updated.Store(false)
	s.totalConns.Store(0)
	s.currentConns.Store(0)
	s.inputBytes.Store(0)
	s.outputBytes.Store(0)
	s.totalErrs.Store(0)
}

func (s *Stats) IsUpdated() bool {
	return s.updated.Swap(false)
}

type StatsEvent struct {
	Kind    string
	Service string
	Client  string

	TotalConns   uint64
	CurrentConns uint64
	InputBytes   uint64
	OutputBytes  uint64
	TotalErrs    uint64
}

func (StatsEvent) Type() observer.EventType {
	return observer.EventStats
}
