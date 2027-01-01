package registry

import (
	"context"
	"io"
	"sync"

	"github.com/go-gost/core/limiter"
	"github.com/go-gost/core/limiter/traffic"
)

// Forward limits are shared service buckets. Look up the bucket at each
// I/O operation so a fixed TCP or UDP session observes an edited reference.
// Generic GOST per-connection limiters continue using their own cache.
type forwardLimit struct {
	name string
}

var forwardReferences sync.Map

func ForwardLimit(name, id string) traffic.TrafficLimiter {
	forwardReferences.Store(name, id)
	return ForwardLimitHandle(name)
}

// ForwardLimitHandle lets a prepared listener refer to the live bucket
// without switching the running service to an uncommitted limiter.
func ForwardLimitHandle(name string) traffic.TrafficLimiter {
	return forwardLimit{name}
}
func ForgetForward(name string) { forwardReferences.Delete(name) }
func ForwardReference(name string) (string, bool) {
	v, ok := forwardReferences.Load(name)
	if !ok {
		return "", false
	}
	return v.(string), true
}
func (l forwardLimit) get() traffic.TrafficLimiter {
	id, _ := ForwardReference(l.name)
	if id == "" {
		return nil
	}
	return trafficLimiterReg.(*trafficLimiterRegistry).get(id)
}
func (l forwardLimit) In(ctx context.Context, k string, opts ...limiter.Option) traffic.Limiter {
	if b := l.get(); b != nil {
		return b.In(ctx, k, opts...)
	}
	return nil
}
func (l forwardLimit) Out(ctx context.Context, k string, opts ...limiter.Option) traffic.Limiter {
	if b := l.get(); b != nil {
		return b.Out(ctx, k, opts...)
	}
	return nil
}
func ReplaceTraffic(name string, v traffic.TrafficLimiter) bool {
	if v == nil || name == "" {
		return false
	}
	r := trafficLimiterReg.(*trafficLimiterRegistry)
	old, ok := r.m.Load(name)
	if !ok || !r.m.CompareAndSwap(name, old, v) {
		return false
	}
	if c, ok := old.(io.Closer); ok {
		_ = c.Close()
	}
	return true
}
