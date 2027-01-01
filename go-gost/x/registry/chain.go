package registry

import (
	"context"
	"io"
	"sync"

	"github.com/go-gost/core/chain"
	"github.com/go-gost/core/metadata"
	"github.com/go-gost/core/selector"
)

type chainRegistry struct {
	registry[chain.Chainer]
	mu sync.Mutex // Serialize mutations only. Route lookups use a single sync.Map load.
}

func (r *chainRegistry) Register(name string, v chain.Chainer) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.registry.Register(name, v)
}

func (r *chainRegistry) Unregister(name string) {
	r.mu.Lock()
	old, _ := r.m.LoadAndDelete(name)
	r.mu.Unlock()
	if c, ok := old.(io.Closer); ok {
		c.Close()
	}
}

// ReplaceChain publishes a fully parsed chain without removing the route used
// by existing handlers or resurrecting one concurrently deleted. Parsed chains
// own no closable resources. Readers can finish with the previous value.
func ReplaceChain(name string, next chain.Chainer) bool {
	chainReg.mu.Lock()
	old, ok := chainReg.m.Load(name)
	if !ok || next == nil {
		chainReg.mu.Unlock()
		return false
	}
	chainReg.m.Store(name, next)
	chainReg.mu.Unlock()
	if c, ok := old.(io.Closer); ok {
		c.Close()
	}
	return true
}

func (r *chainRegistry) Get(name string) chain.Chainer {
	if name != "" {
		return &chainWrapper{name: name, r: r}
	}
	return nil
}

func (r *chainRegistry) get(name string) chain.Chainer {
	return r.registry.Get(name)
}

type chainWrapper struct {
	name string
	r    *chainRegistry
}

func (w *chainWrapper) Marker() selector.Marker {
	v := w.r.get(w.name)
	if v == nil {
		return nil
	}
	if mi, ok := v.(selector.Markable); ok {
		return mi.Marker()
	}
	return nil
}

func (w *chainWrapper) Metadata() metadata.Metadata {
	v := w.r.get(w.name)
	if v == nil {
		return nil
	}

	if mi, ok := v.(metadata.Metadatable); ok {
		return mi.Metadata()
	}
	return nil
}

func (w *chainWrapper) Route(ctx context.Context, network, address string, opts ...chain.RouteOption) chain.Route {
	v := w.r.get(w.name)
	if v == nil {
		return nil
	}
	return v.Route(ctx, network, address, opts...)
}
