package registry

import (
	"io"

	reg "github.com/go-gost/core/registry"
)

// Batch stages named dependencies without touching the running registries.
// Their wrappers look up the bound object by name when a request uses it.
// Only the loader writes a batch, under the shared configuration lock.
type Batch struct {
	actions []func(bool)
}

func (b *Batch) Finish(commit bool) {
	for _, apply := range b.actions {
		apply(commit)
	}
	b.actions = nil
}

type Bindings[T any] map[string]T

func (m Bindings[T]) Has(name string) bool {
	_, ok := m[name]
	return ok
}

func (m Bindings[T]) Add(name string, value T) error {
	if name == "" || m.Has(name) {
		closeValue(value)
		if name == "" {
			return nil
		}
		return ErrDup
	}
	m[name] = value
	return nil
}

func closeValue(v any) {
	if c, ok := v.(io.Closer); ok {
		_ = c.Close()
	}
}

// Stage a full replacement, including an empty set to clear removed names.
func Stage[T any](b *Batch, live reg.Registry[T]) Bindings[T] {
	next := make(Bindings[T])
	b.actions = append(b.actions, func(commit bool) {
		retired := map[string]T(next)
		if commit {
			retired = live.(interface {
				swap(map[string]T) map[string]T
			}).swap(next)
		}
		for _, item := range retired {
			closeValue(item)
		}
	})
	return next
}

// Install new values before retiring their predecessors. In particular a
// replacement authenticator or limiter must not disappear between loads.
func (r *registry[T]) swap(next map[string]T) map[string]T {
	old := r.GetAll()
	for name, v := range next {
		r.m.Store(name, v)
	}
	for name := range old {
		if _, keep := next[name]; !keep {
			r.m.Delete(name)
		}
	}
	return old
}
