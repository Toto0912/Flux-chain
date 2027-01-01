package registry

import (
	"context"
	"sync"

	"github.com/go-gost/core/recorder"
	xrecorder "github.com/go-gost/x/recorder"
)

type recorderRegistry struct {
	registry[recorder.Recorder]
	mu sync.RWMutex
}

func (r *recorderRegistry) Register(name string, v recorder.Recorder) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.registry.Register(name, v)
}

func (r *recorderRegistry) Unregister(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.registry.Unregister(name)
}

// SetRecorder publishes a prepared recorder without a gap for readers.
// Its caller serializes configuration changes with full reloads.
func SetRecorder(name string, next recorder.Recorder) {
	r := recorderReg
	r.mu.Lock()
	old := r.get(name)
	r.m.Store(name, next)
	if xrecorder.IsFile(old) {
		closeValue(old)
		old = nil
	}
	r.mu.Unlock()
	closeValue(old)
}

// Wait for in-flight file records, including their separators, then swap the
// complete set. No record should observe an empty registry between loads.
func ReplaceRecorders(next map[string]recorder.Recorder) {
	r := recorderReg
	r.mu.Lock()
	old := r.swap(next)
	// Drain local archive work before opening the same path to new writes.
	for name, v := range old {
		if xrecorder.IsFile(v) {
			closeValue(v)
			delete(old, name)
		}
	}
	r.mu.Unlock()
	for _, v := range old {
		closeValue(v)
	}
}

func (r *recorderRegistry) Get(name string) recorder.Recorder {
	if name != "" {
		return &recorderWrapper{name: name, r: r}
	}
	return nil
}

func (r *recorderRegistry) get(name string) recorder.Recorder {
	return r.registry.Get(name)
}

type recorderWrapper struct {
	name string
	r    *recorderRegistry
}

func (w *recorderWrapper) Record(ctx context.Context, b []byte, opts ...recorder.RecordOption) error {
	w.r.mu.RLock()
	v := w.r.get(w.name)
	if xrecorder.IsFile(v) {
		defer w.r.mu.RUnlock()
	} else {
		// A remote recorder can wait indefinitely on a network request.
		w.r.mu.RUnlock()
	}
	if v == nil {
		return nil
	}
	return v.Record(ctx, b, opts...)
}
