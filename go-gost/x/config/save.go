package config

import (
	"github.com/go-gost/x/internal/durable"
	"io"
	"sync"
)

var saveMu sync.Mutex

func Save(path, format string) error {
	saveMu.Lock()
	defer saveMu.Unlock()
	snapshot := Global()
	return AtomicWrite(path, func(w io.Writer) error { return snapshot.Write(w, format) })
}

// AtomicWrite publishes a complete private file only after encoding and sync succeed.
func AtomicWrite(path string, write func(io.Writer) error) error {
	return durable.Write(path, write)
}
