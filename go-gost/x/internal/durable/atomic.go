// Package durable commits node state after synchronizing both file and directory.
package durable

import (
	"io"
	"os"
	"path/filepath"
)

func Atomic(path string, raw []byte) error {
	return Write(path, func(w io.Writer) error { _, e := w.Write(raw); return e })
}

// Write synchronizes a private temporary file before renaming it and
// then the containing directory. Encoding errors keep the prior file.
func Write(path string, write func(io.Writer) error) error {
	dir := filepath.Dir(path)
	f, e := os.CreateTemp(dir, ".fc-control-")
	if e != nil {
		return e
	}
	defer os.Remove(f.Name())
	if e = write(f); e == nil {
		e = f.Sync()
	}
	if closeErr := f.Close(); e == nil {
		e = closeErr
	}
	if e != nil {
		return e
	}
	if e = os.Rename(f.Name(), path); e != nil {
		return e
	}
	return SyncDir(dir)
}
func SyncDir(dir string) error {
	f, e := os.Open(dir)
	if e != nil {
		return e
	}
	defer f.Close()
	return f.Sync()
}
