package oplog

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

func destinations(stateDir string) []string {
	primary := os.Getenv("LOG_DIR")
	if primary == "-" {
		return nil
	}
	fallback := filepath.Join(stateDir, "logs")
	if primary == "" || filepath.Clean(primary) == fallback {
		return []string{fallback}
	}
	return []string{primary, fallback}
}

// A pre-existing, writable file says nothing about permission to rotate it.
// Check both without writing to, creating or moving the live application log.
func probe(dir string) error {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	path := filepath.Join(dir, "application.log")
	if info, err := os.Lstat(path); err == nil {
		if !info.Mode().IsRegular() {
			return errors.New("unsafe log path")
		}
		f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
		if err != nil {
			return err
		}
		if err = f.Close(); err != nil {
			return err
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	if _, err := os.ReadDir(dir); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".log-check-*")
	if err != nil {
		return err
	}
	name := tmp.Name()
	if err = tmp.Close(); err != nil {
		_ = os.Remove(name)
		return err
	}
	moved := name + ".moved"
	if err = os.Rename(name, moved); err != nil {
		_ = os.Remove(name)
		return err
	}
	return os.Remove(moved)
}

// Each destination is attempted at most once per startup. No per-message
// directory probes, automatic failback or recursive logging on I/O errors.
type fileOutput struct {
	mu        sync.Mutex
	remaining []string
	active    io.WriteCloser
	retiring  sync.WaitGroup
}

func (w *fileOutput) advance() {
	fallback := w.active != nil
	if old := w.active; old != nil {
		w.active = nil
		// A compression pass may still be running. Don't wait in a request.
		w.retiring.Add(1)
		go func() {
			defer w.retiring.Done()
			if err := old.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
				fmt.Fprintln(os.Stderr, "Panel log close failed:", err)
			}
		}()
	}
	for len(w.remaining) > 0 {
		dir := w.remaining[0]
		w.remaining = w.remaining[1:]
		a, err := open(dir, standard)
		if err == nil {
			w.active = a
			if fallback {
				fmt.Fprintln(os.Stderr, "Panel logging switched to panel state directory")
			}
			return
		}
		fallback = true
		fmt.Fprintf(os.Stderr, "Panel log directory unavailable %q: %v\n", dir, err)
	}
	fmt.Fprintln(os.Stderr, "Panel file log unavailable, using console only")
}

func (w *fileOutput) Write(b []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for w.active != nil {
		n, err := w.active.Write(b)
		if err == nil && n == len(b) {
			return n, nil
		}
		if err == nil {
			err = io.ErrShortWrite
		}
		fmt.Fprintf(os.Stderr, "Panel log write failed (%d/%d bytes): %v\n", n, len(b), err)
		w.advance()
		// The console has the complete message. Don't repeat a partial write.
		if n != 0 {
			return n, err
		}
	}
	return len(b), nil
}

func (w *fileOutput) close() {
	w.mu.Lock()
	active := w.active
	w.active = nil
	w.mu.Unlock()
	if active != nil {
		if err := active.Close(); err != nil {
			fmt.Fprintln(os.Stderr, "Panel log close failed:", err)
		}
	}
	w.retiring.Wait()
}

// Start always retains console logging, even if both volumes are unavailable.
func Start(stateDir string) func() {
	level := slog.LevelInfo
	if strings.EqualFold(os.Getenv("LOG_LEVEL"), "debug") {
		level = slog.LevelDebug
	}
	var out io.Writer = os.Stderr
	files := &fileOutput{remaining: destinations(stateDir)}
	if len(files.remaining) > 0 {
		files.advance()
		if files.active != nil {
			out = io.MultiWriter(os.Stderr, files)
		}
	}
	prior := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(out, &slog.HandlerOptions{Level: level})))
	return func() { slog.SetDefault(prior); files.close() }
}

// Preflight runs in a one-off container as the service UID.
func Preflight(stateDir string) string {
	var size int64
	_ = filepath.WalkDir(filepath.Join(stateDir, "logs"), func(_ string, d os.DirEntry, err error) error {
		if err == nil && d.Type().IsRegular() {
			if info, e := d.Info(); e == nil {
				size += info.Size()
			}
		}
		return nil
	})
	target := "仅控制台"
	var history string
	for _, dir := range destinations(stateDir) {
		if probe(dir) == nil {
			target = dir
			history = archiveUsage(dir)
			break
		}
	}
	return fmt.Sprintf("日志目标 %s，状态目录中将随备份保留的历史日志约 %d 字节%s", target, size, history)
}
