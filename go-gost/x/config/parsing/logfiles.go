package parsing

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/go-gost/x/config"
	"github.com/go-gost/x/internal/lumberjack"
)

// A rotation policy belongs to the physical file, not its formatter, level,
// logger name or record separator. Copy the settings out of the config tree.
type logFileKey struct {
	path    string
	rotated bool
	policy  config.LogRotationConfig
}

var activeFiles = struct {
	sync.Mutex
	files map[logFileKey]*sharedFile
}{files: make(map[logFileKey]*sharedFile)}

type sharedFile struct {
	key     logFileKey
	writer  io.WriteCloser
	refs    int
	first   sync.Once
	openErr error
}

// Each owner gets its own handle. Retiring one owner must not close a file
// still in use by another logger, a recorder or the next configuration.
type fileHandle struct {
	mu   sync.RWMutex
	file *sharedFile
}

// Reload also reopens files moved or removed by an external log rotator.
func (f *sharedFile) current() bool {
	if f.openErr != nil {
		return false
	}
	switch w := f.writer.(type) {
	case *lumberjack.Logger:
		return w.Current()
	case *os.File:
		active, err := w.Stat()
		if err != nil {
			return false
		}
		info, err := os.Stat(f.key.path)
		return err == nil && os.SameFile(active, info)
	}
	return false
}

// Resolve even a new log under a symlinked directory before any owner
// creates missing subdirectories. A broken link with a missing destination
// directory must still fail the file probe rather than create that directory.
func logPath(abs string) string {
	if path, err := filepath.EvalSymlinks(abs); err == nil {
		return path
	}
	if target, err := os.Readlink(abs); err == nil {
		if !filepath.IsAbs(target) {
			target = filepath.Join(filepath.Dir(abs), target)
		}
		if dir, err := filepath.EvalSymlinks(filepath.Dir(target)); err == nil {
			return filepath.Join(dir, filepath.Base(target))
		}
		return abs
	}
	for parent := filepath.Dir(abs); ; parent = filepath.Dir(parent) {
		if dir, err := filepath.EvalSymlinks(parent); err == nil {
			if suffix, err := filepath.Rel(parent, abs); err == nil {
				return filepath.Join(dir, suffix)
			}
		}
		if parent == filepath.Dir(parent) {
			return abs
		}
	}
}

// Use the same key for validation and sharing.
func logKey(path string, rotation *config.LogRotationConfig) (logFileKey, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return logFileKey{}, err
	}
	key := logFileKey{path: logPath(abs), rotated: rotation != nil}
	if rotation != nil {
		key.policy = *rotation
	}
	return key, nil
}

// ValidateLogFiles compares only the proposed destinations, so a reload can
// change the rotation policy for all owners of a file together.
func ValidateLogFiles(cfg *config.Config) error {
	type destination struct {
		key   logFileKey
		owner string
	}
	seen := make(map[string]destination)
	check := func(owner, path string, rotation *config.LogRotationConfig) error {
		key, err := logKey(path, rotation)
		if err != nil {
			return fmt.Errorf("%s: %w", owner, err)
		}
		if prior, ok := seen[key.path]; ok && prior.key != key {
			return fmt.Errorf("%s 与 %s 使用同一日志文件，轮转配置不一致，请统一 rotation 或使用不同文件", prior.owner, owner)
		}
		seen[key.path] = destination{key, owner}
		return nil
	}
	checkLogger := func(owner string, log *config.LogConfig) error {
		if log == nil {
			return nil
		}
		switch log.Output {
		case "", "none", "null", "stderr", "stdout":
			return nil
		}
		return check(owner, log.Output, log.Rotation)
	}
	if err := checkLogger("log.output", cfg.Log); err != nil {
		return err
	}
	for _, c := range cfg.Loggers {
		if c != nil && c.Name != "" {
			if err := checkLogger(fmt.Sprintf("logger %q", c.Name), c.Log); err != nil {
				return err
			}
		}
	}
	for _, c := range cfg.Recorders {
		if c != nil && c.Name != "" && c.Plugin == nil && c.File != nil && c.File.Path != "" {
			if err := check(fmt.Sprintf("recorder %q", c.Name), c.File.Path, c.File.Rotation); err != nil {
				return err
			}
		}
	}
	return nil
}

func AcquireLogFile(path string, rotation *config.LogRotationConfig) (io.WriteCloser, error) {
	key, err := logKey(path, rotation)
	if err != nil {
		return nil, err
	}
	activeFiles.Lock()
	defer activeFiles.Unlock()
	f := activeFiles.files[key]
	if f == nil || !f.current() {
		w, err := OpenLogFile(key.path, rotation)
		if err != nil {
			return nil, err
		}
		f = &sharedFile{key: key, writer: w}
		activeFiles.files[key] = f
	}
	f.refs++
	return &fileHandle{file: f}, nil
}

func (h *fileHandle) Write(p []byte) (int, error) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.file == nil {
		return 0, os.ErrClosed
	}
	f := h.file
	if !f.key.rotated {
		f.first.Do(f.checkPlain)
		if f.openErr != nil {
			return 0, f.openErr
		}
	}
	return f.writer.Write(p)
}

// A plain writer opens during validation. The previous rotating writer can
// still rename that file before publication. Check once, on the first use
// after handoff, not on each log line. All owners share this check.
func (f *sharedFile) checkPlain() {
	activeFiles.Lock()
	defer activeFiles.Unlock()
	if f.current() {
		return
	}
	next, err := OpenLogFile(f.key.path, nil)
	if err != nil {
		f.openErr = err
		return
	}
	_ = f.writer.Close()
	f.writer = next
}

func (h *fileHandle) Close() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	f := h.file
	if f == nil {
		return nil
	}
	h.file = nil
	activeFiles.Lock()
	defer activeFiles.Unlock()
	f.refs--
	if f.refs > 0 {
		return nil
	}
	if activeFiles.files[f.key] == f {
		delete(activeFiles.files, f.key)
	}
	return f.writer.Close()
}
