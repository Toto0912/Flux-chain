// Package oplog retains the panel's application log independently of Docker's
// stdout rotation. Only this panel's numbered, dated archives are managed.
package oplog

import (
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"sync"
	"time"
)

type policy struct {
	limit, history int64
	days           int
	now            func() time.Time
}

var standard = policy{100 << 20, 1 << 30, 30, time.Now}
var numbered = regexp.MustCompile(`^(\d{4}-\d{2}-\d{2})\.(\d+)\.log(\.gz)?$`)

type archive struct {
	policy
	dir         string
	mu          sync.Mutex
	f           *os.File
	day         string
	size        int64
	rotate      chan struct{}
	done        chan struct{}
	ordinalDay  string
	ordinal     int
	lastWarning time.Time
}

func open(dir string, p policy) (*archive, error) {
	if err := probe(dir); err != nil {
		return nil, err
	}
	a := &archive{policy: p, dir: dir, rotate: make(chan struct{}, 1), done: make(chan struct{})}
	if err := a.current(); err != nil {
		return nil, err
	}
	go func() {
		defer close(a.done)
		a.maintain()
		for range a.rotate {
			a.maintain()
		}
	}()
	return a, nil
}

func (a *archive) current() error {
	file := filepath.Join(a.dir, "application.log")
	if st, e := os.Lstat(file); e == nil && !st.Mode().IsRegular() {
		return errors.New("unsafe log path")
	}
	f, e := os.OpenFile(file, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if e != nil {
		return e
	}
	st, e := f.Stat()
	if e != nil {
		f.Close()
		return e
	}
	a.f = f
	a.size = st.Size()
	a.day = st.ModTime().In(a.now().Location()).Format(time.DateOnly)
	return nil
}

// A closed segment is recoverable on restart even if compression was interrupted.
// Compression and retention run in one worker, outside the log writer lock.
func (a *archive) Write(b []byte) (int, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.f == nil {
		return 0, os.ErrClosed
	}
	today := a.now().Format(time.DateOnly)
	if a.size > 0 && (a.day != today || a.size+int64(len(b)) > a.limit) {
		path := a.f.Name()
		segment, err := a.next()
		if err != nil {
			return 0, err
		}
		if e := a.f.Close(); e != nil {
			return 0, e
		}
		err = os.Rename(path, segment)
		if e := a.current(); e != nil {
			return 0, e
		}
		if err != nil {
			return 0, err
		}
		select {
		case a.rotate <- struct{}{}:
		default:
		}
	}
	a.day = today
	n, e := a.f.Write(b)
	a.size += int64(n)
	return n, e
}
func (a *archive) next() (string, error) {
	files, err := os.ReadDir(a.dir)
	if err != nil {
		return "", err
	}
	if a.ordinalDay != a.day {
		a.ordinalDay, a.ordinal = a.day, 0
	}
	// Deleted low numbers are holes, not a way to make a new segment older.
	for _, entry := range files {
		match := numbered.FindStringSubmatch(entry.Name())
		if match == nil || match[1] != a.day {
			continue
		}
		i, e := strconv.Atoi(match[2])
		if e != nil || i == math.MaxInt {
			return "", errors.New("invalid log segment number")
		}
		if i >= a.ordinal {
			a.ordinal = i + 1
		}
	}
	if a.ordinal == math.MaxInt {
		return "", errors.New("log segment numbers exhausted")
	}
	path := filepath.Join(a.dir, fmt.Sprintf("%s.%d.log", a.day, a.ordinal))
	a.ordinal++
	return path, nil
}
func (a *archive) Close() error {
	a.mu.Lock()
	if a.f == nil {
		a.mu.Unlock()
		return nil
	}
	err := a.f.Close()
	a.f = nil
	close(a.rotate)
	a.mu.Unlock()
	<-a.done
	return err
}

func compress(file string) error {
	in, e := os.Open(file)
	if e != nil {
		return e
	}
	defer in.Close()
	if st, err := os.Lstat(file + ".gz"); err == nil {
		if !st.Mode().IsRegular() {
			return errors.New("unsafe archive path")
		}
		if err := sameContents(in, file+".gz"); err != nil {
			return err
		}
		return os.Remove(file)
	} else if !os.IsNotExist(err) {
		return err
	}
	temp, e := os.CreateTemp(filepath.Dir(file), ".archive-*.tmp")
	if e != nil {
		return e
	}
	defer os.Remove(temp.Name())
	w := gzip.NewWriter(temp)
	_, err := io.Copy(w, in)
	if err = errors.Join(err, w.Close(), temp.Sync(), temp.Close()); err != nil {
		return err
	}
	if err = os.Rename(temp.Name(), file+".gz"); err != nil {
		return err
	}
	return os.Remove(file)
}
