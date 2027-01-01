package oplog

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// A crash after installing the gzip and before unlinking the raw file leaves
// both. Verify the full stream (including its gzip trailer) before unlinking.
func sameContents(raw *os.File, name string) error {
	f, err := os.Open(name)
	if err != nil {
		return err
	}
	defer f.Close()
	z, err := gzip.NewReader(f)
	if err != nil {
		return err
	}
	defer z.Close()
	a, b := sha256.New(), sha256.New()
	n, err := io.Copy(a, raw)
	if err != nil {
		return err
	}
	got, err := io.Copy(b, io.LimitReader(z, n+1))
	if err != nil {
		return err
	}
	if got != n || !bytes.Equal(a.Sum(nil), b.Sum(nil)) {
		return errors.New("archive differs from original")
	}
	return nil
}

var archiveTemp = regexp.MustCompile(`^\.archive-(0|[1-9][0-9]{0,9})\.tmp$`)

type segment struct {
	path, day string
	index     int
	raw, gzip os.FileInfo
}

// Include each pair only once. Log-shaped links and other non-regular
// entries are never opened, renamed or selected as retention candidates.
func inventory(dir string) (map[string]*segment, []os.FileInfo, error) {
	files, err := os.ReadDir(dir)
	if err != nil {
		return nil, nil, err
	}
	items := map[string]*segment{}
	var temps []os.FileInfo
	for _, entry := range files {
		name := entry.Name()
		if !entry.Type().IsRegular() {
			continue
		}
		if m := archiveTemp.FindStringSubmatch(name); m != nil {
			if _, e := strconv.ParseUint(m[1], 10, 32); e == nil {
				if info, e := entry.Info(); e == nil && info.Mode().IsRegular() {
					temps = append(temps, info)
				}
			}
			continue
		}
		m := numbered.FindStringSubmatch(name)
		if m == nil {
			continue
		}
		if _, e := time.Parse(time.DateOnly, m[1]); e != nil {
			continue
		}
		index, e := strconv.Atoi(m[2])
		if e != nil {
			continue
		}
		info, e := entry.Info()
		if e != nil || !info.Mode().IsRegular() {
			continue
		}
		path := filepath.Join(dir, strings.TrimSuffix(name, ".gz"))
		s := items[path]
		if s == nil {
			s = &segment{path: path, day: m[1], index: index}
			items[path] = s
		}
		if m[3] == "" {
			s.raw = info
		} else {
			s.gzip = info
		}
	}
	return items, temps, nil
}

func archiveUsage(dir string) string {
	parts, tmp, err := inventory(dir)
	if err != nil {
		return "，目标历史卷大小无法核实"
	}
	var raw, packed, paired, temporary int64
	for _, s := range parts {
		if s.raw != nil {
			raw += s.raw.Size()
		}
		if s.gzip != nil {
			packed += s.gzip.Size()
			if s.raw != nil {
				paired += s.raw.Size()
			}
		}
	}
	for _, f := range tmp {
		temporary += f.Size()
	}
	return fmt.Sprintf("，目标目录压缩卷 %d 字节，未压缩原卷 %d 字节（含同名双份原卷 %d 字节），临时归档 %d 字节", packed, raw, paired, temporary)
}

// Called by the single maintenance worker. Do not recurse through slog.
func (a *archive) warn(path string, err error) {
	now := a.now()
	if !a.lastWarning.IsZero() && now.Sub(a.lastWarning) >= 0 && now.Sub(a.lastWarning) < time.Minute {
		return
	}
	a.lastWarning = now
	fmt.Fprintf(os.Stderr, "Panel log maintenance deferred %q: %v\n", path, err)
}

func (a *archive) maintain() {
	parts, temps, err := inventory(a.dir)
	if err != nil {
		a.warn(a.dir, err)
		return
	}
	expiry := a.now().AddDate(0, 0, -a.days)
	cutoff := expiry.Format(time.DateOnly)
	var total int64
	// The panel holds the exclusive writer lock. Only this worker runs
	// compression, and preflight never starts it or removes any archive.
	for _, f := range temps {
		if f.ModTime().Before(expiry) {
			path := filepath.Join(a.dir, f.Name())
			if e := os.Remove(path); e == nil || os.IsNotExist(e) {
				continue
			} else {
				a.warn(path, e)
			}
		}
		total += f.Size()
	}
	var ready []*segment
	for _, s := range parts {
		if s.raw != nil {
			if err := compress(s.path); err != nil {
				// Preserve both versions on disagreement, even after expiry.
				total += s.raw.Size()
				if st, e := os.Lstat(s.path + ".gz"); e == nil && st.Mode().IsRegular() {
					total += st.Size()
				}
				a.warn(s.path, err)
				continue
			}
			s.gzip, err = os.Lstat(s.path + ".gz")
			if err != nil {
				a.warn(s.path, err)
				continue
			}
		}
		if s.gzip != nil && s.gzip.Mode().IsRegular() {
			ready = append(ready, s)
		}
	}
	sort.Slice(ready, func(i, j int) bool {
		if ready[i].day == ready[j].day {
			return ready[i].index > ready[j].index
		}
		return ready[i].day > ready[j].day
	})
	for _, s := range ready {
		size := s.gzip.Size()
		total += size
		if s.day < cutoff || total > a.history {
			if err := os.Remove(s.path + ".gz"); err != nil && !os.IsNotExist(err) {
				a.warn(s.path+".gz", err)
			}
		}
	}
}
