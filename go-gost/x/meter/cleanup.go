package meter

import (
	"bufio"
	"compress/gzip"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/go-gost/x/internal/durable"
)

// ResumeCleanup is called by the node only after taking the exclusive
// writer lock and completing local recovery. Open and Inspect never delete.
func (b *Book) ResumeCleanup() {
	b.mu.Lock()
	defer b.mu.Unlock()
	j := b.journal
	if j.wal != nil && j.fault == nil && (j.discover || len(j.obsolete) != 0) {
		b.cleanup(false)
	}
}

// ReadDir sorts the fixed-width lowercase generation names. Both a pair
// and either half of an interrupted deletion count as one generation.
func (j *journal) discoverOld() error {
	files, err := os.ReadDir(j.dir)
	if err != nil {
		return err
	}
	var last uint64
	for _, f := range files {
		n := f.Name()
		if !f.Type().IsRegular() || !strings.HasPrefix(n, "meter-") {
			continue
		}
		digits, kind, _ := strings.Cut(n[len("meter-"):], ".")
		if len(digits) != 16 || (kind != "gz" && kind != "wal") || digits != strings.ToLower(digits) {
			continue
		}
		g, e := strconv.ParseUint(digits, 16, 64)
		if e == nil && g > 0 && g <= j.Generation-2 && g != last {
			j.obsolete = append(j.obsolete, g)
			last = g
		}
	}
	j.discover = false
	return nil
}

// Do not trust a filename from a restored directory alone. The checkpoint
// carries the site. A remaining nonempty WAL must start with a frame for
// streams of this verified book, even if its old checkpoint is already gone.
// This check is only for old files; it never imports or replays their data.
func (b *Book) checkRemnant(path, kind string) error {
	f, e := os.Open(path)
	if e != nil {
		return e
	}
	defer f.Close()
	if kind == "gz" {
		z, e := gzip.NewReader(f)
		if e != nil {
			return ErrUnknown
		}
		defer z.Close()
		var c struct{ Site wire.Site }
		if json.NewDecoder(z).Decode(&c) != nil || c.Site != b.Site {
			return ErrUnknown
		}
		if _, err := io.Copy(io.Discard, z); err != nil {
			return ErrUnknown
		}
		return nil
	}
	r := bufio.NewReader(f)
	line, e := r.ReadBytes('\n')
	if e == io.EOF && len(line) == 0 {
		return nil
	}
	if e != nil || len(line) < 66 || line[64] != ' ' {
		return ErrUnknown
	}
	if _, e := hex.DecodeString(string(line[:64])); e != nil {
		return ErrUnknown
	}
	var changes []struct{ Key string }
	if json.Unmarshal(line[65:], &changes) != nil || len(changes) == 0 {
		return ErrUnknown
	}
	for _, c := range changes {
		if b.Streams[c.Key] == nil {
			return ErrUnknown
		}
	}
	return nil
}

func (b *Book) removeOld(g uint64) error {
	j := b.journal
	if g == 0 || g > j.Generation-2 {
		return ErrUnknown
	}
	var paths []string
	for _, kind := range []string{"gz", "wal"} {
		path := j.file(g, kind)
		info, err := os.Lstat(path)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return ErrUnknown
		}
		if g < j.openedAt {
			if err = b.checkRemnant(path, kind); err != nil {
				return err
			}
		}
		paths = append(paths, path)
	}
	for _, path := range paths {
		if err := j.step("cleanup"); err != nil {
			return err
		}
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

func (b *Book) cleanup(advanced bool) {
	j := b.journal
	if j.Generation < 3 {
		return
	}
	if j.discover {
		if err := j.discoverOld(); err != nil {
			slog.Warn("meter cleanup inventory deferred", "error", err)
			return
		}
	} else if advanced {
		j.obsolete = append(j.obsolete, j.Generation-2)
	}
	// Retry actual files, never walk the numbers between sparse generations.
	// Failed removals go to the tail, so one error cannot starve other work.
	budget := min(len(j.obsolete), 8)
	if budget == 0 {
		return
	}
	for i := 0; i < budget; i++ {
		gen := j.obsolete[0]
		j.obsolete = j.obsolete[1:]
		if err := b.removeOld(gen); err != nil {
			if !errors.Is(err, ErrUnknown) {
				j.obsolete = append(j.obsolete, gen)
			}
			slog.Warn("meter cleanup deferred", "generation", gen, "error", err)
		}
	}
	if err := durable.SyncDir(j.dir); err != nil {
		slog.Warn("meter cleanup directory sync deferred", "error", err)
	}
}
