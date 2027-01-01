package oplog

import (
	"compress/gzip"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestArchiveBoundaries(t *testing.T) {
	if standard.history != 1<<30 || standard.limit != 100<<20 || standard.days != 30 {
		t.Fatal("production policy changed")
	}
	at := time.Date(2026, 5, 16, 15, 30, 0, 0, time.UTC)
	dir := t.TempDir()
	for name, size := range map[string]int{"2026-04-15.0.log.gz": 1, "2026-05-15.0.log.gz": 8000, "2026-05-16.0.log.gz": 3000, "2020-03-01.not-managed.log.gz": 1} {
		if e := os.WriteFile(filepath.Join(dir, name), make([]byte, size), 0600); e != nil {
			t.Fatal(e)
		}
	}
	a, e := open(dir, policy{128, 10240, 30, func() time.Time { return at }})
	if e != nil {
		t.Fatal(e)
	}
	if e = a.Close(); e != nil {
		t.Fatal(e)
	}
	for _, n := range []string{"2026-04-15.0.log.gz", "2026-05-15.0.log.gz"} {
		if _, e = os.Stat(filepath.Join(dir, n)); !os.IsNotExist(e) {
			t.Fatalf("%s was not pruned", n)
		}
	}
	for _, n := range []string{"2026-05-16.0.log.gz", "2020-03-01.not-managed.log.gz", "application.log"} {
		if _, e = os.Stat(filepath.Join(dir, n)); e != nil {
			t.Fatal(e)
		}
	}
}
func TestConcurrentArchiveAndRecovery(t *testing.T) {
	dir := t.TempDir()
	clock := time.Now().UTC()
	if err := os.WriteFile(filepath.Join(dir, clock.AddDate(0, 0, -1).Format(time.DateOnly)+".0.log"), []byte("carry\n"), 0600); err != nil {
		t.Fatal(err)
	}
	a, err := open(dir, policy{48, 1 << 20, 30, func() time.Time { return clock }})
	if err != nil {
		t.Fatal(err)
	}
	var group sync.WaitGroup
	var pending []string
	for n := 0; n < 100; n++ {
		row := fmt.Sprintf("request-%03d", n)
		pending = append(pending, row)
		group.Add(1)
		go func() {
			defer group.Done()
			if _, e := fmt.Fprintln(a, row); e != nil {
				t.Error(e)
			}
		}()
	}
	group.Wait()
	if e := a.Close(); e != nil {
		t.Fatal(e)
	}
	// Simulate a new day with the previous log still open at shutdown.
	next := clock.AddDate(0, 0, 1)
	a, err = open(dir, policy{48, 1 << 20, 30, func() time.Time { return next }})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = io.WriteString(a, "next\n"); err != nil {
		t.Fatal(err)
	}
	if err = a.Close(); err != nil {
		t.Fatal(err)
	}
	history, _ := filepath.Glob(filepath.Join(dir, "*.gz"))
	if len(history) < 10 {
		t.Fatal("missing archives")
	}
	var b strings.Builder
	for _, path := range history {
		f, e := os.Open(path)
		if e != nil {
			t.Fatal(e)
		}
		z, e := gzip.NewReader(f)
		if e != nil {
			t.Fatal(e)
		}
		if _, e = io.Copy(&b, z); e != nil {
			t.Fatal(e)
		}
		z.Close()
		f.Close()
	}
	got := strings.Fields(b.String())
	pending = append(pending, "carry")
	sort.Strings(got)
	sort.Strings(pending)
	if strings.Join(pending, ",") != strings.Join(got, ",") {
		t.Fatalf("compressed archive did not preserve all messages (%d)", len(got))
	}
	if data, e := os.ReadFile(filepath.Join(dir, "application.log")); e != nil || string(data) != "next\n" {
		t.Fatal("current segment")
	}
}
func TestReadOnlyLegacyDirectory(t *testing.T) {
	dir := t.TempDir()
	// A file in place of a directory forces the same error even when run as root.
	blocked := filepath.Join(dir, "blocked")
	if e := os.WriteFile(blocked, []byte("keep"), 0600); e != nil {
		t.Fatal(e)
	}
	t.Setenv("LOG_DIR", blocked)
	t.Setenv("LOG_LEVEL", "info")
	end := Start(dir)
	slog.Debug("poll")
	slog.Info("persist")
	end()
	data, e := os.ReadFile(filepath.Join(dir, "logs/application.log"))
	if e != nil || !strings.Contains(string(data), "persist") || strings.Contains(string(data), "poll") {
		t.Fatal("log fallback")
	}
	if d, _ := os.ReadFile(blocked); string(d) != "keep" {
		t.Fatal("legacy path was changed")
	}
}
