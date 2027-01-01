package oplog

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type failingOutput int

func (n failingOutput) Write([]byte) (int, error) { return int(n), io.ErrUnexpectedEOF }
func (failingOutput) Close() error                { return nil }

func TestFileFailoverDoesNotRepeatPartialMessages(t *testing.T) {
	for _, written := range []failingOutput{0, 4} {
		dir := t.TempDir()
		w := fileOutput{remaining: []string{dir}, active: written}
		n, err := io.WriteString(&w, "first\n")
		if written == 0 && (err != nil || n != 6) || written > 0 && (n != 4 || !errors.Is(err, io.ErrUnexpectedEOF)) {
			t.Fatal(n, err)
		}
		if _, err = io.WriteString(&w, "next\n"); err != nil {
			t.Fatal(err)
		}
		w.close()
		want := "next\n"
		if written == 0 {
			want = "first\n" + want
		}
		if data, err := os.ReadFile(filepath.Join(dir, "application.log")); err != nil || string(data) != want {
			t.Fatal(string(data), err)
		}
	}
}

func TestRuntimeRotationFailure(t *testing.T) {
	dir := t.TempDir()
	primary := filepath.Join(dir, "primary")
	state := filepath.Join(dir, "state")
	t.Setenv("LOG_DIR", primary)
	a, err := open(primary, policy{limit: 8, history: 512, days: 30, now: time.Now})
	if err != nil {
		t.Fatal(err)
	}
	w := fileOutput{remaining: destinations(state)[1:], active: a}
	if _, err := io.WriteString(&w, "old\n"); err != nil {
		t.Fatal(err)
	}
	// Make rotation fail independently of the UID of the test runner.
	if err := os.Rename(primary, primary+".old"); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(&w, "on-rotation\n"); err != nil {
		t.Fatal(err)
	}
	w.close()
	data, err := os.ReadFile(filepath.Join(state, "logs", "application.log"))
	if err != nil || string(data) != "on-rotation\n" {
		t.Fatal(string(data), err)
	}
	t.Setenv("LOG_DIR", "-")
	if len(destinations(state)) != 0 || !strings.Contains(Preflight(state), "仅控制台") {
		t.Fatal("unexpected file target")
	}
}

func TestRestartRetentionEvidence(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	old := now.AddDate(0, 0, -45)
	put := func(name, contents string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(p, old, old); err != nil {
			t.Fatal(err)
		}
		return p
	}
	base := now.Format(time.DateOnly)
	older := old.Format(time.DateOnly)
	for _, n := range []string{base + ".2.log", older + ".0.log", older + ".1.log"} {
		if err := compress(put(n, "original")); err != nil {
			t.Fatal(err)
		}
		put(n, "original")
	}
	put(older+".0.log", "different")
	put(older+".1.log.gz", "incomplete")
	put(".archive-123.tmp", "stale")
	put(".archive-label.tmp", "other")
	fresh := put(".archive-321.tmp", "recent")
	if err := os.Chtimes(fresh, now, now); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LOG_DIR", dir)
	usage := Preflight(t.TempDir())
	if !strings.Contains(usage, "临时归档 11 字节") || !strings.Contains(usage, "未压缩原卷 25 字节") {
		t.Fatal(usage)
	}
	a := &archive{dir: dir, policy: standard, day: base}
	a.maintain()
	for _, name := range []string{".archive-123.tmp", base + ".2.log"} {
		if _, e := os.Lstat(filepath.Join(dir, name)); !os.IsNotExist(e) {
			t.Fatal(name, e)
		}
	}
	for _, name := range []string{".archive-label.tmp", ".archive-321.tmp", base + ".2.log.gz", older + ".0.log", older + ".0.log.gz", older + ".1.log", older + ".1.log.gz"} {
		if _, e := os.Stat(filepath.Join(dir, name)); e != nil {
			t.Fatal(name, e)
		}
	}
	if data, e := os.ReadFile(filepath.Join(dir, older+".0.log")); e != nil || !bytes.Equal(data, []byte("different")) {
		t.Fatal("different raw lost")
	}
	put(base+".9.log", "raw")
	for _, want := range []string{".10.log", ".11.log"} {
		next, e := a.next()
		if e != nil || next != filepath.Join(dir, base+want) {
			t.Fatal(next, e)
		}
	}
}
