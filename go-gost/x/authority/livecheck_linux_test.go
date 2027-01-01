package authority

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	h "github.com/Toto0912/Flux-chain/shared/handoff"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func TestRunningExchange(t *testing.T) {
	old, opt, _, _, _ := setup(t)
	if e := old.disk.Close(); e != nil {
		t.Fatal(e)
	}
	raw, e := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if e != nil {
		t.Fatal(e)
	}
	opt.Boot = strings.TrimSpace(string(raw))
	dir := old.disk.dir
	d, s, _, e := Open(dir, opt)
	if e != nil {
		t.Fatal(e)
	}
	defer d.Close()
	m := New(d, s, nil)
	area := t.TempDir()
	q := MigrationCheck{Batch: wire.ID(), Phase: h.Commit, Progress: h.Hash("progress"), Build: currentExecutable(), Instance: opt.Site.InstanceID, Node: opt.Site.NodeID, PID: int64(os.Getpid())}
	base := filepath.Join(area, q.Batch)
	if err := os.Mkdir(base, 0700); err != nil {
		t.Fatal(err)
	}
	if e := Atomic(filepath.Join(area, "in-progress"), []byte(q.Batch+"\n")); e != nil {
		t.Fatal(e)
	}
	phase := func() {
		file, e := json.Marshal(map[string]any{"Signature": q.Progress, "Journal": map[string]any{"batch": q.Batch, "Phase": q.Phase, "Role": q.Node,
			"Agent": map[string]string{"NewInstance": q.Instance}, "Package": h.Release{Files: map[string]string{"gost-linux-" + runtime.GOARCH: q.Build}}}})
		if e != nil || Atomic(filepath.Join(base, "progress.json"), file) != nil {
			t.Fatal(e)
		}
	}
	phase()
	serve := func() func() {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { defer close(done); m.serveMigration(ctx, area) }()
		return func() { cancel(); <-done }
	}
	probe := func(q MigrationCheck, ok bool) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		site, e := CheckRunning(ctx, dir, area, q)
		if (e == nil) != ok || ok && site != opt.Site {
			t.Fatal(q.Phase, e)
		}
		for _, f := range []string{challengeFile, answerFile, challengeFile + ".bak", answerFile + ".bak"} {
			if _, e := os.Stat(filepath.Join(base, f)); !errors.Is(e, os.ErrNotExist) {
				t.Fatal("transient file", f)
			}
		}
	}
	stop := serve()
	probe(q, true)
	probe(q, true)
	previous := q
	q.Phase = h.Complete
	q.Progress = h.Hash("final")
	phase()
	probe(previous, false)
	probe(q, true)
	other := q
	other.Instance = "another"
	probe(other, false)
	stop()
	// An authenticated response to yesterday's challenge, even in the same
	// run, is unusable. Reproduce an interrupted CLI and a missing answer.
	box := &Disk{dir: base, key: d.key, write: Atomic}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() { _, e := CheckRunning(ctx, dir, area, q); result <- e }()
	var live challenge
	for box.read(challengeFile, &live) != nil {
		select {
		case <-ctx.Done():
			t.Fatal("no challenge")
		case <-time.After(time.Millisecond * 10):
		}
	}
	if _, e = m.confirmLive(area, live); e != nil {
		t.Fatal(e)
	}
	for _, fault := range []string{"old boot", "old run", "old build", "other process", "inactive batch"} {
		bad := live
		switch fault {
		case "old boot":
			bad.Boot = "other"
		case "old run":
			bad.Run--
		case "old build":
			bad.Build = h.Hash("other")
		case "other process":
			bad.PID++
		case "inactive batch":
			bad.Batch = wire.ID()
		}
		if _, e = m.confirmLive(area, bad); e == nil {
			t.Fatal(fault)
		}
	}
	bad := live
	bad.ID = wire.ID()
	if e = box.save(answerFile, observation{Challenge: bad, Version: d.version, At: time.Now().UnixMilli()}); e != nil {
		t.Fatal(e)
	}
	if !errors.Is(<-result, wire.ErrReconcile) {
		t.Fatal("accepted stale response")
	}
	short, done := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer done()
	if _, err := CheckRunning(short, dir, area, q); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	// Resume the same phase after a timeout without another writer.
	stop = serve()
	probe(q, true)
	stop()
	if d.run.Run != 2 || d.version != s.Version {
		t.Fatal("verification changed control state")
	}
}
