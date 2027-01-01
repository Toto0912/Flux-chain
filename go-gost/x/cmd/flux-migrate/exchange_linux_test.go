//go:build linux

package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	h "github.com/Toto0912/Flux-chain/shared/handoff"
)

func fixture(t *testing.T) *session {
	t.Helper()
	pkg := h.Release{From: h.Source, Version: h.Version, Schema: h.Schema, Backend: h.Hash("server"), Frontend: h.Hash("web"), Files: map[string]string{}}
	for _, name := range strings.Fields("VERSION install.sh panel_install.sh docker-compose-v4.yml docker-compose-v6.yml gost.sql 2.0.0.sql schema-1.9.9.tsv schema.tsv migration-2.0.0.json gost-linux-amd64 gost-linux-arm64 flux-migrate-linux-amd64 flux-migrate-linux-arm64") {
		pkg.Files[name] = h.Hash(name)
	}
	s := &session{area: t.TempDir(), key: "fixture-panel", keys: map[int64]string{0: "fixture-panel", 1: "a", 2: "b"}}
	j := journal{Site: h.Site{Batch: "batch-195", Deployment: h.Hash("site"), Release: h.Hash(pkg)}, Root: "/srv/example", Host: h.Hash("panel"), Server: &deployment{}, Manifest: h.Hash("metadata"), Package: pkg}
	if e := s.begin(j); e != nil {
		t.Fatal(e)
	}
	if e := s.localReceipt(h.Ready, "", s.Server); e != nil {
		t.Fatal(e)
	}
	return s
}
func answer(t *testing.T, s *session, n int64, step string) h.Result {
	t.Helper()
	q, e := s.next(step, n)
	if e != nil {
		t.Fatal(e)
	}
	x, e := q.Answer(s.keys[n], h.Hash(n), "amd64", "", h.Hash("observed"), s.Package)
	if e != nil {
		t.Fatal(e)
	}
	return x
}
func TestCollectPerHostResumeAndConflict(t *testing.T) {
	s := fixture(t)
	d := t.TempDir()
	x := answer(t, s, 1, h.Ready)
	y := answer(t, s, 2, h.Ready)
	if e := saveJSON(filepath.Join(d, "1.json"), x); e != nil {
		t.Fatal(e)
	}
	if e := saveJSON(filepath.Join(d, "copy.json"), x); e != nil {
		t.Fatal(e)
	}
	if e := s.collect(d); e != nil || s.have(h.Ready) || len(s.waiting()) != 1 || s.waiting()[0] != 2 {
		t.Fatal(e, s.waiting())
	}
	if _, e := s.next(h.Freeze, 1); e == nil {
		t.Fatal("early shutdown")
	}
	old := s
	s = &session{area: s.area, key: s.key, keys: s.keys}
	if e := s.resume(old.Root, old.Host, old.Release, old.Manifest, true); e != nil {
		t.Fatal(e)
	}
	if s.Receipts[h.Ready][1] != x || s.Requests[h.Ready][2] != y.Request {
		t.Fatal("lost disk state")
	}
	if e := s.accept(y); e != nil || !s.have(h.Ready) {
		t.Fatal(e)
	}
	conflict := answer(t, s, 1, h.Ready)
	if e := s.accept(conflict); e == nil || s.have(h.Ready) || len(s.Conflicts["node/1"]) != 2 {
		t.Fatal("lost conflicting evidence", e)
	}
	if e := s.resolve("node/1", h.Hash(conflict), "verified"); e == nil {
		t.Fatal("replaced the original")
	}
	if e := s.resolve("node/1", h.Hash(x), "inspection27"); e != nil || !s.have(h.Ready) {
		t.Fatal(e)
	}
	s.Isolation = "isolate7"
	if e := s.advance(h.Freeze); e != nil {
		t.Fatal(e)
	}
	z := answer(t, s, 1, h.Freeze)
	if !z.Follows(x) || s.accept(z) != nil || s.accept(x) != nil || s.Phase != h.Freeze {
		t.Fatal("incorrect retry")
	}
	n := len(s.History)
	if s.accept(z) != nil || len(s.History) != n {
		t.Fatal("duplicate caused change")
	}
	if _, e := s.next(h.Activate, 1); e == nil {
		t.Fatal("missing frozen input")
	}
}

func TestRejectChangedLocalState(t *testing.T) {
	s := fixture(t)
	other := &session{area: s.area, key: s.key}
	if other.resume(s.Root, h.Hash("other machine"), s.Release, s.Manifest, true) == nil || other.resume(s.Root, s.Host, s.Release, h.Hash("other build"), true) == nil {
		t.Fatal("different local host or release accepted")
	}
	p := filepath.Join(s.dir, "progress.json")
	v, e := os.ReadFile(p)
	if e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(p, []byte(strings.Replace(string(v), "batch-195", "batch-296", 1)), 0600); e != nil {
		t.Fatal(e)
	}
	if other.resume(s.Root, s.Host, s.Release, s.Manifest, true) == nil {
		t.Fatal("accepted mismatching journal")
	}
}
func TestCancellationAndReentry(t *testing.T) {
	s := fixture(t)
	r := answer(t, s, 1, h.Ready)
	if e := s.accept(r); e != nil {
		t.Fatal(e)
	}
	if e := s.advance(h.Cancel); e != nil {
		t.Fatal(e)
	}
	x := answer(t, s, 1, h.Cancel)
	if !x.Follows(r) || s.accept(x) != nil {
		t.Fatal("cancel")
	}
	if e := s.closePhase("cancelled"); e != nil {
		t.Fatal(e)
	}
	if _, e := os.Stat(filepath.Join(s.area, "in-progress")); !os.IsNotExist(e) {
		t.Fatal("cancel remained active")
	}
	if s.begin(*s.journal) == nil {
		t.Fatal("reused cancelled batch")
	}
}
