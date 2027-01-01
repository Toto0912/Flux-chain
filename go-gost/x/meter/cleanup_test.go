package meter

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestMeterCleanupAfterRestart(t *testing.T) {
	for _, engine := range []string{"gost", "nftables"} {
		for _, tc := range []struct {
			name string
			fail int
		}{{"/both", 1}, {"/wal-only", 2}} {
			t.Run(engine+tc.name, func(t *testing.T) {
				h := newBook(t, engine, "1")
				h.must(h.Seal(h.read(60000, 1200, 2400), false, "", ""))
				pending := h.next()
				h.must(h.Compact())
				calls := 0
				h.journal.hook = func(step string) error {
					if step == "cleanup" {
						calls++
						if calls == tc.fail {
							return os.ErrPermission
						}
					}
					return nil
				}
				h.must(h.Compact())
				j := h.journal
				old := j.file(j.Generation-2, "wal")
				ref := h.Reference()
				h.must(h.Close())
				check, review, e := Inspect(h.dir, h.m.Stream.Site)
				h.must(e)
				if review != ref || len(check) != 1 || check[0].Sent == nil || check[0].Sent.Digest != pending.Digest {
					t.Fatal("changed backup evidence")
				}
				wrong := h.m.Stream.Site
				wrong.NodeID++
				if _, e := Open(h.dir, wrong, false); !errors.Is(e, ErrUnknown) {
					t.Fatal("wrong owner accepted", e)
				}
				h.restart()
				if _, e := os.Stat(old); e != nil {
					t.Fatal("inspection or open removed an old file before ownership", e)
				}
				h.ResumeCleanup()
				for _, kind := range []string{"gz", "wal"} {
					if _, e := os.Stat(j.file(j.Generation-2, kind)); !os.IsNotExist(e) {
						t.Fatal("not reclaimed", kind, e)
					}
					for _, g := range []uint64{j.Generation - 1, j.Generation} {
						if _, e := os.Stat(j.file(g, kind)); e != nil {
							t.Fatal("removed recovery data", g, kind)
						}
					}
				}
				if h.Reference() != ref || h.next().Digest != pending.Digest {
					t.Fatal("changed pending packet")
				}
				h.confirm(pending)
				h.restart()
				if v := h.Streams[h.m.Stream.Key()].Cursor; v.Seq != pending.Seq || v.Raw != pending.RawEnd {
					t.Fatal("wrong accounting cursor")
				}
			})
		}
	}
}

func TestCleanupOnlyOwnedSparseFiles(t *testing.T) {
	h := newBook(t, "gost", "1")
	for i := 0; i < 17; i++ {
		h.must(h.Compact())
	}
	j := h.journal
	h.must(h.Close())
	// Incomplete cleanup can leave just one member of a pair.
	for _, g := range []uint64{1, 3, 5, 7, 8, 10, 11, 12, 13, 14} {
		h.must(os.WriteFile(j.file(g, "wal"), nil, 0600))
	}
	names := []string{j.file(2, "gz"), j.file(4, "wal"), j.file(j.Generation+2, "wal"), j.file(7, "wal") + ".repair", filepath.Join(h.dir, "meter-6.wal")}
	for _, p := range names {
		h.must(os.WriteFile(p, []byte("retained evidence"), 0600))
	}
	link := j.file(6, "wal")
	if os.Symlink(names[0], link) == nil {
		names = append(names, link)
	}
	h.restart()
	h.ResumeCleanup()
	if _, e := os.Stat(j.file(10, "wal")); !os.IsNotExist(e) {
		t.Error("sparse queue stalled")
	}
	if _, e := os.Stat(j.file(14, "wal")); e != nil {
		t.Error("cleanup budget exceeded")
	}
	h.must(h.Compact())
	if _, e := os.Stat(j.file(14, "wal")); !os.IsNotExist(e) {
		t.Fatal("catch-up did not continue")
	}
	for _, p := range names {
		if _, e := os.Lstat(p); e != nil {
			t.Fatal("unrelated evidence lost", p)
		}
	}
}
