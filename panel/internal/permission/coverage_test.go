package permission

import (
	"fmt"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/testkit"
	"testing"
	"time"
)

func TestFinalCoverageSession(t *testing.T) {
	a, w := testkit.Sample()
	site := a.Scope.Object.Site
	for i := 0; i < 64; i++ {
		c := w.Cursors[0]
		c.Stream.StreamID = fmt.Sprint("old-", i)
		c.Seq = 2
		c.Final = true
		c.Digest = wire.Fingerprint("closed", c.Stream)
		w.Cursors = append(w.Cursors, c)
	}
	w.SnapshotID = w.Sum()
	if !w.Valid() {
		t.Fatal("invalid wallet")
	}
	var f finalCoverage
	assert := func(sid string, src wire.Wallet, n int) {
		f.reduce(site, sid, &src)
		if len(src.Cursors) != n || src.SnapshotID != src.Sum() || !src.Valid() || src.Cursors[0] != w.Cursors[0] {
			t.Fatal("unexpected reduction", len(src.Cursors))
		}
	}
	receipt := wire.AuthorityReceipt{Site: site, Complete: true, Items: []wire.Applied{{Result: "APPLIED"}}}
	f.observe(site, "first", w, receipt)
	assert("first", w, 65)
	receipt.FinalCoverage = w.SnapshotID
	f.observe(site, "first", w, receipt)
	assert("first", w, 1)
	before := wire.SyncAuthority{Site: site, Page: wire.Part{BatchID: "verify", SyncRev: 3}, Wallet: &w, Items: []wire.Authority{a}}
	after := before
	compact := w
	f.reduce(site, "first", &compact)
	after.Wallet = &compact
	original, e := wire.SplitSync(before, 64)
	if e != nil {
		t.Fatal(e)
	}
	optimized, e := wire.SplitSync(after, 64)
	if e != nil || len(original) != 2 || len(optimized) != 1 {
		t.Fatal(len(original), len(optimized), e)
	}
	t.Logf("renewal cursors %d -> %d, pages %d -> %d", len(w.Cursors), len(compact.Cursors), len(original), len(optimized))
	assert("new", w, 65)
	changed := w
	changed.Cursors = append([]wire.Cursor(nil), w.Cursors...)
	changed.Cursors[1].Seq++
	changed.SnapshotID = changed.Sum()
	assert("first", changed, 65)
	receipt.Items[0].Result = "UNCONFIRMED"
	f.observe(site, "first", w, receipt)
	assert("first", w, 65)
}

func TestSyncBudgetBoundedByPages(t *testing.T) {
	var w wire.Wallet
	msg := wire.SyncAuthority{Wallet: &w}
	check := func(ms int) {
		t.Helper()
		if got := SyncBudget(msg); got != time.Duration(ms)*time.Millisecond {
			t.Fatalf("got %s, expected %d ms", got, ms)
		}
	}
	check(3500)
	w.Cursors = make([]wire.Cursor, 64)
	check(3500)
	w.GrantBalances = make([]wire.Balance, 65)
	check(4000)
	w.Cursors = make([]wire.Cursor, 700)
	check(8500)
	msg.Items = make([]wire.Authority, 1601)
	check(15000)
}
