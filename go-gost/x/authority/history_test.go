package authority

import (
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/testkit"
	"testing"
)

func TestPhysicalSuccessWindow(t *testing.T) {
	for _, n := range []int{28, 48} {
		m, opts, a, w, adapter := setup(t)
		ready(t, m, a)
		var first, penultimate wire.Authority
		for i := 0; i < n; i++ {
			a.Permit.AuthorityRev = int64(i + 5)
			a.LimiterRev = int64(i / 4)
			testkit.Sign(&a, "op-1")
			if i == 0 {
				first = a
			}
			if i == n-2 {
				penultimate = a
			}
			v, e := m.apply("one", a, w, true)
			if e != nil || v.Result != "APPLIED" || len(m.data.Steps.Results) != min(i+1, 2) {
				t.Fatal(i, v, e)
			}
		}
		starts := adapter.starts
		if err := m.disk.Seal(m.data, opts.Ledger, m.Clock()+1); err != nil {
			t.Fatal(err)
		}
		opts.Now = m.Clock() + 2
		opts.Initialize = false
		opts.Boot = "again"
		disk, s, ok, e := Open(m.disk.dir, opts)
		t.Cleanup(func() { _ = disk.Close() })
		if e != nil || !ok {
			t.Fatal(e, ok)
		}
		if s.Steps.Results[first.Step.CommandID].Step != first.Step || s.Steps.Results[a.Step.CommandID].Step != a.Step || len(s.Pending) != 0 {
			t.Fatal("lost durable proof")
		}
		m = New(disk, s, adapter)
		m.Clock = func() int64 { return opts.Now + 1 }
		if err := m.Session("one", opts.Site); err != nil {
			t.Fatal(err)
		}
		ready(t, m, a)
		if _, e = m.apply("one", penultimate, w, true); e == nil {
			t.Fatal("accepted superseded grant")
		}
		if v, e := m.apply("one", a, w, true); e != nil || v.Result != "APPLIED" || adapter.starts != starts {
			t.Fatal(e, v)
		}
		t.Logf("%d grants, first and latest survive restart, replay installs = %d", n, adapter.starts-starts)
	}
}

func TestStopProofNotAResultCache(t *testing.T) {
	m, opt, a, w, eng := setup(t)
	ready(t, m, a)
	if _, err := m.apply("one", a, w, true); err != nil {
		t.Fatal(err)
	}
	x := testkit.Deny(a)
	r, err := m.Restrict("one", wire.RestrictAuthority{Site: opt.Site, Items: []wire.Restriction{x}})
	if err != nil || r.Items[0].Result != "BLOCKED" {
		t.Fatal(err)
	}
	delete(m.data.Steps.Results, x.Step.CommandID)
	touch(&m.changed.result, x.Step.CommandID)
	if err = m.persist(); err != nil {
		t.Fatal(err)
	}
	var saved Snapshot
	if err = m.disk.loadInto(&saved); err != nil {
		t.Fatal(err)
	}
	stop := saved.Stops[x.Scope.Key()]
	if stop.Proof == "" || stop.Step != x.Step || stop.Result != "BLOCKED" || !saved.Records[x.Scope.Key()].Stopped || saved.Restrictions[x.Scope.Key()] != x {
		t.Fatal(stop)
	}
	if _, e := m.apply("one", a, w, true); e == nil || eng.starts != 1 {
		t.Fatal("old allow reopened")
	}
}

func TestTwoMembersWalletReplay(t *testing.T) {
	m, _, a, w, eng := setup(t)
	ready(t, m, a)
	b := a
	b.Scope.Object.Role = "relay"
	b.Scope.Object.ResourceID = "second"
	b.Meters = nil
	testkit.Sign(&b, "relay")
	send := func(a wire.Authority, w wire.Wallet) wire.Applied {
		r, e := m.Sync("one", wire.SyncAuthority{Site: a.Scope.Object.Site, Page: wire.Part{Part: 1, Parts: 1, BatchID: wire.ID(), SyncRev: a.Step.TargetRev, Full: true, Complete: true}, Wallet: &w, Items: []wire.Authority{a}})
		if e != nil || len(r.Items) != 1 {
			t.Fatal(e, r)
		}
		return r.Items[0]
	}
	first := send(a, w)
	if first.Result != "APPLIED" {
		t.Fatal(first)
	}
	next := w
	next.UserBalance.BalanceRev++
	next.UserBalance.RemainingBytes -= 1024
	next.Cursors = append([]wire.Cursor(nil), w.Cursors...)
	next.Cursors[0].Seq++
	next.Cursors[0].Digest = "accepted"
	next.SnapshotID = next.Sum()
	old := b
	b.Permit.SnapshotID = next.SnapshotID
	b.Permit.AuthorityRev++
	testkit.Sign(&b, "relay")
	if r := send(b, next); r.Result != "APPLIED" {
		t.Fatal(r)
	}
	if r := send(a, w); r.Proof != first.Proof || r.Result != "APPLIED" {
		t.Fatal("lost ack", r)
	}
	if r := send(old, w); r.Result != "UNCONFIRMED" || r.Reason != "wallet_obsolete" {
		t.Fatal("old wallet", r)
	}
	cur := m.data.Wallets[a.Permit.UserID]
	if eng.starts != 2 || cur.SnapshotID != next.SnapshotID || cur.Cursors[0] != next.Cursors[0] || cur.UserBalance.BalanceRev != next.UserBalance.BalanceRev {
		t.Fatal("replayed installation or rolled back balance")
	}
}
