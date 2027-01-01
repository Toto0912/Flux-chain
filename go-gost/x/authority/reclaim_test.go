package authority

import (
	"errors"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
	"github.com/Toto0912/Flux-chain/shared/testkit"
	"slices"
	"strconv"
	"sync"
	"testing"
)

func submit(t *testing.T, m *Manager, h wire.Manifest) (wire.ReclaimReceipt, error) {
	t.Helper()
	pages, e := h.Split()
	if e != nil {
		t.Fatal(e)
	}
	var r wire.ReclaimReceipt
	for _, p := range pages {
		r, e = m.Reclaim("one", 2, p)
		if e != nil {
			return r, e
		}
	}
	return r, nil
}
func confirm(t *testing.T, m *Manager, v wire.Manifest) wire.ReclaimAuthority {
	t.Helper()
	r, e := submit(t, m, v)
	if e != nil || r.Result != wire.Committed || r.Applied == nil || r.Applied.Boundary != v.Boundary {
		return badReceipt(t, r, e)
	}
	q := wire.ReclaimAuthority{Site: v.Site, Action: "confirm", Confirm: r.Applied}
	r, e = m.Reclaim("one", 2, q)
	if e != nil || !r.Confirmed || r.Applied == nil || *r.Applied != *q.Confirm {
		return badReceipt(t, r, e)
	}
	return q
}
func badReceipt(t *testing.T, r wire.ReclaimReceipt, e error) wire.ReclaimAuthority {
	t.Helper()
	t.Fatal(r, e)
	return wire.ReclaimAuthority{}
}
func named(a wire.Authority, op string, n int64) wire.Authority {
	testkit.Sign(&a, op)
	root := a.Step.Root
	root.OpSeq = n
	a.Step = a.Step.Bind(root, a.Scope, a.Payload())
	return a
}
func reopenManager(t *testing.T, m *Manager, opt Startup, a wire.Authority) *Manager {
	t.Helper()
	opt.Initialize = false
	opt.Now += 10
	if e := m.disk.Close(); e != nil {
		t.Fatal(e)
	}
	d, data, _, e := Open(m.disk.dir, opt)
	t.Cleanup(func() { _ = d.Close() })
	if e != nil {
		t.Fatal(e)
	}
	n := New(d, data, m.Adapter)
	n.Clock = func() int64 { return opt.Now + 1 }
	if e = n.Session("one", opt.Site); e != nil {
		t.Fatal(e)
	}
	ready(t, n, a)
	return n
}
func TestRetireAtSameBoundary(t *testing.T) {
	m, opt, a, w, d := setup(t)
	ready(t, m, a)
	x := named(a, "drain", 86)
	y := named(a, "verify", 115)
	z := named(a, "past", 97)
	a1 := wire.Retain(x.Scope, x.Step, "renew", testkit.At+60000)
	b1 := wire.Retain(y.Scope, y.Step, "receipt", 0)
	A := proposed(t, opt.Site, wire.Manifest{}, a1, b1)
	B := proposed(t, opt.Site, A, b1)
	C := proposed(t, opt.Site, B)
	aConfirm := confirm(t, m, A)
	v := m.data.Version
	for _, item := range []wire.Authority{y, z} {
		r, e := m.apply("one", item, w, true)
		if item.Step == y.Step && !errors.Is(e, wire.ErrReconcile) || item.Step == z.Step && (e != nil || !r.ClosedFor(item.Scope, item.Step)) {
			t.Fatal(e, r)
		}
	}
	if d.reads+d.starts != 0 || v != m.data.Version {
		t.Fatal("history caused an effect")
	}
	confirm(t, m, B)
	if _, e := submit(t, m, proposed(t, opt.Site, B, a1, b1)); !errors.Is(e, wire.ErrConflict) {
		t.Fatal("restored exception")
	}
	pending, e := submit(t, m, C)
	if e != nil || pending.Confirmed {
		t.Fatal(pending, e)
	}
	r, e := m.Reclaim("one", 2, aConfirm)
	if e != nil || r.Confirmed || r.Applied.Boundary != C.Boundary {
		t.Fatal("old notice authorized deletion")
	}
	m = reopenManager(t, m, opt, a)
	confirmed := confirm(t, m, C)
	version := m.data.Version
	for _, v := range []wire.Manifest{A, B, C} {
		r, e := submit(t, m, v)
		if e != nil || !r.Confirmed || r.Applied == nil || *r.Applied != *confirmed.Confirm {
			t.Fatal("replay advanced", r, e)
		}
	}
	for _, v := range []wire.Authority{x, y, z} {
		r, e := m.apply("one", v, w, true)
		if e != nil || !r.ClosedFor(v.Scope, v.Step) {
			t.Fatal(r, e)
		}
		if !m.staleWallet("one", v).ClosedFor(v.Scope, v.Step) {
			t.Fatal("stale cache")
		}
	}
	if version != m.data.Version || d.reads+d.starts != 0 || m.data.History.Current.Through != 120 || len(m.data.History.Current.Keep) != 0 {
		t.Fatal("changed")
	}
}
func TestRejectMissingAndLateBatch(t *testing.T) {
	m, opt, a, w, _ := setup(t)
	ready(t, m, a)
	if _, e := m.apply("one", a, w, true); e != nil {
		t.Fatal(e)
	}
	bad := proposed(t, opt.Site, wire.Manifest{})
	r, e := submit(t, m, bad)
	if e != nil || r.Rejected == nil || r.Applied != nil || r.Difference == "" || r.Result != wire.NeedsRecheck {
		t.Fatal(r, e)
	}
	m = reopenManager(t, m, opt, a)
	stop := testkit.Deny(a)
	if _, e = m.restrict("one", opt.Site, stop); e != nil {
		t.Fatal(e)
	}
	v := m.data.Version
	if r, e = submit(t, m, bad); e != nil || r.Result != wire.NeedsRecheck || r.Applied != nil || v != m.data.Version {
		t.Fatal("late batch", e)
	}
	if _, e = submit(t, m, proposed(t, opt.Site, wire.Manifest{})); !errors.Is(e, wire.ErrConflict) {
		t.Fatal("batch reuse", e)
	}
	good, e := wire.NewManifest(opt.Site, 2, 120, "", nil)
	if e != nil {
		t.Fatal(e)
	}
	confirm(t, m, good)
	before := m.data.Version
	x, e := m.restrict("one", opt.Site, stop)
	if e != nil || !x.ClosedFor(stop.Scope, stop.Step) || m.data.Version != before {
		t.Fatal("stop replay", x, e)
	}
}
func TestReclaimBeforeOldResultAndWriteFailure(t *testing.T) {
	m, opt, a, _, d := setup(t)
	ready(t, m, a)
	m.Adapter = &cancelEngine{d}
	b := wire.Bundle{Services: []gost.ServiceConfig{{Name: a.Meters[0].ServiceName}}}
	a.Scope.ConfigDigest = b.Digest()
	c := wire.ResourceCommand{Scope: a.Scope, Bundle: &b, Meters: a.Meters}
	c.Sign("config", "prepare", "prepare")
	testkit.Bind(&c)
	end := wire.ResourceCommand{Scope: a.Scope}
	end.Sign("config", "cancel", "cancel")
	testkit.Bind(&end)
	for _, x := range []wire.ResourceCommand{c, end} {
		if _, e := m.execute("one", x); e != nil {
			t.Fatal(e)
		}
	}
	close := proposed(t, opt.Site, wire.Manifest{})
	original := m.data.Version
	leave, _, e := m.enter("one", wire.Applied{Scope: c.Scope, Step: c.Step})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = submit(t, m, close); !errors.Is(e, wire.ErrReconcile) || original != m.data.Version {
		t.Fatal("closed during execution")
	}
	leave()
	m.disk.beforeCommit = func() error { return errors.New("write failed") }
	if x, e := submit(t, m, close); e == nil || x.Applied != nil || original != m.data.Version {
		t.Fatal("false ack")
	}
	m = reopenManager(t, m, opt, a)
	r, e := submit(t, m, close)
	if e != nil || r.Applied == nil || r.Confirmed {
		t.Fatal(r, e)
	}
	m = reopenManager(t, m, opt, a)
	for _, x := range []wire.ResourceCommand{c, end} {
		result, e := m.execute("one", x)
		if e != nil || !result.ClosedFor(x.Scope, x.Step) || *result.Closed != *r.Applied {
			t.Fatal("cached result before boundary", e, result)
		}
	}
	if len(m.data.Steps.Results) != 2 || m.data.History.Confirmed {
		t.Fatal("premature deletion")
	}
	confirm(t, m, close)
}

func TestAssemblyRecoveryAndDrain(t *testing.T) {
	m, opt, a, w, d := setup(t)
	ready(t, m, a)
	a = named(a, "stable", 86)
	list := []wire.Retained{wire.Retain(a.Scope, a.Step, "renew", 0)}
	for i := 1; i <= 1800; i++ {
		old := a.Scope
		old.Object.ResourceID = "service-" + strconv.Itoa(i)
		list = append(list, wire.Retain(old, a.Step, "renew", 0))
	}
	h := proposed(t, opt.Site, wire.Manifest{}, list...)
	parts, e := h.Split()
	if e != nil || len(parts) < 2 {
		t.Fatal(e, len(parts))
	}
	base := m.data.Version
	if v, e := m.Reclaim("one", 2, parts[0]); e != nil || v.Result != "PART" || v.Applied != nil {
		t.Fatal(v, e)
	}
	if m.data.History.Commit != 0 || m.data.Version != base {
		t.Fatal("incomplete allocation")
	}
	m.Disconnect("one")
	if e = m.Session("one", opt.Site); e != nil {
		t.Fatal(e)
	}
	ready(t, m, a)
	if _, e = m.Reclaim("one", 2, parts[1]); e == nil {
		t.Fatal("cross-session assembly")
	}
	other := proposed(t, opt.Site, wire.Manifest{}, list...)
	mixed, _ := other.Split()
	if _, e = m.Reclaim("one", 2, parts[0]); e != nil {
		t.Fatal(e)
	}
	if _, e = m.Reclaim("one", 2, mixed[1]); e == nil {
		t.Fatal("cross-manifest assembly")
	}
	confirm(t, m, h)
	if _, e = submit(t, m, other); !errors.Is(e, wire.ErrConflict) {
		t.Fatal("reused identifier")
	}
	if _, e = m.apply("one", a, w, true); e != nil {
		t.Fatal(e)
	}
	next := a
	next.Permit.AuthorityRev++
	next = named(next, "stable", 86)
	if _, e = m.apply("one", next, w, true); e != nil {
		t.Fatal(e)
	}
	m.Adapter = &cancelEngine{d}
	old := wire.ResourceCommand{Scope: a.Scope}
	old.Sign("stable", "cancel", "cancel")
	old.Step = old.Step.Bind(a.Step.Root, old.Scope, old.Payload())
	if v, e := m.execute("one", old); e != nil || !v.ClosedFor(old.Scope, old.Step) {
		t.Fatal("inactive child", v, e)
	}
	// A confirmed end on the original member narrows future renewals.
	deadline := testkit.At + 60000
	live := m.data.Records[a.Scope.Key()]
	live.Until = deadline
	m.data.Records[a.Scope.Key()] = live
	m.resource(a.Scope.Key())
	if e = m.persist(); e != nil {
		t.Fatal(e)
	}
	b := proposed(t, opt.Site, h, wire.Retain(next.Scope, next.Step, "renew", deadline))
	confirm(t, m, b)
	next.Permit.AuthorityRev++
	next.Permit.DrainUntil = deadline + 30000
	next = named(next, "stable", 86)
	if _, e = m.apply("one", next, w, true); !errors.Is(e, wire.ErrRestricted) {
		t.Fatal("longer drain", e)
	}
	next.Permit.DrainUntil = deadline
	next = named(next, "stable", 86)
	if v, e := m.apply("one", next, w, true); e != nil || v.AppliedUntil != deadline {
		t.Fatal(v, e)
	}
	c := proposed(t, opt.Site, b, wire.Retain(next.Scope, next.Step, "receipt", 0))
	if !c.Extends(b) || proposed(t, opt.Site, c, wire.Retain(next.Scope, next.Step, "renew", deadline)).Extends(c) {
		t.Fatal("receipt changed execution rights")
	}
}

func TestSweepRecovery(t *testing.T) {
	m, opt, a, w, d := setup(t)
	ready(t, m, a)
	m.Adapter = &cancelEngine{d}
	var first wire.ResourceCommand
	for i := 1; i <= 40; i++ {
		v := a.Scope
		v.Object.ResourceID = "test-" + strconv.Itoa(i)
		c := wire.ResourceCommand{Scope: v}
		c.Sign("config-"+strconv.Itoa(i), "cancel", "cancel")
		testkit.Bind(&c)
		if i == 1 {
			first = c
		}
		if _, e := m.execute("one", c); e != nil {
			t.Fatal(e)
		}
	}
	if _, e := m.apply("one", a, w, true); e != nil {
		t.Fatal(e)
	}
	v := proposed(t, opt.Site, wire.Manifest{}, wire.Retain(a.Scope, a.Step, "renew", 0))
	if _, e := submit(t, m, v); e != nil {
		t.Fatal(e)
	}
	expect := 41
	if n, e := m.sweep(); e != nil || n != 0 || len(m.data.Steps.Results) != expect {
		t.Fatal("premature", n, e)
	}
	confirm(t, m, v)
	if n, e := m.sweep(); e != nil || n != 32 || len(m.data.Steps.Results) != expect-32 {
		t.Fatal(n, e, len(m.data.Steps.Results))
	}
	marker := m.data.History.Cursor
	m = reopenManager(t, m, opt, a)
	if marker == "" || m.data.History.Cursor != marker {
		t.Fatal("lost sweep cursor")
	}
	if n, e := m.sweep(); e != nil || n != 0 {
		t.Fatal("no active session yet")
	}
	if _, e := m.Reclaim("one", 2, wire.ReclaimAuthority{Site: opt.Site, Action: "query"}); e != nil {
		t.Fatal(e)
	}
	total := 32
	for i := 0; i < 9 && m.data.History.Cursor != ""; i++ {
		n, e := m.sweep()
		if e != nil || n > 32 {
			t.Fatal(n, e)
		}
		total += n
	}
	if total != 120 || m.data.History.Cursor != "" || len(m.data.Steps.Results) != 1 || len(m.data.Steps.Roots) != 1 || len(m.data.Steps.Intents) != 1 || len(m.data.Bundles) != 0 || len(m.data.Records) != 1 || len(m.data.Wallets) != 1 {
		t.Fatalf("lost current or kept expired: %d %d %d", total, len(m.data.Bundles), len(m.data.Steps.Results))
	}
	version := m.data.Version
	if r, e := m.execute("one", first); e != nil || !r.ClosedFor(first.Scope, first.Step) || version != m.data.Version {
		t.Fatal("replayed old effect", r, e)
	}
}
func TestNoAbandonedResourceLock(t *testing.T) {
	m, _, a, _, _ := setup(t)
	unblock := m.lock(a.Scope)
	var group sync.WaitGroup
	count := 0
	for j := 0; j < 3; j++ {
		group.Add(1)
		go func() { defer group.Done(); release := m.lock(a.Scope); count++; release() }()
	}
	if !m.occupied(a.Scope) {
		t.Fatal("lock abandoned")
	}
	unblock()
	group.Wait()
	if count != 3 || len(m.locks) != 0 {
		t.Fatal(count, len(m.locks))
	}
}

func TestSharedRootKeepsOnlyStandbyAndDrain(t *testing.T) {
	m, opt, a, w, d := setup(t)
	m.Adapter = &cancelEngine{d}
	bundle := wire.Bundle{Services: []gost.ServiceConfig{{Name: a.Meters[0].ServiceName}}}
	a.Scope.ConfigDigest = bundle.Digest()
	a = named(a, "standby", 86)
	ready(t, m, a)
	x := wire.ResourceCommand{Scope: a.Scope, Bundle: &bundle, Meters: a.Meters}
	x.Sign("standby", "prepare", "first")
	x.Step = x.Step.Bind(a.Step.Root, x.Scope, x.Payload())
	if res, e := m.execute("one", x); e != nil || res.Result != "DONE" {
		t.Fatal("prepare", e)
	}
	if _, e := m.apply("one", a, w, true); e != nil {
		t.Fatal("standby", e)
	}
	b := a
	b.Scope.Object.Role = "relay"
	b.Scope.Object.ResourceID = "draining"
	b.Meters = nil
	end := testkit.At + 60000
	b.Permit.DrainUntil = end
	b = named(b, "old", 86)
	b.Step = b.Step.Bind(a.Step.Root, b.Scope, b.Payload())
	if v, e := m.apply("one", b, w, true); e != nil || v.AppliedUntil != end {
		t.Fatal("drain", e)
	}
	h := proposed(t, opt.Site, wire.Manifest{}, wire.Retain(a.Scope, a.Step, "renew", 0), wire.Retain(b.Scope, b.Step, "renew", end))
	confirm(t, m, h)
	if _, e := m.sweep(); e != nil {
		t.Fatal(e)
	}
	if _, ok := m.data.Steps.Results[x.Step.CommandID]; ok {
		t.Fatal("obsolete prepare retained")
	}
	count := d.starts
	if z, e := m.execute("one", x); e != nil || !z.ClosedFor(x.Scope, x.Step) || d.starts != count {
		t.Fatal("replayed preparation", e)
	}
	for _, v := range []wire.Authority{a, b} {
		v.Permit.AuthorityRev++
		v = named(v, v.Step.OpID, 86)
		v.Step = v.Step.Bind(a.Step.Root, v.Scope, v.Payload())
		got, e := m.apply("one", v, w, true)
		if e != nil || got.Result != "APPLIED" || v.Step.OpID == "old" && got.AppliedUntil != end {
			t.Fatal("lost continuing member", v.Step.OpID, e)
		}
	}
}

type retireEngine struct{ *cancelEngine }

func (e *retireEngine) Execute(c wire.ResourceCommand, p Prepared) (wire.ResourceProof, error) {
	if c.Step.Action == "retire" {
		return wire.ResourceProof{}, nil
	}
	return e.cancelEngine.Execute(c, p)
}

func TestOwnerFloorReleaseAfterSweep(t *testing.T) {
	m, opt, a, w, d := setup(t)
	m.Adapter = &retireEngine{&cancelEngine{d}}
	a.Scope.Object.Role = "exit"
	a.Meters = nil
	b := wire.Bundle{Services: []gost.ServiceConfig{{Name: "exit"}}}
	a.Scope.ConfigDigest = b.Digest()
	a = named(a, "existing", 1)
	ready(t, m, a)
	prep := wire.ResourceCommand{Scope: a.Scope, Bundle: &b}
	prep.Sign("existing", "prepare", "prepare")
	testkit.Bind(&prep)
	if _, err := m.execute("one", prep); err != nil {
		t.Fatal(err)
	}
	if _, err := m.apply("one", a, w, true); err != nil {
		t.Fatal(err)
	}
	deny := testkit.Deny(a)
	if x, err := m.restrict("one", opt.Site, deny); err != nil || x.Result != "BLOCKED" {
		t.Fatal(err, x)
	}
	close := wire.ResourceCommand{Scope: deny.Scope}
	close.Sign("retire", "retire", "retire")
	testkit.Bind(&close)
	if _, err := m.execute("one", close); err != nil {
		t.Fatal(err)
	}
	manifest := proposed(t, opt.Site, wire.Manifest{})
	cp := confirm(t, m, manifest).Confirm
	other := wire.Owner{OwnerKind: "chain", OwnerID: a.Scope.Owner.OwnerID}
	q := wire.ReclaimAuthority{Site: opt.Site, Action: "query", CheckOwners: []wire.Owner{other, a.Scope.Owner}}
	for _, bad := range []wire.ReclaimAuthority{
		{Site: opt.Site, Action: "query", CheckOwners: []wire.Owner{other, other}},
		{Site: opt.Site, Action: "confirm", Confirm: cp, CheckOwners: q.CheckOwners},
	} {
		if _, err := m.Reclaim("one", 2, bad); !errors.Is(err, wire.ErrInvalid) {
			t.Fatal("invalid owner query accepted", err)
		}
	}
	check := func(released bool) {
		t.Helper()
		want := []wire.Owner{other}
		if released {
			want = append(want, a.Scope.Owner)
		}
		v, err := m.Reclaim("one", 2, q)
		if err != nil || !v.Confirmed || v.Applied == nil || *v.Applied != *cp || !slices.Equal(v.ReleasedOwners, want) {
			t.Fatalf("release=%v owners=%v err=%v", released, v.ReleasedOwners, err)
		}
	}
	check(false)
	for i := 0; i < 5 && m.data.History.Cursor != ""; i++ {
		if _, err := m.sweep(); err != nil {
			t.Fatal(err)
		}
	}
	check(true)
	m = reopenManager(t, m, opt, a)
	check(true)
	if x, err := m.apply("one", a, w, true); err != nil || !x.ClosedFor(a.Scope, a.Step) || d.starts != 1 {
		t.Fatal("retired grant reopened", err, x)
	}
	next := a
	next.Scope.Object.Generation++
	next.Scope.PolicyEpoch = deny.Scope.PolicyEpoch + 1
	next.Permit.Mode, next.Permit.Committed = wire.Candidate, false
	next.Permit.ActivationUntil = testkit.At + 90000
	next.Permit.DeniedThrough, next.Permit.ReapproveAfter = deny.DenyRev, deny.DenyRev
	next.Permit.AuthorityRev = deny.DenyRev + 1
	next = named(next, "new", manifest.Through+1)
	if _, err := m.apply("one", next, w, true); !errors.Is(err, wire.ErrReconcile) || d.starts != 1 {
		t.Fatal("a grant may not declare its own denial", err)
	}
	fence := testkit.Deny(next)
	fence.Scope = next.Scope
	fence.Step = fence.Step.Bind(wire.Root{OpSeq: manifest.Through + 2, RootDigest: fence.Step.RootDigest}, fence.Scope, fence.Payload())
	if x, err := m.restrict("one", opt.Site, fence); err != nil || x.Result != "BLOCKED" {
		t.Fatal(err, x)
	}
	check(false)
	if _, err := m.apply("one", next, w, true); err != nil || d.starts != 2 {
		t.Fatal("reapproved candidate failed", err)
	}
}
