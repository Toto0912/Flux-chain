package authority

import (
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/testkit"
	"strings"
	"testing"
)

func proposed(t *testing.T, s wire.Site, prior wire.Manifest, keep ...wire.Retained) wire.Manifest {
	t.Helper()
	m, e := wire.NewManifest(s, prior.BatchNo+1, max(120, prior.Through), prior.Digest, keep)
	if e != nil {
		t.Fatal(e)
	}
	return m
}
func TestReferenceComparison(t *testing.T) {
	m, opt, a, w, d := setup(t)
	ready(t, m, a)
	if _, e := m.apply("one", a, w, true); e != nil {
		t.Fatal(e)
	}
	stop := testkit.Deny(a)
	old := wire.Manifest{}
	missing := proposed(t, opt.Site, old)
	refer := wire.Retain(a.Scope, a.Step, "renew", 0)
	keep := proposed(t, opt.Site, old, refer)
	before := m.data.Version
	if !strings.HasPrefix(m.differenceLocked(missing), "active:") || m.differenceLocked(keep) != "" {
		t.Fatal("active not protected")
	}
	swapped := a.Scope
	swapped.Object.Generation++
	if m.differenceLocked(proposed(t, opt.Site, old, wire.Retain(swapped, a.Step, "renew", 0))) == "" {
		t.Fatal("wrong generation")
	}
	r := wire.Applied{Scope: stop.Scope, Step: stop.Step, Result: "PENDING"}
	if e := m.remember(r); e != nil {
		t.Fatal(e)
	}
	if !strings.HasPrefix(m.differenceLocked(keep), "pending:") {
		t.Fatal("pending stop missed")
	}
	waiting := proposed(t, opt.Site, old, refer, wire.Retain(stop.Scope, stop.Step, "retry", 0))
	if why := m.differenceLocked(waiting); why != "" {
		t.Fatal(why)
	}
	if m.data.Version != before || d.starts != 1 || d.stops != 0 {
		t.Fatal("compare changed live state")
	}
	if _, e := m.restrict("one", opt.Site, stop); e != nil {
		t.Fatal(e)
	}
	if why := m.differenceLocked(missing); why != "" {
		t.Fatal(why)
	}
	m.failedStops.Store(a.Scope.Key(), m.data.Records[a.Scope.Key()])
	if !strings.HasPrefix(m.differenceLocked(missing), "stop:") {
		t.Fatal("missed outstanding stop")
	}
}
