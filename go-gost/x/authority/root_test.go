package authority

import (
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
	"github.com/Toto0912/Flux-chain/shared/testkit"
	"testing"
)

type rootReader struct {
	*cancelEngine
	inspections int
}

func (r *rootReader) Execute(x wire.ResourceCommand, v Prepared) (wire.ResourceProof, error) {
	if x.Step.Action != "inspect" {
		return wire.ResourceProof{}, wire.ErrInvalid
	}
	r.inspections++
	return wire.ResourceProof{Verified: &v.Command.Step}, nil
}
func TestMutationRequiresBoundStep(t *testing.T) {
	m, opt, a, w, d := setup(t)
	reader := &rootReader{cancelEngine: &cancelEngine{d}}
	m.Adapter = reader
	ready(t, m, a)
	b := wire.Bundle{Services: []gost.ServiceConfig{{Name: a.Meters[0].ServiceName}}}
	a.Scope.ConfigDigest = b.Digest()
	x := wire.ResourceCommand{Scope: a.Scope, Bundle: &b, Meters: a.Meters}
	x.Sign("op-1", "prepare", "prepare")
	syncCmd := func(c wire.ResourceCommand) (wire.Applied, error) {
		r, e := m.Sync("one", wire.SyncAuthority{Site: opt.Site, Page: wire.Part{BatchID: wire.ID(), Part: 1, Parts: 1, SyncRev: 1, Complete: true, Full: true}, Operation: &c})
		if e != nil {
			return wire.Applied{}, e
		}
		if len(r.Items) != 1 {
			t.Fatal("absent reply")
		}
		return r.Items[0], nil
	}
	if _, e := syncCmd(x); e == nil {
		t.Fatal("legacy operation")
	}
	testkit.Bind(&x)
	if _, e := syncCmd(x); e != nil {
		t.Fatal(e)
	}
	other := x
	other.Scope.ConfigDigest = "wrong"
	if _, e := syncCmd(other); e == nil {
		t.Fatal("changed scope")
	}
	other = x
	other.Scope.MemberDigest = "changed"
	other.Sign("op-1", "prepare", "prepare")
	testkit.Bind(&other)
	if other.Step.CommandID != x.Step.CommandID {
		t.Fatal("fixture")
	}
	if _, e := syncCmd(other); e == nil {
		t.Fatal("different intent")
	}
	other = x
	root := x.Step.Root
	root.OpSeq++
	other.Step = other.Step.Bind(root, x.Scope, x.Payload())
	if _, e := syncCmd(other); e == nil {
		t.Fatal("root changed")
	}
	prior := wire.Fingerprint("history", m.data.Steps)
	q := wire.ResourceCommand{Scope: x.Scope}
	q.Sign("op-1", "inspect", "read")
	for i := 0; i < 2; i++ {
		z, e := syncCmd(q)
		if e != nil || z.Result != "OBSERVED" {
			t.Fatal(e, z.Result)
		}
	}
	if reader.inspections != 2 || wire.Fingerprint("history", m.data.Steps) != prior {
		t.Fatal("read added a command")
	}
	a.Step = a.Step.Bind(wire.Root{}, a.Scope, a.Payload())
	if _, e := m.Sync("one", wire.SyncAuthority{Site: opt.Site, Page: wire.Part{BatchID: "one", Part: 1, Parts: 1, SyncRev: 5, Complete: true, Full: true}, Wallet: &w, Items: []wire.Authority{a}}); e == nil {
		t.Fatal("unbound renewal")
	}
	deny := testkit.Deny(a)
	deny.Step = deny.Step.Bind(wire.Root{}, deny.Scope, deny.Payload())
	if _, e := m.Restrict("one", wire.RestrictAuthority{Site: opt.Site, Items: []wire.Restriction{deny}}); e == nil {
		t.Fatal("unbound stop")
	}
}
