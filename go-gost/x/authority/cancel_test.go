package authority

import (
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
	"github.com/Toto0912/Flux-chain/shared/testkit"
	"testing"
)

type cancelEngine struct{ *fakeEngine }

func (*cancelEngine) Check(wire.ResourceCommand) error { return nil }
func (*cancelEngine) Execute(wire.ResourceCommand, Prepared) (wire.ResourceProof, error) {
	return wire.ResourceProof{}, wire.ErrInvalid
}

func TestCancelUnconfirmedPreparation(t *testing.T) {
	for _, phase := range []string{"delayed", "lost-ack", "already-admitted"} {
		t.Run(phase, func(t *testing.T) {
			m, _, a, w, d := setup(t)
			m.Adapter = &cancelEngine{d}
			b := wire.Bundle{Services: []gost.ServiceConfig{{Name: a.Meters[0].ServiceName}}}
			a.Scope.ConfigDigest = b.Digest()
			ready(t, m, a)
			prepare := wire.ResourceCommand{Scope: a.Scope, Bundle: &b, Meters: a.Meters}
			prepare.Sign("config", "prepare", "prepare")
			testkit.Bind(&prepare)
			cancel := wire.ResourceCommand{Scope: a.Scope}
			cancel.Sign("config", "cancel", "cancel")
			testkit.Bind(&cancel)
			if phase != "delayed" {
				if z, e := m.execute("one", prepare); e != nil || z.Result != "DONE" {
					t.Fatal(z, e)
				}
			}
			if phase == "already-admitted" {
				testkit.Sign(&a, "activate")
				// A live record can only be closed with the normal metered stop.
				if _, e := m.apply("one", a, w, true); e != nil {
					t.Fatal(e)
				}
				if _, e := m.execute("one", cancel); e == nil {
					t.Fatal("cancel bypassed retirement")
				}
				return
			}
			z, e := m.execute("one", cancel)
			if e != nil || z.Result != "DONE" || z.Proof == "" {
				t.Fatal(z, e)
			}
			if _, e = m.execute("one", prepare); e == nil {
				t.Fatal("delayed prepare accepted")
			}
			if _, ok := m.Prepared(a.Scope); ok || m.canStart(a) {
				t.Fatal("prepared after cancellation")
			}
			if repeat, e := m.execute("one", cancel); e != nil || repeat.Proof != z.Proof {
				t.Fatal(repeat, e)
			}
		})
	}
}
