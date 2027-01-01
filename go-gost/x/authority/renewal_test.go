package authority

import (
	"errors"
	"path/filepath"
	"testing"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/testkit"
	"github.com/go-gost/x/meter"
)

type interruptedRenewal struct{ *fakeEngine }

func (d interruptedRenewal) Install(wire.Authority, wire.Wallet, int64, func() bool) (string, error) {
	return "", wire.ErrReconcile
}

func renewalAt(a wire.Authority, rev int64) wire.Authority {
	a.Permit.AuthorityRev = rev
	testkit.Sign(&a, a.Step.OpID)
	return a
}

func TestReplacedRenewalCommit(t *testing.T) {
	for _, run := range []string{"confirmed", "commit failed"} {
		t.Run(run, func(t *testing.T) {
			m, opt, a, w, engine := setup(t)
			ready(t, m, a)
			if _, e := m.apply("one", a, w, true); e != nil {
				t.Fatal(e)
			}
			old := renewalAt(a, 6)
			m.Adapter = interruptedRenewal{engine}
			if _, e := m.apply("one", old, w, true); e != wire.ErrReconcile {
				t.Fatal(e)
			}
			if e := m.disk.Seal(m.data, opt.Ledger, m.Clock()); e != wire.ErrReconcile {
				t.Fatal("incomplete installation must block sealing", e)
			}

			// A quota change causes a new decision instead of resending 6.
			m.Adapter = engine
			w.UserBalance.BalanceRev++
			w.UserBalance.RemainingBytes += 1 << 20
			w.SnapshotID = w.Sum()
			a.Permit.SnapshotID = w.SnapshotID
			next := renewalAt(a, 7)
			var commits int
			m.disk.beforeCommit = func() error {
				commits++
				if run == "commit failed" && commits == 2 {
					return errors.New("failed result write")
				}
				return nil
			}
			_, err := m.apply("one", next, w, true)
			var s Snapshot
			if e := m.disk.loadInto(&s); e != nil {
				t.Fatal(e)
			}
			prior, latest := s.Steps.Results[old.Step.CommandID], s.Steps.Results[next.Step.CommandID]
			if commits != 2 {
				t.Fatal("intent and outcome require exactly two commits", commits)
			}
			if run == "commit failed" {
				if err == nil || prior.Result != "PENDING" || latest.Result != "PENDING" || len(s.Pending) != 2 || s.Records[a.Scope.Key()].Authority.Step != a.Step {
					t.Fatal("partial outcome after rollback", err, prior, latest)
				}
				return
			}
			if err != nil || prior.Result != "UNCONFIRMED" || prior.Proof != "" || prior.AppliedUntil != 0 || prior.Reason != "wallet_obsolete" || len(s.Pending) != 0 || latest.Result != "APPLIED" {
				t.Fatal("replacement", err, prior, latest)
			}
			if _, e := m.apply("one", old, w, true); e == nil || engine.starts != 2 {
				t.Fatal("late renewal ran", e)
			}
			if e := m.disk.Seal(m.data, opt.Ledger, m.Clock()); e != nil {
				t.Fatal(e)
			}
			opt.Initialize = false
			opt.Boot = "again"
			opt.Now = m.Clock() + 1
			d, recovered, clean, e := Open(m.disk.dir, opt)
			if e != nil {
				t.Fatal(e)
			}
			defer d.Close()
			if !clean || recovered.Records[a.Scope.Key()].Authority.Step != next.Step {
				t.Fatal("lost verified permit")
			}
		})
	}
}

func TestOlderStoreWithInterruptedRenewal(t *testing.T) {
	for _, variant := range []string{"covered", "missing proof", "other generation", "other operation", "price change", "handoff", "drain", "revoking"} {
		t.Run(variant, func(t *testing.T) {
			m, opt, a, w, _ := setup(t)
			ready(t, m, a)
			next := renewalAt(a, 7)
			for _, v := range []wire.Authority{a, next} {
				if _, e := m.apply("one", v, w, true); e != nil {
					t.Fatal(e)
				}
			}
			old := renewalAt(a, 6)
			key := a.Scope.Key()
			// Recreate the on-disk combination written by the previous build.
			switch variant {
			case "missing proof":
				delete(m.data.Steps.Results, next.Step.CommandID)
				touch(&m.changed.result, next.Step.CommandID)
			case "other generation":
				old.Scope.Object.Generation++
				old.Meters = append([]wire.Meter(nil), old.Meters...)
				old.Meters[0].Generation++
			case "other operation":
				old.Step.OpID = "another"
			case "price change":
				old.Price.PricingRev++
			case "handoff":
				m.data.Modes = map[string]ModeState{a.Scope.Owner.Key(): {Epoch: 1, Prepared: "awaiting-commit"}}
				m.owner(a.Scope.Owner.Key())
			case "drain":
				old.Permit.DrainUntil = old.Permit.ValidUntil - 1000
			case "revoking":
				r := m.data.Records[key]
				r.Stopped = true
				m.data.Records[key] = r
				m.resource(key)
			}
			testkit.Sign(&old, old.Step.OpID)
			if e := m.begin(wire.Applied{Scope: old.Scope, Step: old.Step, Result: "PENDING"}, Attempt{Grant: &old, Until: old.Permit.ValidUntil}); e != nil {
				t.Fatal(e)
			}
			if e := m.persist(); e != nil {
				t.Fatal(e)
			}
			if e := m.disk.Close(); e != nil {
				t.Fatal(e)
			}
			opt.Initialize = false
			opt.Boot = "restart"
			opt.Now = m.Clock() + 1
			d, s, clean, e := Open(m.disk.dir, opt)
			if e != nil {
				t.Fatal(e)
			}
			defer d.Close()
			if clean {
				t.Fatal("unclean restart trusted")
			}
			b, e := meter.Open(filepath.Join(d.dir, "meter"), opt.Site, true)
			if e != nil {
				t.Fatal(e)
			}
			defer b.Close()
			engine := &fakeEngine{}
			n := New(d, s, engine)
			n.Guard = &Guard{Manager: n, Book: b}
			n.Clock = func() int64 { return opt.Now + 1 }
			if e = n.Restore(clean); e != nil {
				t.Fatal(e)
			}
			if e = d.loadInto(&s); e != nil {
				t.Fatal(e)
			}
			if engine.starts != 0 || !s.Records[key].Stopped || s.Records[key].Authority.Step != next.Step {
				t.Fatal("recovery granted permission")
			}
			unresolved := s.Steps.Results[old.Step.CommandID].Result == "PENDING"
			if unresolved != (variant != "covered") || (len(s.Pending) > 0) != unresolved {
				t.Fatal("attempt disposition", variant)
			}
			if err := n.Checkpoint(); (err != nil) != unresolved {
				t.Fatal("seal", err)
			}
		})
	}
}
