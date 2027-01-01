package authority

import (
	"testing"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
	"github.com/Toto0912/Flux-chain/shared/testkit"
)

func TestMaintenanceRequiresStopAndExplicitRelease(t *testing.T) {
	for _, phase := range []string{"active", "paused-replacement"} {
		t.Run(phase, func(t *testing.T) {
			m, opt, a, w, d := setup(t)
			m.Adapter = &cancelEngine{d}
			b := wire.Bundle{Services: []gost.ServiceConfig{{Name: a.Meters[0].ServiceName}}}
			a.Scope.ConfigDigest = b.Digest()
			ready(t, m, a)
			prepare := wire.ResourceCommand{Scope: a.Scope, Bundle: &b, Meters: a.Meters}
			prepare.Sign("first", "prepare", "prepare")
			testkit.Bind(&prepare)
			if _, err := m.execute("one", prepare); err != nil {
				t.Fatal(err)
			}
			if phase == "active" {
				testkit.Sign(&a, "activate")
				if _, err := m.apply("one", a, w, true); err != nil {
					t.Fatal(err)
				}
			}
			stop := testkit.Deny(a)
			change := wire.ModeChange{Group: "both", To: wire.Online, Epoch: 2, Fence: stop.DenyRev, Members: []wire.Scope{a.Scope}}
			run := func(action string) (wire.Applied, error) {
				x := wire.ResourceCommand{Scope: a.Scope, Mode: &change}
				x.Sign(change.Group, action, action)
				testkit.Bind(&x)
				return m.execute("one", x)
			}
			if _, err := run(wire.PrepareMode); err == nil {
				t.Fatal("prepared without verified stop")
			}
			if _, err := m.Restrict("one", wire.RestrictAuthority{Site: opt.Site, Items: []wire.Restriction{stop}}); err != nil {
				t.Fatal(err)
			}
			// Restart reconciliation may already have discarded the step
			// cache. A mode transition must require the actual stop proof.
			delete(m.data.Steps.Results, stop.Step.CommandID)
			touch(&m.changed.result, stop.Step.CommandID)
			prior := d.starts
			for _, action := range []string{wire.PrepareMode, wire.CommitMode, wire.ReleaseMode} {
				got, err := run(action)
				if err != nil || got.Details == nil || got.Details.Mode == nil || *got.Details.Mode != change.Proof(action) {
					t.Fatal(action, err, got)
				}
				replay, err := run(action)
				if err != nil || got.Proof == "" || got.Proof != replay.Proof {
					t.Fatal("lost receipt", err)
				}
				if m.data.Modes[a.Scope.Owner.Key()].Frozen != (action != wire.ReleaseMode) || d.starts != prior {
					t.Fatal("mode step started a listener or thawed early")
				}
				current := a
				current.Scope.PolicyEpoch = stop.Scope.PolicyEpoch + 1
				current.Permit.AuthorityRev = 7
				current.Permit.DeniedThrough = 6
				current.Permit.ReapproveAfter = 6
				testkit.Sign(&current, "delayed")
				if _, err = m.apply("one", current, w, true); err == nil {
					t.Fatal("delayed previous mode")
				}
				current.Permit.Mode = wire.Online
				current.Permit.ModeEpoch = 2
				current.Permit.ActivationUntil = testkit.At + 90000
				testkit.Sign(&current, "fresh")
				_, err = m.apply("one", current, w, true)
				if (action == wire.ReleaseMode) != (err == nil) {
					t.Fatal("online allowance", action, err)
				}
			}
			if d.starts != prior+1 {
				t.Fatal("expected one fresh activation")
			}
		})
	}
}

func TestObsoleteKernelCommandsStayBlockedInReadySession(t *testing.T) {
	m, _, a, _, _ := setup(t)
	ready(t, m, a)
	for kind, want := range map[string]bool{"NftActivatePlan": false, "NftRenewLease": false, "NftInspectPlan": true, "NftFenceService": true, "NftPreparePlan": true, "SyncAuthority": true} {
		msg := wire.CommandMessage{Type: kind, ControlSession: "one", ScopeKey: a.Scope.Owner.Key(), GateRev: 2}
		if m.CanSend(msg) != want {
			t.Fatal(kind)
		}
	}
}
