package authority

import (
	"encoding/json"
	"fmt"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/testkit"
	"testing"
)

// A new panel session must use the original durable state and absolute
// deadline. The adapter records physical transitions, not transport sends.
func TestPublishAndTakeoverWindows(t *testing.T) {
	for _, window := range []string{"prepared", "activated", "committed", "online", "autonomous"} {
		for _, revoke := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s-revoke-%t", window, revoke), func(t *testing.T) {
				m, opt, a, w, d := setup(t)
				key := a.Scope.Owner.Key()
				var seq int64 = 1
				send := func(v wire.SyncAuthority) wire.AuthorityReceipt {
					seq++
					v.Page = wire.Part{BatchID: fmt.Sprint(seq), SyncRev: seq, Part: 1, Parts: 1, Full: true, Complete: true}
					v.Site = opt.Site
					b, e := json.Marshal(v)
					if e != nil {
						t.Fatal(e)
					}
					var req wire.SyncAuthority
					if wire.Strict(b, &req) != nil {
						t.Fatal("wire format")
					}
					r, e := m.Sync(m.sid, req)
					if e != nil || !r.Complete {
						t.Fatal("sync", e)
					}
					return r
				}
				gate := wire.AdmissionScope{State: "TAKEOVER", Revision: 2, ModeEpoch: 1, Approved: []string{key}}
				send(wire.SyncAuthority{Gate: &gate})
				if m.Allows("one", key, "recover") || m.Allows("one", key, "autonomous") || m.Allows("one", "forward/2", "activate") || d.starts != 0 {
					t.Fatal("prepare gave permission")
				}
				a.Permit.Mode = wire.Candidate
				a.Permit.Committed = false
				a.Permit.ActivationUntil = testkit.At + 90000
				testkit.Sign(&a, "trial")
				req := wire.SyncAuthority{Items: []wire.Authority{a}, Wallet: &w}
				expectedStarts := 0
				if window != "prepared" {
					before := send(req).Items[0]
					if before.Result != "APPLIED" || before.AppliedUntil != testkit.At+90000 {
						t.Fatal(before)
					}
					expectedStarts++
					// The result was lost. The next scheduler session can only query
					// or replay the original business step, never mint another interval.
					m.Disconnect("one")
					if e := m.Session("two", opt.Site); e != nil {
						t.Fatal(e)
					}
					send(wire.SyncAuthority{Gate: &gate})
					after := send(req).Items[0]
					if before.Proof != after.Proof || after.AppliedUntil != before.AppliedUntil || d.starts != expectedStarts {
						t.Fatal("activation replayed")
					}
					delayed := a
					delayed.Permit.ActivationUntil++
					delayed.Permit.IssuedAt++
					testkit.Sign(&delayed, "trial")
					if _, e := m.apply("two", delayed, w, true); e == nil {
						t.Fatal("candidate extended")
					}
					if window == "online" || window == "autonomous" {
						a.Permit.Committed = true
						a.Permit.AuthorityRev++
						a.Permit.ActivationUntil++
						a.Permit.IssuedAt++
						a.Permit.Mode = wire.Online
						testkit.Sign(&a, "online")
						req.Items[0] = a
						if send(req).Items[0].Result != "APPLIED" {
							t.Fatal("committed resource could not renew during verification")
						}
						expectedStarts++
					}
					if window == "autonomous" {
						a.Permit.Mode = wire.Autonomous
						a.Permit.AuthorityRev++
						a.Permit.ActivationUntil = 0
						testkit.Sign(&a, "long")
						req.Items[0] = a
						if send(req).Items[0].Result == "APPLIED" {
							t.Fatal("autonomy during takeover")
						}
						gate.State = "READY"
						gate.Ready = []string{key}
						gate.Revision++
						send(wire.SyncAuthority{Gate: &gate})
						if send(req).Items[0].Result != "APPLIED" || send(req).Items[0].Result != "APPLIED" {
							t.Fatal("long receipt lost")
						}
						expectedStarts++
					}
				}
				if revoke {
					x := testkit.Deny(a)
					x.DenyRev = a.Permit.AuthorityRev + 1
					x.Step = wire.NewStep("stop", "disable", "block", "restrict", x.Scope, x.DenyRev, x.Payload())
					testkit.Denial(&x)
					if _, e := m.restrict(m.sid, opt.Site, x); e != nil {
						t.Fatal(e)
					}
					changed := x
					changed.Reason = "other"
					changed.Step = wire.NewStep("different", "other", "deny", "restrict", changed.Scope, changed.DenyRev, changed.Payload())
					testkit.Denial(&changed)
					if _, e := m.restrict(m.sid, opt.Site, changed); e == nil {
						t.Fatal("different content at denial revision")
					}
					if send(req).Items[0].Result == "APPLIED" {
						t.Fatal("late approval won")
					}
				}
				if d.starts != expectedStarts {
					t.Fatal(d.starts, expectedStarts)
				}
				if _, ok := m.Live(a.Scope, true); ok != (!revoke && window == "autonomous") {
					t.Fatal("offline restart")
				}
				m.Clock = func() int64 { return testkit.At + 90005 }
				if _, ok := m.Live(a.Scope, false); ok != (!revoke && window == "autonomous") {
					t.Fatal("deadline")
				}
			})
		}
	}
}
