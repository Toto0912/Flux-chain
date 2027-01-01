// Package testkit contains deterministic cross-module contract fixtures.
package testkit

import wire "github.com/Toto0912/Flux-chain/shared/protocol"

const At int64 = 1798100000000

func Sample() (wire.Authority, wire.Wallet) {
	site := wire.Site{InstallationID: "installation", NodeID: 1, InstanceID: "instance-1"}
	scope := wire.Scope{Owner: wire.Owner{OwnerKind: "forward", OwnerID: 12}, Object: wire.Object{Site: site, Engine: "gost", ResourceID: "12_7_2_tcp", Generation: 3, Role: "entry", Protocol: "tcp", Address: "::", Port: 10080}, ConfigDigest: "config", PolicyEpoch: 2, PathRev: 1, MemberDigest: "members"}
	meter := wire.Meter{Stream: wire.StreamKey{Site: site, StreamID: "tcp-12", MeterEpoch: 4}, Owner: scope.Owner, Generation: 3, Engine: "gost", BindingID: "b-12-3", ResourceID: scope.Object.ResourceID, ServiceName: scope.Object.ResourceID, UserID: 7, GrantID: 2, TunnelID: 4, MeterBasis: "gost_payload", OriginRef: "origin"}
	w := wire.Wallet{OfflineCapBytes: 128 << 20, UserBalance: wire.Balance{Period: wire.Period{SubjectID: 7, PeriodID: At - 3600000, ResetEpoch: 3, NextResetAt: At + 86400000}, BalanceRev: 1, Limited: wire.Limited(true), RemainingBytes: 500 << 20}, GrantBalances: []wire.Balance{{Period: wire.Period{SubjectID: 2, PeriodID: At - 7200000, ResetEpoch: 1, NextResetAt: At + 86400000}, BalanceRev: 1, Limited: wire.Limited(true), RemainingBytes: 30 << 20}}, Cursors: []wire.Cursor{{Stream: meter.Stream}}}
	w.SnapshotID = w.Sum()
	a := wire.Authority{Scope: scope, Permit: wire.Permit{Mode: wire.Autonomous, ModeEpoch: 1, AuthorityRev: 5, IssuedAt: At, ValidUntil: At + 21600000, UserID: 7, GrantID: 2, Committed: true, SnapshotID: w.SnapshotID}, Meters: []wire.Meter{meter}, Price: wire.Price{Ratio: "1", PricingRev: 1, FlowMode: 1}}
	Sign(&a, "op-1")
	return a, w
}
func Sign(a *wire.Authority, op string) {
	a.Step = wire.NewStep(op, wire.IntentID(op, a.Scope), "issue", a.Permit.Mode, a.Scope, a.Permit.AuthorityRev, a.Payload()).Bind(Root(op), a.Scope, a.Payload())
}
func Deny(a wire.Authority) wire.Restriction {
	r := wire.Restriction{Scope: a.Scope, ModeEpoch: 1, DenyRev: 6, Reason: "manual", At: At + 1}
	r.Scope.PolicyEpoch++
	r.Step = wire.NewStep("op-2", "pause", "stop", "restrict", r.Scope, r.DenyRev, r.Payload())
	Denial(&r)
	return r
}
func Empty(a wire.Authority, w wire.Wallet) wire.Settlement {
	s := wire.Settlement{Meter: a.Meters[0], PolicyEpoch: a.Scope.PolicyEpoch, Price: a.Price, UserPeriod: w.UserBalance.Period, GrantPeriod: &w.GrantBalances[0].Period, Seq: 1, DueAt: At + 5000, StreamFinal: true, Stop: &wire.StopEvidence{StepID: "retire", Proof: "readback", StoppedAt: At + 5000}}
	s.Digest = s.Sum()
	return s
}

func Root(op string) wire.Root {
	return wire.Root{OpSeq: 1, RootDigest: wire.Fingerprint("test-plan", op)}
}
func Bind(c *wire.ResourceCommand) {
	c.Step = c.Step.Bind(Root(c.Step.OpID), c.Scope, c.Payload())
}
func Denial(r *wire.Restriction) {
	r.Step.IntentDigest = wire.IntentID(r.Step.OpID, r.Scope)
	r.Step = r.Step.Bind(Root(r.Step.OpID), r.Scope, r.Payload())
}
