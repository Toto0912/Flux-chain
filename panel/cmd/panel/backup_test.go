package main

import (
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"github.com/Toto0912/Flux-chain/shared/handoff"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"testing"
)

func TestBackupWithAReceiptPending(t *testing.T) {
	key := wire.StreamKey{Site: wire.Site{InstallationID: "site", InstanceID: "node", NodeID: 1}, StreamID: "usage", MeterEpoch: 9}
	ack := wire.Cursor{Stream: key, Seq: 10, Digest: handoff.Hash("a"), Raw: wire.Position{D: 1024, U: 310}, Charged: wire.Position{D: 1024, U: 310}}
	sent := wire.Cursor{Stream: key, Seq: 11, Digest: handoff.Hash("b"), Raw: wire.Position{D: 1044, U: 355}, Charged: wire.Position{D: 1044, U: 355}}
	v := handoff.StreamPosition{Stream: key, Cursor: ack, Raw: wire.Position{D: 1199, U: 411}, Pending: 2, Sent: &sent}
	if !matchesCursor(v, ack) || !matchesCursor(v, sent) {
		t.Fatal("lost response must retain its packet")
	}
	for _, change := range []func(*wire.Cursor){
		func(c *wire.Cursor) { c.Raw.U++ }, func(c *wire.Cursor) { c.Digest = ack.Digest },
		func(c *wire.Cursor) { c.Stream.MeterEpoch++ }, func(c *wire.Cursor) { c.Charged.D-- }, func(c *wire.Cursor) { c.Seq++ },
	} {
		mixed := sent
		change(&mixed)
		if matchesCursor(v, mixed) {
			t.Fatal("accepted mixed receipt")
		}
	}
	v.Sent = nil
	if matchesCursor(v, sent) {
		t.Fatal("lost packet")
	}
	v.Pending = 0
	if matchesCursor(v, ack) {
		t.Fatal("unexplained counters")
	}
}
func TestBackupResourceVersions(t *testing.T) {
	scope := wire.Scope{PolicyEpoch: 3, PathRev: 2, MemberDigest: handoff.Hash("n1")}
	r := store.Row{"applied_rev": int64(5), "authority_rev": int64(6), "applied_until": int64(101), "mode_epoch": int64(1), "policy_epoch": int64(3)}
	p := handoff.PermitPosition{Scope: wire.Fingerprint("backup-scope", scope), Policy: 3, Mode: 1, Revision: 5}
	if !matchesPermit(r, p, scope) {
		t.Fatal("last applied missing")
	}
	p.Revision = 6
	if !matchesPermit(r, p, scope) {
		t.Fatal("latest command missing")
	}
	newer := scope
	newer.PathRev++
	if matchesPermit(r, p, newer) {
		t.Fatal("path changed")
	}
	p.Policy--
	if matchesPermit(r, p, scope) {
		t.Fatal("policy rollback")
	}
	p.Policy++
	r["blocked_at"] = 1
	r["applied_rev"] = int64(7)
	p.Stopped = true
	if matchesPermit(r, p, scope) {
		t.Fatal("acknowledged stop requires persistent floor")
	}
	p.Denied = 7
	if !matchesPermit(r, p, scope) {
		t.Fatal("confirmed denial missing")
	}
}
