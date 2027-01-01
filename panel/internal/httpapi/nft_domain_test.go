package httpapi

import (
	"strings"
	"testing"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

func TestDomainBudgetAndScope(t *testing.T) {
	for _, tc := range []struct{ seconds, ms, want int }{{0, 0, 4}, {5, 0, 7}, {0, 9000, 8}, {1, 3000, 5}} {
		h := &nft.ForwardTargetHealthConfig{TimeoutSeconds: tc.seconds, TimeoutMs: tc.ms}
		if dnsBudget(engine.Group{1: {{}}, 2: {{TargetHealth: h}}}) != time.Duration(tc.want)*time.Second {
			t.Fatalf("budget %+v", tc)
		}
	}
	s := &dnsSnapshot{Owner: nft.OwnerRef{Kind: "chain", ID: 5}, Revision: 17, Epoch: 3, Recovery: 7, Nodes: map[int64]dnsNode{4: {Session: "a"}}}
	ticket := domainTicket{snapshot: s, attempt: "try", answers: map[int64]dnsAnswer{4: {ref: "one", expires: time.Now().Add(10 * time.Second)}}}
	q := nft.PlanRequest{Owner: s.Owner, NodeID: 4, SessionID: "a", Revision: 17, PolicyEpoch: 3, RecoveryGeneration: 7}
	for _, change := range []func(*nft.PlanRequest){
		func(r *nft.PlanRequest) { r.Owner.ID++ }, func(r *nft.PlanRequest) { r.Owner.Kind = "forward" },
		func(r *nft.PlanRequest) { r.Revision++ }, func(r *nft.PlanRequest) { r.PolicyEpoch++ },
		func(r *nft.PlanRequest) { r.RecoveryGeneration++ }, func(r *nft.PlanRequest) { r.SessionID = "b" },
	} {
		r := q
		change(&r)
		if ticket.apply(&r) == nil || r.ResolutionRef != "" || r.AttemptID != "" {
			t.Fatal("wrong scope accepted")
		}
	}
	if ticket.apply(&q) != nil || q.ResolutionRef != "one" || q.AttemptID != "try" {
		t.Fatal("valid ticket")
	}
	ticket.answers[4] = dnsAnswer{ref: "stale", expires: time.Now().Add(-time.Second)}
	if ticket.apply(&q) == nil || ticket.fresh(0) {
		t.Fatal("expired ticket")
	}
}
func TestGuardPartitionAndVisibility(t *testing.T) {
	eps := guardEndpoints(nil, 1, 443, "192.0.2.11, [2001:db8::11]", "::ffff:192.0.2.11")
	if len(eps) != 4 {
		t.Fatal(eps)
	}
	guards := make([]nft.LoopGuard, 131)
	for i := range guards {
		guards[i].OwnerID = int64(i + 1)
		guards[i].Endpoints = eps
	}
	parts := batches(guards)
	if len(parts) != 3 || len(parts[0]) != 64 || len(parts[1]) != 64 || len(parts[2]) != 3 || parts[2][2].OwnerID != 131 {
		t.Fatal("guard boundaries")
	}
	labels := []string{"game.test:443"}
	row := nft.DomainStatusRow{ID: "T1", Host: "game.test", Port: 443, IP: "192.0.2.11", Member: true, Guarded: true, Family: 4, Version: 1}
	rows := []nft.DomainStatusRow{row, row}
	rows[0].Transport, rows[1].Transport = "udp", "tcp"
	a := checkedTargets(rows, labels, 4, true)
	u := checkedTargets(rows, labels, 4, false)
	if len(a) != 2 || !a[0].Bool("member") || a[0].S("ip") != row.IP || len(u) != 2 || u[0].Has("member") || strings.Contains(route.Encode(u), row.IP) {
		t.Fatal("unexpected disclosure")
	}
	rows[0].Guarded = false
	if checkedTargets(rows, labels, 4, true)[1].Has("ip") {
		t.Fatal("unguarded")
	}
	rows[1].Transport = "udp"
	if checkedTargets(rows, labels, 4, true) != nil {
		t.Fatal("duplicate")
	}
}

func TestDomainChecksPreserveNewGuards(t *testing.T) {
	a := new(App)
	owner := nft.OwnerRef{Kind: "chain", ID: 1}
	old := guardEndpoints(nil, 1, 12000, "192.0.2.1", "")
	g := nft.LoopGuard{GuardAck: nft.GuardAck{GuardScope: nft.GuardScope{OwnerKind: owner.Kind, OwnerID: owner.ID, DeploymentRef: "1"}, GuardSeq: 8}, Endpoints: old, Complete: true}
	first := a.domainChecks.track(&dnsSnapshot{Owner: owner, Endpoints: old})
	second := a.domainChecks.track(&dnsSnapshot{Owner: owner, Endpoints: guardEndpoints(old, 1, 12001, "192.0.2.1", "")})
	if !a.deferGuard(g) {
		t.Fatal("same listener invalidated the active checks")
	}
	first()
	if !a.deferGuard(g) {
		t.Fatal("finishing one check released both")
	}
	changed := g
	changed.Endpoints = guardEndpoints(nil, 1, 12000, "192.0.2.10", "")
	if a.deferGuard(changed) {
		t.Fatal("new public ingress was delayed")
	}
	other := g
	other.OwnerID++
	if a.deferGuard(other) {
		t.Fatal("unrelated check blocked")
	}
	second()
	if a.deferGuard(g) || len(a.domainChecks.owners) != 0 {
		t.Fatal("sync still deferred after both checks ended")
	}
}
