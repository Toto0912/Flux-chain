package engine

import (
	"errors"
	"testing"
	"time"

	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

func auditFixture() (*RecoveryProof, nft.PlanReceipt) {
	o := nft.OwnerRef{Kind: "chain", ID: 11}
	j := &Job{Stamp: Stamp{Rev: 9, Epoch: 12}, Owner: o, Entry: 3, Items: Group{3: []nft.PlanItem{{ResourceID: "tcp"}, {ResourceID: "udp"}}}}
	src := &RecoveryProof{Job: j, Rows: map[string]Row{}}
	a := &nft.OwnerAudit{Sampled: true, Owner: o, PolicyEpoch: 12}
	r := nft.PlanReceipt{OwnerAudit: a, ObservedRevision: 9}
	for i, k := range []string{"tcp", "udp"} {
		src.Rows[k] = Row{"token": int64(41 + i), "node_id": int64(3), "protocol": k, "meter_epoch": int64(17), "binding_id": "B", "last_seq": int64(4)}
		a.Resources = append(a.Resources, nft.OwnerAuditResource{ResourceID: k, Generation: 9, PolicyEpoch: 12, MeterEpoch: 17, BindingID: "B", Transport: k, State: "paused", Token: uint16(41 + i), Fenced: true, Settled: true, LastSeq: 4, AckedSeq: 4, PauseReason: "RESTART_UNVERIFIED"})
		r.ResourceResults = append(r.ResourceResults, nft.ResourceStatus{ResourceID: k, Generation: 9, PolicyEpoch: 12, Token: uint16(41 + i), Present: true, Fenced: true, Verified: true, State: "paused", PauseReason: "RESTART_UNVERIFIED"})
	}
	return src, r
}
func TestRecoveryCannotOverrideStopOrMissingProof(t *testing.T) {
	for _, reason := range []string{"ADMIN_PAUSED", "PREPARED", "CLOCK_ANOMALY", "EXPLICIT_FENCE", "PROTOCOL_FENCED", "LEASE_EXPIRED", "RESTART_UNVERIFIED", ""} {
		t.Run(reason, func(t *testing.T) {
			s, r := auditFixture()
			for i := range r.ResourceResults {
				r.ResourceResults[i].PauseReason = reason
				r.OwnerAudit.Resources[i].PauseReason = reason
			}
			off, e := s.evaluate(3, r, 12, false)
			valid := reason == "LEASE_EXPIRED" || reason == "RESTART_UNVERIFIED"
			if (e == nil) != valid || off != valid {
				t.Fatal(reason, off, e)
			}
			if reason == "CLOCK_ANOMALY" && !errors.Is(e, ErrColdClock) {
				t.Fatal(e)
			}
			_, e = s.evaluate(3, r, 12, true)
			if (e == nil) != (reason == "EXPLICIT_FENCE") {
				t.Fatal(reason, e)
			}
		})
	}
	for key, mutate := range map[string]func(*nft.PlanReceipt){
		"gap":     func(r *nft.PlanReceipt) { r.OwnerAudit.AnyCounterGap = true },
		"tail":    func(r *nft.PlanReceipt) { r.OwnerAudit.Resources[1].LastSeq++ },
		"stale":   func(r *nft.PlanReceipt) { r.ObservedRevision-- },
		"floor":   func(r *nft.PlanReceipt) { r.OwnerAudit.PolicyEpoch++ },
		"binding": func(r *nft.PlanReceipt) { r.OwnerAudit.Resources[0].BindingID = "other" },
		"lost":    func(r *nft.PlanReceipt) { r.ResourceResults = r.ResourceResults[:1] },
		"repeat":  func(r *nft.PlanReceipt) { r.OwnerAudit.Resources[0] = r.OwnerAudit.Resources[1] },
		"intent":  func(r *nft.PlanReceipt) { r.OwnerAudit.AnyPendingIntent = true },
		"behind":  func(r *nft.PlanReceipt) { r.OwnerAudit.Resources[0].LastSeq--; r.OwnerAudit.Resources[0].AckedSeq-- },
		"token":   func(r *nft.PlanReceipt) { r.ResourceResults[1].Token++ },
	} {
		t.Run(key, func(t *testing.T) {
			s, r := auditFixture()
			mutate(&r)
			if _, e := s.evaluate(3, r, 12, false); e == nil {
				t.Fatal("incomplete evidence accepted")
			}
		})
	}
}
func TestRecoveryRequiresCurrentBinding(t *testing.T) {
	s, r := auditFixture()
	g := Group{3: []nft.PlanItem{{ResourceID: "tcp"}, {ResourceID: "udp"}}}
	for i, it := range g[3] {
		it.Role = "entry"
		it.Next = &nft.EndpointAddr{IP: "192.0.2.4", Port: 1234}
		g[3][i] = it
		s.Job.Items[3][i].Role = it.Role
		s.Rows[it.ResourceID]["target_json"] = `{"ip":"192.0.2.4","port":1234}`
	}
	if err := s.Match(g); err != nil {
		t.Fatal(err)
	}
	g[3][1].Next.Port++
	if !errors.Is(s.Match(g), ErrBindings) {
		t.Fatal("route mismatch")
	}
	if _, e := s.evaluate(3, r, 12, false); e != nil || s.Rows["tcp"].I("audited_seq") != 4 {
		t.Fatal(e)
	}
	for n, want := range []int{3, 5, 15, 30, 120, 120} {
		if RecoveryDelay(n) != time.Duration(want)*time.Second {
			t.Fatal(n)
		}
	}
}
