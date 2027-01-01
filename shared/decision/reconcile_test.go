package decision

import (
	"encoding/json"
	"fmt"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/testkit"
	"os"
	"testing"
)

func TestFrozenDifference(t *testing.T) {
	var bundle struct {
		Rules []struct {
			ID, LimiterID                     int
			DesiredLimitVersion, LimitVersion int64
			Engine, Want                      string
			Exists, Permitted, Active         bool
		}
	}
	b, e := os.ReadFile("../../tests/contracts/difference.json")
	if e != nil || json.Unmarshal(b, &bundle) != nil || len(bundle.Rules) != 100 {
		t.Fatal(e)
	}
	for _, engine := range []string{"gost", "nftables"} {
		var rows []Change
		for _, r := range bundle.Rules {
			if r.ID == 100 {
				r.Engine = engine
			}
			key := fmt.Sprint(r.ID)
			v := Versions{Engine: r.Engine, Definition: r.LimitVersion}
			if r.LimiterID > 0 {
				v.LimiterID = fmt.Sprint(r.LimiterID)
			}
			next := v
			next.Definition = r.DesiredLimitVersion
			rows = append(rows, Change{Resource: key, References: []string{key}, Before: v, After: next, Missing: !r.Exists, Permitted: r.Permitted, Running: r.Active})
		}
		plan := Diff(rows)
		if len(plan) != 3 {
			t.Fatal(plan)
		}
		for i, kind := range []string{"updateLimiter", "updateLimiter", "repair"} {
			if plan[i].Kind != kind || plan[i].Resource != fmt.Sprint(98+i) {
				t.Fatal(plan)
			}
		}
		for i := range rows {
			rows[i].Before = rows[i].After
			rows[i].Missing = false
		}
		if len(Diff(rows)) != 0 {
			t.Fatal("unnecessary commands")
		}
	}
}
func TestMoveAndPrice(t *testing.T) {
	a := Versions{Endpoint: ":8001", Binding: "A", Pricing: 1}
	b := Versions{Endpoint: ":8002", Binding: "B", Pricing: 2}
	for _, drain := range []bool{true, false} {
		c := Change{Resource: "1", Permitted: true, Running: true, Before: a, After: b, Independent: drain, CanDrain: true}
		plan := Diff([]Change{c})
		if len(plan) != 4 || (plan[0].Kind == "drain") != drain || plan[2].Kind != "rebind" || plan[3].Kind != "publish" {
			t.Fatal(plan)
		}
		c.After = a
		c.After.Pricing = 2
		if p := Diff([]Change{c}); len(p) != 1 || p[0].Kind != "price" {
			t.Fatal(p)
		}
	}
}
func TestOneWalletTwoEngines(t *testing.T) {
	a, w := testkit.Sample()
	k := a.Meters[0].Stream
	d := Debt{Stream: k, Seq: 1, Amount: 20 << 20, User: w.UserBalance.Period, Grant: &w.GrantBalances[0].Period, Restricted: true}
	n := d
	n.Stream.StreamID = "nft-udp"
	n.Grant = nil
	n.Amount = 70 << 20
	q, e := Available(w, []Debt{d, n})
	if e != nil || q.User != 410<<20 || q.Unconfirmed != 90<<20 || q.Remaining(2, true) != 10<<20 || q.Remaining(0, true) != 38<<20 {
		t.Fatal(q, e)
	}
	d.Confirmed = true
	q, _ = Available(w, []Debt{d})
	if q.User != 480<<20 || q.Unconfirmed != 0 {
		t.Fatal(q)
	}
	w.UserBalance.RemainingBytes = 480 << 20
	w.UserBalance.BalanceRev++
	w.Cursors[0].Seq = 1
	w.Cursors[0].Digest = "ok"
	d.Confirmed = false
	q, _ = Available(w, []Debt{d})
	if q.User != 480<<20 || q.Unconfirmed != 20<<20 {
		t.Fatal(q)
	}
}
func TestPublishWindowsAndPermissions(t *testing.T) {
	a, w := testkit.Sample()
	p := a.Permit
	p.Mode = wire.Candidate
	p.Committed = false
	p.ActivationUntil = testkit.At + 90000
	a.Permit = p
	testkit.Sign(&a, "activate")
	opt := Approval{Now: testkit.At + 5, Full: true, Ready: true}
	var f Floor
	r, err := Accept(Record{}, f, a, w, opt)
	if err != nil || r.Eligible(opt.Now, f, true) || r.Eligible(p.ActivationUntil, f, false) {
		t.Fatal(r, err)
	}
	a.Permit.Mode = wire.Online
	a.Permit.Committed = true
	a.Permit.AuthorityRev++
	a.Permit.IssuedAt += 4
	a.Permit.ActivationUntil += 4
	testkit.Sign(&a, "confirm")
	if _, e := Accept(r, f, a, w, opt); e == nil {
		t.Fatal("no readback")
	}
	opt.ReadBack = true
	opt.Reconciled = true
	r2, e := Accept(r, f, a, w, opt)
	if e != nil || r2.Eligible(opt.Now, f, true) {
		t.Fatal(r2, e)
	}
	a.Permit.AuthorityRev++
	a.Permit.Mode = wire.Autonomous
	a.Permit.ActivationUntil = 0
	a.Permit.Downstream = true
	a.Permit.DownstreamUntil = testkit.At + 1800000
	testkit.Sign(&a, "autonomy")
	r3, e := Accept(r2, f, a, w, opt)
	if e != nil || !r3.Eligible(opt.Now, f, true) || r3.Until != a.Permit.DownstreamUntil {
		t.Fatal(r3, e)
	}
	for _, v := range []Record{r, r2, r3} {
		if v.Eligible(opt.Now, Floor{DeniedThrough: 8}, false) {
			t.Fatal("revocation lost")
		}
	}
	if KernelUntil(testkit.At, r3.Until, 0) != testkit.At+120000 {
		t.Fatal("kernel ttl")
	}
	a.Permit.DownstreamUntil = 0
	if _, err := a.Permit.Deadline(a.Scope, w); err == nil {
		t.Fatal("missing downstream")
	}
	g := wire.AdmissionScope{State: "RECONCILING", ModeEpoch: 1}
	for _, k := range []string{"inventory", "inspect", "restrict", "settle"} {
		if !g.Allows("", k, nil) {
			t.Fatal(k)
		}
	}
	for _, k := range []string{"prepare", "activate", "extend", "recover", "route", "online", "autonomous"} {
		if g.Allows("a", k, wire.Features()) {
			t.Fatal(k)
		}
	}
	g.State = "READY"
	g.Ready = []string{"a"}
	if !g.Allows("a", "recover", wire.Features()) || g.Allows("b", "recover", wire.Features()) || g.Allows("a", "start", nil) {
		t.Fatal(g)
	}
	g.State = "TAKEOVER"
	g.Approved = []string{"a"}
	if !g.Allows("a", "online", wire.Features()) || g.Allows("a", "autonomous", wire.Features()) || g.Allows("a", "recover", wire.Features()) {
		t.Fatal(g)
	}
	tko := Takeover{Batch: "abc", Decision: "d", Stopped: true, Approved: true, Verified: true, Targets: map[string]string{"1": "a", "2": "b"}}
	c := wire.LocalCommit{Batch: "abc", DecisionDigest: "d", Participant: "1", InstanceID: "a", RunningVersion: "2.0.0", Committed: true, VerifiedAt: testkit.At}
	if !tko.CanCommit(c) || tko.CanActivate([]wire.LocalCommit{c, c}) {
		t.Fatal(tko)
	}
	z := c
	z.Participant = "2"
	z.InstanceID = "b"
	if !tko.CanActivate([]wire.LocalCommit{z, c}) {
		t.Fatal(tko)
	}
}
