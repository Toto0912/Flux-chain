package protocol

import (
	"encoding/json"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

func fixture(t *testing.T, name string, out any) {
	t.Helper()
	b, err := os.ReadFile("../../tests/contracts/" + name + ".json")
	if err != nil {
		t.Fatal(err)
	}
	if err := Decode(b, out); err != nil {
		t.Fatal(err)
	}
}
func TestCatalogMatchesFrozenInventory(t *testing.T) {
	var base struct {
		Commands     [][]string
		Capabilities []string
	}
	fixture(t, "baseline", &base)
	var v2 struct{ NewCommands, NewCapabilities []string }
	fixture(t, "v2-target", &v2)
	for _, cmd := range v2.NewCommands {
		base.Commands = append(base.Commands, []string{"v2", cmd})
	}
	base.Capabilities = append(base.Capabilities, v2.NewCapabilities...)
	if len(Operations()) != len(base.Commands) || len(Features()) != len(base.Capabilities)-1 {
		t.Fatal("incomplete inventory")
	}
	for _, r := range base.Commands {
		op, ok := Lookup(r[1])
		if !ok || !op.Supported(Features()) || op.Supported(slices.DeleteFunc(Features(), func(k string) bool { return k == op.Capability })) {
			t.Fatalf("uncovered operation %v", r)
		}
	}
	for _, k := range base.Capabilities {
		if Has(Features(), k) == (k == "nftPlanV1") {
			t.Fatal(k)
		}
	}
}
func TestActivateAndReadback(t *testing.T) {
	const path = "nft/activate/cross-node-first-deploy/"
	var m CommandMessage
	fixture(t, path+"request", &m)
	var q nft.PlanRequest
	if Convert(m.Data, &q) != nil || q.ExpectedRevision != 0 || q.Revision != 6 || q.Items[0].MeterEpoch != 9007199254740993 {
		t.Fatal("precondition or integer changed")
	}
	m.IssuedAt = time.Now().UnixMilli()
	if err := m.Validate(m.ControlSession, Features()); err != nil {
		t.Fatal(err)
	}
	var reply CommandResponse
	fixture(t, path+"reply", &reply)
	var r nft.PlanReceipt
	if Convert(reply.Data, &r) != nil {
		t.Fatal("missing receipt")
	}
	identity := nft.Identity{InstanceID: "i2", BootID: "b2", NetNS: "ns2"}
	if err := r.VerifyPlan(q, identity); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*nft.PlanReceipt){
		func(v *nft.PlanReceipt) { v.KernelDigest = "changed" },
		func(v *nft.PlanReceipt) { v.ResourceResults = nil },
		func(v *nft.PlanReceipt) { v.Phase = "PREPARED" },
		func(v *nft.PlanReceipt) { v.SessionID = "old" },
		func(v *nft.PlanReceipt) { v.Owner.ID++ },
		func(v *nft.PlanReceipt) {
			v.ResourceResults[0].Verified = false
			v.ActualDigest = v.KernelDigest
			v.BindReadback()
		},
	} {
		x := r
		x.ResourceResults = slices.Clone(r.ResourceResults)
		change(&x)
		if x.VerifyPlan(q, identity) == nil {
			t.Fatal("accepted invalid receipt")
		}
	}
	old := q.PlanDigest
	if nft.SignPlan(&q) != nil || q.PlanDigest != old {
		t.Fatal("canonical data differs")
	}
	q.Items[0].Targets[0].Healthy = nil
	nft.SignPlan(&q)
	if q.PlanDigest == old {
		t.Fatal("false collapsed into missing")
	}
	old = q.PlanDigest
	slices.Reverse(q.Items[0].Targets)
	nft.SignPlan(&q)
	if q.PlanDigest == old {
		t.Fatal("lost target order")
	}
	fields := m.Data.(map[string]any)
	delete(fields, "operationId")
	if m.Validate(m.ControlSession, Features()) == nil {
		t.Fatal("missing operation")
	}
	if nft.ComputeUsageDigest(nft.UsageBatch{NodeID: 22, InstanceID: "i2", ResourceID: "b-1", BindingID: "bind", MeterEpoch: 9007199254740993, Seq: 3, PolicyEpoch: 4, RawD: "9007199254740994", RawU: "33", SampledAt: 1800000000000}) != "sha256:016dfe25f94b67209f2aaa0c0943b5e9cff49b6e332ebc16145d5b42e816dc5d" {
		t.Fatal("usage digest drift")
	}
}
func TestFailClosedFrames(t *testing.T) {
	c, _ := NewAESCrypto("fixture")
	other, _ := NewAESCrypto("wrong")
	r := CommandResponse{Type: "NftActivatePlanResponse", RequestId: "r", Success: true, WireMajor: 2, IssuedAt: time.Now().UnixMilli(), ControlSession: "s"}
	raw, _ := json.Marshal(r)
	if _, err := ReadResponse(raw, "s"); err == nil {
		t.Fatal("missing receipt")
	}
	if _, err := Open(c, raw, ReplyLimit); err == nil {
		t.Fatal("plaintext accepted")
	}
	r.Data = map[string]bool{"success": true}
	b, err := Encode(c, r, ReplyLimit)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Open(other, b, ReplyLimit); err == nil {
		t.Fatal("wrong credential")
	}
	if _, err := Open(c, b, len(b)-1); err == nil {
		t.Fatal("envelope bound bypassed")
	}
	plain, err := Open(c, b, ReplyLimit)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ReadResponse(plain, "s"); err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	Decode(plain, &fields)
	for _, k := range []string{"success", "requestId", "wireMajor", "message", "controlSession", "issuedAt", "type", "data"} {
		v := fields[k]
		delete(fields, k)
		raw, _ = json.Marshal(fields)
		if _, err := ReadResponse(raw, "s"); err == nil {
			t.Fatal("missing " + k)
		}
		fields[k] = v
	}
}
