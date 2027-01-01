package protocol

import "testing"

func TestListenerProof(t *testing.T) {
	step := Step{Action: "prepare"}
	r := Applied{Step: step, Result: "REJECTED", Reason: "listen", Proof: Fingerprint("prepare-rejected", step)}
	if !r.RejectedListen(r.Scope, step) {
		t.Fatal("legacy refusal")
	}
	r.Listen = &ListenFailure{Code: AddressInUse, Network: "udp"}
	if r.RejectedListen(r.Scope, step) {
		t.Fatal("legacy proof cannot authorize automatic retry")
	}
	r.Proof = r.ListenProof()
	if !r.RejectedListen(r.Scope, step) {
		t.Fatal("bind refusal")
	}
	r.Listen.Code = ListenDenied
	if r.RejectedListen(r.Scope, step) {
		t.Fatal("modified refusal")
	}
	r.Listen.Code = "unrecognized"
	r.Proof = r.ListenProof()
	if r.RejectedListen(r.Scope, step) {
		t.Fatal("unknown reason")
	}
}
