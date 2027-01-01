package httpapi

import (
	"github.com/Toto0912/Flux-chain/panel/internal/session"
	"testing"
	"time"
)

func TestAdmissionAndRoleViews(t *testing.T) {
	var a admission
	for i := 0; i < 8; i++ {
		if !a.enter() {
			t.Fatal(i)
		}
	}
	if a.enter() {
		t.Fatal("excess admission")
	}
	a.leave()
	if !a.enter() {
		t.Fatal("slot not released")
	}
	if !a.permit(loginKey("ABC"), 1, time.Minute) || a.permit(loginKey(" abc "), 1, time.Minute) || !a.permit(loginKey("other"), 1, time.Minute) {
		t.Fatal("per account budget")
	}
	if session.CommandBudget("TcpPing") != 21*time.Second || session.CommandBudget("other") != 10*time.Second {
		t.Fatal("wrong deadline")
	}
	probe := []Row{{"nodeId": 7, "targetIp": "internal", "targetPort": 42, "message": "internal"}, {"targetIp": "business"}}
	memberProbe(probe, true)
	if probe[0]["targetIp"] != nil || probe[0]["targetPort"] != nil || probe[0]["nodeId"] != nil || probe[0]["message"] == "internal" || probe[1]["targetIp"] != "business" {
		t.Fatal(probe)
	}
}

func TestMemberForwardAccess(t *testing.T) {
	s := forwardSpec{Owner: Row{"role_id": 1}, Entry: Row{"server_ip": "192.0.2.1", "nft_exit_ip": "192.0.2.3", "nft_local_ip": "192.0.2.4"}, Exit: Row{"ip": "192.0.2.2"}, Rule: Row{"remote_addr": "example.org:443"}}
	if e := s.checkTargets(); e != nil || s.forwarder("").TargetPolicy == nil {
		t.Fatal(e)
	}
	for _, addr := range []string{"127.0.0.1:22", "[::1]:443", "192.0.2.1:44", "192.0.2.2:8080", "192.0.2.3:443", "192.0.2.4:443", "10.0.1.3:8443", "localhost:8080"} {
		s.Rule["remote_addr"] = addr
		if s.checkTargets() == nil {
			t.Fatal(addr)
		}
	}
	s.Rule["remote_addr"] = "example.org:443"
	s.Rule["interface_name"] = "eth0"
	if s.checkTargets() == nil {
		t.Fatal("interface")
	}
	s.Owner["role_id"] = 0
	if s.checkTargets() != nil || s.forwarder("").TargetPolicy != nil {
		t.Fatal("administrator policy")
	}
}
