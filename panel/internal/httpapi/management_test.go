package httpapi

import (
	"github.com/Toto0912/Flux-chain/panel/internal/session"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
	"strings"
	"testing"
	"time"
)

func TestLocalBinding(t *testing.T) {
	n := Row{"name": "edge", "server_ip": "203.0.113.8", "nft_exit_ip": "203.0.113.9"}
	ips := []string{"203.0.113.9", "203.0.113.8"}
	pair, err := binding(n, ips, true)
	if err != nil || pair.Listen != "203.0.113.8" || pair.SNAT != "203.0.113.9" {
		t.Fatal(pair, err)
	}
	pair, err = binding(n, ips, false)
	if err != nil || pair.Listen != pair.SNAT {
		t.Fatal(pair, err)
	}
	n["nft_local_ip"] = ips[0]
	if _, e := binding(n, ips, true); e == nil {
		t.Fatal("advertised IP cannot be overridden")
	}
	n["nft_local_ip"] = nil
	n["nft_exit_ip"] = nil
	for _, private := range []string{"10.0.0.2", "172.16.0.2", "192.168.2.1", "100.65.0.1"} {
		pair, e := binding(n, []string{private, "::1", "127.0.0.1"}, true)
		if e != nil || pair.Listen != private || pair.SNAT != private {
			t.Fatal(pair, e)
		}
	}
	for _, bad := range [][]string{nil, {"203.0.113.9"}, {"10.0.0.1", "10.0.0.2"}, {"::1"}} {
		if _, e := binding(n, bad, true); e == nil {
			t.Fatal(bad)
		}
	}
}
func TestInstallAddresses(t *testing.T) {
	for in, want := range map[string]string{"2001:db8::1:6366": "[2001:db8::1]:6366", "HTTPS://[2001:db8::1]:6366/fc/": "https://[2001:db8::1]:6366/fc", "https://[::1]": "https://[::1]", "example.org:6366/p": "example.org:6366/p", "wss://host/a'b": "wss://host/a'b"} {
		got, e := panelAddress(in)
		if e != nil || got != want {
			t.Errorf("%s: %s %v", in, got, e)
		}
	}
	if !strings.Contains(shellQuote("abc'def"), "'\"'\"'") {
		t.Fatal("quote")
	}
	for _, s := range []string{"https://user:pass@host", "x\nfoo", "file:///foo", "https://a:65536", ""} {
		if _, err := panelAddress(s); err == nil {
			t.Errorf("allowed %q", s)
		}
	}
}
func TestCapabilities(t *testing.T) {
	current := session.Info{Session: wire.Session{NodeID: 12, ID: "s"}, Active: true}
	a := &App{info: func(id int64) (session.Info, bool) { return current, true }}
	r := nft.CapabilityReport{NodeID: 12, SessionID: "s", ActiveVerified: true, State: "READY", CapabilityRevision: 1, BootID: "boot", InstanceID: "one", NetNS: "net", ProtocolState: nft.ProtocolState{Mask: 3, Revision: 3}}
	if !a.recordCapability(current, r) {
		t.Fatal("first report")
	}
	r.ActiveVerified = false
	r.CapabilityRevision = 2
	r.ProtocolState.Revision = 2
	if !a.recordCapability(current, r) {
		t.Fatal("heartbeat")
	}
	v, ok := a.live(12)
	if !ok || !v.ActiveVerified || v.ProtocolState.Revision != 3 {
		t.Fatal("heartbeat lost verification", v)
	}
	v.received = time.Now().Add(-2 * time.Minute)
	a.capabilities.Store(int64(12), v)
	if _, ok = a.live(12); ok {
		t.Fatal("expired snapshot accepted")
	}
	r.InstanceID = "two"
	r.CapabilityRevision++
	a.recordCapability(current, r)
	v, _ = a.live(12)
	if v.ActiveVerified {
		t.Fatal("new instance inherited verification")
	}
	current.ID = "new"
	if _, ok = a.live(12); ok || a.recordCapability(current, r) {
		t.Fatal("retired session")
	}
}
func TestEndpointReservations(t *testing.T) {
	p := occupied{}
	p.endpoints(`{"version":2,"endpoints":[{"nodeId":10,"port":22,"stunPort":24,"targetPorts":[26,28],"probe":{"port":30}}],"retiredPorts":{"10":[{"expiresAt":1,"port":31},{"expiresAt":9999999999999,"port":33}]}}`)
	for _, port := range []int64{22, 24, 26, 28, 30, 33} {
		if !p[10][port] {
			t.Fatal("missing port", port)
		}
	}
	if p[10][31] {
		t.Fatal("expired port retained")
	}
	p.endpoints(`{"7":33}`)
	if !p[7][33] {
		t.Fatal("legacy")
	}
}
