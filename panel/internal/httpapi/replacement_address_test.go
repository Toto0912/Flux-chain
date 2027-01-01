package httpapi

import (
	"slices"
	"testing"

	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func TestReplacementAddresses(t *testing.T) {
	node := Row{"ip": "edge.example,10.0.0.3,2001:db8::1", "server_ip": "10.0.0.3"}
	host := &permission.Replacement{NodeID: 1, Addresses: replacementAddresses(node)}
	p := permission.ModePlan{Replacement: host}
	host.Direct = directAddresses(host.Addresses, []string{"10.0.0.3", "2001:0db8::1"})
	if !slices.Equal(host.Direct, []string{"10.0.0.3", "2001:db8::1"}) {
		t.Fatal("unrelated DNS or duplicate IP", host.Direct)
	}
	var live capability
	live.LocalAddresses = []string{"10.0.0.3"}
	if checkReplacementHost(node, p, live) == nil {
		t.Fatal("missing old IPv6 address")
	}
	live.LocalAddresses = append(live.LocalAddresses, "2001:db8::1")
	if err := checkReplacementHost(node, p, live); err != nil {
		t.Fatal(err)
	}
	node["ip"] = "new.example"
	if checkReplacementHost(node, p, live) == nil {
		t.Fatal("unreviewed address change")
	}

	node = Row{"ip": "edge.example", "server_ip": "203.0.113.1"}
	host.Addresses = replacementAddresses(node)
	host.Direct = directAddresses(host.Addresses, []string{"10.0.0.3"})
	if err := checkReplacementHost(node, p, live); err != nil {
		t.Fatal("public address behind NAT", err)
	}
	p.Rules = []permission.ModeRule{{Nodes: []permission.ModeNode{{Site: wire.Site{NodeID: 1}, Scopes: []wire.Scope{{Object: wire.Object{Engine: "gost", Address: "10.0.0.4:18080"}}}}}}}
	if checkReplacementHost(node, p, live) == nil {
		t.Fatal("missing GOST listen address")
	}
	live.LocalAddresses = append(live.LocalAddresses, "10.0.0.4")
	if err := checkReplacementHost(node, p, live); err != nil {
		t.Fatal(err)
	}
}
