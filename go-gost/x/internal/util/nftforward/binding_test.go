package nftforward

import "testing"

type movableBackend struct {
	Backend
	ips []string
}

func (b *movableBackend) bindingAddresses() []string { return b.ips }

func TestDomainCheckRequiresBothBindingAddresses(t *testing.T) {
	b := &movableBackend{ips: []string{"192.0.2.1", "192.0.2.2"}}
	c := Coordinator{backend: b}
	items := []PlanItem{{Listen: EndpointAddr{IP: "0.0.0.0"}}, {Listen: EndpointAddr{IP: "192.0.2.1"}, SNAT: "192.0.2.2"}}
	if !c.boundHere(items) {
		t.Fatal("dual IP")
	}
	for _, b.ips = range [][]string{{"192.0.2.1"}, {"192.0.2.2"}, nil} {
		if c.boundHere(items) {
			t.Fatal("missing binding", b.ips)
		}
	}
	items[1].Paused = true
	if !c.boundHere(items) {
		t.Fatal("cannot stop traffic after interface removal")
	}
}
