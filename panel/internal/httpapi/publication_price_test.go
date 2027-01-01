package httpapi

import (
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"testing"
)

func TestPriceAtRegistration(t *testing.T) {
	old := wire.Price{Ratio: "0.5", FlowMode: 1, PricingRev: 1}
	target := permission.Target{TunnelID: 8, Price: old}
	p := publication{Members: []member{{Target: target}, {Target: target}}, Previous: []permission.Target{target}}
	tunnel := Row{"id": 8, "traffic_ratio": "1.5", "flow": 2}
	if err := p.priceNewStreams(tunnel); err != nil {
		t.Fatal(err)
	}
	for _, x := range p.Members {
		if x.Target.Price != (wire.Price{Ratio: "1.5", FlowMode: 2, PricingRev: 1}) {
			t.Fatal(x.Target.Price)
		}
	}
	if p.Previous[0].Price != old {
		t.Fatal("old deployment repriced")
	}
	p.Reuse = true
	p.Members[0].Target.Price = old
	if e := p.priceNewStreams(tunnel); e != nil || p.Members[0].Target.Price != old {
		t.Fatal(e)
	}
	p.Reuse = false
	p.ActivationUntil = 1
	if e := p.priceNewStreams(tunnel); e == nil {
		t.Fatal("already started")
	}
}
