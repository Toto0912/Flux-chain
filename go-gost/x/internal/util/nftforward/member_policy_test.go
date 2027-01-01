package nftforward

import (
	"github.com/Toto0912/Flux-chain/shared/protocol/outbound"
	"net/netip"
	"testing"
)

func TestMemberDNSRefreshFilter(t *testing.T) {
	local := netip.MustParseAddr("192.0.2.1")
	f := endpointFilter{family: 4, local: map[netip.Addr]bool{local: true}, policy: &outbound.Policy{Self: []string{"192.0.2.2"}}}
	if !f.accepts("192.0.2.3", 443) {
		t.Fatal("valid public target")
	}
	for _, ip := range []string{"10.1.2.3", "192.0.2.1", "192.0.2.2", "169.254.169.254"} {
		if f.accepts(ip, 443) {
			t.Fatal(ip)
		}
	}
}
