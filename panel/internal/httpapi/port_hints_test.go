package httpapi

import (
	"testing"
	"time"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func TestPortHintsByListener(t *testing.T) {
	var hints portHints
	now := time.Now()
	node := wire.Site{InstallationID: "site", NodeID: 1, InstanceID: "entry"}
	exit := wire.Site{InstallationID: "site", NodeID: 2, InstanceID: "exit"}
	s := forwardSpec{Tunnel: Row{"type": 2, "protocol": "tls", "tcp_listen_addr": "192.0.2.1", "udp_listen_addr": "[::]"}}
	hints.remember(bindKey{node, "::", "udp", 18000}, now)
	hints.remember(bindKey{exit, "", "tcp", 21000}, now)
	check := func(at time.Time, entryBlocked, exitBlocked bool) {
		t.Helper()
		blocked := hints.avoid(s, node, exit, at)
		if blocked[1][18000] != entryBlocked || blocked[2][21000] != exitBlocked {
			t.Fatalf("unexpected exclusions: %v", blocked)
		}
	}
	check(now, true, true)
	s.Tunnel["udp_listen_addr"] = "192.0.2.1"
	s.Tunnel["tcp_listen_addr"] = "[::]"
	check(now, false, true)
	s.Tunnel["udp_listen_addr"] = "[::]"
	node.InstanceID = "replacement"
	check(now, false, true)
	node.InstanceID = "entry"
	check(now.Add(4*time.Minute), true, true)
	check(now.Add(5*time.Minute), false, false)
	if len(hints.expires) != 0 {
		t.Fatal("retained expired hints")
	}
}
