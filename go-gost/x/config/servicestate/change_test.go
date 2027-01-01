package servicestate

import (
	"github.com/go-gost/x/config"
	"strings"
	"testing"
)

func TestOwnedProbeScope(t *testing.T) {
	s := config.ServiceConfig{Name: "fcx_33_5_stun", Handler: &config.HandlerConfig{Type: "fluxchain-stun"}, Listener: &config.ListenerConfig{Type: "udp"}}
	for _, name := range []string{s.Name, "fcx_33_" + strings.Repeat("c", 64) + "_stun"} {
		s.Name = name
		if !ownedProbe(&s) {
			t.Fatal(name)
		}
	}
	for _, name := range []string{"fcx_33_c_stun", "fcx_33_5", "personal", "fcx_0_5_stun", "fcx_33_5_stun_copy"} {
		s.Name = name
		if ownedProbe(&s) {
			t.Fatal(name)
		}
	}
	s.Name = "fcx_33_5_stun"
	s.Forwarder = &config.ForwarderConfig{}
	if ownedProbe(&s) {
		t.Fatal("replaced a forwarder")
	}
	s.Forwarder = nil
	s.Handler.Type = "socks"
	if ownedProbe(&s) {
		t.Fatal("replaced an unrelated handler")
	}
	s.Handler.Type = "fluxchain-stun"
	s.Listener.Type = "tcp"
	if ownedProbe(&s) {
		t.Fatal("replaced an unrelated listener")
	}
}
