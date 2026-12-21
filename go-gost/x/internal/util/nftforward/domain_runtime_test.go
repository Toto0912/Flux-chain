package nftforward

import (
	"path/filepath"
	"testing"
)

func TestDomainRuntimeScopeAndInterval(t *testing.T) {
	file := filepath.Join(t.TempDir(), "state.json")
	c := NewCoordinator(nil, NewJournalStore(file), nil)
	c.ResetSession(12, "one")
	if c.dnsSecondsLocked() != 300 {
		t.Fatal("default interval")
	}
	c.SetDNSInitial("one", 60)
	interval := 30
	guards := []LoopGuard{
		{GuardAck{GuardScope{"chain", 17, "4"}, 8}, true, []GuardEndpoint{{3, 4, "203.0.113.2", 443, "tcp"}}},
		{GuardAck{GuardScope{"forward", 17, "5"}, 9}, true, []GuardEndpoint{}},
	}
	req := RuntimeConfig{Schema: 2, NodeID: 12, SessionID: "one", ConfigSeq: 4, DNSRefreshSeconds: &interval, Guards: guards}
	update := func(config RuntimeConfig, ok bool) RuntimeAck {
		t.Helper()
		ack, err := c.UpdateRuntimeConfig(config)
		if ack.Success != ok || (err == nil) != ok || ack.Persisted != ok {
			t.Fatalf("success=%v: %+v %v", ok, ack, err)
		}
		return ack
	}
	ack := update(req, true)
	if len(ack.Guards) != 2 || ack.Guards[1].GuardSeq != 9 || ack.DNSRefreshSeconds != 30 {
		t.Fatal(ack)
	}
	update(req, true)
	guards[0].Endpoints[0].IP = "203.0.113.4"
	update(req, false)
	if c.dns.guards[guards[0].GuardScope].Endpoints[0].IP != "203.0.113.2" {
		t.Fatal("alias")
	}
	guards[0].GuardSeq++
	guards[1].Complete = false
	update(req, false)
	if c.dns.guards[guards[0].GuardScope].GuardSeq != 8 {
		t.Fatal("partial batch")
	}
	req.Guards = nil
	interval = 300
	update(req, false)
	req.ConfigSeq++
	update(req, true)
	if len(c.dns.guards) != 2 {
		t.Fatal("interval erased scope")
	}
	req.ConfigSeq = 1
	update(req, false)
	req.NodeID = 8
	update(req, false)
	req.NodeID = 12
	req.ConfigSeq = 0
	req.DNSRefreshSeconds = nil
	req.Guard = &guards[0]
	update(req, true)
	if c.dnsSecondsLocked() != 300 {
		t.Fatal("guard changed interval")
	}
	c.ResetSession(12, "two")
	update(req, false)
	if len(c.dns.guards) != 0 {
		t.Fatal("guard carried into a new session")
	}
	c = NewCoordinator(nil, NewJournalStore(file), nil)
	c.ResetSession(12, "three")
	c.SetDNSInitial("three", 29)
	if c.state.DNSRefreshSeconds != 300 || c.dnsSecondsLocked() != 300 {
		t.Fatal("checkpoint lost")
	}
	c.journal = NewJournalStore(filepath.Join(file, "impossible"))
	interval = 3600
	update(RuntimeConfig{Schema: 2, NodeID: 12, SessionID: "three", ConfigSeq: 1, DNSRefreshSeconds: &interval}, false)
	if c.dnsSecondsLocked() != 300 || c.dns.configSeq != 0 {
		t.Fatal("failed persistence marked applied")
	}
}
