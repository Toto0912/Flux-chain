//go:build linux

package nftforward

import (
	"context"
	"net"
	"net/netip"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miekg/dns"
)

// This fixture runs only in an isolated process with its own loopback DNS,
// hosts and search suffix. Never change the test runner's host configuration.
func TestDomainSystemResolver(t *testing.T) {
	if os.Getenv("FC_DNS_FIXTURE") != "1" {
		t.Skip("requires the private DNS fixture")
	}
	if !domainResolver.PreferGo {
		t.Fatal("system resolver selected")
	}
	sock, e := net.ListenPacket("udp4", "127.0.0.1:53")
	if e != nil {
		t.Fatal(e)
	}
	var unexpected atomic.Int32
	server := dns.Server{PacketConn: sock, Handler: dns.HandlerFunc(func(w dns.ResponseWriter, q *dns.Msg) {
		answer := new(dns.Msg)
		answer.SetReply(q)
		answer.Authoritative = true
		answer.RecursionAvailable = true
		x := q.Question[0]
		h := dns.RR_Header{Name: x.Name, Rrtype: x.Qtype, Class: dns.ClassINET}
		switch x.Name {
		case "silent.test.":
			return
		case "empty.test.":
		case "single.", "echo.test.", "only.test.", "forbid.test.":
			if x.Qtype == dns.TypeA {
				ip := "192.0.2.44"
				if x.Name == "forbid.test." {
					ip = "127.0.0.2"
				}
				answer.Answer = []dns.RR{&dns.A{Hdr: h, A: net.ParseIP(ip)}}
			} else if x.Qtype == dns.TypeAAAA {
				answer.Answer = []dns.RR{&dns.AAAA{Hdr: h, AAAA: net.ParseIP("2001:db8::44")}}
			} else {
				unexpected.Add(1)
			}
		default:
			unexpected.Add(1)
			answer.Answer = []dns.RR{&dns.A{Hdr: h, A: net.ParseIP("192.0.2.99")}}
		}
		_ = w.WriteMsg(answer)
	})}
	go server.ActivateAndServe()
	defer server.Shutdown()
	for _, tc := range []struct {
		host   string
		family int
		want   string
	}{
		{"Game.Test", 4, "192.0.2.11"}, {"game.test.", 4, "192.0.2.11"}, {"only.test.", 4, "192.0.2.44"}, {"only.test", 6, "2001:db8::44"},
		{"single", 4, "192.0.2.44"}, {"echo.test", 4, "192.0.2.44"}, {"forbid.test", 4, "POLICY_REJECTED"}, {"empty.test", 4, "NOT_FOUND"}, {"silent.test", 4, "TIMEOUT"},
	} {
		answer := queryDNS(context.Background(), domainResolver, dnsKey{tc.family, domainName(tc.host)})
		ip, reason := (endpointFilter{family: tc.family}).first(answer, 8443)
		if ip != tc.want && reason != tc.want {
			t.Fatalf("%s v%d: got %s / %s, want %s", tc.host, tc.family, ip, reason, tc.want)
		}
		t.Log(tc.host, tc.family, ip, reason)
	}
	if unexpected.Load() != 0 {
		t.Fatal("lookup ignored hosts, requested wrong type, or leaked a search suffix")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if queryDNS(ctx, domainResolver, dnsKey{4, "silent.test"}).reason != "BUDGET_EXHAUSTED" {
		t.Fatal("outer deadline ignored")
	}
}

func TestDomainFilterUnmapAndScope(t *testing.T) {
	local := netip.MustParseAddr("10.0.0.2")
	f := endpointFilter{family: 4, local: mapAddrSet{local: true}, listenPort: 443}
	for _, ip := range []string{"0.0.0.9", "255.0.0.1", "127.112.1.2", "224.0.0.1", "::ffff:127.0.0.1", "::1", "10.0.0.2", "fe80::1%eth0"} {
		if f.accepts(ip, 443) {
			t.Fatal(ip)
		}
	}
	if !f.accepts("::ffff:192.0.2.5", 443) || !f.accepts("10.0.0.2", 8443) {
		t.Fatal("literal scope too broad")
	}
}
