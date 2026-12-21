//go:build linux

package nftforward

import (
	"context"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

// Keep the real kernel change and lose exactly its first confirmation.
type lostDomainReadback struct {
	*LinuxNetlinkBackend
	miss bool
}

func (b *lostDomainReadback) changeDomain(ctx context.Context, id string, pair [2]PersistedItem, check func() error) error {
	err := b.LinuxNetlinkBackend.changeDomain(ctx, id, pair, check)
	b.miss = err == nil
	return err
}

func (b *lostDomainReadback) Inspect(ctx context.Context, id string) (InspectSnapshot, error) {
	if b.miss {
		b.miss = false
		return InspectSnapshot{}, context.DeadlineExceeded
	}
	return b.LinuxNetlinkBackend.Inspect(ctx, id)
}

func TestLinuxDomainRefreshFlowsAndCounters(t *testing.T) {
	requireRootNetnsTest(t)
	client, forward, target, sfx := newForwardNetns(t)
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	for _, suffix := range []string{"3", "4", "5"} {
		must(runIP("-n", target, "addr", "add", "10.202.2."+suffix+"/24", "dev", "vr1_"+sfx))
	}
	for _, ip := range []string{"10.202.2.2", "10.202.2.3", "10.202.2.4", "10.202.2.5"} {
		must(runInNS(target, func() error {
			addr := ip + ":8443"
			marker := []byte(ip[len(ip)-1:])
			udp, e := net.ListenPacket("udp4", addr)
			if e != nil {
				return e
			}
			t.Cleanup(func() { udp.Close() })
			go func() {
				var buf [8]byte
				for {
					_, src, e := udp.ReadFrom(buf[:])
					if e != nil {
						return
					}
					udp.WriteTo(marker, src)
				}
			}()
			tcp, e := net.Listen("tcp4", addr)
			if e != nil {
				return e
			}
			t.Cleanup(func() { tcp.Close() })
			go func() {
				for {
					conn, e := tcp.Accept()
					if e != nil {
						return
					}
					go func() {
						defer conn.Close()
						var buf [8]byte
						for {
							if _, e := conn.Read(buf[:]); e != nil {
								return
							}
							conn.Write(marker)
						}
					}()
				}
			}()
			return nil
		}))
	}
	ctx := context.Background()
	var c *Coordinator
	var backend *LinuxNetlinkBackend
	answers := map[string]string{"game.test.": "10.202.2.2"}
	q := domainRequest(123, 17000, "game.test", "alt.test")
	for i := range q.Items {
		q.Items[i].Strategy = "round"
	}
	var before InspectSnapshot
	atForward := func(fn func()) {
		t.Helper()
		must(runInNS(forward, func() error { fn(); return nil }))
	}
	atForward(func() {
		var e error
		backend, e = NewLinuxNetlinkBackend()
		must(e)
		c = testDomainNode(t, backend, fakeDomains(answers, nil))
		activateDomain(t, c, q)
		assertDomainPair(t, c, q, "10.202.2.2")
	})
	dial := func(network string) net.Conn {
		t.Helper()
		var conn net.Conn
		must(runInNS(client, func() error {
			var e error
			conn, e = net.DialTimeout(network, "10.202.1.1:17000", time.Second)
			return e
		}))
		return conn
	}
	check := func(conn net.Conn, want string) string {
		t.Helper()
		must(conn.SetDeadline(time.Now().Add(2 * time.Second)))
		_, e := conn.Write([]byte("test"))
		must(e)
		buf := make([]byte, 1)
		_, e = io.ReadFull(conn, buf)
		must(e)
		if !strings.Contains(want, string(buf)) {
			t.Fatalf("expected %s received %s", want, buf)
		}
		return string(buf)
	}
	tcp, udp := dial("tcp4"), dial("udp4")
	defer tcp.Close()
	defer udp.Close()
	check(tcp, "2")
	check(udp, "2")
	atForward(func() {
		var e error
		before, e = backend.Inspect(ctx, c.state.InstanceID)
		must(e)
		answers["game.test."] = "10.202.2.3"
		limit := backend.budget.MaxMsgs
		backend.budget.MaxMsgs = 1
		c.refreshDomains(ctx, true)
		assertDomainPair(t, c, q, "10.202.2.2")
		if len(c.state.PendingDNS) > 0 {
			t.Fatal("oversized group left pending despite verified old state")
		}
		backend.budget.MaxMsgs = limit
		c.refreshDomains(ctx, true)
		assertDomainPair(t, c, q, "10.202.2.3")
		if backend.LastApplyStats().Batches != 1 {
			t.Fatalf("expected a single atomic publication: %+v", backend.LastApplyStats())
		}
	})
	newFlow := func(proto, want string) string {
		t.Helper()
		cc := dial(proto)
		defer cc.Close()
		return check(cc, want)
	}
	for _, proto := range []string{"tcp4", "udp4"} {
		newFlow(proto, "3")
	}
	check(tcp, "2")
	check(udp, "2")
	answers["alt.test."] = "10.202.2.4"
	atForward(func() {
		c.refreshDomains(ctx, true)
		assertDomainPair(t, c, q, "10.202.2.3")
	})
	for _, proto := range []string{"tcp4", "udp4"} {
		seen := map[string]bool{}
		for range 4 {
			seen[newFlow(proto, "34")] = true
		}
		if len(seen) != 2 {
			t.Fatalf("%s did not use both pool members", proto)
		}
	}
	answers["game.test."] = "10.202.2.2"
	answers["alt.test."] = "10.202.2.3"
	atForward(func() {
		c.refreshDomains(ctx, true)
		assertDomainPair(t, c, q, "10.202.2.2")
		if len(c.dns.cleanup) != 0 {
			t.Fatal("old pool objects could not be collected")
		}
		snap, e := backend.Inspect(ctx, c.state.InstanceID)
		must(e)
		for _, it := range q.Items {
			p := c.state.Items[it.ResourceID]
			old, newer := before.Counters[p.Token], snap.Counters[p.Token]
			if old.OrigBytes == 0 || newer.OrigBytes <= old.OrigBytes || newer.ReplyBytes <= old.ReplyBytes {
				t.Fatal(fmt.Sprintf("counter discontinuity %+v -> %+v", old, newer))
			}
			t.Logf("%s token=%d bytes=%d/%d -> %d/%d", it.Transport, p.Token, old.OrigBytes, old.ReplyBytes, newer.OrigBytes, newer.ReplyBytes)
		}
	})
	check(tcp, "2")
	check(udp, "2")
	for _, proto := range []string{"tcp4", "udp4"} {
		for range 4 {
			newFlow(proto, "23")
		}
	}

	// Neither previous destination can authorize deletion of a flow to .5.
	atForward(func() {
		c.backend = &lostDomainReadback{LinuxNetlinkBackend: backend}
		answers["game.test."], answers["alt.test."] = "10.202.2.5", "10.202.2.5"
		c.refreshDomains(ctx, true)
		if len(c.state.PendingDNS) != 1 {
			t.Fatal("expected pending readback")
		}
	})
	for _, proto := range []string{"tcp4", "udp4"} {
		conn := dial(proto)
		defer conn.Close()
		check(conn, "5")
	}
	atForward(func() {
		count := func() int {
			flows, err := backend.ListConntrack(ctx)
			must(err)
			n := 0
			for _, flow := range flows {
				if flow.OrigPort == 17000 && flow.ReplySrc == "10.202.2.5" && flow.ReplyPort == 8443 {
					n++
				}
			}
			return n
		}
		if n := count(); n != 2 {
			t.Fatalf("expected two unconfirmed target connections, got %d", n)
		}
		r := c.FenceService(ctx, PlanRequest{
			Schema: 2, NodeID: q.NodeID, SessionID: q.SessionID, OperationID: "stop", Owner: q.Owner,
			PolicyEpoch: q.PolicyEpoch + 1, DeleteConntrack: true,
			ResourceIDs: []string{q.Items[0].ResourceID, q.Items[1].ResourceID},
		})
		if n := count(); !r.Success || n != 0 {
			t.Fatalf("cleanup returned %s, %d target connections remain", r.FailureCode, n)
		}
	})
}
