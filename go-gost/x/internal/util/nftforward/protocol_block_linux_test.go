//go:build linux

package nftforward

import (
	"context"
	"fmt"
	"io"
	"net"
	"os/exec"
	"testing"
	"time"

	"github.com/google/nftables"
	"github.com/google/nftables/expr"
)

type guardLab struct {
	t                      *testing.T
	client, router, target string
	backend                *LinuxNetlinkBackend
	items                  []AppliedItem
	listeners              map[int]*net.TCPListener
}

func (l *guardLab) must(e error) {
	l.t.Helper()
	if e != nil {
		l.t.Fatal(e)
	}
}
func (l *guardLab) onRouter(fn func() error) { l.t.Helper(); l.must(runInNS(l.router, fn)) }
func (l *guardLab) set(mask int) {
	l.t.Helper()
	l.onRouter(func() error { return l.backend.ConfigureProtocol(context.Background(), "pbt", mask, []int{4, 6}) })
}
func newGuardLab(t *testing.T) *guardLab {
	t.Helper()
	requireRootNetnsTest(t)
	tag := fmt.Sprintf("pb%d", time.Now().UnixNano()%1000000)
	l := &guardLab{t: t, client: tag + "c", router: tag + "r", target: tag + "t", listeners: map[int]*net.TCPListener{}}
	for _, ns := range []string{l.client, l.router, l.target} {
		l.must(runIP("netns", "add", ns))
		t.Cleanup(func() { _ = runIP("netns", "del", ns) })
		l.must(runIP("-n", ns, "link", "set", "lo", "up"))
	}
	l.must(protoSetupVeth(l.client, tag+"a", "10.229.1.2/24", l.router, tag+"b", "10.229.1.1/24"))
	l.must(protoSetupVeth(l.target, tag+"c", "10.229.2.2/24", l.router, tag+"d", "10.229.2.1/24"))
	for i, ns := range []string{l.client, l.router, l.target, l.router} {
		addr := fmt.Sprintf("fd00:229:%d::%d/64", i/2+1, 2-i%2)
		l.must(runIP("-n", ns, "-6", "addr", "add", addr, "dev", tag+string(rune('a'+i)), "nodad"))
	}
	l.must(runInNS(l.target, func() error {
		for i, ip := range []string{"10.229.2.2", "fd00:229:2::2"} {
			ln, e := net.ListenTCP("tcp", &net.TCPAddr{IP: net.ParseIP(ip), Port: 31000})
			if e != nil {
				return e
			}
			l.listeners[4+2*i] = ln
			t.Cleanup(func() { ln.Close() })
			l.items = append(l.items, AppliedItem{Token: uint16(11 + i), Item: PlanItem{ResourceID: fmt.Sprint("item", i), Role: "forward", OwnerKind: "forward", OwnerID: 1, Engine: EngineNftables, Transport: "tcp", Family: 4 + 2*i,
				Listen: EndpointAddr{IP: []string{"0.0.0.0", "fd00:229:1::1"}[i], Port: 32000}, Targets: []TargetSpec{{TargetID: "T", IP: ip, Port: 31000}}, SNAT: []string{"10.229.2.1", "fd00:229:2::1"}[i]}})
		}
		return nil
	}))
	l.onRouter(func() error {
		if err := exec.Command("sysctl", "-qw", "net.ipv4.ip_forward=1", "net.ipv6.conf.all.forwarding=1").Run(); err != nil {
			return err
		}
		b, e := NewLinuxNetlinkBackend()
		if e != nil {
			return e
		}
		l.backend = b
		return b.Apply(context.Background(), "pbt", l.items, nil, map[uint16]int{11: 120, 12: 120})
	})
	return l
}
func (l *guardLab) pair(f int) (net.Conn, net.Conn) {
	l.t.Helper()
	addr := "10.229.1.1:32000"
	if f == 6 {
		addr = "[fd00:229:1::1]:32000"
	}
	var client net.Conn
	l.must(runInNS(l.client, func() error { var e error; client, e = net.DialTimeout("tcp", addr, 2*time.Second); return e }))
	l.must(l.listeners[f].SetDeadline(time.Now().Add(2 * time.Second)))
	server, e := l.listeners[f].Accept()
	l.must(e)
	l.t.Cleanup(func() { client.Close(); server.Close() })
	return client, server
}
func (l *guardLab) check(c, s net.Conn, data string, block bool) {
	l.t.Helper()
	l.must(c.SetWriteDeadline(time.Now().Add(time.Second)))
	_, e := io.WriteString(c, data)
	l.must(e)
	wait := time.Second
	if block {
		wait = 310 * time.Millisecond
	}
	l.must(s.SetReadDeadline(time.Now().Add(wait)))
	buf := make([]byte, len(data))
	n, e := io.ReadFull(s, buf)
	if block {
		if ne, ok := e.(net.Error); !ok || !ne.Timeout() || n != 0 {
			l.t.Fatalf("unexpected target read %d: %v", n, e)
		}
		return
	}
	if e != nil || string(buf) != data {
		l.t.Fatalf("failed to relay %x: %d %v", data, n, e)
	}
}
func TestLinuxProtocolBlockMatrix(t *testing.T) {
	l := newGuardLab(t)
	for mask := 0; mask <= 7; mask++ {
		l.set(mask)
		for _, f := range []int{4, 6} {
			for i, p := range []string{"GET /", "\x16\x03\x03\x00\x04\x01", "\x05\x01\x00"} {
				c, s := l.pair(f)
				l.check(c, s, p, mask&(1<<i) != 0)
				c.Close()
				s.Close()
			}
		}
	}
	for _, tc := range []struct {
		data string
		drop bool
	}{
		{"GETX", false}, {"\x16\x03\x03\x00\x03\x01", false}, {"\x16\x03\x01\x48\x00\x01", true}, {"\x16\x03\x03\x48\x01\x01", false},
		{"\x16\x03\x03\x00\x04\x02", false}, {"\x04\x01abcd", false}, {"\x04\x02abcde", true},
		{"\x05\x04\x01\x01\x01\x02", true}, {"\x05\x05\x01\x01\x01\x01\x00", false},
		{"\x05\x01\x01\x00", false}, {"\x05\x04\x01", false}, {"\x05\x04\x00", true},
	} {
		c, s := l.pair(4)
		l.check(c, s, tc.data, tc.drop)
		c.Close()
		s.Close()
	}
}
func TestLinuxProtocolBlockFlowState(t *testing.T) {
	l := newGuardLab(t)
	a, b := l.pair(4)
	l.set(1)
	l.check(a, b, "GET /", false)
	c, d := l.pair(4)
	l.check(c, d, "hello", false)
	l.check(c, d, "GET /", false)
	l.check(d, c, "GET /", false)
	e, f := l.pair(6)
	g, h := l.pair(6)
	l.set(7)
	l.check(e, f, "GET /", true)
	l.set(0)
	l.check(e, f, "GET /", true)
	l.check(g, h, "GET /", false)
	l.set(1)
	l.check(g, h, "GET /", false)
}
func TestLinuxProtocolBlockIsolation(t *testing.T) {
	l := newGuardLab(t)
	l.onRouter(func() error {
		c, _ := nftables.New()
		t4 := &nftables.Table{Name: "fc_pbt", Family: nftables.TableFamilyIPv4}
		ch := c.AddChain(&nftables.Chain{Name: guardName, Table: t4})
		if e := c.Flush(); e != nil {
			return e
		}
		if e := l.backend.ConfigureProtocol(context.Background(), "pbt", 7, []int{6, 4}); e == nil {
			return fmt.Errorf("unowned hook accepted")
		}
		if _, e := c.ListChain(t4, ch.Name); e != nil {
			return fmt.Errorf("foreign chain removed: %w", e)
		}
		return nil
	})
	c, s := l.pair(6)
	l.check(c, s, "GET /", false)
}
func TestLinuxProtocolBlockStagingRecovery(t *testing.T) {
	l := newGuardLab(t)
	for _, mask := range []int{0, 7} {
		l.set(mask)
		l.onRouter(func() error {
			c, err := nftables.New()
			if err != nil {
				return err
			}
			tbl := &nftables.Table{Name: "fc_pbt", Family: nftables.TableFamilyIPv4}
			_, dst, err := ownedProtocolChain(c, tbl, guardName)
			if err != nil {
				return err
			}
			spare := pbSlotA
			if dst == spare {
				spare = pbSlotB
			}
			ch := c.AddChain(&nftables.Chain{Name: spare, Table: tbl})
			c.AddRule(&nftables.Rule{Table: tbl, Chain: ch, Exprs: protocolRules(7)[0], UserData: pbOwner})
			if err = c.Flush(); err != nil {
				return err
			}
			if err = l.backend.ConfigureProtocol(context.Background(), "pbt", mask, []int{4}); err != nil {
				return err
			}
			if leftover, _, e := ownedProtocolChain(c, tbl, spare); e != nil || leftover != nil {
				return fmt.Errorf("stale slot after recovery: %s", spare)
			}
			_, after, err := ownedProtocolChain(c, tbl, guardName)
			if err != nil || after != dst {
				return fmt.Errorf("active slot changed from %q to %q", dst, after)
			}
			return nil
		})
		c, d := l.pair(4)
		l.check(c, d, "GET /", mask == 7)
	}
}

func TestLinuxProtocolBlockUpgrade(t *testing.T) {
	l := newGuardLab(t)
	l.onRouter(func() error {
		rep, e := l.backend.ProbeCapabilities(context.Background(), "pbt", true)
		if e != nil || !rep.Features.ProtocolBlockIPv4 || !rep.Features.ProtocolBlockIPv6 {
			return fmt.Errorf("protocol not verified: %+v: %v", rep, e)
		}
		return nil
	})
	l.set(7)
	l.set(7)
	l.onRouter(func() error {
		c, _ := nftables.New()
		tbl := &nftables.Table{Name: "fc_pbt", Family: nftables.TableFamilyIPv4}
		_, dst, err := ownedProtocolChain(c, tbl, guardName)
		if err != nil {
			return err
		}
		slot, err := c.ListChain(tbl, dst)
		if err != nil {
			return err
		}
		c.AddRule(&nftables.Rule{Table: tbl, Chain: slot, Exprs: expressions{&expr.Verdict{Kind: expr.VerdictReturn}}, UserData: pbOwner})
		return c.Flush()
	})
	l.set(7)
	c, d := l.pair(4)
	l.check(c, d, "GET /", true)
	l.onRouter(func() error {
		if e := l.backend.Apply(context.Background(), "pbt", nil, nil, nil); e != nil {
			return e
		}
		conn, _ := nftables.New()
		cs, e := conn.ListChains()
		if e != nil {
			return e
		}
		for _, ch := range cs {
			if ch.Name == guardName || ch.Name == pbSlotA || ch.Name == pbSlotB {
				return fmt.Errorf("leaked protocol chain")
			}
		}
		return nil
	})
}
func TestLinuxProtocolBlockRestart(t *testing.T) {
	l := newGuardLab(t)
	ctx := context.Background()
	for _, step := range []struct {
		saved, live int
		rebuild     bool
	}{{0, 7, false}, {7, 7, false}, {7, 0, true}, {0, 0, true}} {
		l.set(step.live)
		l.onRouter(func() error {
			if step.rebuild {
				c, _ := nftables.New()
				for _, f := range tableFamilies {
					c.DelTable(&nftables.Table{Name: tableNameForFamily("pbt", f.id), Family: f.nft})
				}
				if e := c.Flush(); e != nil {
					return e
				}
			}
			next, e := NewLinuxNetlinkBackend()
			if e != nil {
				return e
			}
			if e = next.ConfigureProtocol(ctx, "pbt", step.saved, nil); e != nil {
				return e
			}
			if e = next.Apply(ctx, "pbt", l.items, nil, map[uint16]int{11: 120, 12: 120}); e != nil {
				return e
			}
			l.backend = next
			snap, e := next.Inspect(ctx, "pbt")
			if e != nil {
				return e
			}
			if len(snap.ProtocolMismatch) > 0 {
				return fmt.Errorf("restored guard mismatch: %v", snap.ProtocolMismatch)
			}
			return nil
		})
		for _, f := range []int{4, 6} {
			c, d := l.pair(f)
			l.check(c, d, "GET /", step.saved != 0)
		}
	}
}
func TestProtocolBatchBudget(t *testing.T) {
	for i := 0; i <= 7; i++ {
		for _, rule := range append(protocolRules(i), protocolEntry(pbSlotA)) {
			n := 256
			for _, op := range rule {
				b, e := expr.Marshal(byte(nftables.TableFamilyIPv6), op)
				if e != nil {
					t.Fatal(e)
				}
				n += 4 + len(b)
			}
			if n*8+512 > DefaultBatchBudget.MaxBytes || 9 > DefaultBatchBudget.MaxMsgs {
				t.Fatalf("batch budget exceeded: %d", n)
			}
		}
	}
}

func TestProtocolGuardFollowsLiveIngress(t *testing.T) {
	wild := IngressAnyKey{Family: 4, Proto: 6, Port: 8080}
	fixed := IngressKey{Family: 6, IP: "2001:db8::1", Proto: 6, Port: 8080}
	s := InspectSnapshot{ManagedAny: map[IngressAnyKey]bool{wild: true}, ManagedIP: map[IngressKey]bool{fixed: true}}
	if snapshotHasTCP(s, 4) || snapshotHasTCP(s, 6) {
		t.Fatal("paused items must not require a guard")
	}
	s.IngressAny = map[IngressAnyKey]uint16{wild: 1}
	if !snapshotHasTCP(s, 4) || snapshotHasTCP(s, 6) {
		t.Fatal("wildcard family not isolated")
	}
	s.IngressIP = map[IngressKey]uint16{fixed: 2}
	if !snapshotHasTCP(s, 6) {
		t.Fatal("live address-bound TCP must require a guard")
	}
}
