//go:build linux

package nftforward

import (
	"context"
	"fmt"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/testkit"
	"github.com/go-gost/x/meter"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/nftables"
	"github.com/vishvananda/netns"
)

func requireRootNetnsTest(t *testing.T) {
	t.Helper()
	if os.Geteuid() != 0 {
		t.Skip("skipping real Linux kernel netns/nftables integration test (requires root/CAP_NET_ADMIN)")
	}
	if _, err := exec.LookPath("ip"); err != nil {
		t.Skip("skipping real Linux kernel netns/nftables integration test (iproute2 not installed)")
	}
}

func runIP(args ...string) error {
	out, err := exec.Command("ip", args...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("ip %s: %w (%s)", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return nil
}

func runInNS(nsName string, fn func() error) error {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	orig, err := netns.Get()
	if err != nil {
		return err
	}
	defer orig.Close()
	target, err := netns.GetFromName(nsName)
	if err != nil {
		return err
	}
	defer target.Close()
	if err := netns.Set(target); err != nil {
		return err
	}
	defer func() { _ = netns.Set(orig) }()
	return fn()
}

func TestLinuxKernelCapabilityAndThirdPartyTableIsolation(t *testing.T) {
	requireRootNetnsTest(t)

	nsName := fmt.Sprintf("fc_cap_%d", time.Now().UnixNano()%100000)
	if err := runIP("netns", "add", nsName); err != nil {
		t.Fatalf("create netns: %v", err)
	}
	defer func() { _ = runIP("netns", "del", nsName) }()

	err := runInNS(nsName, func() error {
		_ = exec.Command("sysctl", "-w", "net.ipv4.ip_forward=1").Run()
		// Create a third-party table that must remain untouched
		conn, err := nftables.New()
		if err != nil {
			return err
		}
		foreign := conn.AddTable(&nftables.Table{Family: nftables.TableFamilyIPv4, Name: "foreign_third_party"})
		policy := nftables.ChainPolicyAccept
		conn.AddChain(&nftables.Chain{
			Table:    foreign,
			Name:     "foreign_in",
			Hooknum:  nftables.ChainHookInput,
			Priority: nftables.ChainPriorityFilter,
			Type:     nftables.ChainTypeFilter,
			Policy:   &policy,
		})
		if err := conn.Flush(); err != nil {
			return err
		}

		ipFwdBefore, _ := os.ReadFile("/proc/sys/net/ipv4/ip_forward")

		b, err := NewLinuxNetlinkBackend()
		if err != nil {
			return err
		}
		rep, err := b.ProbeCapabilities(context.Background(), "cap01", true)
		if err != nil {
			return fmt.Errorf("ProbeCapabilities: %w", err)
		}
		if !rep.ActiveVerified || !rep.Features.IPv4 || !rep.Features.NAT || !rep.Features.NamedCounter || !rep.Features.TimedSet {
			return fmt.Errorf("unexpected capability report: %+v", rep)
		}

		// Verify foreign table still exists and sysctl was not modified
		tables, err := conn.ListTablesOfFamily(nftables.TableFamilyIPv4)
		if err != nil {
			return err
		}
		foundForeign := false
		for _, tbl := range tables {
			if tbl.Name == "foreign_third_party" {
				foundForeign = true
			}
		}
		if !foundForeign {
			return fmt.Errorf("foreign_third_party table disappeared")
		}
		ipFwdAfter, _ := os.ReadFile("/proc/sys/net/ipv4/ip_forward")
		if string(ipFwdBefore) != string(ipFwdAfter) {
			return fmt.Errorf("ip_forward changed unexpectedly")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestLinuxKernelDualProtocolAndExactByteAccounting(t *testing.T) {
	requireRootNetnsTest(t)

	sfx := fmt.Sprintf("%d", time.Now().UnixNano()%100000)
	nsC, nsF, nsT := "fc_c_"+sfx, "fc_f_"+sfx, "fc_t_"+sfx
	for _, ns := range []string{nsC, nsF, nsT} {
		if err := runIP("netns", "add", ns); err != nil {
			t.Fatalf("add netns %s: %v", ns, err)
		}
		defer func(n string) { _ = runIP("netns", "del", n) }(ns)
		_ = runIP("netns", "exec", ns, "ip", "link", "set", "lo", "up")
	}

	// Wire: nsC (10.200.1.2) <-> nsF (10.200.1.1 | 10.200.2.1) <-> nsT (10.200.2.2)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(runIP("link", "add", "vc0_"+sfx, "type", "veth", "peer", "name", "vf0_"+sfx))
	must(runIP("link", "set", "vc0_"+sfx, "netns", nsC))
	must(runIP("link", "set", "vf0_"+sfx, "netns", nsF))
	must(runIP("netns", "exec", nsC, "ip", "addr", "add", "10.200.1.2/24", "dev", "vc0_"+sfx))
	must(runIP("netns", "exec", nsC, "ip", "link", "set", "vc0_"+sfx, "up"))
	must(runIP("netns", "exec", nsC, "ip", "route", "add", "default", "via", "10.200.1.1"))
	must(runIP("netns", "exec", nsF, "ip", "addr", "add", "10.200.1.1/24", "dev", "vf0_"+sfx))
	must(runIP("netns", "exec", nsF, "ip", "link", "set", "vf0_"+sfx, "up"))

	must(runIP("link", "add", "vf1_"+sfx, "type", "veth", "peer", "name", "vt0_"+sfx))
	must(runIP("link", "set", "vf1_"+sfx, "netns", nsF))
	must(runIP("link", "set", "vt0_"+sfx, "netns", nsT))
	must(runIP("netns", "exec", nsF, "ip", "addr", "add", "10.200.2.1/24", "dev", "vf1_"+sfx))
	must(runIP("netns", "exec", nsF, "ip", "link", "set", "vf1_"+sfx, "up"))
	must(runIP("netns", "exec", nsT, "ip", "addr", "add", "10.200.2.2/24", "dev", "vt0_"+sfx))
	must(runIP("netns", "exec", nsT, "ip", "link", "set", "vt0_"+sfx, "up"))
	must(runIP("netns", "exec", nsT, "ip", "route", "add", "default", "via", "10.200.2.1"))
	must(runIP("netns", "exec", nsF, "sysctl", "-w", "net.ipv4.ip_forward=1"))

	// Start UDP & TCP echo servers inside nsT (without touching host)
	stopCh := make(chan struct{})
	defer close(stopCh)
	must(runInNS(nsT, func() error {
		udpLn, err := net.ListenPacket("udp4", "10.200.2.2:19000")
		if err != nil {
			return err
		}
		go func() {
			<-stopCh
			_ = udpLn.Close()
		}()
		go func() {
			buf := make([]byte, 2048)
			for {
				n, addr, err := udpLn.ReadFrom(buf)
				if err != nil {
					return
				}
				_, _ = udpLn.WriteTo(buf[:n], addr)
			}
		}()

		tcpLn, err := net.Listen("tcp4", "10.200.2.2:19000")
		if err != nil {
			return err
		}
		go func() {
			<-stopCh
			_ = tcpLn.Close()
		}()
		go func() {
			for {
				c, err := tcpLn.Accept()
				if err != nil {
					return
				}
				go func(conn net.Conn) {
					defer conn.Close()
					_, _ = io.Copy(conn, conn)
				}(c)
			}
		}()
		return nil
	}))

	// Apply nftables dual-protocol rule inside nsF
	tmpDir := t.TempDir()
	var coord *Coordinator
	var ledger *meter.Book
	must(runInNS(nsF, func() error {
		b, err := NewLinuxNetlinkBackend()
		if err != nil {
			return err
		}
		coord = NewCoordinator(b, NewJournalStore(filepath.Join(tmpDir, "nft-state.json")), []byte("k1"))
		req := PlanRequest{
			Schema:      1,
			OperationID: "op-fwd-1",
			NodeID:      1,
			Owner:       OwnerRef{Kind: "forward", ID: 1},
			Revision:    1,
			Items: []PlanItem{
				{
					ResourceID: "fwd-1-udp", OwnerKind: "forward", OwnerID: 1, Role: "forward",
					Engine: EngineNftables, Family: 4, Transport: "udp",
					Listen:  EndpointAddr{IP: "10.200.1.1", Port: 20000},
					Targets: []TargetSpec{{TargetID: "T1", IP: "10.200.2.2", Port: 19000}},
					SNAT:    "10.200.2.1", Billing: "account", BindingID: "b1", MeterEpoch: 1, LeaseSeconds: 30,
				},
				{
					ResourceID: "fwd-1-tcp", OwnerKind: "forward", OwnerID: 1, Role: "forward",
					Engine: EngineNftables, Family: 4, Transport: "tcp",
					Listen:  EndpointAddr{IP: "10.200.1.1", Port: 20000},
					Targets: []TargetSpec{{TargetID: "T1", IP: "10.200.2.2", Port: 19000}},
					SNAT:    "10.200.2.1", Billing: "account", BindingID: "b1", MeterEpoch: 1, LeaseSeconds: 30,
				},
			},
		}
		site := wire.Site{InstallationID: "meter-kernel", NodeID: 1, InstanceID: coord.state.InstanceID}
		coord.nodeID = 1
		ledger, err = meter.Open(filepath.Join(tmpDir, "book"), site, true)
		if err != nil {
			return err
		}
		t.Cleanup(func() { ledger.Close() })
		if err = coord.AttachLedger(ledger); err != nil {
			return err
		}
		for i := range req.Items {
			item := &req.Items[i]
			item.Generation = 1
			item.ServiceName = "1_7_2_" + item.Transport
			a, w := testkit.Sample()
			m := a.Meters[0]
			m.Engine = "nftables"
			m.MeterBasis = "nft_ip_bytes"
			m.Owner.OwnerID = 1
			m.BindingID = "b1"
			m.Generation = 1
			m.ResourceID = item.ResourceID
			m.ServiceName = item.ServiceName
			m.Stream = wire.StreamKey{Site: site, StreamID: item.ResourceID, MeterEpoch: 1}
			terms, e := meter.FromWallet(m, a.Price, 1, w)
			if e != nil {
				return e
			}
			if err = coord.ArmMeter(m, terms, wire.Position{}, time.Now().UnixMilli()); err != nil {
				return err
			}
		}
		rec := coord.ActivatePlan(context.Background(), req)
		if !rec.Success {
			return fmt.Errorf("ActivatePlan failed: %s (%s)", rec.Message, rec.FailureCode)
		}
		return nil
	}))
	defer coord.Stop()

	// Send 1,000 x 123B UDP packets and 1 TCP echo from nsC -> nsF(20000) -> nsT(19000)
	payload := make([]byte, 123)
	for i := range payload {
		payload[i] = byte('a' + (i % 26))
	}
	must(runInNS(nsC, func() error {
		conn, err := net.DialUDP("udp4", nil, &net.UDPAddr{IP: net.ParseIP("10.200.1.1"), Port: 20000})
		if err != nil {
			return err
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		rx := make([]byte, 256)
		for i := 0; i < 1000; i++ {
			if _, err := conn.Write(payload); err != nil {
				return fmt.Errorf("udp write %d: %w", i, err)
			}
			n, err := conn.Read(rx)
			if err != nil || n != 123 {
				return fmt.Errorf("udp read %d: n=%d err=%v", i, n, err)
			}
		}

		tc, err := net.DialTimeout("tcp4", "10.200.1.1:20000", 3*time.Second)
		if err != nil {
			return fmt.Errorf("tcp dial: %w", err)
		}
		defer tc.Close()
		_ = tc.SetDeadline(time.Now().Add(3 * time.Second))
		if _, err := tc.Write([]byte("ping-tcp")); err != nil {
			return err
		}
		tb := make([]byte, 8)
		if _, err := io.ReadFull(tc, tb); err != nil || string(tb) != "ping-tcp" {
			return fmt.Errorf("tcp echo: %q err=%v", string(tb), err)
		}
		return nil
	}))

	// Verify exact AC-01 byte accounting (1,000 * (123 + 28) = 151,000 B in each direction)
	must(runInNS(nsF, func() error {
		insp := coord.InspectPlan(context.Background(), PlanRequest{ResourceIDs: []string{"fwd-1-udp", "fwd-1-tcp"}})
		if !insp.Success || len(insp.ResourceResults) != 2 {
			return fmt.Errorf("inspect failed: %+v", insp)
		}
		udpRes := insp.ResourceResults[0]
		if udpRes.RawD != "151000" || udpRes.RawU != "151000" {
			return fmt.Errorf("AC-01 expected 151000/151000 bytes for 1000x123B IPv4 UDP, got %s/%s", udpRes.RawD, udpRes.RawU)
		}
		tcpRes := insp.ResourceResults[1]
		if tcpRes.RawD == "0" || tcpRes.RawU == "0" {
			return fmt.Errorf("expected non-zero TCP counters, got %s/%s", tcpRes.RawD, tcpRes.RawU)
		}
		// Compare sampled and inspected counters, including a repeated filter token.
		sampled, err := coord.backend.ReadCounters(context.Background(), coord.state.InstanceID, []uint16{udpRes.Token, udpRes.Token})
		if err != nil || len(sampled) != 1 || !sampled[udpRes.Token].Present ||
			sampled[udpRes.Token].OrigBytes != 151000 || sampled[udpRes.Token].ReplyBytes != 151000 {
			return fmt.Errorf("unexpected UDP sample: %v, err=%v", sampled, err)
		}
		if tcpRes.ActiveFlows == 0 {
			return fmt.Errorf("TCP witness missing before UDP fence")
		}
		coord.SampleAndFlushUsage(context.Background())
		if len(coord.state.PendingBatches) != 0 {
			return fmt.Errorf("legacy queue not isolated")
		}
		for _, id := range []string{"fwd-1-udp", "fwd-1-tcp"} {
			p, ok, e := ledger.Packet(coord.streams[id], func(wire.Settlement) bool { return true })
			if e != nil || !ok || p.RawEnd.D == 0 || p.RawEnd.U == 0 {
				return fmt.Errorf("entry missing %s: %v", id, e)
			}
			if id == "fwd-1-udp" && (p.RawEnd.D != 151000 || p.RawEnd.U != 151000) {
				return fmt.Errorf("wrong IP byte basis: %+v", p.RawEnd)
			}
			t.Logf("%s unified settle raw %d/%d", id, p.RawEnd.D, p.RawEnd.U)
			charge, e := p.Cost()
			if e != nil {
				return e
			}
			if e = ledger.Confirm(p.ACK(charge)); e != nil {
				return e
			}
		}
		// Fence UDP rule and verify immediate drop on subsequent packet
		fence := coord.FenceService(context.Background(), PlanRequest{
			OperationID:     "op-fence-1",
			ResourceIDs:     []string{"fwd-1-udp"},
			DeleteConntrack: true,
		})
		if !fence.Success {
			return fmt.Errorf("fence failed: %s", fence.Message)
		}
		flows, err := coord.backend.ListConntrack(context.Background())
		if err != nil {
			return err
		}
		tcpSeen := false
		for _, flow := range flows {
			if flow.Token == udpRes.Token {
				return fmt.Errorf("UDP connection not removed")
			}
			tcpSeen = tcpSeen || flow.Token == tcpRes.Token
		}
		if !tcpSeen {
			return fmt.Errorf("unrelated TCP connection removed")
		}
		return nil
	}))

	// Verify fenced UDP packet is dropped within 300ms timeout
	must(runInNS(nsC, func() error {
		conn, err := net.DialUDP("udp4", nil, &net.UDPAddr{IP: net.ParseIP("10.200.1.1"), Port: 20000})
		if err != nil {
			return err
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(300 * time.Millisecond))
		_, _ = conn.Write(payload)
		rx := make([]byte, 256)
		if n, err := conn.Read(rx); err == nil && n > 0 {
			return fmt.Errorf("expected fenced UDP packet to be dropped, but received %d bytes", n)
		}
		return nil
	}))
}

func TestLinuxKernelThreeHopChainWithPeerFilterAndScopedTcpProbe(t *testing.T) {
	requireRootNetnsTest(t)

	sfx := fmt.Sprintf("3h%d", time.Now().UnixNano()%10000)
	// 6 isolated network namespaces: Client -> E -> A -> B -> C -> Target
	names := []string{
		"fc_c_" + sfx, "fc_e_" + sfx, "fc_a_" + sfx,
		"fc_b_" + sfx, "fc_x_" + sfx, "fc_t_" + sfx,
	}
	for _, ns := range names {
		if err := runIP("netns", "add", ns); err != nil {
			t.Fatalf("add netns %s: %v", ns, err)
		}
		defer func(n string) { _ = runIP("netns", "del", n) }(ns)
		_ = runIP("netns", "exec", ns, "ip", "link", "set", "lo", "up")
	}

	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}

	// Link pairs: 0:C<->E (10.201.1.0/24), 1:E<->A (.2.0), 2:A<->B (.3.0), 3:B<->C (.4.0), 4:C<->T (.5.0)
	for i := 0; i < 5; i++ {
		l := fmt.Sprintf("v%dl_%s", i, sfx)
		r := fmt.Sprintf("v%dr_%s", i, sfx)
		must(runIP("link", "add", l, "type", "veth", "peer", "name", r))
		must(runIP("link", "set", l, "netns", names[i]))
		must(runIP("link", "set", r, "netns", names[i+1]))
		must(runIP("netns", "exec", names[i], "ip", "addr", "add", fmt.Sprintf("10.201.%d.1/24", i+1), "dev", l))
		must(runIP("netns", "exec", names[i], "ip", "link", "set", l, "up"))
		must(runIP("netns", "exec", names[i+1], "ip", "addr", "add", fmt.Sprintf("10.201.%d.2/24", i+1), "dev", r))
		must(runIP("netns", "exec", names[i+1], "ip", "link", "set", r, "up"))
	}
	// Client default via E; Target default via C; enable ip_forward on E, A, B, C
	must(runIP("netns", "exec", names[0], "ip", "route", "add", "default", "via", "10.201.1.2"))
	must(runIP("netns", "exec", names[5], "ip", "route", "add", "default", "via", "10.201.5.1"))
	for i := 1; i <= 4; i++ {
		must(runIP("netns", "exec", names[i], "sysctl", "-w", "net.ipv4.ip_forward=1"))
	}

	// Start UDP + TCP echo servers on Target (10.201.5.2:19080)
	var targetDatagrams atomic.Int64
	stopCh := make(chan struct{})
	defer close(stopCh)
	must(runInNS(names[5], func() error {
		udpLn, err := net.ListenPacket("udp4", "10.201.5.2:19080")
		if err != nil {
			return err
		}
		go func() { <-stopCh; _ = udpLn.Close() }()
		go func() {
			buf := make([]byte, 2048)
			for {
				n, addr, err := udpLn.ReadFrom(buf)
				if err != nil {
					return
				}
				targetDatagrams.Add(1)
				_, _ = udpLn.WriteTo(buf[:n], addr)
			}
		}()
		tcpLn, err := net.Listen("tcp4", "10.201.5.2:19080")
		if err != nil {
			return err
		}
		go func() { <-stopCh; _ = tcpLn.Close() }()
		go func() {
			for {
				c, err := tcpLn.Accept()
				if err != nil {
					return
				}
				go func(conn net.Conn) {
					defer conn.Close()
					_, _ = io.Copy(conn, conn)
				}(c)
			}
		}()
		return nil
	}))

	// Configure 4 nftables coordinators on E, A, B, C (zero user-space business proxies!)
	tmpRoot := t.TempDir()
	coords := make([]*Coordinator, 4)
	sharedProbeSecret := []byte("shared-chain-probe-secret")
	nodeSpecs := []struct {
		idx          int
		role         string
		listenIP     string
		listenPort   int
		probePort    int
		allowedPeers []string
		nextIP       string
		nextPort     int
		snatIP       string
	}{
		{0, "entry", "10.201.1.2", 20000, 0, nil, "10.201.2.2", 21001, "10.201.2.1"},
		{1, "relay", "10.201.2.2", 21001, 21101, []string{"10.201.2.1"}, "10.201.3.2", 22001, "10.201.3.1"},
		{2, "relay", "10.201.3.2", 22001, 22101, []string{"10.201.3.1"}, "10.201.4.2", 23001, "10.201.4.1"},
		{3, "exit", "10.201.4.2", 23001, 23101, []string{"10.201.4.1"}, "10.201.5.2", 19080, "10.201.5.1"},
	}

	for _, sp := range nodeSpecs {
		sp := sp
		must(runInNS(names[sp.idx+1], func() error {
			b, err := NewLinuxNetlinkBackend()
			if err != nil {
				return err
			}
			c := NewCoordinator(b, NewJournalStore(filepath.Join(tmpRoot, fmt.Sprintf("n%d.json", sp.idx))), sharedProbeSecret)
			coords[sp.idx] = c
			items := []PlanItem{
				{
					ResourceID: fmt.Sprintf("ch-1-n%d-udp", sp.idx), OwnerKind: "chain", OwnerID: 1,
					Role: sp.role, Engine: EngineNftables, Family: 4, Transport: "udp",
					Listen:       EndpointAddr{IP: sp.listenIP, Port: sp.listenPort},
					AllowedPeers: sp.allowedPeers,
					Next:         &EndpointAddr{IP: sp.nextIP, Port: sp.nextPort},
					SNAT:         sp.snatIP, LeaseSeconds: 60, ProbePort: sp.probePort,
				},
				{
					ResourceID: fmt.Sprintf("ch-1-n%d-tcp", sp.idx), OwnerKind: "chain", OwnerID: 1,
					Role: sp.role, Engine: EngineNftables, Family: 4, Transport: "tcp",
					Listen:       EndpointAddr{IP: sp.listenIP, Port: sp.listenPort},
					AllowedPeers: sp.allowedPeers,
					Next:         &EndpointAddr{IP: sp.nextIP, Port: sp.nextPort},
					SNAT:         sp.snatIP, LeaseSeconds: 60,
				},
			}
			rec := c.ActivatePlan(context.Background(), PlanRequest{
				Schema: 1, OperationID: fmt.Sprintf("op-n%d", sp.idx),
				NodeID: int64(sp.idx + 1), Owner: OwnerRef{Kind: "chain", ID: 1}, Revision: 1, Items: items,
			})
			if !rec.Success {
				return fmt.Errorf("node %d activate failed: %s", sp.idx, rec.Message)
			}
			return nil
		}))
		defer coords[sp.idx].Stop()
	}

	// Verify real UDP & TCP transit end-to-end across all 4 nftables hops
	must(runInNS(names[0], func() error {
		uc, err := net.DialUDP("udp4", nil, &net.UDPAddr{IP: net.ParseIP("10.201.1.2"), Port: 20000})
		if err != nil {
			return err
		}
		defer uc.Close()
		_ = uc.SetDeadline(time.Now().Add(3 * time.Second))
		if _, err := uc.Write([]byte("3hop-udp-ok")); err != nil {
			return err
		}
		buf := make([]byte, 64)
		n, err := uc.Read(buf)
		if err != nil || string(buf[:n]) != "3hop-udp-ok" {
			return fmt.Errorf("3-hop udp echo failed: n=%d err=%v", n, err)
		}

		tc, err := net.DialTimeout("tcp4", "10.201.1.2:20000", 3*time.Second)
		if err != nil {
			return err
		}
		defer tc.Close()
		_ = tc.SetDeadline(time.Now().Add(3 * time.Second))
		if _, err := tc.Write([]byte("3hop-tcp-ok")); err != nil {
			return err
		}
		tbuf := make([]byte, 11)
		if _, err := io.ReadFull(tc, tbuf); err != nil || string(tbuf) != "3hop-tcp-ok" {
			return fmt.Errorf("3-hop tcp echo failed: %q err=%v", string(tbuf), err)
		}
		return nil
	}))

	// Verify all 4 hops recorded non-zero kernel counters for both UDP and TCP
	for i := 0; i < 4; i++ {
		must(runInNS(names[i+1], func() error {
			insp := coords[i].InspectPlan(context.Background(), PlanRequest{
				ResourceIDs: []string{fmt.Sprintf("ch-1-n%d-udp", i), fmt.Sprintf("ch-1-n%d-tcp", i)},
			})
			if !insp.Success || len(insp.ResourceResults) != 2 {
				return fmt.Errorf("hop %d inspect failed", i)
			}
			for _, rr := range insp.ResourceResults {
				if rr.RawD == "0" || rr.RawU == "0" {
					return fmt.Errorf("CH/E2E-06 hop %d resource %s missed kernel counters: %+v", i, rr.ResourceID, rr)
				}
			}
			return nil
		}))
	}

	relayBytes := func() (string, error) {
		var raw string
		err := runInNS(names[2], func() error {
			rr := coords[1].InspectPlan(context.Background(), PlanRequest{ResourceIDs: []string{"ch-1-n1-udp"}})
			if !rr.Success || len(rr.ResourceResults) != 1 {
				return fmt.Errorf("relay inspection unavailable")
			}
			raw = rr.ResourceResults[0].RawD
			return nil
		})
		return raw, err
	}
	before, e := relayBytes()
	must(e)
	targetBefore := targetDatagrams.Load()
	// Supply a real reverse route, so a missing reply alone cannot pass the test.
	must(runIP("netns", "exec", names[2], "ip", "route", "replace", "10.201.1.0/24", "via", "10.201.2.1"))

	// CH-08: Unauthorized direct packet to relay A (10.201.2.2:21001) from Client must be dropped by allowedPeers
	must(runIP("netns", "exec", names[0], "ip", "route", "add", "10.201.2.2/32", "via", "10.201.1.2"))
	must(runInNS(names[0], func() error {
		uc, err := net.DialUDP("udp4", nil, &net.UDPAddr{IP: net.ParseIP("10.201.2.2"), Port: 21001})
		if err != nil {
			return err
		}
		defer uc.Close()
		_ = uc.SetDeadline(time.Now().Add(300 * time.Millisecond))
		if _, err = uc.Write([]byte("peer-test")); err != nil {
			return err
		}
		rx := make([]byte, 32)
		if n, err := uc.Read(rx); err == nil && n > 0 {
			return fmt.Errorf("CH-08 failed: unauthorized peer packet to relay A was forwarded")
		}
		return nil
	}))
	after, e := relayBytes()
	must(e)
	if before != after || targetBefore != targetDatagrams.Load() {
		t.Fatal("unexpected relay or target traffic from disallowed peer")
	}

	// E2E-07: ScopedTcpProbeServer multi-hop grant + per-node independent secret & ticket verification
	// (Run listeners in current process netns to avoid Go goroutine thread migration across test netns)
	localProbeA := NewScopedTcpProbeServer(nil)
	localProbeB := NewScopedTcpProbeServer(nil)
	localProbeC := NewScopedTcpProbeServer(nil)
	defer localProbeA.Close()
	defer localProbeB.Close()
	defer localProbeC.Close()
	must(localProbeA.EnsureListener("127.0.0.1", 31101))
	must(localProbeB.EnsureListener("127.0.0.1", 32101))
	must(localProbeC.EnsureListener("127.0.0.1", 33101))
	targetProbeLn, err := net.Listen("tcp4", "127.0.0.1:39080")
	must(err)
	defer targetProbeLn.Close()
	go func() {
		for {
			c, err := targetProbeLn.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()
	scope := TcpProbeScope{ChainID: 1, DeploymentID: "dep-1", Revision: 1, RoundID: "r1", SourceNodeID: 1, DestNodeID: 4, SuffixKey: "2_3_4", TargetRef: "T1", Nonce: "n1"}
	// Segment LOCAL_ACK check
	segTicket, err := localProbeA.IssueGrant(TcpProbeGrant{Scope: scope})
	must(err)
	segLat, segPhase, err := localProbeA.ProbeLocalDuration(context.Background(), "127.0.0.1:31101", scope, segTicket, 2000)
	if err != nil || segPhase != "LOCAL_ACK" || segLat <= 0 {
		t.Fatalf("E2E-07 scoped TCP local segment probe failed: lat=%v phase=%s err=%v", segLat, segPhase, err)
	}
	// Multi-hop TCP_CHAIN with 3 distinct tickets
	ticketA, err := localProbeA.registerGrant(TcpProbeGrant{Scope: scope, NextHost: "127.0.0.1", NextPort: 32101})
	must(err)
	ticketB, err := localProbeB.registerGrant(TcpProbeGrant{Scope: scope, NextHost: "127.0.0.1", NextPort: 33101})
	must(err)
	ticketC, err := localProbeC.registerGrant(TcpProbeGrant{Scope: scope, TargetHost: "127.0.0.1", TargetPort: 39080})
	must(err)
	lat, phase, err := localProbeA.ProbeChainWithTickets(
		context.Background(),
		"127.0.0.1:31101",
		[]EndpointAddr{{IP: "127.0.0.1", Port: 32101}, {IP: "127.0.0.1", Port: 33101}},
		scope, ticketA, []string{ticketB, ticketC}, 3000,
	)
	if err != nil || phase != "TARGET" || lat <= 0 {
		t.Fatalf("E2E-07 scoped TCP chain probe failed: lat=%d phase=%s err=%v", lat, phase, err)
	}
	// Replay of the same one-time ticket must be rejected
	if _, _, rErr := localProbeA.ProbeChainWithTickets(context.Background(), "127.0.0.1:31101", []EndpointAddr{{IP: "127.0.0.1", Port: 32101}}, scope, ticketA, []string{ticketB}, 1000); rErr == nil {
		t.Fatalf("E2E-07 replay of single-use probe ticket must be rejected")
	}
}

func TestLinuxKernelRoundRobinRandomAndLeaseExpiry(t *testing.T) {
	requireRootNetnsTest(t)

	nsC, nsF, nsT, _ := newForwardNetns(t)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	stopCh := make(chan struct{})
	defer close(stopCh)
	var hits [4]atomic.Int64
	must(runInNS(nsT, func() error {
		for idx := 0; idx < 4; idx++ {
			idx := idx
			ln, err := net.ListenPacket("udp4", fmt.Sprintf("10.202.2.2:%d", 19101+idx))
			if err != nil {
				return err
			}
			go func() { <-stopCh; _ = ln.Close() }()
			go func() {
				buf := make([]byte, 256)
				for {
					n, addr, err := ln.ReadFrom(buf)
					if err != nil {
						return
					}
					hits[idx].Add(1)
					_, _ = ln.WriteTo(buf[:n], addr)
				}
			}()
		}
		return nil
	}))

	tmpDir := t.TempDir()
	var coord *Coordinator
	must(runInNS(nsF, func() error {
		b, err := NewLinuxNetlinkBackend()
		if err != nil {
			return err
		}
		coord = NewCoordinator(b, NewJournalStore(filepath.Join(tmpDir, "lb.json")), []byte("k2"))
		plan := PlanRequest{
			Schema: 1, OperationID: "op-lb", NodeID: 1, Owner: OwnerRef{Kind: "forward", ID: 2}, Revision: 1,
			Items: []PlanItem{
				{
					ResourceID: "lb-round", OwnerKind: "forward", OwnerID: 2, Role: "forward",
					Engine: EngineNftables, Family: 4, Transport: "udp",
					Listen:   EndpointAddr{IP: "10.202.1.1", Port: 20100},
					Strategy: "round",
					Targets: []TargetSpec{
						{TargetID: "T1", IP: "10.202.2.2", Port: 19101},
						{TargetID: "T2", IP: "10.202.2.2", Port: 19102},
						{TargetID: "T3", IP: "10.202.2.2", Port: 19103},
						{TargetID: "T4", IP: "10.202.2.2", Port: 19104},
					},
					SNAT: "10.202.2.1", LeaseSeconds: 2,
				},
			},
		}
		random := plan.Items[0]
		random.ResourceID = "lb-random"
		random.Strategy = "rand"
		random.Listen.Port = 20101
		plan.Items = append(plan.Items, random)
		rec := coord.ActivatePlan(context.Background(), plan)
		if !rec.Success {
			return fmt.Errorf("activate round-robin failed: %s", rec.Message)
		}
		return nil
	}))
	defer coord.Stop()

	// CH-06: 40 distinct new UDP flows under round-robin -> 10 hits per target
	must(runInNS(nsC, func() error {
		rx := make([]byte, 64)
		for i := 0; i < 40; i++ {
			uc, err := net.DialUDP("udp4", &net.UDPAddr{IP: net.ParseIP("10.202.1.2"), Port: 31000 + i}, &net.UDPAddr{IP: net.ParseIP("10.202.1.1"), Port: 20100})
			if err != nil {
				return err
			}
			_ = uc.SetDeadline(time.Now().Add(time.Second))
			_, err = uc.Write([]byte("rr"))
			if err == nil {
				_, err = uc.Read(rx)
			}
			_ = uc.Close()
			if err != nil {
				return fmt.Errorf("flow %d failed: %w", i, err)
			}
		}
		return nil
	}))
	for i := 0; i < 4; i++ {
		if got := hits[i].Load(); got != 10 {
			t.Fatalf("CH-06 round-robin expected 10 hits on T%d, got %d", i+1, got)
		}
	}
	// Exercise the random pool using fresh conntrack tuples, without asserting an exact distribution.
	must(runInNS(nsC, func() error {
		rx := make([]byte, 64)
		for i := 0; i < 40; i++ {
			uc, err := net.DialUDP("udp4", &net.UDPAddr{IP: net.ParseIP("10.202.1.2"), Port: 32000 + i}, &net.UDPAddr{IP: net.ParseIP("10.202.1.1"), Port: 20101})
			if err != nil {
				return err
			}
			_ = uc.SetDeadline(time.Now().Add(time.Second))
			_, err = uc.Write([]byte("rr"))
			if err == nil {
				_, err = uc.Read(rx)
			}
			_ = uc.Close()
			if err != nil {
				return fmt.Errorf("flow %d failed: %w", i, err)
			}
		}
		return nil
	}))
	distinct, total := 0, int64(0)
	for i := range hits {
		n := hits[i].Load() - 10
		if n > 0 {
			distinct++
		}
		total += n
	}
	if total != 40 || distinct < 2 {
		t.Fatalf("random pool deliveries=%d destinations=%d", total, distinct)
	}

	// OP-01: Wait 2.3s without panel lease renewal -> kernel lease_set expires and drops traffic!
	time.Sleep(2300 * time.Millisecond)
	must(runInNS(nsC, func() error {
		uc, err := net.DialUDP("udp4", nil, &net.UDPAddr{IP: net.ParseIP("10.202.1.1"), Port: 20100})
		if err != nil {
			return err
		}
		defer uc.Close()
		_ = uc.SetDeadline(time.Now().Add(300 * time.Millisecond))
		_, _ = uc.Write([]byte("after-lease"))
		rx := make([]byte, 32)
		if n, err := uc.Read(rx); err == nil && n > 0 {
			return fmt.Errorf("OP-01 failed: packet passed after 2s kernel lease expiry")
		}
		return nil
	}))
}

func TestLinuxKernelOrdinaryForwardMasqueradeWithoutExplicitSNAT(t *testing.T) {
	requireRootNetnsTest(t)

	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}
	runNS := func(ns, bin string, args ...string) error {
		cmd := exec.Command("ip", append([]string{"netns", "exec", ns, bin}, args...)...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			return fmt.Errorf("%s %v: %w (%s)", bin, args, err, string(out))
		}
		return nil
	}
	addVeth := func(ns1, if1, cidr1, ns2, if2, cidr2 string) error {
		if err := exec.Command("ip", "link", "add", if1, "type", "veth", "peer", "name", if2).Run(); err != nil {
			return err
		}
		if err := exec.Command("ip", "link", "set", if1, "netns", ns1).Run(); err != nil {
			return err
		}
		if err := exec.Command("ip", "link", "set", if2, "netns", ns2).Run(); err != nil {
			return err
		}
		if err := runNS(ns1, "ip", "addr", "add", cidr1, "dev", if1); err != nil {
			return err
		}
		if err := runNS(ns1, "ip", "link", "set", if1, "up"); err != nil {
			return err
		}
		if err := runNS(ns2, "ip", "addr", "add", cidr2, "dev", if2); err != nil {
			return err
		}
		return runNS(ns2, "ip", "link", "set", if2, "up")
	}

	sfx := fmt.Sprintf("masq%d", time.Now().UnixNano()%10000)
	nsC := "fc-c-" + sfx
	nsR := "fc-r-" + sfx
	nsS := "fc-s-" + sfx
	for _, n := range []string{nsC, nsR, nsS} {
		_ = exec.Command("ip", "netns", "del", n).Run()
		must(exec.Command("ip", "netns", "add", n).Run())
		must(runNS(n, "ip", "link", "set", "lo", "up"))
	}
	defer func() {
		for _, n := range []string{nsC, nsR, nsS} {
			_ = exec.Command("ip", "netns", "del", n).Run()
		}
	}()
	must(addVeth(nsC, "vc0", "10.203.1.2/24", nsR, "vr0", "10.203.1.1/24"))
	must(addVeth(nsR, "vr1", "10.203.2.1/24", nsS, "vs0", "10.203.2.2/24"))
	must(runNS(nsR, "sysctl", "-w", "net.ipv4.ip_forward=1"))
	must(runNS(nsC, "ip", "route", "add", "default", "via", "10.203.1.1"))
	must(runNS(nsS, "ip", "route", "add", "default", "via", "10.203.2.1"))

	var coord *Coordinator
	must(runInNS(nsR, func() error {
		b, err := NewLinuxNetlinkBackend()
		if err != nil {
			return err
		}
		coord = NewCoordinator(b, NewJournalStore(t.TempDir()+"/masq.json"), nil)
		rec := coord.ActivatePlan(context.Background(), PlanRequest{
			Schema: 1, OperationID: "op-masq-1", Kind: "ActivatePlan", NodeID: 1, Revision: 1, LeaseSeconds: 60,
			Owner: OwnerRef{Kind: "forward", ID: 9},
			Items: []PlanItem{{
				ResourceID: "fwd-9-tcp-g1", OwnerKind: "forward", OwnerID: 9, Role: "forward",
				Engine: "nftables", Family: 4, Transport: "tcp",
				Listen:  EndpointAddr{IP: "0.0.0.0", Port: 22000},
				Targets: []TargetSpec{{TargetID: "T1", IP: "10.203.2.2", Port: 28080, Priority: 1}},
				Billing: "account", BindingID: "b9", MeterEpoch: 1, Generation: 1, LeaseSeconds: 60,
			}},
		})
		if !rec.Success {
			return fmt.Errorf("ordinary forward activate failed: %s (%s)", rec.Message, rec.FailureCode)
		}
		return nil
	}))
	defer coord.Stop()

	var observedPeer string
	var srvErr error
	ready := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		signaled := false
		signalReady := func() {
			if !signaled {
				signaled = true
				close(ready)
			}
		}
		defer signalReady()
		srvErr = runInNS(nsS, func() error {
			ln, err := net.Listen("tcp4", "10.203.2.2:28080")
			if err != nil {
				return err
			}
			defer ln.Close()
			if tl, ok := ln.(*net.TCPListener); ok {
				_ = tl.SetDeadline(time.Now().Add(5 * time.Second))
			}
			signalReady()
			c, err := ln.Accept()
			if err != nil {
				return err
			}
			defer c.Close()
			observedPeer = c.RemoteAddr().String()
			_, _ = c.Write([]byte("pong"))
			return nil
		})
	}()
	<-ready

	must(runInNS(nsC, func() error {
		c, err := net.DialTimeout("tcp4", "10.203.1.1:22000", 2*time.Second)
		if err != nil {
			return err
		}
		defer c.Close()
		buf := make([]byte, 8)
		n, err := c.Read(buf)
		if err != nil || string(buf[:n]) != "pong" {
			return fmt.Errorf("unexpected response: n=%d err=%v", n, err)
		}
		return nil
	}))
	<-done
	if srvErr != nil {
		t.Fatalf("server error: %v", srvErr)
	}
	if !strings.HasPrefix(observedPeer, "10.203.2.1:") {
		t.Fatalf("expected masqueraded peer 10.203.2.1:*, got %s", observedPeer)
	}
}

func newForwardNetns(t *testing.T) (string, string, string, string) {
	t.Helper()
	sfx := fmt.Sprintf("lb%d", time.Now().UnixNano()%10000)
	nsC, nsF, nsT := "fc_c_"+sfx, "fc_f_"+sfx, "fc_t_"+sfx
	for _, ns := range []string{nsC, nsF, nsT} {
		if err := runIP("netns", "add", ns); err != nil {
			t.Fatalf("add netns %s: %v", ns, err)
		}
		t.Cleanup(func() { _ = runIP("netns", "del", ns) })
		_ = runIP("netns", "exec", ns, "ip", "link", "set", "lo", "up")
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(runIP("link", "add", "vl0_"+sfx, "type", "veth", "peer", "name", "vr0_"+sfx))
	must(runIP("link", "set", "vl0_"+sfx, "netns", nsC))
	must(runIP("link", "set", "vr0_"+sfx, "netns", nsF))
	must(runIP("netns", "exec", nsC, "ip", "addr", "add", "10.202.1.2/24", "dev", "vl0_"+sfx))
	must(runIP("netns", "exec", nsC, "ip", "link", "set", "vl0_"+sfx, "up"))
	must(runIP("netns", "exec", nsC, "ip", "route", "add", "default", "via", "10.202.1.1"))
	must(runIP("netns", "exec", nsF, "ip", "addr", "add", "10.202.1.1/24", "dev", "vr0_"+sfx))
	must(runIP("netns", "exec", nsF, "ip", "link", "set", "vr0_"+sfx, "up"))

	must(runIP("link", "add", "vl1_"+sfx, "type", "veth", "peer", "name", "vr1_"+sfx))
	must(runIP("link", "set", "vl1_"+sfx, "netns", nsF))
	must(runIP("link", "set", "vr1_"+sfx, "netns", nsT))
	must(runIP("netns", "exec", nsF, "ip", "addr", "add", "10.202.2.1/24", "dev", "vl1_"+sfx))
	must(runIP("netns", "exec", nsF, "ip", "link", "set", "vl1_"+sfx, "up"))
	must(runIP("netns", "exec", nsT, "ip", "addr", "add", "10.202.2.2/24", "dev", "vr1_"+sfx))
	must(runIP("netns", "exec", nsT, "ip", "link", "set", "vr1_"+sfx, "up"))
	must(runIP("netns", "exec", nsT, "ip", "route", "add", "default", "via", "10.202.2.1"))
	must(runIP("netns", "exec", nsF, "sysctl", "-w", "net.ipv4.ip_forward=1"))

	return nsC, nsF, nsT, sfx
}
