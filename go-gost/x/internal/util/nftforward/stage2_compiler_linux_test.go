//go:build linux

package nftforward

import (
	"context"
	"fmt"
	"net"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/nftables"
	"github.com/google/nftables/binaryutil"
	"github.com/google/nftables/expr"
)

func TestStage2WildcardAndTransitIsolation(t *testing.T) {
	requireRootNetnsTest(t)

	nsF, nsC, nsT := "s2w_f", "s2w_c", "s2w_t"
	for _, ns := range []string{nsF, nsC, nsT} {
		_ = runIP("netns", "del", ns)
		if err := runIP("netns", "add", ns); err != nil {
			t.Fatalf("create %s: %v", ns, err)
		}
		nsCopy := ns
		defer func() { _ = runIP("netns", "del", nsCopy) }()
		_ = runIP("-n", ns, "link", "set", "lo", "up")
	}

	if err := protoSetupVeth(nsC, "vc", "10.220.1.2/24", nsF, "vf_c", "10.220.1.1/24"); err != nil {
		t.Fatal(err)
	}
	if err := protoSetupVeth(nsF, "vf_t", "10.220.2.1/24", nsT, "vt", "10.220.2.2/24"); err != nil {
		t.Fatal(err)
	}
	_ = runIP("-n", nsC, "addr", "add", "fd00:220:1::2/64", "dev", "vc", "nodad")
	_ = runIP("-n", nsF, "addr", "add", "fd00:220:1::1/64", "dev", "vf_c", "nodad")
	_ = runIP("-n", nsF, "addr", "add", "fd00:220:2::1/64", "dev", "vf_t", "nodad")
	_ = runIP("-n", nsT, "addr", "add", "fd00:220:2::2/64", "dev", "vt", "nodad")

	_ = runIP("-n", nsC, "route", "replace", "10.220.2.0/24", "via", "10.220.1.1")
	_ = runIP("-n", nsT, "route", "replace", "10.220.1.0/24", "via", "10.220.2.1")
	_ = runIP("-n", nsC, "-6", "route", "replace", "fd00:220:2::/64", "via", "fd00:220:1::1")
	_ = runIP("-n", nsT, "-6", "route", "replace", "fd00:220:1::/64", "via", "fd00:220:2::1")
	_ = runInNS(nsF, func() error {
		_ = exec.Command("sysctl", "-w", "net.ipv4.ip_forward=1").Run()
		_ = exec.Command("sysctl", "-w", "net.ipv6.conf.all.forwarding=1").Run()
		return nil
	})

	stopT4 := startProtoUDPEcho(t, nsT, "10.220.2.2:31000", "T4")
	defer stopT4()
	stopTr4 := startProtoUDPEcho(t, nsT, "10.220.2.2:32100", "TR4")
	defer stopTr4()
	stopT6 := startProtoUDPEchoFam(t, nsT, "udp6", "[fd00:220:2::2]:31000", "T6")
	defer stopT6()
	stopTr6 := startProtoUDPEchoFam(t, nsT, "udp6", "[fd00:220:2::2]:32100", "TR6")
	defer stopTr6()

	tmpDir := t.TempDir()
	var coord *Coordinator
	err := runInNS(nsF, func() error {
		// Create unrelated third-party table that must remain untouched
		conn, err := newConnWithBuf(0)
		if err != nil {
			return err
		}
		conn.AddTable(&nftables.Table{Family: nftables.TableFamilyIPv4, Name: "third_party_guard"})
		if err := conn.Flush(); err != nil {
			conn.CloseLasting()
			return err
		}
		conn.CloseLasting()

		b, err := NewLinuxNetlinkBackend()
		if err != nil {
			return err
		}
		coord = NewCoordinator(b, NewJournalStore(filepath.Join(tmpDir, "s2w.json")), []byte("k1"))
		req := PlanRequest{
			Schema: 2, OperationID: "op-w-1", NodeID: 1, Owner: OwnerRef{Kind: "forward", ID: 1}, Revision: 1, PolicyEpoch: 1,
			Items: []PlanItem{
				{
					ResourceID: "fwd-w4-udp", OwnerKind: "forward", OwnerID: 1, Role: "forward",
					Engine: EngineNftables, Family: 4, Transport: "udp",
					Listen:  EndpointAddr{IP: "0.0.0.0", Port: 32100},
					Targets: []TargetSpec{{TargetID: "T1", IP: "10.220.2.2", Port: 31000}},
					Billing: "account", LeaseSeconds: 30,
				},
				{
					ResourceID: "fwd-w6-udp", OwnerKind: "forward", OwnerID: 1, Role: "forward",
					Engine: EngineNftables, Family: 6, Transport: "udp",
					Listen:  EndpointAddr{IP: "::", Port: 32100},
					Targets: []TargetSpec{{TargetID: "T1", IP: "fd00:220:2::2", Port: 31000}},
					Billing: "account", LeaseSeconds: 30,
				},
			},
		}
		rec := coord.ActivatePlan(context.Background(), req)
		if !rec.Success {
			return fmt.Errorf("ActivatePlan failed: %s (%s)", rec.Message, rec.FailureCode)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer coord.Stop()

	checkUDP := func(network, addr, msg, wantPrefix string) error {
		return runInNS(nsC, func() error {
			c, err := net.DialTimeout(network, addr, 2*time.Second)
			if err != nil {
				return err
			}
			defer c.Close()
			_ = c.SetDeadline(time.Now().Add(2 * time.Second))
			if _, err := c.Write([]byte(msg)); err != nil {
				return err
			}
			buf := make([]byte, 128)
			n, err := c.Read(buf)
			if err != nil || string(buf[:n]) != wantPrefix+":"+msg {
				return fmt.Errorf("%s %s: expected %s:%s got %q err=%v", network, addr, wantPrefix, msg, string(buf[:n]), err)
			}
			return nil
		})
	}

	if err := checkUDP("udp4", "10.220.1.1:32100", "v4loc", "T4"); err != nil {
		t.Fatal(err)
	}
	if err := checkUDP("udp4", "10.220.2.2:32100", "v4trn", "TR4"); err != nil {
		t.Fatal(err)
	}
	if err := checkUDP("udp6", "[fd00:220:1::1]:32100", "v6loc", "T6"); err != nil {
		t.Fatal(err)
	}
	if err := checkUDP("udp6", "[fd00:220:2::2]:32100", "v6trn", "TR6"); err != nil {
		t.Fatal(err)
	}

	// Dynamic secondary IP add + remove on nsF
	if err := runIP("-n", nsF, "addr", "add", "10.220.9.9/24", "dev", "vf_c"); err != nil {
		t.Fatal(err)
	}
	_ = runIP("-n", nsC, "route", "replace", "10.220.9.0/24", "via", "10.220.1.1")
	if err := checkUDP("udp4", "10.220.9.9:32100", "secip", "T4"); err != nil {
		t.Fatal(err)
	}
	_ = runIP("-n", nsF, "addr", "del", "10.220.9.9/24", "dev", "vf_c")

	// Loopback non-hijack and third_party_guard still intact
	err = runInNS(nsF, func() error {
		conn, err := newConnWithBuf(0)
		if err != nil {
			return err
		}
		defer conn.CloseLasting()
		tabs, err := conn.ListTablesOfFamily(nftables.TableFamilyIPv4)
		if err != nil {
			return err
		}
		found := false
		for _, tb := range tabs {
			if tb.Name == "third_party_guard" {
				found = true
			}
		}
		if !found {
			return fmt.Errorf("third_party_guard table missing")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestStage2HostCtMarkPreservation(t *testing.T) {
	requireRootNetnsTest(t)

	nsF, nsC, nsT := "s2m_f", "s2m_c", "s2m_t"
	for _, ns := range []string{nsF, nsC, nsT} {
		_ = runIP("netns", "del", ns)
		if err := runIP("netns", "add", ns); err != nil {
			t.Fatal(err)
		}
		nsCopy := ns
		defer func() { _ = runIP("netns", "del", nsCopy) }()
		_ = runIP("-n", ns, "link", "set", "lo", "up")
	}
	if err := protoSetupVeth(nsC, "vc", "10.221.1.2/24", nsF, "vf_c", "10.221.1.1/24"); err != nil {
		t.Fatal(err)
	}
	if err := protoSetupVeth(nsF, "vf_t", "10.221.2.1/24", nsT, "vt", "10.221.2.2/24"); err != nil {
		t.Fatal(err)
	}
	_ = runIP("-n", nsC, "route", "replace", "10.221.2.0/24", "via", "10.221.1.1")
	_ = runIP("-n", nsT, "route", "replace", "10.221.1.0/24", "via", "10.221.2.1")
	_ = runInNS(nsF, func() error {
		_ = exec.Command("sysctl", "-w", "net.ipv4.ip_forward=1").Run()
		return nil
	})

	stopT := startProtoUDPEcho(t, nsT, "10.221.2.2:31000", "M")
	defer stopT()

	tmpDir := t.TempDir()
	var coord *Coordinator
	err := runInNS(nsF, func() error {
		conn, err := newConnWithBuf(0)
		if err != nil {
			return err
		}
		policyAccept := nftables.ChainPolicyAccept
		ht := conn.AddTable(&nftables.Table{Family: nftables.TableFamilyIPv4, Name: "host_mark_tbl"})
		hc := conn.AddChain(&nftables.Chain{
			Table: ht, Name: "pre", Hooknum: nftables.ChainHookPrerouting,
			Priority: nftables.ChainPriorityRef(-105), Type: nftables.ChainTypeFilter, Policy: &policyAccept,
		})
		hostRule := &nftables.Rule{
			Table: ht, Chain: hc,
			Exprs: []expr.Any{
				&expr.Meta{Key: expr.MetaKeyL4PROTO, Register: 1},
				&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: []byte{17}},
				&expr.Payload{DestRegister: 1, Base: expr.PayloadBaseTransportHeader, Offset: 2, Len: 2},
				&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: []byte{0x7d, 0x64}}, // 32100
				&expr.Immediate{Register: 1, Data: binaryutil.NativeEndian.PutUint32(0xa500005a)},
				&expr.Ct{Key: expr.CtKeyMARK, SourceRegister: true, Register: 1},
			},
		}
		conn.AddRule(hostRule)
		if err := conn.Flush(); err != nil {
			conn.CloseLasting()
			return err
		}
		// An absolute write clears our mark even when its own bits are disjoint.
		if err := checkReservedWrites(conn, "s2-mark", false); err == nil || !strings.Contains(err.Error(), "reservation conflict") {
			conn.CloseLasting()
			return fmt.Errorf("full mark overwrite not identified: %v", err)
		}
		conn.FlushChain(hc)
		hostRule.Exprs = append(hostRule.Exprs[:4],
			&expr.Ct{Key: expr.CtKeyMARK, Register: 1},
			&expr.Bitwise{SourceRegister: 1, DestRegister: 1, Len: 4,
				Mask: binaryutil.NativeEndian.PutUint32(DefaultMarkMask),
				Xor:  binaryutil.NativeEndian.PutUint32(0xa500005a)},
			&expr.Ct{Key: expr.CtKeyMARK, SourceRegister: true, Register: 1})
		conn.AddRule(hostRule)
		if err := conn.Flush(); err != nil {
			conn.CloseLasting()
			return err
		}
		conn.CloseLasting()

		b, _ := NewLinuxNetlinkBackend()
		coord = NewCoordinator(b, NewJournalStore(filepath.Join(tmpDir, "s2m.json")), []byte("k1"))
		rec := coord.ActivatePlan(context.Background(), PlanRequest{
			Schema: 2, OperationID: "op-m-1", NodeID: 1, Owner: OwnerRef{Kind: "forward", ID: 1}, Revision: 1, PolicyEpoch: 1,
			Items: []PlanItem{{
				ResourceID: "fwd-m-1", OwnerKind: "forward", OwnerID: 1, Role: "forward",
				Engine: EngineNftables, Family: 4, Transport: "udp",
				Listen:  EndpointAddr{IP: "10.221.1.1", Port: 32100},
				Targets: []TargetSpec{{TargetID: "T1", IP: "10.221.2.2", Port: 31000}},
				Billing: "account", LeaseSeconds: 30,
			}},
		})
		if !rec.Success {
			return fmt.Errorf("ActivatePlan failed: %s", rec.Message)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer coord.Stop()

	err = runInNS(nsC, func() error {
		c, err := net.DialTimeout("udp4", "10.221.1.1:32100", 2*time.Second)
		if err != nil {
			return err
		}
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(2 * time.Second))
		_, _ = c.Write([]byte("ping"))
		buf := make([]byte, 32)
		n, err := c.Read(buf)
		if err != nil || string(buf[:n]) != "M:ping" {
			return fmt.Errorf("unexpected %q err=%v", string(buf[:n]), err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	err = runInNS(nsF, func() error {
		ctOut, _ := exec.Command("conntrack", "-L").CombinedOutput()
		want := fmt.Sprintf("mark=%d", 0xa500005a|EncodeMarkValue(1))
		if !strings.Contains(string(ctOut), want) {
			return fmt.Errorf("expected preserved host ct mark %s in:\n%s", want, string(ctOut))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// Plans with a concrete listen address must pass the same live interface
// check as production. Keep both ends of the veth in this test's namespace.
func stage2Bindings(t *testing.T, ns string) {
	t.Helper()
	for _, args := range [][]string{
		{"link", "add", "local0", "type", "veth", "peer", "name", "peer0"},
		{"link", "set", "peer0", "up"},
		{"link", "set", "local0", "up"},
		{"addr", "add", "192.0.2.1/32", "dev", "local0"},
		{"addr", "add", "192.0.2.2/32", "dev", "local0"},
		{"addr", "add", "192.0.2.9/32", "dev", "local0"},
		{"-6", "addr", "add", "2001:db8::10/128", "dev", "local0", "nodad"},
	} {
		if err := runIP(append([]string{"-n", ns}, args...)...); err != nil {
			t.Fatalf("binding %s %v: %v", ns, args, err)
		}
	}
}

func TestLinuxFixedListenerRequiresInterface(t *testing.T) {
	requireRootNetnsTest(t)
	const ns = "s2_bound"
	if err := runIP("netns", "add", ns); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = runIP("netns", "del", ns) }()
	stage2Bindings(t, ns)
	tmp := t.TempDir()
	err := runInNS(ns, func() error {
		b, e := NewLinuxNetlinkBackend()
		if e != nil {
			return e
		}
		c := NewCoordinator(b, NewJournalStore(filepath.Join(tmp, "binding.json")), []byte("k1"))
		defer c.Stop()
		q := PlanRequest{Schema: 2, OperationID: "missing-listen", NodeID: 1, Owner: OwnerRef{Kind: "forward", ID: 1}, Revision: 1, PolicyEpoch: 1,
			Items: []PlanItem{{ResourceID: "binding-1", OwnerKind: "forward", OwnerID: 1, Role: "forward", Engine: EngineNftables, Family: 4, Transport: "udp",
				Listen: EndpointAddr{IP: "192.0.2.200", Port: 25000}, Targets: []TargetSpec{{TargetID: "T1", IP: "198.51.100.1", Port: 4001}}, Strategy: "fifo", Billing: "account", LeaseSeconds: 30}}}
		if r := c.ActivatePlan(context.Background(), q); r.Success || r.FailureCode != ErrCodePolicyConflict || r.ErrorCategory != ErrCatDefiniteNotApplied || len(c.state.Items) != 0 {
			return fmt.Errorf("absent NIC address was not rejected before apply: %+v", r)
		}
		q.OperationID = "assigned-listen"
		q.Items[0].Listen.IP = "192.0.2.1"
		if r := c.ActivatePlan(context.Background(), q); !r.Success {
			return fmt.Errorf("failed on live NIC: %s (%s)", r.Message, r.FailureCode)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestStage2TargetPoolLifecycleNoEBUSY(t *testing.T) {
	requireRootNetnsTest(t)

	nsName := "s2_pool_gc"
	_ = runIP("netns", "del", nsName)
	if err := runIP("netns", "add", nsName); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = runIP("netns", "del", nsName) }()
	stage2Bindings(t, nsName)

	tmpDir := t.TempDir()
	err := runInNS(nsName, func() error {
		b, _ := NewLinuxNetlinkBackend()
		coord := NewCoordinator(b, NewJournalStore(filepath.Join(tmpDir, "pool.json")), []byte("k1"))
		coord.SetNodeIdentity(1, "kernel-test")
		defer coord.Stop()

		makeTargets := func(n int) []TargetSpec {
			out := make([]TargetSpec, n)
			for i := 0; i < n; i++ {
				out[i] = TargetSpec{TargetID: fmt.Sprintf("T%d", i+1), IP: fmt.Sprintf("198.51.100.%d", i+1), Port: 4000 + i}
			}
			return out
		}

		var rev int64
		for _, strat := range []string{"round", "rand"} {
			for _, cnt := range []int{2, 4, 1, 2, 2} { // last 2 is repeated identical deploy
				rev++
				rec := coord.ActivatePlan(context.Background(), PlanRequest{
					Schema: 2, OperationID: fmt.Sprintf("op-%s-%d", strat, rev), NodeID: 1,
					Owner: OwnerRef{Kind: "forward", ID: 10}, Revision: rev, PolicyEpoch: 1,
					Items: []PlanItem{{
						ResourceID: "fwd-pool-1", OwnerKind: "forward", OwnerID: 10, Role: "forward",
						Engine: EngineNftables, Family: 4, Transport: "udp",
						Listen:  EndpointAddr{IP: "192.0.2.1", Port: 25000},
						Targets: makeTargets(cnt), Strategy: strat, Billing: "account", LeaseSeconds: 30,
					}},
				})
				if !rec.Success {
					return fmt.Errorf("strat=%s cnt=%d rev=%d failed: %s (%s)", strat, cnt, rev, rec.Message, rec.FailureCode)
				}
			}
		}

		// Retire resource and verify 0 leaked kernel objects
		ret := coord.RetirePlan(context.Background(), PlanRequest{
			Schema: 2, OperationID: "op-ret-pool", ResourceIDs: []string{"fwd-pool-1"},
		})
		if !ret.Success {
			return fmt.Errorf("retire failed: %s (%s)", ret.Message, ret.FailureCode)
		}

		conn, err := newConnWithBuf(0)
		if err != nil {
			return err
		}
		defer conn.CloseLasting()
		tbl := &nftables.Table{Family: nftables.TableFamilyIPv4, Name: tableNameForFamily(coord.state.InstanceID, 4)}
		objs, _ := conn.GetObjects(tbl)
		if len(objs) != 0 {
			return fmt.Errorf("leaked %d counter objects after retire", len(objs))
		}
		chains, _ := conn.ListChainsOfTableFamily(nftables.TableFamilyIPv4)
		for _, ch := range chains {
			if ch.Table != nil && ch.Table.Name == tbl.Name && !isBaseChainName(ch.Name) {
				return fmt.Errorf("leaked helper chain %s after retire", ch.Name)
			}
		}
		sets, _ := conn.GetSets(tbl)
		for _, s := range sets {
			if strings.HasPrefix(s.Name, "vm_") {
				return fmt.Errorf("leaked pool map %s after retire", s.Name)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestStage2LeaseExpiresDuringBatch(t *testing.T) {
	requireRootNetnsTest(t)
	ns := fmt.Sprintf("s2_lease_%d", time.Now().UnixNano())
	if err := runIP("netns", "add", ns); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = runIP("netns", "del", ns) }()
	err := runInNS(ns, func() error {
		conn, err := newConnWithBuf(0)
		if err != nil {
			return err
		}
		defer conn.CloseLasting()
		table := conn.AddTable(&nftables.Table{Family: nftables.TableFamilyIPv4, Name: "lease_test"})
		set := &nftables.Set{Table: table, Name: setLease, KeyType: nftables.TypeMark, HasTimeout: true}
		lease := func(tok uint16) nftables.SetElement {
			return nftables.SetElement{Key: encodeMarkBytes(tok), Timeout: 30 * time.Second}
		}
		// Token 1 expired after the dump. Remove 2, renew 3, leave 4 alone.
		if err := conn.AddSet(set, []nftables.SetElement{lease(2), lease(3), lease(4)}); err != nil {
			return err
		}
		if err := conn.Flush(); err != nil {
			return err
		}
		r := newBatchRunner(conn, nil, DefaultBatchBudget)
		del := keysToSetElems([][]byte{encodeMarkBytes(1), encodeMarkBytes(2), encodeMarkBytes(3)})
		renew := lease(3)
		renew.Timeout = time.Minute
		if err := r.updateLeases(set, del, []nftables.SetElement{renew}); err != nil {
			return err
		}
		got, err := conn.GetSetElements(set)
		if err != nil {
			return err
		}
		if len(got) != 2 {
			return fmt.Errorf("expected two leases, got %d", len(got))
		}
		for _, e := range got {
			token := DecodeMarkValue(binaryutil.NativeEndian.Uint32(e.Key))
			if (token != 3 && token != 4) || (token == 3) != (e.Expires > 30*time.Second) {
				return fmt.Errorf("unexpected lease %d expiry %v", token, e.Expires)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestStage2ReadbackMismatchDetection(t *testing.T) {
	requireRootNetnsTest(t)

	nsName := "s2_rb_mismatch"
	_ = runIP("netns", "del", nsName)
	if err := runIP("netns", "add", nsName); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = runIP("netns", "del", nsName) }()
	stage2Bindings(t, nsName)

	tmpDir := t.TempDir()
	err := runInNS(nsName, func() error {
		b, _ := NewLinuxNetlinkBackend()
		coord := NewCoordinator(b, NewJournalStore(filepath.Join(tmpDir, "rb.json")), []byte("k1"))
		defer coord.Stop()

		rec := coord.ActivatePlan(context.Background(), PlanRequest{
			Schema: 2, OperationID: "op-rb-1", NodeID: 1, Owner: OwnerRef{Kind: "forward", ID: 1}, Revision: 1, PolicyEpoch: 1,
			Items: []PlanItem{{
				ResourceID: "fwd-rb-1", OwnerKind: "forward", OwnerID: 1, Role: "forward",
				Engine: EngineNftables, Family: 4, Transport: "tcp",
				Listen:  EndpointAddr{IP: "192.0.2.1", Port: 26001},
				Targets: []TargetSpec{{TargetID: "T1", IP: "198.51.100.1", Port: 443}},
				Billing: "account", LeaseSeconds: 30,
			}},
		})
		if !rec.Success {
			return fmt.Errorf("initial activate failed: %s", rec.Message)
		}

		// Tamper dnat_ip_map directly in kernel while keeping counters intact
		conn, err := newConnWithBuf(0)
		if err != nil {
			return err
		}
		tbl := &nftables.Table{Family: nftables.TableFamilyIPv4, Name: tableNameForFamily(coord.state.InstanceID, 4)}
		dnatIP := &nftables.Set{Table: tbl, Name: mapDNATIP, IsMap: true, KeyType: nftables.TypeMark, DataType: nftables.TypeIPAddr}
		_ = conn.SetDeleteElements(dnatIP, []nftables.SetElement{{Key: encodeMarkBytes(1)}})
		_ = conn.SetAddElements(dnatIP, []nftables.SetElement{{Key: encodeMarkBytes(1), Val: net.ParseIP("198.51.100.99").To4()}})
		if err := conn.Flush(); err != nil {
			conn.CloseLasting()
			return err
		}
		conn.CloseLasting()

		snap, err := b.Inspect(context.Background(), coord.state.InstanceID)
		if err != nil {
			return err
		}
		if ep, ok := snap.DNATSingle[1]; !ok || ep.IP != "198.51.100.99" {
			return fmt.Errorf("expected tampered IP 198.51.100.99 in structured readback, got %+v", snap.DNATSingle[1])
		}

		// Recovery must not confirm a surviving lease and counters with the wrong destination.
		inspected := coord.InspectPlan(context.Background(), PlanRequest{ResourceIDs: []string{"fwd-rb-1"}})
		if inspected.Success || inspected.FailureCode != ErrCodeReadbackMismatch || len(inspected.ResourceResults) != 1 ||
			inspected.ResourceResults[0].Reason != "DNAT_TARGET_MISMATCH" {
			return fmt.Errorf("recovery accepted changed DNAT: success=%v code=%s rows=%+v", inspected.Success, inspected.FailureCode, inspected.ResourceResults)
		}

		// Tampered mock backend returns wrong DNAT IP on Inspect -> Coordinator must reject with READBACK_MISMATCH
		mb := newMockBackend()
		mb.applyCalls = 0
		coordMock := NewCoordinator(&tamperedInspectBackend{mockBackend: mb}, NewJournalStore(filepath.Join(tmpDir, "rbm.json")), []byte("k1"))
		defer coordMock.Stop()
		failRec := coordMock.ActivatePlan(context.Background(), PlanRequest{
			Schema: 2, OperationID: "op-rb-2", NodeID: 1, Owner: OwnerRef{Kind: "forward", ID: 2}, Revision: 1, PolicyEpoch: 1,
			Items: []PlanItem{{
				ResourceID: "fwd-rb-2", OwnerKind: "forward", OwnerID: 2, Role: "forward",
				Engine: EngineNftables, Family: 4, Transport: "tcp",
				Listen:  EndpointAddr{IP: "192.0.2.1", Port: 26002},
				Targets: []TargetSpec{{TargetID: "T1", IP: "198.51.100.1", Port: 443}},
				Billing: "account", LeaseSeconds: 30,
			}},
		})
		if failRec.Success || failRec.FailureCode != ErrCodeReadbackMismatch {
			return fmt.Errorf("expected READBACK_MISMATCH, got success=%v code=%s msg=%s", failRec.Success, failRec.FailureCode, failRec.Message)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

type tamperedInspectBackend struct {
	*mockBackend
}

func (m *tamperedInspectBackend) Inspect(ctx context.Context, instanceID string) (InspectSnapshot, error) {
	snap, err := m.mockBackend.Inspect(ctx, instanceID)
	snap.StructuredReadback = true
	snap.BaseChainsOK = true
	snap.ManagedIP = map[IngressKey]bool{{Family: 4, IP: "192.0.2.1", Proto: 6, Port: 26002}: true}
	snap.IngressIP = map[IngressKey]uint16{{Family: 4, IP: "192.0.2.1", Proto: 6, Port: 26002}: 1}
	snap.MarkIP = map[IngressKey]string{{Family: 4, IP: "192.0.2.1", Proto: 6, Port: 26002}: "m_1"}
	snap.AcctMapped = map[uint16]uint8{1: 3}
	snap.DNATSingle = map[uint16]EndpointAddr{1: {IP: "198.51.100.99", Port: 443}}
	snap.Masq = map[uint16]bool{1: true}
	return snap, err
}

func TestStage2CapabilityReadOnlyVsActive(t *testing.T) {
	requireRootNetnsTest(t)

	nsName := "s2_cap"
	_ = runIP("netns", "del", nsName)
	if err := runIP("netns", "add", nsName); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = runIP("netns", "del", nsName) }()

	err := runInNS(nsName, func() error {
		_ = exec.Command("sysctl", "-w", "net.ipv4.ip_forward=1").Run()
		_ = exec.Command("sysctl", "-w", "net.ipv6.conf.all.forwarding=1").Run()
		b, _ := NewLinuxNetlinkBackend()

		ro, err := b.ProbeCapabilities(context.Background(), "s2cap", false)
		if err != nil {
			return err
		}
		if ro.State != CapUnverified || ro.ActiveVerified {
			return fmt.Errorf("read-only must be UNVERIFIED/false, got state=%s active=%v", ro.State, ro.ActiveVerified)
		}
		if ro.Features.NAT || ro.Features.FibLocal || ro.Features.ConcatMap || ro.Features.ObjRefMap || ro.Features.VMap || ro.Features.IPv4 || ro.Features.IPv6 {
			return fmt.Errorf("read-only must not claim verified features: %+v", ro.Features)
		}

		act, err := b.ProbeCapabilities(context.Background(), "s2cap", true)
		if err != nil {
			return err
		}
		if !act.ActiveVerified || !act.Features.FibLocal || !act.Features.ConcatMap || !act.Features.ObjRefMap || !act.Features.VMap || !act.Features.NAT || !act.Features.IPv4 {
			return fmt.Errorf("active verify incomplete: state=%s features=%+v reasons=%v", act.State, act.Features, act.Reasons)
		}

		conn, _ := newConnWithBuf(0)
		defer conn.CloseLasting()
		tabs, _ := conn.ListTables()
		for _, tb := range tabs {
			if strings.HasPrefix(tb.Name, "fc_vfy") {
				return fmt.Errorf("leftover verify table %s", tb.Name)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestStage2IncrementalAddAndEditNoop(t *testing.T) {
	requireRootNetnsTest(t)

	for runIdx, ip := range []string{"192.0.2.1", "192.0.2.2", "0.0.0.0", "0.0.0.0"} {
		nsName := fmt.Sprintf("s2_inc_%d", runIdx)
		_ = runIP("netns", "del", nsName)
		if err := runIP("netns", "add", nsName); err != nil {
			t.Fatal(err)
		}
		defer func(n string) { _ = runIP("netns", "del", n) }(nsName)
		stage2Bindings(t, nsName)

		tmpDir := t.TempDir()
		err := runInNS(nsName, func() error {
			b, _ := NewLinuxNetlinkBackend()
			coord := NewCoordinator(b, NewJournalStore(filepath.Join(tmpDir, "inc.json")), []byte("k1"))
			defer coord.Stop()

			conn, err := newConnWithBuf(0)
			if err != nil {
				return err
			}
			defer conn.CloseLasting()
			tbl := &nftables.Table{Family: nftables.TableFamilyIPv4, Name: tableNameForFamily(coord.state.InstanceID, 4)}

			readBaseHandles := func() (map[uint64]bool, int) {
				handles := make(map[uint64]bool)
				for _, chName := range v2BaseChainNames {
					rules, rErr := conn.GetRules(tbl, &nftables.Chain{Table: tbl, Name: chName})
					if rErr == nil {
						for _, rl := range rules {
							handles[rl.Handle] = true
						}
					}
				}
				return handles, len(handles)
			}

			var hAt10 map[uint64]bool
			var baseCountAt1 int
			for i := 1; i <= 15; i++ {
				items := []PlanItem{
					{
						ResourceID: fmt.Sprintf("fwd-%d-tcp-g1", i), OwnerKind: "forward", OwnerID: int64(i), Role: "forward",
						Engine: EngineNftables, Family: 4, Transport: "tcp",
						Listen:  EndpointAddr{IP: ip, Port: 20000 + i},
						Targets: []TargetSpec{{TargetID: "T1", IP: "198.51.100.1", Port: 30000 + i}},
						Billing: "account", Generation: 1, MeterEpoch: 1, LeaseSeconds: 60,
					},
					{
						ResourceID: fmt.Sprintf("fwd-%d-udp-g1", i), OwnerKind: "forward", OwnerID: int64(i), Role: "forward",
						Engine: EngineNftables, Family: 4, Transport: "udp",
						Listen:  EndpointAddr{IP: ip, Port: 20000 + i},
						Targets: []TargetSpec{{TargetID: "T1", IP: "198.51.100.1", Port: 30000 + i}},
						Billing: "account", Generation: 1, MeterEpoch: 1, LeaseSeconds: 60,
					},
				}
				rec := coord.ActivatePlan(context.Background(), PlanRequest{
					Schema: 2, OperationID: fmt.Sprintf("op-add-%d", i), NodeID: 1,
					Owner: OwnerRef{Kind: "forward", ID: int64(i)}, Revision: 1, PolicyEpoch: 1, Items: items,
				})
				if !rec.Success {
					return fmt.Errorf("add port %d (ip=%s) failed: %s (%s)", i, ip, rec.Message, rec.FailureCode)
				}
				h, cnt := readBaseHandles()
				if i == 1 {
					baseCountAt1 = cnt
				} else if cnt != baseCountAt1 {
					return fmt.Errorf("base rule count grew from %d to %d at port %d", baseCountAt1, cnt, i)
				}
				if i == 10 {
					hAt10 = h
					snap, _ := b.Inspect(context.Background(), coord.state.InstanceID)
					if len(snap.TokensPresent) != 20 {
						return fmt.Errorf("at 10 ports expected 20 tokens, got %d", len(snap.TokensPresent))
					}
				}
			}

			// Edit port 10 target -> 100% base handles preserved
			editItems := []PlanItem{
				{
					ResourceID: "fwd-10-tcp-g1", OwnerKind: "forward", OwnerID: 10, Role: "forward",
					Engine: EngineNftables, Family: 4, Transport: "tcp",
					Listen:  EndpointAddr{IP: ip, Port: 20010},
					Targets: []TargetSpec{{TargetID: "T1", IP: "198.51.100.2", Port: 31010}},
					Billing: "account", Generation: 1, MeterEpoch: 1, LeaseSeconds: 60,
				},
				{
					ResourceID: "fwd-10-udp-g1", OwnerKind: "forward", OwnerID: 10, Role: "forward",
					Engine: EngineNftables, Family: 4, Transport: "udp",
					Listen:  EndpointAddr{IP: ip, Port: 20010},
					Targets: []TargetSpec{{TargetID: "T1", IP: "198.51.100.2", Port: 31010}},
					Billing: "account", Generation: 1, MeterEpoch: 1, LeaseSeconds: 60,
				},
			}
			editRec := coord.ActivatePlan(context.Background(), PlanRequest{
				Schema: 2, OperationID: "op-edit-10", NodeID: 1,
				Owner: OwnerRef{Kind: "forward", ID: 10}, Revision: 2, ExpectedRevision: 1, PolicyEpoch: 1, Items: editItems,
			})
			if !editRec.Success {
				return fmt.Errorf("edit port 10 failed: %s", editRec.Message)
			}
			hAfter, _ := readBaseHandles()
			for h := range hAt10 {
				if !hAfter[h] {
					return fmt.Errorf("base handle %d was NOT preserved across incremental add/edit", h)
				}
			}

			// No-op Apply must send 0 batches
			appliedList, leaseMap := buildAppliedList(coord.state.Items, time.Now().UnixMilli())
			if err := b.Apply(context.Background(), coord.state.InstanceID, appliedList, coord.state.FencedTokens, leaseMap); err != nil {
				return err
			}
			st := b.LastApplyStats()
			if !st.NoOp || st.Batches != 0 {
				return fmt.Errorf("expected no-op Apply (batches=0), got %+v", st)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("run %d (ip=%s): %v", runIdx, ip, err)
		}
	}
}

func TestStage2Scale1000AndEditLatency(t *testing.T) {
	requireRootNetnsTest(t)
	if testing.Short() {
		t.Skip("skipping 1000-port scale benchmark in -short mode")
	}

	buildItems := func(family int, listenIP string, ports int, basePort int) []PlanItem {
		out := make([]PlanItem, 0, ports*2)
		targetIP := "198.51.100.1"
		if family == 6 {
			targetIP = "2001:db8::1"
		}
		for i := 1; i <= ports; i++ {
			for _, proto := range []string{"tcp", "udp"} {
				out = append(out, PlanItem{
					ResourceID: fmt.Sprintf("fwd-%d-%d-%s-g1", family, i, proto),
					OwnerKind:  "forward", OwnerID: int64(i), Role: "forward",
					Engine: EngineNftables, Family: family, Transport: proto,
					Listen:  EndpointAddr{IP: listenIP, Port: basePort + i},
					Targets: []TargetSpec{{TargetID: "T1", IP: targetIP, Port: 30000 + i}},
					Billing: "account", Strategy: "fifo", Generation: 1, MeterEpoch: 1, LeaseSeconds: 120,
				})
			}
		}
		return out
	}

	// Matrix: IPv4 1, 9, 10, 11, 100, 250; wildcard 100; IPv6 1, 10, 100; dual-stack 50
	type matrixCase struct {
		name  string
		items []PlanItem
	}
	var matrix []matrixCase
	for _, n := range []int{1, 9, 10, 11, 100, 250} {
		matrix = append(matrix, matrixCase{fmt.Sprintf("v4_fixed_%d", n), buildItems(4, "192.0.2.1", n, 20000)})
	}
	matrix = append(matrix, matrixCase{"v4_wild_100", buildItems(4, "0.0.0.0", 100, 22000)})
	for _, n := range []int{1, 10, 100, 1000} {
		matrix = append(matrix, matrixCase{fmt.Sprintf("v6_fixed_%d", n), buildItems(6, "2001:db8::10", n, 24000)})
	}
	dual := append(buildItems(4, "192.0.2.1", 50, 26000), buildItems(6, "2001:db8::10", 50, 26000)...)
	matrix = append(matrix, matrixCase{"dual_50", dual})

	for idx, mc := range matrix {
		t.Run(mc.name, func(t *testing.T) {
			ns := fmt.Sprintf("s2_mx_%d", idx)
			_ = runIP("netns", "del", ns)
			if err := runIP("netns", "add", ns); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = runIP("netns", "del", ns) }()
			stage2Bindings(t, ns)
			tmp := t.TempDir()
			err := runInNS(ns, func() error {
				b, _ := NewLinuxNetlinkBackend()
				coord := NewCoordinator(b, NewJournalStore(filepath.Join(tmp, "mx.json")), []byte("k1"))
				defer coord.Stop()
				start := time.Now()
				rec := coord.ActivatePlan(context.Background(), PlanRequest{
					Schema: 2, OperationID: "op-mx", NodeID: 1, Revision: 1, PolicyEpoch: 1, Items: mc.items,
				})
				if !rec.Success {
					return fmt.Errorf("ActivatePlan failed: %s (%s)", rec.Message, rec.FailureCode)
				}
				t.Logf("%s: items=%d elapsed=%v", mc.name, len(mc.items), time.Since(start))
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		})
	}

	// 1,000-port IPv4 scale + 100 single-item edit latency SLA + 1,000 churn cycles
	t.Run("v4_1000_ports_sla_and_churn", func(t *testing.T) {
		ns := "s2_1000"
		_ = runIP("netns", "del", ns)
		if err := runIP("netns", "add", ns); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = runIP("netns", "del", ns) }()
		stage2Bindings(t, ns)

		tmp := t.TempDir()
		err := runInNS(ns, func() error {
			b, _ := NewLinuxNetlinkBackend()
			coord := NewCoordinator(b, NewJournalStore(filepath.Join(tmp, "scale1k.json")), []byte("k1"))
			coord.SetNodeIdentity(1, "kernel-test")
			defer coord.Stop()

			items := buildItems(4, "192.0.2.1", 1000, 20000)
			tInstall := time.Now()
			rec := coord.ActivatePlan(context.Background(), PlanRequest{
				Schema: 2, OperationID: "op-1k-init", NodeID: 1, Revision: 1, PolicyEpoch: 1, Items: items,
			})
			installDur := time.Since(tInstall)
			if !rec.Success {
				return fmt.Errorf("1000-port install failed: %s (%s)", rec.Message, rec.FailureCode)
			}

			conn, err := newConnWithBuf(0)
			if err != nil {
				return err
			}
			defer conn.CloseLasting()
			tbl := &nftables.Table{Family: nftables.TableFamilyIPv4, Name: tableNameForFamily(coord.state.InstanceID, 4)}
			hBefore := make(map[uint64]bool)
			for _, chName := range v2BaseChainNames {
				rules, _ := conn.GetRules(tbl, &nftables.Chain{Table: tbl, Name: chName})
				for _, rl := range rules {
					hBefore[rl.Handle] = true
				}
			}
			sets, _ := conn.GetSets(tbl)
			objs, _ := conn.GetObjects(tbl)
			t.Logf("1000-port install=%v baseRules=%d sets=%d counters=%d", installDur, len(hBefore), len(sets), len(objs))

			// 10 warmup + 100 single-item edits (head, mid, tail rotation)
			var latencies []time.Duration
			rotatePorts := []int{1, 500, 1000}
			revs := map[int]int64{1: 0, 500: 0, 1000: 0}
			for iter := 0; iter < 110; iter++ {
				pIdx := rotatePorts[iter%len(rotatePorts)]
				expectedRev := revs[pIdx]
				revs[pIdx] = expectedRev + 1
				newIP := fmt.Sprintf("198.51.100.%d", 10+(iter%200))
				edItems := []PlanItem{
					{
						ResourceID: fmt.Sprintf("fwd-4-%d-tcp-g1", pIdx), OwnerKind: "forward", OwnerID: int64(pIdx), Role: "forward",
						Engine: EngineNftables, Family: 4, Transport: "tcp",
						Listen:  EndpointAddr{IP: "192.0.2.1", Port: 20000 + pIdx},
						Targets: []TargetSpec{{TargetID: "T1", IP: newIP, Port: 30000 + pIdx}},
						Billing: "account", Strategy: "fifo", Generation: 1, MeterEpoch: 1, LeaseSeconds: 120,
					},
					{
						ResourceID: fmt.Sprintf("fwd-4-%d-udp-g1", pIdx), OwnerKind: "forward", OwnerID: int64(pIdx), Role: "forward",
						Engine: EngineNftables, Family: 4, Transport: "udp",
						Listen:  EndpointAddr{IP: "192.0.2.1", Port: 20000 + pIdx},
						Targets: []TargetSpec{{TargetID: "T1", IP: newIP, Port: 30000 + pIdx}},
						Billing: "account", Strategy: "fifo", Generation: 1, MeterEpoch: 1, LeaseSeconds: 120,
					},
				}
				t0 := time.Now()
				edRec := coord.ActivatePlan(context.Background(), PlanRequest{
					Schema: 2, OperationID: fmt.Sprintf("op-ed-%d", iter), NodeID: 1,
					Owner:    OwnerRef{Kind: "forward", ID: int64(pIdx)},
					Revision: revs[pIdx], ExpectedRevision: expectedRev, PolicyEpoch: 1, Items: edItems,
				})
				dt := time.Since(t0)
				if !edRec.Success {
					return fmt.Errorf("edit iter %d port %d failed: %s (%s)", iter, pIdx, edRec.Message, edRec.FailureCode)
				}
				if iter >= 10 {
					latencies = append(latencies, dt)
				}
			}

			sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
			p50 := latencies[len(latencies)*50/100]
			p95 := latencies[len(latencies)*95/100]
			p99 := latencies[len(latencies)*99/100]
			t.Logf("1000-port single-edit latency (n=100): P50=%v P95=%v P99=%v", p50, p95, p99)
			if p95 > 500*time.Millisecond {
				return fmt.Errorf("single-edit P95 %v exceeded 500ms SLA", p95)
			}

			// Verify 100% base-chain rule handles preserved
			hAfter := make(map[uint64]bool)
			for _, chName := range v2BaseChainNames {
				rules, _ := conn.GetRules(tbl, &nftables.Chain{Table: tbl, Name: chName})
				for _, rl := range rules {
					hAfter[rl.Handle] = true
				}
			}
			for h := range hBefore {
				if !hAfter[h] {
					return fmt.Errorf("base handle %d lost during 110 single edits", h)
				}
			}

			// 1,000 add+delete churn cycles (500 dual-protocol ports x 2 ops = 1,000 resource lifecycles)
			for cIdx := 1; cIdx <= 500; cIdx++ {
				ownerID := int64(2000 + cIdx)
				cItems := []PlanItem{
					{
						ResourceID: fmt.Sprintf("ch-%d-tcp", cIdx), OwnerKind: "forward", OwnerID: ownerID, Role: "forward",
						Engine: EngineNftables, Family: 4, Transport: "tcp",
						Listen:  EndpointAddr{IP: "192.0.2.9", Port: 40000 + cIdx},
						Targets: []TargetSpec{{TargetID: "T1", IP: "198.51.100.5", Port: 41000 + cIdx}},
						Billing: "account", LeaseSeconds: 60,
					},
					{
						ResourceID: fmt.Sprintf("ch-%d-udp", cIdx), OwnerKind: "forward", OwnerID: ownerID, Role: "forward",
						Engine: EngineNftables, Family: 4, Transport: "udp",
						Listen:  EndpointAddr{IP: "192.0.2.9", Port: 40000 + cIdx},
						Targets: []TargetSpec{{TargetID: "T1", IP: "198.51.100.5", Port: 41000 + cIdx}},
						Billing: "account", LeaseSeconds: 60,
					},
				}
				if r1 := coord.ActivatePlan(context.Background(), PlanRequest{
					Schema: 2, OperationID: fmt.Sprintf("ch-a-%d", cIdx), NodeID: 1,
					Owner: OwnerRef{Kind: "forward", ID: ownerID}, Revision: 1, PolicyEpoch: 1, Items: cItems,
				}); !r1.Success {
					return fmt.Errorf("churn add %d failed: %s", cIdx, r1.Message)
				}
				if r2 := coord.RetirePlan(context.Background(), PlanRequest{
					Schema: 2, OperationID: fmt.Sprintf("ch-r-%d", cIdx),
					ResourceIDs: []string{fmt.Sprintf("ch-%d-tcp", cIdx), fmt.Sprintf("ch-%d-udp", cIdx)},
				}); !r2.Success {
					return fmt.Errorf("churn retire %d failed: %s", cIdx, r2.Message)
				}
			}

			objsAfter, _ := conn.GetObjects(tbl)
			if len(objsAfter) != 4000 {
				return fmt.Errorf("expected exactly 4000 counters after 500x2 churn, got %d", len(objsAfter))
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	})
}

func startProtoUDPEchoFam(t *testing.T, ns, network, addr, prefix string) func() {
	t.Helper()
	var pc net.PacketConn
	err := runInNS(ns, func() error {
		var lErr error
		pc, lErr = net.ListenPacket(network, addr)
		return lErr
	})
	if err != nil {
		t.Fatalf("listen %s %s in %s: %v", network, addr, ns, err)
	}
	go func() {
		buf := make([]byte, 2048)
		for {
			n, raddr, err := pc.ReadFrom(buf)
			if err != nil {
				return
			}
			_, _ = pc.WriteTo([]byte(prefix+":"+string(buf[:n])), raddr)
		}
	}()
	return func() { _ = pc.Close() }
}

// Linux 6.1 requires a destination register for a map lookup and rejects
// NFT_LOOKUP_F_INV when it has one. Membership negation is safe only on sets.
func TestIngressMapLookupsArePortable(t *testing.T) {
	sets := map[string]*nftables.Set{}
	for _, name := range []string{setDrop, setLease, setPeerEnforced, setPeerAllow, setManagedIP, setManagedAny, setOwned, mapIngressIP, mapIngressAny} {
		sets[name] = &nftables.Set{Name: name, IsMap: name == mapIngressIP || name == mapIngressAny}
	}
	for _, family := range []int{4, 6} {
		var order []string
		for _, rule := range buildBaseChainRules(family, "pre_filter", sets) {
			for _, op := range rule {
				lookup, ok := op.(*expr.Lookup)
				if !ok {
					continue
				}
				if s := sets[lookup.SetName]; s != nil && s.IsMap {
					if lookup.Invert || !lookup.IsDestRegSet {
						t.Fatalf("IPv%d unsupported map lookup %v", family, lookup)
					}
					if verdict, ok := rule[len(rule)-1].(*expr.Verdict); ok && verdict.Kind == expr.VerdictReturn {
						order = append(order, s.Name)
					}
				}
			}
		}
		if strings.Join(order, ",") != mapIngressIP+","+mapIngressAny {
			t.Fatalf("unexpected IPv%d match order %v", family, order)
		}
	}
}
