//go:build linux

package nftforward

import (
	"encoding/binary"
	"fmt"
	"net"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/google/nftables"
	"github.com/google/nftables/binaryutil"
	"github.com/google/nftables/expr"
	"github.com/mdlayher/netlink"
	"golang.org/x/sys/unix"
)

func protoSetupVeth(ns1, if1, cidr1, ns2, if2, cidr2 string) error {
	if err := runIP("link", "add", if1, "type", "veth", "peer", "name", if2); err != nil {
		return err
	}
	if err := runIP("link", "set", if1, "netns", ns1); err != nil {
		return err
	}
	if err := runIP("link", "set", if2, "netns", ns2); err != nil {
		return err
	}
	if err := runIP("-n", ns1, "addr", "add", cidr1, "dev", if1); err != nil {
		return err
	}
	if err := runIP("-n", ns1, "link", "set", if1, "up"); err != nil {
		return err
	}
	if err := runIP("-n", ns2, "addr", "add", cidr2, "dev", if2); err != nil {
		return err
	}
	return runIP("-n", ns2, "link", "set", if2, "up")
}

func TestStage2ProtoDataPathAndReadback(t *testing.T) {
	requireRootNetnsTest(t)
	nsF := "s2p_f"
	nsC := "s2p_c"
	nsT := "s2p_t"
	for _, ns := range []string{nsF, nsC, nsT} {
		_ = runIP("netns", "del", ns)
		if err := runIP("netns", "add", ns); err != nil {
			t.Fatalf("create %s: %v", ns, err)
		}
		nsCopy := ns
		defer func() { _ = runIP("netns", "del", nsCopy) }()
		_ = runIP("-n", ns, "link", "set", "lo", "up")
	}

	if err := protoSetupVeth(nsC, "vc", "10.210.1.2/24", nsF, "vf_c", "10.210.1.1/24"); err != nil {
		t.Fatalf("veth c-f: %v", err)
	}
	if err := protoSetupVeth(nsF, "vf_t", "10.210.2.1/24", nsT, "vt", "10.210.2.2/24"); err != nil {
		t.Fatalf("veth f-t: %v", err)
	}
	_ = runInNS(nsC, func() error {
		return exec.Command("ip", "route", "replace", "10.210.2.0/24", "via", "10.210.1.1").Run()
	})
	_ = runInNS(nsT, func() error {
		return exec.Command("ip", "route", "replace", "10.210.1.0/24", "via", "10.210.2.1").Run()
	})
	_ = runInNS(nsF, func() error {
		_ = exec.Command("sysctl", "-w", "net.ipv4.ip_forward=1").Run()
		return nil
	})

	// Start UDP echo on nsT:31000 (target) and nsT:32100 (transit test)
	stopTgt := startProtoUDPEcho(t, nsT, "10.210.2.2:31000", "TGT")
	defer stopTgt()
	stopTrn := startProtoUDPEcho(t, nsT, "10.210.2.2:32100", "TRN")
	defer stopTrn()

	err := runInNS(nsF, func() error {
		conn, err := newConnWithBuf(0)
		if err != nil {
			return err
		}
		defer conn.CloseLasting()
		nl, err := rawNetlinkConn(0)
		if err != nil {
			return err
		}
		defer nl.Close()

		tbl := conn.AddTable(&nftables.Table{Family: nftables.TableFamilyIPv4, Name: "fc_proto2"})
		conn.AddObject(&nftables.CounterObj{Table: tbl, Name: "c_1_d"})
		conn.AddObject(&nftables.CounterObj{Table: tbl, Name: "c_1_u"})

		keyIPProtoPort, _ := nftables.ConcatSetType(nftables.TypeIPAddr, nftables.TypeInetProto, nftables.TypeInetService)
		keyProtoPort, _ := nftables.ConcatSetType(nftables.TypeInetProto, nftables.TypeInetService)
		keyMarkDir, _ := nftables.ConcatSetType(nftables.TypeMark, nftables.TypeCTDir)

		markAnyVmap := &nftables.Set{
			Table:         tbl,
			Name:          "mark_any_vmap",
			IsMap:         true,
			Concatenation: true,
			KeyType:       keyProtoPort,
			DataType:      nftables.TypeVerdict,
		}
		dnatIPMap := &nftables.Set{
			Table:    tbl,
			Name:     "dnat_ip_map",
			IsMap:    true,
			KeyType:  nftables.TypeMark,
			DataType: nftables.TypeIPAddr,
		}
		dnatPortMap := &nftables.Set{
			Table:    tbl,
			Name:     "dnat_port_map",
			IsMap:    true,
			KeyType:  nftables.TypeMark,
			DataType: nftables.TypeInetService,
		}
		_ = keyIPProtoPort
		if err := conn.AddSet(markAnyVmap, nil); err != nil {
			return err
		}
		if err := conn.AddSet(dnatIPMap, nil); err != nil {
			return err
		}
		if err := conn.AddSet(dnatPortMap, nil); err != nil {
			return err
		}

		policyAccept := nftables.ChainPolicyAccept
		// Temp pre_host rule at prio -105 to simulate host ct mark bits 0xa500005a
		preHost := conn.AddChain(&nftables.Chain{
			Table: tbl, Name: "pre_host",
			Hooknum: nftables.ChainHookPrerouting, Priority: nftables.ChainPriorityRef(-105),
			Type: nftables.ChainTypeFilter, Policy: &policyAccept,
		})
		preNat := conn.AddChain(&nftables.Chain{
			Table: tbl, Name: "pre_nat",
			Hooknum: nftables.ChainHookPrerouting, Priority: nftables.ChainPriorityNATDest,
			Type: nftables.ChainTypeNAT, Policy: &policyAccept,
		})
		postNat := conn.AddChain(&nftables.Chain{
			Table: tbl, Name: "post_nat",
			Hooknum: nftables.ChainHookPostrouting, Priority: nftables.ChainPriorityNATSource,
			Type: nftables.ChainTypeNAT, Policy: &policyAccept,
		})
		postAcct := conn.AddChain(&nftables.Chain{
			Table: tbl, Name: "post_acct",
			Hooknum: nftables.ChainHookPostrouting, Priority: nftables.ChainPriorityRef(110),
			Type: nftables.ChainTypeFilter, Policy: &policyAccept,
		})
		_ = postAcct
		m1 := conn.AddChain(&nftables.Chain{Table: tbl, Name: "m_1"})

		// Host sets outer bits 0xa500005a on UDP dst port 32100
		p32100 := make([]byte, 2)
		binary.BigEndian.PutUint16(p32100, 32100)
		conn.AddRule(&nftables.Rule{
			Table: tbl, Chain: preHost,
			Exprs: []expr.Any{
				&expr.Meta{Key: expr.MetaKeyL4PROTO, Register: 1},
				&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: []byte{byte(unix.IPPROTO_UDP)}},
				&expr.Payload{DestRegister: 1, Base: expr.PayloadBaseTransportHeader, Offset: 2, Len: 2},
				&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: p32100},
				&expr.Immediate{Register: 1, Data: binaryutil.NativeEndian.PutUint32(0xa500005a)},
				&expr.Ct{Key: expr.CtKeyMARK, SourceRegister: true, Register: 1},
			},
		})

		// m_1 preserves outer bits and sets token 1
		conn.AddRule(&nftables.Rule{
			Table: tbl, Chain: m1,
			Exprs: []expr.Any{
				&expr.Ct{Key: expr.CtKeyMARK, Register: 1},
				&expr.Bitwise{
					SourceRegister: 1, DestRegister: 1, Len: 4,
					Mask: binaryutil.NativeEndian.PutUint32(^DefaultMarkMask),
					Xor:  binaryutil.NativeEndian.PutUint32(EncodeMarkValue(1)),
				},
				&expr.Ct{Key: expr.CtKeyMARK, SourceRegister: true, Register: 1},
			},
		})

		// pre_nat: fib daddr type == RTN_LOCAL, ct mark & mask == 0, (l4proto, dport) vmap @mark_any_vmap
		conn.AddRule(&nftables.Rule{
			Table: tbl, Chain: preNat,
			Exprs: []expr.Any{
				&expr.Ct{Key: expr.CtKeyMARK, Register: 1},
				&expr.Bitwise{
					SourceRegister: 1, DestRegister: 1, Len: 4,
					Mask: binaryutil.NativeEndian.PutUint32(DefaultMarkMask),
					Xor:  binaryutil.NativeEndian.PutUint32(0),
				},
				&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: binaryutil.NativeEndian.PutUint32(0)},
				&expr.Fib{Register: 1, ResultADDRTYPE: true, FlagDADDR: true},
				&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: binaryutil.NativeEndian.PutUint32(unix.RTN_LOCAL)},
				&expr.Meta{Key: expr.MetaKeyL4PROTO, Register: 1},
				&expr.Payload{DestRegister: 9, Base: expr.PayloadBaseTransportHeader, Offset: 2, Len: 2},
				&expr.Lookup{SourceRegister: 1, DestRegister: 0, IsDestRegSet: true, SetName: markAnyVmap.Name, SetID: markAnyVmap.ID},
			},
		})
		// pre_nat: UDP dnat via dnat_ip_map + dnat_port_map
		conn.AddRule(&nftables.Rule{
			Table: tbl, Chain: preNat,
			Exprs: []expr.Any{
				&expr.Meta{Key: expr.MetaKeyL4PROTO, Register: 1},
				&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: []byte{byte(unix.IPPROTO_UDP)}},
				&expr.Ct{Key: expr.CtKeyMARK, Register: 1},
				&expr.Bitwise{
					SourceRegister: 1, DestRegister: 1, Len: 4,
					Mask: binaryutil.NativeEndian.PutUint32(DefaultMarkMask),
					Xor:  binaryutil.NativeEndian.PutUint32(0),
				},
				&expr.Cmp{Op: expr.CmpOpNeq, Register: 1, Data: binaryutil.NativeEndian.PutUint32(0)},
				&expr.Lookup{SourceRegister: 1, DestRegister: 2, IsDestRegSet: true, SetName: dnatPortMap.Name, SetID: dnatPortMap.ID},
				&expr.Lookup{SourceRegister: 1, DestRegister: 1, IsDestRegSet: true, SetName: dnatIPMap.Name, SetID: dnatIPMap.ID},
				&expr.NAT{Type: expr.NATTypeDestNAT, Family: unix.NFPROTO_IPV4, RegAddrMin: 1, RegProtoMin: 2},
			},
		})

		// post_nat: masq if mark & mask != 0
		conn.AddRule(&nftables.Rule{
			Table: tbl, Chain: postNat,
			Exprs: []expr.Any{
				&expr.Ct{Key: expr.CtKeyMARK, Register: 1},
				&expr.Bitwise{
					SourceRegister: 1, DestRegister: 1, Len: 4,
					Mask: binaryutil.NativeEndian.PutUint32(DefaultMarkMask),
					Xor:  binaryutil.NativeEndian.PutUint32(0),
				},
				&expr.Cmp{Op: expr.CmpOpNeq, Register: 1, Data: binaryutil.NativeEndian.PutUint32(0)},
				&expr.Masq{},
			},
		})

		// Populate map elements
		kProtoPort := make([]byte, 8)
		kProtoPort[0] = byte(unix.IPPROTO_UDP)
		binary.BigEndian.PutUint16(kProtoPort[4:6], 32100)
		if err := conn.SetAddElements(markAnyVmap, []nftables.SetElement{{
			Key:         kProtoPort,
			VerdictData: &expr.Verdict{Kind: expr.VerdictJump, Chain: "m_1"},
		}}); err != nil {
			return err
		}
		tokBytes := binaryutil.NativeEndian.PutUint32(EncodeMarkValue(1))
		if err := conn.SetAddElements(dnatIPMap, []nftables.SetElement{{
			Key: tokBytes,
			Val: net.ParseIP("10.210.2.2").To4(),
		}}); err != nil {
			return err
		}
		p31000 := make([]byte, 2)
		binary.BigEndian.PutUint16(p31000, 31000)
		if err := conn.SetAddElements(dnatPortMap, []nftables.SetElement{{
			Key: tokBytes,
			Val: p31000,
		}}); err != nil {
			return err
		}
		if err := conn.Flush(); err != nil {
			return fmt.Errorf("base flush: %w", err)
		}

		// Add acct_map + post_acct objref rule via raw netlink
		addAcctMsg, acctID, err := buildRawAddObjMapMsg(nftables.TableFamilyIPv4, "fc_proto2", "acct_map", keyMarkDir, true, unix.NFT_OBJECT_COUNTER, 0)
		if err != nil {
			return err
		}
		ruleMsg, err := buildRawObjRefMapRuleMsg(nftables.TableFamilyIPv4, "fc_proto2", "post_acct", DefaultMarkMask, "acct_map", acctID)
		if err != nil {
			return err
		}
		kOrig := make([]byte, 8)
		copy(kOrig[:4], tokBytes)
		kOrig[4] = 0
		kReply := make([]byte, 8)
		copy(kReply[:4], tokBytes)
		kReply[4] = 1
		elemMsgs, err := buildRawObjMapElemMsgs(nftables.TableFamilyIPv4, "fc_proto2", "acct_map", true, []ObjMapElem{
			{Key: kOrig, ObjName: "c_1_d"},
			{Key: kReply, ObjName: "c_1_u"},
		}, 32)
		if err != nil {
			return err
		}
		allRaw := append([]netlink.Message{addAcctMsg, ruleMsg}, elemMsgs...)
		if err := rawExecBatch(nl, allRaw); err != nil {
			return fmt.Errorf("rawExecBatch acct_map: %w", err)
		}

		// Verify nft list ruleset does not fail/segfault
		out, err := exec.Command("nft", "list", "table", "ip", "fc_proto2").CombinedOutput()
		if err != nil {
			return fmt.Errorf("nft list table failed: %v (%s)", err, string(out))
		}
		t.Logf("nft list table OK (len=%d)", len(out))

		// Verify verdict map readback
		vElems, err := conn.GetSetElements(&nftables.Set{Table: tbl, Name: "mark_any_vmap"})
		if err != nil || len(vElems) != 1 {
			return fmt.Errorf("GetSetElements mark_any_vmap: len=%d err=%v", len(vElems), err)
		}
		vCode, vChain, err := decodeVerdictData(vElems[0].Val)
		if err != nil || vCode != int32(expr.VerdictJump) || vChain != "m_1" {
			return fmt.Errorf("decodeVerdictData got code=%d chain=%q err=%v", vCode, vChain, err)
		}
		t.Logf("vmap readback OK: code=%d chain=%s", vCode, vChain)

		// Verify acct_map readback
		aElems, err := rawGetObjMapElems(nl, nftables.TableFamilyIPv4, "fc_proto2", "acct_map")
		if err != nil || len(aElems) != 2 {
			return fmt.Errorf("rawGetObjMapElems: len=%d err=%v", len(aElems), err)
		}
		t.Logf("acct_map readback OK: %s, %s", aElems[0].ObjName, aElems[1].ObjName)
		return nil
	})
	if err != nil {
		t.Fatalf("setup nsF: %v", err)
	}

	// Send packet to nsF:32100 -> must hit TGT (nsT:31000)
	err = runInNS(nsC, func() error {
		c1, err := net.DialTimeout("udp4", "10.210.1.1:32100", 2*time.Second)
		if err != nil {
			return err
		}
		defer c1.Close()
		_ = c1.SetDeadline(time.Now().Add(2 * time.Second))
		if _, err := c1.Write([]byte("hello")); err != nil {
			return err
		}
		buf := make([]byte, 64)
		n, err := c1.Read(buf)
		if err != nil || string(buf[:n]) != "TGT:hello" {
			return fmt.Errorf("expected TGT:hello, got %q err=%v", string(buf[:n]), err)
		}

		// Transit packet directly to nsT:32100 across nsF -> must hit TRN (NOT intercepted!)
		c2, err := net.DialTimeout("udp4", "10.210.2.2:32100", 2*time.Second)
		if err != nil {
			return err
		}
		defer c2.Close()
		_ = c2.SetDeadline(time.Now().Add(2 * time.Second))
		if _, err := c2.Write([]byte("transit")); err != nil {
			return err
		}
		n, err = c2.Read(buf)
		if err != nil || string(buf[:n]) != "TRN:transit" {
			return fmt.Errorf("expected TRN:transit, got %q err=%v", string(buf[:n]), err)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("traffic check: %v", err)
	}

	// Verify counters and preserved ct mark 0xa500005a | EncodeMarkValue(1) in nsF
	err = runInNS(nsF, func() error {
		conn, err := newConnWithBuf(0)
		if err != nil {
			return err
		}
		defer conn.CloseLasting()
		objs, err := conn.GetObjects(&nftables.Table{Family: nftables.TableFamilyIPv4, Name: "fc_proto2"})
		if err != nil {
			return err
		}
		var dBytes, uBytes uint64
		for _, o := range objs {
			if co, ok := o.(*nftables.CounterObj); ok {
				if co.Name == "c_1_d" {
					dBytes = co.Bytes
				} else if co.Name == "c_1_u" {
					uBytes = co.Bytes
				}
			}
		}
		if dBytes == 0 || uBytes == 0 {
			return fmt.Errorf("expected non-zero acct_map counters, got d=%d u=%d", dBytes, uBytes)
		}
		t.Logf("acct_map counters OK: d=%dB u=%dB", dBytes, uBytes)

		ctOut, _ := exec.Command("conntrack", "-L").CombinedOutput()
		expectedMarkHex := fmt.Sprintf("mark=%d", 0xa500005a|EncodeMarkValue(1))
		if !strings.Contains(string(ctOut), expectedMarkHex) {
			return fmt.Errorf("expected preserved host ct mark %s in conntrack:\n%s", expectedMarkHex, string(ctOut))
		}
		t.Logf("host ct mark preservation OK (%s)", expectedMarkHex)
		return nil
	})
	if err != nil {
		t.Fatalf("post-traffic verify: %v", err)
	}
}

func TestReviewNetlinkByteBudget(t *testing.T) {
	r := newBatchRunner(nil, nil, BatchBudget{MaxMsgs: 8, MaxBytes: 512, MaxElemsPerMsg: 32})
	var chunks []int
	err := r.writeChunks(nil, make([]nftables.SetElement, 9), 64, func(_ *nftables.Set, batch []nftables.SetElement) error {
		chunks = append(chunks, len(batch))
		return fmt.Errorf("stop before flush")
	})
	if err == nil || len(chunks) != 1 || chunks[0] != 6 {
		t.Fatal("element count did not respect byte budget", err, chunks)
	}
	err = r.execRawMsgs([]netlink.Message{{Data: make([]byte, 513)}})
	if err == nil || !strings.Contains(err.Error(), ErrCodeInvalidPlan) {
		t.Fatal("oversized raw message not rejected", err)
	}
}

func TestStage2ProtoBudgetSweep(t *testing.T) {
	requireRootNetnsTest(t)
	if testing.Short() {
		t.Skip("skipping budget sweep in -short mode")
	}
	nsName := "s2p_sweep"
	_ = runIP("netns", "del", nsName)
	if err := runIP("netns", "add", nsName); err != nil {
		t.Fatalf("create ns: %v", err)
	}
	defer func() { _ = runIP("netns", "del", nsName) }()

	err := runInNS(nsName, func() error {
		rmemDef, _ := exec.Command("cat", "/proc/sys/net/core/rmem_default").Output()
		rmemMax, _ := exec.Command("cat", "/proc/sys/net/core/rmem_max").Output()
		t.Logf("kernel rmem_default=%s rmem_max=%s", strings.TrimSpace(string(rmemDef)), strings.TrimSpace(string(rmemMax)))

		type cfg struct {
			maxMsgs  int
			maxBytes int
			maxElems int
			useBuf   bool
		}
		configs := []cfg{
			{8, 8192, 16, false},
			{16, 16384, 32, false},
			{16, 16384, 32, true},
			{32, 32768, 64, true},
			{64, 65536, 64, true},
		}

		keyMarkDir, _ := nftables.ConcatSetType(nftables.TypeMark, nftables.TypeCTDir)
		for _, c := range configs {
			tName := fmt.Sprintf("fc_sw_%d_%d_%v", c.maxMsgs, c.maxElems, c.useBuf)
			var nl *netlink.Conn
			var err error
			if c.useBuf {
				nl, err = rawNetlinkConn(0)
			} else {
				nl, err = netlink.Dial(unix.NETLINK_NETFILTER, nil)
			}
			if err != nil {
				return err
			}
			var conn *nftables.Conn
			if c.useBuf {
				conn, err = newConnWithBuf(0)
			} else {
				conn, err = nftables.New(nftables.AsLasting())
			}
			if err != nil {
				nl.Close()
				return err
			}

			tbl := conn.AddTable(&nftables.Table{Family: nftables.TableFamilyIPv4, Name: tName})
			dnatIP := &nftables.Set{Table: tbl, Name: "dnat_ip_map", IsMap: true, KeyType: nftables.TypeMark, DataType: nftables.TypeIPAddr}
			_ = conn.AddSet(dnatIP, nil)
			if err := conn.Flush(); err != nil {
				conn.CloseLasting()
				nl.Close()
				return err
			}

			addAcct, _, err := buildRawAddObjMapMsg(nftables.TableFamilyIPv4, tName, "acct_map", keyMarkDir, true, unix.NFT_OBJECT_COUNTER, 0)
			if err != nil {
				conn.CloseLasting()
				nl.Close()
				return err
			}
			if err := rawExecBatch(nl, []netlink.Message{addAcct}); err != nil {
				conn.CloseLasting()
				nl.Close()
				return err
			}

			start := time.Now()
			batches := 0
			var failErr error
			// 1,000 ports = 2,000 tokens -> 4,000 counters + 2,000 m_* chains + 2,000 dnat_ip + 4,000 acct_map
			for base := 0; base < 2000 && failErr == nil; base += c.maxMsgs {
				for tok := base + 1; tok <= base+c.maxMsgs && tok <= 2000; tok++ {
					conn.AddObject(&nftables.CounterObj{Table: tbl, Name: fmt.Sprintf("c_%d_d", tok)})
					conn.AddObject(&nftables.CounterObj{Table: tbl, Name: fmt.Sprintf("c_%d_u", tok)})
					conn.AddChain(&nftables.Chain{Table: tbl, Name: fmt.Sprintf("m_%d", tok)})
				}
				if err := conn.Flush(); err != nil {
					failErr = err
					break
				}
				batches++
			}
			if failErr == nil {
				var dnatElems []nftables.SetElement
				var acctElems []ObjMapElem
				ipBytes := net.ParseIP("198.51.100.1").To4()
				for tok := 1; tok <= 2000; tok++ {
					tb := binaryutil.NativeEndian.PutUint32(EncodeMarkValue(uint16(tok)))
					dnatElems = append(dnatElems, nftables.SetElement{Key: tb, Val: ipBytes})
					k0 := make([]byte, 8)
					copy(k0[:4], tb)
					k0[4] = 0
					k1 := make([]byte, 8)
					copy(k1[:4], tb)
					k1[4] = 1
					acctElems = append(acctElems,
						ObjMapElem{Key: k0, ObjName: fmt.Sprintf("c_%d_d", tok)},
						ObjMapElem{Key: k1, ObjName: fmt.Sprintf("c_%d_u", tok)},
					)
				}
				for i := 0; i < len(dnatElems) && failErr == nil; i += c.maxElems {
					end := i + c.maxElems
					if end > len(dnatElems) {
						end = len(dnatElems)
					}
					_ = conn.SetAddElements(dnatIP, dnatElems[i:end])
					if err := conn.Flush(); err != nil {
						failErr = err
						break
					}
					batches++
				}
				acctMsgs, _ := buildRawObjMapElemMsgs(nftables.TableFamilyIPv4, tName, "acct_map", true, acctElems, c.maxElems)
				for i := 0; i < len(acctMsgs) && failErr == nil; i += c.maxMsgs {
					end := i + c.maxMsgs
					if end > len(acctMsgs) {
						end = len(acctMsgs)
					}
					if err := rawExecBatch(nl, acctMsgs[i:end]); err != nil {
						failErr = err
						break
					}
					batches++
				}
			}
			elapsed := time.Since(start)
			t.Logf("sweep cfg={msgs:%d bytes:%d elems:%d buf:%v} elapsed=%v batches=%d err=%v",
				c.maxMsgs, c.maxBytes, c.maxElems, c.useBuf, elapsed, batches, failErr)
			conn.DelTable(tbl)
			_ = conn.Flush()
			conn.CloseLasting()
			nl.Close()
			if failErr != nil {
				return fmt.Errorf("kernel sweep failed at %+v: %w", c, failErr)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("sweep failed: %v", err)
	}
}

func startProtoUDPEcho(t *testing.T, ns string, addr string, prefix string) func() {
	t.Helper()
	var pc net.PacketConn
	err := runInNS(ns, func() error {
		var lErr error
		pc, lErr = net.ListenPacket("udp4", addr)
		return lErr
	})
	if err != nil {
		t.Fatalf("listen %s in %s: %v", addr, ns, err)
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
