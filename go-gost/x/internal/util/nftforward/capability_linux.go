//go:build linux

package nftforward

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/google/nftables"
	"github.com/google/nftables/binaryutil"
	"github.com/google/nftables/expr"
	"github.com/mdlayher/netlink"
	"golang.org/x/sys/unix"
)

func probeSystemCapabilities(ctx context.Context, instanceID string, activeVerify bool) (CapabilityReport, error) {
	rep := CapabilityReport{
		InstanceID: instanceID,
		BootID:     readBootID(),
		NetNS:      readNetNSInode(),
		CheckedAt:  time.Now().UnixMilli(),
		MarkMask:   fmt.Sprintf("0x%08x", DefaultMarkMask),
		State:      CapReady,
	}

	rep.Features.IPv4Forwarding = readProcBool("/proc/sys/net/ipv4/ip_forward")
	rep.Features.IPv6Forwarding = readProcBool("/proc/sys/net/ipv6/conf/all/forwarding")
	rep.ConntrackUsed = readProcInt64("/proc/sys/net/netfilter/nf_conntrack_count")
	rep.ConntrackMax = readProcInt64("/proc/sys/net/netfilter/nf_conntrack_max")
	rep.LocalAddresses = collectLocalUnicastAddrs()

	conn, err := nftables.New()
	if err != nil {
		rep.State = CapUnavailable
		rep.Reasons = append(rep.Reasons, "netlink nftables open failed: "+err.Error())
		return rep, err
	}

	tables, err := conn.ListTables()
	if err != nil {
		rep.State = CapUnavailable
		rep.Reasons = append(rep.Reasons, "nftables ListTables failed (CAP_NET_ADMIN required?): "+err.Error())
		return rep, err
	}

	ownV4 := "fc_" + instanceID
	ownV6 := "fc6_" + instanceID
	for _, t := range tables {
		if t.Name == ownV4 || t.Name == ownV6 {
			sets, sErr := conn.GetSets(t)
			hasMetaV2, hasLease, hasDrop := false, false, false
			if sErr == nil {
				for _, s := range sets {
					switch s.Name {
					case v2MetaSetName:
						hasMetaV2 = true
					case setLease:
						hasLease = true
					case setDrop:
						hasDrop = true
					}
				}
			}
			if !hasMetaV2 && (!hasLease || !hasDrop) {
				rep.State = CapUnavailable
				rep.Reasons = append(rep.Reasons, fmt.Sprintf("%s: foreign table %s already exists without FluxChain sets", ErrCodeTableNotOwned, t.Name))
				return rep, nil
			}
		}
		if fts, fErr := conn.ListFlowtables(t); fErr == nil && len(fts) > 0 {
			rep.Features.FlowtableRisk = true
			rep.Reasons = append(rep.Reasons, "detected active nftables flowtable offload in table "+t.Name+" which may bypass forwarding accounting/fencing")
		}
	}

	if activeVerify {
		if err := checkReservedWrites(conn, instanceID, false); err != nil {
			rep.Features.MarkConflict = true
			rep.State = CapUnavailable
			rep.Reasons = append(rep.Reasons, "cannot reserve conntrack mark: "+err.Error())
			return rep, nil
		}
		if err := runActiveNetlinkProbe(conn, &rep); err != nil {
			rep.State = CapUnavailable
			rep.Reasons = append(rep.Reasons, "controlled netlink verification failed: "+err.Error())
			return rep, err
		}
		rep.ActiveVerified = true
		rep.VerifiedAt = time.Now().UnixMilli()
	} else {
		// Read-only startup probe: never claim kernel nftables readiness or verified features without active netlink verification.
		rep.Features.Conntrack = rep.ConntrackMax > 0
		rep.State = CapUnverified
		if !rep.Features.IPv4Forwarding && !rep.Features.IPv6Forwarding {
			rep.Reasons = append(rep.Reasons, "both ipv4.ip_forward and ipv6.conf.all.forwarding are 0")
		}
		rep.Reasons = append(rep.Reasons, "read-only startup check passed; run controlled verification before production nftables deployment")
		return rep, nil
	}

	if _, ctErr := listConntrack(ctx); ctErr == nil {
		rep.Features.Conntrack = true
	} else {
		rep.Features.Conntrack = false
		rep.Reasons = append(rep.Reasons, "ctnetlink query failed: "+ctErr.Error())
	}

	if !rep.Features.IPv4Forwarding {
		rep.Reasons = append(rep.Reasons, "net.ipv4.ip_forward=0 (IPv4 forwarding disabled on host)")
	}
	if !rep.Features.IPv6Forwarding {
		rep.Reasons = append(rep.Reasons, "net.ipv6.conf.all.forwarding=0 (IPv6 forwarding disabled on host)")
	}

	coreReady := rep.Features.Conntrack && rep.Features.NAT &&
		rep.Features.CtMark &&
		rep.Features.TimedSet &&
		rep.Features.NamedCounter &&
		rep.Features.DirectionMatch &&
		rep.Features.FibLocal &&
		rep.Features.ConcatMap &&
		rep.Features.ObjRefMap &&
		rep.Features.VMap
	v4Usable := rep.Features.IPv4 && rep.Features.IPv4Forwarding
	v6Usable := rep.Features.IPv6 && rep.Features.IPv6Forwarding

	if !coreReady || (!v4Usable && !v6Usable) {
		rep.State = CapUnavailable
	} else if !v4Usable || !v6Usable || !rep.Features.NumgenInc || !rep.Features.NumgenRandom || rep.Features.FlowtableRisk {
		rep.State = CapLimited
	} else {
		rep.State = CapReady
	}
	if activeVerify && rep.State != CapUnavailable {
		probeProtocolFeatures(ctx, conn, &rep)
	}
	return rep, nil
}

func runActiveNetlinkProbe(conn *nftables.Conn, rep *CapabilityReport) error {
	var rnd [4]byte
	_, _ = rand.Read(rnd[:])
	suffix := hex.EncodeToString(rnd[:])

	type famProbeResult struct {
		ok        bool
		nat       bool
		counter   bool
		timedSet  bool
		ctMark    bool
		dirMatch  bool
		fibLocal  bool
		concatMap bool
		vmap      bool
		objRefMap bool
	}

	var cleanupErr error
	testFamily := func(fam nftables.TableFamily, name string) (res famProbeResult, resultErr error) {
		nl, nlErr := rawNetlinkConn(0)
		if nlErr != nil {
			return res, nlErr
		}
		defer nl.Close()
		created := false
		tbl := conn.AddTable(&nftables.Table{Family: fam, Name: name})
		defer func() {
			if !created {
				return
			}
			conn.DelTable(tbl)
			if err := conn.Flush(); err != nil {
				cleanupErr = fmt.Errorf("remove probe table %s: %w", name, err)
				resultErr = cleanupErr
				res.ok = false
			}
		}()

		counter := &nftables.CounterObj{Table: tbl, Name: "c_vfy"}
		conn.AddObject(counter)

		timedSet := &nftables.Set{
			Table: tbl, Name: "s_vfy", KeyType: nftables.TypeMark, HasTimeout: true,
		}
		if err := conn.AddSet(timedSet, []nftables.SetElement{{
			Key:     binaryutil.NativeEndian.PutUint32(EncodeMarkValue(1)),
			Timeout: 5 * time.Second,
		}}); err != nil {
			return res, err
		}

		keyPP, _ := nftables.ConcatSetType(nftables.TypeInetProto, nftables.TypeInetService)
		concatMap := &nftables.Set{
			Table: tbl, Name: "m_concat", IsMap: true, Concatenation: true,
			KeyType: keyPP, DataType: nftables.TypeMark,
		}
		if err := conn.AddSet(concatMap, []nftables.SetElement{{
			Key: encodeProtoPortKey(byte(unix.IPPROTO_UDP), 32100),
			Val: encodeMarkBytes(1),
		}}); err != nil {
			return res, err
		}

		vMap := &nftables.Set{
			Table: tbl, Name: "m_vmap", IsMap: true,
			KeyType: nftables.TypeMark, DataType: nftables.TypeVerdict,
		}
		if err := conn.AddSet(vMap, nil); err != nil {
			return res, err
		}

		policyAccept := nftables.ChainPolicyAccept
		helperCh := conn.AddChain(&nftables.Chain{Table: tbl, Name: "h_vfy"})
		fwdCh := conn.AddChain(&nftables.Chain{
			Table: tbl, Name: "c_vfy_fwd",
			Hooknum: nftables.ChainHookForward, Priority: nftables.ChainPriorityRef(200),
			Type: nftables.ChainTypeFilter, Policy: &policyAccept,
		})
		natCh := conn.AddChain(&nftables.Chain{
			Table: tbl, Name: "c_vfy_nat",
			Hooknum: nftables.ChainHookPrerouting, Priority: nftables.ChainPriorityRef(-95),
			Type: nftables.ChainTypeNAT, Policy: &policyAccept,
		})
		if err := conn.SetAddElements(vMap, []nftables.SetElement{{
			Key:         encodeMarkBytes(1),
			VerdictData: &expr.Verdict{Kind: expr.VerdictJump, Chain: helperCh.Name},
		}}); err != nil {
			return res, err
		}
		conn.AddRule(&nftables.Rule{
			Table: tbl, Chain: fwdCh,
			Exprs: []expr.Any{
				&expr.Ct{Key: expr.CtKeyMARK, Register: 1},
				&expr.Bitwise{
					SourceRegister: 1, DestRegister: 1, Len: 4,
					Mask: binaryutil.NativeEndian.PutUint32(DefaultMarkMask),
					Xor:  binaryutil.NativeEndian.PutUint32(0),
				},
				&expr.Lookup{SourceRegister: 1, SetName: timedSet.Name, SetID: timedSet.ID},
				&expr.Ct{Key: expr.CtKeyDIRECTION, Register: 1},
				&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: []byte{0}},
				&expr.Objref{Type: unix.NFT_OBJECT_COUNTER, Name: counter.Name},
			},
		})
		conn.AddRule(&nftables.Rule{
			Table: tbl, Chain: natCh,
			Exprs: []expr.Any{
				&expr.Fib{Register: 1, ResultADDRTYPE: true, FlagDADDR: true},
				&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: binaryutil.NativeEndian.PutUint32(unix.RTN_LOCAL)},
				&expr.Meta{Key: expr.MetaKeyL4PROTO, Register: 1},
				&expr.Payload{DestRegister: 9, Base: expr.PayloadBaseTransportHeader, Offset: 2, Len: 2},
				&expr.Lookup{SourceRegister: 1, DestRegister: 1, IsDestRegSet: true, SetName: concatMap.Name, SetID: concatMap.ID},
				&expr.Lookup{SourceRegister: 1, DestRegister: 0, IsDestRegSet: true, SetName: vMap.Name, SetID: vMap.ID},
			},
		})
		ipType, family, addr := nftables.TypeIPAddr, 4, []byte{192, 0, 2, 1}
		if fam == nftables.TableFamilyIPv6 {
			ipType, family, addr = nftables.TypeIP6Addr, 6, net.ParseIP("2001:db8::1").To16()
		}
		key, err := nftables.ConcatSetType(ipType, nftables.TypeInetProto, nftables.TypeInetService)
		if err != nil {
			return res, err
		}
		probeMap := &nftables.Set{Table: tbl, Name: "ip_port_vfy", IsMap: true, Concatenation: true, KeyType: key, DataType: nftables.TypeMark}
		if err := conn.AddSet(probeMap, nil); err != nil {
			return res, err
		}
		// An empty lookup is an unconditional guard. Probe NAT expressions without
		// making the test address reachable or changing traffic on this host.
		guard := func() []expr.Any {
			return append(loadIPProtoPortExprs(family), &expr.Lookup{SourceRegister: 1, DestRegister: 1, IsDestRegSet: true, SetName: probeMap.Name, SetID: probeMap.ID})
		}
		conn.AddRule(&nftables.Rule{Table: tbl, Chain: natCh, Exprs: append(guard(), buildSingleDNATExprs(family, poolTargetSpec{IP: addr, Port: []byte{0, 80}})...)})
		post := conn.AddChain(&nftables.Chain{Table: tbl, Name: "masq_vfy", Hooknum: nftables.ChainHookPostrouting, Priority: nftables.ChainPriorityRef(105), Type: nftables.ChainTypeNAT, Policy: &policyAccept})
		conn.AddRule(&nftables.Rule{Table: tbl, Chain: post, Exprs: append(guard(), &expr.Masq{})})
		if err := conn.Flush(); err != nil {
			return res, err
		}
		created = true

		// Probe ObjRefMap (acct_map) via raw netlink
		keyMarkDir, _ := nftables.ConcatSetType(nftables.TypeMark, nftables.TypeCTDir)
		addAcct, acctID, err := buildRawAddObjMapMsg(fam, name, "acct_vfy", keyMarkDir, true, unix.NFT_OBJECT_COUNTER, 0)
		if err != nil {
			return res, err
		}
		acctRule, err := buildRawObjRefMapRuleMsg(fam, name, fwdCh.Name, DefaultMarkMask, "acct_vfy", acctID)
		if err != nil {
			return res, err
		}
		acctElems, err := buildRawObjMapElemMsgs(fam, name, "acct_vfy", true, []ObjMapElem{
			{Key: encodeMarkDirKey(1, 0), ObjName: counter.Name},
		}, 16)
		if err != nil {
			return res, err
		}
		if err := rawExecBatch(nl, append([]netlink.Message{addAcct, acctRule}, acctElems...)); err != nil {
			return res, err
		}

		// Readback verification
		cElems, err := conn.GetSetElements(&nftables.Set{Table: tbl, Name: concatMap.Name})
		if err != nil || len(cElems) != 1 {
			return res, fmt.Errorf("concatMap readback failed: len=%d err=%v", len(cElems), err)
		}
		vElems, err := conn.GetSetElements(&nftables.Set{Table: tbl, Name: vMap.Name})
		if err != nil || len(vElems) != 1 {
			return res, fmt.Errorf("vMap readback failed: len=%d err=%v", len(vElems), err)
		}
		if _, chName, vErr := decodeVerdictData(vElems[0].Val); vErr != nil || chName != helperCh.Name {
			return res, fmt.Errorf("vMap decode failed: chain=%q err=%v", chName, vErr)
		}
		aElems, err := rawGetObjMapElems(nl, fam, name, "acct_vfy")
		if err != nil || len(aElems) != 1 || aElems[0].ObjName != counter.Name {
			return res, fmt.Errorf("acct_vfy readback failed: len=%d err=%v", len(aElems), err)
		}

		res = famProbeResult{
			ok: true, nat: true, counter: true, timedSet: true, ctMark: true,
			dirMatch: true, fibLocal: true, concatMap: true, vmap: true, objRefMap: true,
		}
		return res, nil
	}

	v4Res, v4Err := testFamily(nftables.TableFamilyIPv4, "fc_vfy4_"+suffix)
	if v4Err != nil {
		rep.Reasons = append(rep.Reasons, "IPv4 nftables unavailable: "+v4Err.Error())
	} else {
		rep.Features.IPv4 = true
	}

	v6Res, v6Err := testFamily(nftables.TableFamilyIPv6, "fc_vfy6_"+suffix)
	if v6Err != nil {
		rep.Reasons = append(rep.Reasons, "IPv6 nftables unavailable: "+v6Err.Error())
	} else {
		rep.Features.IPv6 = true
	}

	if cleanupErr != nil {
		return cleanupErr
	}
	if !v4Res.ok && !v6Res.ok {
		return v4Err
	}
	base := v4Res
	if !base.ok {
		base = v6Res
	}
	rep.Features.NAT = base.nat
	rep.Features.NamedCounter = base.counter
	rep.Features.TimedSet = base.timedSet
	rep.Features.CtMark = base.ctMark
	rep.Features.DirectionMatch = base.dirMatch
	rep.Features.FibLocal = base.fibLocal
	rep.Features.ConcatMap = base.concatMap
	rep.Features.VMap = base.vmap
	rep.Features.ObjRefMap = base.objRefMap

	// Probe numgen inc & random
	var err error
	family := nftables.TableFamilyIPv4
	if !v4Res.ok {
		family = nftables.TableFamilyIPv6
	}
	rep.Features.NumgenInc, err = probeNumgenExpr(conn, family, suffix, unix.NFT_NG_INCREMENTAL)
	if err != nil {
		return err
	}
	rep.Features.NumgenRandom, err = probeNumgenExpr(conn, family, suffix, unix.NFT_NG_RANDOM)
	return err
}

func probeNumgenExpr(conn *nftables.Conn, family nftables.TableFamily, suffix string, mode uint32) (bool, error) {
	name := fmt.Sprintf("fc_ng_%d_%s", mode, suffix)
	tbl := conn.AddTable(&nftables.Table{Family: family, Name: name})
	policyAccept := nftables.ChainPolicyAccept
	ch := conn.AddChain(&nftables.Chain{
		Table:    tbl,
		Name:     "c",
		Hooknum:  nftables.ChainHookForward,
		Priority: nftables.ChainPriorityRef(210),
		Type:     nftables.ChainTypeFilter,
		Policy:   &policyAccept,
	})
	conn.AddRule(&nftables.Rule{
		Table: tbl,
		Chain: ch,
		Exprs: []expr.Any{
			&expr.Numgen{Register: 1, Modulus: 2, Type: mode},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: binaryutil.NativeEndian.PutUint32(0)},
		},
	})
	if err := conn.Flush(); err != nil {
		return false, nil
	}
	conn.DelTable(tbl)
	if err := conn.Flush(); err != nil {
		return false, fmt.Errorf("remove probe table %s: %w", name, err)
	}
	return true, nil
}

func readProcBool(path string) bool {
	b, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	return strings.TrimSpace(string(b)) == "1"
}

func readProcInt64(path string) int64 {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	v, _ := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	return v
}

func readBootID() string {
	b, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

func readNetNSInode() string {
	target, err := os.Readlink("/proc/self/ns/net")
	if err != nil {
		return ""
	}
	return target
}

func collectLocalUnicastAddrs() []string {
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil
	}
	var out []string
	for _, ifc := range ifaces {
		// Routed /32 and /128 addresses may be assigned to lo. Filter
		// each address, not the interface that holds it.
		if ifc.Flags&net.FlagUp == 0 {
			continue
		}
		addrs, err := ifc.Addrs()
		if err != nil {
			continue
		}
		for _, a := range addrs {
			ipNet, ok := a.(*net.IPNet)
			if !ok || !ipNet.IP.IsGlobalUnicast() {
				continue
			}
			out = append(out, ipNet.IP.String())
		}
	}
	return out
}

func (*LinuxNetlinkBackend) bindingAddresses() []string { return collectLocalUnicastAddrs() }
