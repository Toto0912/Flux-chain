//go:build linux

package nftforward

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"net/netip"
	"sort"
	"strings"

	"github.com/google/nftables"
	"github.com/google/nftables/binaryutil"
	"github.com/google/nftables/expr"
	"golang.org/x/sys/unix"
)

const (
	v2TemplateVersion = 2
	v2MetaSetName     = "fc_meta_v2"
	setManagedIP      = "managed_ip_set"
	setManagedAny     = "managed_any_set"
	mapIngressIP      = "ingress_ip_map"
	mapIngressAny     = "ingress_any_map"
	mapMarkIP         = "mark_ip_vmap"
	mapMarkAny        = "mark_any_vmap"
	mapDNATIP         = "dnat_ip_map"
	mapDNATPort       = "dnat_port_map"
	mapPoolVmap       = "pool_vmap"
	mapSNATIP         = "snat_ip_map"
	setMasq           = "masq_set"
	setPeerEnforced   = "peer_enforced_set"
	setPeerAllow      = "peer_allow_set"
	setOwned          = "owned_tokens"
	setLease          = "lease_set"
	setDrop           = "drop_set"
	mapAcct           = "acct_map"
)

var v2BaseChainNames = []string{
	"pre_filter",
	"pre_nat",
	"input_guard",
	"fwd_filter",
	"post_nat",
	"post_acct",
}

type poolTargetSpec struct {
	IP   []byte
	Port []byte
}

type compiledPool struct {
	Token    uint16
	Chain    string
	MapName  string
	Strategy string
	Targets  []poolTargetSpec
}

type compiledPortMeta struct {
	OwnerKind string
	OwnerID   int64
	Port      uint16
}

// CompiledFamily holds the complete deterministic desired kernel state for one address family.
type CompiledFamily struct {
	Family       int
	NftFamily    nftables.TableFamily
	TableName    string
	Empty        bool
	Tokens       map[uint16]bool
	Counters     map[string]bool
	MarkChains   map[uint16]bool
	ManagedIP    map[string]bool
	ManagedAny   map[string]bool
	IngressIP    map[string]uint16
	IngressAny   map[string]uint16
	MarkIP       map[string]string
	MarkAny      map[string]string
	IngressMeta  map[string]compiledPortMeta
	DNATIP       map[uint16][]byte
	DNATPort     map[uint16][]byte
	PoolVmap     map[uint16]string
	Pools        map[string]compiledPool
	SNATIP       map[uint16][]byte
	Masq         map[uint16]bool
	PeerEnforced map[uint16]bool
	PeerAllow    map[string]bool
	Leases       map[uint16]int
	LeaseGrants  map[uint16]LeaseGrant
	Drops        map[uint16]bool
	Acct         map[string]string // binary key -> counter name
}

func compileFamily(
	instanceID string,
	family int,
	allItems []AppliedItem,
	fencedTokens []uint16,
	leaseRemaining map[uint16]int,
	existingTokens map[uint16]bool,
) (*CompiledFamily, error) {
	return compileFamilyWithGrants(instanceID, family, allItems, fencedTokens, leaseRemaining, nil, existingTokens)
}

func compileFamilyWithGrants(
	instanceID string,
	family int,
	allItems []AppliedItem,
	fencedTokens []uint16,
	leaseRemaining map[uint16]int,
	leaseGrants map[uint16]LeaseGrant,
	existingTokens map[uint16]bool,
) (*CompiledFamily, error) {
	nftFam := nftables.TableFamilyIPv4
	if family == 6 {
		nftFam = nftables.TableFamilyIPv6
	}
	cf := &CompiledFamily{
		Family:       family,
		NftFamily:    nftFam,
		TableName:    tableNameForFamily(instanceID, family),
		Tokens:       make(map[uint16]bool),
		Counters:     make(map[string]bool),
		MarkChains:   make(map[uint16]bool),
		ManagedIP:    make(map[string]bool),
		ManagedAny:   make(map[string]bool),
		IngressIP:    make(map[string]uint16),
		IngressAny:   make(map[string]uint16),
		MarkIP:       make(map[string]string),
		MarkAny:      make(map[string]string),
		IngressMeta:  make(map[string]compiledPortMeta),
		DNATIP:       make(map[uint16][]byte),
		DNATPort:     make(map[uint16][]byte),
		PoolVmap:     make(map[uint16]string),
		Pools:        make(map[string]compiledPool),
		SNATIP:       make(map[uint16][]byte),
		Masq:         make(map[uint16]bool),
		PeerEnforced: make(map[uint16]bool),
		PeerAllow:    make(map[string]bool),
		Leases:       make(map[uint16]int),
		LeaseGrants:  make(map[uint16]LeaseGrant),
		Drops:        make(map[uint16]bool),
		Acct:         make(map[string]string),
	}

	var items []AppliedItem
	for _, ai := range allItems {
		if ai.Item.Family == family {
			items = append(items, ai)
		}
	}

	fencedSet := make(map[uint16]bool, len(fencedTokens))
	for _, tok := range fencedTokens {
		fencedSet[tok] = true
	}

	// Track active listen keys to reject two distinct active items on the same listen key.
	activeKeys := make(map[string]string)

	for _, ai := range items {
		it := ai.Item
		tok := ai.Token
		if code, err := ValidatePlanItem(it); err != nil {
			return nil, fmt.Errorf("%s: %w", code, err)
		}
		if ai.Yielded && (!it.Paused || !fencedSet[tok]) {
			return nil, fmt.Errorf("kernel listener %s was not fenced before handoff", it.ResourceID)
		}
		cf.Tokens[tok] = true
		cf.MarkChains[tok] = true

		dName := fmt.Sprintf("c_%d_d", tok)
		uName := fmt.Sprintf("c_%d_u", tok)
		cf.Counters[dName] = true
		cf.Counters[uName] = true
		cf.Acct[string(encodeMarkDirKey(tok, 0))] = dName
		cf.Acct[string(encodeMarkDirKey(tok, 1))] = uName

		proto := protoByte(it.Transport)
		port := uint16(it.Listen.Port)
		normIP := NormalizeAddr(it.Listen.IP)
		isWildcard := normIP == "" || normIP == "0.0.0.0" || normIP == "::"

		var keyStr string
		if isWildcard {
			k := encodeProtoPortKey(proto, port)
			keyStr = string(k)
			if !ai.Yielded {
				cf.ManagedAny[keyStr] = true
			}
		} else {
			ipBytes, err := parseFamilyIPBytes(family, normIP)
			if err != nil {
				return nil, err
			}
			k := encodeIPProtoPortKey(ipBytes, proto, port)
			keyStr = string(k)
			if !ai.Yielded {
				cf.ManagedIP[keyStr] = true
			}
		}

		targets := activeTargets(it)
		isActive := !it.Paused && !it.Draining && !fencedSet[tok] && len(targets) > 0
		if isActive {
			if prevRID, dup := activeKeys[keyStr]; dup && prevRID != it.ResourceID {
				return nil, fmt.Errorf("%s: duplicate active listener on %s:%s:%d (%s vs %s)",
					ErrCodePortInUse, normIP, it.Transport, port, prevRID, it.ResourceID)
			}
			activeKeys[keyStr] = it.ResourceID
			mName := fmt.Sprintf("m_%d", tok)
			if isWildcard {
				cf.IngressAny[keyStr] = tok
				cf.MarkAny[keyStr] = mName
				cf.IngressMeta["any:"+keyStr] = compiledPortMeta{OwnerKind: it.OwnerKind, OwnerID: it.OwnerID, Port: port}
			} else {
				cf.IngressIP[keyStr] = tok
				cf.MarkIP[keyStr] = mName
				cf.IngressMeta["ip:"+keyStr] = compiledPortMeta{OwnerKind: it.OwnerKind, OwnerID: it.OwnerID, Port: port}
			}
		}

		if it.Paused || fencedSet[tok] {
			cf.Drops[tok] = true
		} else if g, hasGrant := leaseGrants[tok]; hasGrant {
			if !g.MonoDeadline.IsZero() {
				cf.LeaseGrants[tok] = g
				cf.Leases[tok] = g.Seconds
			} else if g.Seconds > 0 {
				cf.LeaseGrants[tok] = g
				cf.Leases[tok] = g.Seconds
			}
		} else {
			sec, hasLease := leaseRemaining[tok]
			if !hasLease {
				sec = it.LeaseSeconds
			}
			if sec > 0 {
				cf.Leases[tok] = sec
				cf.LeaseGrants[tok] = LeaseGrant{Seconds: sec, MaxSec: sec}
			}
		}

		if it.Role == "relay" || it.Role == "exit" {
			if len(it.AllowedPeers) == 0 {
				return nil, fmt.Errorf("%s: missing allowed peers", ErrCodeInvalidPlan)
			}
			cf.PeerEnforced[tok] = true
			for _, p := range it.AllowedPeers {
				pBytes, err := parseFamilyIPBytes(family, p)
				if err != nil {
					return nil, err
				}
				cf.PeerAllow[string(encodeMarkIPKey(tok, pBytes))] = true
			}
		}

		if normSNAT := NormalizeAddr(it.SNAT); normSNAT != "" {
			snatBytes, err := parseFamilyIPBytes(family, normSNAT)
			if err != nil {
				return nil, err
			}
			cf.SNATIP[tok] = snatBytes
		} else {
			cf.Masq[tok] = true
		}

		if !it.Paused && !it.Draining && len(targets) > 0 {
			if len(targets) == 1 || (it.Strategy != "round" && it.Strategy != "rand") {
				tIP, err := parseFamilyIPBytes(family, targets[0].IP)
				if err != nil {
					return nil, err
				}
				tPort := make([]byte, 2)
				binary.BigEndian.PutUint16(tPort, uint16(targets[0].Port))
				cf.DNATIP[tok] = tIP
				cf.DNATPort[tok] = tPort
			} else {
				pChain := expectedPoolChainName(tok, it.Strategy, targets)
				vmName := strings.Replace(pChain, "p_", "vm_", 1)
				var pTargets []poolTargetSpec
				for _, t := range targets {
					tIP, err := parseFamilyIPBytes(family, t.IP)
					if err != nil {
						return nil, err
					}
					tPort := make([]byte, 2)
					binary.BigEndian.PutUint16(tPort, uint16(t.Port))
					pTargets = append(pTargets, poolTargetSpec{IP: tIP, Port: tPort})
				}
				cf.PoolVmap[tok] = pChain
				cf.Pools[pChain] = compiledPool{
					Token:    tok,
					Chain:    pChain,
					MapName:  vmName,
					Strategy: it.Strategy,
					Targets:  pTargets,
				}
			}
		}
	}

	// Only include fenced tokens that belong to this family
	for tok := range fencedSet {
		if cf.Tokens[tok] || existingTokens[tok] {
			cf.Drops[tok] = true
		}
	}

	cf.Empty = len(cf.Tokens) == 0 && len(cf.Drops) == 0
	return cf, nil
}

func protoByte(transport string) byte {
	if transport == "tcp" {
		return byte(unix.IPPROTO_TCP)
	}
	return byte(unix.IPPROTO_UDP)
}

func parseFamilyIPBytes(family int, raw string) ([]byte, error) {
	norm := NormalizeAddr(raw)
	addr, err := netip.ParseAddr(norm)
	if err != nil {
		return nil, fmt.Errorf("%s: invalid ip %q", ErrCodeInvalidPlan, raw)
	}
	addr = addr.Unmap()
	if family == 4 {
		if !addr.Is4() {
			return nil, fmt.Errorf("%s: ip %q is not IPv4", ErrCodeFamilyMismatch, raw)
		}
		a4 := addr.As4()
		return a4[:], nil
	}
	if !addr.Is6() {
		return nil, fmt.Errorf("%s: ip %q is not IPv6", ErrCodeFamilyMismatch, raw)
	}
	a16 := addr.As16()
	return a16[:], nil
}

func encodeMarkBytes(tok uint16) []byte {
	return binaryutil.NativeEndian.PutUint32(EncodeMarkValue(tok))
}

func encodeIPProtoPortKey(ip []byte, proto byte, port uint16) []byte {
	b := make([]byte, len(ip)+8)
	copy(b, ip)
	b[len(ip)] = proto
	binary.BigEndian.PutUint16(b[len(ip)+4:len(ip)+6], port)
	return b
}

func encodeProtoPortKey(proto byte, port uint16) []byte {
	b := make([]byte, 8)
	b[0] = proto
	binary.BigEndian.PutUint16(b[4:6], port)
	return b
}

func encodeMarkIPKey(tok uint16, ip []byte) []byte {
	b := make([]byte, 4+len(ip))
	copy(b[:4], encodeMarkBytes(tok))
	copy(b[4:], ip)
	return b
}

func encodeMarkDirKey(tok uint16, dir byte) []byte {
	b := make([]byte, 8)
	copy(b[:4], encodeMarkBytes(tok))
	b[4] = dir
	return b
}

func decodeMarkDirKey(k []byte) (uint16, byte, bool) {
	if len(k) != 8 {
		return 0, 0, false
	}
	tok := DecodeMarkValue(binaryutil.NativeEndian.Uint32(k[:4]))
	if tok == 0 {
		return 0, 0, false
	}
	return tok, k[4], true
}

func decodeIPProtoPortKey(family int, k []byte) (IngressKey, bool) {
	ipLen := 4
	if family == 6 {
		ipLen = 16
	}
	if len(k) != ipLen+8 {
		return IngressKey{}, false
	}
	ip, ok := netip.AddrFromSlice(k[:ipLen])
	if !ok {
		return IngressKey{}, false
	}
	return IngressKey{
		Family: family,
		IP:     ip.Unmap().String(),
		Proto:  k[ipLen],
		Port:   binary.BigEndian.Uint16(k[ipLen+4 : ipLen+6]),
	}, true
}

func decodeProtoPortKey(family int, k []byte) (IngressAnyKey, bool) {
	if len(k) != 8 {
		return IngressAnyKey{}, false
	}
	return IngressAnyKey{
		Family: family,
		Proto:  k[0],
		Port:   binary.BigEndian.Uint16(k[4:6]),
	}, true
}

// ComputeSnapshotDigest produces a deterministic SHA-256 over reverse-normalized actual kernel state.
func ComputeSnapshotDigest(snap InspectSnapshot) string {
	type kv struct {
		K string `json:"k"`
		V string `json:"v"`
	}
	var parts []string
	parts = append(parts, fmt.Sprintf("v=%d;bc=%v;v4=%v;v6=%v",
		snap.TemplateVersion, snap.BaseChainsOK, snap.IPv4TableOwned, snap.IPv6TableOwned))

	var mIP []string
	for k := range snap.ManagedIP {
		mIP = append(mIP, fmt.Sprintf("%d:%s:%d:%d", k.Family, k.IP, k.Proto, k.Port))
	}
	sort.Strings(mIP)
	parts = append(parts, "mip="+strings.Join(mIP, ","))

	var mAny []string
	for k := range snap.ManagedAny {
		mAny = append(mAny, fmt.Sprintf("%d:%d:%d", k.Family, k.Proto, k.Port))
	}
	sort.Strings(mAny)
	parts = append(parts, "many="+strings.Join(mAny, ","))

	var ing []string
	for k, tok := range snap.IngressIP {
		ing = append(ing, fmt.Sprintf("ip:%d:%s:%d:%d=%d", k.Family, k.IP, k.Proto, k.Port, tok))
	}
	for k, tok := range snap.IngressAny {
		ing = append(ing, fmt.Sprintf("any:%d:%d:%d=%d", k.Family, k.Proto, k.Port, tok))
	}
	sort.Strings(ing)
	parts = append(parts, "ing="+strings.Join(ing, ","))

	var protection []string
	for tok, enabled := range snap.PeerEnforced {
		if enabled {
			protection = append(protection, fmt.Sprintf("peer:%d", tok))
		}
	}
	for tok, peers := range snap.PeerAllow {
		for addr, allowed := range peers {
			if allowed {
				protection = append(protection, fmt.Sprintf("allow:%d:%s", tok, addr))
			}
		}
	}
	for tok, bits := range snap.AcctMapped {
		protection = append(protection, fmt.Sprintf("acct:%d:%d", tok, bits))
	}
	for key, target := range snap.MarkIP {
		protection = append(protection, fmt.Sprintf("mark:%v:%s", key, target))
	}
	for key, target := range snap.MarkAny {
		protection = append(protection, fmt.Sprintf("any:%v:%s", key, target))
	}
	sort.Strings(protection)
	parts = append(parts, "protection="+strings.Join(protection, ","))
	var dnat []string
	for tok, ep := range snap.DNATSingle {
		dnat = append(dnat, fmt.Sprintf("%d=%s:%d", tok, ep.IP, ep.Port))
	}
	for tok, ch := range snap.PoolTargetChain {
		dnat = append(dnat, fmt.Sprintf("%d=pool:%s", tok, ch))
	}
	sort.Strings(dnat)
	parts = append(parts, "dnat="+strings.Join(dnat, ","))

	var snat []string
	for tok, ip := range snap.SNAT {
		snat = append(snat, fmt.Sprintf("%d=%s", tok, ip))
	}
	for tok := range snap.Masq {
		snat = append(snat, fmt.Sprintf("%d=masq", tok))
	}
	sort.Strings(snat)
	parts = append(parts, "snat="+strings.Join(snat, ","))

	var fenced []int
	for tok := range snap.FencedTokens {
		fenced = append(fenced, int(tok))
	}
	sort.Ints(fenced)
	parts = append(parts, fmt.Sprintf("drop=%v", fenced))

	var leased []int
	for tok := range snap.LeasedTokens {
		leased = append(leased, int(tok))
	}
	sort.Ints(leased)
	parts = append(parts, fmt.Sprintf("lease=%v", leased))

	_ = kv{}
	sum := sha256.Sum256([]byte(strings.Join(parts, "|")))
	return "sha256:" + hex.EncodeToString(sum[:])
}

func markMaskExprs() []expr.Any {
	return []expr.Any{
		&expr.Ct{Key: expr.CtKeyMARK, Register: 1},
		&expr.Bitwise{
			SourceRegister: 1,
			DestRegister:   1,
			Len:            4,
			Mask:           binaryutil.NativeEndian.PutUint32(DefaultMarkMask),
			Xor:            binaryutil.NativeEndian.PutUint32(0),
		},
	}
}

// The ct direction/mark expressions break on packets without conntrack.
// Limit that separate guard to local, non-loopback managed destinations.
func untrackedLocal() []expr.Any {
	return []expr.Any{
		&expr.Meta{Key: expr.MetaKeyIIFTYPE, Register: 1},
		&expr.Cmp{Op: expr.CmpOpNeq, Register: 1, Data: binaryutil.NativeEndian.PutUint16(unix.ARPHRD_LOOPBACK)},
		&expr.Fib{Register: 1, ResultADDRTYPE: true, FlagDADDR: true},
		&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: binaryutil.NativeEndian.PutUint32(unix.RTN_LOCAL)},
		&expr.Ct{Key: expr.CtKeySTATE, Register: 1},
		&expr.Bitwise{SourceRegister: 1, DestRegister: 1, Len: 4,
			Mask: binaryutil.NativeEndian.PutUint32(expr.CtStateBitINVALID | expr.CtStateBitUNTRACKED), Xor: binaryutil.NativeEndian.PutUint32(0)},
		&expr.Cmp{Op: expr.CmpOpNeq, Register: 1, Data: binaryutil.NativeEndian.PutUint32(0)},
	}
}

func matchLocalNewExprs() []expr.Any {
	return []expr.Any{
		// Locally initiated connections may use a managed port as their source.
		&expr.Ct{Key: expr.CtKeyDIRECTION, Register: 1},
		&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: []byte{0}},
		&expr.Ct{Key: expr.CtKeyMARK, Register: 1},
		&expr.Bitwise{
			SourceRegister: 1,
			DestRegister:   1,
			Len:            4,
			Mask:           binaryutil.NativeEndian.PutUint32(DefaultMarkMask),
			Xor:            binaryutil.NativeEndian.PutUint32(0),
		},
		&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: binaryutil.NativeEndian.PutUint32(0)},
		&expr.Meta{Key: expr.MetaKeyIIFTYPE, Register: 1},
		&expr.Cmp{Op: expr.CmpOpNeq, Register: 1, Data: binaryutil.NativeEndian.PutUint16(unix.ARPHRD_LOOPBACK)},
		&expr.Fib{Register: 1, ResultADDRTYPE: true, FlagDADDR: true},
		&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: binaryutil.NativeEndian.PutUint32(unix.RTN_LOCAL)},
	}
}

func loadIPProtoPortExprs(family int) []expr.Any {
	if family == 6 {
		return []expr.Any{
			&expr.Payload{DestRegister: 1, Base: expr.PayloadBaseNetworkHeader, Offset: 24, Len: 16},
			&expr.Meta{Key: expr.MetaKeyL4PROTO, Register: 12}, // NFT_REG32_04 (after 16B reg 1..4)
			&expr.Payload{DestRegister: 13, Base: expr.PayloadBaseTransportHeader, Offset: 2, Len: 2},
		}
	}
	return []expr.Any{
		&expr.Payload{DestRegister: 1, Base: expr.PayloadBaseNetworkHeader, Offset: 16, Len: 4},
		&expr.Meta{Key: expr.MetaKeyL4PROTO, Register: 9},
		&expr.Payload{DestRegister: 10, Base: expr.PayloadBaseTransportHeader, Offset: 2, Len: 2},
	}
}

func loadProtoPortExprs() []expr.Any {
	return []expr.Any{
		&expr.Meta{Key: expr.MetaKeyL4PROTO, Register: 1},
		&expr.Payload{DestRegister: 9, Base: expr.PayloadBaseTransportHeader, Offset: 2, Len: 2},
	}
}

func loadSrcAddrIntoReg9Expr(family int) expr.Any {
	if family == 6 {
		return &expr.Payload{DestRegister: 9, Base: expr.PayloadBaseNetworkHeader, Offset: 8, Len: 16}
	}
	return &expr.Payload{DestRegister: 9, Base: expr.PayloadBaseNetworkHeader, Offset: 12, Len: 4}
}

func buildSingleDNATExprs(family int, t poolTargetSpec) []expr.Any {
	nfFam := uint32(unix.NFPROTO_IPV4)
	if family == 6 {
		nfFam = unix.NFPROTO_IPV6
	}
	return []expr.Any{
		&expr.Immediate{Register: 1, Data: t.IP},
		&expr.Immediate{Register: 2, Data: t.Port},
		&expr.NAT{Type: expr.NATTypeDestNAT, Family: nfFam, RegAddrMin: 1, RegProtoMin: 2},
	}
}

func compileDomain(instanceID string, pair [2]PersistedItem, live *LiveFamilyState) (*CompiledFamily, error) {
	var items []AppliedItem
	for _, p := range pair {
		if !live.BaseChainsOK || !live.TokensPresent[p.Token] || !live.Owned[p.Token] || live.Drops[p.Token] || live.LeaseExpires[p.Token] <= 0 ||
			p.Item.Paused || p.Item.Draining || p.State != "active" || p.Item.Family != live.Family || groupName(p.Item) != groupName(pair[0].Item) {
			return nil, fmt.Errorf("domain group no longer active")
		}
		items = append(items, AppliedItem{Item: p.Item, Token: p.Token})
	}
	cf, e := compileFamily(instanceID, live.Family, items, nil, nil, live.TokensPresent)
	if e != nil {
		return nil, e
	}
	for k := range cf.ManagedIP {
		if tok := live.IngressIP[k]; !live.ManagedIP[k] || tok != 0 && !cf.Tokens[tok] {
			return nil, fmt.Errorf("domain ingress changed")
		}
	}
	for k := range cf.ManagedAny {
		if tok := live.IngressAny[k]; !live.ManagedAny[k] || tok != 0 && !cf.Tokens[tok] {
			return nil, fmt.Errorf("domain ingress changed")
		}
	}
	return cf, nil
}
