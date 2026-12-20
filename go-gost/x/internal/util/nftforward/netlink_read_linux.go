//go:build linux

package nftforward

import (
	"encoding/binary"
	"fmt"
	"net/netip"
	"strings"
	"time"

	"github.com/google/nftables"
	"github.com/google/nftables/binaryutil"
	"github.com/google/nftables/expr"
	"github.com/mdlayher/netlink"
)

// Upgrade v2 tables in place, without discarding counters or token maps.
func currentIngressRules(name string, rules []*nftables.Rule) bool {
	switch name {
	case "input_guard", "pre_filter", "pre_nat":
	default:
		return true
	}
	var direction, state, owned bool
	for _, rule := range rules {
		for _, op := range rule.Exprs {
			switch e := op.(type) {
			case *expr.Ct:
				direction = direction || e.Key == expr.CtKeyDIRECTION
				state = state || e.Key == expr.CtKeySTATE
			case *expr.Lookup:
				owned = owned || e.SetName == setOwned && !e.Invert
			}
		}
	}
	return direction && owned && (name != "pre_filter" || state)
}

// LiveFamilyState holds the actual kernel objects read back for one address family.
type LiveFamilyState struct {
	ProtocolPresent    bool
	Family             int
	NftFamily          nftables.TableFamily
	TableName          string
	Table              *nftables.Table
	NeedsBootstrap     bool
	NeedsUpgradeFromV1 bool
	BaseChainsOK       bool
	BaseChains         map[string]*nftables.Chain
	Sets               map[string]*nftables.Set
	Counters           map[string]*nftables.CounterObj
	CounterReadings    map[uint16]CounterReading
	TokensPresent      map[uint16]bool
	Owned              map[uint16]bool
	MarkChains         map[uint16]*nftables.Chain
	PoolChains         map[string]*nftables.Chain
	PoolMaps           map[string]*nftables.Set
	TargetChains       map[string]*nftables.Chain
	ManagedIP          map[string]bool
	ManagedAny         map[string]bool
	IngressIP          map[string]uint16
	IngressAny         map[string]uint16
	MarkIP             map[string]string
	MarkAny            map[string]string
	DNATIP             map[uint16][]byte
	DNATPort           map[uint16][]byte
	PoolVmap           map[uint16]string
	SNATIP             map[uint16][]byte
	Masq               map[uint16]bool
	PeerEnforced       map[uint16]bool
	PeerAllow          map[string]bool
	Leases             map[uint16]int           // remaining seconds (rounded down)
	LeaseExpires       map[uint16]time.Duration // exact kernel remaining expiry duration
	Drops              map[uint16]bool
	Acct               map[string]string // binary key -> counter name
}

func newLiveFamilyState(tableName string, family int, nftFam nftables.TableFamily) *LiveFamilyState {
	return &LiveFamilyState{
		Family:          family,
		NftFamily:       nftFam,
		TableName:       tableName,
		BaseChains:      make(map[string]*nftables.Chain),
		Sets:            make(map[string]*nftables.Set),
		Counters:        make(map[string]*nftables.CounterObj),
		CounterReadings: make(map[uint16]CounterReading),
		TokensPresent:   make(map[uint16]bool),
		Owned:           make(map[uint16]bool),
		MarkChains:      make(map[uint16]*nftables.Chain),
		PoolChains:      make(map[string]*nftables.Chain),
		PoolMaps:        make(map[string]*nftables.Set),
		TargetChains:    make(map[string]*nftables.Chain),
		ManagedIP:       make(map[string]bool),
		ManagedAny:      make(map[string]bool),
		IngressIP:       make(map[string]uint16),
		IngressAny:      make(map[string]uint16),
		MarkIP:          make(map[string]string),
		MarkAny:         make(map[string]string),
		DNATIP:          make(map[uint16][]byte),
		DNATPort:        make(map[uint16][]byte),
		PoolVmap:        make(map[uint16]string),
		SNATIP:          make(map[uint16][]byte),
		Masq:            make(map[uint16]bool),
		PeerEnforced:    make(map[uint16]bool),
		PeerAllow:       make(map[string]bool),
		Leases:          make(map[uint16]int),
		LeaseExpires:    make(map[uint16]time.Duration),
		Drops:           make(map[uint16]bool),
		Acct:            make(map[string]string),
	}
}

// Both metering and full verification must establish table ownership first.
func readFamilyCounters(conn *nftables.Conn, instanceID string, family int, nftFam nftables.TableFamily) (*LiveFamilyState, error) {
	tName := tableNameForFamily(instanceID, family)
	live := newLiveFamilyState(tName, family, nftFam)

	tables, err := conn.ListTablesOfFamily(nftFam)
	if err != nil {
		return nil, err
	}
	for _, t := range tables {
		if t.Name == tName {
			live.Table = t
			break
		}
	}
	if live.Table == nil {
		live.NeedsBootstrap = true
		return live, nil
	}

	sets, err := conn.GetSets(live.Table)
	if err != nil {
		return nil, fmt.Errorf("GetSets(%s): %w", tName, err)
	}
	for _, s := range sets {
		live.Sets[s.Name] = s
		if strings.HasPrefix(s.Name, "vm_") {
			live.PoolMaps[s.Name] = s
		}
	}

	_, hasMetaV2 := live.Sets[v2MetaSetName]
	_, hasLease := live.Sets[setLease]
	_, hasDrop := live.Sets[setDrop]
	if !hasMetaV2 {
		if hasLease && hasDrop {
			live.NeedsUpgradeFromV1 = true
			live.NeedsBootstrap = true
		} else {
			return nil, fmt.Errorf("%s: foreign table %s already exists", ErrCodeTableNotOwned, tName)
		}
	}

	objs, err := conn.GetObjects(live.Table)
	if err != nil {
		return nil, fmt.Errorf("GetObjects(%s): %w", tName, err)
	}
	directions := make(map[uint16]byte, len(objs)/2)
	for _, o := range objs {
		co, ok := o.(*nftables.CounterObj)
		if !ok {
			continue
		}
		live.Counters[co.Name] = co
		tok, isOrig, parsed := parseCounterName(co.Name)
		if !parsed {
			continue
		}
		live.TokensPresent[tok] = true
		cr := live.CounterReadings[tok]
		cr.Token = tok
		if isOrig {
			directions[tok] |= 1
			cr.OrigBytes = co.Bytes
			cr.OrigPkts = co.Packets
		} else {
			directions[tok] |= 2
			cr.ReplyBytes = co.Bytes
			cr.ReplyPkts = co.Packets
		}
		cr.Present = directions[tok] == 3
		live.CounterReadings[tok] = cr
	}
	return live, nil
}

func readFamilyState(conn *nftables.Conn, nl *netlink.Conn, instanceID string, family int, nftFam nftables.TableFamily) (*LiveFamilyState, error) {
	live, err := readFamilyCounters(conn, instanceID, family, nftFam)
	if err != nil || live.Table == nil {
		return live, err
	}
	tName := live.Table.Name
	chains, err := conn.ListChainsOfTableFamily(nftFam)
	if err != nil {
		return nil, fmt.Errorf("ListChains(%s): %w", tName, err)
	}
	for _, c := range chains {
		if c.Table == nil || c.Table.Name != tName {
			continue
		}
		switch {
		case c.Name == guardName || c.Name == pbSlotA || c.Name == pbSlotB:
			live.ProtocolPresent = true
		case isBaseChainName(c.Name):
			live.BaseChains[c.Name] = c
		case strings.HasPrefix(c.Name, "m_"):
			var tok uint16
			if _, sErr := fmt.Sscanf(c.Name, "m_%d", &tok); sErr == nil && tok > 0 {
				live.MarkChains[tok] = c
			}
		case strings.HasPrefix(c.Name, "p_"):
			live.PoolChains[c.Name] = c
		case strings.HasPrefix(c.Name, "t_"):
			live.TargetChains[c.Name] = c
		}
	}

	if !live.NeedsUpgradeFromV1 {
		baseOK := len(live.BaseChains) == len(v2BaseChainNames)
		if baseOK {
			for _, bName := range v2BaseChainNames {
				ch := live.BaseChains[bName]
				if ch == nil {
					baseOK = false
					break
				}
				rules, rErr := conn.GetRules(live.Table, ch)
				if rErr != nil {
					return nil, fmt.Errorf("GetRules(%s/%s): %w", tName, bName, rErr)
				}
				if len(rules) == 0 || !currentIngressRules(bName, rules) {
					baseOK = false
					break
				}
			}
		}
		requiredSets := []string{
			v2MetaSetName, setManagedIP, setManagedAny,
			mapIngressIP, mapIngressAny, mapMarkIP, mapMarkAny,
			mapDNATIP, mapDNATPort, mapPoolVmap, mapSNATIP,
			setMasq, setPeerEnforced, setPeerAllow, setLease, setDrop, mapAcct, setOwned,
		}
		for _, sName := range requiredSets {
			if live.Sets[sName] == nil {
				baseOK = false
				break
			}
		}
		live.BaseChainsOK = baseOK
		if !baseOK {
			live.NeedsBootstrap = true
		}
	}

	readSet := func(name string) ([]nftables.SetElement, error) {
		if live.Sets[name] == nil {
			return nil, nil
		}
		// Pass synthetic Set struct so v0.3.0's KeyType corruption on vmaps never interferes
		return conn.GetSetElements(&nftables.Set{Table: live.Table, Name: name})
	}

	if elems, err := readSet(setOwned); err != nil {
		return nil, err
	} else {
		for _, el := range elems {
			if len(el.Key) == 4 {
				live.Owned[DecodeMarkValue(binaryutil.NativeEndian.Uint32(el.Key))] = true
			}
		}
	}
	if elems, err := readSet(setLease); err != nil {
		return nil, err
	} else {
		for _, el := range elems {
			if len(el.Key) == 4 {
				if tok := DecodeMarkValue(binaryutil.NativeEndian.Uint32(el.Key)); tok > 0 {
					exp := el.Expires
					if exp == 0 && el.Timeout > 0 {
						exp = el.Timeout
					}
					sec := int(exp / time.Second)
					if sec <= 0 && exp > 0 {
						sec = 1
					}
					live.Leases[tok] = sec
					live.LeaseExpires[tok] = exp
				}
			}
		}
	}
	if elems, err := readSet(setDrop); err != nil {
		return nil, err
	} else {
		for _, el := range elems {
			if len(el.Key) == 4 {
				if tok := DecodeMarkValue(binaryutil.NativeEndian.Uint32(el.Key)); tok > 0 {
					live.Drops[tok] = true
				}
			}
		}
	}
	if live.NeedsUpgradeFromV1 {
		return live, nil
	}
	if elems, err := readSet(setManagedIP); err != nil {
		return nil, err
	} else {
		for _, el := range elems {
			live.ManagedIP[string(el.Key)] = true
		}
	}
	if elems, err := readSet(setManagedAny); err != nil {
		return nil, err
	} else {
		for _, el := range elems {
			live.ManagedAny[string(el.Key)] = true
		}
	}
	if elems, err := readSet(mapIngressIP); err != nil {
		return nil, err
	} else {
		for _, el := range elems {
			if len(el.Val) == 4 {
				if tok := DecodeMarkValue(binaryutil.NativeEndian.Uint32(el.Val)); tok > 0 {
					live.IngressIP[string(el.Key)] = tok
				}
			}
		}
	}
	if elems, err := readSet(mapIngressAny); err != nil {
		return nil, err
	} else {
		for _, el := range elems {
			if len(el.Val) == 4 {
				if tok := DecodeMarkValue(binaryutil.NativeEndian.Uint32(el.Val)); tok > 0 {
					live.IngressAny[string(el.Key)] = tok
				}
			}
		}
	}
	if elems, err := readSet(mapMarkIP); err != nil {
		return nil, err
	} else {
		for _, el := range elems {
			if _, ch, vErr := decodeVerdictData(el.Val); vErr == nil && ch != "" {
				live.MarkIP[string(el.Key)] = ch
			}
		}
	}
	if elems, err := readSet(mapMarkAny); err != nil {
		return nil, err
	} else {
		for _, el := range elems {
			if _, ch, vErr := decodeVerdictData(el.Val); vErr == nil && ch != "" {
				live.MarkAny[string(el.Key)] = ch
			}
		}
	}
	if elems, err := readSet(mapDNATIP); err != nil {
		return nil, err
	} else {
		for _, el := range elems {
			if len(el.Key) == 4 {
				if tok := DecodeMarkValue(binaryutil.NativeEndian.Uint32(el.Key)); tok > 0 {
					live.DNATIP[tok] = append([]byte(nil), el.Val...)
				}
			}
		}
	}
	if elems, err := readSet(mapDNATPort); err != nil {
		return nil, err
	} else {
		for _, el := range elems {
			if len(el.Key) == 4 {
				if tok := DecodeMarkValue(binaryutil.NativeEndian.Uint32(el.Key)); tok > 0 {
					live.DNATPort[tok] = append([]byte(nil), el.Val...)
				}
			}
		}
	}
	if elems, err := readSet(mapPoolVmap); err != nil {
		return nil, err
	} else {
		for _, el := range elems {
			if len(el.Key) == 4 {
				if tok := DecodeMarkValue(binaryutil.NativeEndian.Uint32(el.Key)); tok > 0 {
					if _, ch, vErr := decodeVerdictData(el.Val); vErr == nil && ch != "" {
						live.PoolVmap[tok] = ch
					}
				}
			}
		}
	}
	if elems, err := readSet(mapSNATIP); err != nil {
		return nil, err
	} else {
		for _, el := range elems {
			if len(el.Key) == 4 {
				if tok := DecodeMarkValue(binaryutil.NativeEndian.Uint32(el.Key)); tok > 0 {
					live.SNATIP[tok] = append([]byte(nil), el.Val...)
				}
			}
		}
	}
	if elems, err := readSet(setMasq); err != nil {
		return nil, err
	} else {
		for _, el := range elems {
			if len(el.Key) == 4 {
				if tok := DecodeMarkValue(binaryutil.NativeEndian.Uint32(el.Key)); tok > 0 {
					live.Masq[tok] = true
				}
			}
		}
	}
	if elems, err := readSet(setPeerEnforced); err != nil {
		return nil, err
	} else {
		for _, el := range elems {
			if len(el.Key) == 4 {
				if tok := DecodeMarkValue(binaryutil.NativeEndian.Uint32(el.Key)); tok > 0 {
					live.PeerEnforced[tok] = true
				}
			}
		}
	}
	if elems, err := readSet(setPeerAllow); err != nil {
		return nil, err
	} else {
		for _, el := range elems {
			live.PeerAllow[string(el.Key)] = true
		}
	}
	if live.Sets[mapAcct] != nil && nl != nil {
		aElems, err := rawGetObjMapElems(nl, nftFam, tName, mapAcct)
		if err != nil {
			return nil, fmt.Errorf("rawGetObjMapElems(%s/%s): %w", tName, mapAcct, err)
		}
		for _, el := range aElems {
			live.Acct[string(el.Key)] = el.ObjName
		}
	}

	return live, nil
}

func isBaseChainName(name string) bool {
	for _, n := range v2BaseChainNames {
		if n == name {
			return true
		}
	}
	return false
}

func mergeLiveIntoSnapshot(live *LiveFamilyState, snap *InspectSnapshot) {
	if live == nil || live.Table == nil {
		return
	}
	if live.Family == 4 {
		snap.IPv4TableOwned = true
	} else {
		snap.IPv6TableOwned = true
	}
	if live.BaseChainsOK {
		snap.BaseChainsOK = true
		snap.TemplateVersion = v2TemplateVersion
	}
	for tok := range live.TokensPresent {
		snap.TokensPresent[tok] = true
	}
	for tok := range live.Drops {
		snap.FencedTokens[tok] = true
	}
	for tok := range live.PeerEnforced {
		snap.PeerEnforced[tok] = true
	}
	for k := range live.PeerAllow {
		raw := []byte(k)
		if len(raw) < 4 {
			continue
		}
		tok := DecodeMarkValue(binaryutil.NativeEndian.Uint32(raw))
		ip, ok := netip.AddrFromSlice(raw[4:])
		if !ok {
			continue
		}
		if snap.PeerAllow[tok] == nil {
			snap.PeerAllow[tok] = map[string]bool{}
		}
		snap.PeerAllow[tok][NormalizeAddr(ip.String())] = true
	}
	for tok := range live.Leases {
		snap.LeasedTokens[tok] = true
	}
	for tok, cr := range live.CounterReadings {
		snap.Counters[tok] = cr
	}
	for k := range live.ManagedIP {
		if ik, ok := decodeIPProtoPortKey(live.Family, []byte(k)); ok {
			snap.ManagedIP[ik] = true
		}
	}
	for k := range live.ManagedAny {
		if ak, ok := decodeProtoPortKey(live.Family, []byte(k)); ok {
			snap.ManagedAny[ak] = true
		}
	}
	for k, tok := range live.IngressIP {
		if ik, ok := decodeIPProtoPortKey(live.Family, []byte(k)); ok {
			snap.IngressIP[ik] = tok
		}
	}
	for k, tok := range live.IngressAny {
		if ak, ok := decodeProtoPortKey(live.Family, []byte(k)); ok {
			snap.IngressAny[ak] = tok
		}
	}
	for k, ch := range live.MarkIP {
		if ik, ok := decodeIPProtoPortKey(live.Family, []byte(k)); ok {
			snap.MarkIP[ik] = ch
		}
	}
	for k, ch := range live.MarkAny {
		if ak, ok := decodeProtoPortKey(live.Family, []byte(k)); ok {
			snap.MarkAny[ak] = ch
		}
	}
	for tok, ipBytes := range live.DNATIP {
		pBytes := live.DNATPort[tok]
		if len(pBytes) == 2 {
			if addr, ok := netip.AddrFromSlice(ipBytes); ok {
				snap.DNATSingle[tok] = EndpointAddr{
					IP:   addr.Unmap().String(),
					Port: int(binary.BigEndian.Uint16(pBytes)),
				}
			}
		}
	}
	for tok, ch := range live.PoolVmap {
		// Verify pool chain and its map exist in kernel
		vmName := strings.Replace(ch, "p_", "vm_", 1)
		if live.PoolChains[ch] != nil && live.PoolMaps[vmName] != nil {
			snap.PoolTargetChain[tok] = ch
		}
	}
	for tok, ipBytes := range live.SNATIP {
		if addr, ok := netip.AddrFromSlice(ipBytes); ok {
			snap.SNAT[tok] = addr.Unmap().String()
		}
	}
	for tok := range live.Masq {
		snap.Masq[tok] = true
	}
	for k, objName := range live.Acct {
		tok, dir, ok := decodeMarkDirKey([]byte(k))
		if !ok {
			continue
		}
		expected := fmt.Sprintf("c_%d_d", tok)
		bit := uint8(1)
		if dir == 1 {
			expected = fmt.Sprintf("c_%d_u", tok)
			bit = 2
		}
		if objName == expected {
			snap.AcctMapped[tok] |= bit
		}
	}
}
