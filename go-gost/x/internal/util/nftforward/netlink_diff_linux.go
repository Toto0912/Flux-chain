//go:build linux

package nftforward

import (
	"bytes"
	"fmt"
	"sort"
	"strings"
	"time"
)

type SetElemKV struct {
	Key []byte
	Val []byte
}

type VerdictElemKV struct {
	Key   []byte
	Chain string
}

type LeaseElemKV struct {
	Token   uint16
	Seconds int
	Grant   LeaseGrant
}

type TokenDNATSwap struct {
	Token       uint16
	DelDNATIP   bool
	AddDNATIP   []byte
	DelDNATPort bool
	AddDNATPort []byte
	DelPoolVmap bool
	AddPoolVmap string
}

type TokenSNATSwap struct {
	Token     uint16
	DelSNATIP bool
	AddSNATIP []byte
	DelMasq   bool
	AddMasq   bool
}

type PublishGroup struct {
	GroupKey      string
	IngressIPDel  [][]byte
	IngressIPAdd  []SetElemKV
	IngressAnyDel [][]byte
	IngressAnyAdd []SetElemKV
	MarkIPDel     [][]byte
	MarkIPAdd     []VerdictElemKV
	MarkAnyDel    [][]byte
	MarkAnyAdd    []VerdictElemKV
}

// FamilyDiff is the ordered, bounded-batchable set of changes to transition live -> compiled.
type FamilyDiff struct {
	Family           int
	BootstrapV2      bool
	UpgradeFromV1    bool
	CreateCounters   []string
	CreateMarkChains []uint16
	CreatePools      []compiledPool

	AcctAdd            []ObjMapElem
	AcctReplace        []ObjMapElem
	OwnedAdd, OwnedDel [][]byte
	PeerEnforcedAdd    [][]byte
	PeerAllowAdd       [][]byte
	SNATSwaps          []TokenSNATSwap
	SNATIPAdd          []SetElemKV
	MasqAdd            [][]byte
	DNATSwaps          []TokenDNATSwap
	DNATIPAdd          []SetElemKV
	DNATPortAdd        []SetElemKV
	PoolVmapAdd        []VerdictElemKV
	LeaseDel           [][]byte
	LeaseAdd           []LeaseElemKV
	DropDel            [][]byte
	DropAdd            [][]byte
	ManagedIPAdd       [][]byte
	ManagedAnyAdd      [][]byte

	PublishGroups []PublishGroup

	ManagedIPDel    [][]byte
	ManagedAnyDel   [][]byte
	PeerEnforcedDel [][]byte
	PeerAllowDel    [][]byte
	SNATIPDel       [][]byte
	MasqDel         [][]byte
	DNATIPDel       [][]byte
	DNATPortDel     [][]byte
	PoolVmapDel     [][]byte
	AcctDel         []ObjMapElem

	DeletePoolChains   []string
	DeletePoolMaps     []string
	DeleteTargetChains []string
	DeleteMarkChains   []uint16
	DeleteCounters     []string
}

func (d *FamilyDiff) IsEmpty() bool {
	return !d.BootstrapV2 && !d.UpgradeFromV1 &&
		len(d.CreateCounters) == 0 && len(d.CreateMarkChains) == 0 && len(d.CreatePools) == 0 &&
		len(d.OwnedAdd) == 0 && len(d.OwnedDel) == 0 && len(d.AcctAdd) == 0 && len(d.AcctReplace) == 0 && len(d.PeerEnforcedAdd) == 0 && len(d.PeerAllowAdd) == 0 &&
		len(d.SNATSwaps) == 0 && len(d.SNATIPAdd) == 0 && len(d.MasqAdd) == 0 &&
		len(d.DNATSwaps) == 0 && len(d.DNATIPAdd) == 0 && len(d.DNATPortAdd) == 0 && len(d.PoolVmapAdd) == 0 &&
		len(d.LeaseDel) == 0 && len(d.LeaseAdd) == 0 && len(d.DropDel) == 0 && len(d.DropAdd) == 0 &&
		len(d.ManagedIPAdd) == 0 && len(d.ManagedAnyAdd) == 0 &&
		len(d.PublishGroups) == 0 &&
		len(d.ManagedIPDel) == 0 && len(d.ManagedAnyDel) == 0 &&
		len(d.PeerEnforcedDel) == 0 && len(d.PeerAllowDel) == 0 &&
		len(d.SNATIPDel) == 0 && len(d.MasqDel) == 0 &&
		len(d.DNATIPDel) == 0 && len(d.DNATPortDel) == 0 && len(d.PoolVmapDel) == 0 &&
		len(d.AcctDel) == 0 &&
		len(d.DeletePoolChains) == 0 && len(d.DeletePoolMaps) == 0 &&
		len(d.DeleteTargetChains) == 0 && len(d.DeleteMarkChains) == 0 && len(d.DeleteCounters) == 0
}

// usableSeconds is calculated twice: once to decide whether a token
// needs replacing, then again at the actual netlink commit. A monotonic
// grant intentionally has no fixed Seconds value.
func (g LeaseGrant) usableSeconds(now time.Time, slack time.Duration) int {
	remaining := int((g.MonoDeadline.Sub(now) - slack) / time.Second)
	if g.MaxSec > 0 {
		return min(g.MaxSec, remaining)
	}
	return remaining
}

func diffFamily(live *LiveFamilyState, cf *CompiledFamily) *FamilyDiff {
	d := &FamilyDiff{
		Family:        cf.Family,
		BootstrapV2:   live.NeedsBootstrap,
		UpgradeFromV1: live.NeedsUpgradeFromV1,
	}

	// Counters
	for cName := range cf.Counters {
		if live.Counters[cName] == nil {
			d.CreateCounters = append(d.CreateCounters, cName)
		}
	}
	sort.Strings(d.CreateCounters)
	for cName := range live.Counters {
		if !cf.Counters[cName] {
			d.DeleteCounters = append(d.DeleteCounters, cName)
		}
	}
	sort.Strings(d.DeleteCounters)

	// Mark helper chains m_<tok>
	for tok := range cf.MarkChains {
		if live.MarkChains[tok] == nil {
			d.CreateMarkChains = append(d.CreateMarkChains, tok)
		}
	}
	sort.Slice(d.CreateMarkChains, func(i, j int) bool { return d.CreateMarkChains[i] < d.CreateMarkChains[j] })
	for tok := range live.MarkChains {
		if !cf.MarkChains[tok] {
			d.DeleteMarkChains = append(d.DeleteMarkChains, tok)
		}
	}
	sort.Slice(d.DeleteMarkChains, func(i, j int) bool { return d.DeleteMarkChains[i] < d.DeleteMarkChains[j] })

	// Multi-target pools (p_<tok>_<h8>, vm_<tok>_<h8>, t_<tok>_<h8>_<idx>)
	wantedTargetChains := make(map[string]bool)
	wantedPoolMaps := make(map[string]bool)
	for pChain, pool := range cf.Pools {
		wantedPoolMaps[pool.MapName] = true
		allTargetsExist := true
		for idx := range pool.Targets {
			tcName := strings.Replace(pChain, "p_", "t_", 1) + fmt.Sprintf("_%d", idx)
			wantedTargetChains[tcName] = true
			if live.TargetChains[tcName] == nil {
				allTargetsExist = false
			}
		}
		if live.PoolChains[pChain] == nil || live.PoolMaps[pool.MapName] == nil || !allTargetsExist {
			d.CreatePools = append(d.CreatePools, pool)
		}
	}
	sort.Slice(d.CreatePools, func(i, j int) bool { return d.CreatePools[i].Chain < d.CreatePools[j].Chain })

	for pChain := range live.PoolChains {
		if _, ok := cf.Pools[pChain]; !ok {
			d.DeletePoolChains = append(d.DeletePoolChains, pChain)
		}
	}
	sort.Strings(d.DeletePoolChains)
	for vmName := range live.PoolMaps {
		if !wantedPoolMaps[vmName] {
			d.DeletePoolMaps = append(d.DeletePoolMaps, vmName)
		}
	}
	sort.Strings(d.DeletePoolMaps)
	for tcName := range live.TargetChains {
		if !wantedTargetChains[tcName] {
			d.DeleteTargetChains = append(d.DeleteTargetChains, tcName)
		}
	}
	sort.Strings(d.DeleteTargetChains)

	// acct_map
	for k, obj := range cf.Acct {
		if old, exists := live.Acct[k]; !exists {
			d.AcctAdd = append(d.AcctAdd, ObjMapElem{Key: []byte(k), ObjName: obj})
		} else if old != obj {
			d.AcctReplace = append(d.AcctReplace, ObjMapElem{Key: []byte(k), ObjName: obj})
		}
	}
	for k, obj := range live.Acct {
		if _, ok := cf.Acct[k]; !ok {
			d.AcctDel = append(d.AcctDel, ObjMapElem{Key: []byte(k), ObjName: obj})
		}
	}

	for tok := range cf.Tokens {
		if !live.Owned[tok] {
			d.OwnedAdd = append(d.OwnedAdd, encodeMarkBytes(tok))
		}
	}
	for tok := range live.Owned {
		if !cf.Tokens[tok] {
			d.OwnedDel = append(d.OwnedDel, encodeMarkBytes(tok))
		}
	}
	// Peer sets
	for tok := range cf.PeerEnforced {
		if !live.PeerEnforced[tok] {
			d.PeerEnforcedAdd = append(d.PeerEnforcedAdd, encodeMarkBytes(tok))
		}
	}
	for tok := range live.PeerEnforced {
		if !cf.PeerEnforced[tok] {
			d.PeerEnforcedDel = append(d.PeerEnforcedDel, encodeMarkBytes(tok))
		}
	}
	for k := range cf.PeerAllow {
		if !live.PeerAllow[k] {
			d.PeerAllowAdd = append(d.PeerAllowAdd, []byte(k))
		}
	}
	for k := range live.PeerAllow {
		if !cf.PeerAllow[k] {
			d.PeerAllowDel = append(d.PeerAllowDel, []byte(k))
		}
	}

	// SNAT & Masq
	allSNATToks := make(map[uint16]bool)
	for tok := range cf.SNATIP {
		allSNATToks[tok] = true
	}
	for tok := range cf.Masq {
		allSNATToks[tok] = true
	}
	for tok := range live.SNATIP {
		allSNATToks[tok] = true
	}
	for tok := range live.Masq {
		allSNATToks[tok] = true
	}
	for tok := range allSNATToks {
		wantIP, hasWantIP := cf.SNATIP[tok]
		wantMasq := cf.Masq[tok]
		liveIP, hasLiveIP := live.SNATIP[tok]
		liveMasq := live.Masq[tok]
		if hasWantIP == hasLiveIP && bytes.Equal(wantIP, liveIP) && wantMasq == liveMasq {
			continue
		}
		if !hasLiveIP && !liveMasq {
			if hasWantIP {
				d.SNATIPAdd = append(d.SNATIPAdd, SetElemKV{Key: encodeMarkBytes(tok), Val: wantIP})
			}
			if wantMasq {
				d.MasqAdd = append(d.MasqAdd, encodeMarkBytes(tok))
			}
			continue
		}
		if !hasWantIP && !wantMasq {
			if hasLiveIP {
				d.SNATIPDel = append(d.SNATIPDel, encodeMarkBytes(tok))
			}
			if liveMasq {
				d.MasqDel = append(d.MasqDel, encodeMarkBytes(tok))
			}
			continue
		}
		d.SNATSwaps = append(d.SNATSwaps, TokenSNATSwap{
			Token:     tok,
			DelSNATIP: hasLiveIP,
			AddSNATIP: wantIP,
			DelMasq:   liveMasq && !wantMasq,
			AddMasq:   wantMasq && !liveMasq,
		})
	}

	// DNAT / PoolVmap
	allDNATToks := make(map[uint16]bool)
	for tok := range cf.DNATIP {
		allDNATToks[tok] = true
	}
	for tok := range cf.PoolVmap {
		allDNATToks[tok] = true
	}
	for tok := range live.DNATPort {
		allDNATToks[tok] = true
	}
	for tok := range live.DNATIP {
		allDNATToks[tok] = true
	}
	for tok := range live.PoolVmap {
		allDNATToks[tok] = true
	}
	for tok := range allDNATToks {
		wIP, hasWIP := cf.DNATIP[tok]
		wPort := cf.DNATPort[tok]
		wPool, hasWPool := cf.PoolVmap[tok]
		lIP, hasLIP := live.DNATIP[tok]
		lPort := live.DNATPort[tok]
		lPool, hasLPool := live.PoolVmap[tok]
		if hasWIP == hasLIP && bytes.Equal(wIP, lIP) && bytes.Equal(wPort, lPort) && hasWPool == hasLPool && wPool == lPool {
			continue
		}
		if !hasLIP && !hasLPool && len(lPort) == 0 {
			if hasWIP {
				d.DNATIPAdd = append(d.DNATIPAdd, SetElemKV{Key: encodeMarkBytes(tok), Val: wIP})
				d.DNATPortAdd = append(d.DNATPortAdd, SetElemKV{Key: encodeMarkBytes(tok), Val: wPort})
			}
			if hasWPool {
				d.PoolVmapAdd = append(d.PoolVmapAdd, VerdictElemKV{Key: encodeMarkBytes(tok), Chain: wPool})
			}
			continue
		}
		if !hasWIP && !hasWPool {
			if hasLIP {
				d.DNATIPDel = append(d.DNATIPDel, encodeMarkBytes(tok))
			}
			if len(lPort) > 0 {
				d.DNATPortDel = append(d.DNATPortDel, encodeMarkBytes(tok))
			}
			if hasLPool {
				d.PoolVmapDel = append(d.PoolVmapDel, encodeMarkBytes(tok))
			}
			continue
		}
		d.DNATSwaps = append(d.DNATSwaps, TokenDNATSwap{
			Token:     tok,
			DelDNATIP: hasLIP && (!hasWIP || !bytes.Equal(wIP, lIP)),
			AddDNATIP: func() []byte {
				if hasWIP && (!hasLIP || !bytes.Equal(wIP, lIP)) {
					return wIP
				}
				return nil
			}(),
			DelDNATPort: len(lPort) > 0 && (!hasWIP || !bytes.Equal(wPort, lPort)),
			AddDNATPort: func() []byte {
				if hasWIP && (len(lPort) == 0 || !bytes.Equal(wPort, lPort)) {
					return wPort
				}
				return nil
			}(),
			DelPoolVmap: hasLPool && (!hasWPool || wPool != lPool),
			AddPoolVmap: func() string {
				if hasWPool && (!hasLPool || wPool != lPool) {
					return wPool
				}
				return ""
			}(),
		})
	}

	// Lease set: never retain a live kernel TTL longer than the desired deadline/seconds.
	nowDiff := time.Now()
	for tok := range live.Leases {
		if _, want := cf.Leases[tok]; !want {
			d.LeaseDel = append(d.LeaseDel, encodeMarkBytes(tok))
		}
	}
	for tok, sec := range cf.Leases {
		liveSec, has := live.Leases[tok]
		liveExp := live.LeaseExpires[tok]
		grant := cf.LeaseGrants[tok]
		mustReplace := !has || sec > liveSec+1
		if has && !mustReplace {
			if !grant.MonoDeadline.IsZero() {
				wantRem := grant.MonoDeadline.Sub(nowDiff)
				if liveExp > wantRem || grant.usableSeconds(nowDiff, defaultCommitSlack) > liveSec+1 {
					mustReplace = true
				}
			} else if sec < liveSec-1 || liveExp > time.Duration(sec+1)*time.Second+250*time.Millisecond {
				mustReplace = true
			}
		}
		if mustReplace {
			if has {
				d.LeaseDel = append(d.LeaseDel, encodeMarkBytes(tok))
			}
			d.LeaseAdd = append(d.LeaseAdd, LeaseElemKV{Token: tok, Seconds: sec, Grant: grant})
		}
	}

	// Drop set
	for tok := range live.Drops {
		if !cf.Drops[tok] {
			d.DropDel = append(d.DropDel, encodeMarkBytes(tok))
		}
	}
	for tok := range cf.Drops {
		if !live.Drops[tok] {
			d.DropAdd = append(d.DropAdd, encodeMarkBytes(tok))
		}
	}

	// Managed sets
	for k := range cf.ManagedIP {
		if !live.ManagedIP[k] {
			d.ManagedIPAdd = append(d.ManagedIPAdd, []byte(k))
		}
	}
	for k := range live.ManagedIP {
		if !cf.ManagedIP[k] {
			d.ManagedIPDel = append(d.ManagedIPDel, []byte(k))
		}
	}
	for k := range cf.ManagedAny {
		if !live.ManagedAny[k] {
			d.ManagedAnyAdd = append(d.ManagedAnyAdd, []byte(k))
		}
	}
	for k := range live.ManagedAny {
		if !cf.ManagedAny[k] {
			d.ManagedAnyDel = append(d.ManagedAnyDel, []byte(k))
		}
	}

	// Publish groups (ingress_ip_map, ingress_any_map, mark_ip_vmap, mark_any_vmap) grouped by owner+port
	groups := make(map[string]*PublishGroup)
	getGroup := func(gk string) *PublishGroup {
		if g, ok := groups[gk]; ok {
			return g
		}
		g := &PublishGroup{GroupKey: gk}
		groups[gk] = g
		return g
	}
	groupKeyFor := func(prefix, k string) string {
		if meta, ok := cf.IngressMeta[prefix+k]; ok {
			return fmt.Sprintf("%s:%d:%d", meta.OwnerKind, meta.OwnerID, meta.Port)
		}
		// Removal-only key: group by decoded port
		if prefix == "ip:" {
			if ik, ok := decodeIPProtoPortKey(cf.Family, []byte(k)); ok {
				return fmt.Sprintf("del:%d", ik.Port)
			}
		} else {
			if ak, ok := decodeProtoPortKey(cf.Family, []byte(k)); ok {
				return fmt.Sprintf("del:%d", ak.Port)
			}
		}
		return "del:misc"
	}

	for k, wTok := range cf.IngressIP {
		lTok, hasL := live.IngressIP[k]
		if !hasL || lTok != wTok {
			g := getGroup(groupKeyFor("ip:", k))
			if hasL {
				g.IngressIPDel = append(g.IngressIPDel, []byte(k))
			}
			g.IngressIPAdd = append(g.IngressIPAdd, SetElemKV{Key: []byte(k), Val: encodeMarkBytes(wTok)})
		}
	}
	for k := range live.IngressIP {
		if _, hasW := cf.IngressIP[k]; !hasW {
			g := getGroup(groupKeyFor("ip:", k))
			g.IngressIPDel = append(g.IngressIPDel, []byte(k))
		}
	}

	for k, wTok := range cf.IngressAny {
		lTok, hasL := live.IngressAny[k]
		if !hasL || lTok != wTok {
			g := getGroup(groupKeyFor("any:", k))
			if hasL {
				g.IngressAnyDel = append(g.IngressAnyDel, []byte(k))
			}
			g.IngressAnyAdd = append(g.IngressAnyAdd, SetElemKV{Key: []byte(k), Val: encodeMarkBytes(wTok)})
		}
	}
	for k := range live.IngressAny {
		if _, hasW := cf.IngressAny[k]; !hasW {
			g := getGroup(groupKeyFor("any:", k))
			g.IngressAnyDel = append(g.IngressAnyDel, []byte(k))
		}
	}

	for k, wCh := range cf.MarkIP {
		lCh, hasL := live.MarkIP[k]
		if !hasL || lCh != wCh {
			g := getGroup(groupKeyFor("ip:", k))
			if hasL {
				g.MarkIPDel = append(g.MarkIPDel, []byte(k))
			}
			g.MarkIPAdd = append(g.MarkIPAdd, VerdictElemKV{Key: []byte(k), Chain: wCh})
		}
	}
	for k := range live.MarkIP {
		if _, hasW := cf.MarkIP[k]; !hasW {
			g := getGroup(groupKeyFor("ip:", k))
			g.MarkIPDel = append(g.MarkIPDel, []byte(k))
		}
	}

	for k, wCh := range cf.MarkAny {
		lCh, hasL := live.MarkAny[k]
		if !hasL || lCh != wCh {
			g := getGroup(groupKeyFor("any:", k))
			if hasL {
				g.MarkAnyDel = append(g.MarkAnyDel, []byte(k))
			}
			g.MarkAnyAdd = append(g.MarkAnyAdd, VerdictElemKV{Key: []byte(k), Chain: wCh})
		}
	}
	for k := range live.MarkAny {
		if _, hasW := cf.MarkAny[k]; !hasW {
			g := getGroup(groupKeyFor("any:", k))
			g.MarkAnyDel = append(g.MarkAnyDel, []byte(k))
		}
	}

	if len(groups) > 0 {
		gKeys := make([]string, 0, len(groups))
		for gk := range groups {
			gKeys = append(gKeys, gk)
		}
		sort.Strings(gKeys)
		for _, gk := range gKeys {
			d.PublishGroups = append(d.PublishGroups, *groups[gk])
		}
	}

	return d
}

// Only these maps can change between two DNS checkpoints. Restrict the
// left-hand side too, so another rule's missing/staged keys are never edited.
func inScope[K comparable, V any](src map[K]V, allowed map[K]bool) map[K]V {
	out := map[K]V{}
	for k := range allowed {
		if v, ok := src[k]; ok {
			out[k] = v
		}
	}
	return out
}

func diffDomain(live *LiveFamilyState, cf *CompiledFamily) *FamilyDiff {
	view := *live
	view.DNATIP = inScope(live.DNATIP, cf.Tokens)
	view.DNATPort = inScope(live.DNATPort, cf.Tokens)
	view.PoolVmap = inScope(live.PoolVmap, cf.Tokens)
	view.MarkIP = inScope(live.MarkIP, cf.ManagedIP)
	view.MarkAny = inScope(live.MarkAny, cf.ManagedAny)
	view.IngressIP = inScope(live.IngressIP, cf.ManagedIP)
	view.IngressAny = inScope(live.IngressAny, cf.ManagedAny)
	return diffFamily(&view, cf)
}
