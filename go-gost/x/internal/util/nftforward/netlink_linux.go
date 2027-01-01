//go:build linux

package nftforward

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/nftables"
)

var tableFamilies = [...]struct {
	id  int
	nft nftables.TableFamily
}{{4, nftables.TableFamilyIPv4}, {6, nftables.TableFamilyIPv6}}

// LinuxNetlinkBackend implements kernel-level nftables table/chain/set/counter management
// via Go Netlink (github.com/google/nftables + mdlayher/netlink) without shelling out to the nft CLI.
type LinuxNetlinkBackend struct {
	mu               sync.Mutex
	budget           BatchBudget
	lastStats        ApplyStats
	protocolMask     int
	commitSlack      time.Duration
	beforeLeaseFlush func()
	afterLeaseFlush  func()
}

func NewLinuxNetlinkBackend() (*LinuxNetlinkBackend, error) {
	return &LinuxNetlinkBackend{budget: DefaultBatchBudget, commitSlack: defaultCommitSlack}, nil
}

func (b *LinuxNetlinkBackend) effectiveCommitSlack() time.Duration {
	if b.commitSlack > 0 {
		return b.commitSlack
	}
	return defaultCommitSlack
}

func (b *LinuxNetlinkBackend) LastApplyStats() ApplyStats {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.lastStats
}

func (b *LinuxNetlinkBackend) ProbeCapabilities(ctx context.Context, instanceID string, activeVerify bool) (CapabilityReport, error) {
	// A concurrent capability probe has temporary label writers of its own.
	b.mu.Lock()
	defer b.mu.Unlock()
	return probeSystemCapabilities(ctx, instanceID, activeVerify)
}

func (b *LinuxNetlinkBackend) Apply(
	ctx context.Context,
	instanceID string,
	active []AppliedItem,
	fencedTokens []uint16,
	leaseRemaining map[uint16]int,
) error {
	_, err := b.applyInternal(ctx, instanceID, active, fencedTokens, leaseRemaining, nil)
	return err
}

func (b *LinuxNetlinkBackend) ApplyDeadlines(
	ctx context.Context,
	instanceID string,
	active []AppliedItem,
	fencedTokens []uint16,
	grants map[uint16]LeaseGrant,
) (map[uint16]int, error) {
	return b.applyInternal(ctx, instanceID, active, fencedTokens, nil, grants)
}

func (b *LinuxNetlinkBackend) applyInternal(
	ctx context.Context,
	instanceID string,
	active []AppliedItem,
	fencedTokens []uint16,
	leaseRemaining map[uint16]int,
	leaseGrants map[uint16]LeaseGrant,
) (map[uint16]int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	conn, err := newConnWithBuf(0)
	if err != nil {
		return nil, err
	}
	defer conn.CloseLasting()
	nl, err := rawNetlinkConn(0)
	if err != nil {
		return nil, err
	}
	defer nl.Close()

	// Validate both families before publishing either one.
	type familyPlan struct {
		live         *LiveFamilyState
		diff         *FamilyDiff
		tcp, cleanup bool
	}
	var plans []familyPlan
	appliedLeases := make(map[uint16]int)
	for _, fam := range tableFamilies {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		live, err := readFamilyState(conn, nl, instanceID, fam.id, fam.nft)
		if err != nil {
			return nil, err
		}
		compiled, err := compileFamilyWithGrants(instanceID, fam.id, active, fencedTokens, leaseRemaining, leaseGrants, live.TokensPresent)
		if err != nil {
			return nil, err
		}
		// Seed with unchanged live leases that were not replaced in diff.
		for tok, sec := range live.Leases {
			if _, wanted := compiled.Leases[tok]; wanted {
				appliedLeases[tok] = sec
			}
		}
		if !compiled.Empty || live.Table != nil {
			hasTCP := false
			for _, a := range active {
				if a.Item.Family == fam.id && a.Item.Transport == "tcp" && !a.Item.Paused {
					hasTCP = true
					break
				}
			}
			plans = append(plans, familyPlan{live, diffFamily(live, compiled), hasTCP, compiled.Empty})
		}
	}
	// A new token must not share the reserved mark bits with an external
	// writer. Keep fencing, retirement and expiry available on conflict.
	for _, p := range plans {
		if !p.cleanup && len(p.diff.OwnedAdd) > 0 {
			if err := checkReservedWrites(conn, instanceID, false); err != nil {
				return nil, fmt.Errorf("cannot verify reserved conntrack marks: %w", err)
			}
			break
		}
	}
	b.lastStats = ApplyStats{NoOp: true}
	for _, p := range plans {
		guard := func() error {
			if !p.tcp || p.cleanup {
				return nil
			}
			if b.protocolMask == 0 && !p.live.ProtocolPresent {
				return nil
			}
			if e := syncProtocol(ctx, conn, nl, []*nftables.Table{p.live.Table}, b.protocolMask, false); e != nil {
				return &protocolGuardError{family: p.live.Family, err: e}
			}
			return nil
		}
		st, written, err := applyFamilyDiffWithOptions(conn, nl, p.live, p.diff, b.budget, b.effectiveCommitSlack(), b.beforeLeaseFlush, b.afterLeaseFlush, guard)
		for tok, sec := range written {
			appliedLeases[tok] = sec
		}
		// Withdraw the last ingress mapping before removing its guard.
		if err == nil && p.cleanup && p.live.ProtocolPresent {
			err = syncProtocol(ctx, conn, nl, []*nftables.Table{p.live.Table}, 0, true)
		}
		b.lastStats.Batches += st.Batches
		b.lastStats.Ops += st.Ops
		b.lastStats.NoOp = b.lastStats.NoOp && st.NoOp
		if err != nil {
			if b.lastStats.Batches > 0 {
				return appliedLeases, fmt.Errorf("%s: partial apply: %w", ErrCodeApplyUnconfirmed, err)
			}
			return appliedLeases, err
		}
	}
	return appliedLeases, nil
}

// Paused bindings remain managed but have no ingress to protect. Existing
// hooks are always inspected, including when the last TCP item is paused.
func snapshotHasTCP(s InspectSnapshot, family int) bool {
	for k := range s.IngressAny {
		if k.Family == family && k.Proto == 6 {
			return true
		}
	}
	for k := range s.IngressIP {
		if k.Family == family && k.Proto == 6 {
			return true
		}
	}
	return false
}

func (b *LinuxNetlinkBackend) Inspect(ctx context.Context, instanceID string) (InspectSnapshot, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	conn, err := newConnWithBuf(0)
	if err != nil {
		return InspectSnapshot{}, err
	}
	defer conn.CloseLasting()
	nl, err := rawNetlinkConn(0)
	if err != nil {
		return InspectSnapshot{}, err
	}
	defer nl.Close()

	snap := InspectSnapshot{
		StructuredReadback: true,
		TokensPresent:      make(map[uint16]bool),
		FencedTokens:       make(map[uint16]bool),
		LeasedTokens:       make(map[uint16]bool),
		Counters:           make(map[uint16]CounterReading),
		ManagedIP:          make(map[IngressKey]bool),
		ManagedAny:         make(map[IngressAnyKey]bool),
		IngressIP:          make(map[IngressKey]uint16),
		IngressAny:         make(map[IngressAnyKey]uint16),
		MarkIP:             make(map[IngressKey]string),
		MarkAny:            make(map[IngressAnyKey]string),
		DNATSingle:         make(map[uint16]EndpointAddr),
		PoolTargetChain:    make(map[uint16]string),
		SNAT:               make(map[uint16]string),
		Masq:               make(map[uint16]bool),
		AcctMapped:         make(map[uint16]uint8),
		PeerEnforced:       map[uint16]bool{}, PeerAllow: map[uint16]map[string]bool{},
	}

	baseOK := true
	for _, fam := range tableFamilies {
		if err := ctx.Err(); err != nil {
			return snap, err
		}
		live, err := readFamilyState(conn, nl, instanceID, fam.id, fam.nft)
		if err != nil {
			snap.ForeignConflict = strings.Contains(err.Error(), ErrCodeTableNotOwned)
			return snap, err
		}
		mergeLiveIntoSnapshot(live, &snap)
		if live.Table != nil && (live.ProtocolPresent || b.protocolMask != 0 && snapshotHasTCP(snap, fam.id)) {
			if err := checkProtocolHook(conn, nl, &pbFamily{table: live.Table}, protocolRules(b.protocolMask)); err != nil {
				if snap.ProtocolMismatch == nil {
					snap.ProtocolMismatch = map[int]bool{}
				}
				snap.ProtocolMismatch[fam.id] = true
			}
		}
		baseOK = baseOK && (live.Table == nil || live.BaseChainsOK)
		for token := range live.TokensPresent {
			if !live.Owned[token] {
				baseOK = false
			}
		}
	}
	snap.BaseChainsOK = snap.BaseChainsOK && baseOK
	snap.Digest = ComputeSnapshotDigest(snap)
	return snap, nil
}

func (b *LinuxNetlinkBackend) ReadCounters(ctx context.Context, instanceID string, tokens []uint16) (map[uint16]CounterReading, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	conn, err := newConnWithBuf(0)
	if err != nil {
		return nil, err
	}
	defer conn.CloseLasting()

	want := make(map[uint16]bool, len(tokens))
	for _, tok := range tokens {
		want[tok] = true
	}
	out := make(map[uint16]CounterReading, len(want))
	for _, fam := range tableFamilies {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		live, err := readFamilyCounters(conn, instanceID, fam.id, fam.nft)
		if err != nil {
			return nil, err
		}
		for tok, cr := range live.CounterReadings {
			if len(want) != 0 && !want[tok] {
				continue
			}
			if _, duplicate := out[tok]; duplicate {
				return nil, fmt.Errorf("counter token %d occurs in both families", tok)
			}
			out[tok] = cr
		}
	}
	return out, nil
}

func (b *LinuxNetlinkBackend) updateTokenSets(ctx context.Context, instanceID string, update func(*batchRunner, *LiveFamilyState) error) error {
	b.mu.Lock()
	defer b.mu.Unlock()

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

	r := newBatchRunner(conn, nl, b.budget)
	for _, fam := range tableFamilies {
		if err := ctx.Err(); err != nil {
			return err
		}
		live, err := readFamilyState(conn, nl, instanceID, fam.id, fam.nft)
		if err != nil {
			return err
		}
		if live.Table == nil {
			continue
		}
		if err := update(r, live); err != nil {
			return err
		}
		if err := r.flush(); err != nil {
			return err
		}
	}
	return nil
}

func (b *LinuxNetlinkBackend) RenewLease(ctx context.Context, instanceID string, tokens map[uint16]int) error {
	if len(tokens) == 0 {
		return nil
	}
	grants := make(map[uint16]LeaseGrant, len(tokens))
	for tok, sec := range tokens {
		grants[tok] = LeaseGrant{Seconds: sec, MaxSec: sec}
	}
	_, err := b.RenewLeaseDeadlines(ctx, instanceID, grants)
	return err
}

func (b *LinuxNetlinkBackend) RenewLeaseDeadlines(ctx context.Context, instanceID string, grants map[uint16]LeaseGrant) (map[uint16]int, error) {
	applied := make(map[uint16]int, len(grants))
	if len(grants) == 0 {
		return applied, nil
	}
	err := b.updateTokenSets(ctx, instanceID, func(r *batchRunner, live *LiveFamilyState) error {
		leaseSet := live.Sets[setLease]
		dropSet := live.Sets[setDrop]
		if leaseSet == nil {
			return nil
		}
		r.commitSlack = b.effectiveCommitSlack()
		r.beforeLeaseFlush = b.beforeLeaseFlush
		r.afterLeaseFlush = b.afterLeaseFlush
		var delElems []nftables.SetElement
		var addGrants []LeaseElemKV
		for tok, g := range grants {
			if !live.BaseChainsOK || !live.TokensPresent[tok] || !live.Owned[tok] || live.Drops[tok] {
				continue
			}
			if g.MonoDeadline.IsZero() && g.Seconds <= 0 {
				continue
			}
			k := encodeMarkBytes(tok)
			if _, exists := live.Leases[tok]; exists {
				delElems = append(delElems, nftables.SetElement{Key: k})
			}
			addGrants = append(addGrants, LeaseElemKV{Token: tok, Seconds: g.Seconds, Grant: g})
		}
		err := r.updateLeaseGrants(leaseSet, dropSet, delElems, addGrants)
		for tok, sec := range r.appliedLeases {
			applied[tok] = sec
		}
		return err
	})
	return applied, err
}

func (b *LinuxNetlinkBackend) FenceTokens(ctx context.Context, instanceID string, tokens []uint16, unfence []uint16) error {
	if len(tokens) == 0 && len(unfence) == 0 {
		return nil
	}
	return b.updateTokenSets(ctx, instanceID, func(r *batchRunner, live *LiveFamilyState) error {
		dropSet := live.Sets[setDrop]
		leaseSet := live.Sets[setLease]
		if dropSet == nil {
			return nil
		}
		var addDrop, delLease, delDrop []nftables.SetElement
		for _, tok := range tokens {
			if !live.TokensPresent[tok] {
				continue
			}
			k := encodeMarkBytes(tok)
			if !live.Drops[tok] {
				addDrop = append(addDrop, nftables.SetElement{Key: k})
			}
			if _, hasL := live.Leases[tok]; hasL && leaseSet != nil {
				delLease = append(delLease, nftables.SetElement{Key: k})
			}
		}
		for _, tok := range unfence {
			if live.Drops[tok] {
				delDrop = append(delDrop, nftables.SetElement{Key: encodeMarkBytes(tok)})
			}
		}
		if err := r.addSetElems(dropSet, addDrop); err != nil {
			return err
		}
		if leaseSet != nil {
			if err := r.updateLeases(leaseSet, delLease, nil); err != nil {
				return err
			}
		}
		return r.delSetElems(dropSet, delDrop)
	})
}

func (b *LinuxNetlinkBackend) ListConntrack(ctx context.Context) ([]ConntrackFlow, error) {
	return listConntrack(ctx)
}

func (b *LinuxNetlinkBackend) DeleteConntrack(ctx context.Context, items map[uint16]PlanItem) error {
	return deleteConntrackByTuple(ctx, items)
}

func (b *LinuxNetlinkBackend) Close() error {
	return nil
}

func tableNameForFamily(instanceID string, family int) string {
	if family == 6 {
		return "fc6_" + instanceID
	}
	return "fc_" + instanceID
}

func parseCounterName(name string) (token uint16, orig bool, ok bool) {
	if !strings.HasPrefix(name, "c_") {
		return 0, false, false
	}
	rest := strings.TrimPrefix(name, "c_")
	var suffix string
	if strings.HasSuffix(rest, "_d") {
		suffix = "_d"
		orig = true
	} else if strings.HasSuffix(rest, "_u") {
		suffix = "_u"
		orig = false
	} else {
		return 0, false, false
	}
	numStr := strings.TrimSuffix(rest, suffix)
	v, err := strconv.ParseUint(numStr, 10, 16)
	if err != nil || v == 0 || v > uint64(MaxTokenID) {
		return 0, false, false
	}
	return uint16(v), orig, true
}

// This path deliberately has no lease, counter or guard edit. The current
// kernel authorization can expire independently even during pool preparation.
func (b *LinuxNetlinkBackend) changeDomain(ctx context.Context, instance string, pair [2]PersistedItem, check func() error) error {
	b.mu.Lock()
	defer b.mu.Unlock()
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
	family := pair[0].Item.Family
	fam := nftables.TableFamilyIPv4
	if family == 6 {
		fam = nftables.TableFamilyIPv6
	}
	live, err := readFamilyState(conn, nl, instance, family, fam)
	if err != nil {
		return err
	}
	cf, err := compileDomain(instance, pair, live)
	if err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	d := diffDomain(live, cf)
	run := newBatchRunner(conn, nl, b.budget)
	err = run.publishDomain(live, d, check)
	b.lastStats = run.stats
	return err
}

func (b *LinuxNetlinkBackend) collectDomains(ctx context.Context, instance string, tokens map[uint16]bool) error {
	b.mu.Lock()
	defer b.mu.Unlock()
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
	for _, fam := range tableFamilies {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		live, err := readFamilyState(conn, nl, instance, fam.id, fam.nft)
		if err != nil {
			return err
		}
		if live.Table == nil {
			continue
		}
		unused := func(name string) bool {
			parts := strings.Split(name, "_")
			if len(parts) < 3 {
				return false
			}
			token, e := strconv.ParseUint(parts[1], 10, 16)
			if e != nil || !tokens[uint16(token)] {
				return false
			}
			return live.PoolVmap[uint16(token)] != "p_"+parts[1]+"_"+parts[2]
		}
		d := &FamilyDiff{}
		for name := range live.PoolChains {
			if unused(name) {
				d.DeletePoolChains = append(d.DeletePoolChains, name)
			}
		}
		for name := range live.PoolMaps {
			if unused(name) {
				d.DeletePoolMaps = append(d.DeletePoolMaps, name)
			}
		}
		for name := range live.TargetChains {
			if unused(name) {
				d.DeleteTargetChains = append(d.DeleteTargetChains, name)
			}
		}
		if !d.IsEmpty() {
			run := newBatchRunner(conn, nl, b.budget)
			if err = run.collect(live, d); err != nil {
				return err
			}
		}
	}
	return nil
}
