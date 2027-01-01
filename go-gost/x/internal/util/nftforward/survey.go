package nftforward

import (
	"context"
	"crypto/sha256"
	"fmt"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"os"
	"path/filepath"
	"sort"
)

// ReadSurvey must remain safe on read-only mounts. In particular it cannot
// use DefaultCoordinator, recover a WAL, create a key or probe by adding rules.
func ReadSurvey(ctx context.Context, start wire.Startup, node int64) wire.Survey {
	cap, _ := probeSystemCapabilities(ctx, start.InstanceID, false)
	x := wire.Survey{Boot: cap.BootID, Namespace: cap.NetNS, Capability: cap.State, Addresses: cap.LocalAddresses}
	sort.Strings(x.Addresses)
	fail := func(problem string) wire.Survey { x.Problem = problem; return x }
	if b, e := os.ReadFile("gost.json"); e == nil {
		x.Configuration = fmt.Sprintf("%x", sha256.Sum256(b))
	} else if !os.IsNotExist(e) {
		return fail("GOST_CONFIG")
	}
	if start.State == "new" {
		return x
	}
	if start.State != "present" || start.InstanceID == "" {
		return fail("JOURNAL_UNVERIFIED")
	}
	file := stateFile()
	for _, name := range []string{file, file + ".bak", file + ".wal", filepath.Join(filepath.Dir(file), ".nft-state.key")} {
		stat, err := os.Lstat(name)
		if name != file && os.IsNotExist(err) {
			continue
		}
		if err != nil || !stat.Mode().IsRegular() || stat.Mode().Perm()&0077 != 0 {
			return fail("UNSAFE_JOURNAL")
		}
	}
	st, e := NewJournalStore(file).Load()
	if e != nil || st.Checksum != start.InventoryDigest || st.InstanceID != start.InstanceID || len(st.Items) != start.Resources {
		return fail("JOURNAL_CHANGED")
	}
	if verifyArchive(file, st) != nil {
		return fail("LEGACY_ARCHIVE_UNVERIFIED")
	}
	if seal := st.Legacy; seal != nil {
		if seal.Source.NodeID != node {
			return fail("ARCHIVE_IDENTITY")
		}
		x.Legacy = &wire.ArchiveProof{Batch: seal.Source.Batch, Instance: st.InstanceID, Node: node, Digest: seal.Digest}
	}
	if start.Pending > 0 {
		return fail("PENDING_INTENT_OR_DNS")
	}
	x.Floors = make(map[string]wire.Floor)
	for k, n := range st.OwnerFloors {
		x.Floors[k] = wire.Floor{Revision: n, Epoch: st.OwnerPolicyEpochs[k]}
	}
	for k, n := range st.OwnerPolicyEpochs {
		x.Floors[k] = wire.Floor{Revision: st.OwnerFloors[k], Epoch: n}
	}
	for _, b := range st.PendingBatches {
		if b.NodeID != node || b.InstanceID != st.InstanceID || b.Digest != ComputeUsageDigest(b) || b.CounterGap {
			return fail("TAIL_INVALID")
		}
		x.Tail = append(x.Tail, b)
	}
	if len(st.Items) == 0 && len(x.Tail) == 0 {
		return x
	}
	b, e := NewLinuxNetlinkBackend()
	if e != nil {
		return fail("KERNEL_UNREACHABLE")
	}
	defer b.Close()
	snap, e := b.Inspect(ctx, st.InstanceID)
	if e != nil || snap.ForeignConflict || !snap.StructuredReadback {
		return fail("KERNEL_UNVERIFIED")
	}
	if len(snap.TokensPresent) != len(st.Items) {
		return fail("KERNEL_RESOURCE_COUNT")
	}
	seen := map[uint16]bool{}
	for id, p := range st.Items {
		it := p.Item
		if id == "" || it.ResourceID != id || it.OwnerID <= 0 || p.Token == 0 || seen[p.Token] {
			return fail("RESOURCE_CONFLICT")
		}
		seen[p.Token] = true
		o := OwnerRef{Kind: it.OwnerKind, ID: it.OwnerID}
		row := wire.SurveyItem{Resource: id, Owner: o, Revision: it.Generation, Epoch: st.OwnerPolicyEpochs[ownerKeyOf(o)], Family: it.Family, Listen: it.Listen, Protocol: it.Transport, Role: it.Role, State: p.State, Hash: ComputePlanDigest([]PlanItem{it})}
		if _, problem := snap.verifyState(p, false, false, p.Archived); problem != "" {
			row.Kernel = problem
		}
		if !it.Paused && p.LeaseVersion < 2 {
			row.Kernel = "INCOMPATIBLE_LEASE"
		}
		if p.Archived {
			row.Archived = true
			row.LegacyBinding = it.BindingID
			row.LegacyEpoch = it.MeterEpoch
		}
		if p.metered() {
			prev := st.MeterBaselines[fmt.Sprintf("%s:%d", id, it.MeterEpoch)]
			cr := snap.Counters[p.Token]
			if p.Finalized || prev.Gap || !cr.Present || cr.OrigBytes < prev.LastKernelD || cr.ReplyBytes < prev.LastKernelU ||
				prev.ResourceID != "" && (prev.BindingID != it.BindingID || prev.MeterEpoch != it.MeterEpoch || prev.ResourceID != id) {
				row.Kernel = "COUNTER_GAP"
			}
			row.Meter = &wire.SurveyMeter{Binding: it.BindingID, Epoch: it.MeterEpoch, Last: prev.LastSeq, Ack: prev.AckedSeq, D: prev.AccumulatedD, U: prev.AccumulatedU, ExtraD: cr.OrigBytes - min(cr.OrigBytes, prev.LastKernelD), ExtraU: cr.ReplyBytes - min(cr.ReplyBytes, prev.LastKernelU)}
		}
		x.Items = append(x.Items, row)
	}
	sort.Slice(x.Items, func(i, j int) bool { return x.Items[i].Resource < x.Items[j].Resource })
	return x
}
