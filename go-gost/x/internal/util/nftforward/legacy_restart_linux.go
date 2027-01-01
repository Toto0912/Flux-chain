//go:build linux

package nftforward

import (
	"context"
	"errors"
	"slices"
)

// A power cut during the handover can remove the kernel tables. This
// exception is local to a stopped v1.9.9 installation. The persistent
// original and the boot observed when stopping it must both be available.
func LegacyBoot() string { return readBootID() }

func legacyGone(st LocalState, s InspectSnapshot, boot string) bool {
	now := readBootID()
	return boot != "" && now != "" && now != boot && len(st.Items) > 0 && s.StructuredReadback && !s.ForeignConflict &&
		!s.IPv4TableOwned && !s.IPv6TableOwned && len(s.TokensPresent) == 0 && len(s.FencedTokens) == 0 && len(s.LeasedTokens) == 0
}

// VerifyStoppedLegacy is also used when reissuing a saved freeze receipt.
// It neither reinstates a lease nor recreates any resource.
func VerifyStoppedLegacy(ctx context.Context, path, instance, inventory, boot string, node int64) (bool, error) {
	st, e := NewJournalStore(path).Load()
	if e != nil || st.Legacy != nil || instance == "" || node <= 0 || st.InstanceID != instance || st.Checksum != inventory || len(st.PendingIntents)+len(st.PendingDNS) != 0 {
		return false, errArchive
	}
	if _, e = legacyMembers(node, st); e != nil {
		return false, e
	}
	if len(st.Items) == 0 {
		return false, nil
	}
	b, e := NewLinuxNetlinkBackend()
	if e != nil {
		return false, e
	}
	defer b.Close()
	snap, e := b.Inspect(ctx, instance)
	if e != nil || snap.ForeignConflict || !snap.StructuredReadback {
		return false, errArchive
	}
	gone := legacyGone(st, snap, boot)
	if !gone {
		if len(snap.TokensPresent) != len(st.Items) {
			return false, errArchive
		}
		for _, p := range st.Items {
			if _, why := snap.verifyState(p, false, false, true); why != "" {
				return false, errArchive
			}
		}
	}
	return gone, noLegacyFlows(ctx, b, st)
}
func noLegacyFlows(ctx context.Context, b *LinuxNetlinkBackend, st LocalState) error {
	tokens := map[uint16]bool{}
	for _, p := range st.Items {
		tokens[p.Token] = true
	}
	flows, e := b.ListConntrack(ctx)
	if e != nil {
		return e
	}
	for _, flow := range flows {
		if tokens[flow.Token] {
			return errors.New("仍有旧连接，请保持隔离并等待清理")
		}
	}
	return nil
}

// RebuildArchivedFence runs only after the old journal was sealed, before
// the first v2 admission. Reconstruct the entirely absent tables with all
// tokens fenced and zero leases. Never fill in missing pieces of a live
// table and never recreate a v2 counter or accept its absence.
func RebuildArchivedFence(ctx context.Context, path, boot string, a LegacyArchive) error {
	st, e := NewJournalStore(path).Load()
	if e != nil || st.Legacy == nil || st.Legacy.Source != a || verifyArchive(path, st) != nil || len(st.Items) != len(st.Legacy.Members) || len(st.PendingIntents)+len(st.PendingDNS)+len(st.MeterBaselines)+len(st.PendingBatches) != 0 {
		return errArchive
	}
	if len(st.Items) == 0 {
		return nil
	}
	tokens := make([]uint16, 0, len(st.Items))
	for _, p := range st.Items {
		if !p.Archived || p.Finalized || !st.Legacy.includes(p) {
			return errArchive
		}
		tokens = append(tokens, p.Token)
	}
	slices.Sort(tokens)
	b, e := NewLinuxNetlinkBackend()
	if e != nil {
		return e
	}
	defer b.Close()
	snap, e := b.Inspect(ctx, st.InstanceID)
	if e != nil || snap.ForeignConflict || !snap.StructuredReadback {
		return errArchive
	}
	if e = noLegacyFlows(ctx, b, st); e != nil {
		return e
	}
	if legacyGone(st, snap, boot) {
		items, _ := st.kernelPlan(0, "")
		if e = b.Apply(ctx, st.InstanceID, items, tokens, map[uint16]int{}); e != nil {
			return e
		}
		snap, e = b.Inspect(ctx, st.InstanceID)
		if e != nil || snap.ForeignConflict || !snap.StructuredReadback {
			return errArchive
		}
	}
	if len(snap.TokensPresent) != len(st.Items) {
		return errArchive
	}
	for _, p := range st.Items {
		if _, why := snap.verifyState(p, false, false, true); why != "" {
			return errArchive
		}
	}
	return noLegacyFlows(ctx, b, st)
}
