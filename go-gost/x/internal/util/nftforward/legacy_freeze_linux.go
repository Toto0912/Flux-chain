//go:build linux

package nftforward

import (
	"context"
	"errors"
	"fmt"
	"slices"
)

// PreflightLegacy is read-only while the old daemon is still running.
func PreflightLegacy(ctx context.Context, path, instance, inventory string, node int64) error {
	if node <= 0 {
		return errArchive
	}
	return inspectLegacy(ctx, path, instance, inventory, node, false, nil)
}

// StopLegacy runs only on the original machine, with the old daemon and
// its restart policy disabled. Do not start the coordinator, load listeners,
// write a plan or acknowledge any traffic here. Keep the original journal
// available for cancellation before the database is changed.
func StopLegacy(ctx context.Context, path, instance, inventory string) error {
	return inspectLegacy(ctx, path, instance, inventory, 0, true, nil)
}
func inspectLegacy(ctx context.Context, path, instance, inventory string, node int64, stop bool, added *[]uint16) error {
	st, e := NewJournalStore(path).Load()
	if e != nil || st.Legacy != nil || instance == "" || st.InstanceID != instance || st.Checksum != inventory || len(st.PendingIntents)+len(st.PendingDNS) != 0 {
		return errArchive
	}
	if !stop {
		if _, e := legacyMembers(node, st); e != nil {
			return e
		}
	}
	if len(st.Items) == 0 {
		return nil
	}
	b, e := NewLinuxNetlinkBackend()
	if e != nil {
		return e
	}
	defer b.Close()
	snap, e := b.Inspect(ctx, st.InstanceID)
	if e != nil || snap.ForeignConflict || !snap.StructuredReadback || !snap.BaseChainsOK || len(snap.TokensPresent) != len(st.Items) {
		return errors.New("旧内核资源与本机冻结清单不一致")
	}
	tokens := make([]uint16, 0, len(st.Items))
	items := map[uint16]PlanItem{}
	for _, p := range st.Items {
		if p.Token == 0 || p.Archived || items[p.Token].ResourceID != "" {
			return errArchive
		}
		if _, why := snap.verifyState(p, false, false, snap.FencedTokens[p.Token]); why != "" {
			return fmt.Errorf("旧规则内核回读不一致 %s", why)
		}
		if added != nil && !snap.FencedTokens[p.Token] && !p.Item.Paused && !slices.Contains(st.FencedTokens, p.Token) {
			*added = append(*added, p.Token)
		}
		tokens = append(tokens, p.Token)
		items[p.Token] = st.withPendingDestinations(p).cleanupItem()
	}
	if !stop {
		return nil
	}
	slices.Sort(tokens)
	if err := b.FenceTokens(ctx, st.InstanceID, tokens, nil); err != nil {
		return err
	}
	if err := b.DeleteConntrack(ctx, items); err != nil {
		return err
	}
	flows, e := b.ListConntrack(ctx)
	if e != nil {
		return e
	}
	for _, v := range flows {
		if _, ok := items[v.Token]; ok {
			return errors.New("仍有旧连接，请保持隔离并等待清理")
		}
	}
	snap, e = b.Inspect(ctx, st.InstanceID)
	if e != nil || snap.ForeignConflict || len(snap.TokensPresent) != len(st.Items) {
		return errArchive
	}
	for _, p := range st.Items {
		if _, why := snap.verifyState(p, false, false, true); why != "" {
			return fmt.Errorf("本机停流未确认 %s", why)
		}
	}
	return nil
}

// For a GOST-only machine with no previous journal, establish its identity
// only after migration, before starting the first restricted process.
func PrepareIdentity() (string, error) {
	inv := StartupInventory()
	if inv.State == "new" {
		if e := NewJournalStore(stateFile()).Save(newEmptyLocalState()); e != nil {
			return "", e
		}
		inv = StartupInventory()
	}
	if inv.State != "present" || inv.InstanceID == "" || inv.Pending != 0 {
		return "", errArchive
	}
	return inv.InstanceID, nil
}

// Record only fences added by this batch. Keep the list inside the sealed
// machine journal. A pre-existing stop must survive cancellation.
func LegacyFences(ctx context.Context, path, instance, inventory string, node int64) ([]uint16, error) {
	var added []uint16
	if node <= 0 {
		return nil, errArchive
	}
	e := inspectLegacy(ctx, path, instance, inventory, node, false, &added)
	slices.Sort(added)
	return added, e
}

// v1.9.9 treats an unexpected drop-set entry as a permanent explicit pause.
// Remove only our extra drops, without ever restoring a lease. Until the old
// panel approves it again, the expired resource still cannot admit traffic.
func CancelLegacy(ctx context.Context, path, instance, inventory string, added []uint16) error {
	if len(added) == 0 {
		return nil
	}
	st, e := NewJournalStore(path).Load()
	if e != nil || st.Legacy != nil || st.InstanceID != instance || st.Checksum != inventory {
		return errArchive
	}
	b, e := NewLinuxNetlinkBackend()
	if e != nil {
		return e
	}
	defer b.Close()
	snap, e := b.Inspect(ctx, instance)
	if e != nil || snap.ForeignConflict || !snap.StructuredReadback || len(snap.TokensPresent) != len(st.Items) {
		return errArchive
	}
	allowed := map[uint16]bool{}
	for _, p := range st.Items {
		if _, why := snap.verifyState(p, false, false, snap.FencedTokens[p.Token]); why != "" {
			return errArchive
		}
		if !p.Archived && !p.Item.Paused && !slices.Contains(st.FencedTokens, p.Token) {
			allowed[p.Token] = true
		}
	}
	var release []uint16
	for _, t := range added {
		if t == 0 || !allowed[t] {
			return errArchive
		}
		delete(allowed, t)
		if snap.FencedTokens[t] {
			if snap.LeasedTokens[t] {
				return errArchive
			}
			release = append(release, t)
		}
	}
	if len(release) == 0 {
		return nil
	}
	if e = b.FenceTokens(ctx, instance, nil, release); e != nil {
		return e
	}
	after, e := b.Inspect(ctx, instance)
	if e != nil || after.ForeignConflict || !after.StructuredReadback || len(after.TokensPresent) != len(st.Items) {
		return errArchive
	}
	for _, p := range st.Items {
		t := p.Token
		if slices.Contains(release, t) {
			if after.FencedTokens[t] || after.LeasedTokens[t] {
				return errArchive
			}
		} else if snap.FencedTokens[t] != after.FencedTokens[t] {
			return errArchive
		}
	}
	return nil
}
