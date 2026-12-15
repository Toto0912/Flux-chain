package nftforward

import (
	"errors"
	"fmt"
	"sync"
)

var ErrTokenExhausted = errors.New("nftforward: managed connection-mark token pool exhausted")

// TokenEntry binds a locally allocated connection-mark token to a single managed resource generation.
type TokenEntry struct {
	Token      uint16 `json:"token"`
	ResourceID string `json:"resourceId"`
	OwnerKind  string `json:"ownerKind"`
	OwnerID    int64  `json:"ownerId"`
	Family     int    `json:"family"`
	Transport  string `json:"transport"`
	Generation int64  `json:"generation"`
	MeterEpoch int64  `json:"meterEpoch"`
	Tombstone  bool   `json:"tombstone,omitempty"`
	ReuseAfter int64  `json:"reuseAfter,omitempty"`
}

// TokenAllocator manages unique 16-bit masked tokens [1..MaxTokenID] with tombstone protection
// so a retired token is never reused while conntrack entries or unconfirmed counters remain.
type TokenAllocator struct {
	mu         sync.Mutex
	byResource map[string]uint16
	entries    map[uint16]TokenEntry
	nextHint   uint16
}

func NewTokenAllocator(persisted []TokenEntry) *TokenAllocator {
	a := &TokenAllocator{
		byResource: make(map[string]uint16, len(persisted)),
		entries:    make(map[uint16]TokenEntry, len(persisted)),
		nextHint:   1,
	}
	for _, e := range persisted {
		if e.Token == 0 || e.Token > MaxTokenID {
			continue
		}
		a.entries[e.Token] = e
		if !e.Tombstone && e.ResourceID != "" {
			a.byResource[e.ResourceID] = e.Token
		}
	}
	return a
}

// Clone returns an isolated copy of the allocator so staging never mutates live token state on failure.
func (a *TokenAllocator) Clone() *TokenAllocator {
	a.mu.Lock()
	defer a.mu.Unlock()
	cp := &TokenAllocator{
		byResource: make(map[string]uint16, len(a.byResource)),
		entries:    make(map[uint16]TokenEntry, len(a.entries)),
		nextHint:   a.nextHint,
	}
	for k, v := range a.byResource {
		cp.byResource[k] = v
	}
	for k, v := range a.entries {
		cp.entries[k] = v
	}
	return cp
}

// Allocate returns the existing token for item.ResourceID or assigns an unused token.
func (a *TokenAllocator) Allocate(item PlanItem) (uint16, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if tok, ok := a.byResource[item.ResourceID]; ok {
		entry := a.entries[tok]
		entry.Tombstone = false
		entry.MeterEpoch = item.MeterEpoch
		entry.Generation = item.Generation
		a.entries[tok] = entry
		return tok, nil
	}

	start := a.nextHint
	if start == 0 || start > MaxTokenID {
		start = 1
	}
	for i := uint16(0); i < MaxTokenID; i++ {
		cand := uint16((uint32(start-1)+uint32(i))%uint32(MaxTokenID)) + 1
		if _, used := a.entries[cand]; !used {
			a.entries[cand] = tokenEntry(item, cand)
			a.byResource[item.ResourceID] = cand
			a.nextHint = (cand % MaxTokenID) + 1
			return cand, nil
		}
	}
	return 0, ErrTokenExhausted
}

func tokenEntry(it PlanItem, tok uint16) TokenEntry {
	return TokenEntry{
		Token: tok, ResourceID: it.ResourceID, OwnerKind: it.OwnerKind, OwnerID: it.OwnerID,
		Family: it.Family, Transport: it.Transport, Generation: it.Generation, MeterEpoch: it.MeterEpoch,
	}
}

// Keep the exact bindings from the intent, including after WAL replay. Only
// the token is reserved here. The resource remains pending until verified.
func (a *TokenAllocator) reserveIntent(rec IntentRecord) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(rec.NewItems) != len(rec.AllocatedTokens) {
		return errors.New("incomplete token bindings in pending intent")
	}
	for _, pi := range rec.NewItems {
		tok, rid := pi.Token, pi.Item.ResourceID
		if tok == 0 || tok > MaxTokenID || rec.AllocatedTokens[rid] != tok {
			return fmt.Errorf("inconsistent pending token for %s", rid)
		}
		if bound, ok := a.byResource[rid]; ok && bound != tok {
			return fmt.Errorf("pending resource %s already has token %d", rid, bound)
		}
		if old, ok := a.entries[tok]; ok {
			if old.ResourceID != rid || old.ReuseAfter > 0 {
				return fmt.Errorf("pending token %d is unavailable", tok)
			}
			if !old.Tombstone {
				continue
			}
		}
		a.entries[tok] = tokenEntry(pi.Item, tok)
		a.byResource[rid] = tok
	}
	return nil
}

// Quarantine reserves an already retired mark across process restarts.
func (a *TokenAllocator) Quarantine(token uint16, until int64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if e, ok := a.entries[token]; ok && e.Tombstone {
		e.ReuseAfter = until
		a.entries[token] = e
	}
}

// Lookup returns the allocated token for a resourceID, if any.
func (a *TokenAllocator) Lookup(resourceID string) (uint16, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	tok, ok := a.byResource[resourceID]
	return tok, ok
}

// Entry returns the TokenEntry for a token.
func (a *TokenAllocator) Entry(token uint16) (TokenEntry, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	e, ok := a.entries[token]
	return e, ok
}

// MarkTombstone marks a resource's token as draining/retired so it cannot be reassigned
// until ReleaseTombstone confirms zero active conntrack entries and settled counters.
func (a *TokenAllocator) MarkTombstone(resourceID string) (uint16, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	tok, ok := a.byResource[resourceID]
	if !ok {
		return 0, false
	}
	delete(a.byResource, resourceID)
	if entry, exists := a.entries[tok]; exists {
		entry.Tombstone = true
		a.entries[tok] = entry
	}
	return tok, true
}

// ReleaseTombstone frees a tombstoned token back to the pool once conntrack & metering are clean.
func (a *TokenAllocator) ReleaseTombstone(token uint16) {
	a.mu.Lock()
	defer a.mu.Unlock()
	entry, ok := a.entries[token]
	if !ok || !entry.Tombstone {
		return
	}
	delete(a.entries, token)
}

// Snapshot returns a deterministic copy of all active and tombstoned token entries for persistence.
func (a *TokenAllocator) Snapshot() []TokenEntry {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]TokenEntry, 0, len(a.entries))
	for _, e := range a.entries {
		out = append(out, e)
	}
	return out
}

// EncodeMarkValue shifts token into the dedicated mask window.
func EncodeMarkValue(token uint16) uint32 {
	return (uint32(token) << DefaultMarkShift) & DefaultMarkMask
}

// DecodeMarkValue extracts the token from a full 32-bit conntrack mark.
func DecodeMarkValue(mark uint32) uint16 {
	return uint16((mark & DefaultMarkMask) >> DefaultMarkShift)
}
