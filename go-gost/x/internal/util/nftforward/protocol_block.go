package nftforward

import (
	"context"
	"fmt"
	"slices"
	"time"
)

type protocolGuardError struct {
	family int
	err    error
}

func (e *protocolGuardError) Error() string {
	return fmt.Sprintf("IPv%d protocol guard: %v", e.family, e.err)
}
func (e *protocolGuardError) Unwrap() error { return e.err }

type protocolBackend interface {
	ConfigureProtocol(context.Context, string, int, []int) error
}

type ProtocolState struct {
	Notice           string `json:"notice,omitempty"`
	Mask             int    `json:"mask"`
	VerifiedFamilies []int  `json:"verifiedFamilies"`
	Status           string `json:"status"`
	Revision         int64  `json:"revision"`
}

func (f FeatureSupport) protocolReady(family int) bool {
	return !f.FlowtableRisk && !f.MarkConflict && (family == 4 && f.ProtocolBlockIPv4 || family == 6 && f.ProtocolBlockIPv6)
}

// Caller holds c.mu. Include paused, draining and unconfirmed generations.
func (c *Coordinator) protocolFamilies() []int {
	var v4, v6 bool
	add := func(pi PersistedItem) {
		if !pi.Finalized && pi.Item.Transport == "tcp" {
			v4 = v4 || pi.Item.Family == 4
			v6 = v6 || pi.Item.Family == 6
		}
	}
	for _, it := range c.state.Items {
		add(it)
	}
	for _, p := range c.state.PendingIntents {
		for _, it := range p.NewItems {
			add(it)
		}
	}
	out := []int{}
	if v4 {
		out = append(out, 4)
	}
	if v6 {
		out = append(out, 6)
	}
	return out
}
func (c *Coordinator) protocolState() ProtocolState {
	p := ProtocolState{Mask: c.protocolMask, Status: "applied", VerifiedFamilies: []int{}, Revision: c.protocolRevision}
	for _, it := range c.state.Items {
		if it.ProtocolFenced && it.Item.Paused && !it.Finalized {
			p.Notice = "曾因协议保护异常隔离 TCP。请复检后暂停并恢复受影响的转发。"
			break
		}
	}
	if c.journalCorrupt || len(c.protocolFailed) > 0 {
		for _, f := range []int{4, 6} {
			if c.protocolFailed[f] {
				p.Notice += fmt.Sprintf(" IPv%d 协议保护未确认。", f)
			}
		}
		if len(c.retryFences) > 0 {
			p.Notice += " 隔离尚待确认。"
		}

		p.Status = "unconfirmed"
		return p
	}
	p.VerifiedFamilies = c.protocolFamilies()
	return p
}

func (c *Coordinator) configureGuard(ctx context.Context, mask int, families []int) error {
	if b, ok := c.backend.(protocolBackend); ok {
		return b.ConfigureProtocol(ctx, c.state.InstanceID, mask, families)
	}
	if mask != 0 && len(families) > 0 {
		return fmt.Errorf("nft protocol filtering unavailable")
	}
	return nil
}

// InitializeProtocol runs before Start restores any nft mappings.
func (c *Coordinator) InitializeProtocol(mask int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.started {
		c.protocolMask = mask
	}
}

// UpdateProtocol serializes a complete policy update with plan publication.
// commit performs only a local atomic file write and an atomic GOST flag store.
func (c *Coordinator) UpdateProtocol(ctx context.Context, session string, mask int, commit func() error) (ProtocolState, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if ctx.Err() != nil || c.journalCorrupt || mask < 0 || mask > 7 || session != c.sessionID {
		return c.protocolState(), fmt.Errorf("protocol state or session unavailable")
	}
	families := c.protocolFamilies()
	if mask != 0 {
		for _, f := range families {
			if c.cap.State == CapUnavailable || !c.cap.ActiveVerified || !c.cap.Features.protocolReady(f) {
				return c.protocolState(), fmt.Errorf("IPv%d protocol blocking requires controlled verification", f)
			}
		}
	}
	old := c.protocolMask
	err := c.configureGuard(ctx, mask, families)
	if err == nil {
		err = ctx.Err()
	}
	if err == nil {
		err = commit()
	}
	c.protocolRevision++
	if err != nil {
		// Even a lost netlink ACK can mean the new chain is already live.
		if undo := c.configureGuard(context.Background(), old, families); undo != nil {
			for _, f := range families {
				if c.configureGuard(context.Background(), old, []int{f}) != nil {
					c.failProtocol(f)
				}
			}
			// Do not leave a failed new policy as the default for future Apply.
			_ = c.configureGuard(context.Background(), old, nil)
			return c.protocolState(), fmt.Errorf("protocol rollback unconfirmed: %w", undo)
		}
		return c.protocolState(), err
	}
	c.protocolMask = mask
	c.protocolFailed = nil
	return c.protocolState(), nil
}

func (c *Coordinator) failProtocol(f int) {
	if c.protocolFailed == nil {
		c.protocolFailed = map[int]bool{}
	}
	c.protocolFailed[f] = true
	seen := map[uint16]bool{}
	for _, tok := range c.state.FencedTokens {
		seen[tok] = true
	}
	var tokens []uint16
	block := func(p PersistedItem) {
		if p.Item.Family == f && p.Item.Transport == "tcp" && !p.Finalized && !seen[p.Token] {
			seen[p.Token] = true
			tokens = append(tokens, p.Token)
		}
	}
	for id, p := range c.state.Items {
		if p.Item.Family == f && p.Item.Transport == "tcp" && !p.Finalized && !p.Item.Paused {
			block(p)
			p.ProtocolFenced = true
			p.Item.Paused = true
			p.State = "paused"
			p.PauseReason = PauseReasonProtocolFenced
			c.state.Items[id] = p
		}
	}
	for _, p := range c.state.PendingIntents {
		for _, item := range p.NewItems {
			block(item)
		}
	}
	if len(tokens) == 0 {
		return
	}
	c.state.SnapshotGen++
	for _, tok := range tokens {
		c.state.FencedTokens = addFence(c.state.FencedTokens, tok)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if e := c.backend.FenceTokens(ctx, c.state.InstanceID, tokens, nil); e != nil {
		c.retryFences = append(c.retryFences, tokens...)
	}
	if c.journal != nil {
		if e := c.journal.SaveWithBackup(c.state); e != nil {
			c.checkpointDirty = true
		}
	}
}

// Never renew an unprotected TCP token. A bad family must not join the
// renewal group for the other family or for a sibling UDP resource.
func (c *Coordinator) ensureProtocols(ctx context.Context) map[int]bool {
	if c.protocolMask == 0 && len(c.protocolFailed) == 0 {
		return nil
	}
	families := c.protocolFamilies()
	for f := range c.protocolFailed {
		if !slices.Contains(families, f) {
			delete(c.protocolFailed, f)
		}
	}
	for _, f := range families {
		if c.protocolMask != 0 && c.cap.ActiveVerified && !c.cap.Features.protocolReady(f) {
			c.failProtocol(f)
			continue
		}
		if err := c.configureGuard(ctx, c.protocolMask, []int{f}); err != nil {
			if ctx.Err() == nil {
				c.failProtocol(f)
			} else {
				return map[int]bool{4: true, 6: true}
			}
		} else {
			delete(c.protocolFailed, f)
		}
	}
	return c.protocolFailed
}
