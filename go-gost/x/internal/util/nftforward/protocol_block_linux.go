//go:build linux

package nftforward

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"syscall"

	"github.com/google/nftables"
	"github.com/google/nftables/expr"
	"github.com/mdlayher/netlink"
)

const pbSlotA = "fc_proto_v1_a"
const pbSlotB = "fc_proto_v1_b"

var pbOwner = []byte("fluxchain:protocol:v1")

type pbFamily struct {
	table  *nftables.Table
	entry  *nftables.Chain
	active string
	next   string
	remove bool
}

func ownedProtocolChain(c *nftables.Conn, t *nftables.Table, name string) (*nftables.Chain, string, error) {
	ch, err := c.ListChain(t, name)
	// ListChain v0.3.0 stringifies ENOENT rather than wrapping it.
	if err != nil && strings.HasSuffix(err.Error(), ": "+syscall.ENOENT.Error()) {
		return nil, "", nil
	}
	if err != nil {
		return nil, "", err
	}
	rs, err := c.GetRules(t, ch)
	if err != nil {
		return nil, "", err
	}
	if len(rs) == 0 || !bytes.Equal(rs[0].UserData, pbOwner) {
		return nil, "", fmt.Errorf("protocol chain %s: ownership unknown", name)
	}
	if name != guardName {
		if ch.Hooknum != nil {
			return nil, "", fmt.Errorf("protocol slot has hook")
		}
		return ch, "", nil
	}
	if ch.Hooknum == nil || *ch.Hooknum != *nftables.ChainHookForward || ch.Priority == nil || *ch.Priority != -9 || ch.Type != nftables.ChainTypeFilter || ch.Policy == nil || *ch.Policy != nftables.ChainPolicyAccept {
		return nil, "", fmt.Errorf("invalid protocol hook")
	}
	for _, op := range rs[0].Exprs {
		if v, ok := op.(*expr.Verdict); ok && (v.Chain == pbSlotA || v.Chain == pbSlotB) {
			return ch, v.Chain, nil
		}
	}
	return ch, "", nil
}
func removeProtocolSlot(c *nftables.Conn, t *nftables.Table, name string) error {
	ch, _, err := ownedProtocolChain(c, t, name)
	if err != nil || ch == nil {
		return err
	}
	c.FlushChain(ch)
	c.DelChain(ch)
	return c.Flush()
}

// A crash between staging, switching and collecting can leave an
// unreachable slot even when the active policy still matches the file.
func collectProtocolSlots(c *nftables.Conn, t *nftables.Table, keep string) error {
	for _, name := range []string{pbSlotA, pbSlotB} {
		if name != keep {
			if err := removeProtocolSlot(c, t, name); err != nil {
				return err
			}
		}
	}
	return nil
}

func checkProtocolHook(c *nftables.Conn, nl *netlink.Conn, p *pbFamily, rules []expressions) error {
	h, dst, err := ownedProtocolChain(c, p.table, guardName)
	if err != nil {
		return err
	}
	if h == nil || dst == "" {
		return fmt.Errorf("protocol hook missing")
	}
	if err = verifyProtocolRules(nl, h, []expressions{protocolEntry(dst)}); err != nil {
		return err
	}
	slot, _, err := ownedProtocolChain(c, p.table, dst)
	if err != nil {
		return err
	}
	if slot == nil {
		return fmt.Errorf("protocol slot missing")
	}
	return verifyProtocolRules(nl, slot, rules)
}

// Stage an unreachable chain. The first rule and chain are created together so
// interrupted batches always leave a recognizable, safely removable object.
func stageProtocol(c *nftables.Conn, nl *netlink.Conn, p *pbFamily, rules []expressions) error {
	p.next = pbSlotA
	if p.active == pbSlotA {
		p.next = pbSlotB
	}
	if err := removeProtocolSlot(c, p.table, p.next); err != nil {
		return err
	}
	ch := c.AddChain(&nftables.Chain{Name: p.next, Table: p.table})
	for i, ops := range rules {
		c.AddRule(&nftables.Rule{Table: p.table, Chain: ch, Exprs: ops, UserData: pbOwner})
		// Fixed templates, at most eight rules per message group. See budget test.
		if (i+1)%8 == 0 || i+1 == len(rules) {
			if err := c.Flush(); err != nil {
				return err
			}
		}
	}
	return verifyProtocolRules(nl, ch, rules)
}

func switchProtocol(c *nftables.Conn, changes []*pbFamily) error {
	for _, p := range changes {
		h := p.entry
		if h != nil {
			c.FlushChain(h)
		} else {
			h = c.AddChain(&nftables.Chain{Name: guardName, Table: p.table, Hooknum: nftables.ChainHookForward, Priority: nftables.ChainPriorityRef(-9), Type: nftables.ChainTypeFilter})
		}
		if p.remove {
			c.DelChain(h)
			continue
		}
		c.AddRule(&nftables.Rule{Table: p.table, Chain: h, Exprs: protocolEntry(p.next), UserData: pbOwner})
	}
	// Both families switch in a single transaction, never flush between references.
	return c.Flush()
}

func syncProtocol(ctx context.Context, c *nftables.Conn, nl *netlink.Conn, tables []*nftables.Table, mask int, remove bool) error {
	rules := protocolRules(mask)
	var changes []*pbFamily
	for _, t := range tables {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := c.GetSetByName(t, v2MetaSetName); err != nil {
			return fmt.Errorf("protocol table ownership: %w", err)
		}
		h, dst, err := ownedProtocolChain(c, t, guardName)
		if err != nil {
			return err
		}
		p := &pbFamily{table: t, entry: h, active: dst, remove: remove}
		if remove {
			if h != nil {
				changes = append(changes, p)
			}
			continue
		}
		if (mask == 0 && h == nil) || (h != nil && checkProtocolHook(c, nl, p, rules) == nil) {
			if err := collectProtocolSlots(c, t, dst); err != nil {
				return err
			}
			continue
		}
		if err := stageProtocol(c, nl, p, rules); err != nil {
			return err
		}
		changes = append(changes, p)
	}
	if len(changes) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := switchProtocol(c, changes); err != nil {
			return err
		}
		for _, p := range changes {
			if !p.remove {
				if err := checkProtocolHook(c, nl, p, rules); err != nil {
					return err
				}
				if err := collectProtocolSlots(c, p.table, p.next); err != nil {
					return err
				}
			}
		}
	}
	if remove {
		for _, t := range tables {
			if h, _, err := ownedProtocolChain(c, t, guardName); err != nil || h != nil {
				return fmt.Errorf("protocol cleanup not confirmed")
			}
			if err := collectProtocolSlots(c, t, ""); err != nil {
				return err
			}
		}
	}
	return nil
}

// ConfigureProtocol changes only protocol state. Empty families require no
// netlink access (GOST-only nodes or initialization before table recovery).
func (b *LinuxNetlinkBackend) ConfigureProtocol(ctx context.Context, instance string, mask int, families []int) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if mask < 0 || mask > 7 {
		return fmt.Errorf("invalid protocol mask")
	}
	if len(families) > 0 {
		c, e := newConnWithBuf(0)
		if e != nil {
			return e
		}
		defer c.CloseLasting()
		nl, e := rawNetlinkConn(0)
		if e != nil {
			return e
		}
		defer nl.Close()
		var tables []*nftables.Table
		for _, i := range families {
			if i != 4 && i != 6 {
				return fmt.Errorf("invalid family")
			}
			tables = append(tables, &nftables.Table{Name: tableNameForFamily(instance, i), Family: tableFamilies[(i-4)/2].nft})
		}
		if err := syncProtocol(ctx, c, nl, tables, mask, false); err != nil {
			return fmt.Errorf("protocol guard: %w", err)
		}
	}
	b.protocolMask = mask
	return nil
}
