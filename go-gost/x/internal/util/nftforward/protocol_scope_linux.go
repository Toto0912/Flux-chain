//go:build linux

package nftforward

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"github.com/google/nftables"
	"github.com/google/nftables/binaryutil"
	"github.com/google/nftables/expr"
)

const guardName = "fc_proto_guard"

// A foreign conntrack write must provably leave the reserved bits alone.
// v0.3.0 decodes NFTA_CT_SREG as Register=0. Treat that as a write too.
func foreignWriteRisk(es []expr.Any) bool { return reservedBitsRisk(es, true) }
func reservedBitsRisk(es []expr.Any, labels bool) bool {
	for i, e := range es {
		ct, ok := e.(*expr.Ct)
		if !ok || (!ct.SourceRegister && ct.Register != 0) || (ct.Key != expr.CtKeyMARK && ct.Key != expr.CtKeyLABELS) {
			continue
		}
		if !labels && ct.Key == expr.CtKeyLABELS {
			continue
		}
		if i == 0 {
			return true
		}
		switch src := es[i-1].(type) {
		// An immediate write replaces the whole value, including reserved
		// bits that previously held a token or a protocol decision.
		case *expr.Bitwise:
			if i < 2 {
				return true
			}
			from, ok := es[i-2].(*expr.Ct)
			if ok && from.Key == expr.CtKeyMARK && ct.Key == expr.CtKeyMARK && src.SourceRegister == from.Register && len(src.Mask) == 4 && len(src.Xor) == 4 &&
				binaryutil.NativeEndian.Uint32(src.Mask)&DefaultMarkMask == DefaultMarkMask && binaryutil.NativeEndian.Uint32(src.Xor)&DefaultMarkMask == 0 {
				continue
			}
		}
		return true
	}
	return false
}
func checkProtocolEnvironment(c *nftables.Conn, instance string, risk bool) error {
	if risk {
		return fmt.Errorf("flowtable or mark conflict")
	}
	return checkReservedWrites(c, instance, true)
}
func checkReservedWrites(c *nftables.Conn, instance string, labels bool) error {
	chains, err := c.ListChains()
	if err != nil {
		return err
	}
	for _, ch := range chains {
		if ch.Table == nil {
			return fmt.Errorf("unidentified chain")
		}
		if ch.Table.Family == nftables.TableFamilyIPv4 && ch.Table.Name == tableNameForFamily(instance, 4) || ch.Table.Family == nftables.TableFamilyIPv6 && ch.Table.Name == tableNameForFamily(instance, 6) {
			continue
		}
		rs, err := c.GetRules(ch.Table, ch)
		if err != nil {
			return err
		}
		for _, r := range rs {
			if reservedBitsRisk(r.Exprs, labels) {
				return fmt.Errorf("conntrack label/mark reservation conflict")
			}
		}
	}
	return nil
}

// Probe an unattached table. The same match and write expressions used by
// forwarding are exercised, but no synthetic probe hook sees host traffic.
func verifyProtocolCapability(ctx context.Context, fam nftables.TableFamily) (err error) {
	if err = ctx.Err(); err != nil {
		return err
	}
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
	var rnd [12]byte
	if _, e = rand.Read(rnd[:]); e != nil {
		return e
	}
	t := c.AddTable(&nftables.Table{Name: "fc_check_pb_" + hex.EncodeToString(rnd[:]), Family: fam})
	if e = c.AddSet(&nftables.Set{Table: t, Name: setLease, KeyType: nftables.TypeMark}, nil); e != nil {
		return e
	}
	if e = c.Flush(); e != nil {
		return e
	}
	defer func() {
		c.DelTable(t)
		if clean := c.Flush(); clean != nil {
			err = fmt.Errorf("probe cleanup: %w", clean)
		}
	}()
	p := &pbFamily{table: t}
	if e = stageProtocol(c, nl, p, protocolRules(7)); e != nil {
		return e
	}
	ch := c.AddChain(&nftables.Chain{Table: t, Name: guardName})
	ops := protocolEntry(p.next)
	c.AddRule(&nftables.Rule{Table: t, Chain: ch, Exprs: ops})
	if e = c.Flush(); e != nil {
		return e
	}
	return verifyProtocolRules(nl, ch, []expressions{ops})
}
func probeProtocolFeatures(ctx context.Context, conn *nftables.Conn, rep *CapabilityReport) {
	f := &rep.Features
	if e := checkProtocolEnvironment(conn, rep.InstanceID, f.MarkConflict || f.FlowtableRisk); e != nil {
		rep.ProtocolReason = "protocol block: " + e.Error()
		return
	}
	for _, fam := range tableFamilies {
		if fam.id == 4 && !f.IPv4 || fam.id == 6 && !f.IPv6 {
			continue
		}
		if e := verifyProtocolCapability(ctx, fam.nft); e != nil {
			rep.ProtocolReason += fmt.Sprintf("IPv%d: %v ", fam.id, e)
			continue
		}
		if fam.id == 4 {
			f.ProtocolBlockIPv4 = true
		} else {
			f.ProtocolBlockIPv6 = true
		}
	}
}
