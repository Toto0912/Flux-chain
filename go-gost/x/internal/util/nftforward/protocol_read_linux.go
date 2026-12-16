//go:build linux

package nftforward

import (
	"bytes"
	"fmt"

	"github.com/google/nftables"
	"github.com/google/nftables/expr"
	"github.com/mdlayher/netlink"
	"golang.org/x/sys/unix"
)

// GetRules in v0.3 omits NFTA_CT_SREG and skips unknown expressions.
// Compare the actual ordered netlink programs, including label writes.
func verifyProtocolRules(nl *netlink.Conn, ch *nftables.Chain, want []expressions) error {
	names, e := netlink.MarshalAttributes([]netlink.Attribute{
		{Type: unix.NFTA_RULE_TABLE, Data: []byte(ch.Table.Name + "\x00")},
		{Type: unix.NFTA_RULE_CHAIN, Data: []byte(ch.Name + "\x00")},
	})
	if e != nil {
		return e
	}
	fam := byte(ch.Table.Family)
	msgs, e := nl.Execute(netlink.Message{Header: netlink.Header{Type: netlink.HeaderType(unix.NFNL_SUBSYS_NFTABLES<<8 | unix.NFT_MSG_GETRULE), Flags: netlink.Request | netlink.Dump}, Data: append(nlExtraHeader(fam, 0), names...)})
	if e != nil {
		return e
	}
	if len(msgs) != len(want) {
		return fmt.Errorf("protocol rule count mismatch on %s", ch.Name)
	}
	for i, msg := range msgs {
		if len(msg.Data) < 4 || msg.Data[0] != fam {
			return fmt.Errorf("invalid protocol readback")
		}
		attrs, e := netlink.NewAttributeDecoder(msg.Data[4:])
		if e != nil {
			return e
		}
		var list []netlink.Attribute
		for attrs.Next() {
			if attrs.Type() == unix.NFTA_RULE_EXPRESSIONS {
				list, e = netlink.UnmarshalAttributes(attrs.Bytes())
				if e != nil {
					return e
				}
			}
		}
		if attrs.Err() != nil || len(list) != len(want[i]) {
			return fmt.Errorf("protocol expression count mismatch on %s/%d", ch.Name, i)
		}
		for j, op := range want[i] {
			encoded, e := expr.Marshal(fam, op)
			if e != nil {
				return e
			}
			if !sameProtocolExpr(encoded, list[j].Data) {
				return fmt.Errorf("protocol expression mismatch on %s/%d/%d (%T)", ch.Name, i, j, op)
			}
		}
	}
	return nil
}

// Netlink attribute order and nested flag encoding can differ on dump.
func sameProtocolExpr(a, b []byte) bool {
	parse := func(raw []byte) (string, map[uint16][]byte) {
		d, err := netlink.NewAttributeDecoder(raw)
		if err != nil {
			return "", nil
		}
		var name string
		var data []byte
		for d.Next() {
			switch d.Type() {
			case unix.NFTA_EXPR_NAME:
				name = d.String()
			case unix.NFTA_EXPR_DATA:
				data = d.Bytes()
			}
		}
		if d.Err() != nil || data == nil {
			return "", nil
		}
		f, err := netlink.NewAttributeDecoder(data)
		if err != nil {
			return "", nil
		}
		out := map[uint16][]byte{}
		for f.Next() {
			k, v := f.Type(), f.Bytes()
			if name == "lookup" && k == unix.NFTA_LOOKUP_SET_ID {
				continue
			}
			if (name == "lookup" && k == unix.NFTA_LOOKUP_FLAGS || name == "bitwise" && k == 6 /* NFTA_BITWISE_OP */) && bytes.Equal(v, []byte{0, 0, 0, 0}) {
				continue
			}
			if name == "immediate" && k == unix.NFTA_IMMEDIATE_DATA {
				nested, err := netlink.UnmarshalAttributes(v)
				if err != nil || len(nested) != 1 {
					return "", nil
				}
				nested[0].Type &^= unix.NLA_F_NESTED
				v, err = netlink.MarshalAttributes(nested)
				if err != nil {
					return "", nil
				}
			}
			out[k] = v
		}
		if f.Err() != nil {
			return "", nil
		}
		return name, out
	}
	an, x := parse(a)
	bn, y := parse(b)
	if an == "" || an != bn || len(x) != len(y) {
		return false
	}
	for k, v := range x {
		if !bytes.Equal(v, y[k]) {
			return false
		}
	}
	return true
}
