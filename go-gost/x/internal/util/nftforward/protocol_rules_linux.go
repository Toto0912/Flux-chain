//go:build linux

package nftforward

import (
	"github.com/google/nftables/binaryutil"
	"github.com/google/nftables/expr"
	"golang.org/x/sys/unix"
)

const (
	// Linux nf_tables.h NFT_PAYLOAD_INNER_HEADER (not named in google/nftables v0.3).
	tcpDataBase expr.PayloadBase = 3
	// Well-known, append-only conntrack label reservation. See deployment requirements.
	pbRegistered byte = 1 << 5
	pbPassed     byte = 1 << 6
	pbDenied     byte = 1 << 7
)

type expressions = []expr.Any

func pbCmp(op expr.CmpOp, v ...byte) expr.Any { return &expr.Cmp{Register: 1, Op: op, Data: v} }
func pbData(offset, n uint32) expr.Any {
	return &expr.Payload{Base: tcpDataBase, DestRegister: 1, Offset: offset, Len: n}
}
func pbMask(mask []byte) expr.Any {
	return &expr.Bitwise{SourceRegister: 1, DestRegister: 1, Len: uint32(len(mask)), Mask: mask, Xor: make([]byte, len(mask))}
}
func pbLabel(bits byte) []byte {
	b := make([]byte, 16)
	copy(b[12:], binaryutil.NativeEndian.PutUint32(uint32(bits)<<24))
	return b
}
func pbHas(bits byte, op expr.CmpOp) expressions {
	return expressions{&expr.Ct{Key: expr.CtKeyLABELS, Register: 1}, pbMask(pbLabel(bits)), pbCmp(op, pbLabel(bits)...)}
}
func pbSet(bits byte) expressions {
	return expressions{&expr.Immediate{Register: 1, Data: pbLabel(bits)}, &expr.Ct{Key: expr.CtKeyLABELS, Register: 1, SourceRegister: true}}
}
func protocolEntry(dst string) expressions {
	// IPS_DST_NAT and IPS_CONFIRMED are nf_conntrack_common.h status bits, not ct states.
	dnat := binaryutil.NativeEndian.PutUint32(1 << 5)
	x := expressions{&expr.Meta{Key: expr.MetaKeyL4PROTO, Register: 1}, pbCmp(expr.CmpOpEq, unix.IPPROTO_TCP),
		&expr.Ct{Key: expr.CtKeyDIRECTION, Register: 1}, pbCmp(expr.CmpOpEq, 0),
		&expr.Ct{Key: expr.CtKeySTATUS, Register: 1}, pbMask(dnat), pbCmp(expr.CmpOpEq, dnat...)}
	x = append(x, markMaskExprs()...)
	return append(x, pbCmp(expr.CmpOpNeq, 0, 0, 0, 0), &expr.Lookup{SourceRegister: 1, SetName: setLease}, &expr.Verdict{Kind: expr.VerdictGoto, Chain: dst})
}
func protocolRules(mask int) []expressions {
	const eq = expr.CmpOpEq
	drop, ret := &expr.Verdict{Kind: expr.VerdictDrop}, &expr.Verdict{Kind: expr.VerdictReturn}
	rules := []expressions{
		append(pbHas(pbDenied, eq), pbData(0, 1), drop),
		append(pbHas(pbPassed, eq), ret),
	}
	if mask != 0 {
		syn := func() expressions {
			return expressions{
				&expr.Ct{Key: expr.CtKeySTATUS, Register: 1}, pbMask(binaryutil.NativeEndian.PutUint32(1 << 3)), pbCmp(eq, 0, 0, 0, 0),
				&expr.Payload{Base: expr.PayloadBaseTransportHeader, DestRegister: 1, Offset: 13, Len: 1}, pbMask([]byte{0x12}), pbCmp(eq, 2),
			}
		}
		rules = append(rules, append(syn(), pbSet(pbRegistered)...), append(append(syn(), pbHas(pbRegistered, expr.CmpOpNeq)...), drop))
	}
	rules = append(rules, append(pbHas(pbRegistered, expr.CmpOpNeq), ret))
	block := func(x ...expr.Any) { rules = append(rules, append(append(x, pbSet(pbDenied)...), drop)) }
	if mask&1 != 0 {
		for _, m := range []string{"GET ", "POST ", "PUT ", "DELETE ", "HEAD ", "OPTIONS ", "PATCH ", "CONNECT "} {
			block(pbData(0, uint32(len(m))), pbCmp(eq, []byte(m)...))
		}
	}
	if mask&2 != 0 {
		block(pbData(0, 2), pbCmp(eq, 0x16, 3), pbData(2, 1), pbCmp(expr.CmpOpGte, 1), pbCmp(expr.CmpOpLte, 4),
			pbData(3, 2), pbCmp(expr.CmpOpGte, 0, 4), pbCmp(expr.CmpOpLte, 0x48, 0), pbData(5, 1), pbCmp(eq, 1))
	}
	if mask&4 != 0 {
		for _, cmd := range []byte{1, 2} {
			block(pbData(0, 2), pbCmp(eq, 4, cmd), pbData(6, 1))
		}
		for i := byte(1); i <= 4; i++ {
			for _, method := range []byte{0, 2} {
				block(pbData(0, 1), pbCmp(eq, 5), pbData(1, 1), pbCmp(expr.CmpOpGte, i), pbData(uint32(i+1), 1), pbCmp(eq, method))
			}
		}
	}
	// A payload load breaks only its rule on empty ACKs; never classify these packets.
	rules = append(rules, append(expressions{pbData(0, 1)}, pbSet(pbPassed)...),
		append(append(expressions{pbData(0, 1)}, pbHas(pbPassed, expr.CmpOpNeq)...), drop),
		append(pbHas(pbDenied, eq), pbData(0, 1), drop))
	return rules
}
