//go:build linux

package nftforward

import (
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/google/nftables"
	"github.com/google/nftables/binaryutil"
	"github.com/mdlayher/netlink"
	"golang.org/x/sys/unix"
)

var rawSetIDSeq uint32 = 0x100000

func nextRawSetID() uint32 {
	return atomic.AddUint32(&rawSetIDSeq, 1)
}

// ObjMapElem pairs a binary set key with a named kernel object (e.g. CounterObj name).
type ObjMapElem struct {
	Key     []byte
	ObjName string
}

func isENOBUFS(err error) bool {
	return errors.Is(err, syscall.ENOBUFS)
}

func isEBUSY(err error) bool {
	return errors.Is(err, syscall.EBUSY)
}

func trySetReadBuffer(size int) nftables.SockOption {
	return func(conn *netlink.Conn) error {
		if conn != nil {
			_ = conn.SetReadBuffer(size)
		}
		return nil
	}
}

func newConnWithBuf(netns int) (*nftables.Conn, error) {
	opts := []nftables.ConnOption{
		nftables.AsLasting(),
		nftables.WithSockOptions(trySetReadBuffer(4 << 20)),
	}
	if netns > 0 {
		opts = append(opts, nftables.WithNetNSFd(netns))
	}
	return nftables.New(opts...)
}

func rawNetlinkConn(netns int) (*netlink.Conn, error) {
	var cfg *netlink.Config
	if netns > 0 {
		cfg = &netlink.Config{NetNS: netns}
	}
	conn, err := netlink.Dial(unix.NETLINK_NETFILTER, cfg)
	if err != nil {
		return nil, err
	}
	_ = conn.SetReadBuffer(4 << 20)
	return conn, nil
}

// decodeVerdictData parses raw NFTA_DATA_VERDICT bytes from google/nftables SetElement.Val.
func decodeVerdictData(raw []byte) (int32, string, error) {
	if len(raw) == 0 {
		return 0, "", errors.New("empty verdict data")
	}
	parseAttrs := func(b []byte) (int32, string, bool, error) {
		ad, err := netlink.NewAttributeDecoder(b)
		if err != nil {
			return 0, "", false, err
		}
		ad.ByteOrder = binary.BigEndian
		var code int32
		var chain string
		var gotCode bool
		for ad.Next() {
			switch ad.Type() {
			case unix.NFTA_VERDICT_CODE:
				code = int32(ad.Uint32())
				gotCode = true
			case unix.NFTA_VERDICT_CHAIN:
				chain = strings.TrimRight(ad.String(), "\x00")
			}
		}
		return code, chain, gotCode, ad.Err()
	}

	code, chain, ok, err := parseAttrs(raw)
	if err != nil {
		return 0, "", err
	}
	if !ok {
		return 0, "", errors.New("verdict code attribute not found")
	}
	return code, chain, nil
}

func nlExtraHeader(fam uint8, resID uint16) []byte {
	b := make([]byte, 4)
	b[0] = fam
	b[1] = 0 // NFNETLINK_V0
	binary.BigEndian.PutUint16(b[2:4], resID)
	return b
}

func rawExecBatch(nl *netlink.Conn, msgs []netlink.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	batch := make([]netlink.Message, 0, len(msgs)+2)
	batch = append(batch, netlink.Message{
		Header: netlink.Header{
			Type:  netlink.HeaderType(unix.NFNL_MSG_BATCH_BEGIN),
			Flags: netlink.Request,
		},
		Data: nlExtraHeader(0, unix.NFNL_SUBSYS_NFTABLES),
	})
	batch = append(batch, msgs...)
	batch = append(batch, netlink.Message{
		Header: netlink.Header{
			Type:  netlink.HeaderType(unix.NFNL_MSG_BATCH_END),
			Flags: netlink.Request,
		},
		Data: nlExtraHeader(0, unix.NFNL_SUBSYS_NFTABLES),
	})

	if err := nl.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return err
	}
	defer nl.SetDeadline(time.Time{})
	sent, err := nl.SendMessages(batch)
	if err != nil {
		return fmt.Errorf("raw SendMessages: %w", err)
	}

	acksNeeded := 0
	pending := make(map[uint32]bool)
	for _, m := range sent {
		if m.Header.Flags&netlink.Acknowledge != 0 {
			acksNeeded++
			pending[m.Header.Sequence] = true
		}
	}
	var errs error
	for acksNeeded > 0 {
		replies, err := nl.Receive()
		if err != nil {
			if isENOBUFS(err) {
				return err
			}
			errs = errors.Join(errs, err)
			break
		}
		acksNeeded -= len(replies)
		for _, r := range replies {
			if !pending[r.Header.Sequence] || r.Header.Type != netlink.Error || len(r.Data) < 4 {
				return fmt.Errorf("unexpected netlink acknowledgement %d", r.Header.Sequence)
			}
			delete(pending, r.Header.Sequence)
			if r.Header.Type == netlink.Error && len(r.Data) >= 4 {
				errno := int32(binary.NativeEndian.Uint32(r.Data[:4]))
				if errno != 0 {
					se := syscall.Errno(-errno)
					if se == syscall.ENOBUFS {
						return se
					}
					errs = errors.Join(errs, se)
				}
			}
		}
	}
	return errs
}

func buildRawAddObjMapMsg(fam nftables.TableFamily, tableName, mapName string, keyType nftables.SetDatatype, concat bool, objType uint32, setID uint32) (netlink.Message, uint32, error) {
	if setID == 0 {
		setID = nextRawSetID()
	}
	flags := uint32(unix.NFT_SET_OBJECT)
	if concat {
		flags |= 0x80 // NFT_SET_CONCAT
	}
	attrs := []netlink.Attribute{
		{Type: unix.NFTA_SET_TABLE, Data: []byte(tableName + "\x00")},
		{Type: unix.NFTA_SET_NAME, Data: []byte(mapName + "\x00")},
		{Type: unix.NFTA_SET_FLAGS, Data: binaryutil.BigEndian.PutUint32(flags)},
		{Type: unix.NFTA_SET_KEY_TYPE, Data: binaryutil.BigEndian.PutUint32(keyTypeNfx(keyType))},
		{Type: unix.NFTA_SET_KEY_LEN, Data: binaryutil.BigEndian.PutUint32(keyType.Bytes)},
		{Type: unix.NFTA_SET_OBJ_TYPE, Data: binaryutil.BigEndian.PutUint32(objType)},
		{Type: unix.NFTA_SET_ID, Data: binaryutil.BigEndian.PutUint32(setID)},
	}
	if concat {
		elems := nftables.ConcatSetTypeElements(keyType)
		var concatDef []byte
		for _, el := range elems {
			valData, err := netlink.MarshalAttributes([]netlink.Attribute{
				{Type: unix.NFTA_DATA_VALUE, Data: binaryutil.BigEndian.PutUint32(el.Bytes)},
			})
			if err != nil {
				return netlink.Message{}, 0, err
			}
			descSize, err := netlink.MarshalAttributes([]netlink.Attribute{
				{Type: unix.NFTA_SET_DESC_SIZE, Data: valData},
			})
			if err != nil {
				return netlink.Message{}, 0, err
			}
			concatDef = append(concatDef, descSize...)
		}
		concatBytes, err := netlink.MarshalAttributes([]netlink.Attribute{
			{Type: unix.NLA_F_NESTED | 2, Data: concatDef}, // NFTA_SET_DESC_CONCAT = 2
		})
		if err != nil {
			return netlink.Message{}, 0, err
		}
		attrs = append(attrs, netlink.Attribute{Type: unix.NLA_F_NESTED | unix.NFTA_SET_DESC, Data: concatBytes})
	}
	data, err := netlink.MarshalAttributes(attrs)
	if err != nil {
		return netlink.Message{}, 0, err
	}
	return netlink.Message{
		Header: netlink.Header{
			Type:  netlink.HeaderType((unix.NFNL_SUBSYS_NFTABLES << 8) | unix.NFT_MSG_NEWSET),
			Flags: netlink.Request | netlink.Acknowledge | netlink.Create,
		},
		Data: append(nlExtraHeader(uint8(fam), 0), data...),
	}, setID, nil
}

// keyTypeNfx extracts the kernel datatype magic via concat or known types.
func keyTypeNfx(dt nftables.SetDatatype) uint32 {
	// nf_tables concatenates the userspace datatype IDs in six-bit groups.
	switch dt.Name {
	case "mark . ct_dir":
		return (19 << 6) | 27
	case "mark":
		return 19
	case "ct_dir":
		return 27
	}
	return 0
}

func buildRawObjMapElemMsgs(fam nftables.TableFamily, tableName, mapName string, add bool, elems []ObjMapElem, maxElemsPerMsg int) ([]netlink.Message, error) {
	if len(elems) == 0 {
		return nil, nil
	}
	if maxElemsPerMsg <= 0 {
		maxElemsPerMsg = 32
	}
	msgType := unix.NFT_MSG_NEWSETELEM
	if !add {
		msgType = unix.NFT_MSG_DELSETELEM
	}
	var msgs []netlink.Message
	for start := 0; start < len(elems); start += maxElemsPerMsg {
		end := start + maxElemsPerMsg
		if end > len(elems) {
			end = len(elems)
		}
		var elemAttrs []netlink.Attribute
		for i, el := range elems[start:end] {
			keyAttr, err := netlink.MarshalAttributes([]netlink.Attribute{
				{Type: unix.NFTA_DATA_VALUE, Data: el.Key},
			})
			if err != nil {
				return nil, err
			}
			itemAttrs := []netlink.Attribute{
				{Type: unix.NFTA_SET_ELEM_KEY | unix.NLA_F_NESTED, Data: keyAttr},
			}
			if add && el.ObjName != "" {
				itemAttrs = append(itemAttrs, netlink.Attribute{
					Type: unix.NFTA_SET_ELEM_OBJREF,
					Data: []byte(el.ObjName + "\x00"),
				})
			}
			encodedItem, err := netlink.MarshalAttributes(itemAttrs)
			if err != nil {
				return nil, err
			}
			elemAttrs = append(elemAttrs, netlink.Attribute{
				Type: uint16(i+1) | unix.NLA_F_NESTED,
				Data: encodedItem,
			})
		}
		listData, err := netlink.MarshalAttributes(elemAttrs)
		if err != nil {
			return nil, err
		}
		msgData, err := netlink.MarshalAttributes([]netlink.Attribute{
			{Type: unix.NFTA_SET_NAME, Data: []byte(mapName + "\x00")},
			{Type: unix.NFTA_SET_TABLE, Data: []byte(tableName + "\x00")},
			{Type: unix.NFTA_SET_ELEM_LIST_ELEMENTS | unix.NLA_F_NESTED, Data: listData},
		})
		if err != nil {
			return nil, err
		}
		msgs = append(msgs, netlink.Message{
			Header: netlink.Header{
				Type:  netlink.HeaderType((unix.NFNL_SUBSYS_NFTABLES << 8) | msgType),
				Flags: netlink.Request | netlink.Acknowledge | netlink.Create,
			},
			Data: append(nlExtraHeader(uint8(fam), 0), msgData...),
		})
	}
	return msgs, nil
}

func rawGetObjMapElems(nl *netlink.Conn, fam nftables.TableFamily, tableName, mapName string) ([]ObjMapElem, error) {
	data, err := netlink.MarshalAttributes([]netlink.Attribute{
		{Type: unix.NFTA_SET_TABLE, Data: []byte(tableName + "\x00")},
		{Type: unix.NFTA_SET_NAME, Data: []byte(mapName + "\x00")},
	})
	if err != nil {
		return nil, err
	}
	req := netlink.Message{
		Header: netlink.Header{
			Type:  netlink.HeaderType((unix.NFNL_SUBSYS_NFTABLES << 8) | unix.NFT_MSG_GETSETELEM),
			Flags: netlink.Request | netlink.Dump,
		},
		Data: append(nlExtraHeader(uint8(fam), 0), data...),
	}
	replies, err := nl.Execute(req)
	if err != nil {
		return nil, err
	}
	var out []ObjMapElem
	for _, msg := range replies {
		if len(msg.Data) < 4 {
			continue
		}
		ad, err := netlink.NewAttributeDecoder(msg.Data[4:])
		if err != nil {
			return nil, err
		}
		ad.ByteOrder = binary.BigEndian
		for ad.Next() {
			if ad.Type() != unix.NFTA_SET_ELEM_LIST_ELEMENTS {
				continue
			}
			elemsAd, err := netlink.NewAttributeDecoder(ad.Bytes())
			if err != nil {
				return nil, err
			}
			elemsAd.ByteOrder = binary.BigEndian
			for elemsAd.Next() {
				itemAd, err := netlink.NewAttributeDecoder(elemsAd.Bytes())
				if err != nil {
					return nil, err
				}
				itemAd.ByteOrder = binary.BigEndian
				var elem ObjMapElem
				for itemAd.Next() {
					switch itemAd.Type() {
					case unix.NFTA_SET_ELEM_KEY:
						keyAd, err := netlink.NewAttributeDecoder(itemAd.Bytes())
						if err != nil {
							return nil, err
						}
						keyAd.ByteOrder = binary.BigEndian
						for keyAd.Next() {
							if keyAd.Type() == unix.NFTA_DATA_VALUE {
								elem.Key = append([]byte(nil), keyAd.Bytes()...)
							}
						}
						if err := keyAd.Err(); err != nil {
							return nil, err
						}
					case unix.NFTA_SET_ELEM_OBJREF:
						elem.ObjName = strings.TrimRight(itemAd.String(), "\x00")
					}
				}
				if err := itemAd.Err(); err != nil {
					return nil, err
				}
				if len(elem.Key) > 0 {
					out = append(out, elem)
				}
			}
			if err := elemsAd.Err(); err != nil {
				return nil, err
			}
		}
		if err := ad.Err(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func buildRawExprAttr(name string, dataAttrs []netlink.Attribute) ([]byte, error) {
	dataBytes, err := netlink.MarshalAttributes(dataAttrs)
	if err != nil {
		return nil, err
	}
	return netlink.MarshalAttributes([]netlink.Attribute{
		{Type: unix.NFTA_EXPR_NAME, Data: []byte(name + "\x00")},
		{Type: unix.NLA_F_NESTED | unix.NFTA_EXPR_DATA, Data: dataBytes},
	})
}

func buildRawObjRefMapRuleMsg(fam nftables.TableFamily, tableName, chainName string, markMask uint32, mapName string, mapID uint32) (netlink.Message, error) {
	// 1. ct load mark => reg 1
	e1, err := buildRawExprAttr("ct", []netlink.Attribute{
		{Type: unix.NFTA_CT_KEY, Data: binaryutil.BigEndian.PutUint32(unix.NFT_CT_MARK)},
		{Type: unix.NFTA_CT_DREG, Data: binaryutil.BigEndian.PutUint32(unix.NFT_REG_1)},
	})
	if err != nil {
		return netlink.Message{}, err
	}
	// 2. bitwise reg 1 = (reg 1 & markMask) ^ 0
	maskVal, _ := netlink.MarshalAttributes([]netlink.Attribute{{Type: unix.NFTA_DATA_VALUE, Data: binaryutil.NativeEndian.PutUint32(markMask)}})
	xorVal, _ := netlink.MarshalAttributes([]netlink.Attribute{{Type: unix.NFTA_DATA_VALUE, Data: binaryutil.NativeEndian.PutUint32(0)}})
	e2, err := buildRawExprAttr("bitwise", []netlink.Attribute{
		{Type: unix.NFTA_BITWISE_SREG, Data: binaryutil.BigEndian.PutUint32(unix.NFT_REG_1)},
		{Type: unix.NFTA_BITWISE_DREG, Data: binaryutil.BigEndian.PutUint32(unix.NFT_REG_1)},
		{Type: unix.NFTA_BITWISE_LEN, Data: binaryutil.BigEndian.PutUint32(4)},
		{Type: unix.NLA_F_NESTED | unix.NFTA_BITWISE_MASK, Data: maskVal},
		{Type: unix.NLA_F_NESTED | unix.NFTA_BITWISE_XOR, Data: xorVal},
	})
	if err != nil {
		return netlink.Message{}, err
	}
	// 3. cmp reg 1 != 0
	cmpVal, _ := netlink.MarshalAttributes([]netlink.Attribute{{Type: unix.NFTA_DATA_VALUE, Data: binaryutil.NativeEndian.PutUint32(0)}})
	e3, err := buildRawExprAttr("cmp", []netlink.Attribute{
		{Type: unix.NFTA_CMP_SREG, Data: binaryutil.BigEndian.PutUint32(unix.NFT_REG_1)},
		{Type: unix.NFTA_CMP_OP, Data: binaryutil.BigEndian.PutUint32(unix.NFT_CMP_NEQ)},
		{Type: unix.NLA_F_NESTED | unix.NFTA_CMP_DATA, Data: cmpVal},
	})
	if err != nil {
		return netlink.Message{}, err
	}
	// 4. ct load direction => reg 9 (NFT_REG32_01)
	e4, err := buildRawExprAttr("ct", []netlink.Attribute{
		{Type: unix.NFTA_CT_KEY, Data: binaryutil.BigEndian.PutUint32(unix.NFT_CT_DIRECTION)},
		{Type: unix.NFTA_CT_DREG, Data: binaryutil.BigEndian.PutUint32(unix.NFT_REG32_01)},
	})
	if err != nil {
		return netlink.Message{}, err
	}
	// 5. objref sreg 1 set <mapName>
	objAttrs := []netlink.Attribute{
		{Type: unix.NFTA_OBJREF_SET_SREG, Data: binaryutil.BigEndian.PutUint32(unix.NFT_REG_1)},
		{Type: unix.NFTA_OBJREF_SET_NAME, Data: []byte(mapName + "\x00")},
	}
	if mapID != 0 {
		objAttrs = append(objAttrs, netlink.Attribute{
			Type: unix.NFTA_OBJREF_SET_ID,
			Data: binaryutil.BigEndian.PutUint32(mapID),
		})
	}
	e5, err := buildRawExprAttr("objref", objAttrs)
	if err != nil {
		return netlink.Message{}, err
	}

	exprList, err := netlink.MarshalAttributes([]netlink.Attribute{
		{Type: unix.NFTA_LIST_ELEM | unix.NLA_F_NESTED, Data: e1},
		{Type: unix.NFTA_LIST_ELEM | unix.NLA_F_NESTED, Data: e2},
		{Type: unix.NFTA_LIST_ELEM | unix.NLA_F_NESTED, Data: e3},
		{Type: unix.NFTA_LIST_ELEM | unix.NLA_F_NESTED, Data: e4},
		{Type: unix.NFTA_LIST_ELEM | unix.NLA_F_NESTED, Data: e5},
	})
	if err != nil {
		return netlink.Message{}, err
	}
	ruleData, err := netlink.MarshalAttributes([]netlink.Attribute{
		{Type: unix.NFTA_RULE_TABLE, Data: []byte(tableName + "\x00")},
		{Type: unix.NFTA_RULE_CHAIN, Data: []byte(chainName + "\x00")},
		{Type: unix.NFTA_RULE_EXPRESSIONS | unix.NLA_F_NESTED, Data: exprList},
	})
	if err != nil {
		return netlink.Message{}, err
	}
	return netlink.Message{
		Header: netlink.Header{
			Type:  netlink.HeaderType((unix.NFNL_SUBSYS_NFTABLES << 8) | unix.NFT_MSG_NEWRULE),
			Flags: netlink.Request | netlink.Acknowledge | netlink.Create | netlink.Append,
		},
		Data: append(nlExtraHeader(uint8(fam), 0), ruleData...),
	}, nil
}
