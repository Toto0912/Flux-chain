// Package engine compiles a confirmed owner configuration into node-local
// nftables objects. It has no dependency on HTTP or live network connections.
package engine

import "github.com/Toto0912/Flux-chain/shared/protocol/outbound"

import (
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strings"

	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

type Targets struct {
	Family int
	Domain bool
	Items  []nft.TargetSpec
}

func Usable(a netip.Addr) bool {
	if !a.IsGlobalUnicast() || a.Is4In6() || a.Zone() != "" {
		return false
	}
	return !a.Is4() || a.As4()[0] != 0 && a.As4()[0] != 255
}
func Family(ip string) int {
	a, e := netip.ParseAddr(strings.Trim(strings.TrimSpace(ip), "[]"))
	if e != nil || a.Zone() != "" {
		return 0
	}
	if a.Unmap().Is4() {
		return 4
	}
	return 6
}
func Parse(addresses []string, forced int) (Targets, error) {
	t := Targets{Family: forced}
	if len(addresses) < 1 || len(addresses) > 256 || forced != 0 && forced != 4 && forced != 6 {
		return t, errors.New("INVALID_PLAN: 请检查目标数量和地址族")
	}
	seen := map[string]bool{}
	dupe := false
	for i, addr := range addresses {
		h, p := route.Split(addr)
		if h == "" || p < 1 || p > 65535 {
			return t, errors.New("INVALID_PLAN: 请检查目标地址与端口")
		}
		item := nft.TargetSpec{TargetID: fmt.Sprint("T", i+1), Priority: i + 1, Port: p, Host: h}
		if a, e := netip.ParseAddr(h); e == nil {
			a = a.Unmap()
			if !Usable(a) {
				return t, errors.New("POLICY_CONFLICT: 目标地址属于受限或保留地址")
			}
			f := Family(h)
			if t.Family != 0 && t.Family != f {
				return t, errors.New("FAMILY_MISMATCH: 目标与监听地址族不兼容")
			}
			t.Family = f
			item.IP = a.String()
		} else {
			item.Host = nft.DomainName(h)
			if item.Host == "" {
				return t, errors.New("INVALID_PLAN: 目标域名无效或受限")
			}
			t.Domain = true
		}
		key := route.Key(addr)
		dupe = dupe || seen[key]
		seen[key] = true
		t.Items = append(t.Items, item)
	}
	if dupe && t.Domain {
		return t, errors.New("INVALID_PLAN: 请合并重复的目标地址和端口")
	}
	if t.Family == 0 {
		t.Family = 4
	}
	return t, nil
}

type Binding struct{ Listen, SNAT string }
type Group map[int64][]nft.PlanItem
type Ports map[int64][]int
type Stamp struct {
	Rev, Epoch, Meter int64
	Op, Binding       string
	Paused            bool
	Lease             int
}

func (s Stamp) stamp(it *nft.PlanItem) {
	it.Engine = "nftables"
	it.Generation = s.Rev
	it.Paused = s.Paused
	it.LeaseSeconds = s.Lease
	if it.Billing != "diagnostic" {
		it.MeterEpoch = s.Meter
		it.BindingID = s.Binding
	}
}

type Ordinary struct {
	TargetPolicy             *outbound.Policy
	ID, Node                 int64
	Port                     int
	Name, Strategy, TCP, UDP string
	Targets                  Targets
	Health                   *nft.ForwardTargetHealthConfig
	Echo                     int
}

func (o Ordinary) Compile(s Stamp) Group {
	out := Group{}
	for _, proto := range []string{"tcp", "udp"} {
		ip := o.TCP
		if proto == "udp" {
			ip = o.UDP
		}
		it := nft.PlanItem{ResourceID: fmt.Sprintf("fwd-%d-%s-g%d", o.ID, proto, s.Rev), OwnerKind: "forward", OwnerID: o.ID, Role: "forward", Family: o.Targets.Family, Transport: proto, Listen: nft.EndpointAddr{IP: ip, Port: o.Port}, Targets: o.Targets.Items, TargetHealth: o.Health, TargetPolicy: o.TargetPolicy, Strategy: o.Strategy, Billing: "account", ServiceName: o.Name + "_" + proto}
		if o.Targets.Domain {
			it.DomainEchoPort = o.Echo
		}
		s.stamp(&it)
		out[o.Node] = append(out[o.Node], it)
	}
	return out
}
func ResourceID(id, rev int64, key, proto string) string {
	prefix := fmt.Sprint("ch-", id, "-")
	suffix := fmt.Sprintf("-%s-g%d", proto, rev)
	if len(prefix)+len(key)+len(suffix) > 128 {
		key = "h1-" + route.Hash(key)
	}
	return prefix + key + suffix
}
func capacity(l route.Definition) (int, int, int, error) {
	width := 1
	if l.Multi() && l.Strategy == "latency" {
		width = len(l.Targets)
	}
	paths, total := 1, 0
	for j := len(l.Groups) - 1; j >= 0; j-- {
		if len(l.Groups[j].NodeIDs) == 0 || paths > 256/len(l.Groups[j].NodeIDs) {
			return 0, 0, 0, errors.New("候选路径数超过 nftables 单链上限 256 条")
		}
		if paths*width > 128 {
			return 0, 0, 0, errors.New("单节点双协议回执超过 256 条，请减少候选或目标")
		}
		paths *= len(l.Groups[j].NodeIDs)
		total += paths
		if total*width > 1024 {
			return 0, 0, 0, errors.New("独立目标后缀总数超过 1024")
		}
	}
	return paths, total, width, nil
}
func Costs(d route.Definition) (business, probes int, err error) {
	if d.Protocol != "udp" {
		return 0, 0, errors.New("全链路 nftables 仅支持原生 UDP 节点链路（含配套 TCP 业务）")
	}
	if d.Mode == "udp_stun" && d.Strategy == "latency" && d.Multi() {
		return 0, 0, errors.New("多目标最低延迟需要 TCP 建连或 UDP 回显探测")
	}
	_, n, width, e := capacity(d)
	return 1 + n*width, n, e
}

type Chain struct {
	Layout   route.Layout
	Targets  Targets
	Bindings map[int64]Binding
	EchoKey  string
}

func hopPort(e *route.Endpoint, t int) int {
	if t == 0 {
		return e.Port
	}
	return e.TargetPorts[t]
}
func (c Chain) Compile(s Stamp, index int, target string) (Group, Ports, error) {
	l := c.Layout
	fail := func(msg string) (Group, Ports, error) { return nil, nil, errors.New(msg) }
	count, total, width, err := capacity(l.Definition)
	if err != nil {
		return nil, nil, err
	}
	if !l.NFT || l.Protocol != "udp" || len(l.Paths) != count || index < 0 || index >= count || len(l.Endpoints) != total || len(c.Targets.Items) != len(l.Targets) {
		return fail("链路配置与端点清单不匹配")
	}
	ports := Ports{l.Entry: {l.Port}}
	peers := map[string][]string{}
	invalid := "已确认的转发链端口清单与配置不符"
	for _, id := range l.Members() {
		b, ok := c.Bindings[id]
		if !ok || Family(l.Host(id)) != c.Targets.Family || Family(b.Listen) != c.Targets.Family || Family(b.SNAT) != c.Targets.Family {
			return fail("缺少已核实的链路监听与出口源地址")
		}
	}
	for i, p := range l.Paths {
		ids := route.Combination(l.Groups, i)
		if !slices.Equal(p.IDs(), ids) {
			return fail(invalid)
		}
		upstream := l.Entry
		for j, h := range p.Hops {
			ep := l.Find(h)
			if ep == nil || ep.ID != h.ID || ep.Port != h.Port || ep.Key != route.Suffix(ids[j:]) || !slices.Equal(ep.Nodes, ids[j:]) || ep.Probe <= 0 || ep.Name != fmt.Sprintf("fcx_%d_%s", l.ID, route.Hash(ep.Key)) || ep.UDP != ep.Name+"_udp" || route.HostKey(h.Host) != route.HostKey(l.Host(h.ID)) {
				return fail(invalid)
			}
			if width > 1 && (len(ep.TargetPorts) != width || ep.TargetPorts[0] != ep.Port) || width == 1 && len(ep.TargetPorts) != 0 {
				return fail(invalid)
			}
			address := route.HostKey(l.Host(upstream))
			if !slices.Contains(peers[ep.Key], address) {
				peers[ep.Key] = append(peers[ep.Key], address)
			}
			upstream = h.ID
		}
	}
	out := Group{}
	base := func(node int64, role, key, name, transport string, port int) nft.PlanItem {
		b := c.Bindings[node]
		src := b.Listen
		billing := "diagnostic"
		if role == "exit" {
			src = b.SNAT
		}
		if role == "entry" {
			billing = "chain"
		}
		it := nft.PlanItem{ResourceID: ResourceID(l.ID, s.Rev, key, transport), OwnerKind: "chain", OwnerID: l.ID, Role: role, Family: c.Targets.Family, Transport: transport, Listen: nft.EndpointAddr{IP: b.Listen, Port: port}, Billing: billing, SNAT: src, ServiceName: name}
		s.stamp(&it)
		return it
	}
	first := l.Paths[index].Hops[0]
	pin := 0
	if width > 1 {
		pin = l.Target(target)
		if target == "" {
			pin = 0
		}
		if pin < 0 {
			return fail("确认目标已被移除")
		}
	}
	protocols := []string{"tcp", "udp"}
	for _, proto := range protocols {
		it := base(l.Entry, "entry", "entry", l.EntryName()+"_"+proto, proto, l.Port)
		it.Next = &nft.EndpointAddr{IP: route.HostKey(first.Host), Port: l.TargetPort(first, pin)}
		out[l.Entry] = append(out[l.Entry], it)
	}
	var health *nft.ForwardTargetHealthConfig
	if width == 1 && l.Multi() {
		health = l.TargetHealth(!l.UDP(), c.EchoKey)
	}
	for _, ep := range l.Endpoints {
		node := ep.ID
		if len(peers[ep.Key]) == 0 {
			return fail("INVALID_PLAN: 中转和出口必须指定上游节点")
		}
		next := l.Next(ep)
		role := "relay"
		if next == nil {
			if len(ep.Nodes) != 1 {
				return fail(invalid)
			}
			role = "exit"
			if c.Targets.Domain && l.Mode == "udp_echo" {
				ep.DomainEcho = l.Echo
			}
		}
		ports[node] = append(ports[node], ep.Port, ep.Probe)
		if width > 1 {
			ports[node] = append(ports[node], ep.TargetPorts[1:]...)
		}
		for _, proto := range protocols {
			for t := 0; t < width; t++ {
				key := ep.Key
				if t > 0 {
					key += fmt.Sprint("_t", t+1)
				}
				name := fmt.Sprintf("fcx_%d_%s", l.ID, route.Hash(key))
				if proto == "udp" {
					name += "_udp"
				}
				it := base(node, role, key, name, proto, hopPort(ep, t))
				it.AllowedPeers = peers[ep.Key]
				if t == 0 && !l.UDP() && proto == "tcp" {
					it.ProbePort = ep.Probe
				}
				if next != nil {
					it.Next = &nft.EndpointAddr{IP: route.HostKey(l.Host(next.ID)), Port: hopPort(next, t)}
				} else {
					it.Targets = c.Targets.Items
					it.Strategy = l.Strategy
					if width > 1 {
						it.Targets = it.Targets[t : t+1]
						it.Strategy = "fifo"
					} else {
						it.TargetHealth = health
					}
					if c.Targets.Domain {
						it.DomainBase = ep.Name
						it.DomainEchoPort = ep.DomainEcho
					}
				}
				out[node] = append(out[node], it)
			}
		}
	}
	return out, ports, nil
}
