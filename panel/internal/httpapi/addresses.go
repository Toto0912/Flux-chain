package httpapi

import (
	"context"
	"net/netip"
	"slices"
	"strconv"
	"strings"

	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func usable(a netip.Addr) bool { return engine.Usable(a) }
func private4(a netip.Addr) bool {
	return a.Is4() && (a.IsPrivate() || netip.MustParsePrefix("100.64.0.0/10").Contains(a))
}

type chainBind = engine.Binding

// The public peer, local binding and last-hop SNAT are three independent
// addresses. A configured egress must never become an upstream allow-list.
func binding(n Row, addresses []string, exit bool) (chainBind, error) {
	name := n.S("name")
	server, ok := parseIP(n.S("server_ip"))
	if !ok || !usable(server) {
		return chainBind{}, reject("节点「%s」需要有效的转发 IP", name)
	}
	local := map[netip.Addr]bool{}
	for _, s := range addresses {
		if a, valid := parseIP(s); valid && a.Is4() == server.Is4() && usable(a) {
			local[a] = true
		}
	}
	if len(local) == 0 {
		return chainBind{}, reject("节点「%s」未上报当前网卡地址，请复检", name)
	}
	selected := server
	if override := input(n, "nft_local_ip"); override != "" {
		selected, ok = parseIP(override)
		if !ok || !local[selected] {
			return chainBind{}, reject("节点「%s」的本机 IP 不在当前同族网卡上", name)
		}
		if local[server] && selected != server {
			return chainBind{}, reject("节点「%s」的转发 IP 已在本机网卡上，请将本机 IP 恢复自动", name)
		}
	} else if !local[server] {
		if len(local) == 1 && server.Is4() && !private4(server) {
			for a := range local {
				if private4(a) {
					selected = a
				}
			}
		}
		if !local[selected] {
			return chainBind{}, reject("节点「%s」无法唯一确定转发 IP 的映射，请指定转发链本机 IP", name)
		}
	}
	pair := chainBind{Listen: selected.String(), SNAT: selected.String()}
	if exit && input(n, "nft_exit_ip") != "" {
		snat, ok := parseIP(n.S("nft_exit_ip"))
		if !ok || !local[snat] {
			return chainBind{}, reject("节点「%s」的出口源 IP 不在当前同族网卡上", name)
		}
		pair.SNAT = snat.String()
	}
	return pair, nil
}

type hop struct {
	NodeIDs []int64 `json:"nodeIds"`
}

func hops(r Row) []hop {
	var h []hop
	_ = wire.Decode([]byte(r.S("hops_json")), &h)
	return h
}
func touches(chain Row, node int64, exitOnly bool) bool {
	if !exitOnly && chain.I("in_node_id") == node {
		return true
	}
	hs := hops(chain)
	for i, h := range hs {
		if (!exitOnly || i == len(hs)-1) && slices.Contains(h.NodeIDs, node) {
			return true
		}
	}
	return false
}

type occupied map[int64]map[int64]bool

func (u occupied) add(id, port int64) {
	if id <= 0 || port < 1 || port > 65535 {
		return
	}
	if u[id] == nil {
		u[id] = map[int64]bool{}
	}
	u[id][port] = true
}
func (u occupied) endpoints(s string) {
	var ports Row
	if wire.Decode([]byte(s), &ports) != nil {
		return
	}
	for key, value := range ports {
		switch key {
		case "retiredPorts":
			var retired map[string][]Row
			_ = wire.Convert(value, &retired)
			for n, list := range retired {
				for _, r := range list {
					if r.I("expiresAt") > millis() {
						u.add(store.Int(n), r.I("port"))
					}
				}
			}
		case "endpoints":
			var items []Row
			_ = wire.Convert(value, &items)
			for _, ep := range items {
				id := ep.I("nodeId")
				u.add(id, ep.I("port"))
				u.add(id, ep.I("stunPort"))
				if p, ok := ep["probe"].(map[string]any); ok {
					u.add(id, Row(p).I("port"))
				}
				var list []int64
				_ = wire.Convert(ep["targetPorts"], &list)
				for _, p := range list {
					u.add(id, p)
				}
			}
		default:
			if id, err := strconv.ParseInt(key, 10, 64); err == nil {
				u.add(id, store.Int(value))
			}
		}
	}
}
func ports(ctx context.Context, q store.Queryer, kind string, exclude int64) (occupied, error) {
	out := occupied{}
	fs, e := store.Rows(ctx, q, "SELECT f.id,f.in_port,f.out_port,t.in_node_id,t.out_node_id FROM forward f JOIN tunnel t ON t.id=f.tunnel_id")
	if e != nil {
		return nil, e
	}
	for _, f := range fs {
		if kind == "forward" && f.I("id") == exclude {
			continue
		}
		out.add(f.I("in_node_id"), f.I("in_port"))
		out.add(f.I("out_node_id"), f.I("out_port"))
	}
	cs, e := store.Rows(ctx, q, "SELECT id,in_node_id,in_port,endpoint_ports_json FROM forward_chain")
	if e != nil {
		return nil, e
	}
	for _, r := range cs {
		if kind == "chain" && r.I("id") == exclude {
			continue
		}
		out.add(r.I("in_node_id"), r.I("in_port"))
		out.endpoints(r.S("endpoint_ports_json"))
	}
	rs, e := store.Rows(ctx, q, "SELECT node_id,port,owner_kind,owner_id,phase FROM node_port_reservation")
	if e != nil {
		return nil, e
	}
	for _, r := range rs {
		if r.S("owner_kind") == kind && r.I("owner_id") == exclude && !strings.EqualFold(r.S("phase"), "draining") {
			continue
		}
		out.add(r.I("node_id"), r.I("port"))
	}
	return out, nil
}

// A switch can finish before its old sockets and counters have been
// retired. Only explain this reservation to its own rule.
func portConflict(ctx context.Context, q store.Queryer, kind string, owner, node, port int64, fallback error) error {
	if owner > 0 {
		pending, err := exists(ctx, q, "SELECT 1 FROM node_port_reservation WHERE owner_kind=? AND owner_id=? AND node_id=? AND port=? AND phase='DRAINING'", kind, owner, node, port)
		if err != nil {
			return err
		}
		if pending {
			return reject("端口 %d 仍在清理本规则的旧连接，请稍后重试", port)
		}
	}
	return fallback
}

func (u occupied) first(node Row) int64 {
	id := node.I("id")
	for p := node.I("port_sta"); p <= node.I("port_end"); p++ {
		if !u[id][p] {
			u.add(id, p)
			return p
		}
	}
	return 0
}
