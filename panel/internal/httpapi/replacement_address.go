package httpapi

import (
	"net"
	"slices"
	"strings"

	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
)

// A public address behind NAT and a DNS name need not appear on an
// interface. Only require local addresses which were actually local on
// the old host, or which the original publication bound explicitly.
func replacementAddresses(node Row) permission.NodeAddresses {
	return permission.NodeAddresses{Entry: node.S("ip"), Peer: node.S("server_ip"), Local: node.S("nft_local_ip"), Exit: node.S("nft_exit_ip")}
}

func containsIP(local []string, value string) bool {
	ip, ok := parseIP(value)
	return ok && slices.ContainsFunc(local, func(s string) bool { v, ok := parseIP(s); return ok && v == ip })
}

func directAddresses(a permission.NodeAddresses, local []string) []string {
	var out []string
	for _, addr := range append(strings.Split(a.Entry, ","), a.Peer) {
		if containsIP(local, addr) {
			ip, _ := parseIP(addr)
			out = append(out, ip.String())
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// Check the replacement before allowing any of its rules to start. The
// regular deployment still verifies all peers, roles and protocol settings.
func checkReplacementHost(node Row, p permission.ModePlan, live capability) error {
	host := p.Replacement
	if host.Addresses != replacementAddresses(node) {
		return reject("登记的业务地址已变化，请先恢复原节点的地址配置")
	}
	for _, addr := range host.Direct {
		if !containsIP(live.LocalAddresses, addr) {
			return reject("新机网卡缺少原业务 IP %s，请迁移原地址并复检节点", addr)
		}
	}
	for _, rule := range p.Rules {
		for _, member := range rule.Nodes {
			if member.Site.NodeID != host.NodeID {
				continue
			}
			for _, s := range member.Scopes {
				o := s.Object
				addr := o.Address
				if o.Engine == "gost" {
					if listener, _, e := net.SplitHostPort(addr); e == nil {
						addr = listener
					}
				}
				if ip, ok := parseIP(addr); ok && usable(ip) && !containsIP(live.LocalAddresses, addr) {
					return reject("新机缺少原监听地址 %s，请恢复后复检", addr)
				}
				if o.Engine != "nftables" {
					continue
				}
				if !node.Bool("nft_enabled") || node.S("nft_admin_state") == "DRAINING" || !live.supports(int64(engine.Family(o.Address)), "fifo") || !confirmed(live.ProtocolState, mask(node), nil) {
					return reject("请在节点管理复检新机的 nftables 能力和协议设置，再确认接替")
				}
				if rule.Owner.OwnerKind == "chain" {
					b, e := binding(node, live.LocalAddresses, o.Role == "exit")
					if e != nil {
						return e
					}
					if b.Listen != o.Address {
						return reject("转发链本机 IP 与原机不一致，请恢复原地址后复检")
					}
				}
			}
		}
	}
	return nil
}
