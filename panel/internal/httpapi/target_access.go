package httpapi

import (
	"github.com/Toto0912/Flux-chain/shared/protocol/outbound"
	"net/netip"
	"slices"
	"strings"
)

// Use the rule owner even when an administrator is editing on their behalf.
// Administratively configured transit links are not user destinations.
func (s forwardSpec) targetPolicy() *outbound.Policy {
	if s.Owner.I("role_id") == 0 {
		return nil
	}
	p := &outbound.Policy{}
	for _, n := range []Row{s.Entry, s.Exit, s.Tunnel} {
		for _, key := range []string{"ip", "server_ip", "in_ip", "out_ip", "tcp_listen_addr", "udp_listen_addr", "nft_local_ip", "nft_exit_ip"} {
			for _, raw := range strings.Fields(strings.ReplaceAll(n.S(key), ",", " ")) {
				if ip, e := netip.ParseAddr(strings.Trim(strings.TrimSpace(raw), "[]")); e == nil && ip.IsGlobalUnicast() {
					p.Self = append(p.Self, ip.Unmap().String())
				}
			}
		}
	}
	slices.Sort(p.Self)
	p.Self = slices.Compact(p.Self)
	return p
}
func (s forwardSpec) checkTargets() error {
	policy := s.targetPolicy()
	if policy == nil {
		return nil
	}
	if s.Rule.S("interface_name") != "" {
		return reject("仅管理员可指定出站网卡，请清空后重试")
	}
	for _, ep := range strings.Split(s.Rule.S("remote_addr"), ",") {
		if err := policy.CheckTarget(strings.TrimSpace(ep)); err != nil {
			return reject(err.Error())
		}
	}
	for _, ep := range readHealth(s.Rule).Targets {
		if err := policy.CheckTarget(ep); err != nil {
			return reject("健康检查目标仅允许节点以外的公网地址")
		}
	}
	return nil
}
