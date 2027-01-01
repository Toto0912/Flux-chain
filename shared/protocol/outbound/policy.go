// Package outbound restricts user-selected destinations at the final hop.
// An absent policy identifies an administrator or a managed transit link.
package outbound

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"strings"
	"time"
)

type Policy struct {
	Self []string `json:"self,omitempty" yaml:"self,omitempty"`
}

var ErrDenied = errors.New("普通用户仅可转发到节点以外的公网目标")
var carrier = netip.MustParsePrefix("100.64.0.0/10")

func (p *Policy) Allows(ip netip.Addr) bool {
	if p == nil {
		return true
	}
	ip = ip.Unmap()
	if !ip.IsGlobalUnicast() || ip.IsPrivate() || ip.Zone() != "" || carrier.Contains(ip) || (ip.Is4() && ip.As4()[0] == 0) {
		return false
	}
	for _, s := range p.Self {
		if self, err := netip.ParseAddr(s); err == nil && self.Unmap() == ip {
			return false
		}
	}
	return true
}
func (p *Policy) CheckTarget(endpoint string) error {
	if p == nil || endpoint == "" {
		return nil
	}
	host, _, err := net.SplitHostPort(endpoint)
	if err != nil || host == "" || strings.EqualFold(strings.TrimSuffix(host, "."), "localhost") {
		return ErrDenied
	}
	if ip, err := netip.ParseAddr(host); err == nil && !p.Allows(ip) {
		return ErrDenied
	}
	return nil
}

// CheckDialAddress is used in the direct TCP dialer's Control callback.
// Each candidate is already a literal. Reject any unexpected name here,
// without a second resolution or loss of the dialer's other candidates.
func (p *Policy) CheckDialAddress(address string) error {
	if p == nil {
		return nil
	}
	target, err := netip.ParseAddrPort(address)
	if err != nil || !p.Allows(target.Addr()) {
		return ErrDenied
	}
	local, err := net.InterfaceAddrs()
	if err != nil || len(local) == 0 {
		return ErrDenied
	}
	if isLocal(target.Addr(), local) {
		return ErrDenied
	}
	return nil
}

func isLocal(ip netip.Addr, local []net.Addr) bool {
	for _, addr := range local {
		if prefix, err := netip.ParsePrefix(addr.String()); err == nil && prefix.Addr().Unmap() == ip.Unmap() {
			return true
		}
	}
	return false
}

// Pin returns a checked literal so the downstream dialer cannot resolve the
// name a second time. Do not resolve on the panel, which may see other answers.
func (p *Policy) Pin(ctx context.Context, addr string) (string, error) {
	if p == nil {
		return addr, nil
	}
	if err := p.CheckTarget(addr); err != nil {
		return "", err
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil || port == "" {
		return "", ErrDenied
	}
	var ips []netip.Addr
	if ip, e := netip.ParseAddr(host); e == nil {
		ips = []netip.Addr{ip}
	} else {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		ips, err = net.DefaultResolver.LookupNetIP(ctx, "ip", host)
		if err != nil {
			return "", err
		}
	}
	local, err := net.InterfaceAddrs()
	if err != nil || len(local) == 0 {
		return "", ErrDenied
	}
	return p.selectAddress(ips, local, port)
}
func (p *Policy) selectAddress(ips []netip.Addr, local []net.Addr, port string) (string, error) {
	for _, ip := range ips {
		ip = ip.Unmap()
		if !p.Allows(ip) || isLocal(ip, local) {
			continue
		}
		return net.JoinHostPort(ip.String(), port), nil
	}
	return "", ErrDenied
}
