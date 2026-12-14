package config

import (
	"regexp"
	"strings"
)

var (
	forwardName      = regexp.MustCompile(`^[0-9]+_[0-9]+_[0-9]+_(tcp|udp|tls)$`)
	chainIngressName = regexp.MustCompile(`^fc_[0-9]+_(tcp|udp)$`)
	udpStageName     = regexp.MustCompile(`^fcx_[0-9]+_[0-9a-f]{64}_udp$`)
)

func IsManagedForward(name string) bool { return forwardName.MatchString(name) }
func IsChainIngress(name string) bool   { return chainIngressName.MatchString(name) }

// IsNativeUDPForward matches the panel's direct port forwards and native
// UDP chain listeners. Tunnel ingress and probes can also listen on UDP.
func (c *ServiceConfig) IsNativeUDPForward() bool {
	if c == nil || c.Listener == nil || c.Handler == nil || c.Forwarder == nil {
		return false
	}
	l, h, f := c.Listener, c.Handler, c.Forwarder
	if l.Type != "udp" || h.Type != "udp" || l.Chain != "" || l.ChainGroup != nil ||
		h.Chain != "" || h.ChainGroup != nil || f.Name != "" || f.Hop != "" {
		return false
	}
	if !strings.HasSuffix(c.Name, "_udp") ||
		!(IsManagedForward(c.Name) || IsChainIngress(c.Name) || udpStageName.MatchString(c.Name)) {
		return false
	}
	for _, node := range f.Nodes {
		if node != nil && strings.TrimSpace(node.Addr) != "" {
			return true
		}
	}
	return false
}
