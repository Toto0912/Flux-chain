package gost

import (
	"crypto/sha256"
	"fmt"
	"regexp"
	"strings"
)

var (
	managedRoute     = regexp.MustCompile(`^([0-9]+_[0-9]+_[0-9]+_chains|fcroute_[0-9]+_[0-9]+|fcstage_[0-9]+_[0-9a-f]{64})$`)
	credentialSuffix = regexp.MustCompile(`^_[0-9a-f]{32}$`)
	forwardName      = regexp.MustCompile(`^[0-9]+_[0-9]+_[0-9]+_(tcp|udp|tls)$`)
	chainIngressName = regexp.MustCompile(`^fc_[0-9]+_(tcp|udp)$`)
	udpStageName     = regexp.MustCompile(`^fcx_[0-9]+_[0-9a-f]{64}_udp$`)
)

func IsManagedForward(name string) bool { return forwardName.MatchString(name) }
func IsChainIngress(name string) bool   { return chainIngressName.MatchString(name) }

// Managed routes require every hop. Local GOST routes may explicitly bypass a hop.
func IsManagedRoute(name string) bool { return managedRoute.MatchString(name) }

// ChainAutherName separates credentials while a previous publication still owns
// the old listener. Never expose any part of the relay password in the name.
func ChainAutherName(chainID, nodeID int64, password string) string {
	sum := sha256.Sum256([]byte("flux-chain/auth-name/v1\x00" + password))
	return fmt.Sprintf("fc_auth_%d_%d_%x", chainID, nodeID, sum[:16])
}

// OwnsChainAuther accepts persisted pre-rotation names and the exact new format.
func OwnsChainAuther(name string, chainID, nodeID int64) bool {
	suffix, ok := strings.CutPrefix(name, fmt.Sprintf("fc_auth_%d_%d", chainID, nodeID))
	return chainID > 0 && nodeID > 0 && ok && (suffix == "" || credentialSuffix.MatchString(suffix))
}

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

// Only names outside the panel namespaces can be operated on as local
// listeners. Reject whitespace aliases before any normalisation.
const LocalScope = "local-listeners"

func IsLocal(name string) bool {
	return name != "" && name == strings.TrimSpace(name) && !IsManagedForward(name) && !strings.HasPrefix(name, "fc_") && !strings.HasPrefix(name, "fcx_")
}
