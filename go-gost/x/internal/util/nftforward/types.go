package nftforward

import (
	nftwire "github.com/Toto0912/Flux-chain/shared/protocol/nft"

	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/netip"
	"strings"
)

// Node-facing aliases keep durable state separate from the shared wire types.
type FeatureSupport = nftwire.FeatureSupport
type CapabilityReport = nftwire.CapabilityReport
type EndpointAddr = nftwire.EndpointAddr
type TargetSpec = nftwire.TargetSpec
type OwnerRef = nftwire.OwnerRef
type PlanItem = nftwire.PlanItem
type PlanRequest = nftwire.PlanRequest
type ResourceStatus = nftwire.ResourceStatus
type ClockSyncReceipt = nftwire.ClockSyncReceipt
type OwnerAuditResource = nftwire.OwnerAuditResource
type OwnerAudit = nftwire.OwnerAudit
type PlanReceipt = nftwire.PlanReceipt
type UsageBatch = nftwire.UsageBatch
type BusinessTargetObservation = nftwire.BusinessTargetObservation
type InventoryEntry = nftwire.InventoryEntry
type RuntimeConfig = nftwire.RuntimeConfig
type GuardEndpoint = nftwire.GuardEndpoint
type GuardScope = nftwire.GuardScope
type GuardAck = nftwire.GuardAck
type LoopGuard = nftwire.LoopGuard
type RuntimeAck = nftwire.RuntimeAck
type DomainCheck = nftwire.DomainCheck
type DomainCheckReceipt = nftwire.DomainCheckReceipt
type ProbeTarget = nftwire.ProbeTarget
type DomainQuery = nftwire.DomainQuery
type DomainStatusRow = nftwire.DomainStatusRow
type DomainStatus = nftwire.DomainStatus
type DiagnosticRequest = nftwire.DiagnosticRequest
type DiagnosticReply = nftwire.DiagnosticReply
type TcpProbeScope = nftwire.TcpProbeScope
type ProtocolState = nftwire.ProtocolState

const (
	EngineGost               = nftwire.EngineGost
	EngineNftables           = nftwire.EngineNftables
	CapUnverified            = nftwire.CapUnverified
	CapReady                 = nftwire.CapReady
	CapLimited               = nftwire.CapLimited
	CapUnavailable           = nftwire.CapUnavailable
	CleanupDeleteFailed      = nftwire.CleanupDeleteFailed
	CleanupListFailed        = nftwire.CleanupListFailed
	CleanupFlows             = nftwire.CleanupFlows
	CleanupUsage             = nftwire.CleanupUsage
	ErrCodeNodeNotReady      = nftwire.ErrCodeNodeNotReady
	ErrCodeFamilyMismatch    = nftwire.ErrCodeFamilyMismatch
	ErrCodeUntrustedPeer     = nftwire.ErrCodeUntrustedPeer
	ErrCodePolicyConflict    = nftwire.ErrCodePolicyConflict
	ErrCodePortInUse         = nftwire.ErrCodePortInUse
	ErrCodeInsufficientPort  = nftwire.ErrCodeInsufficientPort
	ErrCodeTableNotOwned     = nftwire.ErrCodeTableNotOwned
	ErrCodeMarkConflict      = nftwire.ErrCodeMarkConflict
	ErrCodeProbeUnavailable  = nftwire.ErrCodeProbeUnavailable
	ErrCodeStaleRevision     = nftwire.ErrCodeStaleRevision
	ErrCodeApplyUnconfirmed  = nftwire.ErrCodeApplyUnconfirmed
	ErrCodeCounterGap        = nftwire.ErrCodeCounterGap
	ErrCodeCleanupPending    = nftwire.ErrCodeCleanupPending
	ErrCodeInvalidPlan       = nftwire.ErrCodeInvalidPlan
	ErrCodeBlocked           = nftwire.ErrCodeBlocked
	ErrCodeJournalFailed     = nftwire.ErrCodeJournalFailed
	ErrCodeReadbackMismatch  = nftwire.ErrCodeReadbackMismatch
	ErrCodeAuthError         = nftwire.ErrCodeAuthError
	ErrCodeSessionMismatch   = nftwire.ErrCodeSessionMismatch
	ErrCodeClockEpochStale   = nftwire.ErrCodeClockEpochStale
	ErrCatDefiniteNotApplied = nftwire.ErrCatDefiniteNotApplied
	ErrCatUnconfirmed        = nftwire.ErrCatUnconfirmed
	ErrCatPartial            = nftwire.ErrCatPartial
	ErrCatCleanupPending     = nftwire.ErrCatCleanupPending
	ErrCatConflict           = nftwire.ErrCatConflict
	ErrCatAuthError          = nftwire.ErrCatAuthError
	DefaultMarkMask          = nftwire.DefaultMarkMask
	DefaultMarkShift         = nftwire.DefaultMarkShift
	MaxTokenID               = nftwire.MaxTokenID
)

func NormalizeAddr(raw string) string { return nftwire.NormalizeAddr(raw) }
func WirePlanDigest(action string, rev, epoch int64, items any) string {
	return nftwire.WirePlanDigest(action, rev, epoch, items)
}
func ComputePlanDigest(items []PlanItem) string { return nftwire.ComputePlanDigest(items) }
func ComputeUsageDigest(b UsageBatch) string    { return nftwire.ComputeUsageDigest(b) }
func BuildCommandKey(action string, req PlanRequest) string {
	return nftwire.BuildCommandKey(action, req)
}
func ComputeRequestDigest(action string, req PlanRequest) string {
	return nftwire.ComputeRequestDigest(action, req)
}

func activeTargets(it PlanItem) []TargetSpec {
	if it.Next != nil && it.Next.IP != "" && it.Next.Port > 0 {
		return []TargetSpec{{IP: it.Next.IP, Port: it.Next.Port}}
	}
	var out []TargetSpec
	for _, t := range it.Targets {
		if t.IP == "" || t.Port <= 0 {
			continue
		}
		if t.Healthy != nil && !*t.Healthy {
			continue
		}
		out = append(out, t)
	}
	return out
}

// isForbiddenEndpointAddr returns true for unspecified, loopback, multicast, link-local, or broadcast addresses.
func isForbiddenEndpointAddr(addr netip.Addr) bool {
	unmapped := addr.Unmap()
	return unmapped.IsUnspecified() ||
		unmapped.IsLoopback() ||
		unmapped.IsMulticast() ||
		unmapped.IsLinkLocalUnicast() ||
		unmapped.IsLinkLocalMulticast() ||
		unmapped == netip.AddrFrom4([4]byte{255, 255, 255, 255})
}

// expectedPoolChainName returns the deterministic helper chain name for a multi-target pool.
func expectedPoolChainName(tok uint16, strategy string, targets []TargetSpec) string {
	parts := make([]string, 0, len(targets)+1)
	parts = append(parts, strategy)
	for _, t := range targets {
		parts = append(parts, fmt.Sprintf("%s:%d", NormalizeAddr(t.IP), t.Port))
	}
	sum := sha256.Sum256([]byte(strings.Join(parts, "|")))
	return fmt.Sprintf("p_%d_%s", tok, hex.EncodeToString(sum[:4]))
}

// ValidatePlanItem validates address family, transport, port, strategy, role, and IP literals before any state mutation.
func ValidatePlanItem(it PlanItem) (string, error) {
	if it.ResourceID == "" || len(it.ResourceID) > 128 {
		return ErrCodeInvalidPlan, fmt.Errorf("%s: missing or oversized resourceId", ErrCodeInvalidPlan)
	}
	if it.Engine != "" && it.Engine != EngineNftables {
		return ErrCodeInvalidPlan, fmt.Errorf("%s: unsupported engine %q for %s", ErrCodeInvalidPlan, it.Engine, it.ResourceID)
	}
	if it.Family != 4 && it.Family != 6 {
		return ErrCodeFamilyMismatch, fmt.Errorf("%s: invalid family %d for %s", ErrCodeFamilyMismatch, it.Family, it.ResourceID)
	}
	if it.Transport != "tcp" && it.Transport != "udp" {
		return ErrCodeInvalidPlan, fmt.Errorf("%s: invalid transport %q for %s", ErrCodeInvalidPlan, it.Transport, it.ResourceID)
	}
	switch it.Strategy {
	case "", "fifo", "round", "rand", "latency":
	default:
		return ErrCodeInvalidPlan, fmt.Errorf("%s: invalid strategy %q for %s", ErrCodeInvalidPlan, it.Strategy, it.ResourceID)
	}
	switch it.Role {
	case "", "forward", "entry", "relay", "exit":
	default:
		return ErrCodeInvalidPlan, fmt.Errorf("%s: invalid role %q for %s", ErrCodeInvalidPlan, it.Role, it.ResourceID)
	}
	if it.ProbePort < 0 || it.ProbePort > 65535 || (it.Transport == "tcp" && it.ProbePort > 0 && it.ProbePort == it.Listen.Port) {
		return ErrCodeInvalidPlan, fmt.Errorf("invalid probe port for %s", it.ResourceID)
	}
	if it.TargetHealth != nil && len(it.TargetHealth.UDPTargets) > 0 {
		if len(it.TargetHealth.UDPTargets) != len(it.Targets) {
			return ErrCodeInvalidPlan, fmt.Errorf("target count mismatch")
		}
		for i, endpoint := range it.TargetHealth.UDPTargets {
			if endpoint != "" {
				if host, _ := echoAddress(it, i); domainName(host) != "" && (it.Role == "exit" || it.Role == "forward") {
					continue
				}
				if err := ValidateProbeDestination(endpoint); err != nil {
					return ErrCodePolicyConflict, err
				}
			}
		}
	}
	if it.Listen.Port < 1 || it.Listen.Port > 65535 {
		return ErrCodeInvalidPlan, fmt.Errorf("%s: invalid listen port %d for %s", ErrCodeInvalidPlan, it.Listen.Port, it.ResourceID)
	}
	checkAddr := func(raw string, field string, allowWildcard bool, checkForbidden bool, rejectBroadcastOnly bool) (string, error) {
		if strings.Contains(raw, "%") {
			return ErrCodeInvalidPlan, fmt.Errorf("zone is not supported for %s", field)
		}
		norm := NormalizeAddr(raw)
		if norm == "" {
			return "", nil
		}
		if norm == "0.0.0.0" || norm == "::" {
			if !allowWildcard {
				return ErrCodeInvalidPlan, fmt.Errorf("%s: unspecified %s %q is not allowed", ErrCodeInvalidPlan, field, raw)
			}
			if (it.Family == 4 && norm == "::") || (it.Family == 6 && norm == "0.0.0.0") {
				return ErrCodeFamilyMismatch, fmt.Errorf("%s: %s %q does not match family %d", ErrCodeFamilyMismatch, field, raw, it.Family)
			}
			return "", nil
		}
		addr, err := netip.ParseAddr(norm)
		if err != nil {
			return ErrCodeInvalidPlan, fmt.Errorf("%s: invalid %s %q", ErrCodeInvalidPlan, field, raw)
		}
		unmapped := addr.Unmap()
		if (it.Family == 4 && !unmapped.Is4()) || (it.Family == 6 && !unmapped.Is6()) {
			return ErrCodeFamilyMismatch, fmt.Errorf("%s: %s %q does not match family %d", ErrCodeFamilyMismatch, field, raw, it.Family)
		}
		if checkForbidden && isForbiddenEndpointAddr(unmapped) {
			return ErrCodePolicyConflict, fmt.Errorf("%s: forbidden %s %q", ErrCodePolicyConflict, field, raw)
		}
		if rejectBroadcastOnly && (unmapped.IsUnspecified() || unmapped.IsMulticast() || unmapped == netip.AddrFrom4([4]byte{255, 255, 255, 255})) {
			return ErrCodePolicyConflict, fmt.Errorf("%s: forbidden %s %q", ErrCodePolicyConflict, field, raw)
		}
		return "", nil
	}
	if code, err := checkAddr(it.Listen.IP, "listen ip", true, false, true); err != nil {
		return code, err
	}
	if code, err := checkAddr(it.SNAT, "snat ip", false, false, true); err != nil {
		return code, err
	}
	for _, peer := range it.AllowedPeers {
		if NormalizeAddr(peer) == "" {
			return ErrCodeInvalidPlan, fmt.Errorf("%s: empty allowedPeer for %s", ErrCodeInvalidPlan, it.ResourceID)
		}
		if code, err := checkAddr(peer, "allowedPeer", false, false, true); err != nil {
			return code, err
		}
	}
	if it.Next != nil {
		if it.Next.Port < 1 || it.Next.Port > 65535 {
			return ErrCodeInvalidPlan, fmt.Errorf("%s: invalid next port %d", ErrCodeInvalidPlan, it.Next.Port)
		}
		if NormalizeAddr(it.Next.IP) == "" {
			return ErrCodeInvalidPlan, fmt.Errorf("%s: empty next ip for %s", ErrCodeInvalidPlan, it.ResourceID)
		}
		if code, err := checkAddr(it.Next.IP, "next ip", false, true, false); err != nil {
			return code, err
		}
	}
	for _, t := range it.Targets {
		if t.Port < 1 || t.Port > 65535 {
			return ErrCodeInvalidPlan, fmt.Errorf("%s: invalid target port %d", ErrCodeInvalidPlan, t.Port)
		}
		if NormalizeAddr(t.IP) == "" {
			if domainName(t.Host) != "" && it.Next == nil && (it.Role == "forward" || it.Role == "exit") {
				continue
			}
			return ErrCodeInvalidPlan, fmt.Errorf("%s: empty target ip for %s", ErrCodeInvalidPlan, it.ResourceID)
		}
		if domainName(t.Host) != "" {
			ip, e := netip.ParseAddr(t.IP)
			if e != nil || ip.Zone() != "" || ip.Unmap().Is4() && (ip.Unmap().As4()[0] == 0 || ip.Unmap().As4()[0] == 255) {
				return ErrCodePolicyConflict, fmt.Errorf("forbidden domain address")
			}
		}
		if code, err := checkAddr(t.IP, "target ip", false, true, false); err != nil {
			return code, err
		}
	}
	return "", nil
}
