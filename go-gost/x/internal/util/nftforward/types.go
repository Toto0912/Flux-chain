package nftforward

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/netip"
	"sort"
	"strings"
)

const (
	// EngineGost is the default user-space GOST engine.
	EngineGost = "gost"
	// EngineNftables is the Linux kernel nftables + conntrack engine.
	EngineNftables = "nftables"

	// Capability states reported by node agents.
	CapUnverified  = "UNVERIFIED"
	CapReady       = "READY"
	CapLimited     = "LIMITED"
	CapUnavailable = "UNAVAILABLE"

	// Error codes defined by the FluxChain nftables control protocol.
	ErrCodeNodeNotReady     = "NODE_NOT_READY"
	ErrCodeFamilyMismatch   = "FAMILY_MISMATCH"
	ErrCodeUntrustedPeer    = "UNTRUSTED_PEER"
	ErrCodePolicyConflict   = "POLICY_CONFLICT"
	ErrCodePortInUse        = "PORT_IN_USE"
	ErrCodeInsufficientPort = "INSUFFICIENT_PORTS"
	ErrCodeTableNotOwned    = "TABLE_NOT_OWNED"
	ErrCodeMarkConflict     = "MARK_CONFLICT"
	ErrCodeProbeUnavailable = "PROBE_UNAVAILABLE"
	ErrCodeStaleRevision    = "STALE_REVISION"
	ErrCodeApplyUnconfirmed = "APPLY_UNCONFIRMED"
	ErrCodeCounterGap       = "COUNTER_GAP"
	ErrCodeCleanupPending   = "CLEANUP_PENDING"
	ErrCodeInvalidPlan      = "INVALID_PLAN"
	ErrCodeBlocked          = "BLOCKED"
	ErrCodeJournalFailed    = "JOURNAL_FAILED"
	ErrCodeReadbackMismatch = "READBACK_MISMATCH"
	ErrCodeAuthError        = "AUTH_ERROR"
	ErrCodeSessionMismatch  = "SESSION_MISMATCH"
	ErrCodeClockEpochStale  = "CLOCK_EPOCH_STALE"

	// Error categories classify whether a failure definitely did not apply, may have applied, etc.
	ErrCatDefiniteNotApplied = "DEFINITE_NOT_APPLIED"
	ErrCatUnconfirmed        = "UNCONFIRMED"
	ErrCatPartial            = "PARTIAL"
	ErrCatCleanupPending     = "CLEANUP_PENDING"
	ErrCatConflict           = "CONFLICT"
	ErrCatAuthError          = "AUTH_ERROR"

	// DefaultMarkMask reserves bits 8..23 (65,534 concurrent tokens) while
	// leaving bits 0..7 and 24..31 untouched for host policy routing or QoS.
	DefaultMarkMask  uint32 = 0x00ffff00
	DefaultMarkShift uint32 = 8
	MaxTokenID       uint16 = 65534
)

// FeatureSupport describes kernel/netlink capabilities detected in the node's network namespace.
type FeatureSupport struct {
	ProtocolBlockIPv4 bool `json:"protocolBlockIPv4"`
	ProtocolBlockIPv6 bool `json:"protocolBlockIPv6"`
	IPv4              bool `json:"ipv4"`
	IPv6              bool `json:"ipv6"`
	NAT               bool `json:"nat"`
	DirectionMatch    bool `json:"directionMatch"`
	NamedCounter      bool `json:"namedCounter"`
	TimedSet          bool `json:"timedSet"`
	CtMark            bool `json:"ctMark"`
	NumgenInc         bool `json:"numgenInc"`
	NumgenRandom      bool `json:"numgenRandom"`
	Conntrack         bool `json:"conntrack"`
	FibLocal          bool `json:"fibLocal"`
	ConcatMap         bool `json:"concatMap"`
	ObjRefMap         bool `json:"objRefMap"`
	VMap              bool `json:"vmap"`
	IPv4Forwarding    bool `json:"ipv4Forwarding"`
	IPv6Forwarding    bool `json:"ipv6Forwarding"`
	FlowtableRisk     bool `json:"flowtableRisk"`
	MarkConflict      bool `json:"markConflict"`
}

// CapabilityReport is reported on WebSocket connect, periodically every 30s,
// and on explicit NftVerifyCapability checks.
type CapabilityReport struct {
	ProtocolState      ProtocolState  `json:"protocolState"`
	ProtocolReason     string         `json:"protocolReason,omitempty"`
	NodeID             int64          `json:"nodeId"`
	SessionID          string         `json:"sessionId"`
	BootID             string         `json:"bootId"`
	NetNS              string         `json:"netns"`
	InstanceID         string         `json:"instanceId"`
	CapabilityRevision int64          `json:"capabilityRevision"`
	CheckedAt          int64          `json:"checkedAt"`
	VerifiedAt         int64          `json:"verifiedAt,omitempty"`
	ActiveVerified     bool           `json:"activeVerified"`
	State              string         `json:"state"`
	Features           FeatureSupport `json:"features"`
	LocalAddresses     []string       `json:"localAddresses,omitempty"`
	ConntrackUsed      int64          `json:"conntrackUsed"`
	ConntrackMax       int64          `json:"conntrackMax"`
	MarkMask           string         `json:"markMask"`
	Reasons            []string       `json:"reasons,omitempty"`
}

// EndpointAddr identifies a listening or next-hop IP and port.
type EndpointAddr struct {
	IP   string `json:"ip"`
	Port int    `json:"port"`
}

// TargetSpec describes a single destination endpoint inside an exit or forwarder pool.
type TargetSpec struct {
	TargetID string `json:"targetId,omitempty"`
	Host     string `json:"host,omitempty"`
	IP       string `json:"ip"`
	Port     int    `json:"port"`
	Priority int    `json:"priority,omitempty"`
	Healthy  *bool  `json:"healthy,omitempty"`
}

// OwnerRef identifies the panel owner (ordinary forward or forward chain).
type OwnerRef struct {
	Kind string `json:"kind"` // "forward" | "chain"
	ID   int64  `json:"id"`
}

// PlanItem describes one node-local managed nftables forwarding unit.
type PlanItem struct {
	DomainBase     string          `json:"domainBase,omitempty"`
	DomainEchoPort int             `json:"domainEchoPort,omitempty"`
	ResourceID     string          `json:"resourceId"`
	OwnerKind      string          `json:"ownerKind"`
	OwnerID        int64           `json:"ownerId"`
	Role           string          `json:"role"` // "entry" | "relay" | "exit" | "forward"
	Engine         string          `json:"engine"`
	Family         int             `json:"family"`    // 4 or 6
	Transport      string          `json:"transport"` // "tcp" | "udp"
	Listen         EndpointAddr    `json:"listen"`
	AllowedPeers   []string        `json:"allowedPeers,omitempty"`
	Next           *EndpointAddr   `json:"next,omitempty"`
	Targets        []TargetSpec    `json:"targets,omitempty"`
	TargetHealth   *healthSettings `json:"targetHealth,omitempty"`
	Strategy       string          `json:"strategy,omitempty"` // "fifo" | "round" | "rand" | "latency"
	SNAT           string          `json:"snat,omitempty"`
	Billing        string          `json:"billing,omitempty"` // "account" | "chain" | "diagnostic"
	BindingID      string          `json:"bindingId,omitempty"`
	MeterEpoch     int64           `json:"meterEpoch,omitempty"`
	Generation     int64           `json:"generation,omitempty"`
	LeaseSeconds   int             `json:"leaseSeconds,omitempty"`
	Paused         bool            `json:"paused,omitempty"`
	Draining       bool            `json:"draining,omitempty"`
	ProbePort      int             `json:"probePort,omitempty"`
	ServiceName    string          `json:"serviceName,omitempty"`
}

// PlanRequest is sent from the panel for PreparePlan, ActivatePlan, AbortPlan, RetirePlan, FenceService, InspectPlan, RenewLease.
type PlanRequest struct {
	RecoveryGeneration int64  `json:"recoveryGeneration,omitempty"`
	ResolutionRef      string `json:"resolutionRef,omitempty"`
	AttemptID          string `json:"attemptId,omitempty"`
	resolved           map[string]*DNSData

	LeaseEpochs         map[string]int64 `json:"leaseEpochs,omitempty"`
	ExpireOnly          bool             `json:"expireOnly,omitempty"`
	DrainOnly           map[string]bool  `json:"drainOnly,omitempty"`
	Schema              int              `json:"schema"`
	OperationID         string           `json:"operationId"`
	CommandID           string           `json:"commandId,omitempty"`
	Action              string           `json:"action,omitempty"`
	StepID              string           `json:"stepId,omitempty"`
	Kind                string           `json:"kind"`
	NodeID              int64            `json:"nodeId"`
	SessionID           string           `json:"sessionId,omitempty"`
	Owner               OwnerRef         `json:"owner"`
	ExpectedRevision    int64            `json:"expectedRevision"`
	Revision            int64            `json:"revision"`
	PolicyEpoch         int64            `json:"policyEpoch"`
	ExpectedPolicyEpoch int64            `json:"expectedPolicyEpoch,omitempty"`
	PlanDigest          string           `json:"planDigest,omitempty"`
	RequestDigest       string           `json:"requestDigest,omitempty"`
	LeaseSeconds        int              `json:"leaseSeconds,omitempty"`
	LeaseUntil          int64            `json:"leaseUntil,omitempty"`
	LeaseVersion        int              `json:"leaseVersion,omitempty"`
	NodeMonoDeadlineMs  int64            `json:"nodeMonoDeadlineMs,omitempty"`
	ClockEpoch          uint64           `json:"clockEpoch,omitempty"`
	SyncID              string           `json:"syncId,omitempty"`
	Items               []PlanItem       `json:"items,omitempty"`
	ResourceIDs         []string         `json:"resourceIds,omitempty"`
	DeleteConntrack     bool             `json:"deleteConntrack,omitempty"`
	SnapshotGeneration  int64            `json:"snapshotGeneration,omitempty"`
	Cursor              string           `json:"cursor,omitempty"`
	PageSize            int              `json:"pageSize,omitempty"`
	OwnerFilter         *OwnerRef        `json:"ownerFilter,omitempty"`
	SampleBeforeInspect bool             `json:"sampleBeforeInspect,omitempty"`
}

// ResourceStatus captures per-resource verification state read back from the kernel.
type ResourceStatus struct {
	LeaseUntil         int64  `json:"leaseUntil,omitempty"`
	ResourceID         string `json:"resourceId"`
	Token              uint16 `json:"token,omitempty"`
	Present            bool   `json:"present"`
	Verified           bool   `json:"verified,omitempty"`
	State              string `json:"state,omitempty"`
	PendingIntent      bool   `json:"pendingIntent,omitempty"`
	PendingCommand     string `json:"pendingCommand,omitempty"`
	PendingDigest      string `json:"pendingDigest,omitempty"`
	ActiveFlows        int64  `json:"activeFlows"`
	RawD               string `json:"rawD,omitempty"`
	RawU               string `json:"rawU,omitempty"`
	LeaseRemaining     int64  `json:"leaseRemaining,omitempty"`
	Generation         int64  `json:"generation,omitempty"`
	PolicyEpoch        int64  `json:"policyEpoch,omitempty"`
	Fenced             bool   `json:"fenced"`
	Draining           bool   `json:"draining"`
	ObservedTarget     string `json:"observedTarget,omitempty"`
	Reason             string `json:"reason,omitempty"`
	PauseReason        string `json:"pauseReason,omitempty"`
	PendingUsageCount  int    `json:"pendingUsageCount,omitempty"`
	OldestPendingAgeMs int64  `json:"oldestPendingAgeMs,omitempty"`
}

// ClockSyncReceipt returns a fresh monotonic + wall timestamp sample bound to the active session and instance.
type ClockSyncReceipt struct {
	SyncID     string `json:"syncId,omitempty"`
	NodeID     int64  `json:"nodeId"`
	InstanceID string `json:"instanceId,omitempty"`
	SessionID  string `json:"sessionId,omitempty"`
	NodeMonoMs int64  `json:"nodeMonoMs"`
	ObservedAt int64  `json:"observedAt"`
	ClockEpoch uint64 `json:"clockEpoch"`
	Success    bool   `json:"success"`
	Message    string `json:"message,omitempty"`
}

// OwnerAuditResource summarizes per-resource state and metering settlement across all generations for an owner.
type OwnerAuditResource struct {
	ResourceID         string `json:"resourceId"`
	Token              uint16 `json:"token,omitempty"`
	Transport          string `json:"transport,omitempty"`
	Generation         int64  `json:"generation,omitempty"`
	MeterEpoch         int64  `json:"meterEpoch,omitempty"`
	BindingID          string `json:"bindingId,omitempty"`
	State              string `json:"state,omitempty"`
	Fenced             bool   `json:"fenced"`
	Leased             bool   `json:"leased"`
	PauseReason        string `json:"pauseReason,omitempty"`
	PolicyEpoch        int64  `json:"policyEpoch,omitempty"`
	PendingIntent      bool   `json:"pendingIntent,omitempty"`
	PendingUsageCount  int    `json:"pendingUsageCount"`
	OldestPendingAgeMs int64  `json:"oldestPendingAgeMs"`
	HasCounterGap      bool   `json:"hasCounterGap"`
	LastSeq            int64  `json:"lastSeq"`
	AckedSeq           int64  `json:"ackedSeq"`
	Settled            bool   `json:"settled"`
	Finalized          bool   `json:"finalized,omitempty"`
}

// OwnerAudit aggregates every local generation and protocol for an owner to prove metering settlement before auto-recovery.
type OwnerAudit struct {
	Owner              OwnerRef             `json:"owner"`
	Sampled            bool                 `json:"sampled"`
	PolicyEpoch        int64                `json:"policyEpoch"`
	TotalPendingUsage  int                  `json:"totalPendingUsage"`
	OldestPendingAgeMs int64                `json:"oldestPendingAgeMs"`
	AnyCounterGap      bool                 `json:"anyCounterGap"`
	AnyUnsettled       bool                 `json:"anyUnsettled"`
	AnyPendingIntent   bool                 `json:"anyPendingIntent"`
	Resources          []OwnerAuditResource `json:"resources"`
}

// PlanReceipt is returned by the node coordinator for all plan commands.
type PlanReceipt struct {
	OperationID        string           `json:"operationId"`
	CommandID          string           `json:"commandId,omitempty"`
	Action             string           `json:"action,omitempty"`
	StepID             string           `json:"stepId,omitempty"`
	NodeID             int64            `json:"nodeId"`
	InstanceID         string           `json:"instanceId,omitempty"`
	SessionID          string           `json:"sessionId,omitempty"`
	BootID             string           `json:"bootId,omitempty"`
	NetNS              string           `json:"netns,omitempty"`
	Owner              OwnerRef         `json:"owner"`
	Revision           int64            `json:"revision"`
	ObservedRevision   int64            `json:"observedRevision,omitempty"`
	PolicyEpoch        int64            `json:"policyEpoch"`
	Phase              string           `json:"phase"`
	Success            bool             `json:"success"`
	ActualDigest       string           `json:"actualDigest,omitempty"`
	KernelDigest       string           `json:"kernelDigest,omitempty"`
	RequestDigest      string           `json:"requestDigest,omitempty"`
	FailureCode        string           `json:"failureCode,omitempty"`
	ErrorCategory      string           `json:"errorCategory,omitempty"`
	Message            string           `json:"message,omitempty"`
	Retryable          bool             `json:"retryable"`
	ObservedAt         int64            `json:"observedAt"`
	LeaseVersion       int              `json:"leaseVersion,omitempty"`
	NodeMonoMs         int64            `json:"nodeMonoMs,omitempty"`
	ClockEpoch         uint64           `json:"clockEpoch,omitempty"`
	SnapshotGeneration int64            `json:"snapshotGeneration,omitempty"`
	NextCursor         string           `json:"nextCursor,omitempty"`
	TotalCount         int              `json:"totalCount,omitempty"`
	Complete           bool             `json:"complete,omitempty"`
	ResourceResults    []ResourceStatus `json:"resourceResults,omitempty"`
	OwnerAudit         *OwnerAudit      `json:"ownerAudit,omitempty"`
}

// UsageBatch is an immutable, sequentially numbered counter delta report posted to /flow/usage-v2.
// Counters are serialized as decimal strings to avoid JSON integer precision loss.
type UsageBatch struct {
	NodeID      int64  `json:"nodeId"`
	InstanceID  string `json:"instanceId"`
	ResourceID  string `json:"resourceId"`
	BindingID   string `json:"bindingId"`
	ServiceName string `json:"serviceName"`
	MeterEpoch  int64  `json:"meterEpoch"`
	Seq         int64  `json:"seq"`
	PolicyEpoch int64  `json:"policyEpoch"`
	MeterBasis  string `json:"meterBasis"` // "nft_ip_bytes"
	RawD        string `json:"rawD"`
	RawU        string `json:"rawU"`
	SampledAt   int64  `json:"sampledAt"`
	CounterGap  bool   `json:"counterGap,omitempty"`
	Digest      string `json:"digest"`

	// Added to a send copy only, never persisted in the immutable batch.
	CounterRecovered bool `json:"counterRecovered,omitempty"`
}

// BusinessTargetObservation records the latest real exit target seen in conntrack/NAT selection.
type BusinessTargetObservation struct {
	ServiceName    string `json:"serviceName"`
	ResourceID     string `json:"resourceId"`
	TargetID       string `json:"targetId,omitempty"`
	IP             string `json:"ip"`
	Port           int    `json:"port"`
	PolicyRevision int64  `json:"policyRevision"`
	ObservedAt     int64  `json:"observedAt"`
	Evidence       string `json:"evidence"` // "conntrack" | "nat_map" | "fifo_select"
}

// InventoryEntry is sent inside /flow/config so panel reconciliation knows exact live nft objects.
type InventoryEntry struct {
	ResourceID  string `json:"resourceId"`
	OwnerKind   string `json:"ownerKind"`
	OwnerID     int64  `json:"ownerId"`
	Role        string `json:"role"`
	Family      int    `json:"family"`
	Transport   string `json:"transport"`
	ListenIP    string `json:"listenIp"`
	Port        int    `json:"port"`
	Generation  int64  `json:"generation"`
	MeterEpoch  int64  `json:"meterEpoch"`
	State       string `json:"state"` // "prepared" | "active" | "paused" | "draining"
	LeaseUntil  int64  `json:"leaseUntil"`
	ActiveFlows int64  `json:"activeFlows"`
}

// NormalizeAddr parses and formats an IP string canonically. Non-IP strings are trimmed.
func NormalizeAddr(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	s = strings.TrimPrefix(s, "[")
	s = strings.TrimSuffix(s, "]")
	if ip, err := netip.ParseAddr(s); err == nil {
		return ip.Unmap().String()
	}
	return strings.ToLower(s)
}

// WirePlanDigest uses the original JSON object keys, including optional fields.
// encoding/json sorts map keys and preserves the priority of array entries.
func WirePlanDigest(action string, rev, epoch int64, items any) string {
	raw, err := json.Marshal(items)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s|%d|%d|%s", action, rev, epoch, raw)))
	return "sha256:" + hex.EncodeToString(sum[:])
}

func (r *PlanReceipt) BindReadback() {
	r.KernelDigest = r.ActualDigest
	fields := []string{r.RequestDigest, r.InstanceID, r.BootID, r.NetNS, r.KernelDigest}
	for _, row := range r.ResourceResults {
		fields = append(fields, fmt.Sprintf("%s:%d:%d:%d:%t:%t:%t:%t", row.ResourceID, row.Token, row.Generation, row.PolicyEpoch, row.Present, row.Verified, row.Fenced, row.Draining))
	}
	hash := sha256.Sum256([]byte(strings.Join(fields, "|")))
	r.ActualDigest = "sha256:" + hex.EncodeToString(hash[:])
}

// ComputePlanDigest computes a deterministic SHA-256 digest over canonicalized plan items.
// It preserves target priority ordering and excludes transient runtime fields (live counters, handles).
func ComputePlanDigest(items []PlanItem) string {
	normalized := make([]PlanItem, len(items))
	for i, it := range items {
		cp := it
		cp.Listen.IP = NormalizeAddr(it.Listen.IP)
		cp.SNAT = NormalizeAddr(it.SNAT)
		if it.Next != nil {
			n := *it.Next
			n.IP = NormalizeAddr(n.IP)
			cp.Next = &n
		}
		if len(it.AllowedPeers) > 0 {
			peers := make([]string, len(it.AllowedPeers))
			for j, p := range it.AllowedPeers {
				peers[j] = NormalizeAddr(p)
			}
			sort.Strings(peers)
			cp.AllowedPeers = peers
		}
		if len(it.Targets) > 0 {
			targets := make([]TargetSpec, len(it.Targets))
			for j, t := range it.Targets {
				t.IP = NormalizeAddr(t.IP)
				t.Host = strings.ToLower(strings.TrimSpace(t.Host))
				if host := domainName(t.Host); host != "" {
					t.Host, t.IP = host, ""
				}
				t.Healthy = nil // live health state must not mutate static config digest
				targets[j] = t
			}
			cp.Targets = targets
		}
		normalized[i] = cp
	}
	sort.Slice(normalized, func(i, j int) bool {
		return normalized[i].ResourceID < normalized[j].ResourceID
	})
	raw, _ := json.Marshal(normalized)
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// ComputeUsageDigest creates an integrity digest over an immutable UsageBatch.
func ComputeUsageDigest(b UsageBatch) string {
	payload := fmt.Sprintf("%d|%s|%s|%s|%d|%d|%d|%s|%s|%d",
		b.NodeID, b.InstanceID, b.ResourceID, b.BindingID,
		b.MeterEpoch, b.Seq, b.PolicyEpoch, b.RawD, b.RawU, b.SampledAt)
	sum := sha256.Sum256([]byte(payload))
	return "sha256:" + hex.EncodeToString(sum[:])
}

// BuildCommandKey derives a phase- and step-scoped idempotency key for node commands.
func BuildCommandKey(action string, req PlanRequest) string {
	if strings.TrimSpace(req.CommandID) != "" {
		return strings.TrimSpace(req.CommandID)
	}
	if strings.TrimSpace(req.OperationID) == "" {
		return ""
	}
	step := strings.TrimSpace(req.StepID)
	if step == "" {
		step = "0"
	}
	act := strings.TrimSpace(action)
	if act == "" {
		act = strings.TrimSpace(req.Action)
	}
	return fmt.Sprintf("%s:%d:%s:%s", strings.TrimSpace(req.OperationID), req.NodeID, act, step)
}

// ComputeRequestDigest computes a deterministic SHA-256 digest over canonicalized request parameters.
func ComputeRequestDigest(action string, req PlanRequest) string {
	rids := append([]string(nil), req.ResourceIDs...)
	sort.Strings(rids)
	act := strings.TrimSpace(action)
	if act == "" {
		act = strings.TrimSpace(req.Action)
	}
	payload := struct {
		Action              string   `json:"action"`
		Owner               OwnerRef `json:"owner"`
		ExpectedRevision    int64    `json:"expectedRevision"`
		Revision            int64    `json:"revision"`
		PolicyEpoch         int64    `json:"policyEpoch"`
		ExpectedPolicyEpoch int64    `json:"expectedPolicyEpoch"`
		ItemsDigest         string   `json:"itemsDigest"`
		LeaseUntil          int64    `json:"leaseUntil"`
		ResourceIDs         []string `json:"resourceIds,omitempty"`
		DeleteConntrack     bool     `json:"deleteConntrack,omitempty"`
	}{
		Action:              act,
		Owner:               req.Owner,
		ExpectedRevision:    req.ExpectedRevision,
		Revision:            req.Revision,
		PolicyEpoch:         req.PolicyEpoch,
		ExpectedPolicyEpoch: req.ExpectedPolicyEpoch,
		ItemsDigest:         ComputePlanDigest(req.Items),
		LeaseUntil:          req.LeaseUntil,
		ResourceIDs:         rids,
		DeleteConntrack:     req.DeleteConntrack,
	}
	raw, _ := json.Marshal(payload)
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// activeTargets returns the effective destination targets for a PlanItem.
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
