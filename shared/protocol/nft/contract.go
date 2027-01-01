// Package nft defines the plan, lease, readback and accounting contracts shared by panel and node.
package nft

import "github.com/Toto0912/Flux-chain/shared/protocol/outbound"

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

	// Per-resource cleanup reasons are safe to expose in progress views.
	CleanupDeleteFailed = "CONNTRACK_DELETE_FAILED"
	CleanupListFailed   = "CONNTRACK_LIST_FAILED"
	CleanupFlows        = "ACTIVE_FLOWS_REMAINING"
	CleanupUsage        = "USAGE_PENDING"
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
	TargetPolicy   *outbound.Policy           `json:"targetPolicy,omitempty" yaml:"targetPolicy,omitempty"`
	DomainBase     string                     `json:"domainBase,omitempty"`
	DomainEchoPort int                        `json:"domainEchoPort,omitempty"`
	ResourceID     string                     `json:"resourceId"`
	OwnerKind      string                     `json:"ownerKind"`
	OwnerID        int64                      `json:"ownerId"`
	Role           string                     `json:"role"` // "entry" | "relay" | "exit" | "forward"
	Engine         string                     `json:"engine"`
	Family         int                        `json:"family"`    // 4 or 6
	Transport      string                     `json:"transport"` // "tcp" | "udp"
	Listen         EndpointAddr               `json:"listen"`
	AllowedPeers   []string                   `json:"allowedPeers,omitempty"`
	Next           *EndpointAddr              `json:"next,omitempty"`
	Targets        []TargetSpec               `json:"targets,omitempty"`
	TargetHealth   *ForwardTargetHealthConfig `json:"targetHealth,omitempty"`
	Strategy       string                     `json:"strategy,omitempty"` // "fifo" | "round" | "rand" | "latency"
	SNAT           string                     `json:"snat,omitempty"`
	Billing        string                     `json:"billing,omitempty"` // "account" | "chain" | "diagnostic"
	BindingID      string                     `json:"bindingId,omitempty"`
	MeterEpoch     int64                      `json:"meterEpoch,omitempty"`
	Generation     int64                      `json:"generation,omitempty"`
	LeaseSeconds   int                        `json:"leaseSeconds,omitempty"`
	Paused         bool                       `json:"paused,omitempty"`
	Draining       bool                       `json:"draining,omitempty"`
	ProbePort      int                        `json:"probePort,omitempty"`
	ServiceName    string                     `json:"serviceName,omitempty"`
}

// PlanRequest is sent from the panel for PreparePlan, ActivatePlan, AbortPlan, RetirePlan, FenceService, InspectPlan, RenewLease.
type PlanRequest struct {
	RequireActive      bool   `json:"requireActive,omitempty"`
	RecoveryGeneration int64  `json:"recoveryGeneration,omitempty"`
	ResolutionRef      string `json:"resolutionRef,omitempty"`
	AttemptID          string `json:"attemptId,omitempty"`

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
				if host := DomainName(t.Host); host != "" {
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

type RuntimeConfig struct {
	Schema            int         `json:"schema"`
	NodeID            int64       `json:"nodeId"`
	SessionID         string      `json:"sessionId"`
	ConfigSeq         int64       `json:"configSeq,omitempty"`
	DNSRefreshSeconds *int        `json:"dnsRefreshSeconds,omitempty"`
	Guard             *LoopGuard  `json:"loopGuard,omitempty"`
	Guards            []LoopGuard `json:"loopGuards,omitempty"`
}

type GuardEndpoint struct {
	IngressNodeID int64  `json:"ingressNodeId"`
	Family        int    `json:"family"`
	IP            string `json:"ip"`
	Port          int    `json:"port"`
	Protocol      string `json:"protocol"`
}

type GuardScope struct {
	OwnerKind     string `json:"ownerKind"`
	OwnerID       int64  `json:"ownerId"`
	DeploymentRef string `json:"deploymentRef"`
}

type GuardAck struct {
	GuardScope
	GuardSeq int64 `json:"guardSeq"`
}

type LoopGuard struct {
	GuardAck
	Complete  bool            `json:"complete"`
	Endpoints []GuardEndpoint `json:"endpoints"`
}

type RuntimeAck struct {
	NodeID            int64      `json:"nodeId"`
	SessionID         string     `json:"sessionId"`
	ConfigSeq         int64      `json:"configSeq"`
	DNSRefreshSeconds int        `json:"dnsRefreshSeconds"`
	Success           bool       `json:"success"`
	Persisted         bool       `json:"persisted"`
	Guards            []GuardAck `json:"guards,omitempty"`
}

type DomainCheck struct {
	Schema             int        `json:"schema"`
	NodeID             int64      `json:"nodeId"`
	SessionID          string     `json:"sessionId"`
	AttemptID          string     `json:"attemptId"`
	Owner              OwnerRef   `json:"owner"`
	Revision           int64      `json:"revision"`
	PolicyEpoch        int64      `json:"policyEpoch"`
	RecoveryGeneration int64      `json:"recoveryGeneration,omitempty"`
	Guard              LoopGuard  `json:"loopGuard"`
	Items              []PlanItem `json:"items"`
	BudgetMs           int        `json:"budgetMs"`
}

type DomainCheckReceipt struct {
	Success     bool              `json:"success"`
	NodeID      int64             `json:"nodeId"`
	SessionID   string            `json:"sessionId"`
	AttemptID   string            `json:"attemptId"`
	InstanceID  string            `json:"instanceId"`
	GuardSeq    int64             `json:"guardSeq"`
	Ref         string            `json:"resolutionRef,omitempty"`
	RemainingMs int64             `json:"remainingMs,omitempty"`
	TargetID    string            `json:"targetId,omitempty"`
	Reason      string            `json:"reason,omitempty"`
	FailureCode string            `json:"failureCode,omitempty"`
	Targets     map[string]string `json:"targets,omitempty"`
}

type ProbeTarget struct {
	Owner       OwnerRef `json:"owner"`
	Revision    int64    `json:"revision"`
	PolicyEpoch int64    `json:"policyEpoch"`
	Service     string   `json:"service,omitempty"`
	IDs         []string `json:"targetIds"`
	Version     uint64   `json:"addressVersion,omitempty"`
	Versions    []uint64 `json:"addressVersions,omitempty"`
	Family      int      `json:"family"`
	Echo        bool     `json:"echo,omitempty"`
}

type DomainQuery struct {
	Schema      int      `json:"schema"`
	NodeID      int64    `json:"nodeId"`
	SessionID   string   `json:"sessionId"`
	Owner       OwnerRef `json:"owner"`
	Revision    int64    `json:"revision"`
	PolicyEpoch int64    `json:"policyEpoch"`
}

type DomainStatusRow struct {
	ID        string `json:"targetId"`
	Host      string `json:"host"`
	Port      int    `json:"port"`
	IP        string `json:"ip,omitempty"`
	Family    int    `json:"family"`
	Transport string `json:"transport"`
	Version   uint64 `json:"addressVersion"`
	Attempt   int64  `json:"attemptAt,omitempty"`
	Success   int64  `json:"successAt,omitempty"`
	Changed   int64  `json:"changedAt,omitempty"`
	Candidate bool   `json:"candidate"`
	Cached    bool   `json:"cached"`
	Pending   bool   `json:"pending"`
	Guarded   bool   `json:"guarded"`
	Member    bool   `json:"member"`
	Reason    string `json:"reason,omitempty"`
}

type DomainStatus struct {
	DomainQuery
	Targets []DomainStatusRow `json:"targets"`
}

type DiagnosticRequest struct {
	DomainQuery
	Target    ProbeTarget `json:"target"`
	Host      string      `json:"host"`
	Port      int         `json:"port"`
	EchoKey   string      `json:"echoKey,omitempty"`
	TimeoutMs int         `json:"timeoutMs"`
}

type DiagnosticReply struct {
	Success        bool     `json:"success"`
	AddressVersion uint64   `json:"addressVersion"`
	PacketLoss     int      `json:"packetLoss"`
	AverageTime    *float64 `json:"averageTime,omitempty"`
	LatencyMS      *float64 `json:"latencyMs,omitempty"`
	ErrorMessage   string   `json:"errorMessage,omitempty"`
}

type TcpProbeScope struct {
	ChainID      int64  `json:"chainId"`
	DeploymentID string `json:"deploymentId"`
	Revision     int64  `json:"revision"`
	RoundID      string `json:"roundId"`
	SessionID    string `json:"session"`
	SourceNodeID int64  `json:"source"`
	DestNodeID   int64  `json:"destination"`
	SuffixKey    string `json:"suffix"`
	TargetRef    string `json:"targetRef,omitempty"`
	Nonce        string `json:"nonce"`
}

type ProtocolState struct {
	Notice           string `json:"notice,omitempty"`
	Mask             int    `json:"mask"`
	VerifiedFamilies []int  `json:"verifiedFamilies"`
	Status           string `json:"status"`
	Revision         int64  `json:"revision"`
}

func (receipt *PlanReceipt) Reject(code, category, message string) bool {
	receipt.FailureCode, receipt.ErrorCategory, receipt.Message = code, category, message
	return false
}

func (f FeatureSupport) ProtocolReady(family int) bool {
	return !f.FlowtableRisk && !f.MarkConflict && (family == 4 && f.ProtocolBlockIPv4 || family == 6 && f.ProtocolBlockIPv6)
}

func (g LoopGuard) Valid() bool {
	if !g.Complete || g.GuardSeq <= 0 || g.OwnerID <= 0 || (g.OwnerKind != "chain" && g.OwnerKind != "forward") ||
		g.DeploymentRef == "" || len(g.DeploymentRef) > 128 || g.Endpoints == nil || len(g.Endpoints) > 4096 {
		return false
	}
	for _, ep := range g.Endpoints {
		ip, err := netip.ParseAddr(ep.IP)
		if err != nil || ip.Zone() != "" || (ep.Family != 4 && ep.Family != 6) || ip.Unmap().Is4() != (ep.Family == 4) ||
			ep.IngressNodeID <= 0 || ep.Port < 1 || ep.Port > 65535 || (ep.Protocol != "tcp" && ep.Protocol != "udp") {
			return false
		}
	}
	return true
}

type ForwardTargetHealthConfig struct {
	TCP               bool     `yaml:"tcp" json:"tcp"`
	UDPMode           string   `yaml:"udpMode" json:"udpMode"`
	UDPTargets        []string `yaml:"udpTargets,omitempty" json:"udpTargets,omitempty"`
	UDPEchoKey        string   `yaml:"udpEchoKey,omitempty" json:"udpEchoKey,omitempty"`
	UDPEchoPort       int      `yaml:"udpEchoPort,omitempty" json:"udpEchoPort,omitempty"`
	IntervalSeconds   int      `yaml:"intervalSeconds" json:"intervalSeconds"`
	TimeoutSeconds    int      `yaml:"timeoutSeconds" json:"timeoutSeconds"`
	TimeoutMs         int      `yaml:"timeoutMs,omitempty" json:"timeoutMs,omitempty"`
	SwitchThresholdMs int      `yaml:"switchThresholdMs" json:"switchThresholdMs"`
}

func DomainName(raw string) string {
	name := strings.ToLower(strings.TrimSuffix(raw, "."))
	if name == "" || len(name) > 253 || name == "localhost" || strings.HasSuffix(name, ".localhost") {
		return ""
	}
	alpha := false
	for _, label := range strings.Split(name, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return ""
		}
		for _, r := range label {
			switch {
			case 'a' <= r && r <= 'z':
				alpha = true
			case '0' <= r && r <= '9', r == '-':
			default:
				return ""
			}
		}
	}
	if !alpha {
		return ""
	}
	return name
}
