package nftforward

import (
	"context"
	"time"
)

// LeaseGrant carries a monotonic kernel lease deadline and upper bound all the way
// down to the netlink flush loop so TTL is recomputed immediately before commit.
type LeaseGrant struct {
	MonoDeadline time.Time
	Seconds      int
	MaxSec       int
}

// DeadlineBackend is an optional Backend extension that recomputes kernel lease
// timeouts against monotonic deadlines right before each netlink batch flush.
type DeadlineBackend interface {
	ApplyDeadlines(ctx context.Context, instanceID string, active []AppliedItem, fencedTokens []uint16, grants map[uint16]LeaseGrant) (map[uint16]int, error)
	RenewLeaseDeadlines(ctx context.Context, instanceID string, grants map[uint16]LeaseGrant) (map[uint16]int, error)
}

// CounterReading holds kernel-reported cumulative packet and byte counts for one token.
type CounterReading struct {
	Token      uint16
	OrigPkts   uint64
	OrigBytes  uint64
	ReplyPkts  uint64
	ReplyBytes uint64
	Present    bool
}

// ConntrackFlow represents a single tracked netfilter connection matching a managed token.
type ConntrackFlow struct {
	Family    int
	Proto     uint8
	Token     uint16
	OrigDst   string
	OrigPort  uint16
	ReplySrc  string
	ReplyPort uint16
}

// Backend abstracts kernel netfilter/conntrack operations so the coordinator can run
// either with direct Netlink (CAP_NET_ADMIN) or an optional restricted local helper.
type Backend interface {
	ProbeCapabilities(ctx context.Context, instanceID string, activeVerify bool) (CapabilityReport, error)
	Apply(ctx context.Context, instanceID string, active []AppliedItem, fencedTokens []uint16, leaseRemaining map[uint16]int) error
	Inspect(ctx context.Context, instanceID string) (InspectSnapshot, error)
	ReadCounters(ctx context.Context, instanceID string, tokens []uint16) (map[uint16]CounterReading, error)
	RenewLease(ctx context.Context, instanceID string, tokens map[uint16]int) error
	FenceTokens(ctx context.Context, instanceID string, tokens []uint16, unfence []uint16) error
	ListConntrack(ctx context.Context) ([]ConntrackFlow, error)
	DeleteConntrack(ctx context.Context, items map[uint16]PlanItem) error
	Close() error
}

// AppliedItem pairs a PlanItem with its locally allocated connection-tracking token.
type AppliedItem struct {
	Yielded bool
	Item    PlanItem
	Token   uint16
}

// IngressKey identifies a unicast-bound managed listen endpoint in kernel maps.
type IngressKey struct {
	Family int
	IP     string
	Proto  uint8
	Port   uint16
}

// IngressAnyKey identifies a wildcard-bound managed listen endpoint in kernel maps.
type IngressAnyKey struct {
	Family int
	Proto  uint8
	Port   uint16
}

// InspectSnapshot reflects actual kernel tables, chains, sets, and rules owned by instanceID.
type InspectSnapshot struct {
	ProtocolMismatch   map[int]bool
	IPv4TableOwned     bool
	IPv6TableOwned     bool
	ForeignConflict    bool
	StructuredReadback bool
	BaseChainsOK       bool
	TemplateVersion    int
	TokensPresent      map[uint16]bool
	FencedTokens       map[uint16]bool
	LeasedTokens       map[uint16]bool
	Counters           map[uint16]CounterReading
	ManagedIP          map[IngressKey]bool
	ManagedAny         map[IngressAnyKey]bool
	IngressIP          map[IngressKey]uint16
	IngressAny         map[IngressAnyKey]uint16
	MarkIP             map[IngressKey]string
	MarkAny            map[IngressAnyKey]string
	DNATSingle         map[uint16]EndpointAddr
	PoolTargetChain    map[uint16]string
	SNAT               map[uint16]string
	Masq               map[uint16]bool
	PeerEnforced       map[uint16]bool
	PeerAllow          map[uint16]map[string]bool
	AcctMapped         map[uint16]uint8
	Digest             string
}
