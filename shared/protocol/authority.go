package protocol

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
)

const (
	Settle            = "/node/v2/flow/settle"
	SettleLimit       = 65536
	AutonomyFeature   = "nodeAutonomyV1"
	SettlementFeature = "usageSettlementV1"
	ReconcileFeature  = "scopeReconcileV1"
	Candidate         = "candidate"
	Online            = "online"
	Autonomous        = "autonomous"
)

var (
	ErrConflict   = errors.New("same revision with different content")
	ErrReconcile  = errors.New("current inventory and authorization required")
	ErrRestricted = errors.New("resource restricted")
)

// A digest covers a typed, versioned business value. Never include a request
// ID, a session, a retry clock or a map of local execution results in it.
func Fingerprint(domain string, value any) string {
	b, err := json.Marshal(value)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(append([]byte("flux-chain/v2/"+domain+"\x00"), b...))
	return hex.EncodeToString(sum[:])
}

// Control records fail closed on unknown keys. Existing GOST config plugins
// intentionally continue to use Decode for their extension fields.
func Strict(data []byte, v any) error {
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	d.DisallowUnknownFields()
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) || d.Decode(v) != nil || d.Decode(new(any)) != io.EOF {
		return ErrInvalid
	}
	return nil
}

type Site struct {
	InstallationID string `json:"installationId"`
	NodeID         int64  `json:"nodeId"`
	InstanceID     string `json:"instanceId"`
}

func (s Site) Valid() bool { return s.NodeID > 0 && s.InstallationID != "" && s.InstanceID != "" }

type Owner struct {
	OwnerKind string `json:"ownerKind"`
	OwnerID   int64  `json:"ownerId"`
}

func (o Owner) Valid() bool {
	return (o.OwnerKind == "forward" || o.OwnerKind == "chain") && o.OwnerID > 0
}
func (o Owner) Key() string { return fmt.Sprintf("%s/%d", o.OwnerKind, o.OwnerID) }

// Object identifies the real endpoint, independently of session and paths.
type Object struct {
	Site        Site   `json:"site"`
	Engine      string `json:"engine"`
	ResourceID  string `json:"resourceId"`
	Generation  int64  `json:"generation"`
	Role        string `json:"role"`
	Protocol    string `json:"protocol"`
	Address     string `json:"address"`
	Port        int    `json:"port"`
	Token       string `json:"token,omitempty"`
	TargetIndex int    `json:"targetIndex,omitempty"`
}

func (o Object) Valid() bool {
	return o.Site.Valid() && (o.Engine == "gost" || o.Engine == "nftables" && o.Token != "") && o.ResourceID != "" && o.Generation > 0 && o.Role != "" && o.Protocol != "" && o.Address != "" && o.Port > 0 && o.Port <= 65535 && o.TargetIndex >= 0
}
func (o Object) Key() string { return Fingerprint("physical", o) }

type Scope struct {
	Owner        Owner  `json:"owner"`
	Object       Object `json:"object"`
	ConfigDigest string `json:"configDigest"`
	PolicyEpoch  int64  `json:"policyEpoch"`
	PathRev      int64  `json:"pathRev"`
	MemberDigest string `json:"memberDigest"`
}

func (s Scope) Valid() bool {
	return s.Owner.Valid() && s.Object.Valid() && s.ConfigDigest != "" && s.PolicyEpoch > 0 && s.PathRev > 0 && s.MemberDigest != ""
}
func (s Scope) Key() string { return s.Owner.Key() + "/" + s.Object.Key() }

// Intent and command identities survive retransmission. StepID identifies
// one member's action, not the whole multi-node operation.
type Step struct {
	Root
	OpID         string `json:"opId"`
	IntentDigest string `json:"intentDigest"`
	StepID       string `json:"stepId"`
	CommandID    string `json:"commandId"`
	Action       string `json:"action"`
	TargetRev    int64  `json:"targetRev"`
	Digest       string `json:"digest"`
}

func NewStep(op, intent, step, action string, scope Scope, version int64, body any) Step {
	s := Step{OpID: op, IntentDigest: intent, StepID: step, Action: action, TargetRev: version}
	return s.Bind(Root{}, scope, body)
}

// Bind derives the on-wire identity after the business plan has been fixed.
// Unbound steps exist only as drafts, historical evidence or read probes.
func (s Step) Bind(root Root, scope Scope, body any) Step {
	s.Root = root
	s.Digest = ""
	inputs := []any{s.OpID, scope.Key(), s.StepID, s.Action, s.TargetRev}
	if root != (Root{}) {
		inputs = append(inputs, root.OpSeq, root.RootDigest)
	}
	s.CommandID = Fingerprint("command", inputs)
	s.Digest = Fingerprint("step", []any{s, scope, body})
	return s
}
func (s Step) Valid() bool {
	return s.OpID != "" && s.IntentDigest != "" && s.Action != "" && s.CommandID != "" && s.StepID != "" && s.TargetRev > 0 && s.Digest != ""
}
func (s Step) Matches(scope Scope, body any) bool {
	return s.Valid() && (s.Root == (Root{}) || s.Root.Valid()) && s == s.Bind(s.Root, scope, body)
}

type Period struct {
	SubjectID   int64    `json:"subjectId"`
	PeriodID    int64    `json:"periodId"`
	ResetEpoch  int64    `json:"resetEpoch"`
	CutPosition Position `json:"cutPosition"`
	NextResetAt int64    `json:"nextResetAt,omitempty"`
}

func (p Period) Valid() bool {
	return p.SubjectID > 0 && p.PeriodID > 0 && p.ResetEpoch >= 0 && (p.NextResetAt == 0 || p.NextResetAt > p.PeriodID)
}
func (p Period) Same(q Period) bool {
	return p.SubjectID == q.SubjectID && p.PeriodID == q.PeriodID && p.ResetEpoch == q.ResetEpoch
}

type Balance struct {
	Period         Period `json:"period"`
	Limited        *bool  `json:"limited"`
	RemainingBytes uint64 `json:"remainingBytes,string"`
	BalanceRev     int64  `json:"balanceRev"`
	ExpiresAt      int64  `json:"expiresAt,omitempty"`
}

func Limited(v bool) *bool { return &v }
func (b Balance) Valid() bool {
	return b.Period.Valid() && b.Limited != nil && b.BalanceRev > 0 && b.ExpiresAt >= 0
}
func (b Balance) Until() int64 { return Earliest(b.Period.NextResetAt, b.ExpiresAt) }

// A cursor in a snapshot only establishes coverage. It is not a settlement ACK.
type Cursor struct {
	Stream  StreamKey `json:"stream"`
	Seq     int64     `json:"seq"`
	Digest  string    `json:"digest,omitempty"`
	Raw     Position  `json:"raw"`
	Charged Position  `json:"charged"`
	Final   bool      `json:"final"`
}
type Wallet struct {
	SnapshotID      string    `json:"snapshotId"`
	UserBalance     Balance   `json:"userBalance"`
	GrantBalances   []Balance `json:"grantBalances"`
	OfflineCapBytes uint64    `json:"offlineCapBytes,string"`
	Cursors         []Cursor  `json:"cursors"`
}

func (w Wallet) Grant(id int64) (Balance, bool) {
	for _, g := range w.GrantBalances {
		if g.Period.SubjectID == id {
			return g, true
		}
	}
	return Balance{}, false
}
func (w Wallet) Valid() bool {
	if w.SnapshotID == "" || !w.UserBalance.Valid() || w.OfflineCapBytes == 0 {
		return false
	}
	seen := map[int64]bool{}
	for _, b := range w.GrantBalances {
		id := b.Period.SubjectID
		if !b.Valid() || seen[id] {
			return false
		}
		seen[id] = true
	}
	ids := map[StreamKey]bool{}
	for _, c := range w.Cursors {
		if !c.Stream.Valid() || ids[c.Stream] || c.Seq < 0 || c.Seq > 0 && c.Digest == "" {
			return false
		}
		ids[c.Stream] = true
	}
	return true
}

type Permit struct {
	PolicyRev int64 `json:"policyRev,omitempty"`
	// Earliest issue time including necessary downstream permits. A new
	// shorter duration must also shorten a parent still using that proof.
	BaseAt          int64  `json:"baseAt,omitempty"`
	Mode            string `json:"mode"`
	ModeEpoch       int64  `json:"modeEpoch"`
	AuthorityRev    int64  `json:"authorityRev"`
	IssuedAt        int64  `json:"issuedAt"`
	ValidUntil      int64  `json:"validUntil"`
	ActivationUntil int64  `json:"activationUntil,omitempty"`
	Downstream      bool   `json:"downstream"`
	DownstreamUntil int64  `json:"downstreamUntil,omitempty"`
	DrainUntil      int64  `json:"drainUntil,omitempty"`
	PlannedResetAt  int64  `json:"plannedResetAt,omitempty"`
	ReapproveAfter  int64  `json:"reapproveAfter,omitempty"`
	DeniedThrough   int64  `json:"deniedThrough,omitempty"`
	UserID          int64  `json:"userId"`
	GrantID         int64  `json:"grantId,omitempty"`
	SnapshotID      string `json:"snapshotId"`
	Committed       bool   `json:"committed"`
}

func Earliest(times ...int64) int64 {
	var end int64
	for _, t := range times {
		if t != 0 && (end == 0 || t < end) {
			end = t
		}
	}
	return end
}

// Deadline is absolute. The 120s kernel window is a separate check. A missing
// downstream receipt cannot be interpreted as an unbounded one.
func (p Permit) Deadline(s Scope, w Wallet) (int64, error) {
	if !s.Valid() || p.ModeEpoch <= 0 || p.AuthorityRev <= 0 || p.IssuedAt <= 0 || p.ValidUntil <= p.IssuedAt || p.DeniedThrough < 0 || p.DeniedThrough >= p.AuthorityRev || p.ReapproveAfter < 0 || p.ReapproveAfter > p.DeniedThrough || p.SnapshotID != w.SnapshotID || !w.Valid() || p.UserID != w.UserBalance.Period.SubjectID || p.GrantID < 0 || p.Downstream != (p.DownstreamUntil != 0) {
		return 0, ErrInvalid
	}
	if p.PlannedResetAt != 0 && p.PlannedResetAt != p.ValidUntil {
		return 0, ErrInvalid
	}
	if (p.Mode == Candidate && p.Committed) || (p.Mode != Candidate && !p.Committed) {
		return 0, ErrInvalid
	}
	switch p.Mode {
	case Candidate, Online:
		window := int64(90000)
		if s.Owner.OwnerKind == "chain" {
			window = 120000
		}
		if p.ActivationUntil <= p.IssuedAt || p.ActivationUntil-p.IssuedAt > window {
			return 0, ErrInvalid
		}
	case Autonomous:
		if p.ActivationUntil != 0 {
			return 0, ErrInvalid
		}
	default:
		return 0, ErrInvalid
	}
	end := Earliest(p.ValidUntil, p.ActivationUntil, p.DownstreamUntil, p.DrainUntil, w.UserBalance.Until())
	if p.GrantID > 0 {
		g, ok := w.Grant(p.GrantID)
		if !ok {
			return 0, ErrReconcile
		}
		end = Earliest(end, g.Until())
	}
	if end <= p.IssuedAt {
		return 0, ErrRestricted
	}
	return end, nil
}

type Authority struct {
	Scope      Scope   `json:"scope"`
	Step       Step    `json:"step"`
	Permit     Permit  `json:"permit"`
	Meters     []Meter `json:"meters"`
	Price      Price   `json:"price"`
	LimiterRev int64   `json:"limiterRev,omitempty"`
}

func (a Authority) Payload() any { a.Step = Step{}; return a }
func (a Authority) Validate(w Wallet) error {
	if !a.Step.Matches(a.Scope, a.Payload()) || a.Step.TargetRev != a.Permit.AuthorityRev {
		return ErrInvalid
	}
	if _, err := a.Permit.Deadline(a.Scope, w); err != nil {
		return err
	}
	for _, m := range a.Meters {
		if !m.Valid() || !a.Price.Valid() || m.Stream.Site != a.Scope.Object.Site || m.Owner != a.Scope.Owner || m.UserID != a.Permit.UserID || m.GrantID != a.Permit.GrantID || m.Engine != a.Scope.Object.Engine || m.Generation != a.Scope.Object.Generation {
			return ErrInvalid
		}
	}
	if a.Scope.Object.Role == "entry" && len(a.Meters) == 0 {
		return ErrInvalid
	}
	return nil
}

type Restriction struct {
	Scope     Scope  `json:"scope"`
	Step      Step   `json:"step"`
	ModeEpoch int64  `json:"modeEpoch"`
	DenyRev   int64  `json:"denyRev"`
	Reason    string `json:"reason"`
	At        int64  `json:"at"`
}

func (r Restriction) Payload() any { r.Step = Step{}; return r }
func (r Restriction) Valid() bool {
	return r.Scope.Valid() && r.Step.Matches(r.Scope, r.Payload()) && r.DenyRev > 0 && r.Step.TargetRev == r.DenyRev && r.ModeEpoch > 0 && r.At > 0 && strings.TrimSpace(r.Reason) != ""
}

type Part struct {
	BatchID  string `json:"batchId"`
	SyncRev  int64  `json:"syncRev"`
	Part     int    `json:"part"`
	Parts    int    `json:"parts"`
	Complete bool   `json:"complete"`
	Full     bool   `json:"full"`
}

func (p Part) Valid() bool {
	return p.BatchID != "" && p.SyncRev > 0 && p.Part > 0 && p.Part <= p.Parts && p.Parts <= 65536 && p.Complete == (p.Part == p.Parts)
}

type ProtectionPolicy struct {
	Revision int64 `json:"revision"`
	Hours    int64 `json:"hours"`
	MiB      int64 `json:"mib"`
}

func (p ProtectionPolicy) Valid() bool {
	return p.Revision > 0 && p.Hours >= 1 && p.Hours <= 24 && p.MiB >= 1 && p.MiB <= 4096
}
func (p ProtectionPolicy) Duration() int64 { return p.Hours * 3600000 }
func (p ProtectionPolicy) Cap() uint64     { return uint64(p.MiB) << 20 }

type SyncAuthority struct {
	Policy    *ProtectionPolicy `json:"policy,omitempty"`
	Operation *ResourceCommand  `json:"operation,omitempty"`
	Gate      *AdmissionScope   `json:"gate,omitempty"`
	Site      Site              `json:"site"`
	Page      Part              `json:"page"`
	Wallet    *Wallet           `json:"wallet,omitempty"`
	Items     []Authority       `json:"items"`
}
type RestrictAuthority struct {
	Site  Site          `json:"site"`
	Items []Restriction `json:"items"`
}
type Applied struct {
	Listen       *ListenFailure `json:"listen,omitempty"`
	Closed       *Checkpoint    `json:"closed,omitempty"`
	BaseAt       int64          `json:"baseAt,omitempty"`
	Details      *ResourceProof `json:"details,omitempty"`
	Scope        Scope          `json:"scope"`
	Step         Step           `json:"step"`
	AppliedRev   int64          `json:"appliedRev"`
	AppliedUntil int64          `json:"appliedUntil,omitempty"`
	Result       string         `json:"result"`
	Reason       string         `json:"reason,omitempty"`
	Proof        string         `json:"proof,omitempty"`
	Price        *Price         `json:"price,omitempty"`
}
type AuthorityReceipt struct {
	// Only final streams durably acknowledged AND covered by this wallet.
	FinalCoverage string            `json:"finalCoverage,omitempty"`
	Policy        *ProtectionPolicy `json:"policy,omitempty"`
	SyncRev       int64             `json:"syncRev"`
	Complete      bool              `json:"complete"`
	Site          Site              `json:"site"`
	BatchID       string            `json:"batchId,omitempty"`
	Items         []Applied         `json:"items"`
}
type Observation struct {
	ModeEpoch    int64       `json:"modeEpoch,omitempty"`
	Kernel       *KernelRead `json:"kernel,omitempty"`
	Scope        Scope       `json:"scope"`
	BootID       string      `json:"bootId"`
	Revision     int64       `json:"revision"`
	ActualDigest string      `json:"actualDigest"`
	Available    bool        `json:"available"`
	At           int64       `json:"at"`
	Reason       string      `json:"reason,omitempty"`
	Mode         string      `json:"mode,omitempty"`
	DenyRev      int64       `json:"denyRev,omitempty"`
	AppliedRev   int64       `json:"appliedRev,omitempty"`
	AppliedUntil int64       `json:"appliedUntil,omitempty"`
	Step         *Step       `json:"step,omitempty"`
}
type Evidence struct {
	Gaps      []MeterGap    `json:"gaps,omitempty"`
	Site      Site          `json:"site"`
	ModeEpoch int64         `json:"modeEpoch"`
	Page      Part          `json:"page"`
	BootID    string        `json:"bootId"`
	Items     []Observation `json:"items"`
	Pending   int           `json:"pending"`
	Sealed    bool          `json:"sealed"`
}
type AdmissionScope struct {
	Revision  int64    `json:"revision"`
	ModeEpoch int64    `json:"modeEpoch"`
	State     string   `json:"state"`
	Ready     []string `json:"ready"`
	Approved  []string `json:"approved"`
}
type LocalCommit struct {
	RecordDigest   string `json:"recordDigest,omitempty"`
	Batch          string `json:"batch"`
	DecisionDigest string `json:"decisionDigest"`
	Participant    string `json:"participant"`
	InstanceID     string `json:"instanceId"`
	RunningVersion string `json:"runningVersion"`
	Committed      bool   `json:"committed"`
	VerifiedAt     int64  `json:"verifiedAt"`
}

// Allows is called both when a command is dispatched and immediately before
// the node mutates state. A new session starts without ready scopes.
func (g AdmissionScope) Allows(scope, action string, features []string) bool {
	switch action {
	case "inventory", "restrict", "settle", "inspect":
		return true
	}
	if g.ModeEpoch <= 0 || scope == "" || !Has(features, SettlementFeature, ReconcileFeature) {
		return false
	}
	if g.State == "TAKEOVER" {
		return slices.Contains(g.Approved, scope) && (action == "prepare" || action == "activate" || action == "online" || action == "commit")
	}
	if g.State != "READY" || !slices.Contains(g.Ready, scope) {
		return false
	}
	if action == Autonomous && !Has(features, AutonomyFeature) {
		return false
	}
	return slices.Contains([]string{"prepare", "activate", "online", "commit", "autonomous", "recover", "route", "extend", "start", "price", "limiter"}, action)
}
