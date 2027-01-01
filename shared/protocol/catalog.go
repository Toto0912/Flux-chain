package protocol

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

type Priority uint8

const (
	Control Priority = iota
	Urgent
	Probe
)

// Lane is the agent worker pool. It differs from the panel's dispatch
// priority: an active capability check is scheduled as a control request
// on the panel but cannot block a lease on the node.
type Lane uint8

const (
	ServiceLane Lane = iota
	ProbeLane
	NftChangeLane
	NftControlLane
	NftCheckLane
	NftDiagnosticLane
)

type Operation struct {
	Name           string
	Capability     string
	Priority       Priority
	Lane           Lane
	Mutating       bool         // changes forwarding, protocol or lease state
	Request, Reply reflect.Type // nil Reply means the success envelope is sufficient
}

type noData struct{}

func describe[I, O any](name, capability string, priority Priority, lane Lane, mutating bool) Operation {
	reply := reflect.TypeFor[O]()
	if reply == reflect.TypeFor[noData]() {
		reply = nil
	}
	return Operation{Name: name, Capability: capability, Priority: priority, Lane: lane, Mutating: mutating, Request: reflect.TypeFor[I](), Reply: reply}
}

func ResponseType(name string) string { return name + "Response" }

var operations = []Operation{
	describe[ReclaimAuthority, ReclaimReceipt]("ReclaimAuthority", "authorityHistoryV1", Control, ServiceLane, true),
	describe[SyncAuthority, AuthorityReceipt]("SyncAuthority", "scopeReconcileV1", Control, ServiceLane, true),
	describe[RestrictAuthority, AuthorityReceipt]("RestrictAuthority", "scopeReconcileV1", Urgent, NftControlLane, true),
	describe[[]gost.ServiceConfig, noData]("AddService", "pausedIngress", Control, ServiceLane, true),
	describe[[]gost.ServiceConfig, noData]("UpdateService", "pausedIngress", Control, ServiceLane, true),
	describe[gost.DeleteServicesRequest, noData]("DeleteService", "pauseReceipts", Control, ServiceLane, true),
	describe[gost.PauseServicesRequest, map[string]string]("ConfirmPause", "pauseReceipts", Control, ServiceLane, true),
	describe[gost.PauseServicesRequest, noData]("PauseService", "pauseReceipts", Control, ServiceLane, true),
	describe[gost.ResumeServicesRequest, map[string]string]("ResumeService", "pauseReceipts", Control, ServiceLane, true),
	describe[gost.ChainConfig, noData]("AddChains", "pausedIngress", Control, ServiceLane, true),
	describe[gost.UpdateChainRequest, noData]("UpdateChains", "pausedIngress", Control, ServiceLane, true),
	describe[gost.DeleteChainRequest, noData]("DeleteChains", "pausedIngress", Control, ServiceLane, true),
	describe[gost.AutherConfig, noData]("AddAuthers", "pausedIngress", Control, ServiceLane, true),
	describe[gost.DeleteAutherRequest, noData]("DeleteAuthers", "pausedIngress", Control, ServiceLane, true),
	describe[gost.LimiterConfig, noData]("AddLimiters", "registeredLimiter", Control, ServiceLane, true),
	describe[gost.UpdateLimiterRequest, noData]("UpdateLimiters", "registeredLimiter", Control, ServiceLane, true),
	describe[gost.DeleteLimiterRequest, noData]("DeleteLimiters", "registeredLimiter", Control, ServiceLane, true),
	describe[TcpPingRequest, TcpPingResponse]("TcpPing", "encryptedCommands", Probe, ProbeLane, false),
	describe[SegmentCommand, SegmentReply]("PrepareChainSegmentV1", "chainSegmentProbeV1", Probe, ProbeLane, false),
	describe[SegmentCommand, SegmentReply]("ProbeChainSegmentV1", "chainSegmentProbeV1", Probe, ProbeLane, false),
	describe[QUICProbeRequest, ProbeReply]("QuicUdpProbe", "quicUdpProbe", Probe, ProbeLane, false),
	describe[STUNProbeRequest, ProbeReply]("UdpStunProbe", "udpStunProbe", Probe, ProbeLane, false),
	describe[PrepareForwardUDPRequest, ForwardUDPTicket]("PrepareForwardUdpStun", "forwardUdpStun", Probe, ProbeLane, false),
	describe[ForwardUDPRequest, ForwardUDPReply]("ForwardUdpStun", "forwardUdpStun", Probe, ProbeLane, false),
	describe[TargetHealthRequest, map[string]gost.HealthSnapshot]("ForwardTargetHealthStatus", "forwardTargetHealth", Probe, ProbeLane, false),
	describe[ProtocolPatch, ProtocolAck]("SetProtocol", "protocolStateV1", Control, NftChangeLane, true),
	describe[struct{}, nft.CapabilityReport]("NftVerifyCapability", "nftCapV1", Control, ProbeLane, false),
	describe[nft.DomainQuery, nft.DomainStatus]("NftDomainStatus", "nftDomainV1", Probe, NftDiagnosticLane, false),
	describe[nft.DiagnosticRequest, nft.DiagnosticReply]("NftDiagnoseTarget", "nftDomainV1", Probe, NftDiagnosticLane, false),
	describe[nft.DomainCheck, nft.DomainCheckReceipt]("NftCheckDomainTargets", "nftDomainV1", Probe, NftCheckLane, false),
	describe[nft.RuntimeConfig, nft.RuntimeAck]("NftUpdateRuntimeConfig", "nftDomainV1", Control, NftChangeLane, true),
	describe[nft.PlanRequest, nft.ClockSyncReceipt]("NftClockSync", "nftLeaseV2", Urgent, NftControlLane, false),
	describe[nft.PlanRequest, nft.PlanReceipt]("NftPreparePlan", "nftPlanV2", Control, NftChangeLane, true),
	describe[nft.PlanRequest, nft.PlanReceipt]("NftActivatePlan", "nftPlanV2", Control, NftChangeLane, true),
	describe[nft.PlanRequest, nft.PlanReceipt]("NftInspectPlan", "nftPlanV2", Control, NftChangeLane, false),
	describe[nft.PlanRequest, nft.PlanReceipt]("NftAbortPlan", "nftPlanV2", Control, NftChangeLane, true),
	describe[nft.PlanRequest, nft.PlanReceipt]("NftRetirePlan", "nftPlanV2", Control, NftChangeLane, true),
	describe[nft.PlanRequest, nft.PlanReceipt]("NftFenceService", "nftPlanV2", Urgent, NftControlLane, true),
	describe[nft.PlanRequest, nft.PlanReceipt]("NftRenewLease", "nftLeaseV2", Urgent, NftControlLane, true),
	describe[NFTProbeCommand, NFTProbeReply]("NftProbeTcpSegment", "nftProbeV1", Probe, ProbeLane, false),
	describe[NFTProbeCommand, NFTProbeReply]("NftProbeTcpChain", "nftProbeV1", Probe, ProbeLane, false),
}

func Operations() []Operation { return slices.Clone(operations) }
func Lookup(name string) (Operation, bool) {
	for _, op := range operations {
		if op.Name == name {
			return op, true
		}
	}
	return Operation{}, false
}

// nftPlanV1 is retired. Version labels on the segment and usage capabilities
// describe the payload schemas, not a fallback to the former control channel.
func Features() []string {
	return []string{"protocolStateV1", "pausedIngress", "registeredLimiter", "pauseReceipts", "encryptedCommands", "udpStunProbe", "forwardUdpStun", "forwardTargetHealth", "udpEchoProbe", "forwardEgressStun", "forwardUdpEcho", "udpEchoAuth", "chainMultiTarget", "quicUdpProbe", "chainSegmentProbeV1", "localAck", "targetProbe", "segment_tcp", "segment_udp", "segment_tls", "segment_quic", "nftPlanV2", "nftUsageV1", "nftProbeV1", "nftCapV1", "nftLeaseV2", "nftDomainV1", AutonomyFeature, SettlementFeature, ReconcileFeature, HistoryCapability}
}
func Has(available []string, required ...string) bool {
	for _, k := range required {
		if !slices.Contains(available, k) {
			return false
		}
	}
	return true
}
func (op Operation) Supported(features []string) bool {
	if (op.Name == "SyncAuthority" || op.Name == "RestrictAuthority") && !Has(features, HistoryCapability) {
		return false
	}
	if !Has(features, op.Capability) {
		return false
	}
	if strings.HasPrefix(op.Name, "Nft") && op.Name != "NftVerifyCapability" {
		return Has(features, "nftPlanV2", "nftUsageV1", "nftCapV1", "nftLeaseV2")
	}
	return true
}
func (op Operation) Segment() bool {
	return op.Name == "PrepareChainSegmentV1" || op.Name == "ProbeChainSegmentV1"
}
func (m CommandMessage) Validate(s string, features []string) error {
	op, ok := Lookup(m.Type)
	if !ok || m.WireMajor != Major || s == "" || m.ControlSession != s || m.RequestId == "" || len(m.RequestId) > 128 || !Timely(m.IssuedAt, time.Now()) || !op.Supported(features) || m.Data == nil {
		return ErrInvalid
	}
	if m.ScopeKey == gost.LocalScope {
		var req gost.ResumeServicesRequest
		if (m.Type != "PauseService" && m.Type != "ResumeService") || Convert(m.Data, &req) != nil || req.Limiter != nil || len(req.Services) == 0 {
			return ErrInvalid
		}
		for _, name := range req.Services {
			if !gost.IsLocal(name) {
				return ErrInvalid
			}
		}
	}
	if m.Type == ReclaimKind {
		data, e := json.Marshal(m.Data)
		var req ReclaimAuthority
		if e != nil || len(data) > HistoryPage || Strict(data, &req) != nil || !req.Valid() {
			return ErrInvalid
		}
		return nil
	}
	if m.Type == "SyncAuthority" || m.Type == "RestrictAuthority" {
		data, e := json.Marshal(m.Data)
		if e != nil || len(data) > CommandLimit {
			return ErrInvalid
		}
		if m.Type == "RestrictAuthority" {
			var req RestrictAuthority
			if Strict(data, &req) != nil || !req.Site.Valid() || !req.Bound() || len(req.Items) == 0 {
				return ErrInvalid
			}
		} else {
			var req SyncAuthority
			if Strict(data, &req) != nil || !req.Site.Valid() || !req.Bound() || !req.Page.Valid() {
				return ErrInvalid
			}
			for _, item := range req.Items {
				if !Has(features, SettlementFeature) || item.Permit.Mode == Autonomous && !Has(features, AutonomyFeature) {
					return ErrInvalid
				}
			}
		}
		return nil
	}
	if m.Type == "NftActivatePlan" || m.Type == "NftPreparePlan" {
		action := "activate"
		if m.Type == "NftPreparePlan" {
			action = "prepare"
		}
		var fields map[string]any
		if Convert(m.Data, &fields) != nil || fields["expectedRevision"] == nil {
			return ErrInvalid
		}
		var q nft.PlanRequest
		if Convert(m.Data, &q) != nil || q.Schema != 2 || q.ExpectedRevision < 0 || q.NodeID <= 0 || q.SessionID != s || q.Kind == "" || q.OperationID == "" || q.CommandID == "" || q.StepID == "" || q.Owner.ID <= 0 || q.Owner.Kind == "" || q.Action != action || q.Revision <= 0 || q.PolicyEpoch <= 0 || len(q.Items) == 0 || q.PlanDigest == "" || q.PlanDigest != nft.WirePlanDigest(q.Action, q.Revision, q.PolicyEpoch, fields["items"]) || q.RequestDigest != q.PlanDigest {
			return ErrInvalid
		}
		for _, item := range q.Items {
			if item.DomainBase != "" && !Has(features, "nftDomainV1") {
				return ErrInvalid
			}
		}

	} else if !matches(m.Data, op.Request) {
		return ErrInvalid
	}
	return nil
}

// DecodeCommand leaves the payload untouched until the command, session,
// capability, and individual payload budget have been identified.
func DecodeCommand(body []byte) (CommandMessage, error) {
	var frame struct {
		CommandMessage
		Data json.RawMessage `json:"data"`
	}
	if len(body) > CommandLimit || Decode(body, &frame) != nil {
		return CommandMessage{}, ErrInvalid
	}
	op, ok := Lookup(frame.Type)
	if !ok || op.Segment() && len(body) > SegmentLimit {
		return CommandMessage{}, ErrInvalid
	}
	frame.CommandMessage.Data = frame.Data
	return frame.CommandMessage, nil
}

// Validate the envelope's payload shape here. Domain-specific checks (e.g.
// receipt ownership, plan digests and per-listener states) run in the consumer.
func matches(v any, want reflect.Type) bool {
	if v == nil || want == nil {
		return false
	}
	if reflect.TypeOf(v) == want {
		switch want.Kind() {
		case reflect.Map, reflect.Slice, reflect.Pointer:
			return !reflect.ValueOf(v).IsNil()
		}
		return true
	}
	raw, ok := v.(json.RawMessage)
	if !ok {
		var err error
		raw, err = json.Marshal(v)
		if err != nil {
			return false
		}
	}
	if len(raw) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return false
	}
	return Decode(raw, reflect.New(want).Interface()) == nil
}

func Convert(from, to any) error {
	if raw, ok := from.(json.RawMessage); ok {
		return Decode(raw, to)
	}
	raw, err := json.Marshal(from)
	if err != nil {
		return err
	}
	return Decode(raw, to)
}
func ReadResponse(body []byte, session string) (CommandResponse, error) {

	var frame struct {
		CommandResponse
		Success *bool           `json:"success"`
		Message *string         `json:"message"`
		Data    json.RawMessage `json:"data"`
	}
	if len(body) > ReplyLimit || Decode(body, &frame) != nil || frame.WireMajor != Major || session == "" || frame.ControlSession != session || frame.RequestId == "" || len(frame.RequestId) > 128 || !Timely(frame.IssuedAt, time.Now()) || frame.Success == nil || frame.Message == nil {
		return CommandResponse{}, ErrInvalid
	}
	r := frame.CommandResponse
	r.Success, r.Message = *frame.Success, *frame.Message
	op, ok := Lookup(strings.TrimSuffix(r.Type, "Response"))
	if !ok || ResponseType(op.Name) != r.Type || op.Segment() && len(body) > SegmentLimit {
		return CommandResponse{}, ErrInvalid
	}
	if len(frame.Data) > 0 && !bytes.Equal(frame.Data, []byte("null")) {
		r.Data = frame.Data
	}
	if r.Success && (r.ErrorKind != "" || op.Reply != nil && !matches(r.Data, op.Reply)) {
		return CommandResponse{}, ErrInvalid
	}
	return r, nil
}

const TailUnconfirmed = "GOST_USAGE_UNCONFIRMED"

type RemoteError struct{ Kind, Message string }

func (r *RemoteError) Error() string { return fmt.Sprintf("%s: %s", r.Kind, r.Message) }
func (r *RemoteError) Code() int {
	switch r.Kind {
	case "missing":
		return 404
	case "limiterMissing":
		return 422
	case "probeBusy", "BUSY":
		return 429
	}
	return 500
}
func Missing(err error) bool { var r *RemoteError; return errors.As(err, &r) && r.Code() == 404 }
