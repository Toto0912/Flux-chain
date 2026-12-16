package nftforward

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	defaultQuotaLeaseSec = 30
	defaultChainLeaseSec = 120
	maxPendingUsageQueue = 512
	usageSampleInterval  = 5 * time.Second
)

// UsageSender delivers immutable usage batches to /flow/usage-v2.
type UsageSender func(ctx context.Context, batch UsageBatch) error

// Coordinator serializes all nftables state mutations, token allocations,
// local journal persistence, lease enforcement, and usage sampling on a node.
type Coordinator struct {
	protocolMask     int
	protocolRevision int64
	protocolFailed   map[int]bool
	mu               sync.Mutex
	backend          Backend
	journal          *JournalStore
	wal              *WALStore
	journalCorrupt   bool
	journalErr       error
	journalExisted   bool
	state            LocalState
	tokens           *TokenAllocator
	tcpProbe         *ScopedTcpProbeServer
	cap              CapabilityReport
	capRevision      int64
	nodeID           int64
	authNodeID       int64
	sessionID        string
	usageSender      UsageSender
	health           map[string]*targetMonitor
	flushMu          sync.Mutex
	cancel           context.CancelFunc
	started          bool
	lifecycleMu      sync.Mutex
	checkpointDirty  bool
	lastClockSec     int64
	retryFences      []uint16 // Retry kernel enforcement after a transient error.
}

var (
	defaultCoordMu sync.Mutex
	defaultCoord   *Coordinator
)

// DefaultCoordinator returns the process-wide singleton nftables coordinator.
func DefaultCoordinator() *Coordinator {
	defaultCoordMu.Lock()
	defer defaultCoordMu.Unlock()
	if defaultCoord == nil {
		statePath := filepath.Join(".", "nft-state.json")
		if env := strings.TrimSpace(os.Getenv("FLUXCHAIN_NFT_STATE")); env != "" {
			statePath = env
		}
		b, _ := NewLinuxNetlinkBackend()
		defaultCoord = NewCoordinator(b, NewJournalStore(statePath), nil)
	}
	return defaultCoord
}

func NewCoordinator(backend Backend, journal *JournalStore, probeSecret []byte) *Coordinator {
	if len(probeSecret) == 0 {
		probeSecret = make([]byte, 32)
		_, _ = rand.Read(probeSecret)
	}
	var wal *WALStore
	var existed bool
	if journal != nil {
		existed = journal.Exists()
		if journal.Path() != "" {
			wal = NewWALStore(journal.Path() + ".wal")
		}
	}
	var st LocalState
	var err error
	if journal != nil {
		st, err = journal.Load()
	}
	corrupt := false
	var corruptErr error
	if err != nil {
		corrupt = true
		corruptErr = err
		st = newEmptyLocalState()
	} else if st.InstanceID == "" {
		st = newEmptyLocalState()
	}
	if !corrupt && wal != nil {
		if pending, wErr := wal.Replay(); wErr != nil {
			corrupt = true
			corruptErr = wErr
		} else if len(pending) > 0 {
			if st.PendingIntents == nil {
				st.PendingIntents = make(map[string]IntentRecord)
			}
			for k, rec := range pending {
				if (!existed && rec.InstanceID == "") || (rec.InstanceID != "" && rec.InstanceID != st.InstanceID) {
					corrupt, corruptErr = true, errors.New("pending intent without matching instance checkpoint")
					break
				}
				// The durable checkpoint may have completed just before a crash.
				if done, ok := st.Commands[k]; ok && (done.Success || done.FailureCode == ErrCodeBlocked) && done.RequestDigest == rec.RequestDigest {
					continue
				}
				st.PendingIntents[k] = rec
			}
		}
	}
	tokens := NewTokenAllocator(st.Tokens)
	if !corrupt && len(st.PendingIntents) != 0 {
		for _, rec := range st.PendingIntents {
			if err := tokens.reserveIntent(rec); err != nil {
				corrupt, corruptErr = true, err
				break
			}
		}
		st.Tokens = tokens.Snapshot()
	}
	if !corrupt && journal != nil && journal.Path() != "" {
		if err := sealLegacyFiles(journal.Path()); err != nil {
			corrupt, corruptErr = true, err
		}
	}
	c := &Coordinator{
		backend:        backend,
		journal:        journal,
		wal:            wal,
		journalCorrupt: corrupt,
		journalErr:     corruptErr,
		journalExisted: existed,
		state:          st,
		tokens:         tokens,
		tcpProbe:       NewScopedTcpProbeServer(probeSecret),
		capRevision:    1,
		lastClockSec:   max(st.LastClockSec, time.Now().Unix()),
	}
	return c
}

func newEmptyLocalState() LocalState {
	return LocalState{
		Schema:            2,
		InstanceID:        generateInstanceID(),
		Items:             make(map[string]PersistedItem),
		OwnerFloors:       make(map[string]int64),
		OwnerPolicyEpochs: make(map[string]int64),
		PendingIntents:    make(map[string]IntentRecord),
		Commands:          make(map[string]PlanReceipt),
		Operations:        make(map[string]PlanReceipt),
		MeterBaselines:    make(map[string]MeterBaseline),
	}
}

func (c *Coordinator) SetNodeIdentity(nodeID int64, sessionID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if nodeID > 0 && c.authNodeID == 0 {
		c.nodeID = nodeID
	}
	if c.authNodeID == 0 && sessionID != "" && c.sessionID == "" {
		c.sessionID = sessionID
	}
}

// ResetSession updates the authenticated node/session identity from the WebSocket handshake or clears it on close.
func (c *Coordinator) ResetSession(nodeID int64, sessionID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if nodeID > 0 {
		c.authNodeID = nodeID
		c.nodeID = nodeID
	}
	if c.sessionID != sessionID {
		c.tcpProbe.ResetSession(sessionID)
		c.cap = CapabilityReport{}
		c.capRevision++
	}
	c.sessionID = sessionID
}

func (c *Coordinator) SetUsageSender(fn UsageSender) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.usageSender = fn
}

func (c *Coordinator) TcpProbeServer() *ScopedTcpProbeServer {
	return c.tcpProbe
}

// FindChainService looks up an active/paused persisted nftables chain item by its serviceName.
func (c *Coordinator) FindChainService(name string, chainID int64) (role string, listenPort int, probePort int, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, pi := range c.state.Items {
		if pi.State == "retired" || pi.Item.OwnerKind != "chain" || pi.Item.OwnerID != chainID {
			continue
		}
		if pi.Item.ServiceName == name && pi.Item.Transport == "tcp" {
			return pi.Item.Role, pi.Item.Listen.Port, pi.Item.ProbePort, true
		}
	}
	return "", 0, 0, false
}

// Start runs background lease maintenance and 5-second cumulative usage sampling.
// Stopping the coordinator does NOT tear down valid active kernel rules so node restarts preserve traffic.
func (c *Coordinator) Start(ctx context.Context) {
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()
	c.mu.Lock()
	if c.started {
		c.mu.Unlock()
		return
	}
	c.started = true
	c.tcpProbe.reopen()
	runCtx, cancel := context.WithCancel(ctx)
	c.cancel = cancel
	if c.journalCorrupt {
		c.mu.Unlock()
		_, _ = c.GetCapability(runCtx, false)
		go c.backgroundLoop(runCtx)
		return
	}
	now := time.Now().UnixMilli()
	clockRollback := now/1000 < c.lastClockSec-5
	var probePorts []struct {
		ip   string
		port int
	}
	fencedMap := make(map[uint16]bool, len(c.state.FencedTokens))
	for _, t := range c.state.FencedTokens {
		fencedMap[t] = true
	}
	expiredChanged := false
	// A previous fence may have reached the kernel while the checkpoint disk was full.
	if c.backend != nil && len(c.state.Items) > 0 {
		snap, err := c.backend.Inspect(runCtx, c.state.InstanceID)
		if err != nil {
			c.journalCorrupt, c.journalErr = true, err
			c.mu.Unlock()
			return
		}
		for tok, blocked := range snap.FencedTokens {
			if blocked {
				fencedMap[tok] = true
			}
		}
	}
	for rid, pi := range c.state.Items {
		if pi.State != "retired" && !pi.Item.Draining && pi.Item.ProbePort > 0 {
			probePorts = append(probePorts, struct {
				ip   string
				port int
			}{pi.Item.Listen.IP, pi.Item.ProbePort})
		}
		if (pi.State == "active" || pi.State == "draining") && !pi.Item.Paused && (clockRollback || fencedMap[pi.Token] || pi.LeaseUntil <= now) {
			pi.Item.Paused = true
			pi.State = "paused"
			c.state.Items[rid] = pi
			fencedMap[pi.Token] = true
			expiredChanged = true
		}
	}
	var fenced []uint16
	for tok := range fencedMap {
		fenced = append(fenced, tok)
	}
	if expiredChanged {
		c.state.FencedTokens = fenced
	}
	// Establish the new kernel baseline durably before Apply can admit packets.
	// A crash after Apply must not subtract the previous namespace's counters.
	reset, restoreError := c.rebaseMissingTables(runCtx)
	if restoreError == nil && (expiredChanged || reset) && c.journal != nil && c.journal.Path() != "" {
		restoreError = c.journal.SaveWithBackup(c.state)
	}
	if restoreError == nil && c.protocolMask != 0 {
		restoreError = c.configureGuard(runCtx, c.protocolMask, nil)
		families := c.protocolFamilies()
		if len(families) > 0 && restoreError == nil {
			rep, err := c.backend.ProbeCapabilities(runCtx, c.state.InstanceID, true)
			for _, f := range families {
				if err != nil || !rep.ActiveVerified || !rep.Features.protocolReady(f) {
					c.failProtocol(f)
				}
			}
			fenced = c.state.FencedTokens
		}
	}
	// A reconnect cannot publish a newer generation until restoration is finished.
	for _, pp := range probePorts {
		if err := c.tcpProbe.EnsureListener(pp.ip, pp.port); err != nil {
			restoreError = err
		}
	}
	if restoreError == nil && (len(c.state.Items) > 0 || len(c.state.PendingIntents) > 0) && c.backend != nil {
		// A broken optional hook is not a broken journal. Isolate only its TCP
		// items, then restore healthy families and UDP with the same counters.
		for {
			appliedList, leaseMap := c.state.kernelPlan(time.Now().UnixMilli(), "")
			restoreError = c.backend.Apply(runCtx, c.state.InstanceID, appliedList, fenced, leaseMap)
			var failed *protocolGuardError
			if !errors.As(restoreError, &failed) || c.protocolFailed[failed.family] {
				break
			}
			c.failProtocol(failed.family)
			fenced = c.state.FencedTokens
		}
	}
	if restoreError != nil {
		c.tcpProbe.Close()
		// Retain the journal for recovery and prevent optimistic renewals.
		c.journalCorrupt = true
		c.journalErr = restoreError
	}
	c.mu.Unlock()

	_, _ = c.GetCapability(runCtx, false)

	go c.backgroundLoop(runCtx)
}

// rebaseMissingTables runs only at startup. A missing counter within an
// existing table is not evidence of a clean rebuild: keep gap detection on.
func (c *Coordinator) rebaseMissingTables(ctx context.Context) (bool, error) {
	if len(c.state.MeterBaselines) == 0 || c.backend == nil {
		return false, nil
	}
	snap, err := c.backend.Inspect(ctx, c.state.InstanceID)
	if err != nil {
		return false, fmt.Errorf("inspect meters before restore: %w", err)
	}
	if snap.ForeignConflict {
		return false, errors.New("cannot restore meters in a foreign table")
	}
	if !snap.StructuredReadback {
		return false, nil
	}
	changed := false
	for key, base := range c.state.MeterBaselines {
		pi, ok := c.state.Items[base.ResourceID]
		if !ok || pi.Item.MeterEpoch != base.MeterEpoch || pi.Item.BindingID != base.BindingID ||
			(base.LastKernelD == 0 && base.LastKernelU == 0) {
			continue
		}
		missing := (pi.Item.Family == 4 && !snap.IPv4TableOwned) || (pi.Item.Family == 6 && !snap.IPv6TableOwned)
		if missing && !snap.TokensPresent[pi.Token] {
			base.LastKernelD, base.LastKernelU = 0, 0
			c.state.MeterBaselines[key] = base
			changed = true
		}
	}
	return changed, nil
}

func (c *Coordinator) Stop() {
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()
	c.mu.Lock()
	cancel := c.cancel
	c.cancel = nil
	c.started = false
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	c.tcpProbe.Close()
	if c.backend != nil {
		_ = c.backend.Close()
	}
}

func (c *Coordinator) backgroundLoop(ctx context.Context) {
	// An HTTP sender waiting for an ACK must not delay local lease expiry.
	go c.periodic(ctx, c.SampleAndFlushUsage)
	c.periodic(ctx, func(ctx context.Context) {
		c.EnforceLocalLeases(ctx)
		c.recoverSwitches(ctx)
		c.refreshTargets(ctx)
	})
}

func (c *Coordinator) periodic(ctx context.Context, task func(context.Context)) {
	ticker := time.NewTicker(usageSampleInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			task(ctx)
		}
	}
}

// GetCapability returns the current capability report, optionally performing controlled netlink write/readback verification.
func (c *Coordinator) GetCapability(ctx context.Context, activeVerify bool) (CapabilityReport, error) {
	c.mu.Lock()
	instanceID := c.state.InstanceID
	nodeID := c.nodeID
	sessionID := c.sessionID
	prevRev := c.capRevision
	previous := c.cap
	c.mu.Unlock()

	rep, err := c.backend.ProbeCapabilities(ctx, instanceID, activeVerify)
	rep.NodeID = nodeID
	rep.SessionID = sessionID
	// A read-only poll cannot verify features or erase a failed active check.
	if !activeVerify && err == nil && rep.State == CapUnverified && previous.SessionID == sessionID &&
		previous.NodeID == nodeID && previous.BootID == rep.BootID && previous.NetNS == rep.NetNS {
		if previous.State == CapUnavailable {
			rep.State = CapUnavailable
			rep.Reasons = append([]string(nil), previous.Reasons...)
		} else if previous.ActiveVerified && (previous.State == CapReady || previous.State == CapLimited) {
			observed := rep.Features
			rep.Features = previous.Features
			rep.ProtocolReason = previous.ProtocolReason
			rep.Features.IPv4Forwarding = observed.IPv4Forwarding
			rep.Features.IPv6Forwarding = observed.IPv6Forwarding
			rep.Features.FlowtableRisk = observed.FlowtableRisk
			rep.Features.MarkConflict = observed.MarkConflict
			rep.ActiveVerified = true
			rep.VerifiedAt = previous.VerifiedAt
			rep.State = previous.State
			rep.Reasons = append([]string(nil), previous.Reasons...)
			if !(rep.Features.IPv4 && observed.IPv4Forwarding || rep.Features.IPv6 && observed.IPv6Forwarding) {
				rep.State = CapUnavailable
			} else if observed.FlowtableRisk || observed.MarkConflict || !observed.IPv4Forwarding || !observed.IPv6Forwarding {
				rep.State = CapLimited
			}
		}
	}

	c.mu.Lock()
	if c.sessionID != sessionID || c.nodeID != nodeID || (!activeVerify && c.capRevision != prevRev) {
		current := c.cap
		c.mu.Unlock()
		return current, errors.New("capability request superseded")
	}
	c.capRevision++
	rep.CapabilityRevision = c.capRevision
	if activeVerify && !c.journalCorrupt {
		c.cap = rep
		c.ensureProtocols(ctx)
	}
	rep.ProtocolState = c.protocolState()
	c.cap = rep
	c.state.BootID = rep.BootID
	c.state.NetNS = rep.NetNS
	c.mu.Unlock()

	return rep, err
}

// PreparePlan validates and stages candidate resources (prepared/paused by default unless item is already active),
// ensures dedicated probe listeners exist, commits kernel objects, and verifies via readback.
func (c *Coordinator) PreparePlan(ctx context.Context, req PlanRequest) PlanReceipt {
	return c.executePlanOp(ctx, req, "prepare", "PREPARED", false)
}

// ActivatePlan promotes staged items to active (or updates active items), sets lease timeouts, and verifies kernel readback.
func (c *Coordinator) ActivatePlan(ctx context.Context, req PlanRequest) PlanReceipt {
	return c.executePlanOp(ctx, req, "activate", "ACTIVE", true)
}

func ownerKeyOf(owner OwnerRef) string {
	if owner.Kind == "" || owner.ID == 0 {
		return ""
	}
	return fmt.Sprintf("%s:%d", owner.Kind, owner.ID)
}

func cloneLocalState(st LocalState) LocalState {
	cp := st
	cp.Items = make(map[string]PersistedItem, len(st.Items))
	for k, v := range st.Items {
		cp.Items[k] = v
	}
	cp.FencedTokens = append([]uint16(nil), st.FencedTokens...)
	cp.OwnerFloors = make(map[string]int64, len(st.OwnerFloors))
	for k, v := range st.OwnerFloors {
		cp.OwnerFloors[k] = v
	}
	cp.OwnerPolicyEpochs = make(map[string]int64, len(st.OwnerPolicyEpochs))
	for k, v := range st.OwnerPolicyEpochs {
		cp.OwnerPolicyEpochs[k] = v
	}
	cp.PendingIntents = make(map[string]IntentRecord, len(st.PendingIntents))
	for k, v := range st.PendingIntents {
		cp.PendingIntents[k] = v
	}
	cp.Commands = make(map[string]PlanReceipt, len(st.Commands))
	for k, v := range st.Commands {
		cp.Commands[k] = v
	}
	// Legacy journals contained a second, unbounded copy of every receipt.
	// Replay is keyed by command, so only retain the bounded command cache.
	cp.Operations = nil
	cp.MeterBaselines = make(map[string]MeterBaseline, len(st.MeterBaselines))
	for k, v := range st.MeterBaselines {
		cp.MeterBaselines[k] = v
	}
	cp.PendingBatches = append([]UsageBatch(nil), st.PendingBatches...)
	return cp
}

func (c *Coordinator) executePlanOp(ctx context.Context, req PlanRequest, action, phase string, activate bool) PlanReceipt {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now().UnixMilli()
	effectiveNodeID := req.NodeID
	if c.nodeID > 0 {
		effectiveNodeID = c.nodeID
	}
	cmdKey := BuildCommandKey(action, req)
	reqDigest := req.RequestDigest
	if reqDigest == "" {
		reqDigest = ComputeRequestDigest(action, req)
	}
	receipt := PlanReceipt{
		OperationID:        req.OperationID,
		CommandID:          cmdKey,
		Action:             action,
		StepID:             req.StepID,
		NodeID:             effectiveNodeID,
		InstanceID:         c.state.InstanceID,
		SessionID:          c.sessionID,
		BootID:             c.state.BootID,
		NetNS:              c.state.NetNS,
		Owner:              req.Owner,
		Revision:           req.Revision,
		PolicyEpoch:        req.PolicyEpoch,
		Phase:              phase,
		RequestDigest:      reqDigest,
		ObservedAt:         now,
		SnapshotGeneration: c.state.SnapshotGen,
	}
	if !c.checkPlanRevision(ctx, req, &receipt) || !c.validatePlanItems(req, &receipt) {
		return receipt
	}
	if c.protocolMask != 0 {
		for _, it := range req.Items {
			if it.Transport == "tcp" && !it.Paused && (!c.cap.ActiveVerified || !c.cap.Features.protocolReady(it.Family) || c.protocolFailed[it.Family]) {
				receipt.reject(ErrCodePolicyConflict, ErrCatDefiniteNotApplied, "protocol guard requires active verification")
				return receipt
			}
		}
	}
	plan := c.stagePlan(req, activate, &receipt)
	if plan == nil {
		return receipt
	}
	if pending, ok := c.state.PendingIntents[receipt.CommandID]; ok {
		// Compare the staged items too. The caller supplies requestDigest.
		if len(pending.NewItems) != len(plan.intent.NewItems) {
			receipt.reject(ErrCodePolicyConflict, ErrCatConflict, "pending resource count changed")
			return receipt
		}
		for i, old := range pending.NewItems {
			it := plan.intent.NewItems[i]
			if old.Token != it.Token || ComputePlanDigest([]PlanItem{old.Item}) != ComputePlanDigest([]PlanItem{it.Item}) {
				receipt.reject(ErrCodePolicyConflict, ErrCatConflict, "pending resource changed")
				return receipt
			}
		}
	}
	result := c.applyStaged(ctx, plan, receipt)
	if _, pending := c.state.PendingIntents[receipt.CommandID]; pending && !result.Success {
		// Failure of a retry does not prove the first attempt was not applied.
		result.ErrorCategory = ErrCatUnconfirmed
		result.Retryable = true
	}
	return result
}

func (receipt *PlanReceipt) reject(code, category, message string) bool {
	receipt.FailureCode, receipt.ErrorCategory, receipt.Message = code, category, message
	return false
}

// All steps of executePlanOp run under c.mu, including replay and checkpoint.
func (c *Coordinator) checkPlanRevision(ctx context.Context, req PlanRequest, receipt *PlanReceipt) bool {
	cmdKey, reqDigest := receipt.CommandID, receipt.RequestDigest
	if c.journalCorrupt {
		return receipt.reject(ErrCodeJournalFailed, ErrCatDefiniteNotApplied, fmt.Sprintf("local journal/wal corrupted: %v", c.journalErr))
	}
	if time.Now().Unix() < c.lastClockSec-5 {
		return receipt.reject(ErrCodePolicyConflict, ErrCatConflict, "clock rollback detected")
	}
	if c.authNodeID > 0 && (req.Schema >= 2 || req.NodeID > 0) && req.NodeID != c.authNodeID {
		return receipt.reject(ErrCodeAuthError, ErrCatAuthError, fmt.Sprintf("nodeId mismatch: authenticated=%d request=%d", c.authNodeID, req.NodeID))
	}
	if !c.sessionMatches(req) {
		receipt.FailureCode = ErrCodeSessionMismatch
		receipt.ErrorCategory = ErrCatConflict
		receipt.Retryable = true
		receipt.Message = "stale websocket sessionId"
		return false
	}

	ownerKey := ownerKeyOf(req.Owner)
	curFloor := c.state.OwnerFloors[ownerKey]
	curPolicyEpoch := c.state.OwnerPolicyEpochs[ownerKey]
	receipt.ObservedRevision = curFloor

	if req.PolicyEpoch > 0 && req.PolicyEpoch < curPolicyEpoch && req.Revision >= curFloor {
		return receipt.reject(ErrCodePolicyConflict, ErrCatConflict, "operation superseded by newer policy")
	}
	if cmdKey != "" {
		if intent, ok := c.state.PendingIntents[cmdKey]; ok && (intent.RequestDigest != reqDigest ||
			intent.Owner != req.Owner || intent.OperationID != req.OperationID || intent.Action != receipt.Action ||
			intent.Revision != req.Revision || intent.PolicyEpoch != req.PolicyEpoch) {
			return receipt.reject(ErrCodePolicyConflict, ErrCatConflict, "pending command does not match original plan")
		}
		if prev, ok := c.state.Commands[cmdKey]; ok {
			if prev.RequestDigest != "" && prev.RequestDigest != reqDigest {
				return receipt.reject(ErrCodePolicyConflict, ErrCatConflict, "commandId reused with different request content")
			}
			if prev.FailureCode == ErrCodeBlocked {
				return receipt.reject(ErrCodeBlocked, ErrCatConflict, "pending command has been fenced")
			}
			if prev.Success {
				if prev.Phase != receipt.Phase || prev.OperationID != req.OperationID || prev.Owner != req.Owner ||
					prev.Revision != req.Revision || prev.PolicyEpoch != req.PolicyEpoch || len(prev.ResourceResults) != len(req.Items) {
					return receipt.reject(ErrCodePolicyConflict, ErrCatConflict, "cached command scope changed")
				}
				if ownerKey != "" && curFloor > req.Revision && req.Revision > 0 {
					return receipt.reject(ErrCodeStaleRevision, ErrCatConflict, "cached command superseded")
				}
				c.recheckReplay(ctx, req, receipt)
				return false
			}
		}
	}

	if ownerKey != "" {
		if req.Revision > 0 && curFloor > 0 && req.Revision < curFloor {
			return receipt.reject(ErrCodeStaleRevision, ErrCatConflict, fmt.Sprintf("stale revision %d < floor %d", req.Revision, curFloor))
		}
		if req.ExpectedRevision > 0 && curFloor != req.ExpectedRevision {
			return receipt.reject(ErrCodeStaleRevision, ErrCatConflict, fmt.Sprintf("expectedRevision %d != observed %d", req.ExpectedRevision, curFloor))
		}
		if req.PolicyEpoch > 0 && curPolicyEpoch > 0 && req.PolicyEpoch < curPolicyEpoch {
			return receipt.reject(ErrCodePolicyConflict, ErrCatConflict, fmt.Sprintf("stale policyEpoch %d < current %d", req.PolicyEpoch, curPolicyEpoch))
		}
	}
	return true
}

func (c *Coordinator) sessionMatches(req PlanRequest) bool {
	if c.authNodeID > 0 {
		return c.sessionID != "" && req.SessionID == c.sessionID && req.NodeID == c.authNodeID
	}
	return req.SessionID == "" || c.sessionID == "" || c.sessionID == req.SessionID
}

// A replay must not grant a fresh lease or reuse evidence from before a fence,
// target change or loss of the table. Read current state without applying it.
func (c *Coordinator) recheckReplay(ctx context.Context, req PlanRequest, receipt *PlanReceipt) {
	if failed := c.ensureProtocols(ctx); len(failed) > 0 {
		for _, it := range req.Items {
			if it.Transport == "tcp" && failed[it.Family] {
				receipt.reject(ErrCodeReadbackMismatch, ErrCatUnconfirmed, "protocol guard mismatch")
				return
			}
		}
	}
	intent := IntentRecord{CreatedAt: receipt.ObservedAt, PolicyEpoch: req.PolicyEpoch}
	leases := make(map[uint16]int, len(req.Items))
	for _, it := range req.Items {
		pi, ok := c.state.Items[it.ResourceID]
		if !ok || pi.Item.Generation != it.Generation || pi.Item.Draining ||
			(receipt.Phase == "PREPARED" && pi.State != "prepared") ||
			(receipt.Phase == "ACTIVE" && (pi.State != "active" || pi.LeaseUntil <= receipt.ObservedAt)) {
			receipt.reject(ErrCodeStaleRevision, ErrCatConflict, "cached resource is no longer in the requested phase")
			return
		}
		if it.Engine == "" {
			it.Engine = EngineNftables
		}
		leaseDeadline(&it, req, receipt.ObservedAt)
		if receipt.Phase == "PREPARED" {
			it.Paused = true
		}
		if ComputePlanDigest([]PlanItem{it}) != ComputePlanDigest([]PlanItem{pi.Item}) {
			receipt.reject(ErrCodePolicyConflict, ErrCatConflict, "cached resource configuration changed")
			return
		}
		intent.NewItems = append(intent.NewItems, pi)
		if !it.Paused {
			leases[pi.Token] = 1
		}
	}
	snap, err := c.backend.Inspect(ctx, c.state.InstanceID)
	if err != nil {
		receipt.reject(ErrCodeApplyUnconfirmed, ErrCatUnconfirmed, err.Error())
		receipt.Retryable = true
		return
	}
	rows, verified := snap.checkApplied(intent, leases)
	receipt.ResourceResults = rows
	if !verified {
		receipt.reject(ErrCodeReadbackMismatch, ErrCatUnconfirmed, "replay readback mismatch")
		receipt.Retryable = true
		return
	}
	receipt.ActualDigest = snap.Digest
	if receipt.ActualDigest == "" {
		receipt.reject(ErrCodeReadbackMismatch, ErrCatUnconfirmed, "missing kernel digest")
		return
	}
	receipt.Success, receipt.Complete = true, true
}

func (c *Coordinator) validatePlanItems(req PlanRequest, receipt *PlanReceipt) bool {
	if len(req.Items) == 0 {
		return receipt.reject(ErrCodeInvalidPlan, ErrCatDefiniteNotApplied, "plan items must not be empty")
	}

	seenIDs := make(map[string]bool)
	for key, intent := range c.state.PendingIntents {
		if key == receipt.CommandID {
			continue
		}
		for id := range intent.AllocatedTokens {
			seenIDs[id] = true
		}
	}
	for _, rawItem := range req.Items {
		existing, ok := c.state.Items[rawItem.ResourceID]
		if seenIDs[rawItem.ResourceID] || (req.Owner.ID > 0 && (rawItem.OwnerID != req.Owner.ID || rawItem.OwnerKind != req.Owner.Kind)) ||
			(ok && (existing.Item.OwnerID != rawItem.OwnerID || existing.Item.OwnerKind != rawItem.OwnerKind)) {
			return receipt.reject(ErrCodeInvalidPlan, ErrCatDefiniteNotApplied, "duplicate resource or owner mismatch")
		}
		seenIDs[rawItem.ResourceID] = true
		if ok {
			if rawItem.Generation > 0 && existing.Item.Generation > rawItem.Generation {
				return receipt.reject(ErrCodeStaleRevision, ErrCatConflict, fmt.Sprintf("stale generation %d < existing %d for %s", rawItem.Generation, existing.Item.Generation, rawItem.ResourceID))
			}
		}
		if _, err := healthMonitor(rawItem); err != nil {
			return receipt.reject(ErrCodeInvalidPlan, ErrCatDefiniteNotApplied, err.Error())
		}
		if code, err := ValidatePlanItem(rawItem); err != nil {
			return receipt.reject(code, ErrCatDefiniteNotApplied, err.Error())
		}
	}
	return true
}

type stagedPlan struct {
	state  LocalState
	tokens *TokenAllocator
	intent IntentRecord
}

func leaseDeadline(it *PlanItem, req PlanRequest, now int64) int64 {
	leaseSec := it.LeaseSeconds
	if leaseSec <= 0 {
		leaseSec = req.LeaseSeconds
	}
	if leaseSec <= 0 {
		if it.Billing == "account" {
			leaseSec = defaultQuotaLeaseSec
		} else {
			leaseSec = defaultChainLeaseSec
		}
	}
	maxLease := defaultChainLeaseSec
	if it.Billing == "account" {
		maxLease = defaultQuotaLeaseSec
	}
	leaseSec = min(leaseSec, maxLease)
	it.LeaseSeconds = leaseSec
	until := now + int64(leaseSec)*1000
	if req.LeaseUntil > 0 {
		return min(until, req.LeaseUntil)
	}
	return until
}

func (c *Coordinator) stagePlan(req PlanRequest, activate bool, receipt *PlanReceipt) *stagedPlan {
	tokCopy := c.tokens.Clone()
	nextState := cloneLocalState(c.state)
	fencedMap := make(map[uint16]bool, len(nextState.FencedTokens))
	for _, ft := range nextState.FencedTokens {
		fencedMap[ft] = true
	}

	allocatedTokens := make(map[string]uint16, len(req.Items))
	prevItems := make(map[string]PersistedItem)
	newItems := make([]PersistedItem, 0, len(req.Items))

	type listenerKey struct {
		kind     string
		id       int64
		family   int
		protocol string
		ip       string
		port     int
	}
	listener := func(p PlanItem) listenerKey {
		return listenerKey{p.OwnerKind, p.OwnerID, p.Family, p.Transport, NormalizeAddr(p.Listen.IP), p.Listen.Port}
	}
	previous := make(map[listenerKey]string)
	for id, p := range c.state.Items {
		if p.State == "active" {
			previous[listener(p.Item)] = id
		}
	}
	for _, rawItem := range req.Items {
		it := rawItem
		if it.Engine == "" {
			it.Engine = EngineNftables
		}
		if prev, hadPrev := nextState.Items[it.ResourceID]; hadPrev {
			if it.Family != prev.Item.Family || it.Transport != prev.Item.Transport || it.MeterEpoch != prev.Item.MeterEpoch || it.BindingID != prev.Item.BindingID {
				receipt.reject(ErrCodePolicyConflict, ErrCatConflict, "resource replacement requires a new resource id")
				return nil
			}
			prevItems[it.ResourceID] = prev
		}
		tok, err := tokCopy.Allocate(it)
		if err != nil {
			receipt.reject(ErrCodeInsufficientPort, ErrCatDefiniteNotApplied, err.Error())
			return nil
		}
		allocatedTokens[it.ResourceID] = tok

		leaseUntil := leaseDeadline(&it, req, receipt.ObservedAt)
		if activate && !it.Paused && leaseUntil < receipt.ObservedAt+1000 {
			receipt.reject(ErrCodePolicyConflict, ErrCatConflict, "activation deadline already expired")
			return nil
		}
		stateStr := "prepared"
		if !activate {
			if old, ok := nextState.Items[it.ResourceID]; ok && old.State == "active" {
				receipt.reject(ErrCodePolicyConflict, ErrCatConflict, "prepare requires a new resource generation")
				return nil
			}
			it.Paused = true
		} else if it.Paused {
			stateStr = "paused"
		} else if it.Draining {
			stateStr = "draining"
		} else {
			stateStr = "active"
			delete(fencedMap, tok)
		}

		pi := PersistedItem{
			Item:       it,
			Token:      tok,
			State:      stateStr,
			LeaseUntil: leaseUntil,
		}
		if prev, ok := prevItems[it.ResourceID]; ok {
			pi.rememberDestinations(prev)
		}
		// Switch ingress and drain the preceding generation in one backend change.
		if stateStr == "active" && it.OwnerID > 0 {
			if id, ok := previous[listener(it)]; ok && id != it.ResourceID {
				old := nextState.Items[id]
				if old.Item.Generation < it.Generation {
					old.Item.Draining = true
					old.State = "draining"
					nextState.Items[id] = old
				}
			}
		}
		nextState.Items[it.ResourceID] = pi
		newItems = append(newItems, pi)
	}

	nextState.FencedTokens = nextState.FencedTokens[:0]
	for tok := range fencedMap {
		nextState.FencedTokens = append(nextState.FencedTokens, tok)
	}

	intentKey := receipt.CommandID
	if intentKey == "" {
		intentKey = fmt.Sprintf("anon-%d-%s", receipt.ObservedAt, req.Items[0].ResourceID)
	}
	intent := IntentRecord{
		InstanceID:      c.state.InstanceID,
		CommandID:       intentKey,
		Action:          receipt.Action,
		OperationID:     req.OperationID,
		Owner:           req.Owner,
		Revision:        req.Revision,
		PolicyEpoch:     req.PolicyEpoch,
		RequestDigest:   receipt.RequestDigest,
		CreatedAt:       receipt.ObservedAt,
		State:           "PENDING",
		AllocatedTokens: allocatedTokens,
		NewItems:        newItems,
		PrevItems:       prevItems,
	}
	return &stagedPlan{state: nextState, tokens: tokCopy, intent: intent}
}

func (c *Coordinator) abortStaged(intent IntentRecord, openedPorts []int) {
	for _, p := range openedPorts {
		c.tcpProbe.StopListener(p)
	}
	if _, retry := c.state.PendingIntents[intent.CommandID]; c.wal != nil && !retry {
		intent.State = "ABORTED"
		_ = c.wal.Append(intent)
	}
}

func (c *Coordinator) keepPending(intent IntentRecord) {
	if c.state.PendingIntents == nil {
		c.state.PendingIntents = make(map[string]IntentRecord)
	}
	c.state.SnapshotGen++
	c.state.PendingIntents[intent.CommandID] = intent
	if err := c.tokens.reserveIntent(intent); err != nil {
		c.journalCorrupt, c.journalErr = true, err
	}
	c.state.Tokens = c.tokens.Snapshot()
}

func (c *Coordinator) applyStaged(ctx context.Context, plan *stagedPlan, receipt PlanReceipt) PlanReceipt {
	intent := plan.intent
	if receipt.CommandID == "" {
		receipt.CommandID = intent.CommandID
	}
	if c.wal != nil {
		// Bind even the first uncertain operation to a durable instance identity.
		if !c.journalExisted {
			if err := c.journal.Save(c.state); err != nil {
				receipt.reject(ErrCodeJournalFailed, ErrCatDefiniteNotApplied, err.Error())
				return receipt
			}
			c.journalExisted = true
		}
		if err := c.wal.Append(intent); err != nil {
			receipt.FailureCode = ErrCodeJournalFailed
			receipt.ErrorCategory = ErrCatDefiniteNotApplied
			receipt.Message = "wal append failed: " + err.Error()
			return receipt
		}
	}

	// Track newly opened probe ports so we can roll them back on definite failure
	existingProbePorts := make(map[int]bool)
	for _, pi := range c.state.Items {
		if pi.State != "retired" && pi.Item.ProbePort > 0 {
			existingProbePorts[pi.Item.ProbePort] = true
		}
	}
	var openedPorts []int
	for _, pi := range intent.NewItems {
		if pi.Item.ProbePort > 0 {
			if pErr := c.tcpProbe.EnsureListener(pi.Item.Listen.IP, pi.Item.ProbePort); pErr != nil {
				c.abortStaged(intent, openedPorts)
				receipt.FailureCode = ErrCodePortInUse
				receipt.ErrorCategory = ErrCatDefiniteNotApplied
				receipt.Message = fmt.Sprintf("probe listener port %d failed: %v", pi.Item.ProbePort, pErr)
				return receipt
			}
			if !existingProbePorts[pi.Item.ProbePort] {
				openedPorts = append(openedPorts, pi.Item.ProbePort)
				existingProbePorts[pi.Item.ProbePort] = true
			}
		}
	}
	appliedList, leaseMap := plan.state.kernelPlan(receipt.ObservedAt, intent.CommandID)
	if err := c.backend.Apply(ctx, c.state.InstanceID, appliedList, plan.state.FencedTokens, leaseMap); err != nil {
		code := classifyBackendErr(err)
		receipt.FailureCode = code
		receipt.Message = err.Error()
		if code == ErrCodeTableNotOwned || code == ErrCodeInvalidPlan || code == ErrCodeFamilyMismatch || code == ErrCodePortInUse || code == ErrCodePolicyConflict {
			c.abortStaged(intent, openedPorts)
			receipt.ErrorCategory = ErrCatDefiniteNotApplied
			receipt.Retryable = false
			return receipt
		}
		c.keepPending(intent)
		if code == ErrCodeCleanupPending {
			receipt.ErrorCategory = ErrCatCleanupPending
		} else {
			receipt.ErrorCategory = ErrCatUnconfirmed
		}
		receipt.Retryable = true
		return receipt
	}

	snap, err := c.backend.Inspect(ctx, c.state.InstanceID)
	if err != nil {
		c.keepPending(intent)
		receipt.FailureCode = ErrCodeApplyUnconfirmed
		receipt.ErrorCategory = ErrCatUnconfirmed
		receipt.Message = "apply succeeded but kernel readback failed: " + err.Error()
		receipt.Retryable = true
		return receipt
	}

	results, ok := snap.checkApplied(intent, leaseMap)
	receipt.ResourceResults = results
	if !ok || snap.Digest == "" {
		c.keepPending(intent)
		receipt.reject(ErrCodeReadbackMismatch, ErrCatUnconfirmed, "kernel readback did not confirm all requested resources")
		receipt.Retryable = true
		return receipt
	}
	return c.commitStaged(plan, receipt, snap.Digest)
}

func (snap InspectSnapshot) checkApplied(intent IntentRecord, leases map[uint16]int) ([]ResourceStatus, bool) {
	results := make([]ResourceStatus, 0, len(intent.NewItems))
	allVerified := true
	for _, pi := range intent.NewItems {
		cr := snap.Counters[pi.Token]
		present := snap.TokensPresent[pi.Token]
		fenced := snap.FencedTokens[pi.Token] || pi.Item.Paused
		observedTarget, reason := snap.verify(pi, leases[pi.Token] > 0)
		if reason != "" {
			allVerified = false
		}
		results = append(results, ResourceStatus{
			ResourceID:     pi.Item.ResourceID,
			Token:          pi.Token,
			Present:        present,
			RawD:           strconv.FormatUint(cr.OrigBytes, 10),
			RawU:           strconv.FormatUint(cr.ReplyBytes, 10),
			LeaseRemaining: maxInt64(0, (pi.LeaseUntil-intent.CreatedAt)/1000),
			Generation:     pi.Item.Generation,
			PolicyEpoch:    intent.PolicyEpoch,
			Fenced:         fenced,
			Draining:       pi.Item.Draining,
			ObservedTarget: observedTarget,
			Verified:       reason == "",
			Reason:         reason,
		})
	}
	return results, allVerified
}

func (c *Coordinator) commitStaged(plan *stagedPlan, receipt PlanReceipt, digest string) PlanReceipt {
	nextState, intent := plan.state, plan.intent
	ownerKey := ownerKeyOf(intent.Owner)
	delete(nextState.PendingIntents, intent.CommandID)
	nextState.Tokens = plan.tokens.Snapshot()
	nextState.SnapshotGen++
	if ownerKey != "" {
		if intent.Revision > nextState.OwnerFloors[ownerKey] {
			nextState.OwnerFloors[ownerKey] = intent.Revision
		}
		if intent.PolicyEpoch > nextState.OwnerPolicyEpochs[ownerKey] {
			nextState.OwnerPolicyEpochs[ownerKey] = intent.PolicyEpoch
		}
	}
	receipt.Success = true
	if ownerKey != "" && nextState.OwnerFloors[ownerKey] > receipt.ObservedRevision {
		receipt.ObservedRevision = nextState.OwnerFloors[ownerKey]
	}
	if digest != "" {
		receipt.ActualDigest = digest
	} else {
		receipt.reject(ErrCodeReadbackMismatch, ErrCatUnconfirmed, "missing kernel digest")
		return receipt
	}
	receipt.SnapshotGeneration = nextState.SnapshotGen
	receipt.Complete = true
	if receipt.CommandID != "" {
		nextState.Commands[receipt.CommandID] = receipt
	}
	pruneCompletedCommands(&nextState)

	if c.journal != nil && c.journal.Path() != "" {
		if err := c.journal.SaveWithBackup(nextState); err != nil {
			c.keepPending(intent)
			receipt.Success = false
			receipt.FailureCode = ErrCodeJournalFailed
			receipt.ErrorCategory = ErrCatUnconfirmed
			receipt.Message = "journal checkpoint save failed: " + err.Error()
			receipt.Retryable = true
			return receipt
		}
	}
	if c.wal != nil {
		if len(nextState.PendingIntents) == 0 {
			_ = c.wal.Truncate()
		} else {
			commitRec := intent
			commitRec.State = "COMMITTED"
			_ = c.wal.Append(commitRec)
		}
	}

	c.state = nextState
	c.tokens = plan.tokens
	return receipt
}

func pruneCompletedCommands(st *LocalState) {
	if len(st.Commands) <= 2048 {
		return
	}
	type kv struct {
		key string
		ts  int64
	}
	var list []kv
	for k, v := range st.Commands {
		list = append(list, kv{k, v.ObservedAt})
	}
	sort.Slice(list, func(i, j int) bool { return list[i].ts < list[j].ts })
	drop := len(list) - 1024
	for i := 0; i < drop; i++ {
		delete(st.Commands, list[i].key)
	}
}

// InspectPlan reads live kernel objects, counters, pending intents, and conntrack flow counts.
func (c *Coordinator) InspectPlan(ctx context.Context, req PlanRequest) PlanReceipt {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now().UnixMilli()
	receipt := PlanReceipt{
		OperationID:        req.OperationID,
		CommandID:          BuildCommandKey("inspect", req),
		Action:             "inspect",
		NodeID:             c.nodeID,
		InstanceID:         c.state.InstanceID,
		SessionID:          c.sessionID,
		BootID:             c.state.BootID,
		NetNS:              c.state.NetNS,
		Owner:              req.Owner,
		Revision:           req.Revision,
		ObservedRevision:   c.state.OwnerFloors[ownerKeyOf(req.Owner)],
		PolicyEpoch:        req.PolicyEpoch,
		Phase:              "INSPECTED",
		ObservedAt:         now,
		SnapshotGeneration: c.state.SnapshotGen,
	}
	if c.journalCorrupt || !c.sessionMatches(req) || (req.NodeID != 0 && c.nodeID != 0 && req.NodeID != c.nodeID) {
		receipt.reject(ErrCodeApplyUnconfirmed, ErrCatUnconfirmed, "inspection identity or local state unavailable")
		return receipt
	}

	failedProtocols := c.ensureProtocols(ctx)
	receipt.SnapshotGeneration = c.state.SnapshotGen
	snap, err := c.backend.Inspect(ctx, c.state.InstanceID)
	if err != nil {
		receipt.FailureCode = classifyBackendErr(err)
		receipt.ErrorCategory = ErrCatUnconfirmed
		receipt.Message = err.Error()
		receipt.Retryable = true
		return receipt
	}
	pendingByRID := make(map[string]*IntentRecord)
	for key := range c.state.PendingIntents {
		intent := c.state.PendingIntents[key]
		for _, pi := range intent.NewItems {
			pendingByRID[pi.Item.ResourceID] = &intent
		}
	}

	targetIDs := append([]string(nil), req.ResourceIDs...)
	if len(targetIDs) == 0 {
		for _, it := range req.Items {
			targetIDs = append(targetIDs, it.ResourceID)
		}
	}
	if len(targetIDs) == 0 && req.OperationID != "" {
		seen := make(map[string]struct{})
		for _, intent := range c.state.PendingIntents {
			if intent.OperationID == req.OperationID {
				for _, pi := range intent.NewItems {
					if _, exists := seen[pi.Item.ResourceID]; !exists {
						seen[pi.Item.ResourceID] = struct{}{}
						targetIDs = append(targetIDs, pi.Item.ResourceID)
					}
				}
			}
		}
		sort.Strings(targetIDs)
	}
	if len(targetIDs) == 0 {
		targetIDs = sortedKeys(c.state.Items)
		for rid := range pendingByRID {
			if _, ok := c.state.Items[rid]; !ok {
				targetIDs = append(targetIDs, rid)
			}
		}
		sort.Strings(targetIDs)
	}

	totalCount := len(targetIDs)
	start := 0
	if (req.SnapshotGeneration != 0 || req.Cursor != "") && req.SnapshotGeneration != c.state.SnapshotGen {
		receipt.reject(ErrCodePolicyConflict, ErrCatConflict, "inspection snapshot changed")
		return receipt
	}
	if req.Cursor != "" {
		idx, parseErr := strconv.Atoi(req.Cursor)
		if parseErr != nil || idx < 0 || idx > totalCount {
			receipt.reject(ErrCodeInvalidPlan, ErrCatDefiniteNotApplied, "invalid inspection cursor")
			return receipt
		}
		start = idx
	}
	end := totalCount
	var nextCursor string
	complete := true
	if req.PageSize > 0 && req.PageSize < totalCount-start {
		end = start + req.PageSize
		nextCursor = strconv.Itoa(end)
		complete = false
	}

	allFlows, listErr := c.backend.ListConntrack(ctx)
	if listErr != nil {
		receipt.FailureCode = ErrCodeApplyUnconfirmed
		receipt.ErrorCategory = ErrCatUnconfirmed
		receipt.Message = listErr.Error()
		return receipt
	}
	grouped := make(map[uint16]int64)
	for _, flow := range allFlows {
		grouped[flow.Token]++
	}
	results := make([]ResourceStatus, 0, end-start)
	for _, rid := range targetIDs[start:end] {
		// A pending activation overrides the previous prepared checkpoint.
		// Only the matching operation may recover the original command.
		if pending := pendingByRID[rid]; pending != nil {
			token := pending.AllocatedTokens[rid]
			row := ResourceStatus{ResourceID: rid, Token: token, PendingIntent: true,
				Present: snap.TokensPresent[token], ActiveFlows: grouped[token],
				Generation: pending.Revision, PolicyEpoch: pending.PolicyEpoch}
			if pending.Owner == req.Owner && pending.OperationID == req.OperationID &&
				pending.Revision == req.Revision && pending.PolicyEpoch == req.PolicyEpoch {
				row.PendingCommand, row.PendingDigest = pending.CommandID, pending.RequestDigest
			}
			results = append(results, row)
			continue
		}
		pi, ok := c.state.Items[rid]
		if !ok {
			results = append(results, ResourceStatus{ResourceID: rid, Present: false})
			continue
		}
		cr := snap.Counters[pi.Token]
		obsTarget, reason := snap.verify(pi, true)
		if pi.Item.Transport == "tcp" && failedProtocols[pi.Item.Family] {
			reason = "PROTOCOL_GUARD_UNCONFIRMED"
		}
		if reason != "" {
			receipt.FailureCode = ErrCodeReadbackMismatch
			receipt.ErrorCategory = ErrCatUnconfirmed
			receipt.Message = "kernel readback differs from the stored plan"
			receipt.Retryable = true
		}
		var leaseRem int64
		if snap.LeasedTokens[pi.Token] && pi.LeaseUntil > now {
			leaseRem = maxInt64(1, (pi.LeaseUntil-now)/1000)
		}
		results = append(results, ResourceStatus{
			ResourceID:     rid,
			Token:          pi.Token,
			Present:        snap.TokensPresent[pi.Token],
			Verified:       reason == "" && snap.StructuredReadback,
			Reason:         reason,
			State:          pi.State,
			ActiveFlows:    grouped[pi.Token],
			RawD:           strconv.FormatUint(cr.OrigBytes, 10),
			RawU:           strconv.FormatUint(cr.ReplyBytes, 10),
			LeaseRemaining: leaseRem,
			LeaseUntil:     pi.LeaseUntil,
			PolicyEpoch:    c.state.OwnerPolicyEpochs[ownerKeyOf(OwnerRef{Kind: pi.Item.OwnerKind, ID: pi.Item.OwnerID})],
			Generation:     pi.Item.Generation,
			Fenced:         snap.FencedTokens[pi.Token] || pi.Item.Paused,
			Draining:       pi.State == "draining",
			ObservedTarget: obsTarget,
		})
	}

	receipt.Success = receipt.FailureCode == ""
	receipt.TotalCount = totalCount
	receipt.NextCursor = nextCursor
	receipt.Complete = complete
	if !snap.StructuredReadback || snap.Digest == "" {
		receipt.reject(ErrCodeReadbackMismatch, ErrCatUnconfirmed, "missing structured inspection or kernel digest")
		return receipt
	}
	receipt.ActualDigest = snap.Digest
	receipt.ResourceResults = results
	return receipt
}

func cancelPending(st *LocalState, key string, intent IntentRecord, now int64) {
	st.Commands[key] = PlanReceipt{CommandID: key, RequestDigest: intent.RequestDigest,
		FailureCode: ErrCodeBlocked, ObservedAt: now}
	delete(st.PendingIntents, key)
}

func (c *Coordinator) finishCancelled(cancelled []IntentRecord) {
	if c.wal == nil || len(cancelled) == 0 {
		return
	}
	for _, intent := range cancelled {
		intent.State = "ABORTED"
		_ = c.wal.Append(intent)
	}
	if len(c.state.PendingIntents) == 0 {
		_ = c.wal.Truncate()
	}
}

// Pair switches use a fresh operation ID on every attempt. If a switch lost
// its kernel ACK, restore the last checkpoint before accepting another pair.
// A deployment has its own durable panel operation and must be replayed there.
func (c *Coordinator) recoverSwitches(ctx context.Context) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.journalCorrupt || len(c.state.PendingIntents) == 0 || ctx.Err() != nil {
		return
	}
	now := time.Now().UnixMilli()
	next := cloneLocalState(c.state)
	var cancelled []IntentRecord
recoverIntent:
	for key, intent := range next.PendingIntents {
		if intent.Owner.Kind != "chain" || intent.Action != "activate" || !strings.HasPrefix(intent.OperationID, "switch-") {
			continue
		}
		for _, candidate := range intent.NewItems {
			id := candidate.Item.ResourceID
			old, ok := next.Items[id]
			if !ok || old.Token != candidate.Token || old.Item.Generation != intent.Revision ||
				old.Item.OwnerID != intent.Owner.ID || old.Item.OwnerKind != intent.Owner.Kind {
				continue recoverIntent
			}
		}
		for _, candidate := range intent.NewItems {
			id := candidate.Item.ResourceID
			old := next.Items[id]
			// A short-lived mapping may have established flows before the rollback.
			old.rememberDestinations(candidate)
			next.Items[id] = old
		}
		cancelPending(&next, key, intent, now)
		cancelled = append(cancelled, intent)
	}
	if len(cancelled) == 0 {
		return
	}
	next.SnapshotGen++
	pruneCompletedCommands(&next)
	active, leases := next.kernelPlan(now, "")
	if err := c.backend.Apply(ctx, next.InstanceID, active, next.FencedTokens, leases); err != nil {
		return
	}
	snap, err := c.backend.Inspect(ctx, next.InstanceID)
	if err != nil {
		return
	}
	for _, intent := range cancelled {
		for _, candidate := range intent.NewItems {
			old := next.Items[candidate.Item.ResourceID]
			if _, reason := snap.verify(old, leases[old.Token] > 0); reason != "" {
				return
			}
		}
	}
	if c.journal != nil && c.journal.Path() != "" && c.journal.SaveWithBackup(next) != nil {
		return
	}
	c.state = next
	c.finishCancelled(cancelled)
}

// AbortPlan removes only prepared candidates. Unresolved writes require reconciliation.
func (c *Coordinator) AbortPlan(ctx context.Context, req PlanRequest) PlanReceipt {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now().UnixMilli()
	receipt := PlanReceipt{
		OperationID: req.OperationID,
		CommandID:   BuildCommandKey("abort", req),
		Action:      "abort",
		NodeID:      c.nodeID,
		InstanceID:  c.state.InstanceID,
		SessionID:   c.sessionID,
		BootID:      c.state.BootID,
		Owner:       req.Owner,
		Revision:    req.Revision,
		PolicyEpoch: req.PolicyEpoch,
		Phase:       "ABORTED",
		ObservedAt:  now,
	}

	if !c.checkResourceScope(req, &receipt) {
		return receipt
	}
	nextState := cloneLocalState(c.state)
	tokCopy := c.tokens.Clone()
	var results []ResourceStatus
	var stopProbePorts []int
	for _, rid := range req.ResourceIDs {
		pi, ok := nextState.Items[rid]
		if !ok {
			results = append(results, ResourceStatus{ResourceID: rid, Present: false})
			continue
		}
		for _, batch := range c.state.PendingBatches {
			if batch.ResourceID == rid {
				receipt.reject(ErrCodeCleanupPending, ErrCatCleanupPending, "awaiting usage before abort")
				return receipt
			}
		}
		if pi.State != "prepared" {
			results = append(results, ResourceStatus{
				ResourceID: rid,
				Token:      pi.Token,
				Present:    true,
				Reason:     "NOT_PREPARED_CANNOT_ABORT",
			})
			continue
		}
		if pi.Item.ProbePort > 0 {
			stopProbePorts = append(stopProbePorts, pi.Item.ProbePort)
		}
		delete(nextState.Items, rid)
		for key, meter := range nextState.MeterBaselines {
			if meter.ResourceID == rid {
				delete(nextState.MeterBaselines, key)
			}
		}
		keep := nextState.FencedTokens[:0]
		for _, tok := range nextState.FencedTokens {
			if tok != pi.Token {
				keep = append(keep, tok)
			}
		}
		nextState.FencedTokens = keep
		if tok, marked := tokCopy.MarkTombstone(rid); marked {
			tokCopy.ReleaseTombstone(tok)
		}
		results = append(results, ResourceStatus{ResourceID: rid, Token: pi.Token, Present: false})
	}

	appliedList, leaseMap := nextState.kernelPlan(now, "")
	if err := c.backend.Apply(ctx, nextState.InstanceID, appliedList, nextState.FencedTokens, leaseMap); err != nil {
		receipt.FailureCode = classifyBackendErr(err)
		receipt.ErrorCategory = ErrCatUnconfirmed
		receipt.Message = err.Error()
		receipt.Retryable = true
		return receipt
	}
	nextState.Tokens = tokCopy.Snapshot()
	nextState.SnapshotGen++
	if c.journal != nil && c.journal.Path() != "" {
		if err := c.journal.SaveWithBackup(nextState); err != nil {
			receipt.FailureCode = ErrCodeJournalFailed
			receipt.ErrorCategory = ErrCatUnconfirmed
			receipt.Message = err.Error()
			receipt.Retryable = true
			return receipt
		}
	}
	c.state = nextState
	c.tokens = tokCopy
	c.stopUnusedProbes(stopProbePorts)
	receipt.Success = true
	receipt.ResourceResults = results
	return receipt
}

// The same token can serve several successive targets while established flows
// retain their original NAT bindings. Keep that history out of the active pool.
func (pi *PersistedItem) rememberDestinations(old PersistedItem) {
	if pi.Token != old.Token || pi.Item.Transport != old.Item.Transport ||
		pi.Item.Family != old.Item.Family || pi.Item.Listen != old.Item.Listen {
		return
	}
	seen := make(map[EndpointAddr]bool)
	for _, ep := range pi.PriorDestinations {
		seen[ep] = true
	}
	if pi.Item.Next != nil {
		seen[*pi.Item.Next] = true
	}
	for _, t := range pi.Item.Targets {
		seen[EndpointAddr{IP: t.IP, Port: t.Port}] = true
	}
	add := func(ep EndpointAddr) {
		if !seen[ep] {
			pi.PriorDestinations = append(pi.PriorDestinations, ep)
			seen[ep] = true
		}
	}
	for _, ep := range old.PriorDestinations {
		add(ep)
	}
	if old.Item.Next != nil {
		add(*old.Item.Next)
	}
	for _, t := range old.Item.Targets {
		add(EndpointAddr{IP: t.IP, Port: t.Port})
	}
}

func (pi PersistedItem) cleanupItem() PlanItem {
	item := pi.Item
	if len(pi.PriorDestinations) == 0 {
		return item
	}
	item.Targets = append([]TargetSpec(nil), item.Targets...)
	for _, ep := range pi.PriorDestinations {
		item.Targets = append(item.Targets, TargetSpec{IP: ep.IP, Port: ep.Port})
	}
	return item
}

// cleanupFlows runs under c.mu after admission has stopped. Never authorize
// release from a pre-delete dump or from a partially failed cleanup.
func (c *Coordinator) cleanupFlows(ctx context.Context, req PlanRequest) (map[uint16]int64, error) {
	items := make(map[uint16]PlanItem, len(req.ResourceIDs))
	for _, rid := range req.ResourceIDs {
		if pi, ok := c.state.Items[rid]; ok {
			items[pi.Token] = pi.cleanupItem()
		}
	}
	if len(items) == 0 {
		return nil, nil
	}
	if req.DeleteConntrack {
		if err := c.backend.DeleteConntrack(ctx, items); err != nil {
			return nil, fmt.Errorf("CONNTRACK_DELETE_FAILED: %w", err)
		}
	}
	flows, err := c.backend.ListConntrack(ctx)
	if err != nil {
		return nil, fmt.Errorf("CONNTRACK_LIST_FAILED: %w", err)
	}
	remaining := make(map[uint16]int64)
	for _, f := range flows {
		if _, ok := items[f.Token]; ok {
			remaining[f.Token]++
		}
	}
	return remaining, nil
}

// FenceService immediately stops new inbound connections AND drops established flows (original & reply)
// for the requested resources, optionally deleting exact matching conntrack entries.
func (c *Coordinator) FenceService(ctx context.Context, req PlanRequest) PlanReceipt {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now().UnixMilli()
	receipt := PlanReceipt{
		OperationID: req.OperationID,
		CommandID:   BuildCommandKey("fence", req),
		Action:      "fence",
		NodeID:      c.nodeID,
		InstanceID:  c.state.InstanceID,
		SessionID:   c.sessionID,
		BootID:      c.state.BootID,
		Owner:       req.Owner,
		Revision:    req.Revision,
		PolicyEpoch: req.PolicyEpoch,
		Phase:       "FENCED",
		ObservedAt:  now,
	}

	nextState := cloneLocalState(c.state)
	if !c.checkResourceScope(req, &receipt) {
		return receipt
	}
	if epoch := c.state.OwnerPolicyEpochs[ownerKeyOf(req.Owner)]; epoch > req.PolicyEpoch && (req.Schema >= 2 || req.PolicyEpoch > 0) {
		receipt.reject(ErrCodePolicyConflict, ErrCatConflict, "superseded policy epoch")
		return receipt
	}
	// A revocation can race the ACK of a deployment. Adopt the entire
	// pending batch directly into a fenced checkpoint, never as active.
	var cancelled []IntentRecord
	for key, intent := range nextState.PendingIntents {
		for _, rid := range req.ResourceIDs {
			if _, found := intent.AllocatedTokens[rid]; !found {
				continue
			}
			for _, pi := range intent.NewItems {
				nextState.Items[pi.Item.ResourceID] = pi
			}
			cancelPending(&nextState, key, intent, now)
			cancelled = append(cancelled, intent)
			break
		}
	}
	var fenceTokens []uint16
	fencedMap := make(map[uint16]bool, len(nextState.FencedTokens))
	for _, t := range nextState.FencedTokens {
		fencedMap[t] = true
	}
	results := make([]ResourceStatus, 0, len(req.ResourceIDs))
	for _, rid := range req.ResourceIDs {
		pi, ok := nextState.Items[rid]
		if !ok {
			results = append(results, ResourceStatus{ResourceID: rid, Present: false, Reason: "NOT_FOUND"})
			continue
		}
		pi.Item.Paused = true
		if pi.State != "prepared" {
			pi.State = "paused"
		}
		nextState.Items[rid] = pi
		fenceTokens = append(fenceTokens, pi.Token)
		fencedMap[pi.Token] = true
		results = append(results, ResourceStatus{ResourceID: rid, Token: pi.Token, Present: true, Fenced: true})
	}

	nextState.FencedTokens = nextState.FencedTokens[:0]
	for tok := range fencedMap {
		nextState.FencedTokens = append(nextState.FencedTokens, tok)
	}

	ownerKey := ownerKeyOf(req.Owner)
	if ownerKey != "" && req.PolicyEpoch > nextState.OwnerPolicyEpochs[ownerKey] {
		nextState.OwnerPolicyEpochs[ownerKey] = req.PolicyEpoch
	}
	// Never publish an older active plan after a partial fence. Keep retrying the
	// local deny independently of acknowledgement and durable storage.
	nextState.SnapshotGen++
	c.state = nextState
	for _, tok := range fenceTokens {
		c.retryFences = addFence(c.retryFences, tok)
	}
	var checkpointErr error
	if c.journal != nil && c.journal.Path() != "" {
		checkpointErr = c.journal.SaveWithBackup(nextState)
		c.checkpointDirty = checkpointErr != nil
	}
	if checkpointErr == nil {
		c.finishCancelled(cancelled)
	}
	if len(cancelled) > 0 {
		// The apply may have stopped before creating all counters. Restore
		// the objects without a lease so they can be settled and retired.
		applied, leases := nextState.kernelPlan(now, "")
		if err := c.backend.Apply(ctx, nextState.InstanceID, applied, nextState.FencedTokens, leases); err != nil {
			receipt.reject(classifyBackendErr(err), ErrCatUnconfirmed, err.Error())
			receipt.Retryable = true
			return receipt
		}
	}
	if err := c.backend.FenceTokens(ctx, nextState.InstanceID, fenceTokens, nil); err != nil {
		receipt.FailureCode = classifyBackendErr(err)
		receipt.ErrorCategory = ErrCatUnconfirmed
		receipt.Message = err.Error()
		receipt.Retryable = true
		return receipt
	}

	if checkpointErr != nil {
		receipt.reject(ErrCodeJournalFailed, ErrCatUnconfirmed, checkpointErr.Error())
		receipt.Retryable = true
		return receipt
	}
	snapshot, err := c.backend.Inspect(ctx, nextState.InstanceID)
	if err == nil {
		for _, tok := range fenceTokens {
			if !snapshot.FencedTokens[tok] {
				err = errors.New("fence readback mismatch")
				break
			}
		}
	}
	if err == nil && req.DeleteConntrack {
		var remaining map[uint16]int64
		remaining, err = c.cleanupFlows(ctx, req)
		if err == nil && len(remaining) > 0 {
			err = errors.New("active flows after fence")
		}
	}
	receipt.ResourceResults = results
	if err != nil {
		receipt.FailureCode = ErrCodeCleanupPending
		receipt.ErrorCategory = ErrCatCleanupPending
		receipt.Message = err.Error()
		receipt.Retryable = true
		return receipt
	}
	receipt.Success = true
	return receipt
}

// Validate the entire list before the first kernel mutation.
func (c *Coordinator) checkResourceScope(req PlanRequest, receipt *PlanReceipt) bool {
	if c.journalCorrupt {
		return receipt.reject(ErrCodeJournalFailed, ErrCatUnconfirmed, "local journal unavailable")
	}
	bad := len(req.ResourceIDs) == 0 || (req.NodeID != 0 && c.nodeID != 0 && req.NodeID != c.nodeID) ||
		!c.sessionMatches(req) ||
		(req.Schema >= 2 && c.authNodeID > 0 && (req.SessionID == "" || req.Owner.ID <= 0 || req.NodeID != c.authNodeID))
	seen := make(map[string]bool)
	for _, rid := range req.ResourceIDs {
		pi, exists := c.state.Items[rid]
		if rid == "" || seen[rid] || (exists && req.Owner.ID > 0 && (req.Owner.ID != pi.Item.OwnerID || req.Owner.Kind != pi.Item.OwnerKind)) {
			bad = true
			break
		}
		seen[rid] = true
	}
	// An unresolved WAL entry may already have reached the kernel. It is
	// never evidence that the referenced resource is absent.
	for _, intent := range c.state.PendingIntents {
		for id := range intent.AllocatedTokens {
			if seen[id] {
				if !bad && receipt.Action == "fence" && req.Owner == intent.Owner &&
					req.Owner.ID > 0 && req.PolicyEpoch >= intent.PolicyEpoch {
					for _, item := range intent.NewItems {
						if !seen[item.Item.ResourceID] {
							return receipt.reject(ErrCodePolicyConflict, ErrCatConflict, "cannot partially fence a pending batch")
						}
					}
					break
				}
				receipt.Retryable = true
				return receipt.reject(ErrCodeApplyUnconfirmed, ErrCatUnconfirmed, "pending resource must be reconciled first")
			}
		}
	}
	if bad {
		receipt.FailureCode = ErrCodePolicyConflict
		receipt.ErrorCategory = ErrCatConflict
		receipt.Message = "invalid session, resource set or owner"
	}
	return !bad
}

func addFence(tokens []uint16, token uint16) []uint16 {
	for _, t := range tokens {
		if t == token {
			return tokens
		}
	}
	return append(tokens, token)
}

// RetirePlan transitions resources to draining or removes them completely once conntrack flows reach 0
// and final counters have been sampled. Never deletes or releases tokens on conntrack query/delete error.
func (c *Coordinator) RetirePlan(ctx context.Context, req PlanRequest) PlanReceipt {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now().UnixMilli()
	receipt := PlanReceipt{
		OperationID: req.OperationID,
		CommandID:   BuildCommandKey("retire", req),
		Action:      "retire",
		NodeID:      c.nodeID,
		InstanceID:  c.state.InstanceID,
		SessionID:   c.sessionID,
		BootID:      c.state.BootID,
		Owner:       req.Owner,
		Revision:    req.Revision,
		PolicyEpoch: req.PolicyEpoch,
		Phase:       "RETIRED",
		ObservedAt:  now,
	}

	if !c.checkResourceScope(req, &receipt) {
		return receipt
	}
	// Stop admitting flows and persist the drain before sampling for the last time.
	staged := cloneLocalState(c.state)
	dirty := false
	for _, rid := range req.ResourceIDs {
		pi, exists := staged.Items[rid]
		if !exists {
			continue
		}
		// Re-apply the drain on retry too: the previous apply may have failed
		// after the durable checkpoint, before stopping new connections.
		if !pi.Finalized {
			dirty = true
		}
		if !pi.Item.Draining {
			if pi.State != "prepared" {
				pi.State = "draining"
			}
			pi.Item.Draining = true
		}
		if req.DeleteConntrack && !pi.Item.Paused {
			dirty = true
			pi.Item.Paused = true
			staged.FencedTokens = addFence(staged.FencedTokens, pi.Token)
		}
		staged.Items[rid] = pi
	}
	if dirty {
		staged.SnapshotGen++
		desired, leases := staged.kernelPlan(now, "")
		if c.journal != nil && c.journal.Path() != "" {
			if err := c.journal.SaveWithBackup(staged); err != nil {
				receipt.FailureCode = ErrCodeJournalFailed
				receipt.ErrorCategory = ErrCatUnconfirmed
				receipt.Message = err.Error()
				return receipt
			}
		}
		c.state = staged
		if err := c.backend.Apply(ctx, staged.InstanceID, desired, staged.FencedTokens, leases); err != nil {
			receipt.FailureCode = classifyBackendErr(err)
			receipt.ErrorCategory = ErrCatUnconfirmed
			receipt.Message = err.Error()
			return receipt
		}
	}
	// Check the last connection before the final counters. Packets can still
	// arrive on an established flow while the listener is draining.
	remaining, cleanupErr := c.cleanupFlows(ctx, req)
	if err := c.sampleCountersLocked(ctx, now); err != nil {
		receipt.FailureCode = ErrCodeCleanupPending
		receipt.ErrorCategory = ErrCatCleanupPending
		receipt.Message = err.Error()
		return receipt
	}

	nextState := cloneLocalState(c.state)
	tokCopy := c.tokens.Clone()

	var results []ResourceStatus
	var stopProbePorts []int
	cleanupPending := false
	for _, rid := range req.ResourceIDs {
		pi, ok := nextState.Items[rid]
		if !ok {
			results = append(results, ResourceStatus{ResourceID: rid, Present: false})
			continue
		}
		activeFlows := remaining[pi.Token]
		base := c.state.MeterBaselines[fmt.Sprintf("%s:%d", rid, pi.Item.MeterEpoch)]
		unsettled := base.AckedSeq < base.LastSeq || base.Gap
		for _, b := range nextState.PendingBatches {
			if b.ResourceID == rid {
				unsettled = true
				break
			}
		}
		if cleanupErr != nil || activeFlows > 0 || unsettled {
			cleanupPending = true
			pi.Item.Draining = true
			if pi.State != "prepared" {
				pi.State = "draining"
			}
			nextState.Items[rid] = pi
			reason := "ACTIVE_FLOWS_REMAINING"
			if unsettled {
				reason = "USAGE_PENDING"
			}
			if cleanupErr != nil {
				activeFlows = -1
				reason = cleanupErr.Error()
			}
			results = append(results, ResourceStatus{
				ResourceID:  rid,
				Token:       pi.Token,
				Present:     true,
				ActiveFlows: activeFlows,
				Draining:    true,
				Reason:      reason,
			})
			continue
		}
		if pi.Item.ProbePort > 0 {
			stopProbePorts = append(stopProbePorts, pi.Item.ProbePort)
		}
		delete(nextState.Items, rid)
		for key, meter := range nextState.MeterBaselines {
			if meter.ResourceID == rid {
				delete(nextState.MeterBaselines, key)
			}
		}
		keep := nextState.FencedTokens[:0]
		for _, tok := range nextState.FencedTokens {
			if tok != pi.Token {
				keep = append(keep, tok)
			}
		}
		nextState.FencedTokens = keep
		if tok, marked := tokCopy.MarkTombstone(rid); marked {
			tokCopy.Quarantine(tok, now+120000)
		}
		results = append(results, ResourceStatus{
			ResourceID:  rid,
			Token:       pi.Token,
			Present:     false,
			ActiveFlows: 0,
		})
	}

	// Commit final accounting before deleting kernel counters. A crash or
	// failed readback can now replay removal without sampling a missing counter.
	checkpoint := cloneLocalState(c.state)
	finalizing := false
	for _, st := range results {
		pi, ok := checkpoint.Items[st.ResourceID]
		if !ok || st.Present || pi.Finalized {
			continue
		}
		pi.Finalized = true
		pi.Item.Paused = true
		checkpoint.Items[st.ResourceID] = pi
		finalizing = true
	}
	if finalizing {
		checkpoint.SnapshotGen++
		if c.journal != nil && c.journal.Path() != "" {
			if err := c.journal.SaveWithBackup(checkpoint); err != nil {
				receipt.reject(ErrCodeJournalFailed, ErrCatUnconfirmed, err.Error())
				receipt.Retryable = true
				return receipt
			}
		}
		c.state = checkpoint
	}
	appliedList, leaseMap := nextState.kernelPlan(now, "")
	if err := c.backend.Apply(ctx, nextState.InstanceID, appliedList, nextState.FencedTokens, leaseMap); err != nil {
		receipt.FailureCode = classifyBackendErr(err)
		receipt.ErrorCategory = ErrCatUnconfirmed
		receipt.Message = err.Error()
		receipt.Retryable = true
		return receipt
	}
	snapshot, readErr := c.backend.Inspect(ctx, nextState.InstanceID)
	for _, st := range results {
		if readErr == nil && !st.Present && st.Token != 0 && (snapshot.TokensPresent[st.Token] || snapshot.LeasedTokens[st.Token]) {
			readErr = errors.New("retired resource still present")
		}
	}
	if readErr != nil {
		receipt.FailureCode = ErrCodeReadbackMismatch
		receipt.ErrorCategory = ErrCatUnconfirmed
		receipt.Message = readErr.Error()
		receipt.Retryable = true
		return receipt
	}
	nextState.Tokens = tokCopy.Snapshot()
	nextState.SnapshotGen++
	if c.journal != nil && c.journal.Path() != "" {
		if err := c.journal.SaveWithBackup(nextState); err != nil {
			receipt.FailureCode = ErrCodeJournalFailed
			receipt.ErrorCategory = ErrCatUnconfirmed
			receipt.Message = err.Error()
			receipt.Retryable = true
			return receipt
		}
	}
	c.state = nextState
	c.tokens = tokCopy
	c.stopUnusedProbes(stopProbePorts)
	receipt.ResourceResults = results
	if cleanupPending {
		receipt.Success = false
		receipt.FailureCode = ErrCodeCleanupPending
		receipt.ErrorCategory = ErrCatCleanupPending
		receipt.Message = "one or more resources still have active flows or conntrack cleanup errors"
		receipt.Retryable = true
		return receipt
	}
	receipt.Success = true
	return receipt
}

func (c *Coordinator) stopUnusedProbes(ports []int) {
	if len(ports) == 0 {
		return
	}
	inUse := make(map[int]bool)
	for _, pi := range c.state.Items {
		inUse[pi.Item.ProbePort] = true
	}
	for _, p := range ports {
		if !inUse[p] {
			c.tcpProbe.StopListener(p)
		}
	}
}

// RenewLease extends kernel lease timeouts for active, non-paused, non-expired resources
// if the unacknowledged usage queue is healthy and no backward clock jump occurred.
func (c *Coordinator) RenewLease(ctx context.Context, req PlanRequest) PlanReceipt {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now().UnixMilli()
	out := PlanReceipt{OperationID: req.OperationID, NodeID: c.nodeID, SessionID: c.sessionID, InstanceID: c.state.InstanceID, Phase: "LEASE_RENEWED", ObservedAt: now}
	fail := func(err error) PlanReceipt {
		out.FailureCode = ErrCodeApplyUnconfirmed
		out.ErrorCategory = ErrCatUnconfirmed
		out.Message = err.Error()
		out.Retryable = true
		return out
	}
	if len(req.ResourceIDs) == 0 || c.journalCorrupt || now/1000 < c.lastClockSec-5 ||
		(req.NodeID != 0 && c.nodeID != 0 && req.NodeID != c.nodeID) || !c.sessionMatches(req) ||
		(req.Schema >= 2 && (req.LeaseUntil <= now || req.SessionID == "" || req.NodeID != c.nodeID)) {
		out.FailureCode = ErrCodePolicyConflict
		out.Message = "invalid renewal scope, clock or deadline"
		return out
	}
	counts := make(map[string]int)
	blocked := make(map[string]bool)
	pendingIDs := make(map[string]bool)
	for _, pending := range c.state.PendingIntents {
		for id := range pending.AllocatedTokens {
			pendingIDs[id] = true
		}
	}
	for _, b := range c.state.PendingBatches {
		counts[b.ResourceID]++
		if b.CounterGap || now-b.SampledAt > 120000 || counts[b.ResourceID] >= maxPendingUsageQueue {
			blocked[b.ResourceID] = true
		}
	}
	failedProtocols := c.ensureProtocols(ctx)
	renew := make(map[uint16]int)
	deadlines := make(map[string]int64)
	seen := make(map[string]bool)
	for _, rid := range req.ResourceIDs {
		if seen[rid] {
			continue
		}
		seen[rid] = true
		pi, ok := c.state.Items[rid]
		st := ResourceStatus{ResourceID: rid, Present: ok, Token: pi.Token, Generation: pi.Item.Generation, Draining: pi.Item.Draining}
		epoch := c.state.OwnerPolicyEpochs[ownerKeyOf(OwnerRef{Kind: pi.Item.OwnerKind, ID: pi.Item.OwnerID})]
		requested := req.PolicyEpoch
		if val, ok := req.LeaseEpochs[rid]; ok {
			requested = val
		}
		capSec := defaultChainLeaseSec
		if pi.Item.Billing == "account" {
			capSec = defaultQuotaLeaseSec
		}
		sec := req.LeaseSeconds
		if sec <= 0 || sec > capSec {
			sec = capSec
		}
		until := now + int64(sec)*1000
		if req.LeaseUntil > 0 && req.LeaseUntil < until {
			until = req.LeaseUntil
		}
		// Round down. A retransmission cannot extend the panel's fixed deadline.
		remaining := int((until - now) / 1000)
		switch {
		case !ok:
			st.Reason = "NOT_FOUND"
		case pi.Item.Transport == "tcp" && failedProtocols[pi.Item.Family]:
			st.Reason = "PROTOCOL_GUARD_UNCONFIRMED"
		case pendingIDs[rid]:
			st.Reason = "APPLY_UNCONFIRMED"
		case blocked[rid] || pi.Finalized:
			st.Reason = "USAGE_PENDING"
		case pi.Item.Paused || pi.State == "prepared" || pi.LeaseUntil <= now || remaining < 1:
			st.Reason = "EXPIRED_OR_PAUSED"
		case pi.Item.Draining != req.DrainOnly[rid]:
			st.Reason = "DRAIN_SCOPE_MISMATCH"
		case (req.Schema >= 2 || requested > 0) && requested != epoch:
			st.Reason = "STALE_POLICY"
		default:
			st.PolicyEpoch = epoch
			renew[pi.Token] = remaining
			deadlines[rid] = now + int64(remaining)*1000
		}
		out.ResourceResults = append(out.ResourceResults, st)
	}
	if len(renew) == 0 {
		out.FailureCode = ErrCodePolicyConflict
		out.Message = "no eligible lease targets"
		return out
	}
	if err := c.backend.RenewLease(ctx, c.state.InstanceID, renew); err != nil {
		return fail(err)
	}
	snap, err := c.backend.Inspect(ctx, c.state.InstanceID)
	if err != nil {
		return fail(err)
	}
	for f := range snap.ProtocolMismatch {
		if !c.protocolFailed[f] {
			c.failProtocol(f)
		}
	}
	next := cloneLocalState(c.state)
	verified := 0
	for i := range out.ResourceResults {
		st := &out.ResourceResults[i]
		until, selected := deadlines[st.ResourceID]
		if !selected {
			continue
		}
		if pi := c.state.Items[st.ResourceID]; pi.Item.Transport == "tcp" && snap.ProtocolMismatch[pi.Item.Family] {
			st.Reason = "PROTOCOL_GUARD_UNCONFIRMED"
			if !c.protocolFailed[pi.Item.Family] {
				c.failProtocol(pi.Item.Family)
			}
			continue
		}
		if !snap.TokensPresent[st.Token] || !snap.LeasedTokens[st.Token] || snap.FencedTokens[st.Token] {
			st.Reason = "LEASE_READBACK_MISMATCH"
			st.Fenced = snap.FencedTokens[st.Token]
			st.Present = snap.TokensPresent[st.Token]
			continue
		}
		verified++
		pi := next.Items[st.ResourceID]
		pi.LeaseUntil = until
		next.Items[st.ResourceID] = pi
		st.LeaseUntil = until
		st.LeaseRemaining = (until - now) / 1000
	}
	if verified == 0 {
		return fail(errors.New("lease readback mismatch"))
	}
	next.SnapshotGen++
	if c.journal != nil && c.journal.Path() != "" {
		if err := c.journal.SaveWithBackup(next); err != nil {
			return fail(err)
		}
	}
	c.state = next
	out.Success = true
	return out
}

// EnforceLocalLeases checks for expired leases (or clock anomalies) and fences expired tokens locally.
func (c *Coordinator) EnforceLocalLeases(ctx context.Context) {
	c.mu.Lock()
	if c.journalCorrupt {
		c.mu.Unlock()
		return
	}
	nowSec := time.Now().Unix()
	nowMs := time.Now().UnixMilli()
	clockBackwards := nowSec < c.lastClockSec-5
	c.lastClockSec = max(c.lastClockSec, nowSec)
	c.state.LastClockSec = c.lastClockSec
	// Do not release marks from unconfirmed WAL records (no reuse deadline).
	var due []uint16
	for _, e := range c.state.Tokens {
		if e.Tombstone && e.ReuseAfter > 0 && e.ReuseAfter <= nowMs {
			due = append(due, e.Token)
		}
	}
	if len(due) > 0 && !clockBackwards {
		if flows, err := c.backend.ListConntrack(ctx); err == nil {
			held := map[uint16]bool{}
			for _, f := range flows {
				held[f.Token] = true
			}
			for _, tok := range due {
				if !held[tok] {
					c.tokens.ReleaseTombstone(tok)
				}
			}
			c.state.Tokens = c.tokens.Snapshot()
		}
	}

	var expired []uint16
	retry := make(map[uint16]bool, len(c.retryFences))
	for _, tok := range c.retryFences {
		retry[tok] = true
	}
	c.retryFences = nil
	for rid, pi := range c.state.Items {
		if pi.Item.Paused && retry[pi.Token] {
			expired = append(expired, pi.Token)
		}
		if pi.Item.Paused || pi.State == "prepared" {
			continue
		}
		if clockBackwards || nowMs >= pi.LeaseUntil {
			pi.Item.Paused = true
			pi.State = "paused"
			c.state.Items[rid] = pi
			expired = append(expired, pi.Token)
			c.state.FencedTokens = addFence(c.state.FencedTokens, pi.Token)
		}
	}
	if len(expired) > 0 || len(due) > 0 {
		c.state.SnapshotGen++
		c.checkpointDirty = true
	}
	if c.checkpointDirty && c.journal != nil && c.journal.Path() != "" {
		c.checkpointDirty = c.journal.SaveWithBackup(c.state) != nil
	}
	if len(expired) > 0 && c.backend != nil {
		if err := c.backend.FenceTokens(ctx, c.state.InstanceID, expired, nil); err != nil {
			c.retryFences = expired
		} else if snapshot, err := c.backend.Inspect(ctx, c.state.InstanceID); err != nil {
			c.retryFences = expired
		} else {
			for _, token := range expired {
				if !snapshot.FencedTokens[token] {
					c.retryFences = addFence(c.retryFences, token)
				}
			}
		}
	}
	c.mu.Unlock()
}

// SampleAndFlushUsage reads cumulative kernel counters, builds immutable sequential batches, and sends them.
func (c *Coordinator) SampleAndFlushUsage(ctx context.Context) {
	if !c.flushMu.TryLock() {
		return
	}
	defer c.flushMu.Unlock()
	c.mu.Lock()
	// Before the first authenticated connection a restored node has no ID.
	// Sampling now would permanently queue unacknowledgeable nodeId=0 batches.
	if c.journalCorrupt || (c.nodeID == 0 && len(c.state.Items) != 0) {
		c.mu.Unlock()
		return
	}
	if err := c.sampleCountersLocked(ctx, time.Now().UnixMilli()); err != nil {
		c.mu.Unlock()
		return
	}
	pending := append([]UsageBatch(nil), c.state.PendingBatches...)
	// A legacy gap marker may be acknowledged only after another healthy
	// reading. The panel independently requires zero delta against its cursor.
	// Never alter the queued batch, its sequence or its digest.
	for i, b := range pending {
		if b.CounterGap {
			base := c.state.MeterBaselines[fmt.Sprintf("%s:%d", b.ResourceID, b.MeterEpoch)]
			pi, exists := c.state.Items[b.ResourceID]
			pending[i].CounterRecovered = exists && pi.Item.BindingID == b.BindingID &&
				pi.Item.MeterEpoch == b.MeterEpoch && base.BindingID == b.BindingID &&
				!base.Gap && base.LastSeq >= b.Seq
		}
	}
	sender := c.usageSender
	c.mu.Unlock()
	if sender == nil || len(pending) == 0 {
		return
	}
	// The panel recognizes only the last ACK for a meter. Checkpoint one
	// sequence per meter before sending a later one, including after outages.
	type meter struct {
		resource string
		epoch    int64
	}
	failed := make(map[meter]bool)
	for len(pending) > 0 && ctx.Err() == nil {
		seen := make(map[meter]bool)
		sent := make(map[string]bool)
		queue := pending[:0]
		for _, b := range pending {
			if ctx.Err() != nil {
				break
			}
			key := meter{b.ResourceID, b.MeterEpoch}
			if failed[key] {
				continue
			}
			if seen[key] {
				queue = append(queue, b)
				continue
			}
			seen[key] = true
			if err := sender(ctx, b); err != nil {
				failed[key] = true
				continue
			}
			sent[b.Digest] = true
		}
		if len(sent) == 0 || !c.checkpointUsage(sent) {
			return
		}
		pending = queue
	}
}

func (c *Coordinator) checkpointUsage(sent map[string]bool) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	next := cloneLocalState(c.state)
	next.PendingBatches = next.PendingBatches[:0]
	for _, b := range c.state.PendingBatches {
		if !sent[b.Digest] {
			next.PendingBatches = append(next.PendingBatches, b)
			continue
		}
		k := fmt.Sprintf("%s:%d", b.ResourceID, b.MeterEpoch)
		base := next.MeterBaselines[k]
		if base.AckedSeq < b.Seq {
			base.AckedSeq = b.Seq
			next.MeterBaselines[k] = base
		}
	}
	if c.journal != nil && c.journal.Path() != "" {
		if err := c.journal.SaveWithBackup(next); err != nil {
			return false
		}
	}
	c.state = next
	return true
}

func (c *Coordinator) sampleCountersLocked(ctx context.Context, now int64) error {
	if c.backend == nil || len(c.state.Items) == 0 {
		return nil
	}
	var tokens []uint16
	for _, pi := range c.state.Items {
		if pi.Finalized || pi.State == "prepared" || pi.Item.Billing == "" || pi.Item.Billing == "diagnostic" {
			continue
		}
		tokens = append(tokens, pi.Token)
	}
	if len(tokens) == 0 {
		return nil
	}
	if c.nodeID <= 0 {
		return errors.New("metering requires authenticated node identity")
	}
	counters, err := c.backend.ReadCounters(ctx, c.state.InstanceID, tokens)
	if err != nil {
		return err
	}

	next := cloneLocalState(c.state)
	changed := false
	for _, rid := range sortedKeys(next.Items) {
		pi := next.Items[rid]
		if pi.Finalized || pi.State == "prepared" || pi.Item.Billing == "" || pi.Item.Billing == "diagnostic" {
			continue
		}
		cr, ok := counters[pi.Token]
		key := fmt.Sprintf("%s:%d", rid, pi.Item.MeterEpoch)
		base := next.MeterBaselines[key]
		base.ResourceID = rid
		base.BindingID = pi.Item.BindingID
		base.ServiceName = pi.Item.ServiceName
		base.MeterEpoch = pi.Item.MeterEpoch
		base.PolicyEpoch = pi.Item.Generation

		prevD, prevU := base.AccumulatedD, base.AccumulatedU
		gap := false
		if !ok || !cr.Present {
			gap = true
		} else {
			// A gap marker must be a zero-delta checkpoint against the
			// panel cursor. Only rebase the direction that regressed. Keep
			// the other watermark until the next confirmed healthy sample.
			if cr.OrigBytes < base.LastKernelD {
				gap = true
				base.LastKernelD = cr.OrigBytes
			}
			if cr.ReplyBytes < base.LastKernelU {
				gap = true
				base.LastKernelU = cr.ReplyBytes
			}
			if !gap {
				base.AccumulatedD += cr.OrigBytes - base.LastKernelD
				base.AccumulatedU += cr.ReplyBytes - base.LastKernelU
				base.LastKernelD, base.LastKernelU = cr.OrigBytes, cr.ReplyBytes
			}
		}

		if (prevD == base.AccumulatedD && prevU == base.AccumulatedU && !gap) || (gap && base.Gap) {
			// A successful zero-delta read also proves both directions exist.
			// An unacknowledged gap still blocks renewal via PendingBatches.
			base.Gap = gap
			if base != next.MeterBaselines[key] {
				changed = true
				next.MeterBaselines[key] = base
			}
			continue
		}

		base.Gap = gap
		base.LastSeq++
		batch := UsageBatch{
			NodeID:      c.nodeID,
			InstanceID:  next.InstanceID,
			ResourceID:  rid,
			BindingID:   pi.Item.BindingID,
			ServiceName: pi.Item.ServiceName,
			MeterEpoch:  pi.Item.MeterEpoch,
			Seq:         base.LastSeq,
			PolicyEpoch: pi.Item.Generation,
			MeterBasis:  "nft_ip_bytes",
			RawD:        strconv.FormatUint(base.AccumulatedD, 10),
			RawU:        strconv.FormatUint(base.AccumulatedU, 10),
			SampledAt:   now,
			CounterGap:  gap,
		}
		batch.Digest = ComputeUsageDigest(batch)
		next.MeterBaselines[key] = base
		next.PendingBatches = append(next.PendingBatches, batch)
		changed = true
	}
	if changed {
		if c.journal != nil && c.journal.Path() != "" {
			if err := c.journal.Save(next); err != nil {
				return err
			}
		}
		c.state = next
	}
	return nil
}

// SnapshotResources returns all locally managed nftables objects for /flow/config inventory sync.
func (c *Coordinator) SnapshotResources() []InventoryEntry {
	rows, _, _ := c.Inventory()
	return rows
}
func (c *Coordinator) Inventory() ([]InventoryEntry, string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]InventoryEntry, 0, len(c.state.Items))
	for _, rid := range sortedKeys(c.state.Items) {
		pi := c.state.Items[rid]
		out = append(out, InventoryEntry{
			ResourceID: rid,
			OwnerKind:  pi.Item.OwnerKind,
			OwnerID:    pi.Item.OwnerID,
			Role:       pi.Item.Role,
			Family:     pi.Item.Family,
			Transport:  pi.Item.Transport,
			ListenIP:   pi.Item.Listen.IP,
			Port:       pi.Item.Listen.Port,
			Generation: pi.Item.Generation,
			MeterEpoch: pi.Item.MeterEpoch,
			State:      pi.State,
			LeaseUntil: pi.LeaseUntil,
		})
	}
	return out, c.state.InstanceID, c.started && !c.journalCorrupt && len(c.state.PendingIntents) == 0
}

// BusinessTargets observes real conntrack destinations for exit nftables items.
func (c *Coordinator) FIFOTargets() map[string]string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := map[string]string{}
	now := time.Now().UnixMilli()
	for _, pi := range c.state.Items {
		it := pi.Item
		if pi.State != "active" || pi.LeaseUntil <= now || it.Role != "exit" || it.Strategy != "fifo" || it.ServiceName == "" {
			continue
		}
		if targets := activeTargets(it); len(targets) > 0 {
			out[it.ServiceName] = net.JoinHostPort(targets[0].IP, strconv.Itoa(targets[0].Port))
		}
	}
	return out
}

func (c *Coordinator) BusinessTargets(ctx context.Context) map[string]string {
	c.mu.Lock()
	exits := make([]PersistedItem, 0)
	for _, pi := range c.state.Items {
		if pi.Item.Role == "exit" && pi.Item.ServiceName != "" && pi.State == "active" && pi.LeaseUntil > time.Now().UnixMilli() {
			exits = append(exits, pi)
		}
	}
	c.mu.Unlock()

	out := make(map[string]string)
	if len(exits) == 0 {
		return out
	}
	flows, err := c.backend.ListConntrack(ctx)
	if err != nil {
		return out
	}
	services := make(map[uint16]string, len(exits))
	for _, pi := range exits {
		services[pi.Token] = strings.TrimSuffix(pi.Item.ServiceName, "_udp")
	}
	ambiguous := make(map[string]bool)
	for _, f := range flows {
		svc := services[f.Token]
		if svc == "" || f.ReplySrc == "" || f.ReplyPort == 0 || ambiguous[svc] {
			continue
		}
		dst := net.JoinHostPort(f.ReplySrc, strconv.Itoa(int(f.ReplyPort)))
		if prior, ok := out[svc]; ok && prior != dst {
			delete(out, svc)
			ambiguous[svc] = true
			continue
		}
		out[svc] = dst
	}
	return out
}

// A whole-table diff must retain counters and deny traffic for every unresolved
// intent, including the case where only the WAL survived. Only its own replay
// is allowed to replace that provisional view.
func (st LocalState) kernelPlan(now int64, replay string) ([]AppliedItem, map[uint16]int) {
	if len(st.PendingIntents) == 0 {
		return buildAppliedList(st.Items, now)
	}
	view := make(map[string]PersistedItem, len(st.Items))
	for id, p := range st.Items {
		view[id] = p
	}
	for key, pending := range st.PendingIntents {
		if key == replay {
			continue
		}
		for _, pi := range pending.NewItems {
			pi.Item.Paused = true
			pi.State = "paused"
			view[pi.Item.ResourceID] = pi
		}
	}
	return buildAppliedList(view, now)
}

func buildAppliedList(items map[string]PersistedItem, now int64) ([]AppliedItem, map[uint16]int) {
	applied := make([]AppliedItem, 0, len(items))
	leaseMap := make(map[uint16]int, len(items))
	for _, rid := range sortedKeys(items) {
		pi := items[rid]
		if pi.Finalized {
			continue
		}
		applied = append(applied, AppliedItem{Item: pi.Item, Token: pi.Token})
		if pi.Item.Paused || pi.State == "prepared" || pi.State == "paused" {
			leaseMap[pi.Token] = 0
			continue
		}
		remMs := pi.LeaseUntil - now
		if remMs <= 0 {
			leaseMap[pi.Token] = 0
			continue
		}
		limit := defaultChainLeaseSec
		if pi.Item.Billing == "account" {
			limit = defaultQuotaLeaseSec
		}
		remSec := min(limit, int(remMs/1000))
		leaseMap[pi.Token] = remSec
	}
	return applied, leaseMap
}

func classifyBackendErr(err error) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	switch {
	case strings.Contains(msg, ErrCodeApplyUnconfirmed):
		return ErrCodeApplyUnconfirmed
	case strings.Contains(msg, ErrCodeTableNotOwned):
		return ErrCodeTableNotOwned
	case strings.Contains(msg, ErrCodeFamilyMismatch):
		return ErrCodeFamilyMismatch
	case strings.Contains(msg, ErrCodePortInUse):
		return ErrCodePortInUse
	case strings.Contains(msg, ErrCodePolicyConflict):
		return ErrCodePolicyConflict
	case strings.Contains(msg, ErrCodeCleanupPending):
		return ErrCodeCleanupPending
	case strings.Contains(msg, ErrCodeInvalidPlan):
		return ErrCodeInvalidPlan
	default:
		return ErrCodeApplyUnconfirmed
	}
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
