package nftforward

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/go-gost/x/meter"
	"log/slog"

	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	defaultQuotaLeaseSec   = 30
	v2QuotaLeaseSec        = 90
	defaultChainLeaseSec   = 120
	maxPendingUsageQueue   = 512
	usageSampleInterval    = 5 * time.Second
	maxUnackedUsageBlock   = 120 * time.Second
	maxUnackedUsageCeiling = 150 * time.Second
	defaultCommitSlack     = 500 * time.Millisecond
)

// UsageSender delivers immutable usage batches to /node/v2/flow/usage.
type UsageSender func(ctx context.Context, batch UsageBatch) error

// Coordinator serializes all nftables state mutations, token allocations,
// local journal persistence, lease enforcement, and usage sampling on a node.
type Coordinator struct {
	initialDigest    string
	liveSteps        map[string]string
	nextSample       time.Time
	nextEstimate     time.Time
	dns              domainRuntime
	protocolMask     int
	protocolRevision int64
	protocolFailed   map[int]bool
	mu               sync.Mutex
	backend          Backend
	journal          *JournalStore
	wal              *WALStore
	lastWALWarning   time.Time
	journalCorrupt   bool // Safety latch for unsafe evidence or an incomplete restore.
	restoreIssue     string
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
	book             *meter.Book
	measure          func() (int64, int64)
	unified          bool
	sampleError      error
	streams          map[string]wire.StreamKey
	usageWake        chan struct{}
	health           map[string]*targetMonitor
	flushMu          sync.Mutex
	cancel           context.CancelFunc
	started          bool
	lifecycleMu      sync.Mutex
	loopsDone        chan struct{}
	checkpointDirty  bool
	lastClockSec     int64
	retryFences      []uint16 // Retry kernel enforcement after a transient error.
	logMu            sync.Mutex
	logLast          map[string]time.Time
	procStart        time.Time
	wallAnchorMs     int64
	monoAnchor       time.Time
	clockEpoch       uint64
	rollbackPending  bool
	sessionV2        bool
	monoDeadlines    map[string]time.Time
	batchMono        map[string]time.Time
	nowWallFunc      func() int64
	nowMonoFunc      func() time.Time
}

func (c *Coordinator) wallNowMs() int64 {
	if c.nowWallFunc != nil {
		return c.nowWallFunc()
	}
	return time.Now().UnixMilli()
}

func (c *Coordinator) monoNow() time.Time {
	if c.nowMonoFunc != nil {
		return c.nowMonoFunc()
	}
	return time.Now()
}

func (c *Coordinator) monoNowMs() int64 {
	return c.monoNow().Sub(c.procStart).Milliseconds()
}

// checkWallClockLocked detects any wall-clock step (>250ms) against the process monotonic clock
// and increments clockEpoch so stale panel clock sync anchors are immediately rejected.
func (c *Coordinator) checkWallClockLocked() bool {
	mono := c.monoNow()
	wall := c.wallNowMs()
	if c.monoAnchor.IsZero() {
		c.monoAnchor = mono
		c.wallAnchorMs = wall
		if c.clockEpoch == 0 {
			c.clockEpoch = 1
		}
		return false
	}
	expectedWall := c.wallAnchorMs + mono.Sub(c.monoAnchor).Milliseconds()
	step := wall - expectedWall
	if step < -5000 {
		c.rollbackPending = true
	}
	if step > 250 || step < -250 {
		c.wallAnchorMs = wall
		c.monoAnchor = mono
		c.clockEpoch++
		return true
	}
	return false
}

// ClockSync serves a fresh monotonic + wall timestamp sample bound to the active session and instance.
func (c *Coordinator) ClockSync(req PlanRequest) ClockSyncReceipt {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.checkWallClockLocked()
	wall := c.wallNowMs()
	out := ClockSyncReceipt{
		SyncID:     req.SyncID,
		NodeID:     c.nodeID,
		InstanceID: c.state.InstanceID,
		SessionID:  c.sessionID,
		NodeMonoMs: c.monoNowMs(),
		ObservedAt: wall,
		ClockEpoch: c.clockEpoch,
	}
	if c.journalCorrupt || req.Schema != 2 || req.NodeID <= 0 || req.NodeID != c.nodeID ||
		!c.sessionMatches(req) || req.SessionID == "" || req.SyncID == "" {
		out.Message = "invalid clock sync scope or session"
		return out
	}
	// An old panel never performs NftClockSync. Only a new session may switch
	// back to legacy grants; a malformed grant must not switch this one.
	c.sessionV2 = true
	out.Success = true
	return out
}

type ownerMeterView struct {
	ownerBlocked   map[string]bool
	ownerMinMono   map[string]time.Time
	resBlocked     map[string]bool
	resCount       map[string]int
	resOldestAgeMs map[string]int64
}

// ownerMeterLocked computes owner-scoped (all generations + protocols) and per-resource
// metering ceilings using pure monotonic sample timestamps in-process.
func (c *Coordinator) ownerMeterLocked(monoNow time.Time, wallNow int64, strictMono bool) ownerMeterView {
	v := ownerMeterView{
		ownerBlocked:   make(map[string]bool),
		ownerMinMono:   make(map[string]time.Time),
		resBlocked:     make(map[string]bool),
		resCount:       make(map[string]int),
		resOldestAgeMs: make(map[string]int64),
	}
	if c.unified {
		return c.bookViewLocked(v, wallNow)
	}
	ownerCounts := make(map[string]int)
	for _, b := range c.state.PendingBatches {
		v.resCount[b.ResourceID]++
		pi, exists := c.state.Items[b.ResourceID]
		ownerKey := ""
		if exists && pi.Item.OwnerID > 0 {
			ownerKey = ownerKeyOf(OwnerRef{Kind: pi.Item.OwnerKind, ID: pi.Item.OwnerID})
			ownerCounts[ownerKey]++
		}
		if b.CounterGap || v.resCount[b.ResourceID] >= maxPendingUsageQueue || (ownerKey != "" && ownerCounts[ownerKey] >= maxPendingUsageQueue) {
			v.resBlocked[b.ResourceID] = true
			if ownerKey != "" {
				v.ownerBlocked[ownerKey] = true
			}
			continue
		}
		monoAt, hasMono := c.batchMono[b.Digest]
		if hasMono {
			elapsed := monoNow.Sub(monoAt)
			if elapsed < 0 {
				elapsed = 0
			}
			ageMs := elapsed.Milliseconds()
			if ageMs > v.resOldestAgeMs[b.ResourceID] {
				v.resOldestAgeMs[b.ResourceID] = ageMs
			}
			if elapsed > maxUnackedUsageBlock {
				v.resBlocked[b.ResourceID] = true
				if ownerKey != "" {
					v.ownerBlocked[ownerKey] = true
				}
				continue
			}
			ceil := monoAt.Add(maxUnackedUsageCeiling)
			if ownerKey != "" {
				if prev, ok := v.ownerMinMono[ownerKey]; !ok || ceil.Before(prev) {
					v.ownerMinMono[ownerKey] = ceil
				}
			}
		} else if strictMono {
			// Across a restart where in-memory monotonic timestamps are lost,
			// conservatively block until pending batches are acknowledged.
			v.resBlocked[b.ResourceID] = true
			if ownerKey != "" {
				v.ownerBlocked[ownerKey] = true
			}
		} else {
			ageMs := maxInt64(0, wallNow-b.SampledAt)
			if ageMs > v.resOldestAgeMs[b.ResourceID] {
				v.resOldestAgeMs[b.ResourceID] = ageMs
			}
			if wallNow-b.SampledAt > maxUnackedUsageBlock.Milliseconds() {
				v.resBlocked[b.ResourceID] = true
				if ownerKey != "" {
					v.ownerBlocked[ownerKey] = true
				}
			}
		}
	}
	return v
}

func (c *Coordinator) shouldLog(key string, interval time.Duration) bool {
	c.logMu.Lock()
	defer c.logMu.Unlock()
	now := time.Now()
	if c.logLast == nil {
		c.logLast = make(map[string]time.Time)
	}
	if prev, ok := c.logLast[key]; ok && now.Sub(prev) < interval {
		return false
	}
	c.logLast[key] = now
	if len(c.logLast) > 2048 {
		for k, t := range c.logLast {
			if now.Sub(t) > 10*time.Minute {
				delete(c.logLast, k)
			}
		}
	}
	return true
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
		statePath := stateFile()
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
		if err == nil && journal.Path() != "" {
			err = verifyArchive(journal.Path(), st)
		}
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
	tokens := NewTokenAllocator(st.Tokens)
	if !corrupt {
		if err = mergePending(&st, wal, existed, tokens); err != nil {
			corrupt, corruptErr = true, err
		}
	}
	if !corrupt && journal != nil && journal.Path() != "" {
		if err := sealLegacyFiles(journal.Path()); err != nil {
			corrupt, corruptErr = true, err
		}
	}
	nowWall := time.Now().UnixMilli()
	nowMono := time.Now()
	c := &Coordinator{
		initialDigest:  computeStateChecksum(st),
		usageWake:      make(chan struct{}, 1),
		dns:            domainRuntime{wake: make(chan struct{}, 1)},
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
		lastClockSec:   max(st.LastClockSec, nowWall/1000),
		procStart:      nowMono,
		wallAnchorMs:   nowWall,
		monoAnchor:     nowMono,
		clockEpoch:     1,
		monoDeadlines:  make(map[string]time.Time),
		batchMono:      make(map[string]time.Time),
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
		c.dns.resetSession()
		c.savedGuardsLocked()
		c.sessionV2 = false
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

// FindChainService looks up an active persisted nftables chain item by its serviceName.
func (c *Coordinator) FindChainService(name string, chainID int64) (role string, listenPort int, probePort int, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, pi := range c.state.Items {
		if c.journalCorrupt || pi.State != "active" || pi.Item.Paused || pi.Item.Draining || pi.ProtocolFenced || c.leaseLeftLocked(pi, c.wallNowMs(), c.monoNow()) <= 0 || pi.Item.OwnerKind != "chain" || pi.Item.OwnerID != chainID {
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
	// Pin a first identity after admission, before any command can be
	// registered against a volatile instance on an otherwise empty host.
	if !c.journalCorrupt && !c.journalExisted && c.journal != nil && c.journal.Path() != "" {
		if err := c.journal.Save(c.state); err != nil {
			c.blockStartup(recoveryStorage, err)
		} else {
			c.journalExisted = true
		}
	}
	if c.journalCorrupt {
		c.mu.Unlock()
		_, _ = c.GetCapability(runCtx, false)
		c.launchBackground(runCtx)
		return
	}
	now := c.wallNowMs()
	clockRollback := now/1000 < c.lastClockSec-5
	var probePorts []struct {
		ip   string
		port int
	}
	fencedMap := make(map[uint16]bool, len(c.state.FencedTokens))
	expiredChanged := false
	// Set the expected mask before inspecting existing mappings. With no
	// families this only configures readback; it does not rewrite the guard.
	if c.backend != nil {
		if err := startupRetry(runCtx, func() error { return c.configureGuard(runCtx, c.protocolMask, nil) }); err != nil {
			c.blockStartup(recoveryGuard, err)
			c.mu.Unlock()
			return
		}
	}
	// A previous fence may have reached the kernel while the checkpoint disk was full.
	if c.backend != nil && len(c.state.Items) > 0 {
		var snap InspectSnapshot
		err := startupRetry(runCtx, func() error {
			var e error
			snap, e = c.backend.Inspect(runCtx, c.state.InstanceID)
			return e
		})
		if err != nil {
			c.blockStartup(recoveryKernel, err)
			c.mu.Unlock()
			return
		}
		if c.unified && c.captureSourcesLocked(snap) {
			expiredChanged = true
		}
		if len(c.state.PendingDNS) > 0 {
			if err := c.recoverDNSStartLocked(runCtx, snap); err != nil {
				c.blockStartup(recoveryDomain, err)
				c.mu.Unlock()
				return
			}
			expiredChanged = true
		}
		for tok, blocked := range snap.FencedTokens {
			if blocked {
				fencedMap[tok] = true
			}
		}
	}
	// Include tokens just fenced by recoverDNSStartLocked.
	for _, t := range c.state.FencedTokens {
		fencedMap[t] = true
	}
	for rid, pi := range c.state.Items {
		if pi.State != "retired" && !pi.Item.Draining && pi.Item.ProbePort > 0 {
			probePorts = append(probePorts, struct {
				ip   string
				port int
			}{pi.Item.Listen.IP, pi.Item.ProbePort})
		}
		if (pi.State == "active" || pi.State == "draining") && !pi.Item.Paused {
			var stopReason string
			switch {
			case clockRollback:
				stopReason = PauseReasonClockAnomaly
			case fencedMap[pi.Token]:
				if pi.PauseReason != "" {
					stopReason = pi.PauseReason
				} else {
					stopReason = PauseReasonExplicitFence
				}
			case pi.LeaseVersion >= 2:
				// Process restart invalidates all in-memory monotonic anchors for V2 leases.
				// Fail closed instead of trusting persisted wall-clock LeaseUntil.
				stopReason = PauseReasonRestartUnverified
			case pi.LeaseUntil <= now:
				stopReason = PauseReasonLeaseExpired
			}
			if stopReason != "" {
				pi.Item.Paused = true
				pi.State = "paused"
				if pi.PauseReason == "" || stopReason == PauseReasonClockAnomaly {
					pi.PauseReason = stopReason
				}
				c.state.Items[rid] = pi
				fencedMap[pi.Token] = true
				expiredChanged = true
			}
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
	failedPhase := recoveryKernel
	reset, restoreError := c.rebaseMissingTables(runCtx)
	if restoreError == nil && (expiredChanged || reset) && c.journal != nil && c.journal.Path() != "" {
		failedPhase = recoveryStorage
		restoreError = c.journal.SaveWithBackup(c.state)
	}
	if restoreError == nil && c.protocolMask != 0 {
		families := c.protocolFamilies()
		if len(families) > 0 {
			rep, err := c.backend.ProbeCapabilities(runCtx, c.state.InstanceID, true)
			for _, f := range families {
				if err != nil || !rep.ActiveVerified || !rep.Features.ProtocolReady(f) {
					c.failProtocol(f)
				}
			}
			fenced = c.state.FencedTokens
		}
	}
	// A reconnect cannot publish a newer generation until restoration is finished.
	for _, pp := range probePorts {
		if restoreError != nil {
			break
		}
		failedPhase = recoveryListener
		if err := startupRetry(runCtx, func() error { return c.tcpProbe.EnsureListener(pp.ip, pp.port) }); err != nil {
			restoreError = err
		}
	}
	if restoreError == nil && (len(c.state.Items) > 0 || len(c.state.PendingIntents) > 0) && c.backend != nil {
		failedPhase = recoveryApply
		// A broken optional hook is not a broken journal. Isolate only its TCP
		// items, then restore healthy families and UDP with the same counters.
		for {
			_, restoreError = c.applyStateLocked(runCtx, c.state, c.wallNowMs(), "", nil)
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
		c.blockStartup(failedPhase, restoreError)
	}
	c.mu.Unlock()

	_, _ = c.GetCapability(runCtx, false)

	c.launchBackground(runCtx)
}

// rebaseMissingTables runs only at startup. A missing counter within an
// existing table is not evidence of a clean rebuild: keep gap detection on.
func (c *Coordinator) rebaseMissingTables(ctx context.Context) (bool, error) {
	if len(c.state.MeterBaselines) == 0 || c.backend == nil {
		return false, nil
	}
	var snap InspectSnapshot
	err := startupRetry(ctx, func() error { var e error; snap, e = c.backend.Inspect(ctx, c.state.InstanceID); return e })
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

// Shutdown fences the leases of this admitted, running instance. A new
// process must remain read-only until the panel has authorized takeover.
func (c *Coordinator) Shutdown(ctx context.Context) error {
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()
	waitErr := c.quiesce(ctx)
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.started || c.journalCorrupt {
		if c.journalCorrupt && c.unified {
			return errors.New("kernel journal not verified at shutdown")
		}
		return nil
	}
	var tokens []uint16
	for id, pi := range c.state.Items {
		if pi.LeaseVersion >= 2 && !pi.Item.Paused && (pi.State == "active" || pi.State == "draining") {
			c.expireItemLocked(id, pi, PauseReasonRestartUnverified)
			tokens = append(tokens, pi.Token)
		}
	}
	if c.unified {
		// Drain pending fences now rather than racing the periodic retry.
		for _, pi := range c.state.Items {
			if pi.Item.Paused && slices.Contains(c.retryFences, pi.Token) {
				tokens = addFence(tokens, pi.Token)
			}
		}
		c.retryFences = nil
	}
	if len(tokens) > 0 || c.checkpointDirty {
		if e := c.enforceFencesLocked(ctx, tokens); e != nil {
			return e
		}
	}
	if c.unified && (len(c.retryFences) > 0 || len(c.state.PendingIntents) > 0 || len(c.state.PendingDNS) > 0 || c.checkpointDirty) {
		return errors.New("kernel shutdown pending")
	}
	return errors.Join(waitErr, c.checkpointBookLocked(ctx))
}

func (c *Coordinator) Stop() {
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()
	_ = c.quiesce(context.Background())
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

func (c *Coordinator) launchBackground(ctx context.Context) {
	done := make(chan struct{})
	c.loopsDone = done
	go func() { defer close(done); c.backgroundLoop(ctx) }()
}

// Caller holds lifecycleMu. Do not wait with the kernel mutex held.
func (c *Coordinator) quiesce(ctx context.Context) error {
	if c.cancel != nil {
		c.cancel()
	}
	if c.loopsDone == nil {
		return nil
	}
	select {
	case <-c.loopsDone:
		c.loopsDone = nil
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (c *Coordinator) backgroundLoop(ctx context.Context) {
	// An HTTP sender waiting for an ACK must not delay local lease expiry.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); c.sampleClock(ctx) }()
	go func() { defer wg.Done(); c.dnsRefreshLoop(ctx) }()
	defer wg.Wait()
	c.periodic(ctx, nil, func(ctx context.Context) {
		c.EnforceLocalLeases(ctx)
		c.recoverSwitches(ctx)
		c.refreshTargets(ctx)
	})
}

func (c *Coordinator) periodic(ctx context.Context, wake <-chan struct{}, task func(context.Context)) {
	ticker := time.NewTicker(usageSampleInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-wake:
		}
		task(ctx)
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
	if c.journalCorrupt {
		activeVerify = false
	}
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
	if c.journalCorrupt {
		rep.State = CapUnavailable
		rep.ActiveVerified = false
		rep.VerifiedAt = 0
		rep.Reasons = []string{c.recoveryReason()}
	} else if activeVerify {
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
		cp.Items[k] = clonePersisted(v)
	}
	cp.RecoveryDNS = make(map[string]retiredDNS, len(st.RecoveryDNS))
	for k, v := range st.RecoveryDNS {
		cp.RecoveryDNS[k] = v
	} // immutable recovery evidence
	cp.PendingDNS = make(map[string]dnsChange, len(st.PendingDNS))
	for k, v := range st.PendingDNS {
		cp.PendingDNS[k] = v
	} // immutable deltas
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

// V2 grants require the V2 envelope. Older schemas do not validate all policy fields.
func (c *Coordinator) acceptsLeaseVersion(req PlanRequest) bool {
	switch req.LeaseVersion {
	case 0:
		return !c.sessionV2
	case 2:
		return req.Schema == 2 && req.NodeID > 0 && req.SessionID != ""
	default:
		return false
	}
}

func (c *Coordinator) executePlanOp(ctx context.Context, req PlanRequest, action, phase string, activate bool) PlanReceipt {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.wallNowMs()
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
	if !c.acceptsLeaseVersion(req) || req.ExpireOnly || (req.LeaseVersion == 2 && (req.PolicyEpoch <= 0 || req.Revision <= 0)) {
		receipt.Reject(ErrCodeInvalidPlan, ErrCatDefiniteNotApplied, "unsupported lease version or grant mode")
		return receipt
	}
	for _, item := range req.Items {
		if err := wireTargetCheck(item); err != nil {
			receipt.Reject(ErrCodeInvalidPlan, ErrCatDefiniteNotApplied, err.Error())
			return receipt
		}
	}
	if !c.checkPlanRevision(ctx, req, &receipt) || !c.validatePlanItems(req, &receipt) {
		return receipt
	}
	if !c.boundHere(req.Items) {
		category := ErrCatDefiniteNotApplied
		if _, ok := c.state.PendingIntents[receipt.CommandID]; ok {
			category = ErrCatUnconfirmed
		}
		receipt.Reject(ErrCodePolicyConflict, category, "listen or SNAT address no longer assigned")
		return receipt
	}
	if c.protocolMask != 0 {
		for _, it := range req.Items {
			if it.Transport == "tcp" && !it.Paused && (!c.cap.ActiveVerified || !c.cap.Features.ProtocolReady(it.Family) || c.protocolFailed[it.Family]) {
				receipt.Reject(ErrCodePolicyConflict, ErrCatDefiniteNotApplied, "protocol guard requires active verification")
				return receipt
			}
		}
	}
	c.sessionV2 = c.sessionV2 || req.LeaseVersion == 2
	resolved := make(map[string]*DNSData)
	if !c.resolvePlanLocked(&req, activate, &receipt, resolved) {
		return receipt
	}
	if host, ok := c.backend.(interface{ checkHostPort(PlanItem) error }); ok {
		for _, it := range req.Items {
			if it.Paused || it.Draining {
				continue
			}
			if err := host.checkHostPort(it); err != nil {
				category := ErrCatDefiniteNotApplied
				if _, ok := c.state.PendingIntents[receipt.CommandID]; ok {
					category = ErrCatUnconfirmed
				}
				receipt.Reject(ErrCodePortInUse, category, fmt.Sprintf("host listener %s/%d unavailable: %v", it.Transport, it.Listen.Port, err))
				return receipt
			}
		}
	}
	plan := c.stagePlan(req, activate, &receipt, resolved)
	if plan == nil {
		return receipt
	}
	result := c.applyStaged(ctx, plan, receipt)
	if result.Success && activate && req.ResolutionRef != "" {
		c.recordDeploymentLocked(req)
	}
	if _, pending := c.state.PendingIntents[receipt.CommandID]; pending && !result.Success {
		// Failure of a retry does not prove the first attempt was not applied.
		result.ErrorCategory = ErrCatUnconfirmed
		result.Retryable = true
	}
	return result
}

// All steps of executePlanOp run under c.mu, including replay and checkpoint.
// The local address set in a capability report can be older than a DNS
// lookup or health probe. Never switch to a different SNAT implicitly.
// Only check the new endpoints. Stale rules still need to be fenced,
// accounted for and removed even after their interface disappeared.
func (c *Coordinator) boundHere(items []PlanItem) bool {
	source, ok := c.backend.(interface{ bindingAddresses() []string })
	if !ok {
		return true
	}
	have := map[string]bool{}
	for _, addr := range source.bindingAddresses() {
		have[NormalizeAddr(addr)] = true
	}
	for _, it := range items {
		if it.Paused || it.Draining {
			continue
		}
		listen := NormalizeAddr(it.Listen.IP)
		if listen != "" && listen != "0.0.0.0" && listen != "::" && !have[listen] {
			return false
		}
		if snat := NormalizeAddr(it.SNAT); snat != "" && !have[snat] {
			return false
		}
	}
	return true
}

func (c *Coordinator) checkPlanRevision(ctx context.Context, req PlanRequest, receipt *PlanReceipt) bool {
	cmdKey, reqDigest := receipt.CommandID, receipt.RequestDigest
	if c.journalCorrupt {
		return receipt.Reject(ErrCodeJournalFailed, ErrCatDefiniteNotApplied, c.recoveryReason())
	}
	c.checkWallClockLocked()
	if c.rollbackPending || receipt.ObservedAt/1000 < c.lastClockSec-5 {
		return receipt.Reject(ErrCodePolicyConflict, ErrCatConflict, "clock rollback detected")
	}
	if c.authNodeID > 0 && (req.Schema >= 2 || req.NodeID > 0) && req.NodeID != c.authNodeID {
		return receipt.Reject(ErrCodeAuthError, ErrCatAuthError, fmt.Sprintf("nodeId mismatch: authenticated=%d request=%d", c.authNodeID, req.NodeID))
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
		return receipt.Reject(ErrCodePolicyConflict, ErrCatConflict, "operation superseded by newer policy")
	}
	if cmdKey != "" {
		// A routing decision may only repoint an already serving pair.
		if req.RequireActive {
			if req.Owner.Kind != "chain" || req.Action != "activate" || len(req.Items) != 2 || req.Revision != curFloor || req.PolicyEpoch != curPolicyEpoch {
				return receipt.Reject(ErrCodePolicyConflict, ErrCatDefiniteNotApplied, "route scope changed")
			}
			for _, it := range req.Items {
				live, ok := c.state.Items[it.ResourceID]
				if !ok || it.Role != "entry" || live.Item.Generation != req.Revision || live.State != "active" || live.Item.Paused || live.ProtocolFenced || c.leaseLeftLocked(live, receipt.ObservedAt, c.monoNow()) <= 0 {
					return receipt.Reject(ErrCodePolicyConflict, ErrCatDefiniteNotApplied, "route is no longer active")
				}
			}
		}
		if intent, ok := c.state.PendingIntents[cmdKey]; ok && (intent.RequestDigest != reqDigest ||
			intent.Owner != req.Owner || intent.OperationID != req.OperationID || intent.Action != receipt.Action ||
			intent.Revision != req.Revision || intent.PolicyEpoch != req.PolicyEpoch) {
			return receipt.Reject(ErrCodePolicyConflict, ErrCatConflict, "pending command does not match original plan")
		}
		if prev, ok := c.state.Commands[cmdKey]; ok {
			if prev.RequestDigest != "" && prev.RequestDigest != reqDigest {
				return receipt.Reject(ErrCodePolicyConflict, ErrCatConflict, "commandId reused with different request content")
			}
			if prev.FailureCode == ErrCodeBlocked {
				return receipt.Reject(ErrCodeBlocked, ErrCatConflict, "pending command has been fenced")
			}
			if prev.Success {
				if prev.Phase != receipt.Phase || prev.OperationID != req.OperationID || prev.Owner != req.Owner ||
					prev.Revision != req.Revision || prev.PolicyEpoch != req.PolicyEpoch || len(prev.ResourceResults) != len(req.Items) {
					return receipt.Reject(ErrCodePolicyConflict, ErrCatConflict, "cached command scope changed")
				}
				if ownerKey != "" && curFloor > req.Revision && req.Revision > 0 {
					return receipt.Reject(ErrCodeStaleRevision, ErrCatConflict, "cached command superseded")
				}
				c.recheckReplay(ctx, req, receipt)
				return false
			}
		}
	}

	if ownerKey != "" {
		if req.Revision > 0 && curFloor > 0 && req.Revision < curFloor {
			return receipt.Reject(ErrCodeStaleRevision, ErrCatConflict, fmt.Sprintf("stale revision %d < floor %d", req.Revision, curFloor))
		}
		if req.ExpectedRevision > 0 && curFloor != req.ExpectedRevision {
			return receipt.Reject(ErrCodeStaleRevision, ErrCatConflict, fmt.Sprintf("expectedRevision %d != observed %d", req.ExpectedRevision, curFloor))
		}
		if req.PolicyEpoch > 0 && curPolicyEpoch > 0 && req.PolicyEpoch < curPolicyEpoch {
			return receipt.Reject(ErrCodePolicyConflict, ErrCatConflict, fmt.Sprintf("stale policyEpoch %d < current %d", req.PolicyEpoch, curPolicyEpoch))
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
	if !c.boundHere(req.Items) {
		receipt.Reject(ErrCodeReadbackMismatch, ErrCatUnconfirmed, "listen or SNAT address no longer assigned")
		return
	}
	if failed := c.ensureProtocols(ctx); len(failed) > 0 {
		for _, it := range req.Items {
			if it.Transport == "tcp" && failed[it.Family] {
				receipt.Reject(ErrCodeReadbackMismatch, ErrCatUnconfirmed, "protocol guard mismatch")
				return
			}
		}
	}
	c.checkWallClockLocked()
	monoNow := c.monoNow()
	receipt.LeaseVersion = req.LeaseVersion
	receipt.NodeMonoMs = c.monoNowMs()
	receipt.ClockEpoch = c.clockEpoch
	intent := IntentRecord{CreatedAt: receipt.ObservedAt, PolicyEpoch: req.PolicyEpoch}
	leases := make(map[uint16]int, len(req.Items))
	for _, it := range req.Items {
		pi, ok := c.state.Items[it.ResourceID]
		if pi.DNS != nil && (!c.dns.guards[scopeFor(pi.Item)].Complete || c.blockedDomainLocked(pi)) {
			receipt.Reject(ErrCodePolicyConflict, ErrCatUnconfirmed, "domain deployment requires verification")
			return
		}
		left := c.leaseLeftLocked(pi, receipt.ObservedAt, monoNow)
		expired := left <= 0
		if !ok || pi.Item.Generation != it.Generation || pi.Item.Draining ||
			(receipt.Phase == "PREPARED" && pi.State != "prepared") ||
			(receipt.Phase == "ACTIVE" && (pi.State != "active" || expired)) {
			receipt.Reject(ErrCodeStaleRevision, ErrCatConflict, "cached resource is no longer in the requested phase")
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
			receipt.Reject(ErrCodePolicyConflict, ErrCatConflict, "cached resource configuration changed")
			return
		}
		intent.NewItems = append(intent.NewItems, pi)
		if !it.Paused {
			rem := maxInt64(1, int64(left/time.Second))
			leases[pi.Token] = int(rem)
		}
	}
	snap, err := c.backend.Inspect(ctx, c.state.InstanceID)
	if err != nil {
		receipt.Reject(ErrCodeApplyUnconfirmed, ErrCatUnconfirmed, err.Error())
		receipt.Retryable = true
		return
	}
	rows, verified := snap.checkApplied(intent, leases)
	receipt.ResourceResults = rows
	if !verified {
		receipt.Reject(ErrCodeReadbackMismatch, ErrCatUnconfirmed, "replay readback mismatch")
		receipt.Retryable = true
		return
	}
	receipt.ActualDigest = snap.Digest
	if receipt.ActualDigest == "" {
		receipt.Reject(ErrCodeReadbackMismatch, ErrCatUnconfirmed, "missing kernel digest")
		return
	}
	receipt.Success, receipt.Complete = true, true
}

func (c *Coordinator) validatePlanItems(req PlanRequest, receipt *PlanReceipt) bool {
	if len(req.Items) == 0 {
		return receipt.Reject(ErrCodeInvalidPlan, ErrCatDefiniteNotApplied, "plan items must not be empty")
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
			return receipt.Reject(ErrCodeInvalidPlan, ErrCatDefiniteNotApplied, "duplicate resource or owner mismatch")
		}
		seenIDs[rawItem.ResourceID] = true
		if ok {
			if rawItem.Generation > 0 && existing.Item.Generation > rawItem.Generation {
				return receipt.Reject(ErrCodeStaleRevision, ErrCatConflict, fmt.Sprintf("stale generation %d < existing %d for %s", rawItem.Generation, existing.Item.Generation, rawItem.ResourceID))
			}
		}
		if _, err := healthMonitor(rawItem); err != nil {
			return receipt.Reject(ErrCodeInvalidPlan, ErrCatDefiniteNotApplied, err.Error())
		}
		if code, err := ValidatePlanItem(rawItem); err != nil {
			return receipt.Reject(code, ErrCatDefiniteNotApplied, err.Error())
		}
	}
	return true
}

type stagedPlan struct {
	state         LocalState
	tokens        *TokenAllocator
	intent        IntentRecord
	monoDeadlines map[string]time.Time
	leaseVersion  int
}

func leaseDeadline(it *PlanItem, req PlanRequest, now int64) int64 {
	maxLease := defaultChainLeaseSec
	if it.Billing == "account" {
		if req.LeaseVersion >= 2 {
			maxLease = v2QuotaLeaseSec
		} else {
			maxLease = defaultQuotaLeaseSec
		}
	}
	leaseSec := it.LeaseSeconds
	if leaseSec <= 0 {
		leaseSec = req.LeaseSeconds
	}
	if leaseSec <= 0 {
		leaseSec = maxLease
	}
	leaseSec = min(leaseSec, maxLease)
	it.LeaseSeconds = leaseSec
	until := now + int64(leaseSec)*1000
	if req.LeaseUntil > 0 {
		return min(until, req.LeaseUntil)
	}
	return until
}

func (c *Coordinator) stagePlan(req PlanRequest, activate bool, receipt *PlanReceipt, resolved map[string]*DNSData) *stagedPlan {
	c.checkWallClockLocked()
	monoNow := c.monoNow()
	wallNow := c.wallNowMs()
	receipt.LeaseVersion = req.LeaseVersion
	receipt.NodeMonoMs = c.monoNowMs()
	receipt.ClockEpoch = c.clockEpoch
	for _, it := range req.Items {
		if c.state.Legacy.reserved(it.ResourceID) {
			receipt.Reject(ErrCodePolicyConflict, ErrCatConflict, "retired legacy generation")
			return nil
		}
	}
	isV2 := req.LeaseVersion >= 2
	if isV2 && req.ClockEpoch != c.clockEpoch {
		receipt.Reject(ErrCodeClockEpochStale, ErrCatConflict, "clock epoch stale")
		return nil
	}
	var ownerMeter ownerMeterView
	if isV2 {
		ownerMeter = c.ownerMeterLocked(monoNow, wallNow, true)
	}

	tokCopy := c.tokens.Clone()
	nextState := cloneLocalState(c.state)
	fencedMap := make(map[uint16]bool, len(nextState.FencedTokens))
	for _, ft := range nextState.FencedTokens {
		fencedMap[ft] = true
	}

	allocatedTokens := make(map[string]uint16, len(req.Items))
	prevItems := make(map[string]PersistedItem)
	newItems := make([]PersistedItem, 0, len(req.Items))
	stagedMono := make(map[string]time.Time, len(req.Items))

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
				receipt.Reject(ErrCodePolicyConflict, ErrCatConflict, "resource replacement requires a new resource id")
				return nil
			}
			prevItems[it.ResourceID] = prev
		}
		tok, err := tokCopy.Allocate(it)
		if err != nil {
			receipt.Reject(ErrCodeInsufficientPort, ErrCatDefiniteNotApplied, err.Error())
			return nil
		}
		allocatedTokens[it.ResourceID] = tok

		var leaseUntil int64
		if isV2 {
			capSec := defaultChainLeaseSec
			if it.Billing == "account" {
				capSec = v2QuotaLeaseSec
			}
			leaseSec := it.LeaseSeconds
			if leaseSec <= 0 {
				leaseSec = req.LeaseSeconds
			}
			if leaseSec <= 0 || leaseSec > capSec {
				leaseSec = capSec
			}
			it.LeaseSeconds = leaseSec
			monoEnd := monoNow.Add(time.Duration(leaseSec) * time.Second)
			if activate && !it.Paused && req.NodeMonoDeadlineMs <= 0 {
				receipt.Reject(ErrCodePolicyConflict, ErrCatConflict, "missing monotonic deadline for v2 activation")
				return nil
			}
			if req.NodeMonoDeadlineMs > 0 {
				reqEnd := c.procStart.Add(time.Duration(req.NodeMonoDeadlineMs) * time.Millisecond)
				if reqEnd.Before(monoEnd) {
					monoEnd = reqEnd
				}
			}
			if activate && !it.Paused && (it.Billing == "account" || it.Billing == "chain") && it.OwnerID > 0 {
				oKey := ownerKeyOf(OwnerRef{Kind: it.OwnerKind, ID: it.OwnerID})
				if ownerMeter.ownerBlocked[oKey] {
					receipt.Reject(ErrCodePolicyConflict, ErrCatConflict, "USAGE_PENDING: unacknowledged usage blocks activation")
					return nil
				}
				if mEnd, ok := ownerMeter.ownerMinMono[oKey]; ok && mEnd.Before(monoEnd) {
					monoEnd = mEnd
				}
			}
			if activate && !it.Paused && monoEnd.Sub(monoNow) < time.Second+defaultCommitSlack {
				receipt.Reject(ErrCodePolicyConflict, ErrCatConflict, "activation deadline already expired")
				return nil
			}
			if activate && !it.Paused {
				stagedMono[it.ResourceID] = monoEnd
				leaseUntil = wallNow + maxInt64(0, monoEnd.Sub(monoNow).Milliseconds())
			}
		} else {
			leaseUntil = leaseDeadline(&it, req, receipt.ObservedAt)
			if activate && !it.Paused && leaseUntil < receipt.ObservedAt+1000 {
				receipt.Reject(ErrCodePolicyConflict, ErrCatConflict, "activation deadline already expired")
				return nil
			}
		}
		stateStr := "prepared"
		pauseReason := ""
		if !activate {
			if old, ok := nextState.Items[it.ResourceID]; ok && old.State == "active" {
				receipt.Reject(ErrCodePolicyConflict, ErrCatConflict, "prepare requires a new resource generation")
				return nil
			}
			it.Paused = true
			pauseReason = PauseReasonPrepared
		} else if it.Paused {
			stateStr = "paused"
			pauseReason = PauseReasonAdminPaused
		} else if it.Draining {
			stateStr = "draining"
		} else {
			stateStr = "active"
			delete(fencedMap, tok)
		}

		pi := PersistedItem{
			Item:         it,
			Token:        tok,
			State:        stateStr,
			PauseReason:  pauseReason,
			LeaseVersion: req.LeaseVersion,
			LeaseUntil:   leaseUntil,
		}
		pi.DNS = resolved[it.ResourceID]
		if pi.DNS != nil && c.unified {
			g := c.dns.guards[scopeFor(it)]
			if g.Complete {
				pi.Loop = &g
			}
		}

		if prev, ok := prevItems[it.ResourceID]; ok {
			pi.rememberDestinations(c.state.withPendingDestinations(prev))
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
	// Both the panel and the authority activation path must bind retries to
	// the original staged resources, even when the caller supplies a digest.
	if previous, ok := c.state.PendingIntents[intentKey]; ok && !previous.samePlan(intent) {
		receipt.Reject(ErrCodePolicyConflict, ErrCatConflict, "pending command or resource changed")
		return nil
	}
	return &stagedPlan{state: nextState, tokens: tokCopy, intent: intent, monoDeadlines: stagedMono, leaseVersion: req.LeaseVersion}
}

// leaseLeftLocked is the only in-process expiry test for persisted resources.
// A V2 lease has no wall-clock fallback, even if its monotonic anchor is lost.
func (c *Coordinator) leaseLeftLocked(pi PersistedItem, wall int64, mono time.Time) time.Duration {
	if pi.LeaseVersion >= 2 {
		end, ok := c.monoDeadlines[pi.Item.ResourceID]
		if !ok {
			return 0
		}
		return end.Sub(mono)
	}
	return time.Duration(pi.LeaseUntil-wall) * time.Millisecond
}

func (c *Coordinator) buildLeaseGrantsLocked(st LocalState, wallNow int64, replay string, extraMono map[string]time.Time) ([]AppliedItem, map[uint16]LeaseGrant, map[uint16]int) {
	applied, leaseMap := st.kernelPlan(wallNow, replay)
	grants := make(map[uint16]LeaseGrant, len(applied))
	tokToItem := make(map[uint16]PersistedItem, len(st.Items))
	for _, pi := range st.Items {
		if !pi.Finalized {
			tokToItem[pi.Token] = pi
		}
	}
	monoNow := c.monoNow()
	fenced := make(map[uint16]bool, len(st.FencedTokens))
	for _, tok := range st.FencedTokens {
		fenced[tok] = true
	}
	for _, a := range applied {
		pi, ok := tokToItem[a.Token]
		sec := leaseMap[a.Token]
		leaseMap[a.Token] = 0
		grants[a.Token] = LeaseGrant{}
		// kernelPlan also pauses unconfirmed overlays, even when the old
		// resource with this token is still active in st.Items.
		if !ok || a.Item.Paused || pi.Item.Paused || pi.State == "prepared" || pi.State == "paused" ||
			fenced[a.Token] || c.rollbackPending {
			continue
		}
		if pi.LeaseVersion < 2 {
			leaseMap[a.Token] = sec
			grants[a.Token] = LeaseGrant{Seconds: sec}
			continue
		}
		end, staged := extraMono[pi.Item.ResourceID]
		if !staged {
			end = c.monoDeadlines[pi.Item.ResourceID]
		}
		if end.IsZero() || !end.After(monoNow) {
			continue
		}
		maxSec := defaultChainLeaseSec
		if !c.unified && pi.Item.Billing == "account" {
			maxSec = v2QuotaLeaseSec
		}
		grants[a.Token] = LeaseGrant{MonoDeadline: end, MaxSec: maxSec}
		leaseMap[a.Token] = min(maxSec, int(end.Sub(monoNow)/time.Second))
	}
	return applied, grants, leaseMap
}

func (c *Coordinator) applyStateLocked(ctx context.Context, st LocalState, wallNow int64, replay string, extraMono map[string]time.Time) (map[uint16]int, error) {
	if err := c.protectUnknownLocked(ctx, &st); err != nil {
		return nil, err
	}
	applied, grants, leaseMap := c.buildLeaseGrantsLocked(st, wallNow, replay, extraMono)
	if db, ok := c.backend.(DeadlineBackend); ok {
		appliedSec, err := db.ApplyDeadlines(ctx, st.InstanceID, applied, st.FencedTokens, grants)
		if err != nil {
			return nil, err
		}
		if appliedSec != nil {
			return appliedSec, nil
		}
		return leaseMap, nil
	}
	monoNow := c.monoNow()
	for tok, g := range grants {
		if !g.MonoDeadline.IsZero() {
			rem := g.MonoDeadline.Sub(monoNow) - defaultCommitSlack
			sec := int(rem / time.Second)
			if sec < 0 {
				sec = 0
			}
			if g.MaxSec > 0 && sec > g.MaxSec {
				sec = g.MaxSec
			}
			leaseMap[tok] = sec
		}
	}
	if err := c.backend.Apply(ctx, st.InstanceID, applied, st.FencedTokens, leaseMap); err != nil {
		return nil, err
	}
	return leaseMap, nil
}

func (c *Coordinator) abortStaged(intent IntentRecord, openedPorts []int) {
	for _, p := range openedPorts {
		c.tcpProbe.StopListener(p)
	}
	if _, retry := c.state.PendingIntents[intent.CommandID]; c.wal != nil && !retry {
		intent.State = "ABORTED"
		c.warnWAL(c.wal.Append(intent))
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
				receipt.Reject(ErrCodeJournalFailed, ErrCatDefiniteNotApplied, err.Error())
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
	appliedSec, err := c.applyStateLocked(ctx, plan.state, receipt.ObservedAt, intent.CommandID, plan.monoDeadlines)
	if err != nil {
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

	afterWall := c.wallNowMs()
	afterMono := c.monoNow()
	if plan.leaseVersion >= 2 {
		for i := range intent.NewItems {
			pi := intent.NewItems[i]
			if !pi.Item.Paused && pi.State != "prepared" {
				if sec, has := appliedSec[pi.Token]; has && sec > 0 {
					pi.LeaseUntil = afterWall + int64(sec)*1000
					intent.NewItems[i] = pi
					plan.state.Items[pi.Item.ResourceID] = pi
					if dl, hasMono := plan.monoDeadlines[pi.Item.ResourceID]; hasMono {
						eff := afterMono.Add(time.Duration(sec) * time.Second)
						if eff.Before(dl) {
							plan.monoDeadlines[pi.Item.ResourceID] = eff
						}
					}
				}
			}
		}
		plan.intent = intent
		receipt.ObservedAt = afterWall
	}
	receipt.NodeMonoMs = c.monoNowMs()
	receipt.ClockEpoch = c.clockEpoch

	snap, err := c.backend.Inspect(ctx, c.state.InstanceID)
	if err != nil {
		c.keepPending(intent)
		receipt.FailureCode = ErrCodeApplyUnconfirmed
		receipt.ErrorCategory = ErrCatUnconfirmed
		receipt.Message = "apply succeeded but kernel readback failed: " + err.Error()
		receipt.Retryable = true
		return receipt
	}

	results, ok := snap.checkApplied(intent, appliedSec)
	receipt.ResourceResults = results
	if !ok || snap.Digest == "" {
		c.keepPending(intent)
		receipt.Reject(ErrCodeReadbackMismatch, ErrCatUnconfirmed, "kernel readback did not confirm all requested resources")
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
		wantLease := !pi.Item.Paused && pi.State != "prepared"
		actualSec := leases[pi.Token]
		observedTarget, reason := snap.verify(pi, wantLease)
		if reason == "" && wantLease && actualSec <= 0 {
			reason = "LEASE_BUDGET_EXHAUSTED"
		}
		if reason != "" {
			allVerified = false
		}
		leaseRem := int64(0)
		if wantLease {
			if actualSec > 0 {
				leaseRem = int64(actualSec)
			} else {
				leaseRem = maxInt64(0, (pi.LeaseUntil-intent.CreatedAt)/1000)
			}
		}
		results = append(results, ResourceStatus{
			ResourceID:     pi.Item.ResourceID,
			Token:          pi.Token,
			Present:        present,
			RawD:           strconv.FormatUint(cr.OrigBytes, 10),
			RawU:           strconv.FormatUint(cr.ReplyBytes, 10),
			LeaseRemaining: leaseRem,
			LeaseUntil:     pi.LeaseUntil,
			PauseReason:    pi.PauseReason,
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
	// An activated exit is still a candidate until the entry is published.
	// RetirePlan owns the lifetime of the last confirmed recovery evidence.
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
		receipt.Reject(ErrCodeReadbackMismatch, ErrCatUnconfirmed, "missing kernel digest")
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
		c.warnWAL(c.wal.checkpoint(nextState.PendingIntents))
	}
	c.state = nextState
	c.tokens = plan.tokens
	if c.monoDeadlines == nil {
		c.monoDeadlines = make(map[string]time.Time)
	}
	for _, item := range intent.NewItems {
		rid := item.Item.ResourceID
		if dl, ok := plan.monoDeadlines[rid]; ok {
			c.monoDeadlines[rid] = dl
		} else {
			delete(c.monoDeadlines, rid)
		}
	}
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

	c.checkWallClockLocked()
	monoNow := c.monoNow()
	now := c.wallNowMs()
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
		NodeMonoMs:         c.monoNowMs(),
		ClockEpoch:         c.clockEpoch,
		SnapshotGeneration: c.state.SnapshotGen,
	}
	if c.journalCorrupt || !c.sessionMatches(req) || (req.NodeID != 0 && c.nodeID != 0 && req.NodeID != c.nodeID) {
		receipt.Reject(ErrCodeApplyUnconfirmed, ErrCatUnconfirmed, "inspection identity or local state unavailable")
		return receipt
	}

	sampledBeforeInspect := false
	if req.SampleBeforeInspect {
		if err := c.sampleCountersLocked(ctx, now); err != nil {
			receipt.Reject(ErrCodeApplyUnconfirmed, ErrCatUnconfirmed, "sample before inspect failed: "+err.Error())
			receipt.Retryable = true
			return receipt
		}
		sampledBeforeInspect = true
	}
	ownerMeter := c.ownerMeterLocked(monoNow, now, req.SampleBeforeInspect)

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
	if len(targetIDs) == 0 && req.OwnerFilter != nil && req.OwnerFilter.Kind != "" && req.OwnerFilter.ID > 0 {
		seen := make(map[string]struct{})
		for rid, pi := range c.state.Items {
			if pi.Item.OwnerKind == req.OwnerFilter.Kind && pi.Item.OwnerID == req.OwnerFilter.ID {
				seen[rid] = struct{}{}
				targetIDs = append(targetIDs, rid)
			}
		}
		for _, intent := range c.state.PendingIntents {
			if intent.Owner == *req.OwnerFilter {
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
	if len(targetIDs) == 0 && (req.OwnerFilter == nil || req.OwnerFilter.ID <= 0) {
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
		receipt.Reject(ErrCodePolicyConflict, ErrCatConflict, "inspection snapshot changed")
		return receipt
	}
	if req.Cursor != "" {
		idx, parseErr := strconv.Atoi(req.Cursor)
		if parseErr != nil || idx < 0 || idx > totalCount {
			receipt.Reject(ErrCodeInvalidPlan, ErrCatDefiniteNotApplied, "invalid inspection cursor")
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
		if left := c.leaseLeftLocked(pi, now, monoNow); snap.LeasedTokens[pi.Token] && left > 0 {
			leaseRem = maxInt64(1, int64(left/time.Second))
		}
		results = append(results, ResourceStatus{
			ResourceID:         rid,
			Token:              pi.Token,
			Present:            snap.TokensPresent[pi.Token],
			Verified:           reason == "" && snap.StructuredReadback,
			Reason:             reason,
			PauseReason:        pi.PauseReason,
			PendingUsageCount:  ownerMeter.resCount[rid],
			OldestPendingAgeMs: ownerMeter.resOldestAgeMs[rid],
			State:              pi.State,
			ActiveFlows:        grouped[pi.Token],
			RawD:               strconv.FormatUint(cr.OrigBytes, 10),
			RawU:               strconv.FormatUint(cr.ReplyBytes, 10),
			LeaseRemaining:     leaseRem,
			LeaseUntil:         pi.LeaseUntil,
			PolicyEpoch:        c.state.OwnerPolicyEpochs[ownerKeyOf(OwnerRef{Kind: pi.Item.OwnerKind, ID: pi.Item.OwnerID})],
			Generation:         pi.Item.Generation,
			Fenced:             snap.FencedTokens[pi.Token] || pi.Item.Paused,
			Draining:           pi.State == "draining",
			ObservedTarget:     obsTarget,
		})
	}

	if req.OwnerFilter != nil && req.OwnerFilter.Kind != "" && req.OwnerFilter.ID > 0 {
		receipt.OwnerAudit = c.buildOwnerAuditLocked(*req.OwnerFilter, snap, ownerMeter, sampledBeforeInspect)
	}
	receipt.Success = receipt.FailureCode == ""
	receipt.TotalCount = totalCount
	receipt.NextCursor = nextCursor
	receipt.Complete = complete
	if !snap.StructuredReadback || snap.Digest == "" {
		receipt.Reject(ErrCodeReadbackMismatch, ErrCatUnconfirmed, "missing structured inspection or kernel digest")
		return receipt
	}
	receipt.ActualDigest = snap.Digest
	receipt.ResourceResults = results
	return receipt
}

func (c *Coordinator) buildOwnerAuditLocked(owner OwnerRef, snap InspectSnapshot, ownerMeter ownerMeterView, sampled bool) *OwnerAudit {
	oKey := ownerKeyOf(owner)
	audit := &OwnerAudit{
		Owner:       owner,
		Sampled:     sampled,
		PolicyEpoch: c.state.OwnerPolicyEpochs[oKey],
		Resources:   make([]OwnerAuditResource, 0),
	}
	pendingByRID := make(map[string]bool)
	for _, intent := range c.state.PendingIntents {
		if intent.Owner == owner {
			audit.AnyPendingIntent = true
			for id := range intent.AllocatedTokens {
				pendingByRID[id] = true
			}
		}
	}
	gapByRID := make(map[string]bool)
	for _, b := range c.state.PendingBatches {
		if b.CounterGap {
			gapByRID[b.ResourceID] = true
		}
	}
	for _, rid := range sortedKeys(c.state.Items) {
		pi := c.state.Items[rid]
		if pi.Item.OwnerKind != owner.Kind || pi.Item.OwnerID != owner.ID {
			continue
		}
		var maxLastSeq, minAckedSeq int64
		hasMeter := false
		hasGap := gapByRID[rid]
		for _, base := range c.state.MeterBaselines {
			if base.ResourceID != rid {
				continue
			}
			if !hasMeter {
				maxLastSeq = base.LastSeq
				minAckedSeq = base.AckedSeq
				hasMeter = true
			} else {
				if base.LastSeq > maxLastSeq {
					maxLastSeq = base.LastSeq
				}
				if base.AckedSeq < minAckedSeq {
					minAckedSeq = base.AckedSeq
				}
			}
			if base.Gap {
				hasGap = true
			}
		}
		pCount := ownerMeter.resCount[rid]
		pAge := ownerMeter.resOldestAgeMs[rid]
		unsettled := pCount > 0 || hasGap || (hasMeter && minAckedSeq < maxLastSeq)
		audit.TotalPendingUsage += pCount
		if pAge > audit.OldestPendingAgeMs {
			audit.OldestPendingAgeMs = pAge
		}
		if hasGap {
			audit.AnyCounterGap = true
		}
		if unsettled {
			audit.AnyUnsettled = true
		}
		audit.Resources = append(audit.Resources, OwnerAuditResource{
			ResourceID:         rid,
			Token:              pi.Token,
			Transport:          pi.Item.Transport,
			Generation:         pi.Item.Generation,
			MeterEpoch:         pi.Item.MeterEpoch,
			BindingID:          pi.Item.BindingID,
			State:              pi.State,
			Fenced:             snap.FencedTokens[pi.Token] && pi.Item.Paused,
			Leased:             snap.LeasedTokens[pi.Token],
			PauseReason:        pi.PauseReason,
			PolicyEpoch:        audit.PolicyEpoch,
			PendingIntent:      pendingByRID[rid],
			PendingUsageCount:  pCount,
			OldestPendingAgeMs: pAge,
			HasCounterGap:      hasGap,
			LastSeq:            maxLastSeq,
			AckedSeq:           minAckedSeq,
			Settled:            !unsettled,
			Finalized:          pi.Finalized,
		})
	}
	return audit
}

func cancelPending(st *LocalState, key string, intent IntentRecord, now int64) {
	st.Commands[key] = PlanReceipt{CommandID: key, RequestDigest: intent.RequestDigest,
		FailureCode: ErrCodeBlocked, ObservedAt: now}
	delete(st.PendingIntents, key)
}

// A cleanup failure must not turn a durable acknowledgement into a failure.
// The next operation retries maintenance without a per-attempt warning storm.
func (c *Coordinator) warnWAL(err error) {
	if err != nil && time.Since(c.lastWALWarning) >= time.Minute {
		c.lastWALWarning = time.Now()
		slog.Warn("nftables recovery log cleanup deferred", "error", err)
	}
}

func (c *Coordinator) finishCancelled(cancelled []IntentRecord) {
	if c.wal != nil && len(cancelled) != 0 {
		c.warnWAL(c.wal.checkpoint(c.state.PendingIntents))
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
	now := c.wallNowMs()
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
	leases, err := c.applyStateLocked(ctx, next, now, "", nil)
	if err != nil {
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

	now := c.wallNowMs()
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
				receipt.Reject(ErrCodeCleanupPending, ErrCatCleanupPending, "awaiting usage before abort")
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

	if _, err := c.applyStateLocked(ctx, nextState, now, "", nil); err != nil {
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
	for _, st := range results {
		if !st.Present {
			delete(c.monoDeadlines, st.ResourceID)
		}
	}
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
		if ep.IP != "" && !seen[ep] {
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
func (c *Coordinator) cleanupFlows(ctx context.Context, req PlanRequest) (map[uint16]int64, string) {
	items := make(map[uint16]PlanItem, len(req.ResourceIDs))
	for _, rid := range req.ResourceIDs {
		if pi, ok := c.state.Items[rid]; ok {
			items[pi.Token] = c.state.withPendingDestinations(pi).cleanupItem()
		}
	}
	if len(items) == 0 {
		return nil, ""
	}
	if req.DeleteConntrack {
		if err := c.backend.DeleteConntrack(ctx, items); err != nil {
			return nil, CleanupDeleteFailed
		}
	}
	flows, err := c.backend.ListConntrack(ctx)
	if err != nil {
		return nil, CleanupListFailed
	}
	remaining := make(map[uint16]int64)
	for _, f := range flows {
		if _, ok := items[f.Token]; ok {
			remaining[f.Token]++
		}
	}
	return remaining, ""
}

// FenceService immediately stops new inbound connections AND drops established flows (original & reply)
// for the requested resources, optionally deleting exact matching conntrack entries.
func (c *Coordinator) FenceService(ctx context.Context, req PlanRequest) PlanReceipt {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.fenceLocked(ctx, req, false)
}
func (c *Coordinator) fenceLocked(ctx context.Context, req PlanRequest, local bool) PlanReceipt {

	now := c.wallNowMs()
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
	if !c.checkScope(req, &receipt, local) {
		return receipt
	}
	if epoch := c.state.OwnerPolicyEpochs[ownerKeyOf(req.Owner)]; epoch > req.PolicyEpoch && (req.Schema >= 2 || req.PolicyEpoch > 0) {
		receipt.Reject(ErrCodePolicyConflict, ErrCatConflict, "superseded policy epoch")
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
	var settle bool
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
		settle = settle || (!pi.Item.Paused && pi.metered())
		pi.Item.Paused = true
		if pi.State != "prepared" {
			pi.State = "paused"
			pi.PauseReason = PauseReasonExplicitFence
		} else if pi.PauseReason == "" {
			pi.PauseReason = PauseReasonPrepared
		}
		nextState.Items[rid] = pi
		fenceTokens = append(fenceTokens, pi.Token)
		fencedMap[pi.Token] = true
		results = append(results, ResourceStatus{ResourceID: rid, Token: pi.Token, Present: true, Fenced: true, PauseReason: pi.PauseReason})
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
	for _, rid := range req.ResourceIDs {
		delete(c.monoDeadlines, rid)
	}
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
		if _, err := c.applyStateLocked(ctx, nextState, now, "", nil); err != nil {
			receipt.Reject(classifyBackendErr(err), ErrCatUnconfirmed, err.Error())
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
		receipt.Reject(ErrCodeJournalFailed, ErrCatUnconfirmed, checkpointErr.Error())
		receipt.Retryable = true
		return receipt
	}
	snapshot, err := c.backend.Inspect(ctx, nextState.InstanceID)
	if err == nil {
		for _, tok := range fenceTokens {
			if !snapshot.FencedTokens[tok] || snapshot.LeasedTokens[tok] {
				err = errors.New("fence readback mismatch")
				break
			}
		}
	}
	if err == nil && req.DeleteConntrack {
		remaining, cause := c.cleanupFlows(ctx, req)
		for i, row := range results {
			if !row.Present {
				continue
			}
			switch {
			case cause != "":
				results[i].Reason = cause
				results[i].ActiveFlows = -1
			case remaining[row.Token] > 0:
				results[i].Reason = CleanupFlows
				results[i].ActiveFlows = remaining[row.Token]
			}
		}
		if cause != "" {
			err = errors.New(cause)
		} else if len(remaining) > 0 {
			err = errors.New("active flows after fence")
		}
	} else if err != nil {
		for i, row := range results {
			if row.Present {
				results[i].Reason = ErrCodeReadbackMismatch
			}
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
	// This exact set was read back. A later unrelated stop must not
	// inherit a spurious pending retry for already-confirmed tokens.
	c.retryFences = slices.DeleteFunc(c.retryFences, func(t uint16) bool { return slices.Contains(fenceTokens, t) })
	// A prompt resume must still wait for the final usage ACK. Wake the
	// existing worker on the first fence instead of waiting for its next
	// five-second tick. Never block a control command on the HTTP sender.
	if settle {
		select {
		case c.usageWake <- struct{}{}:
		default:
		}
	}
	receipt.Success = true
	return receipt
}

// Validate the entire list before the first kernel mutation.
func (c *Coordinator) checkResourceScope(req PlanRequest, receipt *PlanReceipt) bool {
	return c.checkScope(req, receipt, false)
}
func (c *Coordinator) checkScope(req PlanRequest, receipt *PlanReceipt, local bool) bool {
	if c.journalCorrupt {
		return receipt.Reject(ErrCodeJournalFailed, ErrCatUnconfirmed, c.recoveryReason())
	}
	bad := len(req.ResourceIDs) == 0 || (req.NodeID != 0 && c.nodeID != 0 && req.NodeID != c.nodeID) ||
		!local && (!c.sessionMatches(req) ||
			(req.Schema >= 2 && c.authNodeID > 0 && (req.SessionID == "" || req.Owner.ID <= 0 || req.NodeID != c.authNodeID)))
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
							return receipt.Reject(ErrCodePolicyConflict, ErrCatConflict, "cannot partially fence a pending batch")
						}
					}
					break
				}
				receipt.Retryable = true
				return receipt.Reject(ErrCodeApplyUnconfirmed, ErrCatUnconfirmed, "pending resource must be reconciled first")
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
	return c.retireLocked(ctx, req)
}
func (c *Coordinator) retireLocked(ctx context.Context, req PlanRequest) PlanReceipt {
	return c.retireConfirmedLocked(ctx, req, nil)
}

// released names only a permanently missing meter for which the matching
// physical release was explicitly requested. Its journal remains unsettled.
func (c *Coordinator) retireConfirmedLocked(ctx context.Context, req PlanRequest, released map[string]bool) PlanReceipt {

	now := c.wallNowMs()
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
		if c.journal != nil && c.journal.Path() != "" {
			if err := c.journal.SaveWithBackup(staged); err != nil {
				receipt.FailureCode = ErrCodeJournalFailed
				receipt.ErrorCategory = ErrCatUnconfirmed
				receipt.Message = err.Error()
				return receipt
			}
		}
		c.state = staged
		if _, err := c.applyStateLocked(ctx, staged, now, "", nil); err != nil {
			receipt.FailureCode = classifyBackendErr(err)
			receipt.ErrorCategory = ErrCatUnconfirmed
			receipt.Message = err.Error()
			return receipt
		}
	}
	// Check the last connection before the final counters. Packets can still
	// arrive on an established flow while the listener is draining.
	remaining, cleanupErr := c.cleanupFlows(ctx, req)
	// In unified mode finalBookLocked reads the exact ending stream, not
	// unrelated owners that might be under investigation.
	if !c.unified {
		if err := c.sampleCountersLocked(ctx, now); err != nil {
			receipt.FailureCode = ErrCodeCleanupPending
			receipt.ErrorCategory = ErrCatCleanupPending
			receipt.Message = err.Error()
			return receipt
		}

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
		if c.unified && pi.metered() && (pi.Item.Role == "forward" || pi.Item.Role == "entry") {
			unsettled = cleanupErr != "" || activeFlows > 0 || (!released[rid] && !c.finalBookLocked(ctx, pi, req.OperationID))
		}
		for _, b := range nextState.PendingBatches {
			if b.ResourceID == rid {
				unsettled = true
				break
			}
		}
		if cleanupErr != "" || activeFlows > 0 || unsettled {
			cleanupPending = true
			pi.Item.Draining = true
			if pi.State != "prepared" {
				pi.State = "draining"
			}
			nextState.Items[rid] = pi
			reason := CleanupFlows
			if unsettled {
				reason = CleanupUsage
			}
			if cleanupErr != "" {
				activeFlows = -1
				reason = cleanupErr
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
		nextState.keepRecoveryDNS(req, pi)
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
				receipt.Reject(ErrCodeJournalFailed, ErrCatUnconfirmed, err.Error())
				receipt.Retryable = true
				return receipt
			}
		}
		c.state = checkpoint
	}
	if _, err := c.applyStateLocked(ctx, nextState, now, "", nil); err != nil {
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
	for _, st := range results {
		if !st.Present {
			delete(c.monoDeadlines, st.ResourceID)
		}
	}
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

// Losing a deadline is irreversible within this generation. Persist the same
// decision used by the kernel so a later full apply cannot restore the old TTL.
func (c *Coordinator) expireItemLocked(rid string, pi PersistedItem, reason string) {
	pi.Item.Paused = true
	pi.State = "paused"
	if pi.PauseReason == "" || reason == PauseReasonClockAnomaly {
		pi.PauseReason = reason
	}
	c.state.Items[rid] = pi
	delete(c.monoDeadlines, rid)
	c.state.FencedTokens = addFence(c.state.FencedTokens, pi.Token)
	c.checkpointDirty = true
}

// Fence before the journal write. A failed flush must leave the decision
// active in memory and queued for retry, even if the whole batch failed.
func (c *Coordinator) enforceFencesLocked(ctx context.Context, tokens []uint16) error {
	var fenceErr, saveErr error
	if len(tokens) > 0 && c.backend != nil {
		fenceErr = c.backend.FenceTokens(ctx, c.state.InstanceID, tokens, nil)
		if fenceErr == nil {
			var snap InspectSnapshot
			snap, fenceErr = c.backend.Inspect(ctx, c.state.InstanceID)
			if fenceErr == nil {
				for _, tok := range tokens {
					if !snap.FencedTokens[tok] || snap.LeasedTokens[tok] {
						fenceErr = fmt.Errorf("lease fence unconfirmed for token %d", tok)
						break
					}
				}
			}
		}
		if fenceErr != nil {
			for _, tok := range tokens {
				c.retryFences = addFence(c.retryFences, tok)
			}
		}
	}
	if c.checkpointDirty && c.journal != nil && c.journal.Path() != "" {
		saveErr = c.journal.SaveWithBackup(c.state)
		c.checkpointDirty = saveErr != nil
	}
	return errors.Join(fenceErr, saveErr)
}

func (c *Coordinator) stopRenewalsLocked(ctx context.Context, stop map[string]bool, rows []ResourceStatus) error {
	if len(stop) == 0 {
		return nil
	}
	tokens := make([]uint16, 0, len(stop))
	changed := false
	for rid := range stop {
		pi := c.state.Items[rid]
		if !pi.Item.Paused {
			c.expireItemLocked(rid, pi, PauseReasonLeaseExpired)
			changed = true
		}
		tokens = append(tokens, pi.Token)
	}
	if changed {
		c.state.SnapshotGen++
	}
	err := c.enforceFencesLocked(ctx, tokens)
	for i := range rows {
		st := &rows[i]
		if stop[st.ResourceID] {
			st.Fenced = err == nil
			st.PauseReason = c.state.Items[st.ResourceID].PauseReason
			st.Verified = false
			st.LeaseRemaining, st.LeaseUntil = 0, 0
		}
	}
	return err
}

// RenewLease extends kernel lease timeouts for active, non-paused, non-expired resources
// if the unacknowledged usage queue is healthy and no backward clock jump occurred.
func (c *Coordinator) RenewLease(ctx context.Context, req PlanRequest) (out PlanReceipt) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.unified {
		out.Reject(ErrCodePolicyConflict, ErrCatDefiniteNotApplied, "renewal requires scoped authorization")
		return out
	}
	return c.renewLocked(ctx, req, nil)
}

// The public request path cannot supply a local deadline. The authority
// adapter derives these independently for the validated local token set.
func (c *Coordinator) renewLocked(ctx context.Context, req PlanRequest, local map[string]time.Time) (out PlanReceipt) {
	c.checkWallClockLocked()
	monoNow := c.monoNow()
	now := c.wallNowMs()
	isV2 := req.LeaseVersion >= 2
	out = PlanReceipt{
		OperationID:  req.OperationID,
		NodeID:       c.nodeID,
		SessionID:    c.sessionID,
		InstanceID:   c.state.InstanceID,
		Phase:        "LEASE_RENEWED",
		ObservedAt:   now,
		LeaseVersion: req.LeaseVersion,
		NodeMonoMs:   c.monoNowMs(),
		ClockEpoch:   c.clockEpoch,
	}
	fail := func(err error) PlanReceipt {
		out.FailureCode = ErrCodeApplyUnconfirmed
		out.ErrorCategory = ErrCatUnconfirmed
		out.Message = err.Error()
		out.Retryable = true
		return out
	}
	for _, rid := range req.ResourceIDs {
		if !req.ExpireOnly && c.state.Legacy.reserved(rid) {
			out.Reject(ErrCodePolicyConflict, ErrCatConflict, "legacy resource cannot renew")
			return out
		}
	}
	if len(req.ResourceIDs) == 0 || c.journalCorrupt || c.rollbackPending || now/1000 < c.lastClockSec-5 ||
		(req.NodeID != 0 && c.nodeID != 0 && req.NodeID != c.nodeID) || local == nil && !c.sessionMatches(req) {
		out.FailureCode = ErrCodePolicyConflict
		out.Message = "invalid renewal scope, clock or deadline"
		return out
	}
	if local == nil && !c.acceptsLeaseVersion(req) {
		out.FailureCode = ErrCodeInvalidPlan
		out.Message = "unsupported lease version"
		return out
	}
	if req.ExpireOnly && !isV2 {
		out.FailureCode = ErrCodePolicyConflict
		out.Message = "expireOnly requires v2 scope"
		return out
	}
	if isV2 {
		c.sessionV2 = true
		if !req.ExpireOnly && req.ClockEpoch != c.clockEpoch {
			out.FailureCode = ErrCodeClockEpochStale
			out.ErrorCategory = ErrCatConflict
			out.Message = "clock epoch stale"
			out.Retryable = true
			return out
		}
		if local == nil && (req.SessionID == "" || req.NodeID != c.nodeID || (!req.ExpireOnly && req.NodeMonoDeadlineMs <= 0)) {
			out.FailureCode = ErrCodePolicyConflict
			out.Message = "invalid v2 renewal scope or monotonic deadline"
			return out
		}
	} else if req.Schema >= 2 && (req.LeaseUntil <= now || req.SessionID == "" || req.NodeID != c.nodeID) {
		out.FailureCode = ErrCodePolicyConflict
		out.Message = "invalid renewal scope, clock or deadline"
		return out
	}

	pendingIDs := make(map[string]bool)
	for _, pending := range c.state.PendingIntents {
		for id := range pending.AllocatedTokens {
			pendingIDs[id] = true
		}
	}
	ownerMeter := c.ownerMeterLocked(monoNow, now, isV2)
	failedProtocols := c.ensureProtocols(ctx)

	renewGrants := make(map[uint16]LeaseGrant)
	renewV1 := make(map[uint16]int)
	plannedMono := make(map[string]time.Time)
	deadlines := make(map[string]int64)
	// Apply an earlier authorization limit even if renew, readback or
	// persistence fails. No stale epoch or pending command may shorten a lease.
	stop := make(map[string]bool)
	shortening := make(map[string]bool)
	defer func() {
		if err := c.stopRenewalsLocked(ctx, shortening, out.ResourceResults); err != nil {
			out = fail(err)
			out.Success = false
		}
	}()
	seen := make(map[string]bool)
	for _, rid := range req.ResourceIDs {
		if seen[rid] {
			continue
		}
		seen[rid] = true
		pi, ok := c.state.Items[rid]
		st := ResourceStatus{
			ResourceID:         rid,
			Present:            ok,
			Token:              pi.Token,
			Generation:         pi.Item.Generation,
			Draining:           pi.Item.Draining,
			PauseReason:        pi.PauseReason,
			PendingUsageCount:  ownerMeter.resCount[rid],
			OldestPendingAgeMs: ownerMeter.resOldestAgeMs[rid],
		}
		if !ok {
			st.Reason = "NOT_FOUND"
			out.ResourceResults = append(out.ResourceResults, st)
			continue
		}
		ownerKey := ownerKeyOf(OwnerRef{Kind: pi.Item.OwnerKind, ID: pi.Item.OwnerID})
		epoch := c.state.OwnerPolicyEpochs[ownerKey]
		st.PolicyEpoch = epoch
		requested := req.PolicyEpoch
		if val, hasEpoch := req.LeaseEpochs[rid]; hasEpoch {
			requested = val
		}
		capSec := defaultChainLeaseSec
		if local == nil && pi.Item.Billing == "account" {
			if isV2 {
				capSec = v2QuotaLeaseSec
			} else {
				capSec = defaultQuotaLeaseSec
			}
		}
		sec := req.LeaseSeconds
		if sec <= 0 || sec > capSec {
			sec = capSec
		}

		var remaining int
		var until int64
		var monoEnd time.Time
		left := c.leaseLeftLocked(pi, now, monoNow)
		expiredLocally := left <= 0
		if isV2 {
			monoEnd = monoNow.Add(time.Duration(sec) * time.Second)
			reqEnd := c.procStart.Add(time.Duration(req.NodeMonoDeadlineMs) * time.Millisecond)
			if local != nil {
				reqEnd = local[rid]
			}
			if reqEnd.Before(monoEnd) {
				monoEnd = reqEnd
			}
			if (pi.Item.Billing == "account" || pi.Item.Billing == "chain") && ownerKey != "" {
				if mEnd, hasCap := ownerMeter.ownerMinMono[ownerKey]; hasCap && mEnd.Before(monoEnd) {
					monoEnd = mEnd
				}
			}
			remDur := monoEnd.Sub(monoNow) - defaultCommitSlack
			remaining = int(remDur / time.Second)
			if remaining > capSec {
				remaining = capSec
			}
			until = now + maxInt64(0, int64(remaining)*1000)
		} else {
			until = now + int64(sec)*1000
			if req.LeaseUntil > 0 && req.LeaseUntil < until {
				until = req.LeaseUntil
			}
			// Round down. A retransmission cannot extend the panel's fixed deadline.
			remaining = int((until - now) / 1000)
		}

		meterBlocked := ownerMeter.resBlocked[rid] || pi.Finalized
		if isV2 && (pi.Item.Billing == "account" || pi.Item.Billing == "chain") && ownerKey != "" && ownerMeter.ownerBlocked[ownerKey] {
			meterBlocked = true
		}

		// Policy epoch mismatch is checked BEFORE metering/pause/expiry so stale
		// generations never trigger spurious auto-recovery or mask revocation.
		switch {
		case pi.Item.Transport == "tcp" && failedProtocols[pi.Item.Family]:
			st.Reason = "PROTOCOL_GUARD_UNCONFIRMED"
		case pendingIDs[rid]:
			st.Reason = "APPLY_UNCONFIRMED"
		case (isV2 && requested <= 0) || ((req.Schema >= 2 || requested > 0) && requested != epoch && !(local != nil && requested > epoch)):
			st.Reason = "STALE_POLICY"
		case pi.Item.Draining != req.DrainOnly[rid]:
			st.Reason = "DRAIN_SCOPE_MISMATCH"
		case meterBlocked:
			st.Reason = "USAGE_PENDING"
		case pi.State == "prepared":
			if st.PauseReason == "" {
				st.PauseReason = PauseReasonPrepared
			}
			if isV2 {
				st.Reason = PauseReasonPrepared
			} else {
				st.Reason = "EXPIRED_OR_PAUSED"
			}
		case pi.Item.Paused:
			if st.PauseReason == "" {
				st.PauseReason = PauseReasonAdminPaused
			}
			if isV2 {
				st.Reason = st.PauseReason
			} else {
				st.Reason = "EXPIRED_OR_PAUSED"
			}
		case expiredLocally:
			if st.PauseReason == "" {
				st.PauseReason = PauseReasonLeaseExpired
			}
			if isV2 {
				st.Reason = PauseReasonLeaseExpired
			} else {
				st.Reason = "EXPIRED_OR_PAUSED"
			}
		case req.ExpireOnly || remaining < 1:
			if isV2 {
				st.Reason = "LEASE_BUDGET_EXHAUSTED"
			} else {
				st.Reason = "EXPIRED_OR_PAUSED"
			}
		case pi.DNS != nil && !pi.Item.Draining && !c.dns.guards[scopeFor(pi.Item)].Complete &&
			(!isV2 || monoEnd.Sub(monoNow) >= left):
			// A reconnect can deliver the lease batch before the new guard.
			// Keep only the existing grant. Earlier deadlines, revocations and
			// draining flows do not depend on configuration synchronization.
			st.Reason = "DNS_GUARD_PENDING"
		default:
			if isV2 {
				renewGrants[pi.Token] = LeaseGrant{MonoDeadline: monoEnd, MaxSec: capSec}
				plannedMono[rid] = monoEnd
				deadlines[rid] = until
			} else {
				renewV1[pi.Token] = remaining
				deadlines[rid] = now + int64(remaining)*1000
			}
		}
		// A lost expiry receipt can be retried. Re-check the fence in the kernel
		// without changing the generation or any administrative pause reason.
		retryExpiry := req.ExpireOnly && pi.Item.Paused && pi.PauseReason == PauseReasonLeaseExpired
		if (isV2 || pi.LeaseVersion >= 2) && !pendingIDs[rid] && requested > 0 && requested == epoch && pi.Item.Draining == req.DrainOnly[rid] &&
			(!pi.Item.Paused || retryExpiry) && pi.State != "prepared" && !pi.Finalized {
			earlier := time.Duration(until-now)*time.Millisecond < left
			if isV2 {
				earlier = monoEnd.Sub(monoNow) < left
			}
			if req.ExpireOnly || remaining < 1 || expiredLocally || (earlier && st.Reason != "") {
				stop[rid] = true
			} else if earlier {
				shortening[rid] = true
			}
		}
		out.ResourceResults = append(out.ResourceResults, st)
	}
	if err := c.stopRenewalsLocked(ctx, stop, out.ResourceResults); err != nil {
		return fail(err)
	}
	if len(renewGrants) == 0 && len(renewV1) == 0 {
		out.FailureCode = ErrCodePolicyConflict
		out.Message = "no eligible lease targets"
		return out
	}

	var appliedSec map[uint16]int
	if isV2 {
		if db, ok := c.backend.(DeadlineBackend); ok {
			var err error
			appliedSec, err = db.RenewLeaseDeadlines(ctx, c.state.InstanceID, renewGrants)
			for rid := range plannedMono {
				if sec, written := appliedSec[c.state.Items[rid].Token]; written && sec <= 0 {
					shortening[rid] = true
				}
			}
			if err != nil {
				return fail(err)
			}
		} else {
			nowForFallback := c.monoNow()
			fallback := make(map[uint16]int, len(renewGrants))
			for tok, g := range renewGrants {
				rem := g.MonoDeadline.Sub(nowForFallback) - defaultCommitSlack
				sec := int(rem / time.Second)
				if g.MaxSec > 0 && sec > g.MaxSec {
					sec = g.MaxSec
				}
				if sec >= 1 {
					fallback[tok] = sec
				}
			}
			if len(fallback) > 0 {
				if err := c.backend.RenewLease(ctx, c.state.InstanceID, fallback); err != nil {
					return fail(err)
				}
			}
			appliedSec = fallback
		}
	} else {
		if err := c.backend.RenewLease(ctx, c.state.InstanceID, renewV1); err != nil {
			return fail(err)
		}
		appliedSec = renewV1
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
	afterWall := c.wallNowMs()
	afterMono := c.monoNow()
	next := cloneLocalState(c.state)
	updatedMono := make(map[string]time.Time)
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
		actualSec := appliedSec[st.Token]
		if isV2 && actualSec <= 0 {
			if _, written := appliedSec[st.Token]; written || !afterMono.Before(plannedMono[st.ResourceID]) {
				shortening[st.ResourceID] = true
			}
			st.Reason = "LEASE_BUDGET_EXHAUSTED"
			st.Fenced = snap.FencedTokens[st.Token]
			st.Present = snap.TokensPresent[st.Token]
			continue
		}
		if _, why := snap.verify(c.state.Items[st.ResourceID], true); local != nil && why != "" {
			st.Reason = why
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
		if local != nil {
			owner := ownerKeyOf(OwnerRef{Kind: pi.Item.OwnerKind, ID: pi.Item.OwnerID})
			next.OwnerPolicyEpochs[owner] = max(next.OwnerPolicyEpochs[owner], req.LeaseEpochs[st.ResourceID])
			st.PolicyEpoch = next.OwnerPolicyEpochs[owner]
		}
		if isV2 {
			effUntil := afterWall + int64(actualSec)*1000
			pi.LeaseUntil = effUntil
			if pi.LeaseVersion < req.LeaseVersion {
				pi.LeaseVersion = req.LeaseVersion
			}
			effMono := afterMono.Add(time.Duration(actualSec) * time.Second)
			if pMono := plannedMono[st.ResourceID]; !pMono.IsZero() && pMono.Before(effMono) {
				effMono = pMono
			}
			updatedMono[st.ResourceID] = effMono
			st.LeaseUntil = effUntil
			st.LeaseRemaining = int64(actualSec)
		} else {
			pi.LeaseUntil = until
			pi.LeaseVersion = 0
			updatedMono[st.ResourceID] = time.Time{}
			st.LeaseUntil = until
			st.LeaseRemaining = (until - now) / 1000
		}
		st.Verified = true
		next.Items[st.ResourceID] = pi
	}
	out.ObservedAt = afterWall
	out.NodeMonoMs = c.monoNowMs()
	out.ClockEpoch = c.clockEpoch
	if verified == 0 {
		return fail(errors.New("lease readback mismatch"))
	}
	next.SnapshotGen++
	if (local == nil || req.OperationID != "") && c.journal != nil && c.journal.Path() != "" {
		if err := c.journal.SaveWithBackup(next); err != nil {
			return fail(err)
		}
	}
	c.state = next
	if c.monoDeadlines == nil {
		c.monoDeadlines = make(map[string]time.Time)
	}
	for rid, dl := range updatedMono {
		if dl.IsZero() {
			delete(c.monoDeadlines, rid)
		} else {
			c.monoDeadlines[rid] = dl
		}
		delete(shortening, rid)
	}
	out.Success = true
	return out
}

// EnforceLocalLeases checks for expired leases (or clock anomalies) and fences expired tokens locally.
// Expiry enforcement runs first before releasing c.mu for lock-free conntrack tombstone sweeps.
func (c *Coordinator) EnforceLocalLeases(ctx context.Context) {
	c.mu.Lock()
	if c.journalCorrupt {
		c.mu.Unlock()
		return
	}
	c.checkWallClockLocked()
	monoNow := c.monoNow()
	nowMs := c.wallNowMs()
	nowSec := nowMs / 1000
	clockBackwards := c.rollbackPending || nowSec < c.lastClockSec-5
	c.rollbackPending = false
	c.lastClockSec = max(c.lastClockSec, nowSec)
	c.state.LastClockSec = c.lastClockSec

	var expired []uint16
	var expiredChanged bool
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
		isExpired := c.leaseLeftLocked(pi, nowMs, monoNow) <= 0
		if clockBackwards || isExpired {
			reason := PauseReasonLeaseExpired
			if clockBackwards {
				reason = PauseReasonClockAnomaly
			}
			c.expireItemLocked(rid, pi, reason)
			expired = append(expired, pi.Token)
			expiredChanged = true
			fmt.Printf("⚠️ [nft] 本地租约到期围栏: resource=%s token=%d now=%d leaseUntil=%d pauseReason=%s clockBackwards=%v\n",
				rid, pi.Token, nowMs, pi.LeaseUntil, c.state.Items[rid].PauseReason, clockBackwards)
		}
	}
	if expiredChanged {
		c.state.SnapshotGen++
	}
	_ = c.enforceFencesLocked(ctx, expired)

	// Check conntrack without holding c.mu, then revalidate each tombstone.
	type dueTombstone struct {
		token      uint16
		resourceID string
		reuseAfter int64
	}
	var due []dueTombstone
	if !clockBackwards && c.backend != nil {
		for _, e := range c.state.Tokens {
			if e.Tombstone && e.ReuseAfter > 0 && e.ReuseAfter <= nowMs {
				due = append(due, dueTombstone{token: e.Token, resourceID: e.ResourceID, reuseAfter: e.ReuseAfter})
			}
		}
	}
	backend := c.backend
	c.mu.Unlock()

	if len(due) == 0 || backend == nil {
		return
	}
	flows, err := backend.ListConntrack(ctx)
	if err != nil {
		return
	}
	held := make(map[uint16]bool, len(flows))
	for _, f := range flows {
		held[f.Token] = true
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.journalCorrupt {
		return
	}
	nowMs2 := c.wallNowMs()
	if nowMs2/1000 < c.lastClockSec-5 {
		return
	}
	pendingTokens := make(map[uint16]bool)
	for _, intent := range c.state.PendingIntents {
		for _, tok := range intent.AllocatedTokens {
			pendingTokens[tok] = true
		}
	}
	currentByTok := make(map[uint16]TokenEntry, len(c.state.Tokens))
	for _, e := range c.state.Tokens {
		currentByTok[e.Token] = e
	}
	released := 0
	for _, cand := range due {
		if held[cand.token] || pendingTokens[cand.token] {
			continue
		}
		cur, ok := currentByTok[cand.token]
		if !ok || !cur.Tombstone || cur.ResourceID != cand.resourceID || cur.ReuseAfter <= 0 || cur.ReuseAfter != cand.reuseAfter || cur.ReuseAfter > nowMs2 {
			continue
		}
		c.tokens.ReleaseTombstone(cand.token)
		released++
	}
	if released > 0 {
		c.state.Tokens = c.tokens.Snapshot()
		c.state.SnapshotGen++
		c.checkpointDirty = true
		if c.journal != nil && c.journal.Path() != "" {
			c.checkpointDirty = c.journal.SaveWithBackup(c.state) != nil
		}
	}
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
	if c.unified {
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
				if c.shouldLog("usage:"+b.ResourceID, 30*time.Second) {
					fmt.Printf("⚠️ [nft] 计量上报失败: resource=%s seq=%d pendingAgeMs=%d err=%v\n",
						b.ResourceID, b.Seq, time.Now().UnixMilli()-b.SampledAt, err)
				}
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
	for digest := range sent {
		delete(c.batchMono, digest)
	}
	return true
}

func (pi *PersistedItem) metered() bool {
	return !pi.Archived && !pi.Finalized && pi.State != "prepared" && pi.Item.Billing != "" && pi.Item.Billing != "diagnostic"
}

func (c *Coordinator) sampleCountersLocked(ctx context.Context, now int64) error {
	if c.unified && c.backend != nil && len(c.state.Items) > 0 {
		return c.sampleBookLocked(ctx, now, now, false)
	}
	if c.backend == nil || len(c.state.Items) == 0 {
		return nil
	}
	monoNow := c.monoNow()
	var tokens []uint16
	for _, pi := range c.state.Items {
		if !pi.metered() {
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
	var newBatchDigests []string
	for _, rid := range sortedKeys(next.Items) {
		pi := next.Items[rid]
		if !pi.metered() {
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
		newBatchDigests = append(newBatchDigests, batch.Digest)
		changed = true
	}
	if changed {
		if c.journal != nil && c.journal.Path() != "" {
			if err := c.journal.Save(next); err != nil {
				return err
			}
		}
		c.state = next
		if c.batchMono == nil {
			c.batchMono = make(map[string]time.Time)
		}
		for _, digest := range newBatchDigests {
			c.batchMono[digest] = monoNow
		}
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
		applied = append(applied, AppliedItem{Item: pi.Item, Token: pi.Token, Yielded: pi.Yielded})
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
			if pi.LeaseVersion >= 2 {
				limit = v2QuotaLeaseSec
			} else {
				limit = defaultQuotaLeaseSec
			}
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
