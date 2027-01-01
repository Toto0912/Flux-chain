package httpapi

import (
	"context"
	"encoding/json"
	"github.com/Toto0912/Flux-chain/panel/internal/cutover"
	"slices"
	"strconv"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/session"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

type capability struct {
	nft.CapabilityReport
	received time.Time
	verified time.Time
}

const capabilityTTL = 90 * time.Second

func (a *App) online(id int64) bool { i, ok := a.info(id); return ok && i.Active }
func (a *App) current(id int64, sid string) bool {
	i, ok := a.info(id)
	return ok && i.Active && i.ID == sid
}
func (a *App) live(id int64) (capability, bool) {
	v, found := a.capabilities.Load(id)
	if !found {
		return capability{}, false
	}
	c := v.(capability)
	if !a.current(id, c.SessionID) || time.Since(c.received) > capabilityTTL {
		return capability{}, false
	}
	if time.Since(c.verified) > capabilityTTL {
		c.ActiveVerified = false
	}
	return c, true
}
func (a *App) recordCapability(i session.Info, r nft.CapabilityReport) bool {
	if i.Hello.Startup.State == "present" && i.Hello.Startup.InstanceID != r.InstanceID {
		return false
	}
	if r.NodeID != i.NodeID || r.SessionID != i.ID || i.ID == "" || !a.current(i.NodeID, i.ID) {
		return false
	}
	if !a.pinTransfer(i.NodeID, r.InstanceID) {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.current(i.NodeID, i.ID) {
		return false
	}
	now := time.Now()
	c := capability{CapabilityReport: r, received: now}
	if r.ActiveVerified {
		c.verified = now
	}
	if v, found := a.capabilities.Load(i.NodeID); found {
		old := v.(capability)
		if old.SessionID == i.ID {
			if old.CapabilityRevision > 0 && old.CapabilityRevision >= r.CapabilityRevision {
				return old.CapabilityRevision == r.CapabilityRevision
			}
			if old.ProtocolState.Revision > r.ProtocolState.Revision {
				c.ProtocolState = old.ProtocolState
			}
			if old.ActiveVerified && !r.ActiveVerified && old.BootID == r.BootID && old.NetNS == r.NetNS && old.InstanceID == r.InstanceID && now.Sub(old.verified) < capabilityTTL && !r.Features.FlowtableRisk && !r.Features.MarkConflict && (r.State == "READY" || r.State == "LIMITED") {
				c.verified = old.verified
				c.ActiveVerified = true
				c.VerifiedAt = old.VerifiedAt
			}
		}
	}
	a.capabilities.Store(i.NodeID, c)
	return true
}
func (c capability) supports(family int64, strategy string) bool {
	f := c.Features
	if !c.ActiveVerified || c.State != "READY" && c.State != "LIMITED" || !f.NAT || !f.NamedCounter || !f.TimedSet || !f.CtMark || !f.DirectionMatch || !f.FibLocal || !f.ConcatMap || !f.ObjRefMap || !f.VMap || f.FlowtableRisk || f.MarkConflict {
		return false
	}
	if strategy == "round" && !f.NumgenInc || strategy == "rand" && !f.NumgenRandom {
		return false
	}
	return family == 4 && f.IPv4 && f.IPv4Forwarding || family == 6 && f.IPv6 && f.IPv6Forwarding
}
func (c capability) view() Row {
	out := Row{}
	_ = wire.Convert(c.Features, &out)
	out["ipv4Ready"] = c.supports(4, "fifo")
	out["ipv6Ready"] = c.supports(6, "fifo")
	out["localAddresses"] = c.LocalAddresses
	out["state"] = c.State
	out["reasons"] = c.Reasons
	out["activeVerified"] = c.ActiveVerified
	out["fresh"] = true
	out["conntrackUsed"] = c.ConntrackUsed
	out["conntrackMax"] = c.ConntrackMax
	out["protocolReason"] = c.ProtocolReason
	out["protocolState"] = c.ProtocolState
	out["protocolBlockIPv4"] = c.Features.ProtocolReady(4)
	out["protocolBlockIPv6"] = c.Features.ProtocolReady(6)
	return out
}
func (a *App) nodeEligible(node int64, families []int64) bool {
	c, ok := a.live(node)
	if !ok {
		return false
	}
	for _, family := range families {
		if c.supports(family, "fifo") {
			return true
		}
	}
	return false
}
func (a *App) verify(ctx context.Context, node int64) (capability, error) {
	i, ok := a.info(node)
	if !ok || !i.Active {
		return capability{}, reject("节点当前离线，无法执行受控环境检测")
	}
	var r nft.CapabilityReport
	if e := a.rpc(ctx, node, i.ID, "NftVerifyCapability", struct{}{}, &r); e != nil {
		return capability{}, reject("受控环境检测失败，请检查节点连接并重试")
	}
	if !a.recordCapability(i, r) {
		if latest, valid := a.live(node); valid && latest.SessionID == i.ID && latest.ActiveVerified {
			return latest, nil
		}
		return capability{}, store.ErrConflict
	}
	c, ok := a.live(node)
	if !ok || c.SessionID != i.ID {
		return capability{}, store.ErrConflict
	}
	// Persist diagnostic data only. Startup and reconnect never trust this copy.
	data, _ := json.Marshal(c.view())
	_, err := a.DB.ExecContext(ctx, "UPDATE node SET nft_capability_json=?,nft_admin_state=IF(nft_enabled=1 AND nft_admin_state<>'DRAINING',?,nft_admin_state) WHERE id=?", data, c.adminState(), node)
	return c, err
}
func (c capability) adminState() string {
	if c.State == "READY" || c.State == "LIMITED" {
		return c.State
	}
	if c.State == "" {
		return "CHECKING"
	}
	return "BLOCKED"
}
func verifyNode(c *Call) Result {
	r, e := c.verify(c.Ctx, c.Body.I("id"))
	if e != nil {
		return Failure(e)
	}
	return OK(r.view())
}
func mask(n Row) int { return int(n.I("http") | n.I("tls")<<1 | n.I("socks")<<2) }
func confirmed(s nft.ProtocolState, bits int, families []int64) bool {
	if s.Status != "applied" || s.Mask != bits {
		return false
	}
	for _, f := range families {
		if !slices.Contains(s.VerifiedFamilies, int(f)) {
			return false
		}
	}
	return true
}
func (a *App) protocol(ctx context.Context, id int64, sid string, bits int, families []int64) error {
	var ack wire.ProtocolAck
	h, t, s := bits&1, bits>>1&1, bits>>2&1
	req := wire.ProtocolPatch{HTTP: &h, TLS: &t, SOCKS: &s}
	if err := a.rpc(ctx, id, sid, "SetProtocol", req, &ack); err != nil || !confirmed(ack.State, bits, families) || !a.current(id, sid) {
		return reject("协议屏蔽设置未确认，请检查节点后重试")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if v, ok := a.capabilities.Load(id); ok {
		cap := v.(capability)
		if cap.SessionID == sid && ack.State.Revision >= cap.ProtocolState.Revision {
			cap.ProtocolState = ack.State
			a.capabilities.Store(id, cap)
		}
	}
	return nil
}
func (a *App) admit(ctx context.Context, id session.Identity, h wire.Hello) (wire.Admission, error) {
	if h.Agent != store.BuildID || !wire.Has(h.Features, wire.SettlementFeature, wire.ReconcileFeature, wire.HistoryCapability) || !a.ready.Load() || a.Config.Maintenance {
		return wire.Admission{Active: false}, nil
	}
	if a.Control.Phase() != cutover.Active {
		if err := a.admitCutover(ctx, id.ID, h); err != nil {
			return wire.Admission{Active: false}, nil
		}
	} else if err := a.authorizeStartup(ctx, id.ID, h.Startup); err != nil {
		return wire.Admission{}, err
	}
	// Deliver previously queued prohibitions at the handshake, before
	// replaying usage. The outbox still owns confirmation and retries.
	var revoked map[string]int64
	var policy *wire.ProtectionPolicy
	if a.managed {
		p, e := permission.Protection(ctx, a.DB)
		if e != nil {
			return wire.Admission{}, e
		}
		policy = &p
		// A newly paired machine starts with an empty local journal. Import
		// the original deny floors even when the old instance already ACKed
		// them. These do not authorize a start or replace a stop receipt.
		rows, e := store.Rows(ctx, a.DB, `SELECT s.scope_kind,s.scope_id,s.deny_rev FROM node_authority_sync s
 WHERE s.node_id=? AND s.scope_kind IN ('forward','chain') AND s.deny_rev>0 AND (
   (s.deny_rev>s.applied_rev AND EXISTS (SELECT 1 FROM resource_authority r WHERE r.node_id=s.node_id AND r.owner_kind=s.scope_kind
     AND r.owner_id=s.scope_id AND r.instance_id=? AND r.purpose<>'retired'))
   OR (EXISTS (SELECT 1 FROM operation_request WHERE kind='mode' AND result_id=? AND stage='pairing')
     AND EXISTS (SELECT 1 FROM rule_intent i WHERE i.owner_kind=s.scope_kind AND i.owner_id=s.scope_id AND i.intent<>'deleted'))
 )`, id.ID, h.Startup.InstanceID, id.ID)
		if e != nil {
			return wire.Admission{}, e
		}
		revoked = map[string]int64{}
		for _, v := range rows {
			owner := wire.Owner{OwnerKind: v.S("scope_kind"), OwnerID: v.I("scope_id")}
			revoked[owner.Key()] = v.I("deny_rev")
		}
	}

	return wire.Admission{Active: true, History: true, Policy: policy, DeniedThrough: revoked, InstallationID: a.Control.Snapshot().Installation,
		Scope: &wire.AdmissionScope{State: "RECONCILING", Revision: 1, ModeEpoch: 1}, Services: []string{}}, nil
}
func (a *App) nodeChanged(i session.Info, connected bool) {
	if !i.Active || a.ctx.Err() != nil {
		return
	}
	// Recheck the current session under the same lock as the DB update.
	gate := &a.presence[uint64(i.NodeID)%uint64(len(a.presence))]
	gate.Lock()
	defer gate.Unlock()
	if !connected && a.routes != nil {
		a.routes.disconnected(i)
	}
	if connected {
		if !a.current(i.NodeID, i.ID) {
			return
		}
		a.startupIssues.Delete(i.NodeID)
		_, _ = a.DB.ExecContext(a.ctx, "UPDATE node SET status=1,version=?,last_online_time=? WHERE id=?", i.Hello.Agent, millis(), i.NodeID)
		a.dirty.Store(i.NodeID, wire.ID())
		if a.permissions != nil {
			if a.managed {
				_ = a.ensureProtection(a.ctx, i.NodeID)
			}
			_ = a.permissions.ConnectedAgain(a.ctx, i.NodeID)
		}
		if !a.maintenance() {
			_, _ = a.DB.ExecContext(a.ctx, "UPDATE limiter_sync SET next_retry_at=? WHERE node_id=? AND applied_rev<definition_rev", millis(), i.NodeID)
		}
	} else {
		if a.online(i.NodeID) {
			return
		}
		_, _ = a.DB.ExecContext(a.ctx, "UPDATE node SET status=0,last_offline_time=? WHERE id=?", millis(), i.NodeID)
	}
}
func (a *App) observe(i session.Info, ev wire.Report) {
	if !i.Active || !a.current(i.NodeID, i.ID) {
		return
	}
	obj, err := wire.ParseEvent(ev.Data)
	if err != nil {
		return
	}
	switch {
	case obj.Usage != nil:
		a.observeUsage(i, *obj.Usage)
	case obj.Info != nil:
		a.Monitor.Observe(i, ev.Data)
	case obj.Capability != nil:
		a.recordCapability(i, *obj.Capability)
	default:
		if a.routes != nil {
			a.routes.receive(i, obj)
		}
	}
}

// Reconnect loses the active capability check at the node. Verify only
// enabled nodes whose current session lacks evidence, never a GOST-only
// host on account of merely connecting to the panel.
func (a *App) refreshCapabilities(ctx context.Context) error {
	rows, e := store.Rows(ctx, a.DB, "SELECT id FROM node WHERE nft_enabled=1 OR nft_admin_state='DRAINING'")
	if e != nil {
		return e
	}
	dispatch(ctx, rows, 6, func(ctx context.Context, node Row) {
		id := node.I("id")
		info, ok := a.info(id)
		if !ok || !info.Active || !wire.Has(info.Hello.Features, "nftCapV1") {
			return
		}
		c, fresh := a.live(id)
		if fresh && c.ActiveVerified {
			return
		}
		if last, ok := a.verifiedSessions.Load(id); ok {
			sample := last.(verificationCheck)
			if sample.sid == info.ID && time.Since(sample.at) < 30*time.Second {
				return
			}
		}
		if a.operations.busy("node/" + strconv.FormatInt(id, 10)) {
			return
		}
		a.verifiedSessions.Store(id, verificationCheck{info.ID, time.Now()})
		call, stop := context.WithTimeout(ctx, 9*time.Second)
		defer stop()
		_, _ = a.verify(call, id)
	})
	return nil
}

type verificationCheck struct {
	sid string
	at  time.Time
}
