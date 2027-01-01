package httpapi

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// A read-only projection. Business intent, evidence of delivery and the
// last observed physical state have independent meanings.
type ruleView struct {
	DesiredState   string       `json:"desiredState"`
	ObservedState  string       `json:"observedState"`
	ObservedAt     int64        `json:"observedAt"`
	AuthorityUntil int64        `json:"authorityUntil"`
	SyncState      string       `json:"syncState"`
	ReasonCode     string       `json:"reasonCode"`
	Message        string       `json:"message"`
	Scope          string       `json:"scope"`
	Mode           string       `json:"mode,omitempty"`
	Draining       int          `json:"draining,omitempty"`
	Steps          []memberView `json:"steps,omitempty"`
	Phase          string       `json:"phase,omitempty"`
	group          string
	self           string
	missing        bool
	gap, permanent bool
}
type memberView struct {
	NodeID      int64  `json:"nodeId"`
	Name        string `json:"name"`
	Role        string `json:"role"`
	Purpose     string `json:"purpose"`
	Engine      string `json:"engine"`
	Generation  int64  `json:"generation"`
	Standby     bool   `json:"standby"`
	Online      bool   `json:"online"`
	State       string `json:"state"`
	Reason      string `json:"reason"`
	Until       int64  `json:"until"`
	ObservedAt  int64  `json:"observedAt"`
	LeaseAt     int64  `json:"leaseAt,omitempty"`
	InventoryAt int64  `json:"inventoryAt,omitempty"`
	RetryAt     int64  `json:"retryAt,omitempty"`
	Revision    int64  `json:"revision"`
	Applied     int64  `json:"applied"`
	SyncReason  string `json:"syncReason,omitempty"`
	item        permission.Target
	sample      reading
}

func entryRole(role string) bool { return role == "entry" || role == "forward" }
func (a *App) memberView(v Row, now int64) memberView {
	n := v.I("node_id")
	m := memberView{NodeID: n, Name: v.S("node_name"), Purpose: v.S("purpose"), Generation: v.I("generation"),
		State: "unknown", Reason: "reconciling", ObservedAt: max(v.I("verified_at"), v.I("blocked_at")), Until: v.I("applied_until"),
		Revision: v.I("sync_rev"), Applied: v.I("applied_rev"), RetryAt: v.I("due_at"), SyncReason: v.S("sync_reason")}
	if m.Name == "" {
		m.Name = "原节点"
	}
	i, connected := a.info(n)
	m.Online = connected && i.Active
	t, e := permission.Decode(v)
	if e != nil {
		m.Reason = "identity"
		return m
	}
	obj := t.Scope.Object
	m.item = t
	m.Role = obj.Role
	m.Standby = t.Standby
	m.Engine = obj.Engine
	m.sample = a.reading(n, t.UserID, t.GrantID)
	var inventory *inventoryCheck
	if x, ok := a.lastInventory.Load(n); ok {
		inventory = x.(*inventoryCheck)
		m.InventoryAt = inventory.At
	}
	if v.I("blocked_at") > 0 {
		m.State, m.Reason = "stopped", "blocked"
		return m
	}
	if !m.Online {
		m.Reason = "offline"
		if _, exists := a.startupIssues.Load(n); exists {
			m.Reason = "identity"
		}
		return m
	}
	if i.Instance == "" || i.Instance != obj.Site.InstanceID {
		m.Reason = "identity"
		return m
	}
	var rec wire.Applied
	verified := json.Unmarshal([]byte(v.S("receipt")), &rec) == nil && rec.Result == "APPLIED" &&
		rec.Scope == t.Scope && rec.AppliedRev == m.Applied && rec.AppliedUntil >= m.Until && rec.Step.Action == t.Mode
	current := verified && m.ObservedAt >= i.Connected.UnixMilli() && m.ObservedAt >= now-660000
	protected := false
	if inventory != nil && inventory.SID == i.ID && inventory.At >= now-660000 {
		p, ok := inventory.Proof[v.S("scope_key")]
		if ok && p.Step != nil && verified && rec.Step == *p.Step && p.Scope == t.Scope && p.AppliedRev == m.Applied &&
			p.AppliedUntil <= rec.AppliedUntil && p.ModeEpoch == t.ModeEpoch && p.Mode == t.Mode && inventory.At >= m.ObservedAt {
			m.ObservedAt = inventory.At
			m.Until = min(m.Until, p.AppliedUntil)
			if !p.Available || p.ActualDigest != t.Scope.ConfigDigest {
				switch p.Reason {
				case "balance_protection", "reconcile":
					m.State, m.Reason = "stopped", "settlement"
				case "sampling", "meter_unverified", "checkpoint", "unverified", "persistence":
					m.State, m.Reason = "stopped", "meter"
				case "expired", "policy_deadline":
					m.State, m.Reason = "stopped", "expired"
				case "missing", "stopped", "recovered", "reconnect_restricted":
					m.State, m.Reason = "stopped", "missing"
				}
				return m
			}
			current = true
			protected = p.Reason == "reconcile"
		}
	}
	if m.Until > 0 && m.Until <= now {
		m.Reason = "expired"
		return m
	}
	if m.Until <= 0 || !verified {
		return m
	}
	if obj.Engine == "nftables" {
		note := a.leases.load(engine.Resource{Node: n, ID: obj.ResourceID, Generation: obj.Generation})
		m.LeaseAt = note.LastOK
		if !note.Confirmed || note.Session != i.ID || note.Instance != i.Instance || note.Epoch != t.Scope.PolicyEpoch ||
			note.Applied != m.Applied || note.Until <= now {
			return m
		}
		current = true
		m.ObservedAt = max(m.ObservedAt, note.LastOK)
	}
	if !current {
		return m
	}
	m.State, m.Reason = "running", "ok"
	if r := m.sample; len(t.Meters) > 0 && r.SID == i.ID && now-r.At <= usageFreshMS {
		if !r.Known {
			m.State, m.Reason = "unknown", "meter"
			return m
		}
		protected = r.Protected != ""
	}
	if protected {
		m.Reason = "protected"
	}
	if t.Purpose == "candidate" {
		m.Reason = "candidate"
	}
	return m
}

func (v *ruleView) set(state, sync, reason, message string) {
	v.ObservedState = state
	v.SyncState = sync
	v.ReasonCode = reason
	v.Message = message
}

// Reachability of the published business path follows the actual
// dependencies. First publication may prepare all alternatives together.
func (v *ruleView) paths() {
	members := map[wire.Scope]bool{}
	var queue []wire.Scope
	for _, m := range v.Steps {
		if m.Purpose != "current" {
			continue
		}
		s := m.item.Scope
		members[s] = false
		if entryRole(m.Role) {
			queue = append(queue, s)
		}
	}
	if len(queue) == 0 {
		if len(members) > 0 && v.DesiredState == permission.Enabled {
			v.missing = true
		}
		return
	}
	required := map[wire.Scope][]wire.Scope{}
	for _, m := range v.Steps {
		required[m.item.Scope] = m.item.Required
	}
	for len(queue) > 0 {
		k := queue[0]
		queue = queue[1:]
		active, known := members[k]
		if !known {
			v.missing = true
			continue
		}
		if active {
			continue
		}
		members[k] = true
		queue = append(queue, required[k]...)
	}
	for i, m := range v.Steps {
		if m.Purpose == "current" {
			v.Steps[i].Standby = !members[m.item.Scope]
		}
	}
}

func (v *ruleView) summarize(r Row, admin bool) {
	v.paths()
	v.Scope = r.S("name")
	// A backup or retiring listener does not determine the health of
	// today's selected path. A stop, on the other hand, covers them all.
	stopping := v.DesiredState != permission.Enabled
	pending := v.missing
	active, stopped, backup, trial, waiting := 0, 0, false, false, false
	issue := "ok"
	for _, m := range v.Steps {
		if m.Purpose == "drain" || m.Purpose == "held" {
			v.Draining++
			if !stopping {
				continue
			}
		}
		if m.Standby && !stopping {
			backup = backup || m.State != "running"
			continue
		}
		if m.Purpose == "candidate" && !stopping {
			trial = true
		}
		active++
		if m.State == "stopped" {
			stopped++
		}
		if m.State != "running" {
			pending = true
		}
		if m.Revision > m.Applied && m.RetryAt > 0 {
			waiting = true
		}
		if issuePriority(m.Reason) > issuePriority(issue) {
			issue = m.Reason
		}
		v.AuthorityUntil = wire.Earliest(v.AuthorityUntil, m.Until)
		v.ObservedAt = wire.Earliest(v.ObservedAt, m.ObservedAt)
		if m.Purpose == "current" && entryRole(m.Role) {
			v.Mode = m.item.Mode
		}
	}
	if !admin {
		v.Steps = nil
	}
	if v.Mode == "default" {
		v.Mode = ""
	}
	stoppedProof := active == stopped && !v.missing && (active != 0 || r.I("status") == 0)
	if v.gap {
		msg := "计量缺口待核实，等待原始记录"
		if v.permanent {
			msg = billing.PermanentGap
		}
		v.set("unknown", "blocked", "gap", msg)
		if stoppedProof {
			v.ObservedState = "stopped"
		}
		return
	}
	if stopping {
		text := map[string]string{"quota": "额度已用尽，补足后请重新启用", "expired": "授权或账号已到期，续期后请重新启用", "revoked": "权限已撤销，恢复权限后请重新启用", "gap": "计量待核实"}[v.self]
		if text == "" {
			text = "已停用，需手动重新启用"
		}
		if v.DesiredState == permission.Paused {
			text = "已手动暂停，需手动恢复"
		}
		if v.DesiredState == permission.Deleted {
			text = "正在清理原监听"
		}
		v.set("unknown", "pending", "stopping", text+" · 待节点确认停用")
		if stoppedProof {
			v.set("stopped", "confirmed", v.self, text+" · 已确认停流")
			if r.I("status") == -3 && r.S("operation_type") == "deploy" && r.S("effective_engine") == "gost" {
				v.set("stopped", "pending", v.self, "已确认停流 · 正在核实配置变更")
			}
		}
		return
	}
	if v.group != "" {
		msg := modeText(v.Phase)
		v.set("unknown", "pending", "maintenance", msg)
		if stoppedProof || v.Phase == permission.Frozen {
			v.ObservedState = "stopped"
		}
		return
	}
	if trial {
		if pending {
			v.set("unknown", "pending", "candidate", "短时发布中 · 等待节点确认")
		} else {
			v.set("temporary", "pending", "candidate", "已临时激活 · 正在核实最终版本")
		}
		return
	}
	if active == 0 || pending {
		msg := map[string]string{"offline": "节点离线", "identity": "节点身份待核实", "settlement": "等待计费确认 · 当前节点已暂停", "meter": "计量待核实", "expired": "原许可已到期 · 等待重新核实", "missing": "节点已停流 · 等待恢复核实"}[issue]
		if msg == "" {
			issue = "reconciling"
			msg = "正在核对计量和限制"
		}
		v.set("unknown", "pending", issue, msg)
		if stopped > 0 && issue != "offline" && issue != "identity" {
			v.ObservedState = "stopped"
		}
		return
	}
	switch {
	case issue == "protected":
		v.set("running", "pending", issue, "离线保护中 · 等待计费确认")
	case backup:
		v.set("running", "pending", "standby", "当前路径可用 · 备用节点待恢复")
	case waiting || r.I("status") != 1:
		v.set("running", "pending", "updating", "原服务运行中 · 变更待确认")
	default:
		v.set("running", "confirmed", "ok", "运行中 · 已同步")
	}
}
func issuePriority(s string) int {
	switch s {
	case "identity":
		return 8
	case "offline":
		return 7
	case "meter":
		return 6
	case "settlement":
		return 5
	case "missing", "expired":
		return 4
	case "reconciling":
		return 3
	case "protected":
		return 2
	}
	return 0
}

// Build only the rules already selected by the caller's role filter.
// Keep the number of queries independent of listener count.
func (a *App) projectRules(ctx context.Context, kind string, rows []Row, admin bool) error {
	if !a.managed || len(rows) == 0 {
		return nil
	}
	args := []any{kind}
	for _, r := range rows {
		args = append(args, r.I("id"))
	}
	in := " IN (" + strings.Repeat("?,", len(rows)-1) + "?)"
	facts, e := store.Rows(ctx, a.DB, `SELECT i.*,o.stage FROM rule_intent i LEFT JOIN operation_request o
    ON i.scope_ref IS NOT NULL AND o.request_id=i.scope_ref AND o.kind='mode'
    WHERE i.owner_kind=? AND i.owner_id`+in, args...)
	if e != nil {
		return e
	}
	byID := map[int64]*ruleView{}
	for _, r := range facts {
		byID[r.I("owner_id")] = &ruleView{DesiredState: r.S("intent"), group: r.S("scope_ref"), Phase: r.S("stage"), self: r.S("reason"), Mode: r.S("run_mode")}
	}
	gaps, e := store.Rows(ctx, a.DB, "SELECT owner_id,gap FROM meter_stream WHERE state='gap' AND owner_kind=? AND owner_id"+in, args...)
	if e != nil {
		return e
	}
	for _, gap := range gaps {
		if r := byID[gap.I("owner_id")]; r != nil {
			r.gap = true
			var g billing.GapRecord
			if json.Unmarshal([]byte(gap.S("gap")), &g) == nil && g.Detail.Permanent {
				r.permanent = true
			}
		}
	}
	resources, e := store.Rows(ctx, a.DB, `SELECT a.*,s.sync_rev,s.reason AS sync_reason,s.due_at,n.name AS node_name
    FROM resource_authority a LEFT JOIN node_authority_sync s ON s.node_id=a.node_id AND s.scope_kind=a.owner_kind AND s.scope_id=a.owner_id
    LEFT JOIN node n ON n.id=a.node_id WHERE a.purpose<>'retired' AND a.owner_kind=? AND a.owner_id`+in+" ORDER BY a.node_id,a.scope_key", args...)
	if e != nil {
		return e
	}
	now := millis()
	for _, res := range resources {
		if r := byID[res.I("owner_id")]; r != nil {
			m := a.memberView(res, now)
			r.Steps = append(r.Steps, m)
			if m.item.Scope.Object.Site.NodeID == 0 {
				r.missing = true
			}
		}
	}
	for _, r := range rows {
		if v := byID[r.I("id")]; v != nil {
			v.summarize(r, admin)
			r["runtime"] = v
		}
	}
	return nil
}

func (a *App) menuStates(ctx context.Context, kind string, rows []Row) (map[int64]string, error) {
	if err := a.projectRules(ctx, kind, rows, false); err != nil {
		return nil, err
	}
	states := make(map[int64]string, len(rows))
	for _, r := range rows {
		state := menuState(r)
		states[r.I("id")] = state
		delete(r, "runtime")
	}
	return states, nil
}

func menuState(r Row) string {
	state := "待核实"
	if v, _ := r["runtime"].(*ruleView); v != nil {
		switch {
		case v.ObservedState == "running" && r.I("status") == 1:
			state = "运行中"
		case v.DesiredState == permission.Paused && v.ObservedState == "stopped":
			state = "暂停"
		case v.ReasonCode == "offline":
			state = "节点离线"
		case v.ReasonCode == "settlement":
			state = "等待计费确认"
		case v.ObservedState == "stopped":
			state = "已停用"
		}
	}
	return state
}
