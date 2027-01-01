package httpapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"

	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func modeText(stage string) string {
	switch stage {
	case permission.Retiring:
		return "换机冻结中 · 等待停流、退役和计量终点确认"
	case permission.Retired:
		return "旧资源与计量终点已确认 · 等待原机停机和退役确认"
	case permission.Pairing:
		return "等待新机接入与实例核实"
	case permission.Restoring:
		return "正在按原配置逐条恢复"
	case permission.Freezing:
		return "冻结中 · 等待各节点确认停流"
	case permission.Preparing:
		return "正在核对原有计量与授权"
	case permission.Committing:
		return "模式已提交 · 等待节点确认"
	case permission.Frozen:
		return "已冻结 · 等待管理员解冻"
	case permission.Releasing:
		return "正在解冻 · 等待权限复核"
	case permission.Checking:
		return "正在逐段核实放流或停用结果"
	case permission.Completed:
		return "已核实各规则的执行结果"
	}
	return "等待模式确认"
}

func (c *Call) maintenanceNames() (map[int64]string, error) {
	names := map[int64]string{}
	rows, e := c.Rows("SELECT id,name FROM node")
	for _, n := range rows {
		names[n.I("id")] = n.S("name")
	}
	return names, e
}
func (c *Call) modeView(m permission.Maintenance, names map[int64]string) Row {
	rules := []Row{}
	for _, r := range m.Plan.Rules {
		engines := []string{}
		hosts := []string{}
		unavailable := []string{}
		entries := []string{}
		for _, n := range r.Nodes {
			name := names[n.Site.NodeID]
			if name == "" {
				name = "原节点待核实"
			}
			hosts = append(hosts, name)
			if !c.online(n.Site.NodeID) {
				unavailable = append(unavailable, name)
			}
			for _, scope := range n.Scopes {
				if !slices.Contains(engines, scope.Object.Engine) {
					engines = append(engines, scope.Object.Engine)
				}
				if entryRole(scope.Object.Role) && !slices.Contains(entries, name) {
					entries = append(entries, name)
				}
			}
		}
		rules = append(rules, Row{"kind": r.Owner.OwnerKind, "name": r.Name, "userName": r.UserName, "intent": r.Intent, "running": r.Running, "from": r.From, "engines": engines, "hosts": hosts, "offline": unavailable, "entries": entries, "draining": r.Draining, "pending": r.Pending})
	}
	note := modeText(m.Phase)
	if m.Plan.To == wire.Online && (m.Phase == permission.Preparing || m.Phase == permission.Committing) {
		note = "已冻结 · " + note
	}
	view := Row{"requestId": m.ID, "stamp": m.Plan.Stamp, "phase": m.Phase, "status": note, "updatedAt": m.At, "to": m.Plan.To, "rules": rules}
	if host := m.Plan.Replacement; host != nil {
		view["nodeId"], view["nodeName"], view["previous"] = host.NodeID, names[host.NodeID], host.Previous
		view["addresses"], view["direct"] = host.Addresses, host.Direct
		view["instance"] = host.Next
		if info, ok := c.info(host.NodeID); ok && info.Active {
			view["online"] = true
			if m.Phase == permission.Pairing && info.Instance != host.Previous {
				view["instance"] = info.Instance
			}
		}
	}
	return view
}

// Resolve from real entry resources, never from arbitrary owner IDs sent
// by a client. An old draining entry makes the cross-entry impact visible.
func selectMaintenance(ctx context.Context, q store.Queryer, user, entry int64) ([]wire.Owner, error) {
	if user <= 0 || entry <= 0 {
		return nil, reject("请选择用户和入口节点")
	}
	rows, e := store.Rows(ctx, q, `SELECT goal,scope_key,instance_id FROM resource_authority
    WHERE user_id=? AND node_id=? AND purpose<>'retired' ORDER BY owner_kind,owner_id`, user, entry)
	if e != nil {
		return nil, e
	}
	var owners []wire.Owner
	for _, v := range rows {
		t, e := permission.Decode(v)
		if e != nil {
			return nil, e
		}
		if t.UserID != user || t.Scope.Object.Site.NodeID != entry {
			return nil, store.ErrConflict
		}
		if entryRole(t.Scope.Object.Role) && !slices.Contains(owners, t.Scope.Owner) {
			owners = append(owners, t.Scope.Owner)
		}
	}
	if len(owners) == 0 {
		return nil, reject("该入口已无可核实的规则，请刷新")
	}
	return owners, nil
}

func reviewMaintenance(c *Call) Result {
	id, node := c.Body.I("userId"), c.Body.I("nodeId")
	owners, e := selectMaintenance(c.Ctx, c.DB, id, node)
	if e != nil {
		return Failure(e)
	}
	plan, e := permission.ReviewMode(c.Ctx, c.DB, owners, c.Body.S("to"))
	if errors.Is(e, wire.ErrInvalid) {
		return Fail("该组已处于目标模式")
	}
	if e != nil {
		return Fail("仍有发布、清理或维护任务，影响范围待核实。请先查看引擎进度")
	}
	names, e := c.maintenanceNames()
	if e != nil {
		return Failure(e)
	}
	return OK(c.modeView(permission.Maintenance{Plan: plan}, names))
}
func beginMaintenance(c *Call) Result {
	if !c.Body.Bool("confirmed") || c.Body.S("stamp") == "" {
		return Fail("请先确认影响范围和恢复条件")
	}
	var m permission.Maintenance
	res := c.local(func(tx *sql.Tx) error {
		uid, entry := c.Body.I("userId"), c.Body.I("nodeId")
		owners, e := selectMaintenance(c.Ctx, tx, uid, entry)
		if e != nil {
			return e
		}
		m, e = permission.BeginMode(c.Ctx, tx, c.Actor.ID, owners, c.Body.S("to"), c.Body.S("stamp"), millis())
		if e != nil {
			return reject("分组或限制已变更，请重新预览后确认")
		}
		if m.Plan.To != c.Body.S("to") || !includesSelection(m.Plan, uid, entry) {
			return store.ErrConflict
		}
		// Do not silently omit a rule that joined during confirmation.
		again, e := selectMaintenance(c.Ctx, tx, uid, entry)
		if e != nil || !slices.Equal(owners, again) {
			return store.ErrConflict
		}
		return nil
	})
	if res.Code == 0 {
		return OK(Row{"requestId": m.ID, "phase": m.Phase})
	}
	return res
}
func releaseMaintenance(c *Call) Result {
	if !c.Body.Bool("confirmed") || c.Body.S("stamp") == "" {
		return Fail("请核实维护范围和解冻条件")
	}
	return c.local(func(tx *sql.Tx) error {
		err := permission.ReleaseMode(c.Ctx, tx, c.Body.S("requestId"), c.Body.S("stamp"), millis())
		if errors.Is(err, wire.ErrRestricted) {
			return reject("仍在等待节点确认停流和模式变更，全部确认后才能解冻")
		}
		if errors.Is(err, wire.ErrConflict) {
			return reject("维护范围或模式不匹配，请刷新后核实本次维护记录")
		}
		return err
	})
}
func maintenanceStatus(c *Call) Result {
	names, e := c.maintenanceNames()
	if e != nil {
		return Failure(e)
	}
	rows, e := c.Rows(`SELECT request_id,stage,detail,updated_at FROM operation_request
    WHERE kind='mode' AND (stage<>'completed' OR updated_at>?) ORDER BY updated_at DESC`, millis()-86400000)
	if e != nil {
		return Failure(e)
	}
	out := []Row{}
	for _, v := range rows {
		m := permission.Maintenance{ID: v.S("request_id"), Phase: v.S("stage"), At: v.I("updated_at")}
		if json.Unmarshal([]byte(v.S("detail")), &m.Plan) != nil {
			return Failure(wire.ErrInvalid)
		}
		out = append(out, c.modeView(m, names))
	}
	return OK(out)
}

// A saved request is idempotent for its original scope. A stale dialog
// must not present an unrelated group's receipt as its own.
func includesSelection(plan permission.ModePlan, user, entry int64) bool {
	for _, r := range plan.Rules {
		if r.UserID != user {
			return false
		}
		found := false
		for _, node := range r.Nodes {
			if node.Site.NodeID != entry {
				continue
			}
			for _, s := range node.Scopes {
				if entryRole(s.Object.Role) {
					found = true
					break
				}
			}
		}
		if !found {
			return false
		}
	}
	return len(plan.Rules) > 0
}
