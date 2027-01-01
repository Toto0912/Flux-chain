package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"slices"

	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// A planned replacement is a normal v2 maintenance operation. Its node ID
// remains stable. Never rewrite the original cross-generation receipts.
func replacementGuard(ctx context.Context, q store.Queryer, node int64) error {
	return forbid(ctx, q, "节点正在换机，请先完成节点运维中的换机核实", `SELECT 1 FROM operation_request WHERE kind='mode' AND result_id=? AND stage IN ('retiring','retired','pairing')`, node)
}

func replacementOwners(ctx context.Context, q store.Queryer, node int64) ([]wire.Owner, string, error) {
	rows, err := store.Rows(ctx, q, `SELECT DISTINCT owner_kind,owner_id,instance_id FROM resource_authority WHERE node_id=? AND purpose<>'retired' ORDER BY owner_kind,owner_id`, node)
	if err != nil {
		return nil, "", err
	}
	if len(rows) == 0 {
		return nil, "", reject("节点没有需要交接的运行资源")
	}
	var owners []wire.Owner
	var instance string
	for _, r := range rows {
		o := wire.Owner{OwnerKind: r.S("owner_kind"), OwnerID: r.I("owner_id")}
		if !o.Valid() || r.S("instance_id") == "" || instance != "" && instance != r.S("instance_id") {
			return nil, "", reject("节点实例记录不一致，请先核实原机")
		}
		instance = r.S("instance_id")
		owners = append(owners, o)
	}
	return owners, instance, nil
}

func (c *Call) replacementPlan(q store.Queryer, node int64) (permission.ModePlan, error) {
	ctx := c.Ctx
	var p permission.ModePlan
	if err := replacementGuard(ctx, q, node); err != nil {
		return p, err
	}
	if err := pendingNode(ctx, q, node); err != nil {
		return p, err
	}
	if err := forbid(ctx, q, "该节点仍有未确认的操作，请先完成同步", `SELECT 1 FROM operation_request WHERE kind='mode' AND result_id=? AND stage='restoring'
 UNION ALL SELECT 1 FROM meter_stream WHERE node_id=? AND state='gap'
 UNION ALL SELECT 1 FROM node_port_reservation p JOIN chain_cleanup c ON p.owner_id=c.chain_id WHERE p.node_id=? AND p.owner_kind='chain'
 UNION ALL SELECT 1 FROM engine_resource n WHERE n.node_id=? AND NOT EXISTS (SELECT 1 FROM resource_authority a WHERE a.node_id=n.node_id AND a.owner_kind=n.owner_kind AND a.owner_id=n.owner_id AND a.generation=n.generation AND a.purpose<>'retired')`, node, node, node, node); err != nil {
		return p, err
	}
	owners, instance, err := replacementOwners(ctx, q, node)
	if err != nil {
		return p, err
	}
	original, err := store.One(ctx, q, "SELECT ip,server_ip,nft_local_ip,nft_exit_ip,nft_admin_state FROM node WHERE id=?", node)
	if err != nil {
		return p, err
	}
	if original.S("nft_admin_state") == "DRAINING" {
		return p, reject("节点正在排空，请先完成迁回")
	}
	move := permission.Replacement{NodeID: node, Previous: instance, Addresses: replacementAddresses(original)}
	if live, ok := c.live(node); ok && live.InstanceID == instance {
		move.Direct = directAddresses(move.Addresses, live.LocalAddresses)
	}
	p, err = permission.ReviewReplacement(ctx, q, owners, move)
	if err != nil {
		return p, reject("先完成正在进行的变更、清理或维护，再预览换机")
	}
	for _, o := range owners {
		if err = forbid(ctx, q, "存在待核实的计量缺口，原账和业务限制将保留", `SELECT 1 FROM meter_stream WHERE owner_kind=? AND owner_id=? AND state='gap'`, o.OwnerKind, o.OwnerID); err != nil {
			return p, err
		}
		if err = forbid(ctx, q, "仍有规则正在变更，请先确认引擎进度", `SELECT 1 FROM forward_operation WHERE ?='forward' AND forward_id=? UNION ALL SELECT 1 FROM chain_cleanup WHERE ?='chain' AND chain_id=?`, o.OwnerKind, o.OwnerID, o.OwnerKind, o.OwnerID); err != nil {
			return p, err
		}
	}
	return p, nil
}

func replaceMachine(c *Call) Result {
	node, action := c.Body.I("nodeId"), c.Body.S("action")
	if node <= 0 || !c.managed || c.maintenance() {
		return Fail("请在正常管理阶段选择已接管的节点")
	}
	if action == "preview" {
		plan, e := c.replacementPlan(c.DB, node)
		if e != nil {
			return Failure(e)
		}
		names, e := c.maintenanceNames()
		if e != nil {
			return Failure(e)
		}
		return OK(c.modeView(permission.Maintenance{Plan: plan}, names))
	}
	stamp := c.Body.S("stamp")
	if !c.Body.Bool("confirmed") || stamp == "" {
		return Fail("请先核实换机范围并确认")
	}
	var m permission.Maintenance
	rotated := false
	res := c.local(func(tx *sql.Tx) error {
		ctx := c.Ctx
		original, e := store.One(ctx, tx, "SELECT * FROM node WHERE id=? FOR UPDATE", node)
		if e != nil {
			return e
		}
		now := millis()
		if action == "freeze" {
			p, e := c.replacementPlan(tx, node)
			if e != nil {
				return e
			}
			if stamp != p.Stamp {
				return reject("换机的影响范围已变化，请重新预览")
			}
			m, e = permission.BeginReplacement(ctx, tx, c.Actor.ID, p, stamp, now)
			if e != nil {
				return e
			}
			again, instance, e := replacementOwners(ctx, tx, node)
			if e != nil || instance != p.Replacement.Previous || len(again) != len(p.Rules) {
				return store.ErrConflict
			}
			for _, r := range p.Rules {
				if !slices.Contains(again, r.Owner) {
					return store.ErrConflict
				}
			}
			return nil
		}
		m, e = permission.ModeStatus(ctx, tx, c.Body.S("requestId"))
		if e != nil {
			return e
		}
		host := m.Plan.Replacement
		if host == nil || host.NodeID != node || m.Plan.Stamp != stamp {
			return store.ErrConflict
		}
		if replacementAddresses(original) != host.Addresses {
			return reject("登记的业务地址已变化，请先恢复原配置")
		}
		switch action {
		case "pair":
			if m.Phase != permission.Retired || !c.Body.Bool("decommissioned") {
				return reject("请先核实原机已停机、自启已禁用、旧配置已清除")
			}
			if c.online(node) {
				return reject("原机仍在线，未更换节点密钥")
			}
			if e = closedMachine(ctx, tx, node); e != nil {
				return e
			}
			if e = store.RequireOne(ctx, tx, `UPDATE node SET secret=?,nft_capability_json=NULL,status=0,updated_time=? WHERE id=?`, wire.ID(), now, node); e != nil {
				return e
			}
			host.RetiredBy, host.RetiredAt = c.Actor.ID, now
			if e = m.AdvanceReplacement(ctx, tx, permission.Pairing, now); e != nil {
				return e
			}
			rotated = true
		case "restore":
			info, ok := c.info(node)
			if !ok || !info.Active || m.Phase != permission.Pairing || info.Instance == "" || info.Instance == host.Previous || c.Body.S("instance") != info.Instance {
				return reject("请核实全新安装的节点实例，再确认接替")
			}
			if e = closedMachine(ctx, tx, node); e != nil {
				return e
			}
			live, ok := c.live(node)
			if !ok || live.InstanceID != info.Instance || info.ID != live.SessionID {
				return reject("请等待新机上报当前网卡地址后重试")
			}
			if e = checkReplacementHost(original, m.Plan, live); e != nil {
				return e
			}
			host.Next, host.ApprovedBy, host.ApprovedAt = info.Instance, c.Actor.ID, now
			if e = m.AdvanceReplacement(ctx, tx, permission.Restoring, now); e != nil {
				return e
			}
		default:
			return wire.ErrInvalid
		}
		return nil
	})
	if res.Code != 0 {
		return res
	}
	if rotated {
		c.Hub.Drop(node)
		c.capabilities.Delete(node)
	}
	return OK(Row{"requestId": m.ID})
}

func closedMachine(ctx context.Context, q store.Queryer, node int64) error {
	if err := pendingNode(ctx, q, node); err != nil {
		return err
	}
	return forbid(ctx, q, "旧资源或计量终点仍未核实，请保留原机和历史账本", `SELECT 1 FROM resource_authority WHERE node_id=? AND purpose<>'retired'
 UNION ALL SELECT 1 FROM engine_resource WHERE node_id=?
 UNION ALL SELECT 1 FROM meter_stream WHERE node_id=? AND (state<>'ended' OR gap IS NOT NULL OR final_proof IS NULL OR last_seq=0)
 UNION ALL SELECT 1 FROM engine_usage_binding b WHERE b.node_id=? AND `+store.PendingBinding, node, node, node, node)
}

// Check both running engines. An empty GOST host with the same node secret
// must not take the original host's seat when its command channel is down.
func machineIdentity(ctx context.Context, q store.Queryer, node int64, st wire.Startup) error {
	rows, e := store.Rows(ctx, q, `SELECT DISTINCT instance_id FROM resource_authority WHERE node_id=? AND purpose<>'retired'`, node)
	if e != nil {
		return e
	}
	for _, r := range rows {
		if st.State != "present" || r.S("instance_id") != st.InstanceID {
			return wire.ErrConflict
		}
	}
	job, e := store.One(ctx, q, "SELECT request_id FROM operation_request WHERE kind='mode' AND result_id=? ORDER BY created_at DESC LIMIT 1", node)
	if errors.Is(e, sql.ErrNoRows) {
		return nil
	}
	if e != nil {
		return e
	}
	m, e := permission.ModeStatus(ctx, q, job.S("request_id"))
	if e != nil {
		return e
	}
	host := m.Plan.Replacement
	if host == nil || host.NodeID != node {
		return wire.ErrConflict
	}
	switch m.Phase {
	case permission.Retiring, permission.Retired:
		if st.InstanceID != host.Previous {
			return wire.ErrRestricted
		}
	case permission.Pairing:
		if st.InstanceID == host.Previous || st.Resources != 0 || st.Pending != 0 {
			return wire.ErrRestricted
		}
		// Old resource bodies are collectible. The site enrollment and
		// its rejection boundary outlive them and prohibit pairing an old host.
		seen, e := exists(ctx, q, "SELECT 1 FROM resource_authority WHERE node_id=? AND BINARY instance_id=? UNION ALL SELECT 1 FROM authority_reclaim WHERE node_id=? AND instance_id=?", node, st.InstanceID, node, st.InstanceID)
		if e != nil {
			return e
		}
		if seen {
			return wire.ErrRestricted
		}
	case permission.Restoring, permission.Completed:
		if host.Next == "" || host.Next != st.InstanceID {
			return wire.ErrRestricted
		}
	default:
		return wire.ErrRestricted
	}
	return nil
}
