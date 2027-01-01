package httpapi

import (
	"database/sql"
	"slices"
	"strconv"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
)

// Bound node RPC fan-out separately from the brief port allocation lock.
func requestLimit(n int, message string) func(Handler) Handler {
	slots := make(chan struct{}, n)
	return func(h Handler) Handler {
		return func(c *Call) Result {
			select {
			case slots <- struct{}{}:
				defer func() { <-slots }()
				return h(c)
			default:
				return Fail(message)
			}
		}
	}
}

func (a *App) forwardRoutes() {
	configure := requestLimit(16, "转发配置操作繁忙，请稍后重试")
	cleanup := requestLimit(8, "转发清理操作繁忙，请稍后重试")
	diagnose := requestLimit(8, "当前诊断请求较多，系统繁忙，请稍后再试")
	health := requestLimit(16, "探测结果查询繁忙，请稍后重试")
	for path, h := range map[string]Handler{
		"create": configure(createForward), "update": configure(editForward), "list": listForwards,
		"pause": cleanup(pauseForward), "resume": configure(resumeForward), "delete": cleanup(deleteForward),
		"diagnose": diagnose(diagnoseForward), "target-health": health(forwardHealth),
		"udp-echo-key": func(c *Call) Result { return OK(Row{"key": c.Auth.Keys.EchoKey()}) },
		"update-order": func(c *Call) Result { return changeOrder(c, "forward") },
	} {
		a.route("POST", "forward/"+path, Signed, h)
	}
	a.route("POST", "forward/force-delete", Admin, cleanup(forceForward))
	a.route("POST", "forward/confirm-retired", Admin, confirmRetired)
	a.route("GET", "forward/pending-cleanup/count", Admin, countCleanup)
	a.route("GET", "forward/pending-cleanup", Admin, cleanupList)
}

func listForwards(c *Call) Result {
	stmt := `SELECT f.id,f.user_id,f.name,f.tunnel_id,f.in_port,f.out_port,f.remote_addr,f.strategy,
 f.probe_mode,f.udp_echo_port,f.target_health_config,f.interface_name,f.in_flow,f.out_flow,
 f.created_time,f.updated_time,f.status,f.inx,f.nft_target_family,f.forward_engine,
 f.effective_engine,f.desired_rev,f.confirmed_rev,f.policy_epoch,t.name AS tunnel_name,
 t.in_ip,t.type AS tunnel_type,COALESCE(u.user,f.user_name) AS user_name,o.operation_type,o.remaining,
 o.old_entry,o.old_exit,o.old_name,o.new_entry,o.new_exit,o.new_name,
 u.role_id AS rule_role,t.out_ip AS rule_out,t.tcp_listen_addr AS rule_tcp,t.udp_listen_addr AS rule_udp,
 ni.ip AS entry_public,ni.server_ip AS entry_server,no1.ip AS exit_public,no1.server_ip AS exit_server,
 ni.nft_local_ip AS entry_local,ni.nft_exit_ip AS entry_egress,
 no1.nft_local_ip AS exit_local,no1.nft_exit_ip AS rule_egress
 FROM forward f LEFT JOIN forward_operation o ON o.forward_id=f.id LEFT JOIN user u ON u.id=f.user_id LEFT JOIN tunnel t ON t.id=f.tunnel_id LEFT JOIN node ni ON ni.id=t.in_node_id LEFT JOIN node no1 ON t.type=2 AND no1.id=t.out_node_id`
	args := []any{}
	if !c.Admin() {
		stmt += " WHERE f.user_id=?"
		args = append(args, c.Actor.ID)
	}
	rows, err := c.Rows(stmt+" ORDER BY f.created_time DESC,f.id DESC", args...)
	if err != nil {
		return Failure(err)
	}
	for _, r := range rows {
		r["edit_version"] = forwardEditVersion(r)
		delete(r, "out_port")
		if r.I("rule_role") != 0 {
			spec := forwardSpec{Rule: r, Owner: Row{"role_id": r["rule_role"]},
				Entry:  Row{"ip": r["entry_public"], "server_ip": r["entry_server"], "nft_local_ip": r["entry_local"], "nft_exit_ip": r["entry_egress"]},
				Exit:   Row{"ip": r["exit_public"], "server_ip": r["exit_server"], "nft_local_ip": r["exit_local"], "nft_exit_ip": r["rule_egress"]},
				Tunnel: Row{"in_ip": r["in_ip"], "out_ip": r["rule_out"], "tcp_listen_addr": r["rule_tcp"], "udp_listen_addr": r["rule_udp"]}}
			if e := spec.checkTargets(); e != nil {
				r["target_warning"] = "重新部署前请调整配置。" + e.Error()
			}
		}
		if c.Admin() && r.I("status") == -3 && r.S("operation_type") == "remove" {
			r["recovery_eligible"] = c.recoverableRemoval(r)
		}
		for _, key := range []string{"old_entry", "old_exit", "old_name", "new_entry", "new_exit", "new_name", "rule_role", "rule_out", "rule_tcp", "rule_udp", "entry_public", "entry_server", "exit_public", "exit_server", "entry_local", "entry_egress", "exit_local", "rule_egress"} {
			delete(r, key)
		}
		presentHealth(r)
		if r.I("status") == -2 || r.I("status") == -3 {
			r["pending_reason"] = c.reason(r.I("id"))
		}
	}
	if c.listEngine != nil {
		if err = c.listEngine(c, "forward", rows); err != nil {
			return Failure(err)
		}
	}
	if err = c.projectRules(c.Ctx, "forward", rows, c.Admin()); err != nil {
		return Failure(err)
	}
	// Only expose the same rule fields as the deployed list. An authorized
	// per-rule diagnosis resolves the exit from the stored deployment.
	if !c.Admin() {
		return OK(views(rows, "engine_failure_category"))
	}
	return OK(views(rows))
}

// Evaluate the outstanding bits against the original deployment, even
// when a tunnel was changed or detached after the request was accepted.
func (c *Call) recoverableRemoval(op Row) bool {
	for _, item := range resources(op) {
		if item.Node > 0 && item.Bit&op.I("remaining") != 0 && !c.online(item.Node) {
			return true
		}
	}
	return false
}

func changeOrder(c *Call, table string) Result {
	key := "forwards"
	if table == "forward_chain" {
		key = "chains"
	}
	raw, ok := c.Body[key].([]any)
	if !ok || len(raw) == 0 {
		return Fail("缺少排序数据")
	}
	return c.local(func(tx *sql.Tx) error {
		seen := map[int64]bool{}
		for _, v := range raw {
			m, _ := v.(map[string]any)
			r := Row(m)
			id := r.I("id")
			if id <= 0 || seen[id] || !validNumber(r, "inx", -2147483648, 2147483647) {
				return reject("无效或重复的排序项")
			}
			seen[id] = true
			stmt := "UPDATE " + store.Ident(table) + " SET inx=? WHERE id=?"
			args := []any{r.I("inx"), id}
			if !c.Admin() {
				stmt += " AND user_id=?"
				args = append(args, c.Actor.ID)
			}
			if store.RequireOne(c.Ctx, tx, stmt, args...) != nil {
				return reject("只能更新有权管理的规则")
			}
		}
		return nil
	})
}

const detached = " FROM forward_operation o LEFT JOIN forward f ON f.id=o.forward_id LEFT JOIN tunnel t ON t.id=o.target_tunnel WHERE f.id IS NULL"

// A legacy cleanup with no authority evidence stays unconfirmed until
// it finishes. For v2 verify every member, even if its grant has expired.
const awaitingStop = `(NOT EXISTS(SELECT 1 FROM resource_authority a WHERE a.owner_kind='forward' AND a.owner_id=o.forward_id)
 OR EXISTS(SELECT 1 FROM resource_authority a WHERE a.owner_kind='forward' AND a.owner_id=o.forward_id
 AND a.purpose<>'retired' AND (a.blocked_at IS NULL OR a.planned_until<>0)))`

func countCleanup(c *Call) Result {
	n, err := store.Scalar(c.Ctx, c.DB, "SELECT COUNT(*)"+detached)
	if err != nil {
		return Failure(err)
	}
	return OK(n)
}
func (a *App) reason(id int64) string {
	if r, ok := a.reasons.Load(id); ok {
		return r.(string)
	}
	return "正在等待节点确认"
}
func cleanupList(c *Call) Result {
	var after int64
	if values := c.Query["after"]; len(values) > 0 {
		n, err := strconv.ParseInt(values[0], 10, 64)
		if err != nil || n < 0 {
			return Fail("游标必须为非负整数")
		}
		after = n
	}
	rows, err := c.Rows("SELECT o.forward_id AS id,o.rule_name,t.name AS tunnel_name,o.remaining,o.old_entry,o.old_exit,o.old_name,o.new_entry,o.new_exit,o.new_name,"+awaitingStop+" AS stop_pending"+detached+" AND o.forward_id>? ORDER BY o.forward_id LIMIT 100", after)
	if err != nil {
		return Failure(err)
	}
	nodes, e := c.Rows("SELECT id,name FROM node")
	if e != nil {
		return Failure(e)
	}
	names := map[int64]string{}
	for _, n := range nodes {
		names[n.I("id")] = n.S("name")
	}
	blocked := map[int64]map[int64]bool{}
	reviews := map[int64][]int64{}
	if len(rows) > 0 {
		ids, err := c.Rows("SELECT DISTINCT owner_id,node_id FROM engine_resource WHERE owner_kind='forward' AND owner_id>? AND owner_id<=? AND state NOT IN ('RETIRED','REMOVED') ORDER BY owner_id,node_id", after, rows[len(rows)-1].I("id"))
		if err != nil {
			return Failure(err)
		}
		claims, err := c.Rows("SELECT *"+awaitingHost+" AND result_id>? AND result_id<=? ORDER BY result_id,created_at", after, rows[len(rows)-1].I("id"))
		if err != nil {
			return Failure(err)
		}
		for _, claim := range claims {
			h, e := billing.ReadHostRetirement(claim)
			if e != nil {
				return Failure(e)
			}
			reviews[h.OwnerID] = append(reviews[h.OwnerID], h.NodeID)
		}
		for _, pair := range ids {
			rule := pair.I("owner_id")
			if blocked[rule] == nil {
				blocked[rule] = map[int64]bool{}
			}
			blocked[rule][pair.I("node_id")] = true
		}
	}
	result := make([]Row, 0, len(rows))
	for _, r := range rows {
		pending, offline := []int64{}, []int64{}
		labels := map[int64]string{}
		for _, item := range resources(r) {
			if _, ok := labels[item.Node]; ok || r.I("remaining")&item.Bit == 0 {
				continue
			}
			labels[item.Node] = names[item.Node]
			pending = append(pending, item.Node)
			if !c.online(item.Node) && !blocked[r.I("id")][item.Node] && !slices.Contains(reviews[r.I("id")], item.Node) {
				offline = append(offline, item.Node)
			}
		}
		for id := range blocked[r.I("id")] {
			if _, ok := labels[id]; !ok {
				labels[id] = names[id]
				pending = append(pending, id)
			}
		}
		slices.Sort(pending)
		out := r.View()
		out["stopPending"] = r.Bool("stop_pending")
		out["pendingNodes"] = pending
		out["retirableNodes"] = offline
		out["nodeNames"] = labels
		out["pendingReason"] = c.reason(r.I("id"))
		if ids := reviews[r.I("id")]; len(ids) > 0 {
			out["reviewNodes"] = ids
		}
		result = append(result, out)
	}
	return OK(result)
}
func confirmRetired(c *Call) Result {
	id, node := c.Body.I("id"), c.Body.I("nodeId")
	if c.Body["confirmedRetired"] != true || id <= 0 || node <= 0 {
		return Fail("请明确确认节点已经永久退役")
	}
	if !c.rules.claim(id) {
		return Fail("清理正在执行，请稍后再试")
	}
	defer c.rules.release(id)
	waiting := false
	res := c.local(func(tx *sql.Tx) error {
		op, err := store.One(c.Ctx, tx, "SELECT o.*"+detached+" AND o.forward_id=? FOR UPDATE", id)
		if err != nil {
			return err
		}
		mask := affected(op)
		var bits int64
		for _, r := range resources(op) {
			if r.Node == node {
				bits |= r.Bit
			}
		}
		if mask&bits == 0 || c.online(node) {
			return reject("节点在线或没有待处理的清理项")
		}
		if err = forbid(c.Ctx, tx, "仍有内核资源或尾账未核实，请先完成引擎回收", "SELECT 1 FROM engine_resource WHERE owner_kind='forward' AND owner_id=? AND node_id=? AND state NOT IN ('RETIRED','REMOVED')", id, node); err != nil {
			return err
		}
		if c.online(node) {
			return reject("节点已上线，等待自动清理")
		}
		if waiting, err = c.recordRetirement(tx, op, node); err != nil {
			return err
		}
		if c.online(node) {
			return reject("节点已上线，等待自动清理")
		}
		if waiting {
			return nil
		}
		if mask&^bits == 0 {
			return settlePending(c.Ctx, tx, nil, op, true)
		}
		return store.Update(c.Ctx, tx, "forward_operation", Row{"remaining": mask &^ bits}, "forward_id=? AND token=?", id, op.S("token"))
	})
	if waiting && res.Code == 0 {
		return Reply(202, "已记录物理退役。请核查原始凭据，未确认计量缺口前保留端口", nil)
	}
	return res
}
