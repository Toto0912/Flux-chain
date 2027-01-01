package httpapi

import (
	"context"
	"database/sql"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

const rollbackTimeout = 6 * time.Second

func (a *App) nodeRoutes() {
	for path, fn := range map[string]Handler{
		"node/create": createNode, "node/list": listNodes, "node/delete": deleteNode, "node/update": updateNode, "node/install": installNode,
		"node/nft/verify": verifyNode, "node/nft/impact": nodeImpact, "config/list": listConfig,
		"config/deployments/status": deploymentStatus, "config/deployments/preview": previewDeployments, "config/deployments/update": updateDeployments,
		"config/protection": protectionState, "config/protection/retry": retryProtection, "config/update": updateConfigs, "config/update-single": updateConfig,
	} {
		a.route("POST", path, Admin, fn)
	}
}
func nodeValues(b Row) (Row, error) {
	if input(b, "name") == "" || input(b, "serverIp") == "" || input(b, "ip") == "" || strings.ContainsAny(b.S("serverIp")+b.S("ip"), "\x00\r\n") {
		return nil, reject("节点名称、入口 IP 和转发 IP 不能为空")
	}
	if !validNumber(b, "portSta", 1, 65535) || !validNumber(b, "portEnd", b.I("portSta"), 65535) {
		return nil, reject("节点端口范围无效")
	}
	return Row{"name": input(b, "name"), "server_ip": input(b, "serverIp"), "ip": input(b, "ip"), "port_sta": b.I("portSta"), "port_end": b.I("portEnd"), "updated_time": millis()}, nil
}
func createNode(c *Call) Result {
	v, e := nodeValues(c.Body)
	if e != nil {
		return Failure(e)
	}
	v["status"] = 0
	v["secret"] = wire.ID()
	v["created_time"] = v["updated_time"]
	return c.local(func(tx *sql.Tx) error { _, e := store.Insert(c.Ctx, tx, "node", v); return e })
}

type impact struct {
	rules            []drainRule
	forwards, paused int
}

func (i impact) count() int { return len(i.rules) }
func impacts(ctx context.Context, q store.Queryer) (map[int64]impact, error) {
	out := map[int64]impact{}
	fs, e := store.Rows(ctx, q, `SELECT t.in_node_id,f.id,f.status,f.name,f.desired_rev FROM forward f JOIN tunnel t ON t.id=f.tunnel_id WHERE f.forward_engine='nftables' OR f.effective_engine='nftables' ORDER BY f.id`)
	if e != nil {
		return nil, e
	}
	for _, r := range fs {
		n := r.I("in_node_id")
		v := out[n]
		v.rules = append(v.rules, drainTarget("forward", r))
		v.forwards++
		if r.I("status") == 0 {
			v.paused++
		}
		out[n] = v
	}
	cs, e := store.Rows(ctx, q, "SELECT id,in_node_id,hops_json,status,name,desired_rev FROM forward_chain WHERE chain_engine='nftables' OR effective_engine='nftables' ORDER BY id")
	if e != nil {
		return nil, e
	}
	for _, r := range cs {
		nodes := map[int64]bool{r.I("in_node_id"): true}
		for _, h := range hops(r) {
			for _, id := range h.NodeIDs {
				nodes[id] = true
			}
		}
		for id := range nodes {
			v := out[id]
			v.rules = append(v.rules, drainTarget("chain", r))
			out[id] = v
		}
	}
	return out, nil
}

// impacts orders each kind by ID. Bind the actual owners, including paused
// rules, so a replacement with identical counts still requires a fresh review.
func (i impact) stamp(n Row) string {
	rules := make([]any, 0, len(i.rules))
	for _, r := range i.rules {
		rules = append(rules, []any{r.owner.Kind, r.owner.ID, r.rev, r.status, r.name})
	}
	return wire.Fingerprint("node-nft-disable", []any{n.I("id"), n.I("nft_policy_epoch"), rules})
}

func nodeImpact(c *Call) Result {
	id := c.Body.I("id")
	n, err := c.One("SELECT id,nft_policy_epoch FROM node WHERE id=?", id)
	if err != nil {
		return Failure(err)
	}
	counts, e := impacts(c.Ctx, c.DB)
	if e != nil {
		return Failure(e)
	}
	i := counts[id]
	rules := make([]Row, 0, i.count())
	for _, r := range i.rules {
		rules = append(rules, Row{"kind": r.owner.Kind, "id": r.owner.ID, "name": r.name, "status": r.status})
	}
	return OK(Row{"nodeId": id, "impactStamp": i.stamp(n), "rules": rules, "forwardCount": i.forwards,
		"pausedForwardCount": i.paused, "chainCount": i.count() - i.forwards, "requiresDrain": i.count() > 0})
}
func listNodes(c *Call) Result {
	rows, e := c.Rows("SELECT id,name,ip,server_ip,version,created_time,updated_time,last_online_time,last_offline_time,port_sta,port_end,http,tls,socks,nft_enabled,nft_admin_state,nft_local_ip,nft_exit_ip,nft_policy_epoch FROM node ORDER BY id")
	if e != nil {
		return Failure(e)
	}
	counts, e := impacts(c.Ctx, c.DB)
	if e != nil {
		return Failure(e)
	}
	pending := map[int64]int64{}
	if c.managed {
		tasks, e := c.Rows("SELECT node_id,COUNT(*) AS total FROM node_authority_sync WHERE state NOT IN ('idle','blocked') GROUP BY node_id")
		if e != nil {
			return Failure(e)
		}
		for _, v := range tasks {
			pending[v.I("node_id")] = v.I("total")
		}
	}
	items := make([]Row, 0, len(rows))
	for _, n := range rows {
		id := n.I("id")
		v := n.View()
		v["nftEnabled"] = n.Bool("nft_enabled")
		v["nftActiveCount"] = counts[id].count()
		if n.S("nft_admin_state") == "DRAINING" {
			progress := c.drainProgress(n)
			if progress.remaining == counts[id].count() && progress.message != "" {
				v["nftDrain"] = Row{"message": progress.message, "attention": progress.attention}
			}
		}
		v["status"] = 0
		v["protocolPending"] = false
		if c.online(id) {
			v["status"] = 1
			cap, ok := c.live(id)
			if ok {
				v["nftLiveCapability"] = cap.view()
			}
			v["protocolPending"] = !ok || !confirmed(cap.ProtocolState, mask(n), nil)
		}
		if c.managed {
			v["verification"] = c.nodeVerification(id, pending[id])
		}
		items = append(items, v)
	}
	return OK(items)
}

// A node may acknowledge activation while the panel is still waiting on
// another node. Its local state alone cannot authorize an address or policy edit.
const uncommittedResource = "(r.state IN ('unconfirmed','prepared') OR EXISTS (SELECT 1 FROM engine_operation op WHERE op.op_id=r.op_id AND op.phase IN ('PLANNED','PREPARED','DOWNSTREAM_READY','ENTRY_COMMITTED','APPLY_UNCONFIRMED','BLOCKED')))"

func usedByChain(ctx context.Context, q store.Queryer, id int64, activeNft, exitOnly bool) error {
	// A candidate may include a new exit before its configuration is confirmed.
	criteria := "SELECT 1 FROM engine_resource r WHERE r.owner_kind='chain' AND r.node_id=? AND (r.state='draining' OR " + uncommittedResource + ")"
	if exitOnly {
		criteria += " AND r.role='exit'"
	}
	if err := forbid(ctx, q, "该节点仍有待核实的转发链资源，请等待操作完成", criteria, id); err != nil {
		return err
	}
	rows, e := store.Rows(ctx, q, "SELECT id,name,in_node_id,hops_json,status,chain_engine,effective_engine FROM forward_chain")
	if e != nil {
		return e
	}
	for _, r := range rows {
		if !touches(r, id, exitOnly) {
			continue
		}
		if activeNft {
			if r.S("chain_engine") != "nftables" && r.S("effective_engine") != "nftables" {
				continue
			}
			if r.I("status") == 0 {
				busy, e := exists(ctx, q, `SELECT 1 FROM engine_operation WHERE owner_kind='chain' AND owner_id=? AND phase IN ('PLANNED','PREPARED','DOWNSTREAM_READY','ENTRY_COMMITTED','APPLY_UNCONFIRMED','PENDING','PREPARING','ACTIVATING','BLOCKED')`, r.I("id"))
				if e != nil {
					return e
				}
				if !busy {
					continue
				}
			}
			field := "本机 IP"
			if exitOnly {
				field = "出口源 IP"
			}
			return reject("请先暂停转发链「%s」并等待部署完成后再修改%s", r.S("name"), field)
		}
		return reject("该节点仍被转发链「%s」使用", r.S("name"))
	}
	saved, e := store.Rows(ctx, q, "SELECT previous_config FROM chain_cleanup WHERE previous_config IS NOT NULL")
	if e != nil {
		return e
	}
	for _, r := range saved {
		var f struct {
			InNodeID                               int64
			HopsJSON, EffectiveEngine, ChainEngine string
		}
		if wire.Decode([]byte(r.S("previous_config")), &f) != nil {
			continue
		}
		if activeNft && f.EffectiveEngine != "nftables" && f.ChainEngine != "nftables" {
			continue
		}
		if touches(Row{"in_node_id": f.InNodeID, "hops_json": f.HopsJSON}, id, exitOnly) {
			return reject("该节点仍被待清理转发链使用")
		}
	}
	return nil
}
func pendingNode(ctx context.Context, q store.Queryer, id int64) error {
	return forbid(ctx, q, "该节点存在待清理或待核实的转发，请先完成同步", `SELECT 1 FROM forward_operation WHERE (old_entry=? AND remaining & 7<>0) OR (old_exit=? AND remaining & 8<>0) OR (new_entry=? AND remaining & 112<>0) OR (new_exit=? AND remaining & 128<>0)`, id, id, id, id)
}
func deleteNode(c *Call) Result {
	id := c.Body.I("id")
	result := c.local(func(tx *sql.Tx) error {
		if err := replacementGuard(c.Ctx, tx, id); err != nil {
			return err
		}
		if e := forbid(c.Ctx, tx, "该节点仍被隧道使用", "SELECT 1 FROM tunnel WHERE in_node_id=? OR out_node_id=?", id, id); e != nil {
			return e
		}
		if e := usedByChain(c.Ctx, tx, id, false, false); e != nil {
			return e
		}
		if e := pendingNode(c.Ctx, tx, id); e != nil {
			return e
		}
		if e := forbid(c.Ctx, tx, "节点仍有预留资源，请先排空", "SELECT 1 FROM node_port_reservation WHERE node_id=?", id); e != nil {
			return e
		}
		if _, e := tx.ExecContext(c.Ctx, "DELETE FROM limiter_cleanup WHERE node_id=?", id); e != nil {
			return e
		}
		return store.RequireOne(c.Ctx, tx, "DELETE FROM node WHERE id=?", id)
	})
	if result.Code == 0 {
		c.Hub.Drop(id)
		c.dirty.Delete(id)
		c.nodeDrains.Delete(id)
		c.capabilities.Delete(id)
	}
	return result
}

func (c *Call) validateNode(tx *sql.Tx, old, v Row, live capability) error {
	id := old.I("id")
	addr := v.S("server_ip") != old.S("server_ip")
	narrow := v.I("port_sta") > old.I("port_sta") || v.I("port_end") < old.I("port_end")
	if addr || narrow {
		if err := pendingNode(c.Ctx, tx, id); err != nil {
			return err
		}
	}
	if addr {
		if e := forbid(c.Ctx, tx, "节点仍有依赖当前地址的隧道转发", "SELECT 1 FROM forward f JOIN tunnel t ON t.id=f.tunnel_id WHERE t.type=2 AND t.out_node_id=?", id); e != nil {
			return e
		}
		if err := usedByChain(c.Ctx, tx, id, false, false); err != nil {
			return err
		}
	}
	if narrow {
		used, e := ports(c.Ctx, tx, "", 0)
		if e != nil {
			return e
		}
		for p := range used[id] {
			if p < v.I("port_sta") || p > v.I("port_end") {
				return reject("新端口范围不包含已预留端口 %d", p)
			}
		}
	}
	local, exit := input(v, "nft_local_ip"), input(v, "nft_exit_ip")
	localChange := local != input(old, "nft_local_ip") || addr && local != ""
	exitChange := exit != input(old, "nft_exit_ip") || addr && exit != ""
	if localChange || exitChange {
		if old.S("nft_admin_state") == "DRAINING" {
			return reject("节点排空期间不能修改转发链地址")
		}
		if e := usedByChain(c.Ctx, tx, id, true, !localChange); e != nil {
			return e
		}
		if localChange && local != "" {
			if _, e := binding(v, live.LocalAddresses, false); e != nil {
				return e
			}
		}
		if exitChange && exit != "" {
			ip, ok := parseIP(exit)
			pub, _ := parseIP(v.S("server_ip"))
			if !ok || !usable(ip) || !usable(pub) || ip.Is4() != pub.Is4() || !slices.ContainsFunc(live.LocalAddresses, func(s string) bool { x, valid := parseIP(s); return valid && x == ip }) {
				return reject("转发链出口源 IP 必须是当前节点同族网卡地址，请复检")
			}
		}
	}
	return nil
}

var nodeFields = map[string]string{
	"name": "节点名称", "ip": "入口 IP", "serverIp": "转发 IP",
	"portSta": "起始端口", "portEnd": "结束端口", "nftLocalIp": "转发链本机 IP", "nftExitIp": "转发链出口源 IP",
	"http": "HTTP 屏蔽设置", "tls": "TLS 屏蔽设置", "socks": "SOCKS 屏蔽设置", "nftEnabled": "nftables 开关",
}

func publicNode(n Row) Row {
	return Row{"name": n.S("name"), "ip": n.S("ip"), "serverIp": n.S("server_ip"),
		"portSta": n.I("port_sta"), "portEnd": n.I("port_end"), "nftLocalIp": n.S("nft_local_ip"), "nftExitIp": n.S("nft_exit_ip"),
		"http": n.I("http"), "tls": n.I("tls"), "socks": n.I("socks"), "nftEnabled": n.Bool("nft_enabled")}
}

func nodeEdit(body, n Row) (Row, Row, error) {
	current := publicNode(n)
	if body.Has("rotateSecret") || body.Has("retryProtocol") {
		if len(body) != 2 || (body["rotateSecret"] != true && body["retryProtocol"] != true) {
			return nil, nil, reject("请单独更换节点密钥或重试协议设置")
		}
		return current, Row{}, nil
	}
	edit, err := readEdit(body, "id", "impactStamp")
	if err != nil {
		return nil, nil, err
	}
	for k, value := range edit.changes {
		switch k {
		case "name", "ip", "serverIp", "nftLocalIp", "nftExitIp":
			str, ok := value.(string)
			if !ok {
				return nil, nil, reject("无效的节点名称或地址")
			}
			edit.changes[k] = strings.TrimSpace(str)
		case "nftEnabled":
			if _, ok := value.(bool); !ok {
				return nil, nil, reject("无效的 nftables 开关")
			}
		case "portSta", "portEnd":
			if !validNumber(edit.changes, k, 1, 65535) {
				return nil, nil, reject("节点端口范围无效")
			}
			edit.changes[k] = edit.changes.I(k)
		case "http", "tls", "socks":
			if !validNumber(edit.changes, k, 0, 1) {
				return nil, nil, reject("无效的协议屏蔽设置")
			}
			edit.changes[k] = edit.changes.I(k)
		}
	}
	return edit.merge(current, nodeFields)
}

func updateNode(c *Call) (reply Result) {
	// The same validation can fail before SetProtocol or during the final
	// transaction. A failed rollback cannot prove what the node applied.
	protocolAttempted := false
	defer func() {
		if reply.Code == 0 || reply.Code == 202 || reply.Data != nil {
			return
		}
		raw, _ := c.Body["changes"].(map[string]any)
		changes := Row(raw)
		if c.Body.Bool("retryProtocol") || changes.Has("http") || changes.Has("tls") || changes.Has("socks") {
			reply.Data = Row{"protocolAttempted": protocolAttempted}
		}
	}()

	id := c.Body.I("id")
	key := "node/" + strconv.FormatInt(id, 10)
	if !c.operations.claim(key) {
		return Fail("节点正在变更，请稍后重试")
	}
	defer c.operations.release(key)
	// A retry must never save a stale node form or initiate a new disable.
	if c.Body.Has("drainOnly") {
		if c.Body["drainOnly"] != true || len(c.Body) != 2 || id <= 0 {
			return Fail("继续迁回仅接受节点标识和迁回指令")
		}
		result := c.local(func(tx *sql.Tx) error {
			n, err := store.One(c.Ctx, tx, "SELECT nft_enabled,nft_admin_state FROM node WHERE id=? FOR UPDATE", id)
			if err != nil {
				return err
			}
			if n.Bool("nft_enabled") || n.S("nft_admin_state") != "DRAINING" {
				return store.ErrConflict
			}
			return replacementGuard(c.Ctx, tx, id)
		})
		if result.Code != 0 {
			return result
		}
		return c.queueNodeDrain(id)
	}
	n, e := c.One("SELECT * FROM node WHERE id=?", id)
	if e != nil {
		return Failure(e)
	}
	b, delta, e := nodeEdit(c.Body, n)
	if e != nil {
		return Failure(e)
	}
	rotate, retry := c.Body.Bool("rotateSecret"), c.Body.Bool("retryProtocol")
	if len(delta) == 0 && !rotate && !retry {
		return OK(nil)
	}
	v, e := nodeValues(b)
	if e != nil {
		return Failure(e)
	}
	for _, k := range []string{"nft_local_ip", "nft_exit_ip"} {
		v[k] = nullString(b.S(store.Camel(k)))
	}
	for _, k := range []string{"http", "tls", "socks"} {
		v[k] = b.I(k)
	}
	// Validation needs the full configuration. Never propagate normalization
	// of a field the administrator did not edit to related tunnels.
	for _, k := range []string{"ip", "server_ip"} {
		if !delta.Has(store.Camel(k)) {
			v[k] = n[k]
		}
	}
	cap, _ := c.live(id)
	i, connected := c.info(id)
	connected = connected && i.Active
	change := delta.Has("nftEnabled")
	if change {
		v["nft_enabled"] = b.Bool("nftEnabled")
		v["nft_policy_epoch"] = n.I("nft_policy_epoch") + 1
		if b.Bool("nftEnabled") {
			if n.S("nft_admin_state") == "DRAINING" {
				return Fail("节点正在排空，请先完成迁回")
			}
			v["nft_admin_state"] = cap.adminState()
		} else {
			v["nft_admin_state"] = "OFF"
		}
	}
	if retry && connected && confirmed(cap.ProtocolState, mask(n), nil) {
		return OK(nil)
	}
	policy := mask(v) != mask(n) || retry
	if policy {
		if !connected {
			return Fail("节点未连接，协议设置未保存")
		}
		if change || n.S("nft_admin_state") == "DRAINING" {
			return Fail("请分开保存协议设置与 nftables 授权，排空期间请等待迁回完成")
		}
	}
	if rotate {
		v["secret"] = wire.ID()
	}
	var fam []int64
	check := func(tx *sql.Tx) error {
		current, err := store.One(c.Ctx, tx, "SELECT * FROM node WHERE id=? FOR UPDATE", id)
		if err != nil {
			return err
		}
		if err := replacementGuard(c.Ctx, tx, id); err != nil {
			return err
		}
		// The replacement runner can now publish the approved rules.
		// Their reviewed addresses must remain fixed through confirmation.
		if replacementAddresses(current) != replacementAddresses(v) {
			if err := forbid(c.Ctx, tx, "换机正在恢复规则，完成后再修改地址", "SELECT 1 FROM operation_request WHERE kind='mode' AND result_id=? AND stage='restoring'", id); err != nil {
				return err
			}
		}
		if current.S("secret") != n.S("secret") || current.I("updated_time") != n.I("updated_time") ||
			current.I("nft_policy_epoch") != n.I("nft_policy_epoch") || !sameEditValue(publicNode(current), publicNode(n)) {
			return store.ErrConflict
		}
		if v.Has("secret") {
			if err = checkProbeRotation(c.Ctx, tx, id); err != nil {
				return err
			}
		}
		live, _ := c.live(id)
		if policy && (!c.current(id, i.ID) || cap.SessionID != live.SessionID) {
			return store.ErrConflict
		}
		if err = c.validateNode(tx, n, v, live); err != nil {
			return err
		}
		if policy {
			rows, e := store.Rows(c.Ctx, tx, "SELECT DISTINCT family FROM engine_resource WHERE node_id=? AND state IN ('ACTIVE','DRAINING','PREPARED') ORDER BY family", id)
			if e != nil {
				return e
			}
			currentFam := []int64{}
			for _, r := range rows {
				f := r.I("family")
				if mask(v) > 0 && !live.Features.ProtocolReady(int(f)) {
					return reject("IPv%d 协议屏蔽能力未就绪，请复检节点", f)
				}
				currentFam = append(currentFam, f)
			}
			if fam != nil && !slices.Equal(fam, currentFam) {
				return store.ErrConflict
			}
			fam = currentFam
		}
		return nil
	}
	if policy {
		if res := c.local(check); res.Code != 0 {
			return res
		}
		protocolAttempted = true
		if e = c.protocol(c.Ctx, id, i.ID, mask(v), fam); e != nil {
			return Failure(e)
		}
	}
	drain := false
	result := c.local(func(tx *sql.Tx) error {
		if err := check(tx); err != nil {
			return err
		}
		if change && !b.Bool("nftEnabled") {
			// Do not revoke a node under an unpublished candidate: its replay must
			// still complete or be cancelled before the drain can migrate the owner.
			if err := forbid(c.Ctx, tx, "节点仍有未确认的部署，请核实或取消后再关闭", "SELECT 1 FROM engine_resource r WHERE r.node_id=? AND ("+uncommittedResource+" OR EXISTS (SELECT 1 FROM engine_switch s WHERE s.owner_kind=r.owner_kind AND s.owner_id=r.owner_id AND s.target_engine='nftables' AND s.finished_at IS NULL))", id); err != nil {
				return err
			}
			counts, e := impacts(c.Ctx, tx)
			if e != nil {
				return e
			}
			if counts[id].stamp(n) != c.Body.S("impactStamp") {
				return errImpact
			}
			resources, e := exists(c.Ctx, tx, "SELECT 1 FROM engine_resource WHERE node_id=?", id)
			if e != nil {
				return e
			}
			if counts[id].count() > 0 || resources {
				drain = true
				v["nft_admin_state"] = "DRAINING"
			}
		}
		if retry {
			return nil
		}
		patch := Row{"updated_time": v["updated_time"]}
		for k, value := range v {
			if delta.Has(store.Camel(k)) || k == "secret" || k == "nft_admin_state" || k == "nft_policy_epoch" {
				patch[k] = value
			}
		}
		if err := store.Update(c.Ctx, tx, "node", patch, "id=?", id); err != nil {
			return err
		}
		if v.S("ip") != n.S("ip") {
			if _, e := tx.ExecContext(c.Ctx, "UPDATE tunnel SET in_ip=? WHERE in_node_id=?", v.S("ip"), id); e != nil {
				return e
			}
		}
		if v.S("server_ip") != n.S("server_ip") {
			if _, e := tx.ExecContext(c.Ctx, "UPDATE tunnel SET out_ip=? WHERE out_node_id=?", v.S("server_ip"), id); e != nil {
				return e
			}
		}
		return nil
	})
	if result.Code != 0 {
		if policy {
			ctx, cancel := context.WithTimeout(c.ctx, rollbackTimeout)
			defer cancel()
			_ = c.protocol(ctx, id, i.ID, mask(n), fam)
			result.Msg += "，请核对节点协议设置"
		}
		return result
	}
	if v.Has("secret") {
		c.Hub.Drop(id)
		c.capabilities.Delete(id)
	}
	if v.S("ip") != n.S("ip") || v.S("server_ip") != n.S("server_ip") {
		c.updateRuntime()
	}
	if drain {
		return c.queueNodeDrain(id)
	}
	return OK(nil)
}

// Non-QUIC UDP probes use the entry's secret at both ends. Changing just
// the entry cannot update the listeners already deployed downstream.
// The caller holds the node row; chain publication locks the same version.
func checkProbeRotation(ctx context.Context, tx *sql.Tx, id int64) error {
	const msg = "该节点是 UDP 探测转发链的入口。请先暂停相关转发链并等待变更完成，换密钥并重连节点后再恢复。"
	if e := forbid(ctx, tx, msg, `SELECT 1 FROM forward_chain f
 WHERE in_node_id=? AND protocol<>'quic' AND probe_mode IN ('udp_stun','udp_echo')
 AND (status<>0 OR EXISTS(SELECT 1 FROM chain_cleanup c WHERE c.chain_id=f.id))`, id); e != nil {
		return e
	}
	// A journal may restore the preceding configuration, or publish a
	// replacement entry that is not yet visible in forward_chain.
	pending, e := store.Rows(ctx, tx, `SELECT previous_config AS config,'' AS part FROM chain_cleanup WHERE previous_config IS NOT NULL
 UNION ALL SELECT node_details,'goal' FROM engine_switch WHERE owner_kind='chain' AND target_engine='gost' AND finished_at IS NULL
 UNION ALL SELECT op.new_plan,'Next' FROM engine_operation op WHERE op.owner_kind='chain'
 AND EXISTS(SELECT 1 FROM engine_resource r WHERE r.node_id=? AND r.role='entry' AND r.op_id=op.op_id AND `+uncommittedResource+`)`, id)
	if e != nil {
		return e
	}
	for _, rec := range pending {
		var d Row
		if wire.Decode([]byte(rec.S("config")), &d) != nil {
			return store.ErrConflict
		}
		if part := rec.S("part"); part != "" {
			raw, ok := d[part].(map[string]any)
			if !ok {
				return store.ErrConflict
			}
			d = Row(raw)
		}
		d = d.View()
		if d.I("inNodeId") == id && d.S("protocol") != "quic" && (d.S("probeMode") == "udp_echo" || d.S("probeMode") == "udp_stun") {
			return reject(msg)
		}
	}
	return nil
}
