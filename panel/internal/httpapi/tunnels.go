package httpapi

import (
	"context"
	"database/sql"
	"fmt"
	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"net"
	"net/netip"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

func (a *App) tunnelRoutes() {
	for path, h := range map[string]Handler{"create": createTunnel, "list": listTunnels, "update": updateTunnel, "retry-listeners": retryListeners, "delete": deleteTunnel, "diagnose": diagnoseTunnel} {
		a.route("POST", "tunnel/"+path, Admin, h)
	}
	a.route("POST", "tunnel/user/tunnel", Signed, visibleTunnels)
	for path, h := range map[string]Handler{"create": createLimit, "list": listLimits, "update": updateLimit, "delete": deleteLimit, "tunnels": limitTunnels} {
		a.route("POST", "speed-limit/"+path, Admin, h)
	}
}

// The names are the registered GOST listener and dialer types, including
// the three multiplexed variants used by existing tunnels.
var tunnelProtocols = []string{"tls", "wss", "tcp", "mtls", "mwss", "mtcp"}

func listTunnels(c *Call) Result {
	rows, err := c.Rows(`SELECT t.*,(SELECT generation FROM tunnel_sync s WHERE s.tunnel_id=t.id LIMIT 1) AS sync_generation FROM tunnel t ORDER BY t.id`)
	for _, t := range rows {
		t["edit_version"] = tunnelEditVersion(t)
	}
	if err == nil && c.managed {
		err = c.priceProgress(rows)
	}
	return listed(rows, err)
}
func parseIP(s string) (netip.Addr, bool) {
	addr, err := netip.ParseAddr(strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(s), "["), "]"))
	if strings.HasPrefix(s, "[") != strings.HasSuffix(s, "]") || addr.Zone() != "" || addr.Is4In6() {
		return netip.Addr{}, false
	}
	return addr, err == nil
}
func listenIP(s string, fam int64) (string, bool) {
	if s == "" || s == "[::]" {
		if fam == 4 {
			return "0.0.0.0", true
		}
		if fam == 6 {
			return "::", true
		}
	}
	addr, ok := parseIP(s)
	if !ok || addr.Is4() != (fam == 4) || fam != 4 && fam != 6 {
		return "", false
	}
	return addr.String(), true
}
func families(t Row) []int64 {
	out := []int64{}
	for _, f := range []int64{4, 6} {
		_, tcp := listenIP(t.S("tcp_listen_addr"), f)
		_, udp := listenIP(t.S("udp_listen_addr"), f)
		if tcp && udp {
			out = append(out, f)
		}
	}
	return out
}
func visibleTunnels(c *Call) Result {
	q := `SELECT t.*,n.port_sta,n.port_end,n.nft_enabled,n.nft_admin_state FROM tunnel t JOIN node n ON n.id=t.in_node_id WHERE t.status=1`
	var args []any
	if !c.Admin() {
		q += " AND EXISTS(SELECT 1 FROM user_tunnel WHERE user_id=? AND tunnel_id=t.id)"
		args = []any{c.Actor.ID}
	}
	rows, e := c.Rows(q+" ORDER BY t.id", args...)
	if e != nil {
		return Failure(e)
	}
	data := make([]Row, 0, len(rows))
	for _, r := range rows {
		fam := families(r)
		item := Row{"id": r.I("id"), "name": r.S("name"), "ip": r.S("in_ip"), "type": r.I("type"), "protocol": r.S("protocol"), "inNodePortSta": r.I("port_sta"), "inNodePortEnd": r.I("port_end"), "nftAllowedFamilies": fam}
		reason := ""
		switch {
		case r.I("type") != 1:
			reason = "仅普通端口转发支持 nftables"
		case !r.Bool("nft_enabled") || r.S("nft_admin_state") == "DRAINING":
			reason = "入口节点未开启 nftables 或正在排空"
		case r.S("interface_name") != "":
			reason = "已指定出站网卡，需使用 GOST"
		case len(fam) == 0:
			reason = "TCP 与 UDP 监听地址不兼容"
			item["nftFamilyReason"] = reason
		case !c.nodeEligible(r.I("in_node_id"), fam):
			reason = "入口节点地址族、协议设置或转发能力待复检"
		}
		item["nftEligible"] = reason == ""
		if reason != "" {
			item["nftIneligibleReason"] = reason
		}
		data = append(data, item)
	}
	return OK(data)
}

var ratioPattern = regexp.MustCompile(`^[0-9]{1,3}(\.[0-9])?$`)

func tunnelValues(b, t Row) (Row, error) {
	name := input(b, "name")
	if name == "" || !validNumber(b, "flow", 1, 2) {
		return nil, reject("请检查隧道名称及流量计算类型")
	}
	v := Row{"name": name, "flow": b.I("flow"), "updated_time": millis()}
	ratio := b.S("trafficRatio")
	if b["trafficRatio"] == nil {
		ratio = t.S("traffic_ratio")
		if ratio == "" {
			ratio = "1.0"
		}
	}
	val, err := strconv.ParseFloat(ratio, 64)
	if err != nil || !ratioPattern.MatchString(ratio) || val < 0.1 || val > 100 {
		return nil, reject("流量倍率应为 0.1 至 100.0，最多一位小数")
	}
	v["traffic_ratio"] = ratio
	for _, k := range []string{"tcp_listen_addr", "udp_listen_addr", "protocol", "interface_name"} {
		x := input(b, store.Camel(k))
		if b[store.Camel(k)] == nil {
			x = t.S(k)
		}
		switch k {
		case "interface_name":
			if len(x) > 200 || strings.ContainsAny(x, "\x00\n\r") {
				return nil, reject("无效出站网卡")
			}
			v[k] = nullString(x)
		case "protocol":
			if x == "" && t.I("type") == 1 {
				x = "tls"
			}
			if !slices.Contains(tunnelProtocols, x) {
				return nil, reject("请选择有效的隧道协议")
			}
			v[k] = x
		default:
			if x == "" && t.I("id") == 0 && b[store.Camel(k)] == nil {
				x = "0.0.0.0"
			}
			if _, ok := parseIP(x); !ok {
				return nil, reject("监听地址不能为空且必须为 IP")
			}
			v[k] = x
		}
	}
	return v, nil
}
func createTunnel(c *Call) Result {
	b := c.Body
	kind := b.I("type")
	if kind != 1 && kind != 2 {
		return Fail("无效隧道类型")
	}
	v, err := tunnelValues(b, Row{"type": kind})
	if err != nil {
		return Failure(err)
	}
	v["type"] = kind
	v["created_time"] = v["updated_time"]
	v["status"] = 1
	entry, exit := b.I("inNodeId"), b.I("outNodeId")
	if kind == 1 {
		exit = entry
	} else if exit <= 0 || exit == entry {
		return Fail("隧道转发必须选择不同的入口和出口")
	}
	return c.local(func(tx *sql.Tx) error {
		if e := forbid(c.Ctx, tx, "隧道名称已存在", "SELECT 1 FROM tunnel WHERE name=?", v.S("name")); e != nil {
			return e
		}
		for _, key := range []string{"in", "out"} {
			id := entry
			if key == "out" {
				id = exit
			}
			n, e := store.One(c.Ctx, tx, "SELECT ip,server_ip,name FROM node WHERE id=?", id)
			if e != nil {
				return e
			}
			if !c.online(id) {
				return reject("节点「%s」离线", n.S("name"))
			}
			v[key+"_node_id"] = id
			v[key+"_ip"] = n.S("server_ip")
			if key == "in" && n.S("ip") != "" {
				v["in_ip"] = n.S("ip")
			}
		}
		_, e := store.Insert(c.Ctx, tx, "tunnel", v)
		return e
	})
}

func targetFamily(r Row) int64 {
	if fam := r.I("nft_target_family"); fam != 0 {
		return fam
	}
	for _, s := range strings.Split(r.S("remote_addr"), ",") {
		host, _, err := net.SplitHostPort(strings.TrimSpace(s))
		if err != nil {
			continue
		}
		if a, ok := parseIP(host); ok {
			if a.Is4() {
				return 4
			}
			return 6
		}
	}
	return 0
}
func updateTunnel(c *Call) Result {
	id := c.Body.I("id")
	gen := ""
	preview := c.Body.Bool("preview")
	var impact editImpact
	lock := " FOR UPDATE"
	if preview {
		lock = ""
	}
	res := c.local(func(tx *sql.Tx) error {
		t, e := store.One(c.Ctx, tx, "SELECT * FROM tunnel WHERE id=?"+lock, id)
		if e != nil {
			return e
		}
		if e = c.checkEdit("隧道配置", tunnelEditVersion(t)); e != nil {
			return e
		}
		next, delta, e := c.reviewedFields(tunnelEditor(t), tunnelLabels)
		if e != nil {
			return e
		}
		v, e := tunnelValues(next, t)
		if e != nil {
			return e
		}
		// Preserve untouched legacy spelling in the impact and sync decisions.
		for k := range v {
			if k != "updated_time" && !delta.Has(store.Camel(k)) {
				v[k] = t[k]
			}
		}
		if e = forbid(c.Ctx, tx, "隧道名称已存在", "SELECT 1 FROM tunnel WHERE name=? AND id<>?", v.S("name"), id); e != nil {
			return e
		}
		change := false
		for _, k := range []string{"tcp_listen_addr", "udp_listen_addr", "protocol", "interface_name"} {
			if t.S(k) != v.S(k) {
				change = true
			}
		}
		if change {
			if e = forbid(c.Ctx, tx, "目标隧道已有未完成的转发部署", "SELECT 1 FROM forward_operation WHERE target_tunnel=?", id); e != nil {
				return e
			}
			rows, e := store.Rows(c.Ctx, tx, "SELECT * FROM forward WHERE tunnel_id=?", id)
			if e != nil {
				return e
			}
			for _, f := range rows {
				if f.S("effective_engine") == "nftables" || f.S("forward_engine") == "nftables" {
					if v.S("interface_name") != "" {
						return reject("请先将「%s」迁回 GOST 再设置出站网卡", f.S("name"))
					}
					if !slices.Contains(families(v), targetFamily(f)) {
						return reject("FAMILY_MISMATCH: 规则「%s」与监听地址族不兼容", f.S("name"))
					}
				}
				if f.I("status") != 1 || c.rules.busy(f.I("id")) {
					return reject("规则「%s」处于暂停、异常或变更中，无法同步监听配置", f.S("name"))
				}
			}
		}
		impact, e = c.tunnelReview(tx, t, v, change)
		if e != nil || preview {
			return e
		}
		if e = c.recheck(impact); e != nil {
			return e
		}
		if len(delta) == 0 {
			return nil
		}
		patch := Row{"updated_time": v["updated_time"]}
		for k, value := range v {
			if delta.Has(store.Camel(k)) {
				patch[k] = value
			}
		}
		if e = store.Update(c.Ctx, tx, "tunnel", patch, "id=?", id); e != nil {
			return e
		}
		if t.S("name") != v.S("name") {
			if _, e = tx.ExecContext(c.Ctx, "UPDATE speed_limit SET tunnel_name=? WHERE tunnel_id=?", v.S("name"), id); e != nil {
				return e
			}
		}
		if billing.PriceChanged(t, v) {
			if e = billing.PlanPrice(c.Ctx, tx, id, t, v, wire.ID(), millis()); e != nil {
				return e
			}
		}
		if change {
			gen = wire.ID()
			if _, e = tx.ExecContext(c.Ctx, "DELETE FROM tunnel_sync WHERE tunnel_id=?", id); e != nil {
				return e
			}
			_, e = tx.ExecContext(c.Ctx, "INSERT INTO tunnel_sync(tunnel_id,forward_id,generation) SELECT tunnel_id,id,? FROM forward WHERE tunnel_id=?", gen, id)
		}
		return e
	})
	if res.Code != 0 {
		return res
	}
	if preview {
		return OK(Row{"impact": impact})
	}
	// Name and billing edits still report outstanding listeners, but
	// only a listener change or explicit retry may send a deployment.
	return c.syncListeners(id, gen, gen != "")
}
func retryListeners(c *Call) Result {
	return c.syncListeners(c.Body.I("id"), c.Body.S("generation"), true)
}
func (c *Call) syncListeners(id int64, gen string, apply bool) Result {
	rows, err := c.Rows("SELECT s.generation,s.forward_id,f.tunnel_id,f.name FROM tunnel_sync s LEFT JOIN forward f ON f.id=s.forward_id WHERE s.tunnel_id=? ORDER BY s.forward_id", id)
	if err != nil {
		return Failure(err)
	}
	if len(rows) == 0 {
		return OK("隧道配置已同步")
	}
	if gen == "" {
		gen = rows[0].S("generation")
	}
	if gen != rows[0].S("generation") {
		return Reply(409, "目标配置已更新，请刷新", nil)
	}
	ctx, cancel := context.WithTimeout(c.Ctx, 8*time.Second)
	defer cancel()
	var pending []int64
	var names []string
	for _, r := range rows {
		fid := r.I("forward_id")
		if apply && ctx.Err() == nil {
			n, e := c.DB.ExecContext(ctx, "UPDATE tunnel_sync SET last_attempt=? WHERE tunnel_id=? AND forward_id=? AND generation=?", millis(), id, fid, gen)
			if e == nil {
				count, _ := n.RowsAffected()
				if count == 0 {
					continue
				}
				if r.I("tunnel_id") != id || c.refresh != nil && c.refresh(ctx, fid, gen) == nil {
					if _, e = c.DB.ExecContext(c.Ctx, "DELETE FROM tunnel_sync WHERE tunnel_id=? AND forward_id=? AND generation=?", id, fid, gen); e == nil {
						continue
					}
				}
			}
		}
		pending = append(pending, fid)
		names = append(names, r.S("name"))
	}
	if len(pending) == 0 {
		return OK("隧道配置已同步")
	}
	return Reply(1, "隧道已保存，以下规则待同步："+strings.Join(names, "、"), Row{"generation": gen, "pending": pending})
}
func deleteTunnel(c *Call) Result {
	id := c.Body.I("id")
	return c.local(func(tx *sql.Tx) error {
		for _, x := range [][2]string{{"forward_operation WHERE target_tunnel", "未完成的部署"}, {"forward WHERE tunnel_id", "转发规则"}, {"user_tunnel WHERE tunnel_id", "用户授权"}, {"speed_limit WHERE tunnel_id", "限速规则"}} {
			if e := forbid(c.Ctx, tx, "隧道仍有"+x[1], "SELECT 1 FROM "+x[0]+"=?", id); e != nil {
				return e
			}
		}
		if _, e := tx.ExecContext(c.Ctx, "DELETE FROM tunnel_sync WHERE tunnel_id=?", id); e != nil {
			return e
		}
		return store.RequireOne(c.Ctx, tx, "DELETE FROM tunnel WHERE id=?", id)
	})
}
func (c *Call) ping(node int64, ip string, port int, label string) Row {
	n, _ := c.One("SELECT name FROM node WHERE id=?", node)
	result := Row{"nodeName": n.S("name"), "nodeId": node, "targetIp": ip, "targetPort": port, "description": label, "timestamp": millis(), "success": false, "averageTime": -1, "packetLoss": 100, "message": "节点无响应"}
	var p wire.TcpPingResponse
	if e := c.rpc(c.Ctx, node, "", "TcpPing", wire.TcpPingRequest{IP: ip, Port: port, Count: 4, Timeout: 5000}, &p); e == nil {
		result["success"] = p.Success
		result["averageTime"] = p.AverageTime
		result["packetLoss"] = p.PacketLoss
		result["message"] = p.ErrorMessage
		if p.Success {
			result["message"] = fmt.Sprintf("平均延迟 %.1f ms", p.AverageTime)
		}
	}
	return result
}
func diagnoseTunnel(c *Call) Result {
	id := c.Body.I("tunnelId")
	t, e := c.One("SELECT * FROM tunnel WHERE id=?", id)
	if e != nil {
		return Failure(e)
	}
	entry, exit := t.I("in_node_id"), t.I("out_node_id")
	kind := "端口转发"
	var rows []Row
	if t.I("type") == 2 {
		kind = "隧道转发"
		port, _ := store.Scalar(c.Ctx, c.DB, "SELECT out_port FROM forward WHERE tunnel_id=? AND status=1 ORDER BY id LIMIT 1", id)
		if port == 0 {
			port = 22
		}
		rows = []Row{c.ping(entry, t.S("out_ip"), int(port), "入口->出口"), c.ping(exit, "www.google.com", 443, "出口->外网")}
	} else {
		rows = []Row{c.ping(entry, "www.google.com", 443, "入口->外网")}
	}
	return OK(Row{"tunnelId": id, "tunnelName": t.S("name"), "tunnelType": kind, "results": rows, "timestamp": millis()})
}
