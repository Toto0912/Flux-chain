package httpapi

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"

	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func chainInput(b, old Row) (Row, error) {
	name := input(b, "name")
	if chars := len([]rune(name)); chars < 2 || chars > 100 || b.I("inNodeId") <= 0 {
		return nil, reject("请输入 2 至 100 字的链名并选择入口节点")
	}
	r := Row{"name": name, "in_node_id": b.I("inNodeId")}
	raw := input(b, "remoteAddr")
	if raw == "" {
		if len(route.Targets(old)) > 1 {
			return nil, reject("编辑多目标链需要完整的目标列表")
		}
		if !validNumber(b, "targetPort", 1, 65535) || input(b, "targetHost") == "" {
			return nil, reject("请至少填写一个目标地址")
		}
		raw = route.Addr(input(b, "targetHost"), int(b.I("targetPort")))
	}
	var targets []string
	seen := map[string]bool{}
	for _, line := range strings.Split(strings.ReplaceAll(raw, "\r", "\n"), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		for _, part := range strings.Split(line, ",") {
			t, e := destination(part)
			if e != nil {
				return nil, e
			}
			k := route.Key(t)
			if seen[k] {
				return nil, reject("目标地址不能重复")
			}
			seen[k] = true
			targets = append(targets, t)
			if len(targets) > 4 {
				return nil, reject("每条转发链最多允许 4 个目标地址")
			}
		}
	}
	if len(targets) == 0 {
		return nil, reject("目标地址为空")
	}
	r["remote_addr"] = strings.Join(targets, ",")
	r["target_host"], r["target_port"] = route.Split(targets[0])
	proto, strategy, engine := input(b, "protocol"), input(b, "strategy"), input(b, "chainEngine")
	if proto == "" {
		proto = "tls"
	}
	if strategy == "" || len(targets) == 1 {
		strategy = "fifo"
	}
	if engine == "" {
		engine = old.S("chain_engine")
		if engine == "" {
			engine = "gost"
		}
	}
	if !slices.Contains([]string{"tls", "quic", "tcp", "udp"}, proto) || !slices.Contains([]string{"fifo", "round", "rand", "latency"}, strategy) || engine != "gost" && engine != "nftables" {
		return nil, reject("节点链路协议、目标负载策略或转发引擎无效")
	}
	r["protocol"] = proto
	r["strategy"] = strategy
	r["chain_engine"] = engine
	allowUDP := proto == "udp" || proto == "quic"
	mode := input(b, "probeMode")
	if b["probeMode"] == nil {
		if allowUDP {
			mode = old.S("probe_mode")
		}
		if mode == "" {
			mode = "tcp"
		}
	}
	if mode != "tcp" && (!allowUDP || mode != "udp_stun" && mode != "udp_echo") {
		return nil, reject("探测方式不符合节点链路协议")
	}
	if mode == "udp_stun" && strategy == "latency" {
		return nil, reject("UDP STUN 不测量业务目标延迟，请改用 TCP 或 UDP 回显")
	}
	r["probe_mode"] = mode
	for _, opt := range []struct {
		field            string
		fallback, lo, hi int64
	}{
		{"probe_interval_ms", 300000, 5000, 3600000}, {"probe_timeout_ms", 3000, 1000, 5000},
		{"switch_threshold_ms", 1000, 1, 5000}, {"udp_echo_port", 19302, 1, 65535},
	} {
		key := store.Camel(opt.field)
		v := opt.fallback
		if value, present := b[key]; value != nil {
			if !validNumber(b, key, opt.lo, opt.hi) {
				return nil, reject("请检查探测间隔、超时、阈值和回显端口范围")
			}
			v = b.I(key)
		} else if !present && opt.field == "udp_echo_port" && old.I(opt.field) > 0 {
			v = old.I(opt.field)
		}
		r[opt.field] = v
	}
	if r.I("switch_threshold_ms") > r.I("probe_timeout_ms") {
		return nil, reject("切换阈值不能超过探测超时")
	}
	if b["inPort"] != nil {
		if !validNumber(b, "inPort", 1, 65535) {
			return nil, reject("入口端口无效")
		}
		r["in_port"] = b.I("inPort")
	}
	var groups []route.Hop
	if wire.Convert(b["hops"], &groups) != nil || len(groups) == 0 {
		return nil, reject("至少配置一个跳点")
	}
	ids := map[int64]bool{r.I("in_node_id"): true}
	for i, g := range groups {
		if len(g.NodeIDs) == 0 {
			return nil, reject("第 %d 跳缺少候选节点", i+1)
		}
		for _, id := range g.NodeIDs {
			if id <= 0 || ids[id] {
				return nil, reject("第 %d 跳存在无效或重复节点，入口和各跳只能各用一次", i+1)
			}
			ids[id] = true
		}
	}
	if _, err := route.Count(groups); err != nil {
		return nil, reject("%s", err)
	}
	r["hops_json"] = route.Encode(groups)
	return r, nil
}

var chainFields = []string{"name", "in_node_id", "in_port", "target_host", "target_port", "remote_addr", "strategy", "protocol", "probe_mode", "udp_echo_port", "probe_interval_ms", "probe_timeout_ms", "switch_threshold_ms", "hops_json", "paths_json", "endpoint_ports_json", "chain_engine", "effective_engine", "selected_path_index", "last_probe_time", "updated_time", "status", "desired_rev", "confirmed_rev", "policy_epoch"}

func chainData(f Row) Row {
	fields := Row{}
	for _, k := range chainFields {
		if f.Has(k) {
			fields[k] = f[k]
		}
	}
	return fields
}

// Read both the existing Java JSON and the Go repository representation.
func savedChain(raw string) (Row, error) {
	var r Row
	if wire.Decode([]byte(raw), &r) != nil {
		return nil, reject("无法读取待恢复配置")
	}
	for _, field := range append([]string{"id", "user_id", "created_time"}, chainFields...) {
		if !r.Has(field) && r.Has(store.Camel(field)) {
			r[field] = r[store.Camel(field)]
		}
	}
	if r.I("id") <= 0 || r.I("in_node_id") <= 0 || r.S("hops_json") == "" {
		return nil, reject("待恢复配置不完整")
	}
	return r, nil
}
func sameChain(old, r Row) bool {
	if old == nil {
		return false
	}
	for _, k := range []string{"protocol", "in_node_id", "probe_mode", "udp_echo_port", "probe_interval_ms", "probe_timeout_ms", "switch_threshold_ms", "chain_engine"} {
		if old.S(k) != r.S(k) {
			return false
		}
	}
	if r.I("in_port") > 0 && old.I("in_port") != r.I("in_port") {
		return false
	}
	if route.Encode(hops(old)) != r.S("hops_json") || !slices.EqualFunc(route.Targets(old), route.Targets(r), func(a, b string) bool { return route.Key(a) == route.Key(b) }) {
		return false
	}
	return old.S("strategy") == r.S("strategy") || len(route.Targets(r)) == 1
}
func definition(ctx context.Context, q store.Queryer, r Row) (route.Definition, error) {
	d, err := route.Define(r, nil)
	if err != nil {
		return d, reject("%s", err)
	}
	d.Nodes = map[int64]Row{}
	ids := d.Members()
	args := make([]any, len(ids))
	for i, n := range ids {
		args[i] = n
	}
	nodes, err := store.Rows(ctx, q, "SELECT * FROM node WHERE id IN ("+strings.Repeat("?,", len(args)-1)+"?)", args...)
	if err != nil {
		return d, err
	}
	for _, node := range nodes {
		d.Nodes[node.I("id")] = node
	}
	if len(nodes) != len(ids) {
		return d, reject("节点重复或不存在，请重新选择转发链节点")
	}
	return d, nil
}
func loadLayout(ctx context.Context, q store.Queryer, f Row) (route.Layout, error) {
	d, e := definition(ctx, q, f)
	if e != nil {
		return route.Layout{}, e
	}
	l, e := route.Load(d)
	if e != nil {
		return l, reject("链路端口记录待核实")
	}
	return l, nil
}
func probeFeatures(d route.Definition, id int64) []string {
	needs := []string{"pausedIngress", "encryptedCommands", "chainSegmentProbeV1", "segment_" + d.Protocol}
	if d.Multi() {
		needs = append(needs, "chainMultiTarget")
	}
	if d.UDP() {
		if d.Protocol == "quic" {
			needs = append(needs, "quicUdpProbe")
		} else {
			needs = append(needs, "udpStunProbe")
		}
		if d.Mode == "udp_echo" {
			needs = append(needs, "udpEchoProbe", "udpEchoAuth")
		}
	}
	if d.NFT {
		needs = append(needs, "nftProbeV1")
	}
	if id != d.Entry {
		needs = append(needs, "localAck")
	}
	if d.Protocol == "udp" && !d.UDP() {
		needs = append(needs, "segment_tcp")
	}
	if slices.Contains(d.Groups[len(d.Groups)-1].NodeIDs, id) {
		needs = append(needs, "targetProbe")
		if d.UDP() {
			needs = append(needs, "segment_udp")
		} else {
			needs = append(needs, "segment_tcp")
		}
	}
	return needs
}
func (a *App) checkMembers(ctx context.Context, q store.Queryer, d route.Definition) error {
	if tx, ok := q.(*sql.Tx); ok && d.UDP() && d.Protocol != "quic" {
		// Do not stage an old probe key after a concurrent rotation.
		entry, err := store.One(ctx, tx, "SELECT secret FROM node WHERE id=? LOCK IN SHARE MODE", d.Entry)
		if err != nil {
			return err
		}
		if entry.S("secret") != d.Nodes[d.Entry].S("secret") {
			return store.ErrConflict
		}
	}
	for _, id := range d.Members() {
		if a.managed {
			if err := replacementGuard(ctx, q, id); err != nil {
				return err
			}
		}
		info, ok := a.info(id)
		if !ok || !info.Active {
			return reject("节点「%s」离线", d.Name(id))
		}
		needs := probeFeatures(d, id)
		if !wire.Has(info.Hello.Features, needs...) {
			return reject("节点「%s」能力不完整，不能确认分段探测及转发配置", d.Name(id))
		}
		if e := forbid(ctx, q, "节点「"+d.Name(id)+"」仍有未确认的清理记录", `SELECT 1 FROM forward_operation o LEFT JOIN forward f ON f.id=o.forward_id WHERE f.id IS NULL AND ((old_entry=? AND remaining&7<>0) OR (old_exit=? AND remaining&8<>0) OR (new_entry=? AND remaining&112<>0) OR (new_exit=? AND remaining&128<>0))`, id, id, id, id); e != nil {
			return e
		}
	}
	return nil
}

func previousPorts(old Row, retire bool) map[int64][]Row {
	var existing struct {
		Retired map[int64][]Row `json:"retiredPorts"`
	}
	_ = wire.Decode([]byte(old.S("endpoint_ports_json")), &existing)
	out := map[int64][]Row{}
	now := millis()
	for id, rows := range existing.Retired {
		for _, r := range rows {
			if r.I("expiresAt") > now {
				out[id] = append(out[id], r)
			}
		}
	}
	if retire {
		used := occupied{}
		var m Row
		_ = wire.Decode([]byte(old.S("endpoint_ports_json")), &m)
		delete(m, "retiredPorts")
		used.endpoints(route.Encode(m))
		for id, ps := range used {
			for p := range ps {
				out[id] = append(out[id], Row{"port": p, "expiresAt": now + 60000})
			}
		}
	}
	return out
}
func prepareChain(ctx context.Context, q store.Queryer, d *route.Definition, old Row) (occupied, error) {
	u, e := ports(ctx, q, "chain", old.I("id"))
	if e != nil {
		return nil, e
	}
	n := d.Nodes[d.Entry]
	// Excluding the owner frees its old ingress for an in-place edit. It
	// must not make a live or recently retired relay an ingress candidate.
	previous := occupied{}
	previous.endpoints(old.S("endpoint_ports_json"))
	for p := range previous[d.Entry] {
		if old.I("in_node_id") != d.Entry || p != old.I("in_port") {
			u.add(d.Entry, p)
		}
	}
	if entry := old.I("in_node_id"); entry != d.Entry {
		u.add(entry, old.I("in_port"))
	}
	for p := range loops(n, -1, d.Rule.S("remote_addr")) {
		u.add(d.Entry, p)
	}
	for _, id := range d.Groups[len(d.Groups)-1].NodeIDs {
		for p := range loops(d.Nodes[id], id, d.Rule.S("remote_addr")) {
			u.add(id, p)
		}
	}
	port := int64(d.Port)
	if port == 0 && old.I("in_node_id") == d.Entry && !u[d.Entry][old.I("in_port")] {
		port = old.I("in_port")
	}
	if port == 0 {
		port = u.first(n)
	} else if u[d.Entry][port] {
		return nil, portConflict(ctx, q, "chain", old.I("id"), d.Entry, port, reject("入口端口已占用或会导致自环"))
	}
	if port == 0 || port < n.I("port_sta") || port > n.I("port_end") {
		return nil, reject("入口节点「%s」没有可用的指定端口", n.S("name"))
	}
	d.Port = int(port)
	d.Rule["in_port"] = port
	u.add(d.Entry, port)
	return u, nil
}
func allocateChain(d route.Definition, u occupied, retired map[int64][]Row) (route.Layout, error) {
	return allocateChainPorts(d, u, retired, nil)
}

func allocateChainPorts(d route.Definition, u occupied, retired map[int64][]Row, tcpProbes occupied) (route.Layout, error) {
	for id, rows := range retired {
		for _, r := range rows {
			u.add(id, r.I("port"))
		}
	}
	// An existing TCP probe may share its numeric port with a UDP
	// probe. Never assign that socket to a candidate business listener.
	next, echo := map[int64]int64{}, map[int64]int64{}
	l, e := route.Allocate(d, func(id int64, _ string, slot int) (int, error) {
		n := d.Nodes[id]
		cursor := next
		if slot < 0 && tcpProbes != nil {
			cursor = echo
		}
		for p := max(n.I("port_sta"), cursor[id]); p <= n.I("port_end"); p++ {
			if !u[id][p] && (slot < 0 || !tcpProbes[id][p]) {
				u.add(id, p)
				cursor[id] = p + 1
				return int(p), nil
			}
		}
		return 0, reject("节点「%s」可用端口不足，刚释放的候选端口保留 60 秒", n.S("name"))
	})
	if e == nil {
		m := l.PortData()
		if len(retired) > 0 {
			m["retiredPorts"] = retired
		}
		d.Rule["endpoint_ports_json"] = route.Encode(m)
		d.Rule["paths_json"] = route.Encode(l.Paths)
	}
	return l, e
}
func reserveChain(ctx context.Context, tx *sql.Tx, r Row, token string) error {
	id := r.I("id")
	u := occupied{}
	u.add(r.I("in_node_id"), r.I("in_port"))
	u.endpoints(r.S("endpoint_ports_json"))
	for node, ports := range u {
		for port := range ports {
			_, e := store.Insert(ctx, tx, "node_port_reservation", Row{"node_id": node, "port": port, "owner_kind": "chain", "owner_id": id, "phase": "GOST_PENDING", "reservation_id": token, "updated_at": millis()})
			if e != nil {
				if !store.Duplicate(e) {
					return e
				}
				ok, err := exists(ctx, tx, "SELECT 1 FROM node_port_reservation WHERE node_id=? AND port=? AND owner_kind='chain' AND owner_id=?", node, port, id)
				if err != nil {
					return err
				}
				if !ok {
					return reject("端口 %d 被其他规则占用", port)
				}
			}
		}
	}
	return nil
}
func chainResult(c *Call, id int64) Result {
	r, err := c.One("SELECT * FROM forward_chain WHERE id=?", id)
	if err != nil {
		return Failure(err)
	}
	return OK(r.View())
}
func chainLabel(id int64) string { return fmt.Sprint("fc_", id) }
