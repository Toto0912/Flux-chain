package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/netip"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
)

var labelPattern = regexp.MustCompile(`^[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?$`)

func domainName(name string) bool {
	s := strings.TrimSuffix(name, ".")
	if len(s) > 253 || strings.Trim(s, "0123456789.") == "" {
		return false
	}
	for _, part := range strings.Split(s, ".") {
		if !labelPattern.MatchString(part) {
			return false
		}
	}
	return true
}
func destination(value string) (string, error) {
	bad := reject("目标地址格式无效，请使用域名、IPv4 或带方括号的 IPv6 和十进制端口")
	value = strings.TrimSpace(value)
	h, p, err := net.SplitHostPort(value)
	if err != nil || h == "" || len(p) > 5 || len(p) < 1 || strings.Trim(p, "0123456789") != "" {
		return "", bad
	}
	port, _ := strconv.Atoi(p)
	if port <= 0 || port > 65535 {
		return "", bad
	}
	if ip, e := netip.ParseAddr(h); e == nil {
		if ip.Zone() != "" || ip.Is6() != strings.HasPrefix(value, "[") {
			return "", bad
		}
	} else if !domainName(h) || strings.HasPrefix(value, "[") {
		return "", bad
	}
	return net.JoinHostPort(h, strconv.Itoa(port)), nil
}
func destinations(value string, previous string) (string, error) {
	if (len(value) > 20480 || strings.Count(value, ",") >= 8) && value != previous {
		return "", reject("每条转发最多允许 8 个目标地址")
	}
	parts := strings.Split(value, ",")
	for i, p := range parts {
		s, e := destination(p)
		if e != nil {
			return "", e
		}
		parts[i] = s
	}
	return strings.Join(parts, ","), nil
}
func hostKey(s string) (string, bool) {
	h := strings.ToLower(strings.TrimSuffix(strings.Trim(strings.TrimSpace(s), "[]"), "."))
	if ip, e := netip.ParseAddr(h); e == nil {
		ip = ip.Unmap()
		return ip.String(), ip.IsLoopback() || ip.IsUnspecified()
	}
	return h, h == "localhost"
}
func loops(node Row, tid int64, remote string, listen ...string) map[int64]bool {
	addresses := map[string]bool{}
	for _, v := range append(listen, node.S("ip"), node.S("server_ip")) {
		for _, s := range strings.FieldsFunc(v, func(r rune) bool { return r == ',' || unicode.IsSpace(r) }) {
			h, local := hostKey(s)
			if h != "" && !local {
				addresses[h] = true
			}
		}
	}
	skip := map[int64]bool{}
	for _, addr := range strings.Split(remote, ",") {
		host, port, e := net.SplitHostPort(strings.TrimSpace(addr))
		if e != nil {
			continue
		}
		h, alias := hostKey(host)
		if addresses[h] || alias && node.I("id") == tid {
			skip[store.Int(port)] = true
		}
	}
	return skip
}

type healthOptions struct {
	Enabled     bool              `json:"enabled"`
	TCP         bool              `json:"tcp"`
	UDPMode     string            `json:"udpMode"`
	UDPEchoPort int               `json:"udpEchoPort,omitempty"`
	Targets     map[string]string `json:"udpTargets"`
	Interval    int               `json:"intervalSeconds"`
	Timeout     int               `json:"timeoutSeconds"`
	Threshold   int               `json:"switchThresholdMs"`
}

func readHealth(f Row) healthOptions {
	var o healthOptions
	if f.S("target_health_config") != "" {
		_ = wire.Decode([]byte(f.S("target_health_config")), &o)
	}
	return o
}
func storedHealth(row Row) (healthOptions, error) {
	var current *healthOptions
	raw := row.S("target_health_config")
	if raw == "" {
		return healthOptions{}, nil
	}
	if wire.Decode([]byte(raw), &current) != nil || current == nil || !current.Enabled {
		return healthOptions{}, reject("已保存的目标健康检查配置无效，请重新设置")
	}
	return *current, nil
}

// Internal storage is JSON, while both clients expect an object. Invalid
// historical data is actionable on one rule and must not break other rows.
func presentHealth(row Row) {
	o, err := storedHealth(row)
	delete(row, "target_health_config")
	if err == nil && o.Enabled {
		_, err = o.normalize(strings.Split(row.S("remote_addr"), ","), row.S("strategy"))
	}
	if err != nil || (!o.Enabled && row.S("strategy") == "latency") {
		row["target_health_invalid"] = true
	} else if o.Enabled {
		row["target_health"] = o
	}
}

func health(b, old Row, targets []string, strategy string) (any, error) {
	previous, err := storedHealth(old)
	o := previous
	if b["targetHealth"] == nil {
		if err != nil {
			return nil, err
		}
		if len(targets) == 1 && len(strings.Split(old.S("remote_addr"), ",")) > 1 {
			o = healthOptions{}
		}
	} else {
		var v Row
		if wire.Convert(b["targetHealth"], &v) != nil {
			return nil, reject("目标健康配置无效")
		}
		if _, enabled := v["enabled"].(bool); !enabled {
			return nil, reject("请明确启用或关闭目标健康检查")
		}
		o = healthOptions{TCP: true, UDPMode: "off", Interval: 300, Timeout: 3, Threshold: 1000}
		if wire.Convert(v, &o) != nil {
			return nil, reject("目标健康配置无效")
		}
	}
	value, err := o.normalize(targets, strategy)
	if err != nil || value == nil || !previous.Enabled {
		return value, err
	}
	// v1.9.9 used a different JSON field order. Do not create a deployment
	// or a meter generation when the only change was a display name.
	prev, e := previous.normalize(strings.Split(old.S("remote_addr"), ","), old.S("strategy"))
	if e == nil && prev == value {
		return old["target_health_config"], nil
	}
	return value, nil
}

func (o *healthOptions) normalize(targets []string, strategy string) (any, error) {
	if !o.Enabled {
		if strategy == "latency" {
			return nil, reject("最低延迟策略需要启用目标健康检查")
		}
		return nil, nil
	}
	seen := map[string]bool{}
	if len(targets) < 2 {
		return nil, reject("健康检查需要多个目标")
	}
	for _, target := range targets {
		if seen[target] {
			return nil, reject("健康检查目标不能重复")
		}
		seen[target] = true
	}
	if !slices.Contains([]string{"off", "echo", "echo_fixed", "stun"}, o.UDPMode) || !o.TCP && o.UDPMode == "off" {
		return nil, reject("请至少启用一种有效的探测方式")
	}
	if strategy != "latency" {
		o.Threshold = 1000
	}
	if o.Interval < 5 || o.Interval > 3600 || o.Timeout < 1 || o.Timeout > 5 || o.Threshold < 1 || o.Threshold > o.Timeout*1000 {
		return nil, reject("健康检查间隔、超时或切换阈值无效")
	}
	normalized := map[string]string{}
	if o.UDPMode == "echo" {
		for _, target := range targets {
			raw := strings.TrimSpace(o.Targets[target])
			if raw == "" {
				continue
			}
			s, e := destination(raw)
			if e != nil || len(s) > 320 {
				return nil, reject("UDP 探测地址无效")
			}
			normalized[target] = s
		}
	}
	o.Targets = normalized
	if o.UDPMode == "echo_fixed" {
		if o.UDPEchoPort == 0 {
			o.UDPEchoPort = 19302
		}
		if o.UDPEchoPort < 1 || o.UDPEchoPort > 65535 {
			return nil, reject("UDP 回显端口无效")
		}
	} else {
		o.UDPEchoPort = 0
	}
	raw, e := json.Marshal(o)
	return string(raw), e
}
func (o healthOptions) load(raw string) int {
	if !o.Enabled {
		return 0
	}
	targets := strings.Split(raw, ",")
	checks := 0
	if o.TCP {
		checks += len(targets)
	}
	switch o.UDPMode {
	case "stun":
		checks++
	case "echo":
		checks += len(targets)
	case "echo_fixed":
		hosts := map[string]bool{}
		for _, p := range targets {
			h, _, _ := net.SplitHostPort(p)
			hosts[h] = true
		}
		checks += len(hosts)
	}
	n := max(o.Interval, 1)
	return max(125, (checks*o.Timeout*1000+n-1)/n)
}
func healthCapacity(ctx context.Context, q store.Queryer, f, t, prev Row) error {
	requested := readHealth(f).load(f.S("remote_addr"))
	if requested == 0 {
		return nil
	}
	if prev.I("status") == 1 && prev.I("tunnel_id") == t.I("id") && readHealth(prev).load(prev.S("remote_addr")) >= requested {
		return nil
	}
	rows, e := store.Rows(ctx, q, `SELECT f.id,f.user_id,f.remote_addr,f.target_health_config FROM forward f JOIN tunnel t ON t.id=f.tunnel_id WHERE f.status<>0 AND f.id<>? AND IF(t.type=2,t.out_node_id,t.in_node_id)=? AND f.target_health_config IS NOT NULL
 UNION ALL SELECT f.id,f.user_id,o.new_targets,o.new_health FROM forward_operation o JOIN forward f ON f.id=o.forward_id JOIN tunnel t ON t.id=o.target_tunnel WHERE f.id<>? AND IF(t.type=2,t.out_node_id,t.in_node_id)=? AND o.new_health IS NOT NULL`, prev.I("id"), t.I("out_node_id"), prev.I("id"), t.I("out_node_id"))
	if e != nil {
		return e
	}
	used := map[int64]int{}
	owner, total := requested, requested
	for _, r := range rows {
		load := readHealth(r).load(r.S("remote_addr"))
		id := r.I("id")
		delta := max(0, load-used[id])
		used[id] += delta
		total += delta
		if f.I("user_id") == r.I("user_id") {
			owner += delta
		}
	}
	if owner > 6000 || total > 12000 {
		return reject("健康检查负载超过限制，请延长探测间隔或减少目标")
	}
	return nil
}
func (o healthOptions) node(targets []string, key string) *gost.ForwardTargetHealthConfig {
	if !o.Enabled {
		return nil
	}
	cfg := &gost.ForwardTargetHealthConfig{TCP: o.TCP, UDPMode: o.UDPMode, IntervalSeconds: o.Interval, TimeoutSeconds: o.Timeout, SwitchThresholdMs: o.Threshold}
	if o.UDPMode == "echo_fixed" {
		cfg.UDPEchoPort = o.UDPEchoPort
		cfg.UDPEchoKey = key
	}
	if o.UDPMode == "echo" {
		for _, p := range targets {
			cfg.UDPTargets = append(cfg.UDPTargets, o.Targets[p])
		}
	}
	return cfg
}

func forwardInput(b, old Row) (Row, error) {
	v := Row{}
	name := input(b, "name")
	if name == "" || len([]rune(name)) > 100 || b.I("tunnelId") <= 0 {
		return nil, reject("请检查规则名称和隧道")
	}
	v["name"] = name
	v["tunnel_id"] = b.I("tunnelId")
	remote, e := destinations(b.S("remoteAddr"), old.S("remote_addr"))
	if e != nil {
		return nil, e
	}
	v["remote_addr"] = remote
	for k, fallback := range map[string]string{"strategy": "fifo", "probe_mode": "tcp", "forward_engine": "gost", "interface_name": ""} {
		key := store.Camel(k)
		val := input(b, key)
		if b[key] == nil {
			val = old.S(k)
		}
		if val == "" {
			val = fallback
		}
		v[k] = nullString(val)
	}
	if !slices.Contains([]string{"fifo", "round", "rand", "hash", "latency"}, v.S("strategy")) || !slices.Contains([]string{"tcp", "udp_echo", "udp_stun"}, v.S("probe_mode")) || !slices.Contains([]string{"nftables", "gost"}, v.S("forward_engine")) {
		return nil, reject("无效的引擎、策略或探测模式")
	}
	if len(v.S("interface_name")) > 200 || strings.ContainsAny(v.S("interface_name"), "\r\n\x00") {
		return nil, reject("出站网卡无效")
	}
	if b["inPort"] != nil {
		if !validNumber(b, "inPort", 1, 65535) {
			return nil, reject("入口端口无效")
		}
		v["in_port"] = b.I("inPort")
	} else if v.I("tunnel_id") == old.I("tunnel_id") {
		v["in_port"] = old.I("in_port")
	}
	ep := int64(19302)
	if b["udpEchoPort"] != nil {
		ep = b.I("udpEchoPort")
	} else if b["probeMode"] == nil && old.I("udp_echo_port") > 0 {
		ep = old.I("udp_echo_port")
	}
	if ep < 1 || ep > 65535 {
		return nil, reject("UDP 回显端口无效")
	}
	v["udp_echo_port"] = ep
	v["target_health_config"], e = health(b, old, strings.Split(remote, ","), v.S("strategy"))
	if e != nil {
		return nil, e
	}
	v["nft_target_family"] = nil
	if v.S("forward_engine") == "nftables" {
		if b["nftTargetFamily"] != nil {
			if b.I("nftTargetFamily") != 4 && b.I("nftTargetFamily") != 6 {
				return nil, reject("请选择 IPv4 或 IPv6")
			}
			v["nft_target_family"] = b.I("nftTargetFamily")
		} else {
			for _, dst := range strings.Split(remote, ",") {
				host, _, _ := net.SplitHostPort(dst)
				if _, err := netip.ParseAddr(host); err != nil {
					v["nft_target_family"] = old["nft_target_family"]
					break
				}
			}
		}
	}
	return v, nil
}
func serviceName(f, g Row) string {
	return fmt.Sprintf("%d_%d_%d", f.I("id"), f.I("user_id"), g.I("id"))
}
