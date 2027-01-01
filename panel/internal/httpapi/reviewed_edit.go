package httpapi

import (
	"strconv"
	"strings"

	"github.com/Toto0912/Flux-chain/panel/internal/route"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// Construct the proposal from the authoritative record on both preview and
// commit. The version and impact checks still protect the entire deployment.
// Only editor fields can enter the proposal; never merge list rows or journals.
func (c *Call) reviewedFields(current Row, labels map[string]string, extra ...string) (Row, Row, error) {
	edit, err := readEdit(c.Body, append([]string{"id", "expectedVersion", "preview", "impactStamp"}, extra...)...)
	if err != nil {
		return nil, nil, err
	}
	for key, v := range edit.changes {
		if v == nil && (key == "inPort" || key == "nftTargetFamily") {
			continue
		}
		// DECIMAL(…,1) may serialize as 1.0 while the browser submits 1.
		// Keep the original syntax check on the proposed multiplier.
		if key == "trafficRatio" && current.Has(key) {
			for _, part := range []Row{edit.original, edit.changes} {
				number, err := strconv.ParseFloat(part.S(key), 64)
				if err != nil || !ratioPattern.MatchString(part.S(key)) {
					return nil, nil, reject("流量倍率应为 0.1 至 100.0，最多一位小数")
				}
				part[key] = number
			}
		}
		switch current[key].(type) {
		case string:
			if _, ok := v.(string); !ok {
				return nil, nil, reject("编辑字段类型不正确")
			}
		case int64:
			if !validNumber(edit.changes, key, 0, 1<<53-1) {
				return nil, nil, reject("无效的数字")
			}
			edit.changes[key] = edit.changes.I(key)
		}
	}
	return edit.merge(current, labels)
}

var forwardLabels = map[string]string{
	"name": "转发名称", "tunnelId": "转发隧道", "inPort": "入口端口", "remoteAddr": "目标地址",
	"interfaceName": "出站网卡", "strategy": "负载策略", "probeMode": "探测方式", "udpEchoPort": "回显端口",
	"targetHealth": "目标健康检查", "forwardEngine": "转发引擎", "nftTargetFamily": "目标地址族",
}

func forwardEditor(f Row) Row {
	row := Row{"name": f.S("name"), "tunnelId": f.I("tunnel_id"), "inPort": f.I("in_port"),
		"remoteAddr": f.S("remote_addr"), "interfaceName": f.S("interface_name"), "strategy": f.S("strategy"),
		"probeMode": f.S("probe_mode"), "udpEchoPort": f.I("udp_echo_port"), "forwardEngine": f.S("forward_engine"),
		"nftTargetFamily": f["nft_target_family"], "targetHealth": Row{"enabled": false}}
	// Use the same, normalized health settings as the list. A broken
	// historical definition requires the user to explicitly replace it.
	h := f.Copy()
	presentHealth(h)
	if h.Bool("target_health_invalid") {
		row["targetHealth"] = nil
	} else if h.Has("target_health") {
		var health Row
		if wire.Convert(h["target_health"], &health) == nil {
			row["targetHealth"] = health
		}
	}
	return row
}

func (c *Call) forwardProposal(old Row) (Row, error) {
	if old == nil {
		return forwardInput(c.Body, nil)
	}
	current := forwardEditor(old)
	if c.Body.Has("redeploy") {
		if old.I("status") != -1 || c.Body["redeploy"] != true || c.Body.I("expectedStatus") != -1 {
			return nil, reject("仅可重新部署异常规则")
		}
	}
	next, delta, err := c.reviewedFields(current, forwardLabels, "expectedStatus", "handoffStamp", "redeploy")
	if err != nil {
		return nil, err
	}
	if c.Body.Has("redeploy") && len(delta) != 0 {
		return nil, reject("修复指令不能附带配置修改")
	}
	if !delta.Has("targetHealth") {
		// health() preserves the stored representation, handles a reduction
		// to one target and fails closed for an invalid historical value.
		delete(next, "targetHealth")
	} else if delta["targetHealth"] == nil {
		return nil, reject("请明确启用或关闭目标健康检查")
	}
	return forwardInput(next, old)
}

var chainLabels = map[string]string{
	"name": "转发链名称", "inNodeId": "入口节点", "inPort": "入口端口", "hops": "候选节点",
	"remoteAddr": "目标地址", "strategy": "负载策略", "protocol": "链路协议", "chainEngine": "转发引擎",
	"probeMode": "探测方式", "udpEchoPort": "回显端口", "probeIntervalMs": "探测间隔",
	"probeTimeoutMs": "探测超时", "switchThresholdMs": "切换阈值",
}

func chainEditor(old Row) Row {
	return Row{"name": old.S("name"), "inNodeId": old.I("in_node_id"), "inPort": old.I("in_port"),
		"remoteAddr": strings.Join(route.Targets(old), ","), "strategy": old.S("strategy"),
		"protocol": old.S("protocol"), "chainEngine": old.S("chain_engine"), "probeMode": old.S("probe_mode"),
		"udpEchoPort": old.I("udp_echo_port"), "probeIntervalMs": old.I("probe_interval_ms"),
		"probeTimeoutMs": old.I("probe_timeout_ms"), "switchThresholdMs": old.I("switch_threshold_ms"),
		"hops": hops(old)}
}

func (c *Call) chainProposal(old Row) (Row, error) {
	if old == nil {
		return chainInput(c.Body, nil)
	}
	next, _, err := c.reviewedFields(chainEditor(old), chainLabels)
	if err != nil {
		return nil, err
	}
	return chainInput(next, old)
}

var tunnelLabels = map[string]string{
	"name": "隧道名称", "flow": "流量计算类型", "trafficRatio": "流量倍率",
	"tcpListenAddr": "TCP 监听地址", "udpListenAddr": "UDP 监听地址", "protocol": "隧道协议", "interfaceName": "出站网卡",
}

func tunnelEditor(t Row) Row {
	ratio, _ := strconv.ParseFloat(t.S("traffic_ratio"), 64)
	return Row{"name": t.S("name"), "flow": t.I("flow"), "trafficRatio": ratio, "tcpListenAddr": t.S("tcp_listen_addr"),
		"udpListenAddr": t.S("udp_listen_addr"), "protocol": t.S("protocol"), "interfaceName": t.S("interface_name")}
}
