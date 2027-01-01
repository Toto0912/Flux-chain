package httpapi

import "github.com/Toto0912/Flux-chain/shared/protocol/outbound"

import (
	"context"
	"fmt"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
	"math"
	"net"
	"strconv"
	"strings"
	"time"
)

func (c *Call) probeSpec() (forwardSpec, error) {
	r, e := c.owned("forward", c.Body.I("forwardId"))
	if e != nil {
		return forwardSpec{}, e
	}
	s, e := loadSpec(c.Ctx, c.DB, r, nil, false)
	if e == nil {
		e = s.checkTargets()
	}
	if e == nil && !allowed(s, millis()) {
		return s, reject("授权已失效或额度不足")
	}
	return s, e
}
func forwardHealth(c *Call) Result {
	s, e := c.probeSpec()
	if e != nil {
		return Failure(e)
	}
	if s.Rule.S("target_health_config") == "" {
		return Fail("未开启目标健康检查")
	}
	if s.Rule.I("status") != 1 {
		return Fail("请在规则运行时查询探测状态")
	}
	names := []string{s.name() + "_tcp", s.name() + "_udp"}
	if s.dual() {
		names = []string{s.name() + "_tls"}
	}
	var states map[string]gost.HealthSnapshot
	if e = c.call(c.Ctx, s.Exit.I("id"), "ForwardTargetHealthStatus", wire.TargetHealthRequest{Services: names, LargeResponse: true}, &states); e != nil {
		return Fail(explain(e))
	}
	if !c.Admin() {
		for _, v := range states {
			for i := range v.Targets {
				v.Targets[i].Error = memberHealthError(v.Targets[i].Error)
			}
			if v.Egress != nil {
				v.Egress.Error = memberHealthError(v.Egress.Error)
			}
		}
	}
	return OK(Row{"nodeName": s.Exit.S("name"), "protocols": states})
}
func probeRow(n Row, host string, port int, desc string) Row {
	return Row{"nodeId": n.I("id"), "nodeName": n.S("name"), "targetIp": host, "targetPort": port, "description": desc, "timestamp": millis(), "success": false, "message": "未取得有效的探测结果"}
}
func (a *App) tcpProbe(ctx context.Context, r Row, policy *outbound.Policy) {
	var reply wire.TcpPingResponse
	e := a.call(ctx, r.I("nodeId"), "TcpPing", wire.TcpPingRequest{TargetPolicy: policy, IP: r.S("targetIp"), Port: int(r.I("targetPort")), Count: 2, Timeout: 3000}, &reply)
	if e != nil {
		r["message"] = explain(e)
		return
	}
	if reply.Inconclusive {
		return
	}
	r["packetLoss"] = reply.PacketLoss
	if reply.Success {
		r["success"] = true
		r["averageTime"] = reply.AverageTime
		r["message"] = "TCP 连接成功"
	} else {
		r["message"] = "目标未响应"
	}
}
func (a *App) udpProbe(ctx context.Context, r Row, s forwardSpec, link bool) {
	req := wire.ForwardUDPRequest{Timeout: 3000}
	if link {
		if s.Rule.I("status") != 1 {
			r["message"] = "隧道需要处于运行中"
			return
		}
		var prep wire.ForwardUDPTicket
		if err := a.call(ctx, s.Exit.I("id"), "PrepareForwardUdpStun", wire.PrepareForwardUDPRequest{Service: s.name() + "_tls", LinkOnly: true}, &prep); err != nil || prep.Token == "" {
			r["message"] = "出口节点未确认链路探测"
			return
		}
		req.Token = prep.Token
		req.Chain = s.name() + "_chains"
		req.LinkOnly = true
	} else {
		req.TargetPolicy = s.targetPolicy()
		if nic := s.Rule.S("interface_name"); nic != "" {
			req.Interface = nic
		}
		if s.Rule.S("probe_mode") == "udp_echo" {
			req.Mode = "udp_echo"
			req.Target = net.JoinHostPort(r.S("targetIp"), r.S("targetPort"))
			req.UDPEchoKey = a.Auth.Keys.EchoKey()
		}
	}
	var ack wire.ForwardUDPReply
	if e := a.call(ctx, r.I("nodeId"), "ForwardUdpStun", req, &ack); e != nil {
		r["message"] = explain(e)
		return
	}
	latency := ack.LatencyMS
	if link {
		latency = ack.LinkLatencyMS
	}
	if latency != nil && *latency >= 0 && !math.IsInf(*latency, 0) {
		r["success"] = true
		r["latencyMs"] = *latency
		r["message"] = "UDP 探测成功"
	} else {
		r["message"] = "未收到有效的 UDP 回包"
	}
}
func slots(targets []string, host string, port int, echo bool) []string {
	key, _ := hostKey(host)
	var ids []string
	for i, t := range targets {
		h, p, e := net.SplitHostPort(strings.TrimSpace(t))
		if e != nil {
			continue
		}
		if k, _ := hostKey(h); k == key && (echo || p == strconv.Itoa(port)) {
			ids = append(ids, fmt.Sprint("T", i+1))
		}
	}
	return ids
}
func (a *App) installedProbe(ctx context.Context, f, r Row, echo bool) {
	info, ok := a.info(r.I("nodeId"))
	if !ok || !info.Active || f.I("status") != 1 {
		return
	}
	q := nft.DomainQuery{Schema: 2, Owner: nft.OwnerRef{Kind: "forward", ID: f.I("id")}, NodeID: info.NodeID, SessionID: info.ID, PolicyEpoch: f.I("policy_epoch"), Revision: f.I("confirmed_rev")}
	host, port := r.S("targetIp"), int(r.I("targetPort"))
	req := nft.DiagnosticRequest{DomainQuery: q, Host: host, Port: port, TimeoutMs: 3000,
		Target: nft.ProbeTarget{Owner: q.Owner, PolicyEpoch: q.PolicyEpoch, Revision: q.Revision, Family: int(f.I("nft_target_family")), Echo: echo, IDs: slots(strings.Split(f.S("remote_addr"), ","), host, port, echo)}}
	if echo {
		req.EchoKey = a.Auth.Keys.EchoKey()
	}
	var data nft.DiagnosticReply
	if a.rpc(ctx, q.NodeID, q.SessionID, "NftDiagnoseTarget", req, &data) != nil || !a.current(q.NodeID, q.SessionID) || data.AddressVersion == 0 {
		return
	}
	if !data.Success {
		r["message"] = "当前转发目标未响应"
		r["packetLoss"] = 100
		return
	}
	r["message"] = "当前转发目标探测成功"
	r["success"] = true
	r["packetLoss"] = data.PacketLoss
	if data.LatencyMS != nil {
		r["latencyMs"] = *data.LatencyMS
	}
	if data.AverageTime != nil {
		r["averageTime"] = *data.AverageTime
	}
}
func diagnoseForward(c *Call) Result {
	if !c.Admin() {
		uid := c.Actor.ID
		key := fmt.Sprint("diagnose/", uid)
		if !c.operations.claim(key) {
			return Fail("已有诊断正在进行")
		}
		defer c.operations.release(key)
		if last, ok := c.cooldowns.Load(uid); ok && time.Since(last.(time.Time)) < 5*time.Second {
			return Fail("请在上次诊断完成 5 秒后重试")
		}
		cooldowns := &c.cooldowns
		defer func() {
			t := time.Now()
			cooldowns.Store(uid, t)
			time.AfterFunc(5*time.Second, func() { cooldowns.CompareAndDelete(uid, t) })
		}()
	}
	s, e := c.probeSpec()
	if e != nil {
		return Failure(e)
	}
	f := s.Rule
	mode := f.S("probe_mode")
	ctx, cancel := context.WithTimeout(c.Ctx, 20*time.Second)
	defer cancel()
	kind, source := "端口转发", "入口"
	var rows []Row
	if s.dual() {
		kind, source = "隧道转发", "出口"
		r := probeRow(s.Entry, s.Exit.S("server_ip"), int(f.I("out_port")), "入口 → 出口")
		if mode == "tcp" {
			c.tcpProbe(ctx, r, nil)
		} else {
			c.udpProbe(ctx, r, s, true)
		}
		rows = append(rows, r)
	}
	targets := strings.Split(f.S("remote_addr"), ",")
	if mode == "udp_stun" {
		targets = []string{"stun.l.google.com:19302"}
	}
	seen := map[string]bool{}
	truncated := false
	for _, target := range targets {
		if ctx.Err() != nil {
			truncated = true
			break
		}
		host, p, e := net.SplitHostPort(strings.TrimSpace(target))
		if e != nil {
			return Fail("无法解析目标地址")
		}
		port, _ := strconv.Atoi(p)
		desc := source + " → 目标"
		switch mode {
		case "udp_stun":
			desc = source + " → Google STUN"
		case "udp_echo":
			key, _ := hostKey(host)
			if seen[key] {
				continue
			}
			seen[key] = true
			desc += "（UDP 回显）"
			port = int(f.I("udp_echo_port"))
		}
		r := probeRow(s.Exit, host, port, desc)
		switch {
		case mode != "udp_stun" && f.S("effective_engine") == "nftables" && f.I("nft_target_family") != 0:
			c.installedProbe(ctx, f, r, mode == "udp_echo")
		case mode == "tcp":
			c.tcpProbe(ctx, r, s.targetPolicy())
		default:
			c.udpProbe(ctx, r, s, false)
		}
		rows = append(rows, r)
	}
	if !c.Admin() {
		memberProbe(rows, s.dual())
	}
	report := Row{"forwardId": f.I("id"), "forwardName": f.S("name"), "tunnelType": kind, "probeMode": mode, "results": rows, "timestamp": millis()}
	if truncated || ctx.Err() != nil {
		report["truncated"] = true
		report["warningMessage"] = "本轮诊断已超时，部分目标尚未探测"
	}
	return OK(report)
}
