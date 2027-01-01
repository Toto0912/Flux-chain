package httpapi

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/route"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

type preflight struct {
	ticket   *domainTicket
	Eligible bool     `json:"eligible"`
	Engine   string   `json:"engine"`
	Reasons  []string `json:"reasons"`
	Codes    []string `json:"errorCodes"`
	Nodes    []Row    `json:"affectedNodes"`
	Business int      `json:"portCost"`
	Probes   int      `json:"probeCost"`
	Billing  string   `json:"billingBasis"`
	Risk     string   `json:"reconnectRisk"`
	Family   int      `json:"nftTargetFamily,omitempty"`
	Requires bool     `json:"requiresDomain"`
	Domain   bool     `json:"domainTargets"`
	targets  engine.Targets
	bindings map[int64]engine.Binding
	live     map[int64]capability
}

func newCheck(kind string) *preflight {
	p := &preflight{Engine: "nftables", Eligible: true, Reasons: []string{}, Codes: []string{}, Nodes: []Row{}, Business: 1,
		Billing: "入口 IP 报文字节（含协议头）", Risk: "同端口切换引擎会短暂中断已有连接，TCP 与 UDP 将一并切换。",
		bindings: map[int64]engine.Binding{}, live: map[int64]capability{}}
	if kind == "chain" {
		p.Billing = "仅在入口按协议与方向统计链路流量"
		p.Risk = "同端口切换引擎可能短暂中断，原有 TCP 连接需要重连。"
	}
	return p
}
func (p *preflight) deny(code, msg string) *preflight {
	p.Eligible = false
	if !slices.Contains(p.Codes, code) {
		p.Codes = append(p.Codes, code)
	}
	if !slices.Contains(p.Reasons, msg) {
		p.Reasons = append(p.Reasons, msg)
	}
	return p
}
func (p *preflight) err() error {
	if p.Eligible {
		return nil
	}
	return reject("%s", strings.Join(p.Reasons, "，"))
}
func (p *preflight) parse(list []string, family int, echo bool) bool {
	t, e := engine.Parse(list, family)
	if e != nil {
		code, _, _ := strings.Cut(e.Error(), ":")
		p.deny(code, e.Error())
		return false
	}
	p.Requires = p.Requires || t.Domain
	if !echo {
		p.targets = t
		p.Family = t.Family
		p.Domain = t.Domain
	}
	return true
}
func (p *preflight) node(a *App, node Row, role, strategy string, biz, probe int, private bool) {
	id := node.I("id")
	detail := Row{"role": role, "nodeName": node.S("name"), "portCost": biz, "probeCost": probe, "ready": false}
	if !private {
		detail["nodeId"] = id
		if role == "forward" {
			detail["listenIp"] = node.S("server_ip")
		}
	}
	p.Nodes = append(p.Nodes, detail)
	block := func(code, reason string) {
		detail["errorCode"] = code
		detail["reason"] = reason
		p.deny(code, reason)
	}
	reason := func(text string) { block("NODE_NOT_READY", "节点「"+node.S("name")+"」"+text) }
	info, online := a.info(id)
	c, known := a.live(id)
	switch {
	case node.S("nft_admin_state") == "DRAINING":
		reason("正在排空，暂停新部署")
	case !node.Bool("nft_enabled"):
		reason("未开启 nftables")
	case !online || !info.Active:
		reason("当前离线")
	case !wire.Has(info.Hello.Features, "nftPlanV2", "nftUsageV1", "nftCapV1", "nftLeaseV2", "protocolStateV1"):
		reason("缺少当前转发、计量或租约能力")
	case p.Requires && (role == "exit" || role == "forward") && !wire.Has(info.Hello.Features, "nftDomainV1"):
		reason("缺少域名转发能力")
	case !known || !c.ActiveVerified || c.SessionID != info.ID || c.BootID == "" || c.InstanceID == "" || c.NetNS == "":
		reason("尚无当前会话的有效能力验证，请复检")
	case !c.supports(int64(p.Family), strategy):
		reason(fmt.Sprintf("的 IPv%d 内核转发、NAT 或负载策略能力不足", p.Family))
	case a.operations.busy(fmt.Sprint("node/", id)) || !confirmed(c.ProtocolState, mask(node), nil):
		reason("协议设置与节点实际状态待核对")
	case mask(node) != 0 && !c.Features.ProtocolReady(p.Family):
		reason("当前地址族缺少协议屏蔽支持")
	default:
		if role != "forward" {
			if p.Family != engine.Family(node.S("server_ip")) {
				block("FAMILY_MISMATCH", "节点「"+node.S("name")+"」的转发 IP 地址族不匹配")
				return
			}
			bind, e := binding(node, c.LocalAddresses, role == "exit")
			if e != nil {
				block("CHAIN_ADDRESS_CONFLICT", e.Error())
				return
			}
			p.bindings[id] = bind
			detail["listenIp"] = bind.Listen
		}
		detail["ready"] = true
		p.live[id] = c
	}
}

// Every operation must compare the captured view with fresh node identity
// and addresses after acquiring the owner claim, and again before ingress.
func (p *preflight) current(a *App) bool {
	if !p.Eligible || len(p.live) == 0 {
		return false
	}
	for id, was := range p.live {
		now, ok := a.live(id)
		if !ok || !now.ActiveVerified || now.SessionID != was.SessionID || now.InstanceID != was.InstanceID || now.BootID != was.BootID || now.NetNS != was.NetNS ||
			!slices.Equal(now.LocalAddresses, was.LocalAddresses) || now.ProtocolState.Revision != was.ProtocolState.Revision ||
			now.ProtocolState.Mask != was.ProtocolState.Mask || now.ProtocolState.Status != "applied" || now.Features != was.Features {
			return false
		}
	}
	return true
}

func (a *App) forwardCheck(s forwardSpec) *preflight {
	p := newCheck("forward")
	if err := s.checkTargets(); err != nil {
		return p.deny("POLICY_CONFLICT", err.Error())
	}
	f, t := s.Rule, s.Tunnel
	if !allowed(s, millis()) {
		return p.deny("POLICY_CONFLICT", "当前账号或隧道授权不可用")
	}
	if s.Grant.I("speed_id") > 0 {
		return p.deny("POLICY_CONFLICT", "当前授权已绑定限速规则，请使用 GOST")
	}
	if t.I("type") != 1 {
		return p.deny("POLICY_CONFLICT", "仅普通端口转发支持 nftables，双端隧道请使用 GOST")
	}
	if input(f, "interface_name") != "" || input(t, "interface_name") != "" {
		return p.deny("POLICY_CONFLICT", "已指定出站网卡，请使用 GOST")
	}
	if !slices.Contains([]string{"fifo", "round", "rand", "latency"}, f.S("strategy")) {
		return p.deny("INVALID_PLAN", "nftables 不支持该负载策略")
	}
	allowedFamilies := families(t)
	family := int(f.I("nft_target_family"))
	if len(allowedFamilies) == 0 {
		return p.deny("FAMILY_MISMATCH", "TCP 与 UDP 监听地址不兼容")
	}
	if family == 0 && len(allowedFamilies) == 1 {
		family = int(allowedFamilies[0])
	}
	if !p.parse(strings.Split(f.S("remote_addr"), ","), family, false) {
		return p
	}
	if !slices.Contains(allowedFamilies, int64(p.Family)) {
		return p.deny("FAMILY_MISMATCH", "目标与隧道监听地址族不兼容")
	}
	h := readHealth(f)
	if h.Enabled && h.UDPMode == "echo" {
		for _, target := range strings.Split(f.S("remote_addr"), ",") {
			if echo := h.Targets[target]; echo != "" && !p.parse([]string{echo}, p.Family, true) {
				return p
			}
		}
	}
	p.node(a, s.Entry, "forward", f.S("strategy"), 1, 0, s.Owner.I("role_id") != 0)
	return p
}
func (p *preflight) ordinary(s forwardSpec, key string) engine.Ordinary {
	f := s.Rule
	tcp, _ := listenIP(s.Tunnel.S("tcp_listen_addr"), int64(p.Family))
	udp, _ := listenIP(s.Tunnel.S("udp_listen_addr"), int64(p.Family))
	obj := engine.Ordinary{TargetPolicy: s.targetPolicy(), ID: f.I("id"), Node: s.Entry.I("id"), Port: int(f.I("in_port")), Name: serviceName(f, s.Grant), Strategy: f.S("strategy"), TCP: tcp, UDP: udp, Targets: p.targets}
	if f.S("probe_mode") == "udp_echo" {
		obj.Echo = int(f.I("udp_echo_port"))
		if obj.Echo == 0 {
			obj.Echo = 19302
		}
	}
	if len(p.targets.Items) > 1 {
		obj.Health = readHealth(f).node(strings.Split(f.S("remote_addr"), ","), key)
	}
	return obj
}
func (a *App) chainCheck(d route.Definition) *preflight {
	p := newCheck("chain")
	business, probes, err := engine.Costs(d)
	if err != nil {
		code := "INSUFFICIENT_PORTS"
		if d.Protocol != "udp" {
			code = "POLICY_CONFLICT"
		}
		return p.deny(code, err.Error())
	}
	p.Business = business
	p.Probes = probes
	fam := engine.Family(d.Host(d.Entry))
	if fam == 0 {
		return p.deny("INVALID_PLAN", "入口缺少有效转发 IP")
	}
	if !p.parse(d.Targets, fam, false) {
		return p
	}
	p.node(a, d.Nodes[d.Entry], "entry", d.Strategy, 1, 0, false)
	cost := (business - 1) / probes
	suffix := probes
	for j, h := range d.Groups {
		role := "relay"
		if j == len(d.Groups)-1 {
			role = "exit"
		}
		n := 1
		for _, down := range d.Groups[j+1:] {
			n *= len(down.NodeIDs)
		}
		suffix -= n * len(h.NodeIDs)
		for _, id := range h.NodeIDs {
			p.node(a, d.Nodes[id], role, d.Strategy, cost*n, n, false)
		}
	}
	if suffix != 0 {
		return p.deny("INVALID_PLAN", "链路端点数量不匹配")
	}
	return p
}
func (p *preflight) compiler(l route.Layout, key string) engine.Chain {
	return engine.Chain{Layout: l, Targets: p.targets, Bindings: p.bindings, EchoKey: key}
}

func exclusion(c *Call) (int64, error) {
	if len(c.Query["excludeId"]) == 0 {
		return 0, nil
	}
	id, e := strconv.ParseInt(c.Query["excludeId"][0], 10, 64)
	if e != nil || id <= 0 || len(c.Query["excludeId"]) != 1 {
		return 0, reject("排除的规则无效")
	}
	return id, nil
}
func preflightForward(c *Call) Result {
	p := newCheck("forward")
	id, e := exclusion(c)
	if e != nil {
		return Failure(e)
	}
	user := c.Actor.ID
	var old Row
	if id > 0 {
		old, e = c.owned("forward", id)
		if e != nil {
			return Reply(403, "无法核实所属转发", nil)
		}
		user = old.I("user_id")
	}
	b := c.Body.Copy()
	b["name"] = "预检"
	b["forwardEngine"] = "nftables"
	if b.S("inPort") == "" {
		delete(b, "inPort")
	}
	f, e := forwardInput(b, old)
	if e != nil {
		return OK(p.deny("INVALID_PLAN", Failure(e).Msg))
	}
	f["id"] = id
	f["user_id"] = user
	s, e := loadSpec(c.Ctx, c.DB, f, nil, false)
	if e != nil {
		return OK(p.deny("POLICY_CONFLICT", "无法核实账号或隧道授权"))
	}
	p = c.forwardCheck(s)
	if !p.Eligible {
		return OK(p)
	}
	if e = c.preconditions(c.Ctx, c.DB, s, old, "preview"); e != nil {
		return OK(p.deny("POLICY_CONFLICT", Failure(e).Msg))
	}
	if e = s.allocate(c.Ctx, c.DB, old); e != nil {
		return OK(p.deny("PORT_IN_USE", Failure(e).Msg))
	}
	return OK(p)
}
func preflightChain(c *Call) Result {
	p := newCheck("chain")
	id, e := exclusion(c)
	if e != nil {
		return Failure(e)
	}
	var old Row
	if id > 0 {
		old, e = c.chain(c.Ctx, id)
		if e != nil {
			return Failure(e)
		}
	}
	b := c.Body.Copy()
	b["name"] = "预检"
	b["chainEngine"] = "nftables"
	f, e := chainInput(b, old)
	if e != nil {
		return OK(p.deny("INVALID_PLAN", Failure(e).Msg))
	}
	f["id"] = id
	d, e := definition(c.Ctx, c.DB, f)
	if e != nil {
		return OK(p.deny("INVALID_PLAN", Failure(e).Msg))
	}
	p = c.chainCheck(d)
	if p.Eligible {
		if e = c.checkMembers(c.Ctx, c.DB, d); e != nil {
			return OK(p.deny("NODE_NOT_READY", Failure(e).Msg))
		}
		u, e := prepareChain(c.Ctx, c.DB, &d, old)
		if e != nil {
			return OK(p.deny("PORT_IN_USE", Failure(e).Msg))
		}
		if _, e = allocateChain(d, u, previousPorts(old, old != nil && !sameChain(old, f))); e != nil {
			return OK(p.deny("INSUFFICIENT_PORTS", Failure(e).Msg))
		}
	}
	return OK(p)
}
func (a *App) nftRoutes() {
	a.listEngine = a.engineList
	a.route("GET", "engine-operation/status", Signed, operationStatus)
	a.route("POST", "engine-operation/retry", Signed, operationChange("retry"))
	a.route("POST", "engine-operation/rollback", Signed, operationChange("rollback"))
	a.route("POST", "engine-operation/domain-status", Signed, domainStatus)
	a.runtime = a.syncGuards
	a.nftChange = a.registerForward

	a.nftProbe = a.configureProbe
	a.nftSwitch = a.choosePath
	a.inspectNFT = a.nftInventory
	a.nftChain = a.registerChain
	a.pendingNFT = a.pendingForwardEngine
	a.nftChainRecovery = a.pendingChainEngine
	a.route("POST", "forward/preflight", Signed, preflightForward)
	a.route("POST", "forward-chain/preflight", Admin, preflightChain)
}
