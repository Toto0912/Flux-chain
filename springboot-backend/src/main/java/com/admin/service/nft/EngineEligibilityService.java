package com.admin.service.nft;

import com.admin.common.utils.DisplayNames;
import com.alibaba.fastjson2.JSONObject;
import com.admin.common.dto.ForwardChainDto;
import com.admin.common.dto.ForwardDto;
import com.admin.common.dto.UserTunnelUpdateDto;
import com.admin.common.utils.WebSocketServer;
import com.admin.entity.*;
import com.admin.mapper.*;
import com.admin.service.NodePortUsageService;
import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import lombok.Data;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.net.InetAddress;
import java.util.*;

@Service
public class EngineEligibilityService {

    // Budget for the encrypted, Base64 encoded receipt and per-resource metadata.
    public static final int MAX_NODE_RECEIPT_ROWS = 256;
    public static final int MAX_NFT_CHAIN_PATHS = 256;
    public static final int MAX_NFT_CHAIN_SUFFIXES = 1024;
    public static final String BILLING_BASIS_NFT = "入口 IP 报文字节（含协议头）";
    public static final String BILLING_BASIS_GOST = "应用层读写字节（GOST）";

    @Data
    public static class NodeCheckDetail {
        private Long nodeId;
        private String nodeName;
        private String role;
        private boolean ready;
        private String listenIp;
        @com.fasterxml.jackson.annotation.JsonIgnore
        private String snatIp;
        private int portCost;
        private int probeCost;
        private String reason;
        private String errorCode;
    }

    @Data
    public static class PreflightResult {
        private boolean eligible;
        private String engine;
        private List<String> reasons = new ArrayList<>();
        private List<String> errorCodes = new ArrayList<>();
        private List<NodeCheckDetail> affectedNodes = new ArrayList<>();
        private int portCost;
        private int probeCost;
        private String billingBasis;
        private String reconnectRisk;
        private String planDigest;
        private Integer nftTargetFamily;
        private boolean requiresDomain;
        private boolean domainTargets;

        // A stale binding is permanent for this revision. An offline node or a
        // missing capability heartbeat is inconclusive and must not trigger cleanup.
        boolean conflictsWithBindings(JSONObject groups) {
            if (errorCodes.contains("CHAIN_ADDRESS_CONFLICT")) return true;
            return eligible && (affectedNodes.size() != groups.size() || affectedNodes.stream().anyMatch(d ->
                    !new ChainPlanCompiler.ChainBinding(d.getListenIp(), d.getSnatIp())
                            .matches(groups.getJSONArray(d.getNodeId().toString()))));
        }

        public void reject(String code, String reason) {
            this.eligible = false;
            if (code != null && !this.errorCodes.contains(code)) {
                this.errorCodes.add(code);
            }
            if (reason != null && !this.reasons.contains(reason)) {
                this.reasons.add(reason);
            }
        }
    }

    @Autowired(required = false)
    private NodeMapper nodeMapper;

    @Autowired private LeaseEligibility leaseEligibility;

    @Autowired(required = false)
    private TunnelMapper tunnelMapper;

    @Autowired(required = false)
    private UserTunnelMapper userTunnelMapper;

    @Autowired(required = false)
    private ForwardMapper forwardMapper;

    @Autowired(required = false)
    private ForwardChainMapper forwardChainMapper;

    @Autowired(required = false)
    private NodeNftCapabilityRegistry capabilityRegistry;

    @Autowired(required = false)
    private NodePortUsageService nodePortUsageService;

    @Autowired(required = false)
    private NodePortReservationService reservationService;

    @Autowired(required = false)
    private NftSchemaHealth schemaHealth;

    public PreflightResult preflightForward(ForwardDto dto, Integer userId, Integer roleId, Long excludeForwardId) {
        PreflightResult res = new PreflightResult();
        res.setEligible(true);
        res.setEngine("nftables");
        res.setBillingBasis(BILLING_BASIS_NFT);
        res.setPortCost(1);
        res.setProbeCost(0);
        res.setReconnectRisk("同端口切换引擎会短暂中断已有连接，TCP 与 UDP 将一并切换。");

        if (schemaHealth != null) {
            String schemaErr = schemaHealth.blockingReasonForForward();
            if (schemaErr != null) {
                res.reject("SCHEMA_NOT_READY", schemaErr);
                return res;
            }
        }
        if (dto == null || dto.getTunnelId() == null) {
            res.reject("INVALID_PLAN", "请先选择转发隧道");
            return res;
        }
        if (roleId == null || userId == null || (roleId != 0 && userTunnelMapper == null)) {
            res.reject("POLICY_CONFLICT", "无法核实所属账号的隧道授权");
            return res;
        }
        if (userTunnelMapper!=null) {
            var grantQuery = new QueryWrapper<UserTunnel>().eq("user_id",userId).eq("tunnel_id",dto.getTunnelId());
            if (userTunnelMapper.selectCount(grantQuery)>1) {
                res.reject("POLICY_CONFLICT","该隧道存在重复授权，请管理员核实");
                return res;
            }
            UserTunnel ut = userTunnelMapper.selectOne(grantQuery);
            if (ut!=null || roleId!=0) {
                if (ut == null || !Objects.equals(ut.getStatus(), 1)) {
                    res.reject("POLICY_CONFLICT", "当前用户缺少该隧道的有效授权");
                    return res;
                }
                if (ut.getSpeedId() != null) {
                    res.reject("POLICY_CONFLICT", "当前授权绑定了限速规则（speedId），暂不支持 nftables，需使用 GOST");
                }
            }
        }
        if (!res.isEligible()) return res;
        Tunnel tunnel = tunnelMapper != null ? tunnelMapper.selectById(dto.getTunnelId()) : null;
        if (tunnel == null || !Objects.equals(tunnel.getStatus(), 1)) {
            res.reject("INVALID_PLAN", "所选隧道不存在或已停用");
            return res;
        }
        if (!Objects.equals(tunnel.getType(), 1)) {
            res.reject("POLICY_CONFLICT", "仅普通端口转发（type=1）支持 nftables，隧道转发（type=2）请继续使用 GOST");
            return res;
        }
        if (hasText(dto.getInterfaceName()) || hasText(tunnel.getInterfaceName())) {
            res.reject("POLICY_CONFLICT", "指定出站网卡（interfaceName）的规则暂不支持 nftables，需使用 GOST");
            return res;
        }

        if (leaseEligibility != null && leaseEligibility.deadline(userId, dto.getTunnelId(), Long.MAX_VALUE)
                < System.currentTimeMillis() + 1000L) {
            res.reject("POLICY_CONFLICT", "所属账号或隧道授权已停用、过期或流量已用尽");
            return res;
        }
        if (dto.getRemoteAddr()!=null && (dto.getRemoteAddr().length()>65535 ||
                dto.getRemoteAddr().split("[,\\r\\n]+").length>256)) {
            res.reject("INVALID_PLAN","目标过多或地址列表过长");
            return res;
        }
        if (!ChainPlanCompiler.supportsStrategy(dto.getStrategy())) {
            res.reject("INVALID_PLAN","nftables 不支持该负载策略");
            return res;
        }

        int family;
        try {
            var targets = ChainPlanCompiler.forwardTargets(dto.getRemoteAddr(), tunnel, dto.getNftTargetFamily());
            family = targets.family();
            res.setNftTargetFamily(family);
            res.setDomainTargets(targets.hasDomain());
            res.setRequiresDomain(targets.hasDomain());
        } catch (IllegalArgumentException invalid) {
            rejectTargets(res, invalid);
            return res;
        }
        var health = dto.getTargetHealth();
        if (res.isEligible() && health != null && Boolean.TRUE.equals(health.getEnabled())
                && "echo".equals(health.getUdpMode()) && health.getUdpTargets() != null) {
            for (String target : com.admin.common.dto.ForwardTargetHealthConfig.targetList(dto.getRemoteAddr())) {
                String address = health.getUdpTargets().get(target);
                if (!hasText(address)) continue;
                try {
                    var echo = ChainPlanCompiler.parseTargets(address.trim(), family);
                    if (echo.items().size() != 1) throw new IllegalArgumentException();
                    if (echo.hasDomain()) res.setRequiresDomain(true);
                } catch (IllegalArgumentException invalid) {
                    if (invalid.getMessage() != null && invalid.getMessage().startsWith("FAMILY_MISMATCH"))
                        res.reject("FAMILY_MISMATCH", "UDP 回显地址须与目标 IPv" + family + " 地址族一致");
                    else res.reject("INVALID_PLAN", "UDP 回显地址须为允许的单个 IP 或域名及端口");
                    return res;
                }
            }
        }
        Node inNode = nodeMapper != null && tunnel.getInNodeId() != null ? nodeMapper.selectById(tunnel.getInNodeId()) : null;
        Map<Long,Set<Integer>> occupied = usedPorts(excludeForwardId, null);
        checkRequestedPort(inNode, dto.getInPort(), occupied, res);
        NodeCheckDetail detail = checkNodeForNft(inNode, "forward", family, dto.getStrategy(), 1, 0, occupied);
        requireDomain(res, detail, inNode);
        if (roleId!=0) {
            detail.setListenIp(null);
            detail.setNodeId(null);
        }
        res.getAffectedNodes().add(detail);
        if (!detail.isReady()) {
            res.reject("NODE_NOT_READY", detail.getReason());
        }
        return res;
    }

    public PreflightResult preflightChain(ForwardChainDto dto, Long excludeChainId) {
        PreflightResult res = new PreflightResult();
        res.setEligible(true);
        res.setEngine("nftables");
        res.setBillingBasis("仅在入口按协议与方向统计链路流量");
        res.setReconnectRisk("同端口切换引擎可能短暂中断，原有 TCP 连接需要重连。");

        if (schemaHealth != null) {
            String schemaErr = schemaHealth.blockingReasonForChain();
            if (schemaErr != null) {
                res.reject("SCHEMA_NOT_READY", schemaErr);
                return res;
            }
        }
        if (dto == null) {
            res.reject("INVALID_PLAN", "转发链参数不能为空");
            return res;
        }
        if (dto.getRemoteAddr()!=null && (dto.getRemoteAddr().length()>65535 ||
                dto.getRemoteAddr().split("[,\\r\\n]+").length>256)) {
            res.reject("INVALID_PLAN","目标过多或地址列表过长");
            return res;
        }
        if (!ChainPlanCompiler.supportsStrategy(dto.getStrategy())) {
            res.reject("INVALID_PLAN","nftables 不支持该负载策略");
            return res;
        }
        if (!"udp".equalsIgnoreCase(dto.getProtocol())) {
            res.reject("POLICY_CONFLICT", "全链路 nftables 仅支持「原生 UDP」协议链（含配套 TCP 业务）；TCP/TLS/QUIC 链继续使用 GOST");
            return res;
        }
        if (dto.getInNodeId() == null || dto.getHops() == null || dto.getHops().isEmpty()) {
            res.reject("INVALID_PLAN", "请至少选择入口节点与 1 跳出口/中继节点");
            return res;
        }

        // Compute candidate path count and suffix counts per hop
        long totalPaths = 1L;
        for (ForwardChainDto.Hop hop : dto.getHops()) {
            if (hop == null || hop.getNodeIds() == null || hop.getNodeIds().isEmpty()) {
                res.reject("INVALID_PLAN", "每一跳至少需要 1 个候选节点");
                return res;
            }
            totalPaths = safeMul(totalPaths, hop.getNodeIds().size());
            if (totalPaths > MAX_NFT_CHAIN_PATHS) {
                res.reject("INSUFFICIENT_PORTS", "候选路径数超过 nftables 单链保护上限（" + MAX_NFT_CHAIN_PATHS + " 条）");
                return res;
            }
        }

        long totalSuffixes = 0L;
        int hopCount = dto.getHops().size();
        int[] suffixesPerNode = ChainPlanCompiler.suffixesPerNode(dto.getHops());
        for (int i = hopCount - 1; i >= 0; i--) {
            int width = dto.getHops().get(i).getNodeIds().size();
            totalSuffixes += (long) width * suffixesPerNode[i];
            if (totalSuffixes > MAX_NFT_CHAIN_SUFFIXES) {
                res.reject("INSUFFICIENT_PORTS", "下游后缀总数超过 nftables 单链保护上限（" + MAX_NFT_CHAIN_SUFFIXES + " 个）");
                return res;
            }
        }

        int destinations = 1;
        String remote = dto.getRemoteAddr();
        if (hasText(remote) || hasText(dto.getTargetHost())) {
            try {
                List<String> targets = com.admin.common.utils.ForwardChainTargets.normalizeTargets(
                        remote, dto.getTargetHost(), dto.getTargetPort());
                remote = String.join(",", targets);
                destinations = ChainPlanCompiler.portsPerSuffix(dto.getStrategy(), targets.size());
            } catch (com.admin.common.exception.ForwardValidationException e) {
                res.reject("INVALID_PLAN", e.getMessage());
                return res;
            }
        }
        if (destinations > 1 && "udp_stun".equals(dto.getProbeMode()))
            res.reject("INVALID_PLAN", "多目标最低延迟需要 TCP 建连或 UDP 回显探测");
        if (totalSuffixes * destinations > MAX_NFT_CHAIN_SUFFIXES)
            res.reject("INSUFFICIENT_PORTS", "按目标独立部署后的后缀数量超过 " + MAX_NFT_CHAIN_SUFFIXES);
        Map<Long, Node> nodes = nodeMapper == null ? Map.of() :
                ChainPlanCompiler.loadChainNodes(dto.getInNodeId(), dto.getHops(), nodeMapper::selectBatchIds);
        Node entryNode = nodes.get(dto.getInNodeId());
        int entryFamily = entryNode == null ? 0 : ChainPlanCompiler.literalFamily(entryNode.getServerIp());
        if (entryNode != null && entryFamily == 0) res.reject("INVALID_PLAN", "入口节点缺少有效的转发 IP");
        int family = entryFamily == 0 ? 4 : entryFamily;
        if (hasText(remote)) {
            try {
                var targets = ChainPlanCompiler.parseTargets(remote, entryFamily);
                family = targets.family();
                res.setNftTargetFamily(family);
                res.setDomainTargets(targets.hasDomain());
                res.setRequiresDomain(targets.hasDomain());
            } catch (IllegalArgumentException invalid) {
                rejectTargets(res, invalid);
                return res;
            }
        }
        Map<Long,Set<Integer>> occupied = usedPorts(null, excludeChainId);
        checkRequestedPort(entryNode, dto.getInPort(), occupied, res);
        int totalPorts = 1;
        int totalProbes = (int) totalSuffixes;

        NodeCheckDetail entryDetail = checkNodeForNft(entryNode, "entry", family, dto.getStrategy(), 1, 0, occupied);
        boolean tcpProbe = !hasText(dto.getProbeMode()) || "tcp".equals(dto.getProbeMode());
        if (tcpProbe) requireNftProbe(entryDetail, entryNode);
        res.getAffectedNodes().add(entryDetail);
        if (!entryDetail.isReady()) {
            res.reject(Objects.requireNonNullElse(entryDetail.getErrorCode(), "NODE_NOT_READY"), entryDetail.getReason());
        }

        Set<Long> seen = new HashSet<>();
        seen.add(dto.getInNodeId());
        for (int i = 0; i < hopCount; i++) {
            int bizPorts = suffixesPerNode[i] * destinations;
            if (bizPorts > MAX_NODE_RECEIPT_ROWS/2) {
                res.reject("INSUFFICIENT_PORTS","单节点双协议回执过大，请减少候选或目标数量");
                return res;
            }
            int prbPorts = suffixesPerNode[i];
            totalPorts += dto.getHops().get(i).getNodeIds().size() * bizPorts;
            String role = (i == hopCount - 1) ? "exit" : "relay";
            for (Long nid : dto.getHops().get(i).getNodeIds()) {
                if (!seen.add(nid)) {
                    res.reject("POLICY_CONFLICT", DisplayNames.node(nodes.get(nid)) + "在入口或跳点中重复出现，禁止环路");
                    continue;
                }
                Node n = nodes.get(nid);
                if (n != null && ChainPlanCompiler.literalFamily(n.getServerIp()) != family) {
                    res.reject("FAMILY_MISMATCH", DisplayNames.node(n) + "需要同地址族的转发 IP");
                }
                NodeCheckDetail nd = checkNodeForNft(n, role, family, dto.getStrategy(), bizPorts, prbPorts, occupied);
                if ("exit".equals(role)) requireDomain(res, nd, n);
                if (tcpProbe) requireNftProbe(nd, n);
                res.getAffectedNodes().add(nd);
                if (!nd.isReady()) {
                    res.reject(Objects.requireNonNullElse(nd.getErrorCode(), "NODE_NOT_READY"), nd.getReason());
                }
            }
        }

        res.setPortCost(totalPorts);
        res.setProbeCost(totalProbes);
        return res;
    }

    @Autowired private EngineResourceMapper resourceMapper;

    public List<Integer> managedTcpFamilies(Long id) {
        return resourceMapper.managedTcpFamilies(id);
    }

    public String checkNodeMutationConflicts(Long id, int desired, List<Integer> families) {
        if (families.isEmpty()) {
            if (desired != 0 && countActiveNftBindingsOnNode(id) > 0)
                return "节点存在待核对的 nftables 业务，暂不能确认 TCP 地址族，请复检";
            return null;
        }
        if (!WebSocketServer.supportsProbe(id, "protocolStateV1"))
            return "该节点有受管 TCP 转发，请先升级节点并复检协议屏蔽能力";
        if (desired == 0) return null;
        var live = capabilityRegistry.getFreshLive(id, WebSocketServer.activeSessionId(id));
        for (int family : families) {
            if (live == null || !live.supportsProtocol(family)) return unavailable(family);
        }
        return null;
    }

    private static String unavailable(int family) {
        return "IPv" + family + " 协议屏蔽能力未就绪，请升级节点并复检，或迁回 GOST";
    }

    /** Check the observed policy as well as support for a prospective family. */
    public String chainPlanConflict(JSONObject plan, int family) {
        List<Long> ids = plan.keySet().stream().map(Long::valueOf).toList();
        List<Node> nodes = nodeMapper.selectBatchIds(ids);
        if (nodes.size() != ids.size()) return "链路候选节点不完整，请复检";
        for (Node node : nodes) {
            Long id = node.getId();
            var cap = capabilityRegistry.getFreshLive(id, WebSocketServer.activeSessionId(id));
            String conflict = protocolConflict(node, family, cap);
            if (conflict != null) return "节点「" + node.getName() + "」" + conflict;
            try {
                var items = plan.getJSONArray(id.toString());
                boolean exit = items != null && !items.isEmpty() && items.getJSONObject(0) != null
                        && "exit".equals(items.getJSONObject(0).getString("role"));
                var binding = ChainPlanCompiler.chainBinding(node, family, cap == null ? null : cap.getLocalAddresses(), exit);
                if (!binding.matches(items))
                    return "节点「" + node.getName() + "」监听地址或出口源 IP 已变化，请暂停后重新启用转发链";
            } catch (IllegalArgumentException invalid) {
                return invalid.getMessage();
            }
        }
        return null;
    }

    public Map<Long, ChainPlanCompiler.ChainBinding> chainBindings(Collection<Node> nodes, int family, Collection<Long> exits) {
        Map<Long, ChainPlanCompiler.ChainBinding> addresses = new HashMap<>();
        for (Node node : nodes) {
            Long id = node.getId();
            var cap = capabilityRegistry.getFreshLive(id, WebSocketServer.activeSessionId(id));
            addresses.put(id, ChainPlanCompiler.chainBinding(node, family,
                    cap == null ? null : cap.getLocalAddresses(), exits.contains(id)));
        }
        return Map.copyOf(addresses);
    }

    public String protocolConflict(Node node, int family) {
        Long id = node.getId();
        var live = capabilityRegistry == null ? null
                : capabilityRegistry.getFreshLive(id, WebSocketServer.activeSessionId(id));
        return protocolConflict(node, family, live);
    }

    private String protocolConflict(Node node, int family, NodeNftCapabilityRegistry.CapabilitySnapshot live) {
        int expected = ProtocolState.mask(node);
        boolean modern = WebSocketServer.supportsProbe(node.getId(), "protocolStateV1");
        var state = live == null ? null : live.getProtocolState();
        if (WebSocketServer.protocolPending(node.getId())
                || ((modern || state != null) && (state == null || !state.confirms(expected, List.of()))))
            return "协议设置与节点实际状态待核对，请复检并重新保存";
        if (expected == 0) return null;
        if (!modern || live == null || !live.supportsProtocol(family)) return unavailable(family);
        return null;
    }

    public boolean tunnelReady(Node node, Tunnel tunnel) {
        if ("DRAINING".equalsIgnoreCase(node.getNftAdminState())) return false;
        var cap = capabilityRegistry.getFreshLive(node.getId(), WebSocketServer.activeSessionId(node.getId()));
        if (cap == null) return false;
        for (int family : List.of(4, 6)) {
            if (!cap.supportsFamily(family, null) || protocolConflict(node, family, cap) != null) continue;
            try {
                ChainPlanCompiler.normalizeAndValidateListenIp(tunnel.getTcpListenAddr(), family, "tcpListenAddr");
                ChainPlanCompiler.normalizeAndValidateListenIp(tunnel.getUdpListenAddr(), family, "udpListenAddr");
                return true;
            } catch (IllegalArgumentException ignored) {
                // Target family is not known on the tunnel listing yet.
            }
        }
        return false;
    }

    public String checkUserTunnelMutationConflicts(UserTunnel existing, UserTunnelUpdateDto dto) {
        if (existing == null || dto == null || dto.getSpeedId() == null || forwardMapper == null) {
            return null;
        }
        Integer nftCount = forwardMapper.selectCount(new QueryWrapper<Forward>()
                .eq("user_id", existing.getUserId())
                .eq("tunnel_id", existing.getTunnelId())
                .in("status", 1, 0, -1, -2, -3)
                .and(w -> w.eq("forward_engine", "nftables").or().eq("effective_engine", "nftables")));
        if (nftCount == null || nftCount <= 0) {
            return null;
        }
        return "该用户授权下存在 " + nftCount + " 条 nftables 转发规则，绑定限速前请先将对应规则迁回 GOST";
    }

    public String checkTunnelMutationConflicts(Tunnel existing, String iface, String tcp, String udp) {
        if (existing == null || forwardMapper == null) return null;
        boolean changed = !Objects.equals(existing.getTcpListenAddr(), tcp)
                || !Objects.equals(existing.getUdpListenAddr(), udp);
        if (!changed && !hasText(iface)) return null;
        var forwards = forwardMapper.selectList(new QueryWrapper<Forward>()
                .select("name", "remote_addr", "nft_target_family")
                .eq("tunnel_id", existing.getId())
                .and(w -> w.eq("forward_engine", "nftables").or().eq("effective_engine", "nftables")));
        if (!forwards.isEmpty() && hasText(iface))
            return "该隧道下存在 " + forwards.size() + " 条 nftables 转发规则，设置出站网卡前请先将对应规则迁回 GOST";
        if (changed) for (Forward f : forwards) {
            String rule = "隧道「" + existing.getName() + "」的" + DisplayNames.rule(f.getName());
            try {
                var targets = ChainPlanCompiler.parseTargets(f.getRemoteAddr(), 0, f.getNftTargetFamily());
                if (targets.hasDomain() && f.getNftTargetFamily() == null)
                    return "FAMILY_MISMATCH: " + rule + "缺少目标地址族，请先修复规则";
                ChainPlanCompiler.normalizeAndValidateListenIp(tcp, targets.family(), "TCP 监听");
                ChainPlanCompiler.normalizeAndValidateListenIp(udp, targets.family(), "UDP 监听");
            } catch (IllegalArgumentException e) {
                return "FAMILY_MISMATCH: " + rule + " 与拟设监听不兼容，" + e.getMessage();
            }
        }
        return null;
    }

    public Map<Long,Integer> activeCounts() {
        Map<Long,Integer> counts=new HashMap<>();
        Map<Integer,Long> entries=new HashMap<>();
        for (Tunnel t:tunnelMapper.selectList(new QueryWrapper<Tunnel>().select("id","in_node_id")))
            entries.put(t.getId().intValue(),t.getInNodeId());
        for (Forward f:forwardMapper.selectList(new QueryWrapper<Forward>().select("tunnel_id")
                .in("status",1,0,-1,-2,-3).and(w->w.eq("forward_engine","nftables").or().eq("effective_engine","nftables")))) {
            Long entry=entries.get(f.getTunnelId());
            if (entry!=null) counts.merge(entry,1,Integer::sum);
        }
        for (ForwardChain c:forwardChainMapper.selectList(new QueryWrapper<ForwardChain>().select("in_node_id","hops_json")
                .and(w->w.eq("chain_engine","nftables").or().eq("effective_engine","nftables")))) {
            Set<Long> nodes=new HashSet<>();
            nodes.add(c.getInNodeId());
            if (hasText(c.getHopsJson())) for (var hop:com.alibaba.fastjson2.JSON.parseArray(c.getHopsJson(),ForwardChainDto.Hop.class))
                if (hop!=null && hop.getNodeIds()!=null) nodes.addAll(hop.getNodeIds());
            for (Long node:nodes) if (node!=null) counts.merge(node,1,Integer::sum);
        }
        return counts;
    }

    public int countActiveNftBindingsOnNode(Long nodeId) {
        if (nodeId == null) {
            return 0;
        }
        int count = 0;
        if (tunnelMapper != null && forwardMapper != null) {
            List<Tunnel> tunnels = tunnelMapper.selectList(new QueryWrapper<Tunnel>()
                    .eq("in_node_id", nodeId));
            if (tunnels != null && !tunnels.isEmpty()) {
                List<Integer> tids = new ArrayList<>();
                for (Tunnel t : tunnels) {
                    if (t != null && t.getId() != null) {
                        tids.add(t.getId().intValue());
                    }
                }
                if (!tids.isEmpty()) {
                    Integer cnt = forwardMapper.selectCount(new QueryWrapper<Forward>()
                            .in("tunnel_id", tids)
                            .in("status", 1, 0, -1, -2, -3)
                            .and(w -> w.eq("forward_engine", "nftables").or().eq("effective_engine", "nftables")));
                    count += cnt == null ? 0 : cnt;
                }
            }
        }
        if (forwardChainMapper != null) {
            List<ForwardChain> chains = forwardChainMapper.selectList(new QueryWrapper<ForwardChain>()
                    .and(w -> w.eq("chain_engine", "nftables").or().eq("effective_engine", "nftables")));
            if (chains != null) {
                for (ForwardChain fc : chains) {
                    if (fc == null) continue;
                    if (EngineDeploymentService.containsNode(fc, nodeId, false)) {
                        count++;
                    }
                }
            }
        }
        return count;
    }

    private static void requireNftProbe(NodeCheckDetail detail, Node node) {
        if (detail.isReady() && node != null && !WebSocketServer.supportsNftProbeV1(node.getId())) {
            detail.setReady(false);
            detail.setReason("节点「" + node.getName() + "」缺少 nftables TCP 分段探测能力，请先升级节点");
        }
    }

    private static void checkRequestedPort(Node node, Integer port, Map<Long,Set<Integer>> occupied,
                                           PreflightResult result) {
        if (port == null || node == null || node.getId() == null) return;
        if (port < 1 || port > 65535 || (node.getPortSta() != null && port < node.getPortSta())
                || (node.getPortEnd() != null && port > node.getPortEnd())) {
            result.reject("INVALID_PLAN", "入口监听端口不在节点可用端口范围内");
        } else if (occupied.getOrDefault(node.getId(), Collections.emptySet()).contains(port)) {
            result.reject("PORT_CONFLICT", "入口监听端口已被占用");
        }
    }

    private Map<Long, Set<Integer>> usedPorts(Long forwardId, Long chainId) {
        // NodePortUsageService already includes pending reservations and rollback ports.
        if (nodePortUsageService != null) return nodePortUsageService.collectUsedPorts(forwardId, chainId);
        if (reservationService != null) return reservationService.collectReservedPorts(
                forwardId != null ? "forward" : "chain", forwardId != null ? forwardId : chainId);
        return Collections.emptyMap();
    }

    private NodeCheckDetail checkNodeForNft(Node node, String role, int family, String strategy,
                                            int bizPorts, int probePorts, Map<Long, Set<Integer>> occupied) {
        NodeCheckDetail d = new NodeCheckDetail();
        d.setRole(role);
        d.setPortCost(bizPorts);
        d.setProbeCost(probePorts);
        if (node == null || node.getId() == null) {
            d.setReady(false);
            d.setReason("节点不存在");
            return d;
        }
        d.setNodeId(node.getId());
        d.setNodeName(node.getName());
        if ("forward".equals(role)) d.setListenIp(node.getServerIp());

        if (!Boolean.TRUE.equals(node.getNftEnabled())) {
            d.setReady(false);
            d.setReason("节点「" + node.getName() + "」未开启 nftables 转发授权");
            return d;
        }
        if ("DRAINING".equalsIgnoreCase(node.getNftAdminState())) {
            d.setReady(false);
            d.setReason("节点「" + node.getName() + "」正在关闭迁回中（DRAINING），暂停新部署");
            return d;
        }
        if (!WebSocketServer.online(node.getId())) {
            d.setReady(false);
            d.setReason("节点「" + node.getName() + "」当前离线");
            return d;
        }
        if (!WebSocketServer.supportsNftPlanV1(node.getId())) {
            d.setReady(false);
            d.setReason("节点「" + node.getName() + "」程序版本过旧，不支持 nftPlanV1 能力协商");
            return d;
        }
        String sessionId = WebSocketServer.activeSessionId(node.getId());
        NodeNftCapabilityRegistry.CapabilitySnapshot cap = capabilityRegistry != null
                ? capabilityRegistry.getFreshLive(node.getId(), sessionId)
                : null;
        if (cap == null) {
            d.setReady(false);
            d.setReason("节点「" + node.getName() + "」尚未上报有效 nftables 环境能力（或超过 90 秒未续报）");
            return d;
        }
        if (!cap.supportsFamily(family, strategy)) {
            String hint = cap.getReasons() != null && !cap.getReasons().isEmpty()
                    ? String.join("; ", cap.getReasons())
                    : ("IPv" + family + " 内核转发/NAT/策略能力不足（当前状态：" + cap.getState() + "）");
            d.setReady(false);
            d.setReason("节点「" + node.getName() + "」" + hint);
            return d;
        }

        String conflict = protocolConflict(node, family, cap);
        if (conflict != null) {
            d.setReady(false);
            d.setReason("节点「" + node.getName() + "」" + conflict);
            return d;
        }

        if (!"forward".equals(role)) {
            try {
                var binding = ChainPlanCompiler.chainBinding(node, family, cap.getLocalAddresses(), "exit".equals(role));
                d.setListenIp(binding.listenIp());
                d.setSnatIp(binding.snatIp());
            } catch (IllegalArgumentException invalid) {
                d.setReady(false);
                if (cap.getLocalAddresses() != null && !cap.getLocalAddresses().isEmpty())
                    d.setErrorCode("CHAIN_ADDRESS_CONFLICT");
                d.setReason(invalid.getMessage());
                return d;
            }
        }

        // Port capacity check
        int needPorts = bizPorts + probePorts;
        if (needPorts > 0 && node.getPortSta() != null && node.getPortEnd() != null) {
            int totalRange = Math.max(0, node.getPortEnd() - node.getPortSta() + 1);
            int free = totalRange;
            for (Integer port : occupied.getOrDefault(node.getId(), Collections.emptySet())) {
                if (port >= node.getPortSta() && port <= node.getPortEnd()) free--;
            }
            if (free < needPorts) {
                d.setReady(false);
                d.setReason("节点「" + node.getName() + "」可用端口不足：需要额外 " + needPorts + " 个，可用 " + free + " 个，缺 " + (needPorts - free) + " 个");
                return d;
            }
        }

        d.setReady(true);
        return d;
    }

    private static void rejectTargets(PreflightResult res, IllegalArgumentException invalid) {
        String msg = invalid.getMessage();
        res.reject(msg != null && msg.startsWith("FAMILY_MISMATCH") ? "FAMILY_MISMATCH"
                : msg != null && msg.startsWith("POLICY_CONFLICT") ? "POLICY_CONFLICT" : "INVALID_PLAN", msg);
    }

    private static void requireDomain(PreflightResult res, NodeCheckDetail detail, Node node) {
        if (res.isRequiresDomain() && node != null && !WebSocketServer.supportsNftDomainV1(node.getId())) {
            detail.setReady(false);
            detail.setErrorCode("NODE_NOT_READY");
            detail.setReason(DisplayNames.node(node) + "尚未支持 nftables 域名转发，请升级节点并确认连接");
        }
    }

    private static long safeMul(long a, long b) {
        if (a == 0 || b == 0) return 0;
        if (a > Long.MAX_VALUE / b) return Long.MAX_VALUE;
        return a * b;
    }

    private static boolean hasText(String s) {
        return s != null && !s.trim().isEmpty();
    }
}
