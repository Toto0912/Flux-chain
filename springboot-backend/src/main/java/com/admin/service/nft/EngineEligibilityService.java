package com.admin.service.nft;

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
        private int portCost;
        private int probeCost;
        private String reason;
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

    public PreflightResult preflightForward(ForwardDto dto, Integer userId, Integer roleId, Long excludeForwardId) {
        PreflightResult res = new PreflightResult();
        res.setEligible(true);
        res.setEngine("nftables");
        res.setBillingBasis(BILLING_BASIS_NFT);
        res.setPortCost(1);
        res.setProbeCost(0);
        res.setReconnectRisk("同端口切换引擎会短暂中断已有连接，TCP 与 UDP 将一并切换。");

        if (dto == null || dto.getTunnelId() == null) {
            res.reject("INVALID_PLAN", "请先选择转发隧道");
            return res;
        }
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

        if (roleId == null || userId == null || (roleId != 0 && userTunnelMapper == null)) {
            res.reject("POLICY_CONFLICT", "无法核实所属账号的隧道授权");
            return res;
        }
        if (roleId != 0) {
            UserTunnel ut = userTunnelMapper.selectOne(new QueryWrapper<UserTunnel>()
                    .eq("user_id", userId)
                    .eq("tunnel_id", tunnel.getId()));
            if (ut == null || !Objects.equals(ut.getStatus(), 1)) {
                res.reject("POLICY_CONFLICT", "当前用户缺少该隧道的有效授权");
                return res;
            }
            if (ut.getSpeedId() != null) {
                res.reject("POLICY_CONFLICT", "当前授权绑定了限速规则（speedId），暂不支持 nftables，需使用 GOST");
            }
            if (!Boolean.TRUE.equals(ut.getAllowNftNetworkAccounting())) {
                res.reject("POLICY_CONFLICT", "当前授权尚未允许「" + BILLING_BASIS_NFT + "」计量口径，请联系管理员在用户授权中开启");
            }
        }
        if (!res.isEligible()) return res;
        if (!ChainPlanCompiler.supportsStrategy(dto.getStrategy())) {
            res.reject("INVALID_PLAN","nftables 不支持该负载策略");
            return res;
        }

        int family = inferTargetFamily(dto.getRemoteAddr(), res, 0, true);
        if (res.isEligible()) {
            try {
                ChainPlanCompiler.normalizeAndValidateListenIp(tunnel.getTcpListenAddr(), family, "tcpListenAddr");
                ChainPlanCompiler.normalizeAndValidateListenIp(tunnel.getUdpListenAddr(), family, "udpListenAddr");
            } catch (IllegalArgumentException e) {
                String msg = e.getMessage();
                String code = msg != null && msg.startsWith("FAMILY_MISMATCH") ? "FAMILY_MISMATCH" : "INVALID_PLAN";
                res.reject(code, msg);
            }
        }
        Node inNode = nodeMapper != null && tunnel.getInNodeId() != null ? nodeMapper.selectById(tunnel.getInNodeId()) : null;
        NodeCheckDetail detail = checkNodeForNft(inNode, "forward", family, dto.getStrategy(), 1, 0, usedPorts(excludeForwardId, null));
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
        res.setReconnectRisk("全链路切换采用“新流走新路、旧流按旧路排空”或同端口维护切换。");

        if (dto == null) {
            res.reject("INVALID_PLAN", "转发链参数不能为空");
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
        int family = inferTargetFamily(remote, res, entryFamily, false);
        Map<Long,Set<Integer>> occupied = usedPorts(null, excludeChainId);
        int totalPorts = 1;
        int totalProbes = (int) totalSuffixes;

        NodeCheckDetail entryDetail = checkNodeForNft(entryNode, "entry", family, dto.getStrategy(), 1, 0, occupied);
        res.getAffectedNodes().add(entryDetail);
        if (!entryDetail.isReady()) {
            res.reject("NODE_NOT_READY", entryDetail.getReason());
        }

        Set<Long> seen = new HashSet<>();
        seen.add(dto.getInNodeId());
        for (int i = 0; i < hopCount; i++) {
            int bizPorts = suffixesPerNode[i] * destinations;
            int prbPorts = suffixesPerNode[i];
            totalPorts += dto.getHops().get(i).getNodeIds().size() * bizPorts;
            String role = (i == hopCount - 1) ? "exit" : "relay";
            for (Long nid : dto.getHops().get(i).getNodeIds()) {
                if (!seen.add(nid)) {
                    res.reject("POLICY_CONFLICT", "节点 #" + nid + " 在入口或跳点中重复出现，禁止环路");
                    continue;
                }
                Node n = nodes.get(nid);
                if (n != null && ChainPlanCompiler.literalFamily(n.getServerIp()) != family) {
                    res.reject("FAMILY_MISMATCH", "节点 #" + nid + " 需要同地址族的转发 IP");
                }
                NodeCheckDetail nd = checkNodeForNft(n, role, family, dto.getStrategy(), bizPorts, prbPorts, occupied);
                res.getAffectedNodes().add(nd);
                if (!nd.isReady()) {
                    res.reject("NODE_NOT_READY", nd.getReason());
                }
            }
        }

        res.setPortCost(totalPorts);
        res.setProbeCost(totalProbes);
        return res;
    }

    public String checkNodeMutationConflicts(Long nodeId, Integer newHttp, Integer newTls, Integer newSocks) {
        if (nodeId == null) {
            return null;
        }
        boolean blockingEnabled = Integer.valueOf(1).equals(newHttp)
                || Integer.valueOf(1).equals(newTls)
                || Integer.valueOf(1).equals(newSocks);
        if (!blockingEnabled) {
            return null;
        }
        int activeNft = countActiveNftBindingsOnNode(nodeId);
        if (activeNft > 0) {
            return "该节点当前承载 " + activeNft + " 项 nftables 转发或链路，请先将其迁回 GOST 或关闭节点 nftables 授权后再启用协议屏蔽";
        }
        return null;
    }

    public String checkUserTunnelMutationConflicts(UserTunnel existing, UserTunnelUpdateDto dto) {
        if (existing == null || dto == null) {
            return null;
        }
        if (forwardMapper == null) {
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
        if (dto.getSpeedId() != null) {
            return "该用户授权下存在 " + nftCount + " 条 nftables 转发规则，绑定限速前请先将对应规则迁回 GOST";
        }
        if (Boolean.FALSE.equals(dto.getAllowNftNetworkAccounting())) {
            return "该用户授权下存在 " + nftCount + " 条 nftables 转发规则，关闭网络字节计费许可前请先迁回 GOST";
        }
        return null;
    }

    public String checkTunnelMutationConflicts(Tunnel existing, String newInterfaceName) {
        if (existing == null || !hasText(newInterfaceName) || forwardMapper == null) {
            return null;
        }
        Integer nftCount = forwardMapper.selectCount(new QueryWrapper<Forward>()
                .eq("tunnel_id", existing.getId())
                .in("status", 1, 0, -1, -2, -3)
                .and(w -> w.eq("forward_engine", "nftables").or().eq("effective_engine", "nftables")));
        if (nftCount != null && nftCount > 0) {
            return "该隧道下存在 " + nftCount + " 条 nftables 转发规则，设置出站网卡前请先将对应规则迁回 GOST";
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
                    if (Objects.equals(fc.getInNodeId(), nodeId) || EngineDeploymentService.containsNode(fc, nodeId)) {
                        count++;
                    }
                }
            }
        }
        return count;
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
        d.setListenIp(node.getServerIp());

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
        if (Integer.valueOf(1).equals(node.getHttp())
                || Integer.valueOf(1).equals(node.getTls())
                || Integer.valueOf(1).equals(node.getSocks())) {
            d.setReady(false);
            d.setReason("节点「" + node.getName() + "」已开启 HTTP/TLS/SOCKS 协议屏蔽，与 nftables 不兼容");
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

    private int inferTargetFamily(String remote, PreflightResult result, int family, boolean required) {
        if (!required && !hasText(remote)) return family == 0 ? 4 : family;
        try {
            return ChainPlanCompiler.parseTargets(remote, family).family();
        } catch (IllegalArgumentException e) {
            String message = e.getMessage();
            String code = message != null && message.startsWith("FAMILY_MISMATCH") ? "FAMILY_MISMATCH"
                    : message != null && message.startsWith("POLICY_CONFLICT") ? "POLICY_CONFLICT" : "INVALID_PLAN";
            result.reject(code, message);
            return 4;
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
