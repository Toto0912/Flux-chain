package com.admin.service;

import com.admin.entity.Forward;
import com.admin.entity.ForwardChain;
import com.admin.entity.Tunnel;
import com.admin.mapper.ForwardMapper;
import com.admin.mapper.ForwardChainMapper;
import com.admin.mapper.TunnelMapper;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONObject;
import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.util.*;

/** Shared listener port reservations for ordinary forwards and forwarding chains. */
@Service
public class NodePortUsageService {
    @Resource private ForwardMapper forwardMapper;
    @Resource private ForwardChainMapper forwardChainMapper;
    @Resource private TunnelMapper tunnelMapper;
    @Resource private com.admin.service.nft.ChainPlanCompiler chainPlanCompiler;
    @Resource private com.admin.service.nft.NodePortReservationService nodePortReservationService;

    public Map<Long, Set<Integer>> collectUsedPorts(Long excludeForwardId, Long excludeChainId) {
        Map<Long, Set<Integer>> used = new HashMap<>();
        Map<Long, Tunnel> tunnels = new HashMap<>();
        for (Tunnel tunnel : tunnelMapper.selectList(new QueryWrapper<Tunnel>())) tunnels.put(tunnel.getId(), tunnel);
        List<Forward> forwards = new ArrayList<>(forwardMapper.selectList(new QueryWrapper<Forward>()));
        if (forwards.stream().anyMatch(rule -> Objects.equals(rule.getStatus(), -3))) {
            for (String config : forwardMapper.pendingGostConfigs()) {
                forwards.add(JSON.parseObject(config, Forward.class));
            }
        }
        for (Forward forward : forwards) {
            if (excludeForwardId != null && Objects.equals(forward.getId(), excludeForwardId)) continue;
            if (forward.getTunnelId() == null) continue;
            Tunnel tunnel = tunnels.get(forward.getTunnelId().longValue());
            if (tunnel == null) continue;
            reserve(used, tunnel.getInNodeId(), forward.getInPort());
            reserve(used, tunnel.getOutNodeId(), forward.getOutPort());
        }
        // Paused configurations also retain their ports.
        List<ForwardChain> reservations = new ArrayList<>(forwardChainMapper.selectList(new QueryWrapper<ForwardChain>()));
        for (String saved : forwardChainMapper.rollbackConfigs()) reservations.add(JSON.parseObject(saved,ForwardChain.class));
        for (ForwardChain chain : reservations) {
            if (excludeChainId != null && Objects.equals(chain.getId(), excludeChainId)) continue;
            reserve(used, chain.getInNodeId(), chain.getInPort());
            collectChainEndpointPorts(chain).forEach((nodeId, ports) -> used.computeIfAbsent(nodeId, k -> new HashSet<>()).addAll(ports));
        }
        if (nodePortReservationService != null) {
            String exclKind = excludeForwardId != null ? "forward" : (excludeChainId != null ? "chain" : null);
            Long exclId = excludeForwardId != null ? excludeForwardId : excludeChainId;
            nodePortReservationService.collectReservedPorts(exclKind, exclId)
                    .forEach((nodeId, ports) -> used.computeIfAbsent(nodeId, k -> new HashSet<>()).addAll(ports));
        }
        return used;
    }

    public Map<Long, Set<Integer>> collectChainEndpointPorts(ForwardChain chain) {
        if (chain == null) return Collections.emptyMap();
        if (chainPlanCompiler != null) {
            return chainPlanCompiler.collectPortsByNode(chain.getEndpointPortsJson(), System.currentTimeMillis());
        }
        return new com.admin.service.nft.ChainPlanCompiler().collectPortsByNode(chain.getEndpointPortsJson(), System.currentTimeMillis());
    }

    private void reserve(Map<Long, Set<Integer>> ports, Long nodeId, Integer port) {
        if (nodeId != null && port != null) ports.computeIfAbsent(nodeId, k -> new HashSet<>()).add(port);
    }
}
