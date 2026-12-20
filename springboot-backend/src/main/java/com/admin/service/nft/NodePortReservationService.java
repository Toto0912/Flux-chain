package com.admin.service.nft;

import com.admin.entity.NodePortReservation;
import com.admin.entity.EngineResource;
import com.admin.mapper.NodePortReservationMapper;
import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.interceptor.TransactionAspectSupport;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.*;

@Service
public class NodePortReservationService {

    @Autowired(required = false)
    private NodePortReservationMapper reservationMapper;

    public Map<Long, Set<Integer>> collectReservedPorts(String excludeOwnerKind, Long excludeOwnerId) {
        if (reservationMapper == null) {
            return Collections.emptyMap();
        }
        List<NodePortReservation> rows = reservationMapper.selectList(null);
        Map<Long, Set<Integer>> map = new HashMap<>();
        if (rows == null) {
            return map;
        }
        for (NodePortReservation row : rows) {
            if (row == null || row.getNodeId() == null || row.getPort() == null) {
                continue;
            }
            if (excludeOwnerKind != null && excludeOwnerId != null
                    && excludeOwnerKind.equals(row.getOwnerKind())
                    && excludeOwnerId.equals(row.getOwnerId())) {
                continue;
            }
            map.computeIfAbsent(row.getNodeId(), k -> new HashSet<>()).add(row.getPort());
        }
        return map;
    }

    @Transactional(rollbackFor = Exception.class)
    public boolean reservePorts(String ownerKind, long ownerId, String reservationId, Map<Long, Collection<Integer>> nodePorts, String phase) {
        if (reservationMapper == null || nodePorts == null || nodePorts.isEmpty()) {
            return true;
        }
        if (nodePorts.entrySet().stream().anyMatch(e -> e.getKey() == null || e.getValue() == null
                || e.getValue().stream().anyMatch(port -> port == null || port < 1 || port > 65535))) return false;
        long now = System.currentTimeMillis();
        String provisional = "pre-chain-" + ownerId;
        boolean publishingChain = "chain".equals(ownerKind) && "PREPARING".equals(phase)
                && reservationId.matches("op-chain-" + ownerId + "-[1-9][0-9]*");
        // Lock/insert in ascending nodeId order to eliminate cross-node deadlocks
        List<Long> sortedNodes = new ArrayList<>(nodePorts.keySet());
        Collections.sort(sortedNodes);
        for (Long nodeId : sortedNodes) {
            List<Integer> ports = new ArrayList<>(new HashSet<>(nodePorts.get(nodeId)));
            Collections.sort(ports);
            for (Integer port : ports) {
                NodePortReservation existing = reservationMapper.selectOne(new QueryWrapper<NodePortReservation>()
                        .eq("node_id", nodeId)
                        .eq("port", port)
                        .last("FOR UPDATE"));
                if (existing != null) {
                    if (!ownerKind.equals(existing.getOwnerKind()) || !Long.valueOf(ownerId).equals(existing.getOwnerId()))
                        return conflict();
                    if ("ACTIVE".equals(existing.getPhase())) {
                        // Retain the live reservation while a replacement is in flight.
                        if ("forward".equals(ownerKind)) {
                            if (existing.getResourceRef() != null && !reservationId.equals(existing.getResourceRef()))
                                return conflict();
                            reservationMapper.update(null, new UpdateWrapper<NodePortReservation>()
                                    .eq("node_id", nodeId).eq("port", port)
                                    .set("resource_ref", reservationId).set("updated_at", now));
                        }
                    } else if (publishingChain && "PREPARING".equals(existing.getPhase())
                            && provisional.equals(existing.getReservationId())) {
                        // The UDP probe and the final rules share this chain's reservation.
                        if (reservationMapper.update(null, new UpdateWrapper<NodePortReservation>()
                                .eq("node_id", nodeId).eq("port", port).eq("reservation_id", provisional)
                                .set("reservation_id", reservationId).set("updated_at", now)) != 1) return conflict();
                    } else if (!reservationId.equals(existing.getReservationId())) {
                        return conflict();
                    }
                    continue;
                }
                NodePortReservation row = new NodePortReservation();
                row.setNodeId(nodeId);
                row.setPort(port);
                row.setOwnerKind(ownerKind);
                row.setOwnerId(ownerId);
                row.setReservationId(reservationId);
                row.setPhase(phase);
                row.setUpdatedAt(now);
                try {
                    reservationMapper.insert(row);
                } catch (DuplicateKeyException dup) {
                    return conflict();
                }
            }
        }
        return true;
    }

    private static boolean conflict() {
        if (TransactionSynchronizationManager.isActualTransactionActive())
            TransactionAspectSupport.currentTransactionStatus().setRollbackOnly();
        return false;
    }

    @Transactional
    public void updatePhaseByReservationId(String reservationId, String phase) {
        if (reservationMapper == null || reservationId == null || reservationId.isBlank()) {
            return;
        }
        if ("ACTIVE".equals(phase) && !reservationId.startsWith("op-chain-")) {
            reservationMapper.update(null, new UpdateWrapper<NodePortReservation>()
                    .eq("resource_ref", reservationId).eq("phase", "ACTIVE")
                    .set("resource_ref", null).set("reservation_id", reservationId)
                    .set("updated_at", System.currentTimeMillis()));
        }
        reservationMapper.update(null, new UpdateWrapper<NodePortReservation>()
                .eq("reservation_id", reservationId)
                .set("phase", phase)
                .set("updated_at", System.currentTimeMillis()));
    }

    public static final long CHAIN_PORT_GRACE_MS = 60_000L;

    // The protection interval starts at the last confirmed retirement, not at allocation.
    public void protectRetiredPorts(List<EngineResource> rows) {
        if (reservationMapper == null || rows.isEmpty()) return;
        Map<Long, Set<Integer>> ports = new HashMap<>();
        for (var row : rows) {
            if (!"chain".equals(row.getOwnerKind())) continue;
            var set = ports.computeIfAbsent(row.getNodeId(), ignored -> new HashSet<>());
            set.add(row.getPort());
            if (row.getProbePort() != null && row.getProbePort() > 0) set.add(row.getProbePort());
        }
        ports.forEach((node, retired) -> reservationMapper.update(null, new UpdateWrapper<NodePortReservation>()
                .eq("owner_kind", "chain").eq("node_id", node).in("port", retired)
                .eq("phase", "ACTIVE").set("updated_at", System.currentTimeMillis())));
    }

    public List<NodePortReservation> unusedChainPorts(long owner, long node) {
        return reservationMapper == null ? List.of() :
                reservationMapper.unusedChainPorts(owner, node, System.currentTimeMillis() - CHAIN_PORT_GRACE_MS);
    }

    @com.admin.common.annotation.SerializeNodePorts
    @Transactional
    public void releaseUnusedChainPorts(List<NodePortReservation> ports, long revision) {
        long before = System.currentTimeMillis() - CHAIN_PORT_GRACE_MS;
        for (var port : ports) reservationMapper.releaseUnusedChainPort(port, revision, before);
    }

    public void releaseUnusedForwardPorts(long id) {
        if (reservationMapper != null) reservationMapper.releaseUnusedForwardPorts(id);
    }

    @Transactional
    public void releaseByReservationId(String reservationId) {
        if (reservationMapper == null || reservationId == null || reservationId.isBlank()) {
            return;
        }
        if (!reservationId.startsWith("op-chain-")) reservationMapper.update(null, new UpdateWrapper<NodePortReservation>()
                .eq("resource_ref", reservationId).set("resource_ref", null));
        reservationMapper.delete(new QueryWrapper<NodePortReservation>()
                .eq("reservation_id", reservationId));
    }

    public void releaseByOwner(String ownerKind, long ownerId) {
        if (reservationMapper == null) {
            return;
        }
        reservationMapper.delete(new QueryWrapper<NodePortReservation>()
                .eq("owner_kind", ownerKind)
                .eq("owner_id", ownerId));
    }
}
