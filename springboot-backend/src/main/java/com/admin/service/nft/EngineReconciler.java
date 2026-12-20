package com.admin.service.nft;

import com.admin.entity.EngineOperation;
import com.admin.mapper.EngineOperationMapper;
import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.annotation.PreDestroy;

@Slf4j
@Component
public class EngineReconciler {
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.admin.service.nft.EngineSwitchService switches;


    @Autowired(required = false)
    private EngineOperationMapper operationMapper;

    @Autowired(required = false)
    private EngineDeploymentService deploymentService;

    private final AtomicBoolean running = new AtomicBoolean();
    private final ExecutorService worker = Executors.newSingleThreadExecutor(r -> new Thread(r, "engine-reconcile"));

    @PreDestroy
    public void stop() {
        worker.shutdownNow();
    }

    @Scheduled(fixedDelay = 5_000L)
    public void reconcilePending() {
        if (worker.isShutdown() || !running.compareAndSet(false, true)) return;
        worker.execute(() -> {
            try {
                reconcileOnce();
            } catch (RuntimeException e) {
                log.warn("Engine reconciliation deferred", e);
            } finally {
                running.set(false);
            }
        });
    }

    private void reconcileOnce() {
        if (operationMapper == null || deploymentService == null) {
            return;
        }
        long now = System.currentTimeMillis();
        operationMapper.update(null,new com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<EngineOperation>()
                .eq("phase",EngineDeploymentService.PHASE_BLOCKED)
                .eq("failure_category",EngineDeploymentService.CAT_CLEANUP_PENDING)
                .set("phase",EngineDeploymentService.PHASE_APPLY_UNCONFIRMED).set("retry_at",now));
        // A panel shutdown can occur between persisting a phase and sending the next command.
        // Claim only stale, unchanged rows. Normal publication updates updated_at on every phase.
        // Recovery refreshes its heartbeat before each RPC. An interrupted automatic chain
        // is inspected under the port lock before its entry may be considered confirmed.
        operationMapper.update(null, new com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<EngineOperation>()
                .and(q -> q.nested(a -> a.eq("operation_kind", "auto_recover").eq("phase", EngineDeploymentService.PHASE_PLANNED))
                        .or(a -> a.eq("operation_kind", ChainLeaseRecoveryService.OPERATION)
                                .in("phase", EngineDeploymentService.PHASE_PLANNED, EngineDeploymentService.PHASE_PREPARED,
                                        EngineDeploymentService.PHASE_DOWNSTREAM_READY, EngineDeploymentService.PHASE_ENTRY_COMMITTED)))
                .lt("updated_at", now - 30_000L).le("claim_until", now)
                .set("phase", EngineDeploymentService.PHASE_APPLY_UNCONFIRMED)
                .set("failure_category", EngineDeploymentService.CAT_UNCONFIRMED)
                .set("retry_at", now).set("updated_at", now));
        operationMapper.update(null, new com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<EngineOperation>()
                .in("phase", EngineDeploymentService.PHASE_PLANNED, EngineDeploymentService.PHASE_PREPARED,
                        EngineDeploymentService.PHASE_DOWNSTREAM_READY, EngineDeploymentService.PHASE_ENTRY_COMMITTED)
                .lt("updated_at",now-180_000L).le("claim_until",now)
                .set("phase",EngineDeploymentService.PHASE_APPLY_UNCONFIRMED)
                .set("failure_category",EngineDeploymentService.CAT_UNCONFIRMED)
                .set("retry_at",now).set("updated_at",now));
        List<EngineOperation> pending = operationMapper.selectList(new QueryWrapper<EngineOperation>()
                .eq("phase", EngineDeploymentService.PHASE_APPLY_UNCONFIRMED)
                .le("retry_at", now)
                .le("claim_until", now)
                .orderByAsc("retry_at","updated_at").last("LIMIT 10"));
        if (pending != null) {
            for (EngineOperation op : pending) {
                try {
                    if (ChainLeaseRecoveryService.OPERATION.equals(op.getOperationKind()))
                        deploymentService.reconcileChainRecovery(op);
                    else deploymentService.reconcileOperation(op, true);
                } catch (Exception e) {
                    log.debug("reconcile op {} deferred: {}", op.getOpId(), e.getMessage());
                }
            }
        }
        try {
            deploymentService.reconcileDraining();
        } catch (Exception e) {
            log.debug("reconcile draining deferred: {}", e.getMessage());
        }
        try {
            if (switches != null) switches.reconcile();
            deploymentService.reconcileChainPorts();
        } catch (RuntimeException e) {
            log.warn("转发链旧端口将在下次核对", e);
        }
        try {
            deploymentService.reconcileInventory();
        } catch (RuntimeException e) {
            log.warn("Inventory inspection deferred", e);
        }
    }
}
