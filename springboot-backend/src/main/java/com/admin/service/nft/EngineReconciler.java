package com.admin.service.nft;

import com.admin.entity.EngineOperation;
import com.admin.mapper.EngineOperationMapper;
import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;

@Slf4j
@Component
public class EngineReconciler {

    @Autowired(required = false)
    private EngineOperationMapper operationMapper;

    @Autowired(required = false)
    private EngineDeploymentService deploymentService;

    @Scheduled(fixedDelay = 5_000L)
    public void reconcilePending() {
        if (operationMapper == null || deploymentService == null) {
            return;
        }
        long now = System.currentTimeMillis();
        // A panel shutdown can occur between persisting a phase and sending the next command.
        // Claim only stale, unchanged rows. Normal publication updates updated_at on every phase.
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
                    deploymentService.reconcileOperation(op, true);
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
    }
}
