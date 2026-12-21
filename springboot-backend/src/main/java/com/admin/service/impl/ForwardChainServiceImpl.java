package com.admin.service.impl;

import com.admin.common.utils.DisplayNames;
import com.admin.common.dto.ForwardChainDto;
import com.admin.common.dto.ForwardChainProbeStatus;
import com.admin.common.dto.ForwardChainProbeStatus.State;
import com.admin.common.annotation.SerializeNodePorts;
import com.admin.common.dto.GostDto;
import com.admin.common.exception.ForwardValidationException;
import com.admin.common.lang.R;
import com.admin.common.utils.ForwardChainTargets;
import com.admin.common.utils.ForwardChainSelection;
import com.admin.common.utils.ForwardLoopGuard;
import com.admin.common.utils.GostUtil;
import com.admin.common.utils.UdpEchoKeyUtil;
import com.admin.common.utils.WebSocketServer;
import com.admin.entity.ForwardChain;
import com.admin.entity.Node;
import com.admin.mapper.ForwardChainMapper;
import com.admin.service.segment.*;
import com.admin.service.ForwardChainService;
import com.admin.service.ForwardChainProbeExecutor;
import com.admin.service.NodePortUsageService;
import com.admin.service.NodeService;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONObject;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import javax.annotation.Resource;
import java.util.*;
import java.util.stream.Collectors;
import com.admin.service.nft.ChainPlanCompiler;
import com.admin.service.nft.ChainLeaseRecoveryService;
import com.admin.common.utils.NftProbeScope;
import com.admin.service.nft.DomainDeployment;
import static com.admin.service.nft.ChainPlanCompiler.sha256Hex;
import static com.admin.service.nft.ChainPlanCompiler.allocateStagePort;
import static com.admin.service.nft.ChainPlanCompiler.stageEndpointName;
import static com.admin.service.nft.ChainPlanCompiler.pathName;

@Slf4j
@Service
public class ForwardChainServiceImpl extends ServiceImpl<ForwardChainMapper, ForwardChain> implements ForwardChainService {
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.admin.service.nft.EngineSwitchService switches;

    private static final int DEFAULT_PROBE_INTERVAL_MS = 300000;
    private static final int DEFAULT_PROBE_TIMEOUT_MS = 3000;
    private static final int DEFAULT_SWITCH_THRESHOLD_MS = 1000;
    private static final String PATH_KEPT_MESSAGE = "手动探测完成，保持当前路径";
    private static final String PATH_SWITCHED_MESSAGE = "手动探测完成，已切换路径";
    private static final String NO_PATH_MESSAGE = "所有路径均不可用，保留当前路径";
    private static final long RETIRED_ENDPOINT_PORT_GRACE_MS = com.admin.service.nft.NodePortReservationService.CHAIN_PORT_GRACE_MS;
    @javax.annotation.Resource private ChainLeaseRecoveryService chainRecovery;
    @Resource private DomainDeployment domains;
    @javax.annotation.Resource private org.springframework.jdbc.core.JdbcTemplate journal;
    @javax.annotation.Resource private com.admin.service.ForwardIntentService intents;
    @javax.annotation.Resource private org.springframework.transaction.support.TransactionTemplate transactions;

    private static final String SERVICE_PREFIX = "fc_";
    private static final String UDP_STUN = "udp_stun";
    private static final String UDP_ECHO = "udp_echo";
    private static final int UDP_ECHO_PORT = 19302;
    private final SegmentStore segments = new SegmentStore();

    @Override
    public R topology(Long id, String known, String snapshot, String edge, Integer cursor) {
        if (id == null) return R.err("缺少转发链ID");
        ForwardChain chain = getById(id);
        if (chain == null) return R.err("转发链不存在");
        if (hasJournal(id)) return R.err("链资源正在协调");
        return segments.read(chain, known, snapshot, edge, cursor, lastBusinessTarget(chain));
    }

    @Resource private NodeService nodeService;
    @Resource private NodePortUsageService portUsageService;
    @Resource private ForwardChainProbeExecutor probeExecutor;

    @Override
    public R listChains(Long currentAdminId) {
        // A terminal probe status is published only after the corresponding database update.
        Map<Long, ForwardChainProbeStatus> probeStatuses = probeExecutor.manualStatusSnapshot();
        List<ForwardChain> chains = baseMapper.selectDisplayList();
        if (chains.stream().anyMatch(chain -> chain.getUserId() == null)) {
            // Older rows did not record a creator. Assign them once to the authenticated administrator.
            update(new LambdaUpdateWrapper<ForwardChain>().isNull(ForwardChain::getUserId)
                    .set(ForwardChain::getUserId, currentAdminId));
            chains = baseMapper.selectDisplayList();
        }
        for (ForwardChain chain : chains) {
            chain.setTopologySummary(segments.summary(chain));
            chain.setManualProbe(probeStatuses.get(chain.getId()));
            chain.setLastBusinessTarget(lastBusinessTarget(chain));
        }
        if (engineDeploymentService != null) {
            Map<Long, Long> revisions = new HashMap<>();
            for (ForwardChain chain : chains) {
                if (Objects.equals(chain.getStatus(), 1) && "nftables".equals(chain.getEffectiveEngine()))
                    revisions.put(chain.getId(), chain.getConfirmedRev());
            }
            var issues = engineDeploymentService.leaseIssues("chain", revisions);
            var ops = engineDeploymentService.latestOperationsByOwnerKind("chain");
            var tasks = switches == null ? java.util.Map.<Long, com.alibaba.fastjson2.JSONObject>of()
                    : switches.list("chain", chains.stream().map(ForwardChain::getId).toList());
            for (ForwardChain chain : chains) {
                var task = com.admin.service.nft.EngineSwitchService.current(tasks.get(chain.getId()), chain.getDesiredRev(), chain.getStatus());
                chain.setSwitchTask(task);
                boolean switching = task != null && task.getBooleanValue("pending");
                String issue = issues.get(chain.getId());
                if (ChainLeaseRecoveryService.recovering(chain.getPendingOperation())
                        && !"USAGE_PENDING".equals(issue)) issue = "RECOVERING";
                chain.setNftLeaseIssue(switching && "UNCONFIRMED".equals(issue) ? null : issue);
                var op = ops.get(chain.getId());
                if (op != null && !("FAILED".equals(op.getPhase())
                        && "gost".equals(chain.getEffectiveEngine()) && !"nftables".equals(chain.getChainEngine())
                        && (Objects.equals(chain.getStatus(),1) || Objects.equals(chain.getStatus(),0)))) {
                    chain.setEngineOperationId(op.getOpId());
                    chain.setEngineOperationPhase(op.getPhase());
                }
                if (switching) {
                    chain.setEngineOperationPhase("SWITCHING");
                }
            }
        }
        return R.ok(chains);
    }

    private String lastBusinessTarget(ForwardChain chain) {
        if (!Objects.equals(chain.getStatus(), 1) || chain.getPendingOperation() != null
                || !("round".equals(chain.getStrategy()) || "rand".equals(chain.getStrategy()))) return null;
        try {
            return observedExitTarget(chain, JSON.parseArray(chain.getPathsJson()));
        } catch (com.alibaba.fastjson2.JSONException | ClassCastException | NumberFormatException ignored) {
            // An incomplete legacy path must not prevent the other cards from loading.
            return null;
        }
    }

    private String observedExitTarget(ForwardChain chain, JSONArray paths) {
        Integer index = chain.getSelectedPathIndex();
        if (paths == null || index == null || index < 0 || index >= paths.size()) return null;
        JSONObject path = paths.getJSONObject(index);
        if (path == null || path.getBooleanValue("pathPending")) return null;
        JSONArray hops = path.getJSONArray("hops");
        if (hops == null || hops.isEmpty()) return null;
        JSONObject exit = hops.getJSONObject(hops.size() - 1);
        if (exit == null || exit.getLong("nodeId") == null) return null;
        long node = exit.getLongValue("nodeId");
        String endpoint = Objects.requireNonNullElseGet(exit.getString("endpointName"), () -> endpointName(chain.getId(), node));
        String reported = WebSocketServer.lastBusinessTarget(node, endpoint);
        if (reported == null) return null;
        return ForwardChainTargets.effectiveTargets(chain).stream()
                .filter(target -> ForwardChainTargets.endpointKey(target).equals(ForwardChainTargets.endpointKey(reported)))
                .findFirst().orElse(null);
    }

    @Override
    public R requestProbe(Long id) {
        if (id == null) return R.err("缺少转发链ID");
        if (hasJournal(id)) return R.err("转发链正在协调节点资源");
        ForwardChain chain = getOne(new LambdaQueryWrapper<ForwardChain>()
                .select(ForwardChain::getStatus).eq(ForwardChain::getId, id));
        if (chain == null) return R.err("转发链不存在");
        if (!Objects.equals(chain.getStatus(), 1)) return R.err("转发链已暂停，请启用后再探测");
        ForwardChainProbeStatus request = probeExecutor.submitManual(id, () -> runProbeCycle(id));
        return request.state() == State.BUSY ? R.err(request.message()) : R.ok(request);
    }

    @Override
    @Transactional
    public R updateOrder(List<Long> ids) {
        if (ids == null || ids.isEmpty()) return R.err("缺少转发链排序数据");
        Set<Long> requestedIds = new HashSet<>(ids);
        if (requestedIds.contains(null) || requestedIds.size() != ids.size()) {
            return R.err("转发链排序数据无效");
        }
        List<Long> currentIds = baseMapper.lockChainIds();
        if (currentIds.size() != ids.size() || !requestedIds.containsAll(currentIds)) {
            return R.err("转发链列表已变更，请刷新后重试");
        }
        baseMapper.updateDisplayOrder(ids);
        return R.ok();
    }

    @Override
    @SerializeNodePorts
    public synchronized R createChain(ForwardChainDto dto, Long userId) {
        String error = validate(dto, null);
        if (error != null) return R.err(error);
        String blocked = deploymentBlock(dto);
        if (blocked != null) return R.err(blocked);
        ForwardChain chain = new ForwardChain();
        chain.setUserId(userId);
        copySettings(dto, chain);
        chain.setPathsJson("[]");
        chain.setEndpointPortsJson("{}");
        chain.setSelectedPathIndex(0);
        chain.setLastProbeTime(0L);
        chain.setInFlow(0L);
        chain.setOutFlow(0L);
        chain.setStatus(1);
        long now = System.currentTimeMillis();
        chain.setCreatedTime(now);
        chain.setUpdatedTime(now);
        R checked = checkChainDomains(chain, Map.of(), null, null);
        if (checked != null) return checked;
        transactions.executeWithoutResult(tx -> {
            if (!save(chain)) throw new IllegalStateException("保存转发链失败");
            beginJournal(chain,"create",null);
        });
        R deployed = deploy(chain);
        if (deployed.getCode() != 0) return pending(chain,deployed.getMsg());
        clearJournal(chain.getId());
        return R.ok(getById(chain.getId()));
    }

    @Override
    @SerializeNodePorts
    public synchronized R updateChain(ForwardChainDto dto) {
        if (dto.getId() == null) return R.err("缺少转发链ID");
        ForwardChain existing = getById(dto.getId());
        if (existing == null) return R.err("转发链不存在");
        String error = validate(dto, existing.getId());
        if (error != null) return R.err(error);
        if (hasJournal(existing.getId())) return pending(existing,"已有未完成的操作");
        if (engineDeploymentService != null && engineDeploymentService.awaitingConfirmation("chain", existing.getId()))
            return R.err(202, "前次部署尚待确认，暂不能继续修改");
        // A pause during the unlocked check must not turn the resumed
        // request into a paused edit or allow it to skip snapshot validation.
        boolean recheck = DomainDeployment.restoringChain() != null;
        if (recheck && (!Objects.equals(existing.getStatus(), 1)
                || !"nftables".equals(normalizeChainEngine(dto.getChainEngine(), existing.getChainEngine()))))
            return DomainDeployment.withoutDomainCheck();
        if (!recheck && sameSettings(dto, existing)) {
            String name = dto.getName().trim();
            if (!name.equals(existing.getName()) && !update(new LambdaUpdateWrapper<ForwardChain>()
                    .eq(ForwardChain::getId, existing.getId()).set(ForwardChain::getName, name))) return R.err("保存链名失败");
            return R.ok(getById(existing.getId()));
        }
        String blocked = deploymentBlock(dto);
        if (blocked != null) return R.err(blocked);
        var previousDto = new ForwardChainDto();
        previousDto.setInNodeId(existing.getInNodeId());
        previousDto.setHops(JSON.parseArray(existing.getHopsJson(),ForwardChainDto.Hop.class));
        String oldBlock = deploymentBlock(previousDto);
        if (oldBlock != null) return R.err(oldBlock);
        if (!canDeployIngress(existing, existing.getInNodeId()) || !canDeployIngress(existing, dto.getInNodeId()))
            return R.err("入口节点不能确认创建时暂停，请升级原入口与目标入口后重试");
        ForwardChain old = JSON.parseObject(JSON.toJSONString(existing), ForwardChain.class);
        if ("nftables".equals(old.getEffectiveEngine())
                && "gost".equals(normalizeChainEngine(dto.getChainEngine(), old.getChainEngine()))) {
            copySettings(dto, existing);
            existing.setSelectedPathIndex(remapSelectedPath(old, existing));
            return startGostSwitch(old, existing, false);
        }
        Map<Long, Map<Integer, Long>> retiredPorts = readRetiredPorts(old);
        Map<Long, Set<Integer>> oldEndpointPorts = readEndpointPorts(old);
        retirePorts(retiredPorts, oldEndpointPorts, System.currentTimeMillis() + RETIRED_ENDPOINT_PORT_GRACE_MS);
        if (!Objects.equals(old.getStatus(),0) && "nftables".equals(normalizeChainEngine(dto.getChainEngine(), old.getChainEngine()))) {
            ForwardChain candidate = JSON.parseObject(JSON.toJSONString(old), ForwardChain.class);
            copySettings(dto,candidate);
            candidate.setSelectedPathIndex(remapSelectedPath(old,candidate));
            candidate.setPathsJson("[]");
            candidate.setEndpointPortsJson("{}");
            R checked = checkChainDomains(candidate, activeRetiredPorts(retiredPorts), null, old);
            if (checked != null) return checked;
        }
        boolean toNft = "gost".equals(old.getEffectiveEngine()) && "nftables".equals(dto.getChainEngine());
        if (toNft && switches != null) {
            transactions.executeWithoutResult(tx -> {
                beginJournal(old, "edit", old);
                switches.begin("chain", old.getId(), false, old.getDesiredRev());
            });
        } else beginJournal(existing, "edit", old);
        if (Objects.equals(old.getStatus(), 0)
                && ("nftables".equals(old.getEffectiveEngine()) || "nftables".equals(dto.getChainEngine()))) {
            if ("nftables".equals(old.getEffectiveEngine()) && engineDeploymentService != null) {
                R retireRes = engineDeploymentService.retireForwardChain(existing.getId(), false);
                if (retireRes.getCode() != 0) return pending(existing, "旧配置尚未清理，请稍后重试：" + retireRes.getMsg());
            }
            if (!drain(existing.getId())) return pending(existing, "旧配置尚未清理，将恢复原配置");
            copySettings(dto, existing);
            existing.setSelectedPathIndex(remapSelectedPath(old, existing));
            finishPausedEdit(existing, retiredPorts);
            return R.ok(getById(existing.getId()));
        }
        if ("nftables".equals(old.getEffectiveEngine()) && engineDeploymentService != null) {
            R retireRes = engineDeploymentService.retireForwardChain(existing.getId(), false);
            if (retireRes.getCode() != 0) return pending(existing, "旧配置尚未清理，将恢复原配置：" + retireRes.getMsg());
        }
        boolean udpHandoff = toNft && Objects.equals(old.getInNodeId(), dto.getInNodeId())
                && Objects.equals(old.getInPort(), dto.getInPort());
        if (!drain(existing.getId(), udpHandoff)) return pending(existing,"旧配置尚未清理，将恢复原配置");
        copySettings(dto, existing);
        int previousPath = remapSelectedPath(old, existing);
        existing.setPathsJson("[]");
        existing.setEndpointPortsJson("{}");
        existing.setSelectedPathIndex(previousPath);
        existing.setLastProbeTime(0L);
        existing.setUpdatedTime(System.currentTimeMillis());
        updateById(existing);
        // GOST can take a short time to release a listener after DeleteService.
        // Avoid rebinding the just-removed ports while deploying the replacement.
        if (toNft && switches != null) switches.stage("chain", old.getId(), "DEPLOYING_NFT");
        R deployed = deploy(existing, activeRetiredPorts(retiredPorts));
        if (deployed.getCode() != 0) {
            if (deployed.getCode() == 202) return pending(existing, deployed.getMsg());
            return pending(existing,"新配置下发失败，将清理候选并恢复旧配置：" + deployed.getMsg());
        }
        ForwardChain refreshed = getById(existing.getId());
        if (refreshed != null) {
            existing = refreshed;
        }
        persistRetiredPorts(existing, retiredPorts);
        updateById(existing);
        clearJournal(existing.getId());
        return R.ok(getById(existing.getId()));
    }

    @Override
    @SerializeNodePorts
    public synchronized R deleteChain(Long id) {
        ForwardChain chain = getById(id);
        if (chain == null) return R.err("转发链不存在");
        String phase = hasJournal(id) ? kind(id) : null;
        if (phase == null) beginJournal(chain,"delete",null);
        else if (ChainLeaseRecoveryService.recovering(phase)) cancelRecovery(chain, phase, "delete");
        else if (GOST_SWITCH.contains(phase)) journal.update("UPDATE chain_cleanup SET kind='delete' WHERE chain_id=?", id);
        else if (!"delete".equals(phase)) return pending(chain,"请等待原操作完成");
        if (engineDeploymentService != null) {
            if (engineDeploymentService.awaitingConfirmation("chain",id)) return pending(chain,"请等待发布结果核实");
            R retireRes = engineDeploymentService.retireForwardChain(id, true);
            if (retireRes.getCode() != 0) return pending(chain, "删除已受理，等待 nftables 节点回收");
        }
        if (!drain(id)) return pending(chain,"删除已受理");
        finishRemoval(id);
        return R.ok();
    }

    @Override
    @SerializeNodePorts(boundedWait = true)
    public synchronized R setStatus(Long id, Integer status) {
        if (status == null || (status != 0 && status != 1)) return R.err("状态值无效");
        ForwardChain chain = getById(id);
        if (chain == null) return R.err("转发链不存在");
        if (hasJournal(id)) {
            String phase = kind(id);
            if (status == 0 && ChainLeaseRecoveryService.recovering(phase)) {
                cancelRecovery(chain, phase, "pause");
                return pending(chain, "已取消自动恢复，等待整链阻断确认");
            }
            if (status != 0 || !GOST_SWITCH.contains(phase)) return pending(chain,"正在协调节点资源");
            // Both the desired and the fallback configuration must remain paused.
            ForwardChain saved = savedChain(id);
            saved.setStatus(0);
            transactions.executeWithoutResult(tx -> {
                journal.update("UPDATE forward_chain SET status=0 WHERE id=?", id);
                changeJournal(id, phase, saved);
            });
            probeExecutor.cancelQueued(id);
            return continueGostSwitch(id, phase);
        }
        if (engineDeploymentService!=null && engineDeploymentService.awaitingConfirmation("chain",id))
            return R.err(202,"前次部署尚未确认");
        if (Objects.equals(status, chain.getStatus())) return R.ok(chain);
        if (DomainDeployment.rechecking() && !"nftables".equals(chain.getEffectiveEngine()))
            return DomainDeployment.withoutDomainCheck();
        Node entry = nodeService.getById(chain.getInNodeId());
        if (entry == null) return R.err("入口节点不存在");
        if ("nftables".equals(chain.getEffectiveEngine()) && engineDeploymentService != null) {
            if (status == 0) {
                beginJournal(chain,"pause",chain);
                R fenceRes = engineDeploymentService.fenceForwardChain(chain, true);
                if (fenceRes.getCode() != 0) return fenceRes;
            } else {
                if (engineEligibilityService != null) {
                    var pf = engineEligibilityService.preflightChain(checkDto(chain), chain.getId());
                    if (!pf.isEligible()) {
                        return R.err(pf.getReasons().isEmpty() ? "当前转发链不满足全链路 nftables 准入条件" : String.join("；", pf.getReasons()));
                    }
                }
                ForwardChain candidate = JSON.parseObject(JSON.toJSONString(chain), ForwardChain.class);
                candidate.setStatus(1);
                R checked = checkChainDomains(candidate, Map.of(), null, chain);
                if (checked != null) return checked;
                beginJournal(chain,"resume",chain);
                // A paused generation cannot accept further packets. Remove only its owned conntrack entries before reusing listeners.
                R retireRes = engineDeploymentService.retireForwardChain(id, true);
                if (retireRes.getCode() == 202)
                    return R.err(202, retireRes.getMsg() + "，转发链仍处于暂停状态，请待清理完成后重新启用");
                if (retireRes.getCode() != 0) return retireRes;
                chain.setStatus(1);
                R depRes = deploy(chain);
                if (depRes.getCode() != 0) return depRes;
            }
            segments.invalidate(id);
            chain.setStatus(status);
            chain.setUpdatedTime(System.currentTimeMillis());
            update(new com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<ForwardChain>().eq("id", id)
                    .set("status", status).set(status == 1, "last_probe_time", 0L).set("updated_time", chain.getUpdatedTime()));
            clearJournal(id);
            if (status == 0) probeExecutor.cancelQueued(id);
            return R.ok(getById(id));
        }
        GostDto result = status == 1
                ? GostUtil.ResumeService(entry.getId(), SERVICE_PREFIX + id)
                : GostUtil.PauseService(entry.getId(), SERVICE_PREFIX + id);
        // Older panels recorded a paused GOST chain without creating its services.
        // A transport timeout is not proof of absence.
        if (status == 1 && result != null && Objects.equals(result.getCode(), 404)
                && "gost".equals(chain.getChainEngine()) && Objects.equals(chain.getStatus(), 0)) {
            if (!canDeployIngress(chain, entry.getId())) return R.err("入口节点不能确认暂停创建");
            beginJournal(chain, "edit", chain);
            if (!drain(id)) return pending(chain, "正在清理旧服务以重建暂停配置");
            R rebuilt = deploy(chain, activeRetiredPorts(readRetiredPorts(chain)));
            if (rebuilt.getCode() != 0) return pending(chain, "正在重建暂停配置 " + rebuilt.getMsg());
            transactions.executeWithoutResult(tx -> {
                if (engineDeploymentService != null) engineDeploymentService.confirmGost("chain", id, chain.getDesiredRev());
                clearJournal(id);
            });
            result = GostUtil.ResumeService(entry.getId(), SERVICE_PREFIX + id);
        }
        if (!success(result)) return R.err(result == null ? "节点无响应" : result.getMsg());
        segments.invalidate(id);
        chain.setStatus(status);
        chain.setUpdatedTime(System.currentTimeMillis());
        update(new com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<ForwardChain>().eq("id", id)
                .set("status", status).set(status == 1, "last_probe_time", 0L).set("updated_time", chain.getUpdatedTime()));
        if (status == 0) probeExecutor.cancelQueued(id);
        return R.ok(getById(id));
    }

    private String validate(ForwardChainDto dto, Long excludeId) {
        if (dto.getInNodeId() == null) return "入口节点必填";
        if (dto.getHops() == null || dto.getHops().isEmpty()) return "至少配置一个跳点";
        ForwardChain existing = excludeId == null ? null : getById(excludeId);
        if ((dto.getRemoteAddr() == null || dto.getRemoteAddr().isBlank())
                && ForwardChainTargets.effectiveTargets(existing).size() > 1) {
            return "编辑多目标转发链需要完整目标地址列表，请刷新客户端后重试";
        }
        List<String> targets;
        try {
            targets = ForwardChainTargets.normalizeTargets(dto.getRemoteAddr(), dto.getTargetHost(), dto.getTargetPort());
        } catch (ForwardValidationException e) {
            return e.getMessage();
        }
        dto.setRemoteAddr(String.join(",", targets));
        dto.setTargetHost(ForwardChainTargets.extractHost(targets.get(0)));
        dto.setTargetPort(ForwardChainTargets.extractPort(targets.get(0)));
        if (targets.size() == 1) {
            dto.setStrategy("fifo");
        } else {
            String strategy = dto.getStrategy() == null || dto.getStrategy().isBlank() ? "fifo" : dto.getStrategy().trim();
            if (!Arrays.asList("fifo", "round", "rand", "latency").contains(strategy)) {
                return "目标负载策略仅支持主备、轮询、随机或最低延迟";
            }
            dto.setStrategy(strategy);
        }
        if (dto.getProbeIntervalMs() == null) dto.setProbeIntervalMs(DEFAULT_PROBE_INTERVAL_MS);
        if (dto.getProbeTimeoutMs() == null) dto.setProbeTimeoutMs(DEFAULT_PROBE_TIMEOUT_MS);
        if (dto.getSwitchThresholdMs() == null) dto.setSwitchThresholdMs(DEFAULT_SWITCH_THRESHOLD_MS);
        if (dto.getProbeIntervalMs() < ForwardChainDto.MIN_PROBE_INTERVAL_MS || dto.getProbeIntervalMs() > 3600000) return "探测间隔必须在5秒到60分钟之间";
        if (dto.getProbeTimeoutMs() < 1000 || dto.getProbeTimeoutMs() > 5000) return "探测超时必须在1秒到5秒之间";
        if (dto.getSwitchThresholdMs() < 1 || dto.getSwitchThresholdMs() > dto.getProbeTimeoutMs()) return "切换阈值必须在1毫秒到探测超时时间之间";
        if (!Arrays.asList("tls", "quic", "tcp", "udp").contains(dto.getProtocol())) return "节点链路协议仅支持TLS、QUIC、TCP或UDP";
        String requestedEngine = normalizeChainEngine(dto.getChainEngine(), existing != null ? existing.getChainEngine() : "gost");
        if (requestedEngine == null) return "转发链引擎仅支持 gost 或 nftables";
        if ("nftables".equals(requestedEngine) && engineEligibilityService != null) {
            var pf = engineEligibilityService.preflightChain(dto, excludeId);
            if (!pf.isEligible()) {
                return pf.getReasons().isEmpty() ? "当前转发链不满足全链路 nftables 准入条件" : String.join("；", pf.getReasons());
            }
        }
        if (dto.getProbeMode() == null) {
            dto.setProbeMode(supportsUdpProbeMode(dto.getProtocol()) && existing != null && usesUdpProbe(existing)
                    ? existing.getProbeMode() : "tcp");
        }
        String probeMode = dto.getProbeMode();
        boolean udpProbe = UDP_STUN.equals(probeMode) || UDP_ECHO.equals(probeMode);
        if (!udpProbe && !"tcp".equals(probeMode)) return "探测方式仅支持 TCP 建连、UDP STUN 或 UDP 回显";
        if (udpProbe && !supportsUdpProbeMode(dto.getProtocol())) return "UDP 探测需要使用原生 UDP 或 QUIC 节点链路";
        if (targets.size() > 1 && "latency".equals(dto.getStrategy()) && UDP_STUN.equals(probeMode)) {
            return "UDP STUN 探测不测量业务目标延迟，最低延迟负载策略请改用 TCP 建连或 UDP 回显探测";
        }
        if (dto.getUdpEchoPort() != null && (dto.getUdpEchoPort() < 1 || dto.getUdpEchoPort() > 65535)) {
            return "UDP 回显端口必须在1到65535之间";
        }
        if (existing != null && dto.getName() != null && sameSettings(dto, existing)) {
            dto.setInPort(existing.getInPort());
            return null;
        }
        Map<Long, Node> nftNodes = "nftables".equals(requestedEngine)
                ? ChainPlanCompiler.loadChainNodes(dto.getInNodeId(), dto.getHops(), nodeService::listByIds) : null;
        Node entry = nftNodes == null ? nodeService.getById(dto.getInNodeId()) : nftNodes.get(dto.getInNodeId());
        if (!usableNode(entry)) return "入口节点不存在或未连接";
        boolean quicProbe = udpProbe && "quic".equals(dto.getProtocol());
        if (quicProbe && !WebSocketServer.supportsProbe(dto.getInNodeId(), "quicUdpProbe")) return "请更新入口节点以支持 QUIC 路径 UDP 探测";
        if (udpProbe && !quicProbe && !supportsUdpProbe(entry, probeMode)) return udpProbeUpgradeMessage(entry, probeMode);
        boolean multiTarget = targets.size() > 1;
        if (multiTarget && UDP_ECHO.equals(probeMode) && ForwardChainTargets.distinctHosts(targets).size() > 1
                && !WebSocketServer.supportsChainMultiTarget(dto.getInNodeId())) {
            return multiTargetUpgradeMessage(entry);
        }
        Map<Long, Set<Integer>> usedPorts = new HashMap<>();
        mergePorts(usedPorts, portUsageService.collectUsedPorts(null, excludeId));
        // An update may move the entry onto a former hop; its listeners are still active until teardown.
        if (existing != null) mergePorts(usedPorts, readEndpointPorts(existing));
        Set<Integer> usedEntryPorts = new HashSet<>(usedPorts.getOrDefault(dto.getInNodeId(), Collections.emptySet()));
        Set<Integer> forbiddenEntryPorts = ForwardLoopGuard.forbiddenPorts(dto.getRemoteAddr(), entry, -1L);
        if (dto.getInPort() == null) {
            // Preserve an unchanged entry on edit; new entries take the first free port in the node's range.
            if (existing != null && Objects.equals(existing.getInNodeId(), dto.getInNodeId())
                    && existing.getInPort() != null
                    && !usedEntryPorts.contains(existing.getInPort())
                    && !forbiddenEntryPorts.contains(existing.getInPort())) {
                dto.setInPort(existing.getInPort());
            } else {
                for (int port = entry.getPortSta(); port <= entry.getPortEnd(); port++) {
                    if (!usedEntryPorts.contains(port) && !forbiddenEntryPorts.contains(port)) { dto.setInPort(port); break; }
                }
            }
            if (dto.getInPort() == null) return "入口节点可用端口已用尽，无法自动分配";
        }
        if (dto.getInPort() < entry.getPortSta() || dto.getInPort() > entry.getPortEnd()) return "入口监听端口不在节点可用端口范围内";
        if (forbiddenEntryPorts.contains(dto.getInPort())) return "入口监听端口与本机转发目标相同，会导致循环转发，请更换端口或目标地址";
        if (usedEntryPorts.contains(dto.getInPort())) return "该节点上的入口端口已被转发服务或转发链占用，请选择其他端口";
        Set<Long> seenAcrossHops = new HashSet<>();
        Map<Long, Node> candidates = new HashMap<>();
        List<ForwardChainDto.Hop> hops = dto.getHops();
        for (int hopIndex = 0; hopIndex < hops.size(); hopIndex++) {
            ForwardChainDto.Hop hop = hops.get(hopIndex);
            boolean exitHop = hopIndex == hops.size() - 1;
            if (hop == null || hop.getNodeIds() == null || hop.getNodeIds().isEmpty()) return "每一跳至少选择一个候选节点";
            Set<Long> seenInHop = new HashSet<>();
            for (Long nodeId : hop.getNodeIds()) {
                if (nodeId == null || !seenInHop.add(nodeId)) return "同一跳中不能重复选择节点";
                if (Objects.equals(nodeId, dto.getInNodeId())) return "候选跳点不能与入口节点相同";
                Node candidate = nftNodes == null ? nodeService.getById(nodeId) : nftNodes.get(nodeId);
                if (!seenAcrossHops.add(nodeId)) return DisplayNames.node(candidate) + "不能在不同跳中重复使用";
                if (!usableNode(candidate)) return candidate == null ? "所选候选节点已不存在" : DisplayNames.node(candidate) + "未连接";
                if (quicProbe && exitHop && !WebSocketServer.supportsProbe(nodeId, "quicUdpProbe")) return "请更新出口节点 " + candidate.getName() + " 以支持 QUIC 路径 UDP 探测";
                if (udpProbe && !quicProbe && !supportsUdpProbe(candidate, probeMode)) return udpProbeUpgradeMessage(candidate, probeMode);
                if (exitHop && multiTarget && !WebSocketServer.supportsChainMultiTarget(nodeId)) {
                    return multiTargetUpgradeMessage(candidate);
                }
                if (exitHop) {
                    Long destinationId = candidate.getId() != null ? candidate.getId() : nodeId;
                    Set<Integer> forbiddenExitPorts = ForwardLoopGuard.forbiddenPorts(dto.getRemoteAddr(), candidate, destinationId);
                    if (!forbiddenExitPorts.isEmpty()) {
                        usedPorts.computeIfAbsent(nodeId, k -> new HashSet<>()).addAll(forbiddenExitPorts);
                    }
                }
                candidates.put(nodeId, candidate);
            }
        }
        return validatePortCapacity(dto, candidates, usedPorts, udpProbe, "nftables".equals(requestedEngine), targets.size());
    }

    private String validatePortCapacity(ForwardChainDto dto, Map<Long, Node> candidates,
                                        Map<Long, Set<Integer>> usedPorts, boolean udpProbe, boolean nft, int targetCount) {
        // nft uses an independent probe listener, also for TCP. A joint path/target
        // switch must never change the destination of another active suffix.
        boolean segmented = nft || "udp".equals(dto.getProtocol()) || "quic".equals(dto.getProtocol());
        int perSuffix = nft ? 1 + ChainPlanCompiler.portsPerSuffix(dto.getStrategy(), targetCount)
                : udpProbe && "udp".equals(dto.getProtocol()) ? 2 : 1;
        List<ForwardChainDto.Hop> hops = dto.getHops();
        int[] counts = ChainPlanCompiler.suffixesPerNode(hops);
        for (int i = hops.size() - 1; i >= 0; i--) {
            long portsPerNode = (long) perSuffix * (segmented ? counts[i] : 1);
            List<Long> nodeIds = hops.get(i).getNodeIds();
            for (Long id : nodeIds) {
                Node node = candidates.get(id);
                int start = node.getPortSta();
                int end = node.getPortEnd();
                int free = end - start + 1;
                for (int used : usedPorts.getOrDefault(id, Collections.emptySet())) {
                    if (used >= start && used <= end) free--;
                }
                if (free < portsPerNode) {
                    return "节点 " + node.getName() + " 可用端口不足，无法" + (udpProbe ? "部署 UDP 探测" : "重新部署转发链")
                            + (nft ? "，需要 " + portsPerNode + " 个端口，可用 " + free + " 个" : "");
                }
            }
        }
        return null;
    }

    private boolean usableNode(Node node) {
        return node != null && node.getStatus() != null && node.getStatus() == 1 && node.getServerIp() != null && !node.getServerIp().trim().isEmpty();
    }

    private boolean supportsUdpProbe(Node node, String probeMode) {
        return UDP_ECHO.equals(probeMode)
                ? WebSocketServer.supportsUdpEchoProbe(node.getId()) && WebSocketServer.supportsUdpEchoAuth(node.getId())
                : WebSocketServer.supportsUdpStunProbe(node.getId());
    }

    private String udpProbeUpgradeMessage(Node node, String probeMode) {
        String label = UDP_ECHO.equals(probeMode) ? "UDP 回显" : "UDP STUN";
        return "节点 " + node.getName() + " 尚不支持 " + label + " 探测，请更新节点程序";
    }

    private String multiTargetUpgradeMessage(Node node) {
        return "节点 " + node.getName() + " 尚不支持多目标转发链，请更新节点程序";
    }

    private static JSONObject chainTargetHealth(ForwardChain chain, boolean tcp) {
        return GostUtil.buildChainTargetHealth(chain.getProtocol(), chain.getProbeMode(), chain.getUdpEchoPort(),
                Objects.requireNonNullElse(chain.getProbeIntervalMs(), DEFAULT_PROBE_INTERVAL_MS),
                Objects.requireNonNullElse(chain.getProbeTimeoutMs(), DEFAULT_PROBE_TIMEOUT_MS),
                Objects.requireNonNullElse(chain.getSwitchThresholdMs(), DEFAULT_SWITCH_THRESHOLD_MS),
                tcp, tcp ? null : UdpEchoKeyUtil.getEchoKey());
    }

    private static String normalizeStrategy(String strategy) {
        return strategy == null || strategy.isBlank() ? "fifo" : strategy.trim();
    }

    private boolean sameSettings(ForwardChainDto dto, ForwardChain chain) {
        ForwardChain requested = new ForwardChain();
        copySettings(dto, requested);
        if (requested.getInPort() == null) requested.setInPort(chain.getInPort());
        return sameRoute(requested, chain) && sameTargetsForRename(requested, chain)
                && Objects.equals(requested.getProbeMode(), chain.getProbeMode())
                && Objects.equals(requested.getUdpEchoPort(), normalizeUdpEchoPort(chain.getUdpEchoPort()))
                && Objects.equals(requested.getProbeIntervalMs(), chain.getProbeIntervalMs())
                && Objects.equals(requested.getProbeTimeoutMs(), chain.getProbeTimeoutMs())
                && Objects.equals(requested.getSwitchThresholdMs(), chain.getSwitchThresholdMs())
                && Objects.equals(normalizeChainEngine(dto.getChainEngine(), chain.getChainEngine()),
                        normalizeChainEngine(chain.getChainEngine(), "gost"));
    }

    private boolean sameTargetsForRename(ForwardChain requested, ForwardChain stored) {
        if (stored.getTargetHost() == null || stored.getTargetPort() == null) return false;
        List<String> requestedKeys = ForwardChainTargets.effectiveTargets(requested).stream()
                .map(ForwardChainTargets::endpointKey).toList();
        List<String> storedKeys = ForwardChainTargets.effectiveTargets(stored).stream()
                .map(ForwardChainTargets::endpointKey).toList();
        String storedPrimary = ForwardChainTargets.formatAddress(stored.getTargetHost().trim(), stored.getTargetPort());
        if (requestedKeys.isEmpty() || !requestedKeys.equals(storedKeys)
                || !requestedKeys.get(0).equals(ForwardChainTargets.endpointKey(storedPrimary))) return false;

        String strategy = normalizeStrategy(stored.getStrategy());
        if (Objects.equals(requested.getStrategy(), strategy)) return true;
        // The form derives FIFO for a single effective endpoint. A legacy list
        // containing aliases can still carry its original multi-target strategy.
        return requestedKeys.size() == 1 && "fifo".equals(requested.getStrategy())
                && Set.of("round", "rand", "latency").contains(strategy)
                && stored.getRemoteAddr() != null
                && Arrays.stream(stored.getRemoteAddr().split(",")).filter(part -> !part.isBlank()).limit(2).count() == 2;
    }

    private void copySettings(ForwardChainDto dto, ForwardChain chain) {
        chain.setName(dto.getName().trim());
        chain.setInNodeId(dto.getInNodeId());
        chain.setInPort(dto.getInPort());
        chain.setTargetHost(dto.getTargetHost().trim());
        chain.setTargetPort(dto.getTargetPort());
        chain.setRemoteAddr(dto.getRemoteAddr());
        chain.setStrategy(normalizeStrategy(dto.getStrategy()));
        chain.setProtocol(dto.getProtocol() == null ? "tls" : dto.getProtocol());
        String eng = normalizeChainEngine(dto.getChainEngine(), chain.getChainEngine() != null ? chain.getChainEngine() : "gost");
        chain.setChainEngine(eng != null ? eng : "gost");
        if (chain.getEffectiveEngine() == null) chain.setEffectiveEngine("gost");
        chain.setProbeMode(dto.getProbeMode());
        chain.setUdpEchoPort(normalizeUdpEchoPort(dto.getUdpEchoPort()));
        chain.setHopsJson(JSON.toJSONString(dto.getHops()));
        chain.setProbeIntervalMs(dto.getProbeIntervalMs());
        chain.setProbeTimeoutMs(dto.getProbeTimeoutMs());
        chain.setSwitchThresholdMs(dto.getSwitchThresholdMs());
    }

    @SerializeNodePorts
    public synchronized R restoreGost(Long id, Long expectedRev) {
        ForwardChain chain = getById(id);
        if (chain == null || !Objects.equals(chain.getDesiredRev(), expectedRev))
            return R.err(409, "转发链状态已变更");
        String phase = hasJournal(id) ? kind(id) : null;
        boolean replacingRecovery = ChainLeaseRecoveryService.recovering(phase);
        if (phase != null && !replacingRecovery) return GOST_SWITCH.contains(phase)
                ? pending(chain, "正在迁回 GOST") : R.err(409, "转发链状态已变更");
        if (engineDeploymentService.awaitingConfirmation("chain", id)) return R.err(202, "原部署尚待核实");
        if ("gost".equals(chain.getEffectiveEngine()) && "nftables".equals(chain.getChainEngine())) {
            R cleanup = engineDeploymentService.retireForwardChain(id, true);
            if (cleanup.getCode() != 0) return cleanup;
            return update(new com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<ForwardChain>()
                    .eq("id", id).eq("desired_rev", expectedRev).eq("effective_engine", "gost")
                    .set("chain_engine", "gost").set("updated_time", System.currentTimeMillis()))
                    ? R.ok(getById(id)) : R.err(409, "转发链状态已变更");
        }
        if (!"nftables".equals(chain.getEffectiveEngine())) return R.err(409, "转发链状态已变更");
        if (!canDeployIngress(chain, chain.getInNodeId())) return R.err("节点无法确认暂停创建");
        ForwardChain recovery = JSON.parseObject(JSON.toJSONString(chain), ForwardChain.class);
        // A draining node can no longer pass NFT preflight. An explicit migration may
        // take over its recovery journal only after the last candidate is accounted for.
        if (replacingRecovery && !chainRecovery.permitted(id))
            return R.err(409, "请先核实账号和转发链状态");
        return startGostSwitch(chain, recovery, replacingRecovery);
    }

    // "restore" was already used by admin rollback. Keep it readable on upgrade.
    // While retiring, previous_config holds the destination and the row holds the source.
    // Swap both in one transaction before the first GOST command, so either side can
    // be reconstructed after a restart without losing ports or the selected path.
    private static final Set<String> GOST_SWITCH = Set.of("restore", "retire_gost", "open_gost", "retry_gost");

    private ForwardChainDto checkDto(ForwardChain chain) {
        ForwardChainDto checkDto = new ForwardChainDto();
        checkDto.setInNodeId(chain.getInNodeId());
        checkDto.setInPort(chain.getInPort());
        checkDto.setProtocol(chain.getProtocol());
        checkDto.setProbeMode(chain.getProbeMode());
        checkDto.setUdpEchoPort(chain.getUdpEchoPort());
        checkDto.setRemoteAddr(chain.getRemoteAddr());
        checkDto.setTargetHost(chain.getTargetHost());
        checkDto.setTargetPort(chain.getTargetPort());
        checkDto.setStrategy(chain.getStrategy());
        checkDto.setChainEngine("nftables");
        checkDto.setHops(JSON.parseArray(chain.getHopsJson(), ForwardChainDto.Hop.class));
        return checkDto;
    }

    /** Runs only after the out-of-lock node audit. The same lock protects edits, pause and delete. */
    @SerializeNodePorts(boundedWait = true)
    public synchronized R recoverExpiredChain(ChainLeaseRecoveryService.Proof proof) {
        long id = proof.chain().getId();
        ForwardChain current = getById(id);
        String phase = hasJournal(id) ? kind(id) : null;
        if (!Objects.equals(phase, proof.phase()) || !sameProbeState(proof.chain(), current)
                || !chainRecovery.stillValid(proof, current))
            return R.err(202, "等待整链状态核实");
        var dto = checkDto(current);
        if (deploymentBlock(dto) != null || !engineEligibilityService.preflightChain(dto, id).isEligible())
            return R.err(202, "等待链路重新满足部署条件");
        // An interrupted retire has already fenced and settled the old generation.
        // Finish it before DNS preflight so that the exit can retain its confirmed
        // addresses. The next pass must obtain a fresh proof for lease_deploy.
        if (ChainLeaseRecoveryService.RETIRE.equals(phase)) {
            R result = WebSocketServer.withProbeSessions(proof.sockets(), () -> retireForRecovery(current, proof));
            return result.getCode() == 0 ? R.err(202, "旧资源已清理，等待重新核实整链") : result;
        }
        R checked = checkChainDomains(current, Map.of(), proof, null);
        if (checked != null) return checked;
        return WebSocketServer.withProbeSessions(proof.sockets(),
                () -> deployNftChain(current, dto.getHops(), Map.of(), proof));
    }

    private R retireForRecovery(ForwardChain current, ChainLeaseRecoveryService.Proof proof) {
        long id = current.getId();
        String phase = proof.phase();
        if (phase == null) {
            phase = ChainLeaseRecoveryService.FENCE;
            beginJournal(current, phase, current);
            probeExecutor.cancelQueued(id);
        } else {
            ForwardChain saved = savedChain(id);
            if (saved == null || !sameProbeState(saved, current) || !Objects.equals(saved.getConfirmedRev(), current.getConfirmedRev()))
                return R.err(409, "恢复期间链路配置已变化");
        }
        if (ChainLeaseRecoveryService.FENCE.equals(phase)) {
            R result = engineDeploymentService.fenceForwardChain(current, true);
            if (result.getCode() != 0) return result;
            phase = ChainLeaseRecoveryService.SETTLE;
            advanceRecovery(id, ChainLeaseRecoveryService.FENCE, phase);
        }
        if (ChainLeaseRecoveryService.SETTLE.equals(phase)) {
            if (!chainRecovery.settled(proof, current)) return R.err(202, "等待入口计量结清");
            phase = ChainLeaseRecoveryService.RETIRE;
            advanceRecovery(id, ChainLeaseRecoveryService.SETTLE, phase);
        }
        if (ChainLeaseRecoveryService.RETIRE.equals(phase)) {
            R result = ChainPlanCompiler.parseTargets(String.join(",", ForwardChainTargets.effectiveTargets(current)), 0).hasDomain()
                    ? engineDeploymentService.retireForDomainRecovery(id, current.getConfirmedRev())
                    : engineDeploymentService.retireForwardChain(id, true);
            if (result.getCode() != 0) return result;
            advanceRecovery(id, phase, ChainLeaseRecoveryService.DEPLOY);
        }
        // Retire can span a reconnect or a billing flush. Never re-open an expired account,
        // replace an unsettled binding or deploy using an old capability snapshot.
        if (!chainRecovery.retired(id) || !chainRecovery.ready(proof)) return R.err(202, "等待整链计量及节点核实");
        return R.ok();
    }

    private void advanceRecovery(long id, String from, String to) {
        if (journal.update("UPDATE chain_cleanup SET kind=? WHERE chain_id=? AND kind=?", to, id, from) != 1)
            throw new IllegalStateException("整链恢复任务已变化");
    }

    // Supersede any uncertain candidate with a higher policy epoch. Keep cleanup durable
    // even if the panel goes down before a single node can acknowledge the stop.
    private void cancelRecovery(ForwardChain chain, String phase, String action) {
        long id = chain.getId(), epoch = chain.getPolicyEpoch() + 1;
        transactions.executeWithoutResult(tx -> {
            if (!update(new LambdaUpdateWrapper<ForwardChain>().eq(ForwardChain::getId, id)
                    .eq(ForwardChain::getPolicyEpoch, chain.getPolicyEpoch())
                    .set(ForwardChain::getStatus, 0).set(ForwardChain::getPolicyEpoch, epoch)))
                throw new IllegalStateException("取消恢复时链路版本已变化");
            advanceRecovery(id, phase, action);
        });
        probeExecutor.cancelQueued(id);
        engineDeploymentService.fenceRecoveryEntry(chain, epoch);
    }

    private boolean eligibleForRecovery(ForwardChain chain) {
        return !"nftables".equals(chain.getChainEngine()) ||
                engineEligibilityService != null && engineEligibilityService.preflightChain(checkDto(chain), chain.getId()).isEligible();
    }

    private R startGostSwitch(ForwardChain source, ForwardChain target, boolean replacingRecovery) {
        target.setChainEngine("gost");
        target.setEffectiveEngine(null);
        transactions.executeWithoutResult(tx -> {
            if (replacingRecovery) changeJournal(source.getId(), "restore", target);
            else beginJournal(source, "restore", target);
            if (switches != null) switches.begin("chain", source.getId(), true, source.getDesiredRev());
        });
        return continueGostSwitch(source.getId(), "restore");
    }

    private ForwardChain savedChain(long id) {
        return JSON.parseObject(journal.queryForObject(
                "SELECT previous_config FROM chain_cleanup WHERE chain_id=?", String.class, id), ForwardChain.class);
    }

    private void changeJournal(long id, String phase, ForwardChain snapshot) {
        if (journal.update("UPDATE chain_cleanup SET kind=?,previous_config=? WHERE chain_id=?",
                phase, JSON.toJSONString(snapshot), id) != 1) throw new IllegalStateException("切换记录已变更");
    }

    private R continueGostSwitch(long id, String phase) {
        ForwardChain current = getById(id);
        ForwardChain saved = savedChain(id);
        if (current == null || saved == null || !Objects.equals(saved.getId(), id)
                || !Objects.equals(current.getDesiredRev(), saved.getDesiredRev())) {
            return R.err(409, "转发链版本已变更，停止迁移");
        }
        boolean retiring = "restore".equals(phase) || "retire_gost".equals(phase);
        ForwardChain source = retiring ? current : saved;
        ForwardChain target = retiring ? saved : current;
        if ("restore".equals(phase)) {
            R fence = engineDeploymentService.fenceForwardChain(source, true);
            if (fence.getCode() != 0) return pending(source, fence.getMsg());
            changeJournal(id, "retire_gost", target);
        }
        if (retiring) {
            R retired = engineDeploymentService.retireForwardChain(id, true);
            if (retired.getCode() != 0) return pending(source, retired.getMsg());
        }
        var retiredPorts = readRetiredPorts(source);
        if (!retiring && "gost".equals(target.getEffectiveEngine())) {
            // Ingress was acknowledged just before a panel restart.
            if (Objects.equals(target.getStatus(), 0)
                    && !success(GostUtil.PauseService(target.getInNodeId(), SERVICE_PREFIX + id))) {
                return pending(target, "等待 GOST 暂停确认");
            }
            return finishGostSwitch(target, readRetiredPorts(target));
        }
        if (!drain(id)) return pending(current, "等待原探测或候选服务清理");
        if (retiring) {
            retirePorts(retiredPorts, readEndpointPorts(source), System.currentTimeMillis() + RETIRED_ENDPOINT_PORT_GRACE_MS);
            target.setPolicyEpoch(source.getPolicyEpoch());
            target.setEffectiveEngine(null);
            target.setPathsJson("[]");
            target.setEndpointPortsJson("{}");
            target.setLastProbeTime(0L);
            target.setUpdatedTime(System.currentTimeMillis());
            persistRetiredPorts(target, retiredPorts);
            transactions.executeWithoutResult(tx -> {
                if (!updateById(target)) throw new IllegalStateException("切换目标保存失败");
                changeJournal(id, "open_gost", source);
                if (switches != null) switches.stage("chain", id, "DEPLOYING_GOST");
            });
        } else {
            retiredPorts = readRetiredPorts(target);
        }
        var dto = new ForwardChainDto();
        dto.setInNodeId(target.getInNodeId());
        dto.setHops(JSON.parseArray(target.getHopsJson(), ForwardChainDto.Hop.class));
        String blocked = deploymentBlock(dto, id);
        if (blocked != null) return pending(target, blocked);
        if (!canDeployIngress(target, target.getInNodeId())) return pending(target, "等待入口确认暂停创建能力");
        JSONArray paths = JSON.parseArray(source.getPathsJson());
        JSONObject prior = sameTopology(source, target) && paths != null && !paths.isEmpty()
                ? paths.getJSONObject(validPathIndex(source, paths)) : null;
        R result = deploy(target, activeRetiredPorts(retiredPorts), prior);
        if (result.getCode() != 0) {
            // Only fall back after a clean retry. A draining node must not be switched back to nftables.
            if ("retry_gost".equals(phase) && eligibleForRecovery(source)) {
                changeJournal(id, "edit", source);
                if (switches != null) switches.stage("chain", id, "RESTORING_NFT");
                return pending(target, "GOST 部署失败，清理候选后将恢复原配置 " + result.getMsg());
            }
            changeJournal(id, "retry_gost", source);
            return pending(target, "等待 GOST 服务确认 " + result.getMsg());
        }
        return finishGostSwitch(target, retiredPorts);
    }

    private R finishGostSwitch(ForwardChain target, Map<Long, Map<Integer, Long>> retiredPorts) {
        long id = target.getId();
        persistRetiredPorts(target, retiredPorts);
        transactions.executeWithoutResult(tx -> {
            if (!updateById(target)) throw new IllegalStateException("切换结果保存失败");
            engineDeploymentService.confirmGost("chain", id, target.getDesiredRev());
            clearJournal(id);
        });
        return R.ok(getById(id));
    }

    private R deploy(ForwardChain chain) {
        return deploy(chain, Collections.emptyMap());
    }

    private R deploy(ForwardChain chain, Map<Long, Set<Integer>> portsToAvoid) {
        return deploy(chain, portsToAvoid, null);
    }

    private R deploy(ForwardChain chain, Map<Long, Set<Integer>> portsToAvoid, JSONObject recoveryPath) {
        try {
            List<ForwardChainDto.Hop> hops = JSON.parseArray(chain.getHopsJson(), ForwardChainDto.Hop.class);
            ProbeSessions sessions = probeSessions(chain, hops.get(hops.size() - 1).getNodeIds());
            if (sessions == null) return R.err(PROBE_SESSION_WARNING);
            return WebSocketServer.withProbeSessions(sessions.ids(), () -> deployOnSessions(chain, portsToAvoid, recoveryPath, hops, sessions));
        } catch (Exception e) {
            log.error("部署转发链 {} 失败", chain.getId(), e);
            return R.err("部署转发链失败：" + e.getMessage());
        }
    }

    private R deployOnSessions(ForwardChain chain, Map<Long, Set<Integer>> portsToAvoid, JSONObject recoveryPath,
                               List<ForwardChainDto.Hop> hops, ProbeSessions sessions) {
        if ("nftables".equals(chain.getChainEngine()) && engineDeploymentService != null) {
            return deployNftChain(chain, hops, portsToAvoid, null);
        }
        // Keep the persisted effective engine unchanged until ingress acknowledges the deployment.
        chain.setEffectiveEngine(null);
        if ("quic".equals(chain.getProtocol()) || "udp".equals(chain.getProtocol())) {
            return deploySegmentedChain(chain, hops, portsToAvoid, recoveryPath, sessions);
        }
        Map<String, Integer> endpointPorts = allocateEndpointPorts(chain, hops, portsToAvoid);
        if (endpointPorts == null) return R.err("候选节点端口范围已用尽");
        var previousRetiredPorts = readRetiredPorts(chain);
        chain.setEndpointPortsJson(JSON.toJSONString(endpointPorts));
        persistRetiredPorts(chain, previousRetiredPorts);
        JSONArray paths = buildPaths(chain, hops, endpointPorts);
        chain.setPathsJson(paths.toJSONString());
        recordPlan(chain);

        List<String> targets = ForwardChainTargets.effectiveTargets(chain);
        boolean multiTarget = targets.size() > 1;
        Set<Long> exitNodeIds = hops.isEmpty() ? Collections.emptySet()
                : new HashSet<>(hops.get(hops.size() - 1).getNodeIds());
        JSONObject exitForwarder = multiTarget
                ? GostUtil.buildChainForwarder(targets, normalizeStrategy(chain.getStrategy()),
                        chainTargetHealth(chain, true))
                : null;

        for (String nodeKey : endpointPorts.keySet()) {
            Node node = nodeService.getById(Long.valueOf(nodeKey));
            String endpointName = endpointName(chain.getId(), node.getId());
            String autherName = autherName(chain.getId(), node.getId());
            String username = authUsername(chain.getId(), node.getId());
            String password = authPassword(chain.getId(), node);
            GostDto authResult = GostUtil.AddAuther(node.getId(), autherName, username, password);
            if (!success(authResult)) {

                return R.err("候选节点认证配置失败：" + node.getName() + "，" + authResult.getMsg());
            }
            boolean isExitNode = multiTarget && exitNodeIds.contains(node.getId());
            GostDto result = GostUtil.AddChainEndpoint(node.getId(), endpointName, endpointPorts.get(nodeKey),
                    chain.getProtocol(), autherName, isExitNode ? exitForwarder : null, isExitNode);
            if (!success(result)) {

                return R.err("候选节点转发端点配置失败：" + node.getName() + "，" + result.getMsg());
            }
        }
        chain.setSelectedPathIndex(validPathIndex(chain, paths));
        updateById(chain);
        Node entry = nodeService.getById(chain.getInNodeId());
        for (int i = 0; i < paths.size(); i++) {
            JSONObject path = paths.getJSONObject(i);
            JSONArray pathHops = path.getJSONArray("hops");
            GostDto result = GostUtil.AddRouteChain(entry.getId(), path.getString("name"), buildGostHops(pathHops, chain.getProtocol(), chain.getId()), chain.getProtocol());
            if (!success(result)) return R.err("创建完整路径失败：" + result.getMsg());
        }
        return finishDeployment(chain, paths, recoveryPath, sessions);
    }

    /**
     * GOST only supports UDP based data channels (including QUIC) at the first
     * node of a single forwarding chain. To provide native QUIC on every
     * multi-hop segment, terminate one QUIC relay service at every hop and let
     * that service open a fresh one-hop QUIC chain to the next hop.
     * UDP mode shares this suffix topology, with raw datagram forwarders and
     * companion TCP relay chains for TCP traffic and the existing TCP probes.
     */
    private R deploySegmentedChain(ForwardChain chain, List<ForwardChainDto.Hop> hops, Map<Long, Set<Integer>> portsToAvoid, JSONObject recoveryPath, ProbeSessions sessions) {
        boolean splitUdp = "udp".equals(chain.getProtocol());
        boolean udpProbe = splitUdp && usesUdpProbe(chain);
        boolean quicProbe = !splitUdp && usesUdpProbe(chain);
        String linkProtocol = splitUdp ? "tcp" : "quic";
        String linkLabel = splitUdp ? "TCP配套" : "QUIC";
        List<List<Long>> combinations = new ArrayList<>();
        expand(hops, 0, new ArrayList<>(), combinations);
        Map<Long, Set<Integer>> usedPorts = collectUsedPorts(chain);
        mergePorts(usedPorts, portsToAvoid);
        LinkedHashMap<String, JSONObject> endpoints = new LinkedHashMap<>();
        JSONArray paths = new JSONArray();

        for (int pathIndex = 0; pathIndex < combinations.size(); pathIndex++) {
            List<Long> combination = combinations.get(pathIndex);
            JSONArray pathHops = new JSONArray();
            for (int hopIndex = 0; hopIndex < combination.size(); hopIndex++) {
                List<Long> suffix = combination.subList(hopIndex, combination.size());
                String suffixKey = suffix.stream().map(String::valueOf).collect(Collectors.joining("_"));
                JSONObject endpoint = endpoints.get(suffixKey);
                if (endpoint == null) {
                    Long nodeId = combination.get(hopIndex);
                    Node node = nodeService.getById(nodeId);
                    Set<Integer> used = usedPorts.computeIfAbsent(nodeId, key -> new HashSet<>());
                    Integer port = allocateStagePort(node, used);
                    if (port == null) return R.err("候选节点端口范围已用尽");
                    String hash = sha256Hex(suffixKey);
                    endpoint = new JSONObject();
                    endpoint.put("suffixKey", suffixKey);
                    endpoint.put("nodeId", nodeId);
                    endpoint.put("name", stageEndpointName(chain.getId(), hash));
                    if (splitUdp) endpoint.put("udpServiceName", stageEndpointName(chain.getId(), hash) + "_udp");
                    endpoint.put("port", port);
                    if (udpProbe) {
                        Integer stunPort = allocateStagePort(node, used);
                        if (stunPort == null) return R.err("节点 " + node.getName() + " 没有可用的 UDP 探测中继端口");
                        endpoint.put("stunPort", stunPort);
                    }
                    endpoint.put("chainName", suffix.size() > 1 ? stageChainName(chain.getId(), hash) : null);
                    JSONArray suffixIds = new JSONArray();
                    suffixIds.addAll(suffix);
                    endpoint.put("suffixNodeIds", suffixIds);
                    endpoints.put(suffixKey, endpoint);
                }

                Node node = nodeService.getById(combination.get(hopIndex));
                pathHops.add(ChainPlanCompiler.pathHop(node, endpoint, udpProbe && hopIndex == 0));
            }
            paths.add(ChainPlanCompiler.path(chain.getId(), pathIndex, pathHops));
        }

        JSONObject endpointConfig = new JSONObject();
        endpointConfig.put("format", 2);
        if (UDP_ECHO.equals(chain.getProbeMode())) {
            endpointConfig.put("echoHostCount", ForwardChainTargets.distinctHosts(ForwardChainTargets.effectiveTargets(chain)).size());
        }
        JSONArray endpointArray = new JSONArray();
        endpointArray.addAll(endpoints.values());
        endpointConfig.put("endpoints", endpointArray);
        var previousRetiredPorts = readRetiredPorts(chain);
        chain.setEndpointPortsJson(endpointConfig.toJSONString());
        persistRetiredPorts(chain, previousRetiredPorts);
        chain.setPathsJson(paths.toJSONString());
        chain.setSelectedPathIndex(validPathIndex(chain, paths));
        recordPlan(chain);
        Set<Long> nodeIds = endpoints.values().stream().map(item -> item.getLong("nodeId")).collect(Collectors.toCollection(LinkedHashSet::new));
        for (Long nodeId : nodeIds) {
            Node node = nodeService.getById(nodeId);
            GostDto auth = GostUtil.AddAuther(nodeId, autherName(chain.getId(), nodeId), authUsername(chain.getId(), nodeId), authPassword(chain.getId(), node));
            if (!success(auth)) return R.err("候选节点认证配置失败：" + node.getName() + "，" + (auth == null ? "节点无响应" : auth.getMsg()));
        }

        Map<String, JSONObject> endpointBySuffix = endpoints;
        for (JSONObject endpoint : endpoints.values()) {
            JSONArray suffix = endpoint.getJSONArray("suffixNodeIds");
            if (suffix.size() <= 1) continue;
            List<Long> nextSuffix = new ArrayList<>();
            for (int i = 1; i < suffix.size(); i++) nextSuffix.add(suffix.getLong(i));
            String nextKey = nextSuffix.stream().map(String::valueOf).collect(Collectors.joining("_"));
            JSONObject next = endpointBySuffix.get(nextKey);
            Node currentNode = nodeService.getById(endpoint.getLong("nodeId"));
            Node nextNode = nodeService.getById(next.getLong("nodeId"));
            JSONArray linkHops = new JSONArray();
            JSONObject node = new JSONObject();
            node.put("name", "next-hop");
            node.put("addr", formatAddress(nextNode.getServerIp(), next.getInteger("port")));
            JSONObject connector = new JSONObject();
            connector.put("type", "relay");
            connector.put("metadata", GostUtil.chainRelayConnectorMetadata());
            JSONObject auth = new JSONObject();
            auth.put("username", authUsername(chain.getId(), nextNode.getId()));
            auth.put("password", authPassword(chain.getId(), nextNode));
            connector.put("auth", auth);
            JSONObject dialer = new JSONObject();
            dialer.put("type", linkProtocol);
            JSONObject metadata = new JSONObject();
            metadata.put("keepAlive", true);
            metadata.put("ttl", "10s");
            if (!splitUdp) dialer.put("metadata", metadata);
            node.put("connector", connector);
            node.put("dialer", dialer);
            JSONArray nodes = new JSONArray();
            nodes.add(node);
            JSONObject hop = new JSONObject();
            hop.put("name", "hop-0");
            hop.put("nodes", nodes);
            linkHops.add(hop);
            GostDto route = GostUtil.AddRouteChain(currentNode.getId(), endpoint.getString("chainName"), linkHops, linkProtocol);
            if (!success(route)) return R.err("创建节点间" + linkLabel + "链路失败：" + currentNode.getName() + " → " + nextNode.getName() + "，" + (route == null ? "节点无响应" : route.getMsg()));
        }

        Node entry = nodeService.getById(chain.getInNodeId());
        String stunKey = udpProbe ? udpStunKey(chain, entry) : null;
        List<String> targets = ForwardChainTargets.effectiveTargets(chain);
        boolean multiTarget = targets.size() > 1;
        String strategy = normalizeStrategy(chain.getStrategy());
        JSONObject relayExitForwarder = multiTarget || quicProbe
                ? GostUtil.buildChainForwarder(targets, strategy, chainTargetHealth(chain, true)) : null;
        JSONObject udpExitForwarder = multiTarget && splitUdp
                ? GostUtil.buildChainForwarder(targets, strategy, chainTargetHealth(chain, false)) : null;
        int echoPort = normalizeUdpEchoPort(chain.getUdpEchoPort());
        List<String> echoTargets = udpProbe && UDP_ECHO.equals(chain.getProbeMode())
                ? ForwardChainTargets.distinctHosts(targets).stream()
                        .map(host -> formatAddress(host, echoPort)).toList()
                : List.of();
        for (JSONObject endpoint : endpoints.values()) {
            JSONArray suffix = endpoint.getJSONArray("suffixNodeIds");
            boolean terminal = suffix.size() <= 1;
            String targetHost;
            Integer targetPort;
            JSONObject next = null;
            if (terminal) {
                targetHost = chain.getTargetHost();
                targetPort = chain.getTargetPort();
            } else {
                List<Long> nextSuffix = new ArrayList<>();
                for (int i = 1; i < suffix.size(); i++) nextSuffix.add(suffix.getLong(i));
                String nextKey = nextSuffix.stream().map(String::valueOf).collect(Collectors.joining("_"));
                next = endpointBySuffix.get(nextKey);
                Node nextNode = nodeService.getById(next.getLong("nodeId"));
                targetHost = nextNode.getServerIp();
                targetPort = next.getInteger("port");
            }
            Node node = nodeService.getById(endpoint.getLong("nodeId"));
            GostDto service;
            if (multiTarget || quicProbe) {
                service = GostUtil.AddChainStageEndpoint(node.getId(), endpoint.getString("name"),
                        endpoint.getInteger("port"), linkProtocol, autherName(chain.getId(), node.getId()),
                        terminal ? relayExitForwarder : null, endpoint.getString("chainName"), terminal && multiTarget,
                        terminal ? quicProbeTargets(chain, targets) : List.of());
            } else {
                service = GostUtil.AddChainStageEndpoint(node.getId(), endpoint.getString("name"), endpoint.getInteger("port"),
                        linkProtocol, autherName(chain.getId(), node.getId()), targetHost, targetPort, endpoint.getString("chainName"));
            }
            if (!success(service)) return R.err("创建" + linkLabel + "中继服务失败：" + node.getName() + "，" + (service == null ? "节点无响应" : service.getMsg()));
            if (splitUdp) {
                GostDto udpService = (multiTarget && terminal)
                        ? GostUtil.AddPlainUdpStage(node.getId(), endpoint.getString("udpServiceName"),
                                endpoint.getInteger("port"), udpExitForwarder)
                        : GostUtil.AddPlainUdpStage(node.getId(), endpoint.getString("udpServiceName"),
                                endpoint.getInteger("port"), targetHost, targetPort);
                if (!success(udpService)) return R.err("创建UDP中继服务失败：" + node.getName() + "，" + (udpService == null ? "节点无响应" : udpService.getMsg()));
            }
            if (udpProbe) {
                String nextProbe = next == null ? null : formatAddress(targetHost, next.getInteger("stunPort"));
                List<String> stageEchoTargets = next == null ? echoTargets : List.of();
                String echoKey = !stageEchoTargets.isEmpty() ? UdpEchoKeyUtil.getEchoKey() : null;
                GostDto probeService = GostUtil.AddUdpProbeStage(node.getId(), stunServiceName(endpoint),
                        endpoint.getInteger("stunPort"), nextProbe, stageEchoTargets, stunKey, echoKey);
                if (!success(probeService)) return R.err("创建 UDP 探测中继失败：" + node.getName() + "，" + (probeService == null ? "节点无响应" : probeService.getMsg()));
            }
        }

        for (int i = 0; i < paths.size(); i++) {
            JSONArray pathHops = paths.getJSONObject(i).getJSONArray("hops");
            JSONArray firstHop = new JSONArray();
            firstHop.add(pathHops.getJSONObject(0));
            GostDto route = GostUtil.AddRouteChain(entry.getId(), paths.getJSONObject(i).getString("name"),
                    buildGostHops(firstHop, linkProtocol, chain.getId()), linkProtocol);
            if (!success(route)) return R.err("创建入口" + linkLabel + "链路失败：" + (route == null ? "节点无响应" : route.getMsg()));
        }

        return finishDeployment(chain, paths, recoveryPath, sessions);
    }

    private R finishDeployment(ForwardChain chain, JSONArray paths, JSONObject recovery, ProbeSessions sessions) {
        if (!sessions.current()) return R.err(PROBE_SESSION_WARNING);
        int selected = validPathIndex(chain, paths);
        List<String> targets = ForwardChainTargets.effectiveTargets(chain);
        if (recovery != null && "latency".equals(chain.getStrategy()) && targets.size() > 1) {
            if (recovery.containsKey("hops")) {
                List<Long> previous = pathNodes(recovery);
                selected = -1;
                for (int i = 0; i < paths.size(); i++) {
                    if (previous.equals(pathNodes(paths.getJSONObject(i)))) { selected = i; break; }
                }
                if (selected < 0) return R.err("等待恢复已确认的跳点组合");
            }
            JSONObject path = paths.getJSONObject(selected);
            String target = configuredTarget(targets, recovery.getString("activeTarget"));
            if (target == null || recovery.getBooleanValue("pairPending")) {
                target = measureRecoveryTarget(chain, path, targets);
            }
            if (target == null || !sessions.current() || !success(pinExit(chain, path, targets, target))) {
                return R.err("原路径与目标组合尚未确认，将重新恢复");
            }
            path.put("activeTarget", target);
        }
        if (!sessions.current()) return R.err(PROBE_SESSION_WARNING);
        GostDto ingress = configureIngress(chain, paths.getJSONObject(selected), false);
        if (!success(ingress) || !sessions.current()) {
            if (switches != null && (ingress == null || ingress.isUnconfirmed()))
                switches.missingReply("chain", chain.getId(), chain.getInNodeId(), ingress);
            return R.err("入口转发服务未确认：" + (ingress == null ? "节点无响应" : ingress.getMsg()));
        }
        chain.setSelectedPathIndex(selected);
        chain.setEffectiveEngine("gost");
        chain.setPathsJson(paths.toJSONString());
        chain.setLastProbeTime(0L);
        return updateById(chain) ? R.ok() : R.err("部署结果保存失败");
    }

    private String configuredTarget(List<String> targets, String selected) {
        if (selected == null) return null;
        String key = ForwardChainTargets.endpointKey(selected);
        return targets.stream().filter(t -> ForwardChainTargets.endpointKey(t).equals(key)).findFirst().orElse(null);
    }

    private List<Long> pathNodes(JSONObject path) {
        return path.getJSONArray("hops").toJavaList(JSONObject.class).stream().map(h -> h.getLong("nodeId")).toList();
    }

    private String measureRecoveryTarget(ForwardChain chain, JSONObject path, List<String> targets) {
        boolean echo = UDP_ECHO.equals(chain.getProbeMode());
        List<String> hosts = ForwardChainTargets.distinctHosts(targets).stream().map(ForwardChainTargets::hostKey).toList();
        String key = echo && "udp".equals(chain.getProtocol()) ? udpStunKey(chain, nodeService.getById(chain.getInNodeId())) : null;
        double best = Double.POSITIVE_INFINITY;
        String winner = null;
        Map<Integer, Double> samples = new HashMap<>();
        for (int i = 0; i < targets.size(); i++) {
            String address = targets.get(i);
            String host = ForwardChainTargets.extractHost(address);
            int column = echo ? hosts.indexOf(ForwardChainTargets.hostKey(host)) : i;
            if (!samples.containsKey(column)) {
                JSONObject sample = new JSONObject(path);
                probePath(chain, sample, key, column, host, ForwardChainTargets.extractPort(address),
                        echo ? formatAddress(host, normalizeUdpEchoPort(chain.getUdpEchoPort())) : address);
                if (sample.getBooleanValue("probeBusy")) return null;
                samples.put(column, sample.getDouble("latencyMs"));
            }
            Double ms = samples.get(column);
            if (ms != null && ms < best) { best = ms; winner = address; }
        }
        return winner;
    }

    private int remapSelectedPath(ForwardChain old, ForwardChain current) {
        if (!Objects.equals(old.getInNodeId(),current.getInNodeId())) return 0;
        if (sameTopology(old,current)) return Objects.requireNonNullElse(old.getSelectedPathIndex(),0);
        JSONArray oldPaths = JSON.parseArray(old.getPathsJson());
        List<Long> previous;
        if (oldPaths==null || oldPaths.isEmpty()) {
            List<ForwardChainDto.Hop> before=JSON.parseArray(old.getHopsJson(),ForwardChainDto.Hop.class);
            previous=new ArrayList<>();
            int selected=Objects.requireNonNullElse(old.getSelectedPathIndex(),0);
            if (selected<0 || before==null) return 0;
            for (int i=before.size()-1;i>=0;i--) {
                List<Long> ids=before.get(i).getNodeIds();
                if (ids==null || ids.isEmpty()) return 0;
                previous.add(0,ids.get(selected%ids.size()));
                selected/=ids.size();
            }
            if (selected!=0) return 0;
        } else previous=pathNodes(oldPaths.getJSONObject(validPathIndex(old,oldPaths)));
        List<ForwardChainDto.Hop> groups = JSON.parseArray(current.getHopsJson(),ForwardChainDto.Hop.class);
        if (groups.size()!=previous.size()) return 0;
        int index = 0;
        for (int i=0; i<groups.size(); i++) {
            List<Long> ids = groups.get(i).getNodeIds();
            int position = ids.indexOf(previous.get(i));
            if (position<0) return 0;
            index = Math.addExact(Math.multiplyExact(index,ids.size()),position);
        }
        return index;
    }

    private int validPathIndex(ForwardChain chain, JSONArray paths) {
        Integer index = chain.getSelectedPathIndex();
        return index != null && index >= 0 && index < paths.size() ? index : 0;
    }

    private boolean canDeployIngress(ForwardChain chain, Long node) {
        return !Objects.equals(chain.getStatus(), 0) || com.admin.common.utils.WebSocketServer.supportsProbe(node, "pausedIngress");
    }

    private static boolean isNftChain(ForwardChain chain) {
        return chain != null && ("nftables".equals(chain.getEffectiveEngine()) || "nftables".equals(chain.getChainEngine()));
    }

    private GostDto configureIngress(ForwardChain chain, JSONObject path, boolean update) {
        if (isNftChain(chain) && engineDeploymentService != null) {
            JSONObject firstHop = path.getJSONArray("hops").getJSONObject(0);
            Node entry = nodeService.getById(chain.getInNodeId());
            return engineDeploymentService.updateChainEntryNextHop(chain, entry,
                    firstHop.getString("host"), firstHop.getIntValue("port"));
        }
        JSONObject hop = "udp".equals(chain.getProtocol()) ? path.getJSONArray("hops").getJSONObject(0) : null;
        List<String> targets = ForwardChainTargets.effectiveTargets(chain);
        String ingressTarget = targets.size() > 1
                ? GostUtil.CHAIN_SENTINEL_TARGET
                : formatAddress(chain.getTargetHost(), chain.getTargetPort());
        return GostUtil.AddChainForwardServices(chain.getInNodeId(), SERVICE_PREFIX + chain.getId(), chain.getInPort(),
                ingressTarget, path.getString("name"), hop == null ? null : hop.getString("host"),
                hop == null ? null : hop.getInteger("port"), update, Objects.equals(chain.getStatus(), 0));
    }

    private JSONArray buildGostHops(JSONArray pathHops, String protocol, Long chainId) {
        JSONArray hops = new JSONArray();
        for (int i = 0; i < pathHops.size(); i++) {
            JSONObject item = pathHops.getJSONObject(i);
            JSONObject node = new JSONObject();
            node.put("name", "node-" + i);
            node.put("addr", formatAddress(item.getString("host"), item.getInteger("port")));
            JSONObject connector = new JSONObject(); connector.put("type", "relay");
            connector.put("metadata", GostUtil.chainRelayConnectorMetadata());
            Node endpointNode = nodeService.getById(item.getLong("nodeId"));
            JSONObject auth = new JSONObject(); auth.put("username", authUsername(chainId, endpointNode.getId())); auth.put("password", authPassword(chainId, endpointNode));
            connector.put("auth", auth);
            JSONObject dialer = new JSONObject(); dialer.put("type", protocol);
            if ("quic".equals(protocol)) { JSONObject md = new JSONObject(); md.put("keepAlive", true); md.put("ttl", "10s"); dialer.put("metadata", md); }
            node.put("connector", connector); node.put("dialer", dialer);
            JSONArray nodes = new JSONArray(); nodes.add(node);
            JSONObject hop = new JSONObject(); hop.put("name", "hop-" + i); hop.put("nodes", nodes);
            hops.add(hop);
        }
        return hops;
    }

    private JSONArray buildPaths(ForwardChain chain, List<ForwardChainDto.Hop> hops, Map<String, Integer> ports) {
        JSONArray paths = new JSONArray();
        List<List<Long>> combinations = new ArrayList<>();
        expand(hops, 0, new ArrayList<>(), combinations);
        int index = 0;
        for (List<Long> combination : combinations) {
            JSONArray pathHops = new JSONArray();
            for (Long nodeId : combination) {
                Node node = nodeService.getById(nodeId);
                JSONObject h = new JSONObject();
                h.put("nodeId", nodeId); h.put("nodeName", node.getName()); h.put("host", node.getServerIp()); h.put("port", ports.get(nodeId.toString()));
                pathHops.add(h);
            }
            JSONObject path = new JSONObject();
            path.put("name", pathName(chain.getId(), index));
            path.put("hops", pathHops);
            path.put("available", false);
            path.put("latencyMs", null);
            path.put("lastProbeTime", null);
            path.put("error", null);
            paths.add(path);
            index++;
        }
        return paths;
    }

    private void expand(List<ForwardChainDto.Hop> hops, int index, List<Long> current, List<List<Long>> out) {
        if (index == hops.size()) { out.add(new ArrayList<>(current)); return; }
        for (Long id : hops.get(index).getNodeIds()) { current.add(id); expand(hops, index + 1, current, out); current.remove(current.size() - 1); }
    }

    private Map<String, Integer> allocateEndpointPorts(ForwardChain chain, List<ForwardChainDto.Hop> hops, Map<Long, Set<Integer>> portsToAvoid) {
        Set<Long> ids = hops.stream().flatMap(h -> h.getNodeIds().stream()).collect(Collectors.toCollection(LinkedHashSet::new));
        Map<String, Integer> ports = new LinkedHashMap<>();
        Map<Long, Set<Integer>> used = collectUsedPorts(chain);
        mergePorts(used, portsToAvoid);
        for (Long nodeId : ids) {
            Node node = nodeService.getById(nodeId);
            Set<Integer> portsUsed = used.computeIfAbsent(nodeId, k -> new HashSet<>());
            Integer chosen = null;
            for (int p = node.getPortSta(); p <= node.getPortEnd(); p++) if (!portsUsed.contains(p)) { chosen = p; break; }
            if (chosen == null) return null;
            portsUsed.add(chosen);
            ports.put(nodeId.toString(), chosen);
        }
        return ports;
    }

    private Map<Long, Set<Integer>> readEndpointPorts(ForwardChain chain) {
        return portUsageService.collectChainEndpointPorts(chain);
    }

    private Map<Long, Map<Integer, Long>> readRetiredPorts(ForwardChain chain) {
        JSONObject config = JSON.parseObject(chain.getEndpointPortsJson() == null ? "{}" : chain.getEndpointPortsJson());
        return readRetiredPorts(config);
    }

    private Map<Long, Map<Integer, Long>> readRetiredPorts(JSONObject config) {
        Map<Long, Map<Integer, Long>> retired = new HashMap<>();
        JSONObject byNode = config.getJSONObject("retiredPorts");
        if (byNode == null) return retired;
        long now = System.currentTimeMillis();
        for (String nodeKey : byNode.keySet()) {
            Long nodeId;
            try { nodeId = Long.valueOf(nodeKey); } catch (NumberFormatException ignored) { continue; }
            JSONArray entries = byNode.getJSONArray(nodeKey);
            if (entries == null) continue;
            for (int i = 0; i < entries.size(); i++) {
                JSONObject entry = entries.getJSONObject(i);
                Integer port = entry.getInteger("port");
                Long expiresAt = entry.getLong("expiresAt");
                if (port != null && expiresAt != null && expiresAt > now) {
                    retired.computeIfAbsent(nodeId, k -> new HashMap<>()).put(port, expiresAt);
                }
            }
        }
        return retired;
    }

    private void retirePorts(Map<Long, Map<Integer, Long>> retired, Map<Long, Set<Integer>> ports, long expiresAt) {
        ports.forEach((nodeId, nodePorts) -> {
            Map<Integer, Long> nodeRetired = retired.computeIfAbsent(nodeId, k -> new HashMap<>());
            nodePorts.forEach(port -> nodeRetired.merge(port, expiresAt, Math::max));
        });
    }

    private Map<Long, Set<Integer>> activeRetiredPorts(Map<Long, Map<Integer, Long>> retired) {
        Map<Long, Set<Integer>> ports = new HashMap<>();
        long now = System.currentTimeMillis();
        retired.forEach((nodeId, nodePorts) -> nodePorts.forEach((port, expiresAt) -> {
            if (expiresAt > now) ports.computeIfAbsent(nodeId, k -> new HashSet<>()).add(port);
        }));
        return ports;
    }

    private void persistRetiredPorts(ForwardChain chain, Map<Long, Map<Integer, Long>> retired) {
        JSONObject config = JSON.parseObject(chain.getEndpointPortsJson() == null ? "{}" : chain.getEndpointPortsJson());
        JSONObject byNode = new JSONObject();
        long now = System.currentTimeMillis();
        retired.forEach((nodeId, nodePorts) -> {
            JSONArray entries = new JSONArray();
            nodePorts.forEach((port, expiresAt) -> {
                if (expiresAt <= now) return;
                JSONObject entry = new JSONObject();
                entry.put("port", port);
                entry.put("expiresAt", expiresAt);
                entries.add(entry);
            });
            if (!entries.isEmpty()) byNode.put(String.valueOf(nodeId), entries);
        });
        if (byNode.isEmpty()) config.remove("retiredPorts");
        else config.put("retiredPorts", byNode);
        chain.setEndpointPortsJson(config.toJSONString());
    }

    private void mergePorts(Map<Long, Set<Integer>> target, Map<Long, Set<Integer>> source) {
        if (source == null) return;
        source.forEach((nodeId, ports) -> target.computeIfAbsent(nodeId, k -> new HashSet<>()).addAll(ports));
    }

    private Map<Long, Set<Integer>> collectUsedPorts(ForwardChain chain) {
        return collectUsedPorts(chain, nodeService::getById);
    }

    private Map<Long, Set<Integer>> collectUsedPorts(ForwardChain chain, java.util.function.Function<Long, Node> lookup) {
        Map<Long, Set<Integer>> used = portUsageService.collectUsedPorts(null, chain.getId());
        if (chain.getInNodeId() != null && chain.getInPort() != null) {
            used.computeIfAbsent(chain.getInNodeId(), k -> new HashSet<>()).add(chain.getInPort());
        }
        List<ForwardChainDto.Hop> hops = JSON.parseArray(chain.getHopsJson(), ForwardChainDto.Hop.class);
        if (hops != null && !hops.isEmpty()) {
            String remoteTargets = String.join(",", ForwardChainTargets.effectiveTargets(chain));
            for (Long exitNodeId : hops.get(hops.size() - 1).getNodeIds()) {
                Node exitNode = lookup.apply(exitNodeId);
                if (exitNode == null) continue;
                Long destinationId = exitNode.getId() != null ? exitNode.getId() : exitNodeId;
                Set<Integer> forbidden = ForwardLoopGuard.forbiddenPorts(remoteTargets, exitNode, destinationId);
                if (!forbidden.isEmpty()) {
                    used.computeIfAbsent(exitNodeId, k -> new HashSet<>()).addAll(forbidden);
                }
            }
        }
        return used;
    }

    private record ResourceRef(long node,String kind,String name) {}

    private List<ResourceRef> resources(ForwardChain chain) {
        var refs = new LinkedHashSet<ResourceRef>();
        Long entry = chain.getInNodeId();
        if (entry != null) {
            refs.add(new ResourceRef(entry,"service",SERVICE_PREFIX+chain.getId()+"_tcp"));
            refs.add(new ResourceRef(entry,"service",SERVICE_PREFIX+chain.getId()+"_udp"));
            JSONArray paths = JSON.parseArray(chain.getPathsJson() == null ? "[]" : chain.getPathsJson());
            for (int i = 0; i < paths.size(); i++) refs.add(new ResourceRef(entry,"route",paths.getJSONObject(i).getString("name")));
        }
        JSONObject ports = JSON.parseObject(chain.getEndpointPortsJson() == null ? "{}" : chain.getEndpointPortsJson());
        int epFormat = ports.getIntValue("format");
        if (epFormat == 3) {
            JSONArray endpoints = ports.getJSONArray("endpoints");
            if (endpoints != null) for (int i = 0; i < endpoints.size(); i++) {
                JSONObject endpoint = endpoints.getJSONObject(i);
                Long nodeId = endpoint.getLong("nodeId");
                JSONObject probe = endpoint.getJSONObject("probe");
                boolean isUdpProbe = probe != null ? !"tcp".equals(probe.getString("kind")) : usesUdpProbe(chain);
                if (isUdpProbe && endpoint.getInteger("stunPort") != null) {
                    refs.add(new ResourceRef(nodeId, "service", stunServiceName(endpoint)));
                }
            }
            return new ArrayList<>(refs);
        }
        if (epFormat == 2) {
            JSONArray endpoints = ports.getJSONArray("endpoints");
            Set<Long> nodeIds = new HashSet<>();
            if (endpoints != null) for (int i = 0; i < endpoints.size(); i++) {
                JSONObject endpoint = endpoints.getJSONObject(i);
                Long nodeId = endpoint.getLong("nodeId");
                nodeIds.add(nodeId);
                refs.add(new ResourceRef(nodeId,"service",endpoint.getString("name")));
                if (endpoint.getString("udpServiceName") != null) refs.add(new ResourceRef(nodeId,"service",endpoint.getString("udpServiceName")));
                if (endpoint.getInteger("stunPort") != null) refs.add(new ResourceRef(nodeId,"service",stunServiceName(endpoint)));
                if (endpoint.getString("chainName") != null) refs.add(new ResourceRef(nodeId,"route",endpoint.getString("chainName")));
            }
            for (Long nodeId : nodeIds) refs.add(new ResourceRef(nodeId,"auth",autherName(chain.getId(), nodeId)));
        } else {
            for (String key : ports.keySet()) {
                Long nodeId;
                try { nodeId = Long.valueOf(key); } catch (NumberFormatException ignored) { continue; }
                refs.add(new ResourceRef(nodeId,"service",endpointName(chain.getId(), nodeId)));
                refs.add(new ResourceRef(nodeId,"auth",autherName(chain.getId(), nodeId)));
            }
        }
        return new ArrayList<>(refs);
    }

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.admin.service.nft.EngineEligibilityService engineEligibilityService;

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.admin.service.nft.EngineDeploymentService engineDeploymentService;

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.admin.service.nft.NodePortReservationService nodePortReservationService;

    private static String normalizeChainEngine(String raw, String fallback) {
        if (raw == null || raw.trim().isEmpty()) {
            return fallback != null ? fallback : "gost";
        }
        String v = raw.trim().toLowerCase(java.util.Locale.ROOT);
        if ("gost".equals(v) || "nftables".equals(v)) {
            return v;
        }
        return null;
    }

    private record NftLayout(Map<Long,Node> nodes, Node entry, List<String> targets, ChainPlanCompiler.ChainLayout layout,
                             ChainPlanCompiler.ChainRules rules, boolean independent) {}

    private R checkChainDomains(ForwardChain candidate, Map<Long,Set<Integer>> avoid, ChainLeaseRecoveryService.Proof proof, ForwardChain previous) {
        if (domains == null || !"nftables".equals(candidate.getChainEngine()) || Objects.equals(candidate.getStatus(),0)) return null;
        try {
            if (!ChainPlanCompiler.parseTargets(String.join(",",ForwardChainTargets.effectiveTargets(candidate)),0).hasDomain())
                return DomainDeployment.withoutDomainCheck();
            var copy=JSON.parseObject(JSON.toJSONString(candidate),ForwardChain.class);
            if (copy.getId()==null) copy.setId(0L);
            var hops=JSON.parseArray(copy.getHopsJson(),ForwardChainDto.Hop.class);
            var prepared=nftLayout(copy,hops,avoid,proof!=null);
            String baseline=previous==null?null:JSON.toJSONString(Arrays.asList(previous.getId(),previous.getStatus(),
                    previous.getName(),previous.getDesiredRev(),previous.getPolicyEpoch(),previous.getEffectiveEngine(),
                    previous.getHopsJson(),previous.getInNodeId(),previous.getInPort(),previous.getRemoteAddr(),
                    previous.getProbeMode(),previous.getSelectedPathIndex(),previous.getStrategy(),previous.getProtocol()));
            return domains.chain(copy,prepared.nodes(),prepared.layout(),prepared.rules(),proof==null?0:copy.getConfirmedRev(),
                    proof!=null && (proof.phase()==null || ChainLeaseRecoveryService.FENCE.equals(proof.phase())),baseline);
        } catch (IllegalArgumentException invalid) {
            return R.err(invalid.getMessage());
        }
    }

    private NftLayout nftLayout(ForwardChain chain, List<ForwardChainDto.Hop> hops, Map<Long, Set<Integer>> portsToAvoid, boolean restore) {
        Map<Long, Node> nodes = ChainPlanCompiler.loadChainNodes(chain.getInNodeId(), hops, nodeService::listByIds);
        Node entry = nodes.get(chain.getInNodeId());
        if (entry == null) throw new IllegalArgumentException("入口节点不存在");
        List<List<Long>> combinations = new ArrayList<>();
        expand(hops, 0, new ArrayList<>(), combinations);
        Map<Long, Set<Integer>> usedPorts = collectUsedPorts(chain, nodes::get);
        mergePorts(usedPorts, portsToAvoid);
        List<String> targets = ForwardChainTargets.effectiveTargets(chain);
        String strategy = normalizeStrategy(chain.getStrategy());
        int family = ChainPlanCompiler.literalFamily(entry.getServerIp());
        if (family == 0) throw new IllegalArgumentException("入口节点缺少有效的转发 IP");
        if (engineEligibilityService == null) throw new IllegalArgumentException("无法核实转发链节点本机地址");
        var localIps = engineEligibilityService.chainLocalIps(nodes.values(), family);
        var targetSpecs = ChainPlanCompiler.parseAndValidateTargets(String.join(",", targets), family);
        var layout = ChainPlanCompiler.layout(chain, combinations, nodes, usedPorts, family, targetSpecs.size(), restore);
        if (UDP_ECHO.equals(chain.getProbeMode()) && targetSpecs.stream().anyMatch(t->"".equals(t.get("ip"))))
            layout.endpoints().values().stream().filter(ep->layout.downstream(ep)==null)
                    .forEach(ep->ep.put("domainEchoPort",normalizeUdpEchoPort(chain.getUdpEchoPort())));
        boolean udpProbe = usesUdpProbe(chain);
        boolean independent = ChainPlanCompiler.portsPerSuffix(strategy, targetSpecs.size()) > 1;
        JSONObject health = targetSpecs.size() > 1 && !independent ? chainTargetHealth(chain, !udpProbe) : null;
        var rules = new ChainPlanCompiler.ChainRules(chain.getId(), family, strategy, targetSpecs, udpProbe, health, localIps);
        return new NftLayout(nodes, entry, targets, layout, rules, independent);
    }

    private R deployNftChain(ForwardChain chain, List<ForwardChainDto.Hop> hops, Map<Long, Set<Integer>> portsToAvoid,
                             ChainLeaseRecoveryService.Proof proof) {
        NftLayout plan;
        try { plan = nftLayout(chain,hops,portsToAvoid,proof!=null); }
        catch (IllegalArgumentException invalid) { return R.err(invalid.getMessage()); }
        var layout=plan.layout();
        var nodes=plan.nodes();
        var entry=plan.entry();
        var targets=plan.targets();
        var rules=plan.rules();
        boolean udpProbe=rules.udpProbe(), independentTargets=plan.independent();
        // Validate the complete port map before fencing or retiring the confirmed generation.
        if (proof != null) {
            R retired = retireForRecovery(chain, proof);
            if (retired.getCode() != 0) return retired;
        }
        var endpoints = layout.endpoints();
        var paths = layout.paths();
        var reservedPorts = layout.reservedPorts();
        Map<Long, List<ChainPlanCompiler.ChainRule>> nodePlanItems = new LinkedHashMap<>();
        // Preserve the selected suffix on resume and same-topology edits.
        if (!paths.isEmpty()) {
            int selected = validPathIndex(chain, paths);
            chain.setSelectedPathIndex(selected);
            JSONObject firstHop = paths.getJSONObject(selected).getJSONArray("hops").getJSONObject(0);
            int entryNextPort = firstHop.getIntValue("port");
            if (independentTargets) {
                JSONArray old = JSON.parseArray(chain.getPathsJson());
                JSONObject prior = old == null || old.isEmpty() ? null : old.getJSONObject(validPathIndex(chain, old));
                String last = prior == null ? null : configuredTarget(targets, prior.getString("activeTarget"));
                int index = last == null ? 0 : targets.indexOf(last);
                entryNextPort = endpoints.get(firstHop.getString("suffixKey")).getJSONArray("targetPorts").getIntValue(index);
                paths.getJSONObject(selected).put("activeTarget", targets.get(index));
            }
            nodePlanItems.put(entry.getId(), rules.entry(entry, chain.getInPort(), SERVICE_PREFIX + chain.getId(),
                    firstHop.getString("host"), entryNextPort));
        }
        String stunKey = udpProbe ? udpStunKey(chain, entry) : null;
        int echoPort = normalizeUdpEchoPort(chain.getUdpEchoPort());
        List<String> echoHosts = udpProbe && UDP_ECHO.equals(chain.getProbeMode())
                ? ForwardChainTargets.distinctHosts(targets)
                : List.of();
        List<String> echoTargets = udpProbe && UDP_ECHO.equals(chain.getProbeMode())
                ? echoHosts.stream().map(host -> formatAddress(host, echoPort)).toList()
                : List.of();
        // Before the first UDP listener is started, persist *all* cleanup names.
        // A process interruption can otherwise strand a probe without an engine plan.
        if (udpProbe && hasJournal(chain.getId())) {
            List<ResourceRef> pending = endpoints.values().stream().map(ep ->
                    new ResourceRef(ep.getLongValue("nodeId"), "service", stunServiceName(ep))).toList();
            if (journal.update("UPDATE chain_cleanup SET resources=? WHERE chain_id=?",
                    JSON.toJSONString(pending), chain.getId()) != 1) return R.err("探测清单写入失败");
        }
        if (udpProbe && nodePortReservationService != null && !reservedPorts.isEmpty()) {
            String preResId = "pre-chain-" + chain.getId();
            if (!nodePortReservationService.reservePorts("chain", chain.getId(), preResId, reservedPorts, "PREPARING")) {
                return R.err("PORT_IN_USE: 转发链端口预留冲突");
            }
        }
        Set<ResourceRef> previousProbes = new HashSet<>();
        if (udpProbe && chain.getEndpointPortsJson() != null) {
            JSONObject oldSnapshot = JSON.parseObject(chain.getEndpointPortsJson());
            if (oldSnapshot != null && oldSnapshot.getIntValue("format") == 3
                    && oldSnapshot.getJSONArray("endpoints") != null) {
                for (JSONObject old : oldSnapshot.getJSONArray("endpoints").toJavaList(JSONObject.class)) {
                    previousProbes.add(new ResourceRef(old.getLongValue("nodeId"), "service", stunServiceName(old)));
                }
            }
        }
        for (JSONObject ep : endpoints.values()) {
            long nodeId = ep.getLongValue("nodeId");
            Node node = nodes.get(nodeId);
            JSONObject nextEp = layout.downstream(ep);
            String nextHost = nextEp == null ? null : nodes.get(nextEp.getLongValue("nodeId")).getServerIp();
            if (udpProbe) {
                String nextProbe = nextEp == null ? null : formatAddress(nextHost, nextEp.getIntValue("stunPort"));
                List<String> stageEchoTargets = nextEp == null ? echoTargets : List.of();
                String echoKey = !stageEchoTargets.isEmpty() ? UdpEchoKeyUtil.getEchoKey() : null;
                List<JSONObject> columns = List.of();
                if (!stageEchoTargets.isEmpty() && ep.containsKey("domainEchoPort")) {
                    long[] identity = DomainDeployment.chainProbeIdentity(chain.getId());
                    columns = NftProbeScope.echoColumns(chain, ep.getString("name"), rules.family(),
                            echoHosts, identity[0], identity[1]);
                }
                GostDto probeService = columns.isEmpty()
                        ? GostUtil.AddUdpProbeStage(nodeId, stunServiceName(ep), ep.getIntValue("stunPort"),
                                nextProbe, stageEchoTargets, stunKey, echoKey)
                        : GostUtil.deployUdpProbeStage(nodeId, stunServiceName(ep), ep.getIntValue("stunPort"),
                                nextProbe, stageEchoTargets, stunKey, echoKey, false, columns);
                // Fencing nft rules leaves the independent UDP probe running. Only
                // refresh a duplicate that belongs to this chain's confirmed snapshot.
                String probeName = stunServiceName(ep);
                if (!success(probeService) && probeService != null
                        && ("service already exists: " + probeName).equals(probeService.getMsg())
                        && previousProbes.contains(new ResourceRef(nodeId, "service", probeName))) {
                    probeService = columns.isEmpty()
                            ? GostUtil.deployUdpProbeStage(nodeId, probeName, ep.getIntValue("stunPort"),
                                    nextProbe, stageEchoTargets, stunKey, echoKey, true)
                            : GostUtil.deployUdpProbeStage(nodeId, probeName, ep.getIntValue("stunPort"),
                                    nextProbe, stageEchoTargets, stunKey, echoKey, true, columns);
                }
                if (!success(probeService)) {
                    return R.err("创建 UDP 探测中继失败：" + node.getName() + "，" + (probeService == null ? "节点无响应" : probeService.getMsg()));
                }
                if (nextEp == null && !echoHosts.isEmpty()) {
                    ep.put("echoHosts", echoHosts);
                }
            }
            Set<String> peers = layout.peers().getOrDefault(ep.getString("suffixKey"), Collections.emptySet());
            nodePlanItems.computeIfAbsent(nodeId, k -> new ArrayList<>())
                    .addAll(rules.endpoint(node, ep, peers, nextEp, nextHost));
        }
        // Persist the selected path and target only in the confirmed deployment transaction.
        chain.setPathsJson(paths.toJSONString());
        List<JSONObject> planned = new ArrayList<>(endpoints.values());
        R depRes = proof == null
                ? engineDeploymentService.deployForwardChain(chain, entry, planned, nodePlanItems, reservedPorts, "deploy")
                : engineDeploymentService.deployRecoveredChain(chain, entry, planned, nodePlanItems, reservedPorts, proof);
        if (depRes.getCode() == 0) {
            ForwardChain fresh = getById(chain.getId());
            if (fresh != null) {
                if (udpProbe && !echoHosts.isEmpty() && fresh.getEndpointPortsJson() != null) {
                    JSONObject epJson = JSON.parseObject(fresh.getEndpointPortsJson());
                    if (epJson != null) {
                        epJson.put("echoHosts", echoHosts);
                        epJson.put("echoHostCount", echoHosts.size());
                        fresh.setEndpointPortsJson(epJson.toJSONString());
                        update(new LambdaUpdateWrapper<ForwardChain>().eq(ForwardChain::getId, fresh.getId())
                                .set(ForwardChain::getEndpointPortsJson, fresh.getEndpointPortsJson()));
                    }
                }
                chain.setEndpointPortsJson(fresh.getEndpointPortsJson());
                chain.setEffectiveEngine(fresh.getEffectiveEngine());
                chain.setDesiredRev(fresh.getDesiredRev());
                chain.setConfirmedRev(fresh.getConfirmedRev());
                chain.setPolicyEpoch(fresh.getPolicyEpoch());
                if (hasJournal(chain.getId())) {
                    recordPlan(fresh);
                }
            }
        }
        return depRes;
    }

    private String deploymentBlock(ForwardChainDto dto) {
        return deploymentBlock(dto, null);
    }

    private String deploymentBlock(ForwardChainDto dto, Long pendingId) {
        var nodes = new LinkedHashSet<Long>();
        nodes.add(dto.getInNodeId());
        dto.getHops().forEach(hop -> nodes.addAll(hop.getNodeIds()));
        for (long node : nodes) {
            boolean offline = !com.admin.common.utils.WebSocketServer.online(node);
            if (offline || intents.blocksDeployment(node)) {
                if (pendingId != null && switches != null)
                    switches.waiting("chain", pendingId, node, offline ? "OFFLINE" : "UNCONFIRMED");
                return DisplayNames.node(nodeService.getById(node)) + (offline ? "离线" : "有未确认的资源清理");
            }
        }
        return null;
    }

    // Called from the publishing transaction. Never wait for the chain monitor
    // while holding SQL row locks (normal chain edits take those in reverse).
    public void finishRecoveredChain(long id, long revision) {
        int cleared = journal.update("""
                DELETE cc FROM chain_cleanup cc JOIN forward_chain f ON f.id=cc.chain_id
                WHERE cc.chain_id=? AND cc.kind IN ('create','edit','lease_deploy')
                AND f.confirmed_rev=? AND f.desired_rev=?
                """, id, revision, revision);
        if (cleared == 0) return;
        if (switches != null) switches.finish("chain", id);
        if (org.springframework.transaction.support.TransactionSynchronizationManager.isSynchronizationActive()) {
            org.springframework.transaction.support.TransactionSynchronizationManager.registerSynchronization(
                new org.springframework.transaction.support.TransactionSynchronization() {
                    @Override public void afterCommit() { segments.invalidate(id); }
                });
        } else segments.invalidate(id);
    }

    private boolean hasJournal(long id) {
        return baseMapper.cleanupPending(id);
    }
    private String kind(long id) {
        return journal.queryForObject("SELECT kind FROM chain_cleanup WHERE chain_id=?",String.class,id);
    }
    private void beginJournal(ForwardChain chain,String kind,ForwardChain previous) {
        segments.invalidate(chain.getId());
        journal.update("INSERT INTO chain_cleanup(chain_id,kind,resources,previous_config) VALUES(?,?,?,?)",
                chain.getId(),kind,JSON.toJSONString(resources(chain)),previous==null?null:JSON.toJSONString(previous));
    }
    private void recordPlan(ForwardChain chain) {
        transactions.executeWithoutResult(tx -> {
            updateById(chain);
            journal.update("UPDATE chain_cleanup SET resources=? WHERE chain_id=?",JSON.toJSONString(resources(chain)),chain.getId());
        });
    }
    private void clearJournal(long id) {
        journal.update("DELETE FROM chain_cleanup WHERE chain_id=?", id);
        if (switches != null) switches.finish("chain", id);
    }

    // A paused nftables chain holds its ingress in forward_chain only. No DNS
    // ticket, echo listener or kernel deployment is needed until explicit resume.
    private void finishPausedEdit(ForwardChain chain, Map<Long, Map<Integer, Long>> retiredPorts) {
        chain.setStatus(0);
        chain.setPathsJson("[]");
        chain.setEndpointPortsJson("{}");
        chain.setEffectiveEngine(chain.getChainEngine());
        chain.setLastProbeTime(0L);
        chain.setPolicyEpoch(Objects.requireNonNullElse(chain.getPolicyEpoch(), 0L) + 1L);
        chain.setUpdatedTime(System.currentTimeMillis());
        persistRetiredPorts(chain, retiredPorts);
        transactions.executeWithoutResult(tx -> {
            if (!updateById(chain)) throw new IllegalStateException("暂停配置已变化");
            clearJournal(chain.getId());
        });
    }
    private boolean drain(long id) {
        return drain(id, false);
    }

    private boolean drain(long id, boolean udpHandoff) {
        var refs = JSON.parseArray(journal.queryForObject("SELECT resources FROM chain_cleanup WHERE chain_id=?",String.class,id),ResourceRef.class);
        long until = System.nanoTime()+java.util.concurrent.TimeUnit.SECONDS.toNanos(3);
        var byNode = new java.util.LinkedHashMap<Long, List<ResourceRef>>();
        for (var ref : refs) byNode.computeIfAbsent(ref.node(), n -> new ArrayList<>()).add(ref);
        for (var group : byNode.values()) {
            if (System.nanoTime() >= until) break;
            if (!com.admin.common.utils.WebSocketServer.online(group.get(0).node())) {
                if (switches != null) switches.waiting("chain", id, group.get(0).node(), "OFFLINE");
                continue;
            }
            group.sort(java.util.Comparator.comparingInt(ref -> switch (ref.kind()) {
                case "service" -> 0;
                case "route" -> 1;
                default -> 2;
            }));
            for (var ref : group) {
                if (System.nanoTime() >= until) break;
                boolean done=com.admin.common.utils.WebSocketServer.withBudget(until,()->{
                    GostDto ack=switch(ref.kind()) {
                        case "service" -> udpHandoff && ref.name().equals(SERVICE_PREFIX + id + "_udp")
                                    ? GostUtil.DeleteNamedService(ref.node(), ref.name(), true)
                                    : GostUtil.DeleteNamedService(ref.node(), ref.name());
                        case "route" -> GostUtil.DeleteRouteChain(ref.node(),ref.name());
                        case "auth" -> GostUtil.DeleteAuther(ref.node(),ref.name());
                        default -> throw new IllegalStateException("未知资源类型");
                    };
                    if (switches != null && (ack == null || ack.isUnconfirmed()))
                        switches.missingReply("chain", id, ref.node(), ack);
                    return ack != null && (success(ack) || Objects.equals(ack.getCode(),404) ||
                            Objects.equals(ack.getMsg(),"auther "+ref.name()+" not found") ||
                            Objects.equals(ack.getMsg(),"chain "+ref.name()+" not found") ||
                            Objects.equals(ack.getMsg(),"service "+ref.name()+" not found"));
                });
                if (done) {
                    refs.remove(ref);
                } else {
                    // Keep this node's dependency order but give other nodes the next turn.
                    var remaining = group.stream().filter(refs::contains).toList();
                    refs.removeAll(remaining);
                    refs.addAll(remaining);
                }
                journal.update("UPDATE chain_cleanup SET resources=? WHERE chain_id=?", JSON.toJSONString(refs), id);
                if (!done) break;
            }
        }
        if (refs.isEmpty() && nodePortReservationService != null) {
            nodePortReservationService.releaseByReservationId("pre-chain-" + id);
        }
        return refs.isEmpty();
    }
    private R pending(ForwardChain chain,String reason) {
        return R.err(202,reason + "，" + DisplayNames.chain(chain.getName()) + "保留记录及端口");
    }
    private void finishRemoval(long id) {
        transactions.executeWithoutResult(tx->{removeById(id);clearJournal(id);});
        probeExecutor.forgetChain(id);
    }
    private long cleanupCursor;

    @org.springframework.scheduling.annotation.Scheduled(fixedDelay=1000)
    @SerializeNodePorts
    public synchronized R reconcileChains() {
        var batch = journal.queryForList("SELECT chain_id FROM chain_cleanup WHERE chain_id>? AND kind NOT IN ('lease_fence','lease_settle','lease_retire','lease_deploy') ORDER BY chain_id LIMIT 1",Long.class,cleanupCursor);
        // Wrap at the last visible row. An empty snapshot (e.g. before another
        // transaction commits) must not reset a different caller's progress.
        if (batch.isEmpty() && cleanupCursor != 0) {
            batch = journal.queryForList("SELECT chain_id FROM chain_cleanup WHERE kind NOT IN ('lease_fence','lease_settle','lease_retire','lease_deploy') ORDER BY chain_id LIMIT 1", Long.class);
        }
        Long restoring=DomainDeployment.restoringChain();
        if (restoring!=null) {
            if (!hasJournal(restoring) || !"edit".equals(kind(restoring))) return R.err(409,"恢复记录已变化");
            batch=List.of(restoring);
        }
        if (!batch.isEmpty()) cleanupCursor = batch.get(0);
        for (long id : batch) {
            try {
                if (engineDeploymentService != null && engineDeploymentService.awaitingConfirmation("chain", id)) continue;
                if (Set.of("pause","resume").contains(kind(id))) {
                    ForwardChain current=getById(id);
                    if (current==null) { clearJournal(id); continue; }
                    boolean resume="resume".equals(kind(id));
                    if (resume && Objects.equals(current.getStatus(),1) && Objects.equals(current.getDesiredRev(),current.getConfirmedRev())) {
                        clearJournal(id);
                        continue;
                    }
                    // A failed resume must return to a known paused state.
                    if (engineDeploymentService==null || engineDeploymentService.fenceForwardChain(current,true).getCode()!=0) continue;
                    if (resume) {
                        // A paused chain may intentionally keep its confirmed UDP probes.
                        var known = new HashSet<>(resources(current));
                        var candidates = JSON.parseArray(journal.queryForObject(
                                "SELECT resources FROM chain_cleanup WHERE chain_id=?",String.class,id),ResourceRef.class);
                        candidates.removeAll(known);
                        journal.update("UPDATE chain_cleanup SET resources=? WHERE chain_id=?",JSON.toJSONString(candidates),id);
                        if (!drain(id)) continue;
                    }
                    if (update(new com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<ForwardChain>()
                            .eq("id",id).set("status",0))) clearJournal(id);
                    continue;
                }
                String phase = kind(id);
                if (GOST_SWITCH.contains(phase)) {
                    continueGostSwitch(id, phase);
                    continue;
                }
                if (!Set.of("create", "delete", "edit").contains(phase)) continue;
                if ("delete".equals(phase) && engineDeploymentService != null
                        && engineDeploymentService.retireForwardChain(id, true).getCode() != 0) continue;
                if (!drain(id)) continue;
                if (!"edit".equals(phase)) { finishRemoval(id); continue; }
                ForwardChain old = savedChain(id);
                if (old == null) continue;
                if (Objects.equals(old.getStatus(), 0) && "nftables".equals(old.getChainEngine())) {
                    ForwardChain current = getById(id);
                    if (current == null || !Objects.equals(current.getStatus(), 0) || engineDeploymentService == null
                            || engineDeploymentService.retireForwardChain(id, true).getCode() != 0) continue;
                    old.setPolicyEpoch(current.getPolicyEpoch());
                    old.setDesiredRev(current.getDesiredRev());
                    old.setConfirmedRev(current.getConfirmedRev());
                    var retired = readRetiredPorts(old);
                    retirePorts(retired, readEndpointPorts(old), System.currentTimeMillis() + RETIRED_ENDPOINT_PORT_GRACE_MS);
                    finishPausedEdit(old, retired);
                    continue;
                }
                if (!eligibleForRecovery(old)) continue;
                if (switches != null) switches.stage("chain", id,
                        "nftables".equals(old.getChainEngine()) ? "RESTORING_NFT" : "RESTORING_GOST");
                var dto = new ForwardChainDto();
                dto.setInNodeId(old.getInNodeId());
                dto.setHops(JSON.parseArray(old.getHopsJson(),ForwardChainDto.Hop.class));
                if (deploymentBlock(dto, id)!=null || !canDeployIngress(old, old.getInNodeId())) continue;
                ForwardChain active = getById(id);
                if (active == null) continue;
                old.setPolicyEpoch(active.getPolicyEpoch());
                old.setDesiredRev(active.getDesiredRev());
                old.setConfirmedRev(active.getConfirmedRev());
                R checked=checkChainDomains(old, Collections.emptyMap(), null, active);
                if (checked!=null) return checked;
                old.setUpdatedTime(System.currentTimeMillis());
                updateById(old);
                JSONArray previous = JSON.parseArray(old.getPathsJson());
                Integer selected = old.getSelectedPathIndex();
                JSONObject recovery = previous != null && selected != null && selected >= 0 && selected < previous.size()
                        ? previous.getJSONObject(selected) : new JSONObject();
                if (deploy(old, Collections.emptyMap(), recovery).getCode()==0) clearJournal(id);
            } catch(RuntimeException failure) { log.warn("转发链 {} 等待下次恢复",id,failure); }
        }
        return R.ok();
    }

    private synchronized void probeDueChains() {
        long now = System.currentTimeMillis();
        // Oldest/unstarted cycles get the next free queue slot; a busy panel
        // must not continually requeue earlier IDs ahead of unstarted chains.
        for (ForwardChain chain : list(new QueryWrapper<ForwardChain>()
                .select("id", "last_probe_time", "probe_interval_ms").eq("status", 1).notInSql("id","SELECT chain_id FROM chain_cleanup").orderByAsc("last_probe_time", "id"))) {
            if (!segments.needsFirstRound(chain) && chain.getLastProbeTime() != null && now - chain.getLastProbeTime() < chain.getProbeIntervalMs()) continue;
            probeExecutor.submitIfIdle(chain.getId(), () -> runProbeCycle(chain.getId()));
        }
    }

    @org.springframework.scheduling.annotation.Scheduled(fixedDelay = 1000)
    public void scheduleProbes() { probeDueChains(); }

    // Upgrade existing UDP echo listeners which only knew the first three host indexes.
    private synchronized boolean extendEchoTargets(ForwardChain chain, List<String> hosts, String key, Map<Long, ProbeSessions> sessions) {
        JSONObject config = JSON.parseObject(chain.getEndpointPortsJson());
        if (config == null) return false;
        boolean legacyAliases = Arrays.stream(chain.getRemoteAddr().split(",")).map(String::trim)
                .map(ForwardChainTargets::extractHost).distinct().count() > hosts.size();
        if (Objects.equals(config.getJSONArray("echoHosts"), hosts)
                || (!legacyAliases && config.getIntValue("echoHostCount", 3) >= hosts.size())) return true;
        if (!sameProbeState(chain, getById(chain.getId())) || hasJournal(chain.getId())) return false;
        List<String> addresses = hosts.stream().map(h -> formatAddress(h, normalizeUdpEchoPort(chain.getUdpEchoPort()))).toList();
        JSONArray endpoints = config.getJSONArray("endpoints");
        if (endpoints == null) return false;
        Set<Long> missing = new HashSet<>(sessions.keySet());
        boolean complete = true;
        boolean changed = false;
        for (int i = 0; i < endpoints.size(); i++) {
            JSONObject endpoint = endpoints.getJSONObject(i);
            JSONArray suffix = endpoint.getJSONArray("suffixNodeIds");
            if (suffix == null || suffix.size() != 1) continue;
            long node = endpoint.getLongValue("nodeId");
            missing.remove(node);
            ProbeSessions session = sessions.get(node);
            if (!trusted(session)) { complete = false; continue; }
            if (Objects.equals(endpoint.getJSONArray("echoHosts"), hosts)) continue;
            if (!WebSocketServer.withProbeSessions(session.ids(), () -> success(NftProbeScope.required(chain)
                    ? GostUtil.deployUdpProbeStage(node, stunServiceName(endpoint), endpoint.getIntValue("stunPort"),
                            null, addresses, key, UdpEchoKeyUtil.getEchoKey(), true,
                            NftProbeScope.echoColumns(chain, endpoint.getString("name"), NftProbeScope.family(chain),
                                    hosts, chain.getConfirmedRev(), chain.getPolicyEpoch()))
                    : GostUtil.deployUdpProbeStage(node, stunServiceName(endpoint), endpoint.getIntValue("stunPort"),
                            null, addresses, key, UdpEchoKeyUtil.getEchoKey(), true))) || !session.current()) {
                sessions.put(node, null);
                complete = false;
                continue;
            }
            endpoint.put("echoHosts", hosts);
            changed = true;
        }
        // An old or incomplete endpoint plan may lack the terminal stage for one exit.
        // Only exits with a known table may emit indexed samples.
        missing.forEach(node -> sessions.put(node, null));
        if (complete && missing.isEmpty() && !sessions.isEmpty()) {
            config.put("echoHostCount", hosts.size());
            config.put("echoHosts", hosts);
        } else if (!changed) return true;
        String json = config.toJSONString();
        if (!update(new LambdaUpdateWrapper<ForwardChain>().eq(ForwardChain::getId, chain.getId())
                .set(ForwardChain::getEndpointPortsJson, json))) return false;
        chain.setEndpointPortsJson(json);
        return true;
    }

    private static final String PROBE_SESSION_WARNING = "节点会话已变更或缺少探测能力，请检查入口和出口节点版本，等待重新探测";

    private record ProbeSessions(Map<Long, String> ids) {
        boolean current() {
            return ids.entrySet().stream().allMatch(e -> e.getValue().equals(WebSocketServer.probeSession(e.getKey())));
        }
    }

    private boolean trusted(ProbeSessions sessions) {
        return sessions != null && sessions.current();
    }

    private void clearUnverifiedSamples(JSONObject path) {
        path.put("available", null);
        path.put("error", "出口离线、会话变更或探测能力不足，业务状态待核实");
        path.remove("probeSamples");
        path.remove("probeTarget");
        path.remove("probeBusy");
        path.remove("latencyMs");
        path.remove("activeTargetLatency");
    }

    private ProbeSessions probeSessions(ForwardChain chain, Collection<Long> exits) {
        List<String> targets = ForwardChainTargets.effectiveTargets(chain);
        boolean multi = targets.size() > 1;
        boolean indexed = multi && UDP_ECHO.equals(chain.getProbeMode()) && ForwardChainTargets.distinctHosts(targets).size() > 1;
        boolean quic = "quic".equals(chain.getProtocol()) && usesUdpProbe(chain);
        Map<Long, String> ids = new HashMap<>();
        if (!multi && !quic) return new ProbeSessions(ids);
        List<String> entryCaps = new ArrayList<>();
        if (indexed) entryCaps.add("chainMultiTarget");
        if (quic) entryCaps.add("quicUdpProbe");
        if (indexed && !quic) entryCaps.addAll(List.of("udpEchoProbe", "udpEchoAuth"));
        ids.put(chain.getInNodeId(), WebSocketServer.probeSession(chain.getInNodeId(), entryCaps.toArray(String[]::new)));
        List<String> exitCaps = new ArrayList<>(entryCaps);
        if (multi && !indexed) exitCaps.add("chainMultiTarget");
        for (Long exit : exits) ids.put(exit, WebSocketServer.probeSession(exit, exitCaps.toArray(String[]::new)));
        return ids.containsValue(null) ? null : new ProbeSessions(ids);
    }

    private ForwardChainProbeStatus incompleteRound(ForwardChain snapshot, String message) {
        return saveProbeWarning(snapshot, message, null);
    }

    private synchronized ForwardChainProbeStatus saveProbeWarning(ForwardChain snapshot, String message,
                                                                 List<ProbeSessions> staleBackups) {
        ForwardChain current = getById(snapshot.getId());
        if (!sameProbeState(snapshot, current) || hasJournal(snapshot.getId())) {
            return new ForwardChainProbeStatus(State.CANCELLED, "转发链配置或状态已变更，本轮结果已作废");
        }
        JSONArray previous = JSON.parseArray(current.getPathsJson());
        if (staleBackups != null) {
            for (int i = 0; i < previous.size(); i++)
                if (!trusted(staleBackups.get(i))) clearUnverifiedSamples(previous.getJSONObject(i));
        }
        previous.getJSONObject(validPathIndex(current, previous)).put("probeWarning", message);
        if (!update(new LambdaUpdateWrapper<ForwardChain>().eq(ForwardChain::getId, current.getId())
                .set(ForwardChain::getPathsJson, previous.toJSONString()))) {
            return new ForwardChainProbeStatus(State.FAILED, message + "，提示保存失败");
        }
        return new ForwardChainProbeStatus(staleBackups == null ? State.FAILED : State.KEPT, message);
    }

    private ForwardChainProbeStatus runProbeCycle(Long id) {
        ForwardChain chain;
        synchronized (this) {
            chain = getById(id);
            if (hasJournal(id)) return new ForwardChainProbeStatus(State.CANCELLED,"链资源正在协调");
            if (chain == null || !Objects.equals(chain.getStatus(), 1)) {
                return new ForwardChainProbeStatus(State.CANCELLED, "转发链已暂停或删除，本轮探测已取消");
            }
            // Measure intervals from actual execution, not time spent in the queue.
            update(new LambdaUpdateWrapper<ForwardChain>().eq(ForwardChain::getId, id)
                    .set(ForwardChain::getLastProbeTime, System.currentTimeMillis()));
        }
        Node entry = nodeService.getById(chain.getInNodeId());
        JSONArray paths;
        SegmentRound round;
        synchronized (this) {
            if (!sameProbeState(chain, getById(id)) || hasJournal(id))
                return new ForwardChainProbeStatus(State.CANCELLED, "部署已更换");
            try {
                paths = JSON.parseArray(chain.getPathsJson());
                int index = Objects.requireNonNullElse(chain.getSelectedPathIndex(), 0);
                if (paths == null || paths.isEmpty() || index < 0 || index >= paths.size()
                        || paths.getJSONObject(index) == null) {
                    segments.rejectDeployment(id);
                    return new ForwardChainProbeStatus(State.FAILED, "候选路径为空或已确认路径下标无效，请核对链配置");
                }
                round = segments.start(chain, entry == null ? "入口" : entry.getName());
            } catch (RuntimeException malformed) {
                segments.rejectDeployment(id);
                return new ForwardChainProbeStatus(State.FAILED, "部署路径或端点配置异常，请核对链配置");
            }
        }
        try {
            if (round.graph.invalid) {
                round.warnings.add("部署路径或端点配置不匹配，本轮未发包");
                if (round.graph.paths.size() == paths.size() && !round.graph.targets.isEmpty()) {
                    round.samples = new LinkedHashMap<>();
                    for (String key : round.graph.edges.keySet())
                        round.samples.put(key, SegmentRound.Sample.unknown("MISSING_ENDPOINT"));
                    segments.publish(round, chain, "KEPT_UNCERTAIN");
                } else {
                    segments.rejectDeployment(id);
                }
                return incompleteRound(chain, "部署路径或端点配置不匹配");
            }
            ForwardChainProbeStatus result = measureRoutes(chain, paths, round);
            if (result.state() == State.CANCELLED || round.cancelled) return result;
            ForwardChain saved = getById(id);
            if (saved == null || hasJournal(id) || !Objects.equals(1, saved.getStatus()) || round.cancelled) return result;
            if (round.verifier == null) {
                int old = validPathIndex(chain, paths);
                var previous = JSON.parseArray(chain.getPathsJson()).getJSONObject(old);
                round.verifier = new RouteVerifier(round, old, previous.getString("activeTarget"));
                if (!round.useSegments()) {
                    var confirmed = JSON.parseArray(saved.getPathsJson());
                    int index = validPathIndex(saved, confirmed);
                    round.verifier.recordFallback(round, index, confirmed.getJSONObject(index).getString("activeTarget"));
                }
            }
            if (result.state() == State.FAILED)
                round.warnings.add(round.verifier.uncertain ? "证据不足，保留上次确认路径" : "本轮未完成，请核对节点状态和回执");
            segments.publish(round, saved, decisionReason(result, round.verifier));
            return result;
        } finally {
            segments.finish(round);
        }
    }

    private static String decisionReason(ForwardChainProbeStatus result, RouteVerifier v) {
        if (result.state() == State.FAILED || v.uncertain) return "KEPT_UNCERTAIN";
        if (v.checked.values().stream().noneMatch(a -> a.ms() != null)) return "NO_VERIFIED_PATH";
        if (result.state() != State.SWITCHED) return "KEPT_THRESHOLD";
        if (v.improvement != null || !v.hasIncumbent) return "SWITCHED_LATENCY";
        return v.coverage ? "SWITCHED_COVERAGE" : "SWITCHED_FAILURE";
    }

    private ForwardChainProbeStatus measureRoutes(ForwardChain chain,JSONArray paths,SegmentRound round) {
        Long id=chain.getId();
        try {
            // Collect the entire round before publishing results and choosing a path.
            List<String> targets = ForwardChainTargets.effectiveTargets(chain);
            boolean udpStun = UDP_STUN.equals(chain.getProbeMode());
            boolean udpEcho = UDP_ECHO.equals(chain.getProbeMode());
            if (!udpStun && targets.isEmpty()) {
                return new ForwardChainProbeStatus(State.FAILED, "转发链缺少可探测的目标地址");
            }
            ProbeSessions entrySession = probeSessions(chain, List.of());
            if (entrySession == null || !round.current(chain.getInNodeId()) || !round.stillValid())
                return incompleteRound(chain, PROBE_SESSION_WARNING);
            Map<Long, ProbeSessions> exitSessions = new HashMap<>();
            List<Long> pathExits = new ArrayList<>();
            for (int i = 0; i < paths.size(); i++) {
                JSONArray hops = paths.getJSONObject(i).getJSONArray("hops");
                Long exit = hops == null || hops.isEmpty() ? null : hops.getJSONObject(hops.size() - 1).getLong("nodeId");
                pathExits.add(exit);
                if (exit != null && !exitSessions.containsKey(exit)) exitSessions.put(exit, probeSessions(chain, List.of(exit)));
            }
            String stunKey = "udp".equals(chain.getProtocol()) && usesUdpProbe(chain) ? udpStunKey(chain, nodeService.getById(chain.getInNodeId())) : null;
            List<String> echoHosts = udpEcho ? ForwardChainTargets.distinctHosts(targets) : List.of();
            int targetCount = udpStun ? 1 : udpEcho ? echoHosts.size() : targets.size();
            if (udpEcho && "udp".equals(chain.getProtocol()) && chain.getRemoteAddr() != null) {
                if (!extendEchoTargets(chain, echoHosts, stunKey, exitSessions)) {
                    return new ForwardChainProbeStatus(State.FAILED, "出口回显目标同步未完成，将重试本轮探测");
                }
            }
            List<ProbeSessions> pathSessions = pathExits.stream().map(exit -> exit == null ? entrySession : exitSessions.get(exit)).toList();
            if (round.useSegments()) return verifySegments(round, paths, pathSessions, stunKey);
            // Only compatibility and capacity fallback measure every path without segment commands.
            boolean pairs = !udpStun && targets.size() > 1 && "latency".equals(chain.getStrategy());
            boolean coverage = !udpStun && targets.size() > 1
                    && ("round".equals(chain.getStrategy()) || "rand".equals(chain.getStrategy()));
            List<List<Double>> rows = new ArrayList<>();
            for (int i = 0; i < paths.size(); i++) {
                JSONObject path = paths.getJSONObject(i);
                path.remove("probeWarning");
                path.remove("nextProbeTarget");
                path.remove("probeSamples");
                if (coverage || pairs) {
                    rows.add(new ArrayList<>(targetCount));
                    path.put("probeSamples", new JSONArray());
                }
            }
            for (int attempt = 0; attempt < targetCount; attempt++) {
                if (attempt > 0) {
                    synchronized (this) {
                        ForwardChain current = getById(id);
                        if (!sameProbeState(chain, current) || hasJournal(id)) {
                            return new ForwardChainProbeStatus(State.CANCELLED, "转发链配置或状态已变更，本轮结果已作废");
                        }
                    }
                }
                if (!round.current(chain.getInNodeId())) return incompleteRound(chain, PROBE_SESSION_WARNING);
                final int targetIndex = attempt;
                final String probeTargetLabel;
                final String tcpHost;
                final int tcpPort;
                if (udpStun) {
                    probeTargetLabel = null;
                    tcpHost = null;
                    tcpPort = 0;
                } else if (udpEcho) {
                    String host = echoHosts.isEmpty() ? chain.getTargetHost() : echoHosts.get(targetIndex);
                    probeTargetLabel = formatAddress(host, normalizeUdpEchoPort(chain.getUdpEchoPort()));
                    tcpHost = null;
                    tcpPort = 0;
                } else {
                    String targetAddr = targets.get(targetIndex);
                    probeTargetLabel = targetAddr;
                    tcpHost = ForwardChainTargets.extractHost(targetAddr);
                    tcpPort = ForwardChainTargets.extractPort(targetAddr);
                }
                // A worker that did not complete must never contribute a previous round's reading.
                var readings = new RouteVerifier.Reading[paths.size()];
                probeExecutor.probePaths(paths.size(), index -> {
                    if (!round.cancelled && trusted(pathSessions.get(index))) {
                        WebSocketServer.withProbeSessions(round.sessions, () -> {
                            probePath(chain, paths.getJSONObject(index), stunKey, targetIndex, tcpHost, tcpPort, probeTargetLabel);
                            readings[index] = reading(paths.getJSONObject(index));
                            return null;
                        });
                    }
                });
                if (round.cancelled)return new ForwardChainProbeStatus(State.CANCELLED,"部署已更换");
                boolean anyAvailable = false;
                boolean inconclusive = false;
                for (int i = 0; i < paths.size(); i++) {
                    JSONObject path = paths.getJSONObject(i);
                    if (!trusted(pathSessions.get(i))) {
                        clearUnverifiedSamples(path);
                        if (coverage || pairs) rows.get(i).add(null);
                        continue;
                    }
                    if (path.getBooleanValue("probeBusy")) return incompleteRound(chain, "节点探测并发已满，本轮采样未完成，等待下次探测");
                    var actual = readings[i];
                    if (actual == null) return incompleteRound(chain, "路径采样未完成，保留上次确认路径");
                    inconclusive |= "UNKNOWN".equals(actual.state());
                    round.fallbackReadings.put(new RouteVerifier.Pair(i, targetIndex), actual);
                    anyAvailable |= Boolean.TRUE.equals(path.getBoolean("available"));
                    if (coverage || pairs) {
                        rows.get(i).add(path.getDouble("latencyMs"));
                        JSONObject sample = new JSONObject();
                        sample.put("target", probeTargetLabel);
                        sample.put("state", actual.state());
                        sample.put("latencyMs", path.getDouble("latencyMs"));
                        sample.put("error", path.getString("error"));
                        path.getJSONArray("probeSamples").add(sample);
                    }
                }
                if (inconclusive) return incompleteRound(chain, "整链探测结果待核实，保留上次确认路径");
                if (!coverage && !pairs && anyAvailable) break;
            }
            if (coverage || pairs) {
                for (int i = 0; i < paths.size(); i++) {
                    JSONObject path = paths.getJSONObject(i);
                    DoubleSummaryStatistics stats = rows.get(i).stream().filter(Objects::nonNull)
                            .mapToDouble(Double::doubleValue).summaryStatistics();
                    path.put("available", stats.getCount() > 0);
                    path.put("latencyMs", stats.getCount() == 0 ? null : pairs ? stats.getMin() : stats.getAverage());
                    var samples = path.getJSONArray("probeSamples");
                    boolean incomplete = samples == null || samples.stream()
                            .anyMatch(s -> "UNKNOWN".equals(((JSONObject) s).getString("state")));
                    path.put("error", stats.getCount() > 0 ? null : incomplete ? "本轮采样结果待核实" : "本轮采样目标均不可达");
                    path.remove("probeTarget");
                }
            }
            int current = validPathIndex(chain, paths);
            Long currentExit = pathExits.get(current);
            boolean checkDisconnected = currentExit != null && !trusted(pathSessions.get(current)) && !WebSocketServer.online(currentExit)
                    && paths.stream().anyMatch(p -> Boolean.TRUE.equals(((JSONObject)p).getBoolean("available")))
                    && entrySession.current();
            var disconnected = checkDisconnected
                    ? checkIncumbent(chain, paths.getJSONObject(current), targets, stunKey, entrySession)
                    : null;
            synchronized (this) {
                if (round.cancelled)return new ForwardChainProbeStatus(State.CANCELLED,"部署已更换");
                if (!round.stillValid()) {
                    // Indexed probes already isolate a replaced exit. Discard its old measurements
                    // even when it was only a backup, without changing the confirmed route.
                    if (trusted(pathSessions.get(current)) && round.current(chain.getInNodeId())
                            && pathSessions.stream().anyMatch(s -> s != null && !s.current())) {
                        return saveProbeWarning(chain, PROBE_SESSION_WARNING, pathSessions);
                    }
                    return incompleteRound(chain, PROBE_SESSION_WARNING);
                }
                if (disconnected == IncumbentStatus.UNKNOWN)
                    return incompleteRound(chain, "当前出口控制连接已断开，入口探测结果待核实，保留上次确认路径");
                var frozen = new ProbeSessions(Map.copyOf(round.sessions));
                var pinned = pathSessions.stream().map(s -> s == null ? null : frozen).toList();
                return applyProbeResults(chain, paths, rows, pinned, disconnected == IncumbentStatus.REACHABLE);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.info("转发链 {} 探测已中断", id);
            return new ForwardChainProbeStatus(State.CANCELLED, "本轮探测已中断");
        }
    }

    private RouteVerifier.Reading reading(JSONObject p) {
        boolean ok=p.getBooleanValue("available");
        boolean unknown=p.getBooleanValue("probeBusy")||p.getBooleanValue("inconclusive");
        return new RouteVerifier.Reading(ok?"UP":unknown?"UNKNOWN":"DOWN",ok?p.getDouble("latencyMs"):null,System.currentTimeMillis());
    }

    private ForwardChainProbeStatus verifySegments(SegmentRound r,JSONArray paths,List<ProbeSessions> sessions,String stunKey)
            throws InterruptedException {
        var chain=r.chain;
        r.collect(probeExecutor);
        if(r.cancelled)return new ForwardChainProbeStatus(State.CANCELLED,"链配置已变更");
        int old=validPathIndex(chain,paths);
        var incumbent=paths.getJSONObject(old);
        var v=new RouteVerifier(r,old,incumbent.getString("activeTarget"));
        r.verifier=v;
        if(!r.current(chain.getInNodeId()) || !r.stillValid())return incompleteRound(chain,PROBE_SESSION_WARNING);
        if(r.samples.values().stream().anyMatch(s->"ROUND_BUDGET".equals(s.reason())||"BUSY".equals(s.reason()))) {
            v.uncertain=true;
            return incompleteRound(chain,"本轮探测预算耗尽或节点繁忙，保留当前路径");
        }
        // The segment collection deadline has already sealed its samples. Bound verification separately.
        long verifyUntil = System.nanoTime() + java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(r.budgetMs());
        boolean indexedEcho = r.graph.echo && "udp".equals(chain.getProtocol()) && r.graph.targets.size() > 1;
        v.verify(probeExecutor,pair->{
            if(r.cancelled||!r.current(chain.getInNodeId())||System.nanoTime()>=verifyUntil||Thread.currentThread().isInterrupted())return null;
            // An exit that did not acknowledge its echo table may map an index to a different host.
            if (indexedEcho && !trusted(sessions.get(pair.path()))) return null;
            String target=r.graph.targets.get(pair.target());
            var p=new JSONObject(paths.getJSONObject(pair.path()));
            WebSocketServer.withBudget(verifyUntil, () -> WebSocketServer.withProbeSessions(r.sessions, () -> {
                probePath(chain, p, stunKey, pair.target(), ForwardChainTargets.extractHost(target),
                        ForwardChainTargets.extractPort(target), r.graph.stun ? null : target);
                return true;
            }));
            return reading(p);
        });
        synchronized(this){
            var latest=getById(chain.getId());
            if(r.cancelled || !sameProbeState(chain,latest) || hasJournal(chain.getId()))
                return new ForwardChainProbeStatus(State.CANCELLED,"部署或已确认路径已变更");
            boolean pending=incumbent.getBooleanValue("pathPending")||incumbent.getBooleanValue("pairPending");
            // A failed first pin has no confirmed target to restore. Reconfirm both ends
            // with a verified pair, even if the first target is still down.
            r.reconciling = pending;
            if (pending && v.hasIncumbent) v.winner = v.current;
            var chosen=r.graph.paths.get(v.winner.path());
            boolean missing=chosen.links().stream().anyMatch(id->!r.current(r.graph.edges.get(id).destNodeId()));
            boolean stillUp=v.checked.entrySet().stream().anyMatch(e->e.getKey().path()==old&&e.getValue().ms()!=null);
            if(v.uncertain||!r.stillValid()||System.nanoTime()>=verifyUntil||
                    missing||!trusted(sessions.get(v.winner.path()))||
                    (stillUp && r.samples.values().stream().anyMatch(s->"UNKNOWN".equals(s.state())))){
                r.verificationBudgetExhausted = System.nanoTime() >= verifyUntil;
                v.uncertain=true;
                return incompleteRound(chain,"分段或整链证据不足，保留上次确认路径");
            }
            List<List<Double>> rows=new ArrayList<>();
            for(int i=0;i<paths.size();i++){
                var p=paths.getJSONObject(i);
                p.remove("probeWarning");p.remove("probeSamples");p.remove("probeTarget");p.remove("probeBusy");
                p.remove("inconclusive");
                p.remove("lastProbeTime");p.remove("latencyMs");p.remove("available");
                var list=new JSONArray();
                var stats=new DoubleSummaryStatistics();
                var row=new ArrayList<Double>();
                for(int t=0;t<v.width;t++){
                    var a=v.at(i,t);
                    row.add(a==null?null:a.ms());
                    if(a==null)continue;
                    p.put("lastProbeTime",a.at());
                    String address=r.graph.targets.get(t);
                    if(!v.pairs&&!v.coverage&&!r.graph.stun)p.put("probeTarget",address);
                    list.add(JSONObject.of("target",address,"latencyMs",a.ms(),"state",a.state(),
                            "error",a.ms()==null?"整链验证失败":null));
                    if(a.ms()!=null)stats.accept(a.ms());
                }
                if(v.coverage||v.pairs) {rows.add(row);p.put("probeSamples",list);}
                p.put("verified",!list.isEmpty());
                p.put("error",list.isEmpty()?"本轮未验证":stats.getCount()==0?"整链验证失败":null);
                if(!list.isEmpty())p.put("available",stats.getCount()>0);
                if(stats.getCount()>0)p.put("latencyMs",v.coverage?stats.getAverage():stats.getMin());
            }
            // Freeze the sessions on the actual command thread, including single-target chains.
            var pinned=new ArrayList<>(sessions);
            pinned.set(v.winner.path(),new ProbeSessions(Map.copyOf(r.sessions)));
            return commitResults(chain,paths,rows,pinned,false,v);
        }
    }

    // Evidence from a disconnected incumbent is only used to avoid a disruptive
    // switch. It is never used as a latency or coverage sample.
    private enum IncumbentStatus { REACHABLE, DOWN, UNKNOWN }

    private IncumbentStatus checkIncumbent(ForwardChain chain, JSONObject incumbent, List<String> targets,
                                           String key, ProbeSessions entry) {
        boolean udp = usesUdpProbe(chain);
        if (udp && "quic".equals(chain.getProtocol())) return IncumbentStatus.UNKNOWN;
        String pinned = configuredTarget(targets, incumbent.getString("activeTarget"));
        if (udp && (targets.isEmpty() || (pinned != null && UDP_ECHO.equals(chain.getProbeMode())
                && !ForwardChainTargets.hostKey(ForwardChainTargets.extractHost(pinned)).equals(
                ForwardChainTargets.hostKey(ForwardChainTargets.extractHost(targets.get(0))))))) return IncumbentStatus.UNKNOWN;
        List<String> checks = udp ? targets.subList(0, 1) : pinned == null ? targets : List.of(pinned);
        for (String target : checks) {
            if (!entry.current()) return IncumbentStatus.UNKNOWN;
            JSONObject sample = new JSONObject(incumbent);
            String host = ForwardChainTargets.extractHost(target);
            WebSocketServer.withProbeSessions(entry.ids(), () -> {
                probePath(chain, sample, key, 0, host, ForwardChainTargets.extractPort(target), target);
                return null;
            });
            if (!entry.current() || sample.getBooleanValue("inconclusive") || sample.getBooleanValue("probeBusy"))
                return IncumbentStatus.UNKNOWN;
            if (sample.getBooleanValue("available")) return IncumbentStatus.REACHABLE;
        }
        return IncumbentStatus.DOWN;
    }

    private synchronized ForwardChainProbeStatus applyProbeResults(ForwardChain chain, JSONArray fresh, List<List<Double>> rows, List<ProbeSessions> pathSessions, boolean keepDisconnected) {
        return commitResults(chain,fresh,rows,pathSessions,keepDisconnected,null);
    }

    private ForwardChainProbeStatus commitResults(ForwardChain chain,JSONArray fresh,List<List<Double>> rows,
            List<ProbeSessions> pathSessions,boolean keepDisconnected,RouteVerifier verified) {
        Long id = chain.getId();
        ForwardChain updated = getById(id);
        if (!sameProbeState(chain, updated) || hasJournal(id)) {
            return new ForwardChainProbeStatus(State.CANCELLED, "转发链配置或状态已变更，本轮结果已作废");
        }

        int oldSelected = updated.getSelectedPathIndex() == null ? 0 : updated.getSelectedPathIndex();
        List<Double> latencies = new ArrayList<>();
        List<Boolean> availability = new ArrayList<>();
        for (int i = 0; i < fresh.size(); i++) {
            JSONObject path = fresh.getJSONObject(i);
            if (!trusted(pathSessions.get(i))) {
                clearUnverifiedSamples(path);
                if (!rows.isEmpty()) Collections.fill(rows.get(i), null);
            }
            availability.add(Boolean.TRUE.equals(path.getBoolean("available")));
            latencies.add(path.getDouble("latencyMs"));
        }
        if (keepDisconnected || (!availability.contains(true) && pathSessions.stream().anyMatch(session -> !trusted(session)))) {
            String message = keepDisconnected ? "当前出口控制连接已断开，入口仍能探通当前路径，保留路径并等待重新确认"
                    : "没有测通可确认的备用路径，保留当前路径；部分出口业务状态待核实";
            fresh.getJSONObject(oldSelected).put("probeWarning", message);
            boolean saved = update(new LambdaUpdateWrapper<ForwardChain>().eq(ForwardChain::getId, id)
                    .set(ForwardChain::getPathsJson, fresh.toJSONString()));
            return new ForwardChainProbeStatus(saved && keepDisconnected ? State.KEPT : State.FAILED, saved ? message : "保存探测结果失败");
        }
        if (!rows.isEmpty() && "latency".equals(updated.getStrategy())) {
            return applyFastestPair(updated, fresh, rows, oldSelected, pathSessions, verified);
        }
        int selected = verified!=null ? verified.winner.path() : rows.isEmpty()
                ? ForwardChainSelection.choosePath(latencies, availability, oldSelected, updated.getSwitchThresholdMs())
                : ForwardChainSelection.chooseByCoverage(rows, oldSelected, updated.getSwitchThresholdMs());
        ProbeSessions sessions = pathSessions.get(selected);
        if (!trusted(sessions)) return incompleteRound(chain, PROBE_SESSION_WARNING);
        ForwardChainProbeStatus result;
        JSONArray previous = JSON.parseArray(updated.getPathsJson());
        JSONObject incumbent = previous.getJSONObject(oldSelected);
        boolean pending = incumbent.getBooleanValue("pathPending");
        if (selected != oldSelected || pending) {
            if (!pending) {
                incumbent.put("pathPending", true);
                if (!update(new LambdaUpdateWrapper<ForwardChain>().eq(ForwardChain::getId, id)
                        .set(ForwardChain::getPathsJson, previous.toJSONString()))) {
                    return new ForwardChainProbeStatus(State.FAILED, "保存入口待确认状态失败");
                }
            }
            JSONObject winner = fresh.getJSONObject(selected);
            GostDto changed = WebSocketServer.withProbeSessions(sessions.ids(), () -> configureIngress(updated, winner, true));
            if (success(changed) && sessions.current()) {
                fresh.getJSONObject(oldSelected).remove("pathPending");
                result = selected == oldSelected ? new ForwardChainProbeStatus(State.KEPT, PATH_KEPT_MESSAGE)
                        : new ForwardChainProbeStatus(State.SWITCHED, PATH_SWITCHED_MESSAGE);
            } else {
                log.warn("转发链 {} 路径切换失败: {}", id, changed == null ? "节点无响应" : changed.getMsg());
                selected = oldSelected;
                fresh.getJSONObject(oldSelected).put("pathPending", true);
                result = new ForwardChainProbeStatus(State.FAILED, "入口路径待节点确认");
            }
        } else {
            String message = availability.contains(true) ? PATH_KEPT_MESSAGE : NO_PATH_MESSAGE;
            result = new ForwardChainProbeStatus(State.KEPT, message);
        }
        boolean saved = update(new LambdaUpdateWrapper<ForwardChain>().eq(ForwardChain::getId, id)
                .set(ForwardChain::getPathsJson, fresh.toJSONString())
                .set(ForwardChain::getSelectedPathIndex, selected)
                .set(ForwardChain::getUpdatedTime, System.currentTimeMillis()));
        return saved ? result : new ForwardChainProbeStatus(State.FAILED, "保存探测结果失败");
    }

    private ForwardChainProbeStatus applyFastestPair(ForwardChain chain, JSONArray paths, List<List<Double>> rows, int oldPath, List<ProbeSessions> pathSessions,RouteVerifier verified) {
        List<String> targets = ForwardChainTargets.effectiveTargets(chain);
        boolean echo = UDP_ECHO.equals(chain.getProbeMode());
        List<String> hosts = echo ? ForwardChainTargets.distinctHosts(targets).stream().map(ForwardChainTargets::hostKey).toList() : List.of();
        JSONArray previous = JSON.parseArray(chain.getPathsJson());
        JSONObject incumbent = previous.getJSONObject(oldPath);
        String oldTarget = configuredTarget(targets, incumbent.getString("activeTarget"));
        boolean pending = incumbent.getBooleanValue("pairPending");
        double best = Double.POSITIVE_INFINITY;
        Double incumbentTime = null;
        int selected = oldPath;
        String target = oldTarget;
        if (verified == null) for (int i = 0; i < rows.size(); i++) {
            for (int j = 0; j < targets.size(); j++) {
                String address = targets.get(j);
                int column = echo ? hosts.indexOf(ForwardChainTargets.hostKey(ForwardChainTargets.extractHost(address))) : j;
                Double ms = rows.get(i).get(column);
                if (ms == null) continue;
                if (i == oldPath && address.equals(oldTarget)) incumbentTime = ms;
                if (ms < best) {
                    best = ms;
                    selected = i;
                    target = address;
                }
            }
        }
        if (incumbentTime != null && incumbentTime - best <= chain.getSwitchThresholdMs()) {
            selected = oldPath;
            target = oldTarget;
        }
        if(verified!=null){
            selected=verified.winner.path();
            int column=verified.winner.target();
            target=oldTarget;
            var reading = verified.at(selected, column);
            if (reading != null && reading.ms() != null) {
                best = reading.ms();
                if(!echo)target=targets.get(column);
                else if(oldTarget==null||!ForwardChainTargets.hostKey(ForwardChainTargets.extractHost(oldTarget)).equals(hosts.get(column)))
                    target=targets.stream().filter(a->ForwardChainTargets.hostKey(ForwardChainTargets.extractHost(a)).equals(hosts.get(column))).findFirst().orElseThrow();
            }
        }
        ProbeSessions sessions = pathSessions.get(selected);
        if (!trusted(sessions)) return incompleteRound(chain, PROBE_SESSION_WARNING);
        boolean changed = selected != oldPath || !Objects.equals(target, oldTarget);
        boolean failed = false;
        if (target != null && (changed || pending)) {
            // Persist uncertainty before issuing commands. Lost replies or a panel restart must
            // cause both endpoint and ingress to be reconciled even if the next winner is unchanged.
            if (!pending) {
                incumbent.put("pairPending", true);
                if (!update(new LambdaUpdateWrapper<ForwardChain>().eq(ForwardChain::getId, chain.getId())
                        .set(ForwardChain::getPathsJson, previous.toJSONString()))) {
                    return new ForwardChainProbeStatus(State.FAILED, "保存组合切换状态失败");
                }
            }
            JSONObject winner = paths.getJSONObject(selected);
            String desired = target;
            boolean independent = isNftChain(chain) && engineDeploymentService != null;
            boolean ingressUncertain;
            if (independent) {
                ingressUncertain = true;
                GostDto ack = trusted(sessions) ? WebSocketServer.withProbeSessions(sessions.ids(),
                        () -> engineDeploymentService.selectChainPair(chain, nodeService.getById(chain.getInNodeId()),
                                winner, targets, desired)) : null;
                pending = !success(ack) || !sessions.current();
                if (pending) log.warn("转发链 {} 组合切换待确认: {}", chain.getId(),
                        ack == null ? PROBE_SESSION_WARNING : ack.getMsg());
            } else {
                boolean pinned = trusted(sessions) && success(WebSocketServer.withProbeSessions(sessions.ids(),
                        () -> pinExit(chain, winner, targets, desired))) && sessions.current();
                ingressUncertain = pending || (pinned && selected != oldPath);
                pending = !pinned || (ingressUncertain && (!success(WebSocketServer.withProbeSessions(sessions.ids(),
                        () -> configureIngress(chain, winner, true))) || !sessions.current()));
            }
            if (pending) {
                failed = true;
                selected = oldPath;
                target = oldTarget;
                // Restore the last confirmed combination when possible; otherwise retry next cycle.
                ProbeSessions original = pathSessions.get(oldPath);
                if (trusted(original) && oldTarget != null && WebSocketServer.withProbeSessions(original.ids(), () ->
                        independent ? success(engineDeploymentService.selectChainPair(chain,
                                nodeService.getById(chain.getInNodeId()), incumbent, targets, oldTarget)) && original.current()
                                : success(pinExit(chain, incumbent, targets, oldTarget)) && original.current()
                                && (!ingressUncertain || success(configureIngress(chain, incumbent, true))) && original.current())) pending = false;
            }
        }
        for (int i = 0; i < paths.size(); i++) {
            JSONObject path = paths.getJSONObject(i);
            path.remove("pairPending");
            path.remove("activeTarget");
            path.remove("activeTargetLatency");
        }
        JSONObject active = paths.getJSONObject(selected);
        active.put("pairPending", pending);
        active.put("activeTarget", target);
        if (target != null) {
            int column = echo ? hosts.indexOf(ForwardChainTargets.hostKey(ForwardChainTargets.extractHost(target))) : targets.indexOf(target);
            if (column >= 0) active.put("activeTargetLatency", rows.get(selected).get(column));
        }
        boolean saved = update(new LambdaUpdateWrapper<ForwardChain>().eq(ForwardChain::getId, chain.getId())
                .set(ForwardChain::getPathsJson, paths.toJSONString())
                .set(ForwardChain::getSelectedPathIndex, selected)
                .set(ForwardChain::getUpdatedTime, System.currentTimeMillis()));
        if (!saved || failed || pending) return new ForwardChainProbeStatus(State.FAILED,
                pending || !saved ? "路径与目标组合待重新确认" : "组合切换失败，已恢复原组合");
        if (!Double.isFinite(best)) return new ForwardChainProbeStatus(State.KEPT, NO_PATH_MESSAGE);
        return new ForwardChainProbeStatus(changed ? State.SWITCHED : State.KEPT,
                selected != oldPath ? PATH_SWITCHED_MESSAGE : PATH_KEPT_MESSAGE);
    }

    private GostDto pinExit(ForwardChain chain, JSONObject path, List<String> targets, String target) {
        JSONArray hops = path.getJSONArray("hops");
        JSONObject exit = hops.getJSONObject(hops.size() - 1);
        long node = exit.getLongValue("nodeId");
        if (isNftChain(chain) && engineDeploymentService != null) {
            Node exitNode = nodeService.getById(node);
            String suffixKey = exit.getString("suffixKey");
            return engineDeploymentService.pinChainExitTarget(chain, exitNode, suffixKey, target);
        }
        String name = exit.getString("endpointName");
        if (name == null) name = endpointName(chain.getId(), node);
        return GostUtil.selectChainExitTarget(node, name, exit.getIntValue("port"), chain.getProtocol(),
                autherName(chain.getId(), node), targets, target, quicProbeTargets(chain, targets));
    }

    private void probePath(ForwardChain chain, JSONObject path, String stunKey,
                           int targetIndex, String tcpHost, int tcpPort, String probeTargetLabel) {
        Long entryId = chain.getInNodeId();
        path.put("available", false);
        path.put("latencyMs", null);
        path.remove("inconclusive");
        path.remove("probeBusy");
        path.remove("verified");
        path.put("error", "该路径探测未完成");
        path.put("probeTarget", probeTargetLabel);
        try {
            boolean udpProbe = usesUdpProbe(chain);
            GostDto result;
            if (udpProbe && "quic".equals(chain.getProtocol())) {
                JSONArray hops = path.getJSONArray("hops");
                long exitId = hops.getJSONObject(hops.size() - 1).getLongValue("nodeId");
                if (!WebSocketServer.supportsProbe(entryId, "quicUdpProbe") || !WebSocketServer.supportsProbe(exitId, "quicUdpProbe")) {
                    throw new IllegalStateException("入口或出口未连接，或节点版本不支持 QUIC 路径 UDP 探测");
                }
                result = GostUtil.probeQuicUdp(entryId, path.getString("name"), chain.getProbeTimeoutMs(), chain.getProbeMode(), probeTargetLabel);
            } else if (udpProbe) {
                JSONObject first = path.getJSONArray("hops").getJSONObject(0);
                Integer port = first.getInteger("stunPort");
                if (port == null) throw new IllegalStateException("路径缺少 UDP 探测中继");
                NftProbeScope.Stamp echoStamp = null;
                if (UDP_ECHO.equals(chain.getProbeMode()) && NftProbeScope.required(chain)) {
                    var hops = path.getJSONArray("hops");
                    long exit = hops.getJSONObject(hops.size() - 1).getLongValue("nodeId");
                    echoStamp = NftProbeScope.capture(chain, exit, ForwardChainTargets.extractHost(probeTargetLabel), 0, true);
                    if (!echoStamp.current()) {
                        path.put("inconclusive", true);
                        path.put("error", "出口地址待核实");
                        return;
                    }
                }
                result = GostUtil.UdpProbeThroughChain(entryId, formatAddress(first.getString("host"), port), stunKey,
                        chain.getProbeTimeoutMs(), chain.getProbeMode(), UDP_ECHO.equals(chain.getProbeMode()) ? targetIndex : 0);
                if (echoStamp != null && !echoStamp.current()) {
                    path.put("inconclusive", true);
                    path.put("error", "出口地址已变化，等待补测");
                    return;
                }
            } else if (isNftChain(chain)) {
                result = probeNftTcpChain(chain, path, tcpHost, tcpPort);
            } else {
                result = GostUtil.TcpPingThroughChain(entryId, path.getString("name"), tcpHost, tcpPort, chain.getProbeTimeoutMs());
            }
            JSONObject data = result == null || result.getData() == null ? new JSONObject() : JSON.parseObject(JSON.toJSONString(result.getData()));
            if (result != null && (Objects.equals(result.getCode(), 429)
                    || "节点探测并发已满，请稍后重试".equals(result.getMsg())
                    || "节点探测并发已满，请稍后重试".equals(data.getString("errorMessage")))) {
                path.put("probeBusy", true);
                return;
            }
            Object raw = data.get(udpProbe ? "latencyMs" : "averageTime");
            Double latency = raw instanceof Number n ? n.doubleValue() : null;
            boolean inconclusive = data.getBooleanValue("inconclusive");
            boolean ok = success(result) && Boolean.TRUE.equals(data.get("success")) && !inconclusive
                    && latency != null && Double.isFinite(latency) && latency >= 0 && latency <= chain.getProbeTimeoutMs();
            boolean measuredFailure = success(result) ? Boolean.FALSE.equals(data.get("success"))
                    : Boolean.TRUE.equals(data.get("dataFailure"));
            if (!ok && (inconclusive || !measuredFailure)) path.put("inconclusive", true);
            path.put("available", ok);
            path.put("latencyMs", ok ? latency : null);
            String error = data.getString("errorMessage");
            if (error == null) error = success(result) ? "未收到有效探测结果" : result == null ? "节点无响应" : result.getMsg();
            path.put("error", ok ? null : error);
        } catch (Exception e) {
            path.put("available", false);
            path.put("latencyMs", null);
            path.put("inconclusive",true);
            path.put("error", "探测失败：" + e.getMessage());
        }
        path.put("lastProbeTime", System.currentTimeMillis());
    }

    private int resolveHopProbePort(ForwardChain chain, JSONObject hop) {
        if (hop != null && hop.getInteger("stunPort") != null && hop.getIntValue("stunPort") > 0) {
            return hop.getIntValue("stunPort");
        }
        if (chain != null && chain.getEndpointPortsJson() != null && hop != null) {
            JSONObject epJson = JSON.parseObject(chain.getEndpointPortsJson());
            JSONArray endpoints = epJson != null ? epJson.getJSONArray("endpoints") : null;
            String suffixKey = hop.getString("suffixKey");
            if (endpoints != null && suffixKey != null) {
                for (int i = 0; i < endpoints.size(); i++) {
                    JSONObject ep = endpoints.getJSONObject(i);
                    if (ep != null && suffixKey.equals(ep.getString("suffixKey"))) {
                        return ep.getIntValue("stunPort");
                    }
                }
            }
        }
        return 0;
    }

    private GostDto probeNftTcpChain(ForwardChain chain, JSONObject path, String tcpHost, int tcpPort) {
        GostDto out = new GostDto();
        out.setCode(1);
        JSONArray hops = path.getJSONArray("hops");
        if (hops == null || hops.isEmpty()) {
            out.setMsg("转发链缺少跳点");
            return out;
        }
        long entryId = chain.getInNodeId();
        long rev = chain.getConfirmedRev() != null && chain.getConfirmedRev() > 0 ? chain.getConfirmedRev() : 1L;
        String roundId = UUID.randomUUID().toString();
        String nonce = UUID.randomUUID().toString();
        String suffixKey = hops.getJSONObject(0).getString("suffixKey");
        String targetRef = formatAddress(tcpHost, tcpPort);

        JSONObject scope = new JSONObject();
        scope.put("chainId", chain.getId());
        scope.put("deploymentId", "op-chain-" + chain.getId() + "-" + rev);
        scope.put("revision", rev);
        scope.put("roundId", roundId);
        scope.put("session", WebSocketServer.activeNftSessionId(entryId));
        scope.put("source", entryId);
        scope.put("destination", 0L);
        scope.put("suffix", suffixKey == null ? "" : suffixKey);
        scope.put("targetRef", targetRef);
        scope.put("nonce", nonce);
        NftProbeScope.Stamp targetStamp = null;
        List<String> tickets = new ArrayList<>(Collections.nCopies(hops.size(), null));
        for (int i = hops.size() - 1; i >= 0; i--) {
            JSONObject hop = hops.getJSONObject(i);
            long hopNodeId = hop.getLongValue("nodeId");
            int probePort = resolveHopProbePort(chain, hop);
            if (probePort <= 0) {
                out.setMsg(DisplayNames.nodeLabel(hop.getString("nodeName")) + "缺少 TCP 探测端口");
                return out;
            }
            JSONObject issueReq = new JSONObject();
            issueReq.put("action", "issue");
            issueReq.put("scope", scope);
            issueReq.put("listenPort", probePort);
            issueReq.put("allowedKind", "TCP_CHAIN");
            if (i == hops.size() - 1) {
                issueReq.put("targetHost", tcpHost);
                issueReq.put("targetPort", tcpPort);
                if (NftProbeScope.required(chain)) {
                    targetStamp = NftProbeScope.capture(chain,hopNodeId,tcpHost,tcpPort,false);
                    if (targetStamp.version()==0) {
                        out.setMsg("出口地址待核实");
                        return out;
                    }
                    issueReq.put("domain",NftProbeScope.request(chain,targetStamp,NftProbeScope.family(chain),
                            hop.getString("endpointName"),false));
                }
            } else {
                JSONObject nextHop = hops.getJSONObject(i + 1);
                issueReq.put("nextHost", nextHop.getString("host"));
                issueReq.put("nextPort", resolveHopProbePort(chain, nextHop));
            }
            GostDto issued = WebSocketServer.send_msg(hopNodeId, issueReq, "NftProbeTcpSegment", "nftProbeV1");
            JSONObject issuedData = issued == null || issued.getData() == null ? null
                    : JSON.parseObject(JSON.toJSONString(issued.getData()));
            String ticket = issuedData != null ? issuedData.getString("ticket") : null;
            if (issued == null || !Integer.valueOf(0).equals(issued.getCode()) || ticket == null || ticket.isBlank()) {
                out.setMsg(issued != null && issued.getMsg() != null ? issued.getMsg() : "探测授权下发失败");
                return out;
            }
            tickets.set(i, ticket);
        }

        JSONObject firstHop = hops.getJSONObject(0);
        int firstProbePort = resolveHopProbePort(chain, firstHop);
        List<Map<String, Object>> remainingHops = new ArrayList<>();
        for (int i = 1; i < hops.size(); i++) {
            JSONObject h = hops.getJSONObject(i);
            remainingHops.add(Map.of("ip", h.getString("host"), "port", resolveHopProbePort(chain, h)));
        }
        JSONObject probeReq = new JSONObject();
        probeReq.put("action", "probeChain");
        probeReq.put("addr", formatAddress(firstHop.getString("host"), firstProbePort));
        probeReq.put("hops", remainingHops);
        probeReq.put("scope", scope);
        probeReq.put("ticket", tickets.get(0));
        if (tickets.size() > 1) {
            probeReq.put("hopTickets", tickets.subList(1, tickets.size()));
        }
        probeReq.put("timeoutMs", chain.getProbeTimeoutMs());

        GostDto resp = WebSocketServer.send_msg(entryId, probeReq, "NftProbeTcpChain", "nftProbeV1");
        if (targetStamp!=null && !targetStamp.current()) {
            out.setMsg("出口地址已变化，等待补测");
            return out;
        }
        if (resp == null) {
            out.setMsg("入口节点未响应");
            return out;
        }
        JSONObject rawData = resp.getData() == null ? new JSONObject()
                : JSON.parseObject(JSON.toJSONString(resp.getData()));
        boolean up = Integer.valueOf(0).equals(resp.getCode()) && "UP".equals(rawData.getString("state"));
        boolean inconclusive = "UNKNOWN".equals(rawData.getString("state"));
        JSONObject normalized = new JSONObject();
        normalized.put("success", up);
        if (rawData.get("latencyMs") != null) {
            normalized.put("averageTime", rawData.get("latencyMs"));
        }
        normalized.put("inconclusive", inconclusive);
        normalized.put("dataFailure", rawData.getBooleanValue("dataFailure"));
        String errMsg = rawData.getString("errorMessage");
        if (errMsg == null) errMsg = rawData.getString("reason");
        if (errMsg == null && !up) errMsg = resp.getMsg();
        normalized.put("errorMessage", errMsg);
        out.setCode(resp.getCode() != null ? resp.getCode() : 1);
        out.setMsg(resp.getMsg());
        out.setData(normalized);
        return out;
    }

    // A pending acknowledgement can change without a redeployment or updated_time change.
    private boolean sameProbeState(ForwardChain snapshot, ForwardChain current) {
        return sameDeployment(snapshot, current)
                && Objects.equals(snapshot.getSelectedPathIndex(), current.getSelectedPathIndex())
                && Objects.equals(snapshot.getPathsJson(), current.getPathsJson());
    }

    private boolean sameDeployment(ForwardChain snapshot, ForwardChain current) {
        // A probe started before a protocol/port edit must never restore its old
        // path endpoints or retarget the new raw UDP ingress to a retired port.
        return current != null && Objects.equals(current.getStatus(), 1)
                && Objects.equals(snapshot.getUpdatedTime(), current.getUpdatedTime())
                && sameTopology(snapshot, current)
                && Objects.equals(snapshot.getProbeMode(), current.getProbeMode())
                && Objects.equals(normalizeUdpEchoPort(snapshot.getUdpEchoPort()), normalizeUdpEchoPort(current.getUdpEchoPort()))
                && Objects.equals(snapshot.getEndpointPortsJson(), current.getEndpointPortsJson());
    }

    private static int normalizeUdpEchoPort(Integer port) {
        return port != null && port >= 1 && port <= 65535 ? port : UDP_ECHO_PORT;
    }

    private boolean sameRoute(ForwardChain snapshot, ForwardChain current) {
        return Objects.equals(snapshot.getProtocol(), current.getProtocol())
                && Objects.equals(snapshot.getInNodeId(), current.getInNodeId())
                && Objects.equals(snapshot.getInPort(), current.getInPort())
                && (Objects.equals(snapshot.getHopsJson(), current.getHopsJson())
                        || Objects.equals(JSON.parseArray(snapshot.getHopsJson()), JSON.parseArray(current.getHopsJson())));
    }

    private boolean sameTopology(ForwardChain snapshot, ForwardChain current) {
        return sameRoute(snapshot, current)
                && Objects.equals(snapshot.getTargetHost(), current.getTargetHost())
                && Objects.equals(snapshot.getTargetPort(), current.getTargetPort())
                && Objects.equals(ForwardChainTargets.effectiveTargets(snapshot), ForwardChainTargets.effectiveTargets(current))
                && Objects.equals(normalizeStrategy(snapshot.getStrategy()), normalizeStrategy(current.getStrategy()));
    }

    private static boolean supportsUdpProbeMode(String protocol) {
        return "udp".equals(protocol) || "quic".equals(protocol);
    }

    private static List<String> quicProbeTargets(ForwardChain chain, List<String> targets) {
        if (!"quic".equals(chain.getProtocol())) return List.of();
        if (UDP_STUN.equals(chain.getProbeMode())) return List.of("stun.l.google.com:19302");
        if (!UDP_ECHO.equals(chain.getProbeMode())) return List.of();
        int port = normalizeUdpEchoPort(chain.getUdpEchoPort());
        return ForwardChainTargets.distinctHosts(targets).stream().map(host -> ForwardChainTargets.formatAddress(host, port)).toList();
    }

    private boolean usesUdpProbe(ForwardChain chain) {
        return UDP_STUN.equals(chain.getProbeMode()) || UDP_ECHO.equals(chain.getProbeMode());
    }

    private String udpStunKey(ForwardChain chain, Node entry) {
        return sha256Hex("fluxchain-udp-stun:" + chain.getId() + ":" + entry.getSecret());
    }

    private String stunServiceName(JSONObject endpoint) {
        return endpoint.getString("name") + "_stun";
    }

    private String autherName(Long chainId, Long nodeId) { return "fc_auth_" + chainId + "_" + nodeId; }
    private String authUsername(Long chainId, Long nodeId) { return "fc_" + chainId + "_" + nodeId; }
    private String authPassword(Long chainId, Node node) {
        return sha256Hex(node.getSecret() + ":flux-chain:" + chainId + ":" + node.getId());
    }

    private String endpointName(Long chainId, Long nodeId) { return "fcx_" + chainId + "_" + nodeId; }
    private String stageChainName(Long chainId, String suffixHash) { return "fcstage_" + chainId + "_" + suffixHash; }
    private String formatAddress(String host, Integer port) { return host != null && host.contains(":") && !host.startsWith("[") ? "[" + host + "]:" + port : host + ":" + port; }
    private boolean success(GostDto result) { return result != null && result.getCode() != null && result.getCode() == 0; }
}
