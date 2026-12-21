package com.admin.service.impl;

import com.admin.common.utils.NftProbeScope;
import com.admin.common.utils.ForwardChainTargets;
import com.admin.common.utils.DisplayNames;
import com.admin.common.dto.ForwardDto;
import com.admin.common.dto.ForwardTargetHealthConfig;
import com.admin.common.annotation.SerializeNodePorts;
import com.admin.service.nft.DomainDeployment;
import com.admin.common.dto.ForwardUpdateDto;
import com.admin.common.dto.ForwardWithTunnelDto;
import com.admin.common.dto.GostDto;
import com.admin.common.lang.R;
import com.admin.common.utils.GostUtil;
import com.admin.common.utils.ForwardLoopGuard;
import com.admin.common.utils.JwtUtil;
import com.admin.common.utils.UdpEchoKeyUtil;
import com.admin.common.utils.WebSocketServer;
import com.admin.entity.*;
import com.admin.mapper.ForwardMapper;
import com.admin.service.*;
import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.BeanUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Lazy;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

/**
 * <p>
 * 端口转发服务实现类
 * </p>
 *
 * @author QAQ
 * @since 2025-06-03
 */
@Slf4j
@Service
public class ForwardServiceImpl extends ServiceImpl<ForwardMapper, Forward> implements ForwardService {
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.admin.service.nft.EngineSwitchService switches;


    // 常量定义
    private static final String GOST_SUCCESS_MSG = "OK";
    private static final String GOST_NOT_FOUND_MSG = "not found";
    private static final int ADMIN_ROLE_ID = 0;
    private static final int TUNNEL_TYPE_PORT_FORWARD = 1;
    private static final int TUNNEL_TYPE_TUNNEL_FORWARD = 2;
    private static final int FORWARD_STATUS_ACTIVE = 1;
    private static final int FORWARD_STATUS_PAUSED = 0;
    private static final int FORWARD_STATUS_ERROR = -1;
    private static final int TUNNEL_STATUS_ACTIVE = 1;
    private static final String TCP_PROBE = "tcp";
    private static final String UDP_STUN = "udp_stun";
    private static final String UDP_ECHO = "udp_echo";
    private static final String STUN_HOST = "stun.l.google.com";
    private static final int STUN_PORT = 19302;
    private static final int UDP_ECHO_PORT = 19302;
    private static final int UDP_PROBE_TIMEOUT_MS = 3000;
    private static final long USER_DIAGNOSE_COOLDOWN_MS = 5_000L;
    private static final long DIAGNOSE_TIMEOUT_MS = 20_000L;
    private static final int MAX_FORWARD_TARGETS = 8;
    private static final int MAX_FORWARD_TARGET_CHARS = 20_480;
    // A slot is 1,000 units of worst-case work per second. Leave room below the node's 16 live probes.
    private static final int NODE_PROBE_LOAD_LIMIT = 12_000;
    private static final int USER_PROBE_LOAD_LIMIT = 6_000;

    private static final long BYTES_TO_GB = 1024L * 1024L * 1024L;

    private final ConcurrentHashMap<Integer, Long> userDiagnoseCooldowns = new ConcurrentHashMap<>();
    @Resource private com.admin.mapper.SpeedLimitMapper speedLimits;
    @Resource private com.admin.service.ForwardIntentService intents;

    private boolean invalidGrantLimiter(UserTunnel grant) {
        return grant != null && grant.getSpeedId() != null && speedLimits.forTunnel(grant.getSpeedId(), grant.getTunnelId()) == null;
    }
    @Resource @org.springframework.context.annotation.Lazy private com.admin.service.QuotaPauseService quotaPauses;
    private final Set<Integer> activeUserDiagnoses = ConcurrentHashMap.newKeySet();
    private LongSupplier clock = System::currentTimeMillis;

    @Resource
    @Lazy
    private TunnelService tunnelService;

    @Resource
    UserTunnelService userTunnelService;

    @Resource
    UserService userService;

    @Resource
    NodeService nodeService;

    @Resource
    private NodePortUsageService portUsageService;


    @Override
    @SerializeNodePorts
    public R createForward(ForwardDto forwardDto) {
        // 1. 获取当前用户信息
        UserInfo currentUser = getCurrentUserInfo();

        // 2. 检查隧道是否存在和可用
        Tunnel tunnel = validateTunnel(forwardDto.getTunnelId());
        if (tunnel == null) {
            return R.err("隧道不存在");
        }
        if (tunnel.getStatus() != TUNNEL_STATUS_ACTIVE) {
            return R.err("隧道已禁用，无法创建转发");
        }

        // 3. 普通用户权限和限制检查
        UserPermissionResult permissionResult = checkUserPermissions(currentUser, tunnel, null);
        if (permissionResult.isHasError()) {
            return R.err(permissionResult.getErrorMessage());
        }
        forwardDto.setRemoteAddr(com.admin.common.utils.ForwardDestination.normalizeList(forwardDto.getRemoteAddr()));
        String targetError = targetListLimitError(forwardDto.getRemoteAddr(), null);
        if (targetError != null) return R.err(targetError);
        String forwardEngine = normalizeForwardEngine(forwardDto.getForwardEngine(), "gost");
        if (forwardEngine == null) return R.err("转发引擎仅支持 gost 或 nftables");
        if (!"nftables".equals(forwardEngine)) forwardDto.setNftTargetFamily(null);
        if ("nftables".equals(forwardEngine) && engineEligibilityService != null) {
            var pf = engineEligibilityService.preflightForward(forwardDto, currentUser.getUserId(), currentUser.getRoleId(), null);
            if (!pf.isEligible()) {
                return R.err(pf.getReasons().isEmpty() ? "当前规则不满足 nftables 准入条件" : String.join("；", pf.getReasons()));
            }
            forwardDto.setNftTargetFamily(pf.isDomainTargets() ? pf.getNftTargetFamily() : null);
        }

        // 4. 分配端口
        PortAllocation portAllocation = allocatePorts(tunnel, forwardDto.getInPort(), null, forwardDto.getRemoteAddr());
        if (portAllocation.isHasError()) {
            return R.err(portAllocation.getErrorMessage());
        }

        // 5. 在写库及下发节点配置前检查探测容量。
        Forward forward = createForwardEntity(forwardDto, currentUser, portAllocation);
        NodeInfo nodeInfo = getRequiredNodes(tunnel);
        String nodeError = nodeInfo.isHasError() ? nodeInfo.getErrorMessage() : targetHealthNodeError(forward, nodeInfo);
        if (nodeError != null) return R.err(nodeError);
        String capacityError = targetHealthCapacityError(forward, tunnel, null);
        if (capacityError != null) return R.err(capacityError);
        UserTunnel grant=permissionResult.getUserTunnel();
        if (invalidGrantLimiter(grant)) return R.err("授权限速已失效，请更换或清除");
        String unavailable=preflight(null,tunnel,false);
        if(unavailable!=null)return R.err(unavailable);
        if ("nftables".equals(forwardEngine)) {
            R check = checkDomains(forward, null, tunnel, grant, nodeInfo.getInNode(), 0);
            if (check != null) return check;
        }
        String token=intents.create(forward,tunnel,grant);
        if(token==null)return R.err("账号或授权已到期、额度用尽或转发数量已满");
        try {
            if ("nftables".equals(forwardEngine) && engineDeploymentService != null) {
                R nftRes = engineDeploymentService.deployOrdinaryForward(forward, tunnel, nodeInfo.getInNode(), "create");
                if (nftRes.getCode() != 0) return nftRes;
                boolean active = intents.finishCreation(forward, tunnel, grant, token, () -> update(
                        new com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<Forward>()
                                .eq("id", forward.getId()).eq("status", -3).set("status", 1)));
                if (active) engineDeploymentService.recheckForwardDeadline(forward);
                return active ? R.ok() : R.err("创建期间资格已变更，节点配置等待清理");
            }
            R result=createGostServices(forward,tunnel,permissionResult.getLimiter(),nodeInfo,grant);
            if(result.getCode()!=0)return result;
            boolean active=intents.finishCreation(forward,tunnel,grant,token,()->update(
                new com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<Forward>()
                    .eq("id",forward.getId()).eq("status",-3).set("status",1)));
            return active?R.ok():R.err("创建期间资格已变更，节点配置等待清理");
        } finally {intents.release(forward.getId());}
    }

    @Override
    public R getAllForwards() {
        UserInfo currentUser = getCurrentUserInfo();

        List<ForwardWithTunnelDto> forwardList;
        if (currentUser.getRoleId() != ADMIN_ROLE_ID) {
            forwardList = baseMapper.selectForwardsWithTunnelByUserId(currentUser.getUserId());
        } else {
            forwardList = baseMapper.selectAllForwardsWithTunnel();
        }

        for (ForwardWithTunnelDto row : forwardList) {
            row.setRecoveryEligible(currentUser.getRoleId() == ADMIN_ROLE_ID && "remove".equals(row.getOperationType()) && Objects.equals(row.getStatus(), -3) && !intents.offlineRemaining(row.getId()).isEmpty());
            if (Objects.equals(row.getStatus(), -2) || Objects.equals(row.getStatus(), -3))
                row.setPendingReason(quotaPauses.pendingReason(row.getId()));
        }
        if (engineDeploymentService != null) {
            Map<Long, Long> revisions = new HashMap<>();
            for (ForwardWithTunnelDto row : forwardList) {
                if ((Objects.equals(row.getStatus(), 1) || ForwardIntentService.TO_GOST.equals(row.getOperationType()))
                        && "nftables".equals(row.getEffectiveEngine()))
                    revisions.put(row.getId(), row.getConfirmedRev());
            }
            var issues = engineDeploymentService.leaseIssues("forward", revisions);
            var ops = engineDeploymentService.latestOperationsByOwnerKind("forward");
            var tasks = switches == null ? java.util.Map.<Long, com.alibaba.fastjson2.JSONObject>of()
                    : switches.list("forward", forwardList.stream().map(ForwardWithTunnelDto::getId).toList());
            for (ForwardWithTunnelDto row : forwardList) {
                var task = com.admin.service.nft.EngineSwitchService.current(tasks.get(row.getId()), row.getDesiredRev(), row.getStatus());
                row.setSwitchTask(task);
                boolean switching = task != null && task.getBooleanValue("pending");
                String issue = issues.get(row.getId());
                row.setNftLeaseIssue(switching && "UNCONFIRMED".equals(issue) ? null : issue);
                var op = ops.get(row.getId());
                if (op != null && Objects.equals(row.getStatus(), -3) && "deploy".equals(row.getOperationType())
                        && "nftables".equals(row.getEffectiveEngine()) && "auto_recover".equals(op.getOperationKind())
                        && Objects.equals(row.getDesiredRev(), op.getRev())
                        && ("PLANNED".equals(op.getPhase()) || "APPLY_UNCONFIRMED".equals(op.getPhase()))) {
                    row.setNftLeaseIssue("RECOVERING");
                }
                if (op != null && !("FAILED".equals(op.getPhase())
                        && "gost".equals(row.getEffectiveEngine()) && !"nftables".equals(row.getForwardEngine())
                        && (Objects.equals(row.getStatus(),1) || Objects.equals(row.getStatus(),0)))) {
                    row.setEngineOperationId(op.getOpId());
                    row.setEngineOperationPhase(op.getPhase());
                }
                if (switching) {
                    row.setEngineOperationPhase("SWITCHING");
                    if (!Objects.equals(row.getStatus(), -2)) row.setPendingReason(null);
                }
            }
        }
        return R.ok(forwardList);
    }

    @Override
    @SerializeNodePorts
    public R updateForward(ForwardUpdateDto forwardUpdateDto) {
        return updateUnderLock(forwardUpdateDto);
    }

    @Resource private org.springframework.jdbc.core.JdbcTemplate listenerDb;

    @Override
    @SerializeNodePorts(boundedWait = true)
    public R syncListener(ForwardUpdateDto dto, String generation, Long revision, Long updatedAt) {
        Boolean ready = listenerDb.queryForObject("""
                SELECT EXISTS(SELECT 1 FROM tunnel_sync s JOIN forward f ON f.id=s.forward_id AND f.tunnel_id=s.tunnel_id
                   WHERE s.generation=? AND s.tunnel_id=? AND f.id=? AND f.desired_rev <=> ? AND f.updated_time <=> ?)
                """, Boolean.class, generation, dto.getTunnelId(), dto.getId(), revision, updatedAt);
        return Boolean.TRUE.equals(ready) ? updateUnderLock(dto) : R.err(409, "监听同步任务已失效");
    }

    private R updateUnderLock(ForwardUpdateDto forwardUpdateDto) {
        // 1. 获取当前用户信息
        UserInfo currentUser = getCurrentUserInfo();
        if (currentUser.getRoleId() != ADMIN_ROLE_ID) {
            User user = userService.getById(currentUser.getUserId());
            if (user == null) return R.err("用户不存在");
            if (user.getStatus() == 0) return R.err("用户已到期或被禁用");
        }


        // 2. 检查转发是否存在
        Forward existForward = validateForwardExists(forwardUpdateDto.getId(), currentUser);
        if (existForward == null) {
            return R.err("转发不存在");
        }

        // 3. 检查隧道是否存在和可用
        Tunnel tunnel = validateTunnel(forwardUpdateDto.getTunnelId());
        if (tunnel == null) {
            return R.err("隧道不存在");
        }
        if (tunnel.getStatus() != TUNNEL_STATUS_ACTIVE) {
            return R.err("隧道已禁用，无法更新转发");
        }
        boolean tunnelChanged = isTunnelChanged(existForward, forwardUpdateDto);
        boolean repair = Objects.equals(existForward.getStatus(), FORWARD_STATUS_ERROR);
        if (!repair && !Objects.equals(existForward.getStatus(), FORWARD_STATUS_ACTIVE)) {
            return R.err("仅运行中的转发可以编辑，请先恢复服务");
        }
        User owner = userService.getById(existForward.getUserId());
        if (owner == null || !Objects.equals(owner.getStatus(), 1)) return R.err("转发所属账号已停用");
        UserTunnel userTunnel = getUserTunnel(existForward.getUserId(), tunnel.getId().intValue());
        if (!Objects.equals(owner.getRoleId(), ADMIN_ROLE_ID) || userTunnel != null) {
            R allowed = checkUserFlowLimits(existForward.getUserId(), tunnel);
            if (allowed.getCode() != 0) return allowed;
            if (tunnelChanged && !intents.hasTargetSlot(existForward, userTunnel))
                return R.err("目标隧道的转发名额已用完，包含正在迁入的规则");
        }
        Integer limiter = userTunnel == null ? null : userTunnel.getSpeedId();

        // 6. 更新Forward对象
        forwardUpdateDto.setRemoteAddr(com.admin.common.utils.ForwardDestination.normalizeList(forwardUpdateDto.getRemoteAddr()));
        String targetError = targetListLimitError(forwardUpdateDto.getRemoteAddr(), existForward.getRemoteAddr());
        if (targetError != null) return R.err(targetError);
        Forward updatedForward = updateForwardEntity(forwardUpdateDto, existForward, tunnel);
        String targetEngine = normalizeForwardEngine(forwardUpdateDto.getForwardEngine(),
                existForward.getForwardEngine() != null ? existForward.getForwardEngine() : "gost");
        if (targetEngine == null) return R.err("转发引擎仅支持 gost 或 nftables");
        updatedForward.setForwardEngine(targetEngine);
        updatedForward.setNftTargetFamily(null);
        if ("nftables".equals(targetEngine)) {
            try {
                var selected = com.admin.service.nft.ChainPlanCompiler.forwardTargets(updatedForward.getRemoteAddr(),
                        tunnel, forwardUpdateDto.getNftTargetFamily());
                if (selected.hasDomain() && forwardUpdateDto.getNftTargetFamily() == null && existForward.getNftTargetFamily() != null) {
                    selected = com.admin.service.nft.ChainPlanCompiler.forwardTargets(updatedForward.getRemoteAddr(),
                            tunnel, existForward.getNftTargetFamily());
                }
                updatedForward.setNftTargetFamily(selected.storedFamily());
            } catch (IllegalArgumentException e) { return R.err(e.getMessage()); }
        }
        if (!DomainDeployment.rechecking() && !repair && !tunnelChanged
                && !Objects.equals(updatedForward.getName(),existForward.getName())
                && Objects.equals(targetEngine,existForward.getForwardEngine())
                && Objects.equals(targetEngine,existForward.getEffectiveEngine())
                && Objects.equals(updatedForward.getRemoteAddr(),existForward.getRemoteAddr())
                && Objects.equals(updatedForward.getNftTargetFamily(),existForward.getNftTargetFamily())
                && Objects.equals(updatedForward.getStrategy(),existForward.getStrategy())
                && Objects.equals(updatedForward.getProbeMode(),existForward.getProbeMode())
                && Objects.equals(updatedForward.getUdpEchoPort(),existForward.getUdpEchoPort())
                && Objects.equals(updatedForward.getInPort(),existForward.getInPort())
                && Objects.equals(updatedForward.getOutPort(),existForward.getOutPort())
                && Objects.equals(updatedForward.getInterfaceName(),existForward.getInterfaceName())
                && Objects.equals(Objects.toString(updatedForward.getTargetHealthConfig(),""),Objects.toString(existForward.getTargetHealthConfig(),""))
                && intents.operation(existForward.getId())==null) {
            return update(new com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<Forward>()
                    .eq("id",existForward.getId()).eq("status",1).eq("desired_rev",existForward.getDesiredRev())
                    .set("name",updatedForward.getName()).set("updated_time",System.currentTimeMillis()))
                    ? R.ok("名称已更新") : R.err(409,"规则状态已变化");
        }
        if ("nftables".equals(targetEngine) && engineEligibilityService != null) {
            ForwardDto pfDto = new ForwardDto();
            pfDto.setName(updatedForward.getName());
            pfDto.setTunnelId(updatedForward.getTunnelId());
            pfDto.setInPort(updatedForward.getInPort());
            pfDto.setTargetHealth(ForwardTargetHealthConfig.read(updatedForward.getTargetHealthConfig()));
            pfDto.setRemoteAddr(updatedForward.getRemoteAddr());
            pfDto.setNftTargetFamily(updatedForward.getNftTargetFamily());
            pfDto.setStrategy(updatedForward.getStrategy());
            pfDto.setInterfaceName(updatedForward.getInterfaceName());
            pfDto.setForwardEngine(targetEngine);
            var pf = engineEligibilityService.preflightForward(pfDto, owner.getId().intValue(), owner.getRoleId(), existForward.getId());
            if (!pf.isEligible()) {
                return R.err(pf.getReasons().isEmpty() ? "当前规则不满足 nftables 准入条件" : String.join("；", pf.getReasons()));
            }
        }

        // 7. 获取所需的节点信息
        NodeInfo nodeInfo = getRequiredNodes(tunnel);
        String nodeError = nodeInfo.isHasError() ? nodeInfo.getErrorMessage() : targetHealthNodeError(updatedForward, nodeInfo);
        if (nodeError != null) {
            return R.err(nodeError);
        }
        String capacityError = targetHealthCapacityError(updatedForward, tunnel, existForward);
        if (capacityError != null) return R.err(capacityError);

        Tunnel oldTunnel=tunnelChanged?tunnelService.getById(existForward.getTunnelId()):tunnel;
        UserTunnel oldGrant=tunnelChanged?getUserTunnel(owner.getId().intValue(),existForward.getTunnelId()):userTunnel;
        if(oldTunnel==null || oldGrant==null && !Objects.equals(owner.getRoleId(),0))return R.err("原隧道或授权不存在");
        if (invalidGrantLimiter(userTunnel)) return R.err("授权限速已失效，请更换或清除");
        String unavailable=preflight(oldTunnel,tunnel,true);
        if(unavailable!=null)return R.err(unavailable);
        if (engineDeploymentService != null && engineDeploymentService.awaitingConfirmation("forward", existForward.getId()))
            return R.err(202, "前次转发尚待确认，暂不能继续修改");
        R check = "nftables".equals(targetEngine)
                ? checkDomains(updatedForward, existForward, tunnel, userTunnel, nodeInfo.getInNode(), 0)
                : DomainDeployment.withoutDomainCheck();
        if (check != null) return check;
        if(!intents.claim(existForward.getId()))return R.err("该转发正在同步");
        try {
            boolean wasNft = "nftables".equals(existForward.getEffectiveEngine());
            boolean wantNft = "nftables".equals(targetEngine);
            var previous = intents.end(existForward, oldTunnel, oldGrant);
            if (wasNft && !wantNft) {
                updatedForward.setStatus(FORWARD_STATUS_ACTIVE);
                return startGostSwitch(existForward, previous, updatedForward, tunnel, userTunnel);
            }
            boolean leavingGost = !wasNft && wantNft && !repair;
            String token = leavingGost
                    ? intents.beginSwitch(existForward, tunnel, userTunnel, previous, updatedForward, true)
                    : intents.begin(existForward, tunnel, userTunnel, previous, updatedForward);
            if (token == null) return R.err("转发状态或授权已变更");
            R deployed;
            if (wantNft && engineDeploymentService != null) {
                List<String> oldResourceIds = (wasNft && oldTunnel != null && oldTunnel.getInNodeId() != null)
                        ? engineDeploymentService.listResourceIds("forward", existForward.getId(), oldTunnel.getInNodeId())
                        : Collections.emptyList();
                if (!wasNft) {
                    boolean sameListener = leavingGost && oldTunnel != null && Objects.equals(existForward.getInPort(), updatedForward.getInPort())
                            && Objects.equals(oldTunnel.getInNodeId(), tunnel.getInNodeId());
                    R removed = deleteOldGostServices(existForward, oldTunnel, sameListener);
                    if (leavingGost && switches != null && removed.getCode() == 0)
                        switches.stage("forward", existForward.getId(), "DEPLOYING_NFT");
                    if (removed.getCode() != 0) {
                        return leavingGost ? R.err(202, "旧 GOST 删除未确认，将核实并恢复原服务：" + removed.getMsg()) : removed;
                    }
                }
                deployed = engineDeploymentService.deployOrdinaryForward(updatedForward, tunnel, nodeInfo.getInNode(),
                        wasNft ? "update" : "migrate_to_nft");
                if (deployed.getCode() == 0 && wasNft && oldTunnel != null && oldTunnel.getInNodeId() != null && !oldResourceIds.isEmpty()) {
                    engineDeploymentService.retireForwardResources(existForward.getId(), oldTunnel.getInNodeId(), oldResourceIds, false);
                } else if (deployed.getCode() == 202) {
                    return deployed;
                } else if (deployed.getCode() != 0) {
                    if (!wasNft && Objects.equals(existForward.getStatus(),1)) {
                        if (!intents.canRestore(existForward,oldTunnel,oldGrant,token))
                            return R.err("原授权已变更，等待回收");
                        R restored = createGostServices(existForward,oldTunnel,oldGrant==null?null:oldGrant.getSpeedId(),
                                getRequiredNodes(oldTunnel),oldGrant);
                        if (restored.getCode()!=0) return R.err(202,"原 GOST 服务恢复失败，等待清理");
                    }
                    intents.finish(existForward, oldTunnel, oldGrant, token, () -> update(
                            new com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<Forward>()
                                    .eq("id", existForward.getId()).eq("status", -3)
                                    .set("status", existForward.getStatus())));
                    return deployed;
                }
            } else {
                if (tunnelChanged || repair) {
                    deployed = updateGostServicesWithTunnelChange(existForward, updatedForward, tunnel, limiter, nodeInfo, userTunnel);
                } else {
                    deployed = updateGostServices(updatedForward, tunnel, limiter, nodeInfo, userTunnel);
                }
                updatedForward.setEffectiveEngine("gost");
            }
            if (deployed.getCode()==422 && !repair && !tunnelChanged && tunnel.getType()==1) {
                // No remote write occurred. Stop the old service through quota reconciliation
                // when its required limiter is unavailable, retaining the editable configuration.
                intents.finish(existForward,tunnel,userTunnel,token,()->update(new com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<Forward>()
                        .eq("id",existForward.getId()).eq("status",-3).set("status",-2)));
            }
            if(deployed.getCode()!=0)return deployed;
            updatedForward.setStatus(FORWARD_STATUS_ACTIVE);
            updatedForward.setInFlow(null);
            updatedForward.setOutFlow(null);
            boolean saved=intents.finish(existForward,tunnel,userTunnel,token,()->update(updatedForward,
                    new com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<Forward>().eq("id",updatedForward.getId()).eq("status",-3).set(updatedForward.getOutPort()==null,"out_port",null)
                            .set(updatedForward.getNftTargetFamily()==null, "nft_target_family", null)));
            if (saved && "nftables".equals(updatedForward.getEffectiveEngine()) && engineDeploymentService != null)
                engineDeploymentService.recheckForwardDeadline(updatedForward);
            return saved?R.ok("端口转发更新成功"):R.err("授权或操作已变更，节点将同步暂停");
        } finally{intents.release(existForward.getId());}
    }

    @Override
    @SerializeNodePorts(boundedWait = true)
    public R deleteForward(Long id) {
        // 1. 获取当前用户信息
        UserInfo currentUser = getCurrentUserInfo();

        // 2. 检查转发是否存在
        Forward forward = validateForwardExists(id, currentUser);
        if (forward == null) {
            return R.err("端口转发不存在");
        }

        var activeRemoval = intents.operation(id);
        if (intents.cancelSwitch(forward, activeRemoval, true))
            return R.err(202, "已受理删除，正在取消引擎切换并回收资源");
        if (activeRemoval != null && "remove".equals(activeRemoval.type())) return R.err(202,"删除已受理，正在等待节点确认");
        if (Objects.equals(forward.getStatus(), -3) && activeRemoval != null && "deploy".equals(activeRemoval.type())
                && activeRemoval.engineOpId() != null && engineDeploymentService != null
                && engineDeploymentService.isAutoRecoverOp(activeRemoval.engineOpId())) {
            var preempted = intents.preemptAutoRecoverForDelete(id, forward.getUserId(), engineDeploymentService::isAutoRecoverOp);
            if (preempted != null) {
                engineDeploymentService.raiseOwnerPolicyFloor("forward", id, preempted.newPolicyEpoch());
                if (intents.claim(id)) {
                    try {
                        R retireRes = engineDeploymentService.retireAllForwards(id);
                        if (retireRes.getCode() == 0) {
                            var opNow = preempted.operation();
                            if (opNow != null) {
                                for (var resource : intents.resources(opNow)) {
                                    intents.confirmed(id, opNow.token(), resource.bit());
                                }
                                if (intents.settled(forward, opNow)) {
                                    return R.ok("端口转发删除成功");
                                }
                            }
                        }
                    } finally {
                        intents.release(id);
                    }
                }
                return R.err(202, "已受理删除，正在中止自动恢复并回收节点资源");
            }
        }
        if(!intents.claim(id))return R.err("规则正在同步，请稍后重试");
        try {
            forward=validateForwardExists(id,currentUser);
            if(forward==null)return R.err("端口转发不存在");
            if(intents.operation(id)!=null || List.of(-2,-3).contains(forward.getStatus()))return R.err("规则待同步，请等待节点确认");
            Tunnel tunnel=validateTunnel(forward.getTunnelId());
            if(tunnel==null)return R.err("隧道不存在");
            UserTunnel grant=getUserTunnel(forward.getUserId(),forward.getTunnelId());
            if (grant == null) {
                User owner = userService.getById(forward.getUserId());
                if (owner == null || !Objects.equals(owner.getRoleId(), ADMIN_ROLE_ID)) {
                    return R.err("无法确定转发所属授权，请联系管理员");
                }
            }
            String unavailable=preflight(tunnel,null,false);
            if (unavailable != null) {
                R refusal = R.err(unavailable);
                if (Objects.equals(currentUser.getRoleId(), ADMIN_ROLE_ID)) refusal.setData(Map.of("forceEligible", true));
                return refusal;
            }
            String token=intents.beginRemoval(forward,tunnel,grant);
            if(token==null)return R.err("规则状态已变化，请等待同步");
            var op=intents.operation(id);
            if (("nftables".equals(forward.getEffectiveEngine()) || "nftables".equals(forward.getForwardEngine()))
                    && engineDeploymentService != null && tunnel.getInNodeId() != null) {
                R retireRes = engineDeploymentService.retireAllForwards(forward.getId());
                if (retireRes.getCode() != 0) return R.err(202, "删除已受理，正在等待 nftables 节点回收");
                if ("gost".equals(forward.getEffectiveEngine())) {
                if (!com.admin.common.utils.WebSocketServer.withCleanupBudget(() -> quotaPauses.cleanForRemoval(id,op)))
                    return R.err(202,"等待原 GOST 监听回收");
            } else {
                for (var resource : intents.resources(op)) {
                        intents.confirmed(forward.getId(), op.token(), resource.bit());
                    }
            }
            return intents.settled(forward, op) ? R.ok("端口转发删除成功") : R.err("规则状态已变化，已保留规则及计数");
            }
            if (!com.admin.common.utils.WebSocketServer.withCleanupBudget(() -> quotaPauses.cleanForRemoval(id, op))) return R.err(202, "删除已受理，正在等待节点确认");
            return intents.settled(forward,op)?R.ok("端口转发删除成功"):R.err("规则状态已变化，已保留规则及计数");
        } finally {intents.release(id);}
    }

    @Override
    @SerializeNodePorts
    public R pauseForward(Long id) {
        return changeForwardStatus(id, FORWARD_STATUS_PAUSED, "暂停");
    }

    @Override
    @SerializeNodePorts
    public R resumeForward(Long id) {
        return changeForwardStatus(id, FORWARD_STATUS_ACTIVE, "恢复");
    }

    @Override
    @SerializeNodePorts
    public R forceDeleteForward(Long id) {
        UserInfo currentUser=getCurrentUserInfo();
        if(!Objects.equals(currentUser.getRoleId(),ADMIN_ROLE_ID))return R.err(403,"仅管理员可以强制删除");
        Forward rule=validateForwardExists(id,currentUser);
        if(rule==null)return R.err("端口转发不存在");
        if(!intents.claim(id))return R.err("规则操作正在执行，请稍后重试");
        try {intents.detach(rule,java.util.Set.of());}
        finally {intents.release(id);}
        quotaPauses.pausePending(id);
        return R.ok(intents.operation(id)==null?"规则及节点资源已移除":"规则已移除，节点待清理");
    }

    private R changeForwardStatus(Long id, int targetStatus, String operation) {
        // 1. 获取当前用户信息
        UserInfo currentUser = getCurrentUserInfo();

        if (currentUser.getRoleId() != ADMIN_ROLE_ID) {
            User user = userService.getById(currentUser.getUserId());
            if (user == null) return R.err("用户不存在");
            if (user.getStatus() == 0) return R.err("用户已到期或被禁用");
        }


        // 2. 检查转发是否存在
        Forward forward = validateForwardExists(id, currentUser);
        if (forward == null) {
            return R.err("转发不存在");
        }

        // 3. 获取隧道信息
        Tunnel tunnel = validateTunnel(forward.getTunnelId());
        if (tunnel == null) {
            return R.err("隧道不存在");
        }

        if (List.of(-2,-3).contains(forward.getStatus())) {
            if (targetStatus == FORWARD_STATUS_PAUSED && Objects.equals(forward.getStatus(), -3)
                    && engineDeploymentService != null) {
                if (intents.cancelSwitch(forward, intents.operation(id), false))
                    return R.ok("已受理暂停，正在取消引擎切换并同步节点");
                Long newEpoch = intents.preemptAutoRecoverForPause(id, forward.getUserId(), engineDeploymentService::isAutoRecoverOp);
                if (newEpoch != null) {
                    engineDeploymentService.raiseOwnerPolicyFloor("forward", id, newEpoch);
                    return R.ok("已受理暂停，正在中止自动恢复并同步节点");
                }
            }
            return R.err("此转发正在同步暂停，请稍后重试");
        }
        User owner = userService.getById(forward.getUserId());
        UserTunnel userTunnel = getUserTunnel(forward.getUserId(), tunnel.getId().intValue());
        if (owner == null || userTunnel == null && !Objects.equals(owner.getRoleId(), ADMIN_ROLE_ID))
            return R.err("转发所属账号或授权不存在");
        if (targetStatus == FORWARD_STATUS_ACTIVE) {
            if (!Objects.equals(tunnel.getStatus(), TUNNEL_STATUS_ACTIVE)) return R.err("隧道已禁用");
            if (!Objects.equals(owner.getStatus(), 1)) return R.err("转发所属账号已停用");
            if (userTunnel != null) {
                R allowed = checkUserFlowLimits(forward.getUserId(), tunnel);
                if (allowed.getCode() != 0) return allowed;
            }
        }

        // 7. 获取所需的节点信息
        NodeInfo nodeInfo = getRequiredNodes(tunnel);
        if (nodeInfo.isHasError()) {
            return R.err(nodeInfo.getErrorMessage());
        }
        if (targetStatus == FORWARD_STATUS_ACTIVE) {
            String nodeError = targetHealthNodeError(forward, nodeInfo);
            if (nodeError != null) return R.err(nodeError);
            String capacityError = targetHealthCapacityError(forward, tunnel, forward);
            if (capacityError != null) return R.err(capacityError);
        }

        // 8. 调用Gost服务
        String serviceName = buildServiceName(forward.getId(), forward.getUserId(), userTunnel);
        boolean pause = targetStatus == FORWARD_STATUS_PAUSED;
        if(!pause && Objects.equals(forward.getStatus(),1))return R.ok("服务已运行");
        if(!pause && Objects.equals(forward.getStatus(),-1))return R.err("请编辑异常规则并重新部署");
        if(!pause){
            if (invalidGrantLimiter(userTunnel)) return R.err("授权限速已失效，请更换或清除");
            String unavailable=preflight(null,tunnel,false);
            if(unavailable!=null)return R.err(unavailable);
        }
        if (!pause && DomainDeployment.rechecking() && !"nftables".equals(forward.getEffectiveEngine()))
            return DomainDeployment.withoutDomainCheck();
        if (!pause && "nftables".equals(forward.getEffectiveEngine())) {
            if (engineEligibilityService != null) {
                var pf = nftPreflight(forward, owner);
                if (!pf.isEligible()) return R.err(String.join("；", pf.getReasons()));
            }
            R check = checkDomains(forward, forward, tunnel, userTunnel, nodeInfo.getInNode(), 0);
            if (check != null) return check;
        }
        if(!intents.claim(id))return R.err("该转发正在同步");
        try {
        String token=pause?null:intents.begin(forward,tunnel,userTunnel,intents.end(forward,tunnel,userTunnel),forward);
        if(!pause && token==null)return R.err("转发状态或授权已变更");
        Long entryId = nodeInfo.getInNode().getId();
        if ("nftables".equals(forward.getEffectiveEngine()) && engineDeploymentService != null) {
            if (pause) {
                long newEpoch = (forward.getPolicyEpoch() == null ? 0L : forward.getPolicyEpoch()) + 1L;
                update(new com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<Forward>()
                        .eq("id", id).lt("policy_epoch", newEpoch).set("policy_epoch", newEpoch));
                forward.setPolicyEpoch(newEpoch);
                R fenceRes = engineDeploymentService.fenceForward(forward.getId(), entryId,
                        forward.getConfirmedRev() == null ? 0L : forward.getConfirmedRev(),
                        newEpoch, false);
                if (fenceRes.getCode() != 0) return fenceRes;
                boolean pausedOk = update(new com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<Forward>()
                        .eq("id", id).eq("status", forward.getStatus()).set("status", 0));
                return pausedOk ? R.ok("服务已" + operation) : R.err("更新状态失败");
            } else {
                forward.setStatus(FORWARD_STATUS_ACTIVE);
                List<String> oldIds = engineDeploymentService.listResourceIds("forward", id, entryId);
                    R resumeRes = engineDeploymentService.deployOrdinaryForward(forward, tunnel, nodeInfo.getInNode(), "resume");
                if (resumeRes.getCode() != 0) {
                    if (resumeRes.getCode() != 202) {
                        intents.finish(forward, tunnel, userTunnel, token, () -> update(
                                new com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<Forward>()
                                        .eq("id", id).eq("status", -3).set("status", 0)));
                    }
                    return resumeRes;
                }
                if (!oldIds.isEmpty()) engineDeploymentService.retireForwardResources(id, entryId, oldIds, false);
                    boolean resumedOk = intents.finish(forward, tunnel, userTunnel, token, () -> update(
                        new com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<Forward>()
                                .eq("id", id).eq("status", -3).set("status", 1).set("updated_time", System.currentTimeMillis())));
                if (resumedOk) engineDeploymentService.recheckForwardDeadline(forward);
                return resumedOk ? R.ok("服务已" + operation) : R.err("更新状态失败");
            }
        }
        Integer limiter = userTunnel == null ? null : userTunnel.getSpeedId();
        String limiterName = Objects.toString(limiter, "");
        GostDto entry = pause ? GostUtil.PauseService(entryId, serviceName) : GostUtil.ResumeService(entryId, serviceName, limiter, tunnel.getId());
        if (!pause && entry != null && Objects.equals(entry.getCode(), 422)) {
            // The entry rejected before opening a listener. Preserve the last committed pause.
            intents.finish(forward,tunnel,userTunnel,token,()->update(new com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<Forward>()
                    .eq("id",id).eq("status",-3).set("status",0)));
            return R.err("节点未确认授权限速：" + entry.getMsg());
        }
        boolean rebuild = !pause && confirmedMissing(entry);
        if (!rebuild && !isGostOperationSuccess(entry)) return R.err(operation + "入口" + nodeLabel(entryId) + "失败：" + entry.getMsg()+upgradeHint(entryId,pause));
        if (!pause && !rebuild && !(entry.getData() instanceof Map<?, ?> ack && limiterName.equals(ack.get("limiter")))) {
            // Older nodes resume the stored config without acknowledging the requested limiter.
            GostDto configured = GostUtil.UpdateService(entryId, serviceName, forward.getInPort(),
                    limiter, forward.getRemoteAddr(), tunnel.getType(),
                    tunnel, forward.getStrategy(), tunnel.getType() == 2 ? null : forward.getInterfaceName(), forward.getTargetHealthConfig());
            if (!isGostOperationSuccess(configured)) {
                GostUtil.PauseService(entryId, serviceName);
                return R.err("入口节点未确认授权限速，恢复操作等待清理");
            }
        }
        if (!rebuild && nodeInfo.getOutNode() != null) {
            Long exitId = nodeInfo.getOutNode().getId();
            GostDto exit = pause ? GostUtil.PauseRemoteService(exitId, serviceName) : GostUtil.ResumeRemoteService(exitId, serviceName);
            rebuild = !pause && confirmedMissing(exit);
            if (!rebuild && !isGostOperationSuccess(exit)) return R.err(operation + "出口" + nodeLabel(exitId) + "失败：" + exit.getMsg()+upgradeHint(exitId,pause));
        }
        if (rebuild) {
            R restored = updateGostServicesWithTunnelChange(forward, forward, tunnel,
                    userTunnel == null ? null : userTunnel.getSpeedId(), nodeInfo, userTunnel);
            if (restored.getCode() != 0) return restored;
        }

        boolean result = pause ? update(new com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<Forward>().eq("id",id).eq("status",forward.getStatus()).set("status",0)) :
            intents.finish(forward,tunnel,userTunnel,token,()->update(new com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<Forward>().eq("id",id).eq("status",-3).set("status",1).set("updated_time",System.currentTimeMillis())));
        return result ? R.ok("服务已" + operation) : R.err("更新状态失败");
        } finally {intents.release(id);}
    }

    @Override
    public R diagnoseForward(Long id) {
        // 1. 获取当前用户信息
        UserInfo currentUser = getCurrentUserInfo();
        boolean limitByUser = !Objects.equals(currentUser.getRoleId(), ADMIN_ROLE_ID) && currentUser.getUserId() != null;
        Integer userId = currentUser.getUserId();

        if (limitByUser) {
            if (!activeUserDiagnoses.add(userId)) {
                return R.err("您有正在进行的诊断任务，请等待完成后再试");
            }
            long now = clock.getAsLong();
            Long lastFinish = userDiagnoseCooldowns.get(userId);
            if (lastFinish != null) {
                long remainingMs = USER_DIAGNOSE_COOLDOWN_MS - (now - lastFinish);
                if (remainingMs > 0) {
                    activeUserDiagnoses.remove(userId);
                    long waitSeconds = (remainingMs + 999L) / 1000L;
                    return R.err("诊断操作过于频繁，请 " + waitSeconds + " 秒后再试");
                }
            }
        }

        boolean ranDiagnosis = false;
        try {
            // 2. 检查转发是否存在且用户有权限访问
            Forward forward = validateForwardExists(id, currentUser);
            if (forward == null) {
                return R.err("转发不存在");
            }
            boolean udpStun = UDP_STUN.equals(forward.getProbeMode());
            boolean udpEcho = UDP_ECHO.equals(forward.getProbeMode());

            // 3. 获取隧道信息
            Tunnel tunnel = validateTunnel(forward.getTunnelId());
            if (tunnel == null) {
                return R.err("隧道不存在");
            }

            // 4. 获取入口节点信息
            Node inNode = nodeService.getNodeById(tunnel.getInNodeId());
            if (inNode == null) {
                return R.err("入口节点不存在");
            }

            Node outNode = null;
            if (tunnel.getType() != TUNNEL_TYPE_PORT_FORWARD) {
                outNode = nodeService.getNodeById(tunnel.getOutNodeId());
                if (outNode == null) {
                    return R.err("出口节点不存在");
                }
            }

            boolean domain = "nftables".equals(forward.getEffectiveEngine()) && forward.getNftTargetFamily()!=null;
            List<String[]> parsedTargets = new ArrayList<>();
            if (!udpStun) {
                for (String remoteAddress : forward.getRemoteAddr().split(",")) {
                    String targetIp = extractIpFromAddress(remoteAddress);
                    int targetPort = extractPortFromAddress(remoteAddress);
                    if (targetIp == null || targetPort == -1) {
                        return R.err("无法解析目标地址: " + remoteAddress);
                    }
                    parsedTargets.add(new String[]{targetIp, String.valueOf(targetPort)});
                }
            }

            ranDiagnosis = true;
            long deadline = clock.getAsLong() + DIAGNOSE_TIMEOUT_MS;
            boolean truncated = false;
            int skippedCount = 0;

            List<DiagnosisResult> results = new ArrayList<>();
            if (udpStun) {
                if (outNode == null) {
                    results.add(probeGoogleStun(inNode, forward.getInterfaceName(), "入口 → Google STUN"));
                } else {
                    results.add(probeTunnelUdpLink(forward, tunnel, inNode, outNode));
                    if (clock.getAsLong() >= deadline) {
                        truncated = true;
                        skippedCount++;
                    } else {
                        results.add(probeGoogleStun(outNode, forward.getInterfaceName(), "出口 → Google STUN"));
                    }
                }
            } else if (udpEcho) {
                if (outNode != null) {
                    results.add(probeTunnelUdpLink(forward, tunnel, inNode, outNode));
                }
                Node targetSource = outNode == null ? inNode : outNode;
                String description = outNode == null ? "入口 → 目标（UDP 回显）" : "出口 → 目标（UDP 回显）";
                int echoPort = normalizeUdpEchoPort(forward.getUdpEchoPort());
                Map<String,String> seenHosts = new LinkedHashMap<>();
                for (String[] target : parsedTargets) {
                    seenHosts.putIfAbsent(domain ? ForwardChainTargets.hostKey(target[0]) : target[0], target[0]);
                }
                for (String targetIp : seenHosts.values()) {
                    if (clock.getAsLong() >= deadline) {
                        truncated = true;
                        skippedCount++;
                        continue;
                    }
                    results.add(domain ? diagnoseInstalled(forward,targetSource,targetIp,echoPort,true,description)
                            : probeUdpEcho(targetSource, targetIp, echoPort, forward.getInterfaceName(), description));
                }
            } else {
                if (outNode != null) {
                    results.add(performTcpPingDiagnosis(inNode, outNode.getServerIp(), forward.getOutPort(), "入口->出口"));
                }
                Node targetSource = outNode == null ? inNode : outNode;
                String description = outNode == null ? "转发->目标" : "出口->目标";
                for (String[] target : parsedTargets) {
                    if (clock.getAsLong() >= deadline) {
                        truncated = true;
                        skippedCount++;
                        continue;
                    }
                    int targetPort = Integer.parseInt(target[1]);
                    results.add(domain ? diagnoseInstalled(forward,targetSource,target[0],targetPort,false,description)
                            : performTcpPingDiagnosis(targetSource, target[0], targetPort, description));
                }
            }

            // 7. 构建诊断报告
            Map<String, Object> diagnosisReport = new HashMap<>();
            diagnosisReport.put("forwardId", id);
            diagnosisReport.put("forwardName", forward.getName());
            diagnosisReport.put("tunnelType", tunnel.getType() == TUNNEL_TYPE_PORT_FORWARD ? "端口转发" : "隧道转发");
            diagnosisReport.put("probeMode", udpStun ? UDP_STUN : udpEcho ? UDP_ECHO : TCP_PROBE);
            diagnosisReport.put("results", results);
            diagnosisReport.put("timestamp", clock.getAsLong());
            if (truncated) {
                String notice = "诊断总耗时超过 20 秒，已中断剩余 " + skippedCount + " 项探测，请稍后再试";
                diagnosisReport.put("truncated", true);
                diagnosisReport.put("warningMessage", notice);
            }

            return R.ok(diagnosisReport);
        } finally {
            if (limitByUser) {
                if (ranDiagnosis) {
                    long finishedAt = clock.getAsLong();
                    if (userDiagnoseCooldowns.size() > 1000) {
                        userDiagnoseCooldowns.entrySet().removeIf(entry -> finishedAt - entry.getValue() >= USER_DIAGNOSE_COOLDOWN_MS);
                    }
                    userDiagnoseCooldowns.put(userId, finishedAt);
                }
                activeUserDiagnoses.remove(userId);
            }
        }
    }

    @Override
    public R getTargetHealth(Long id) {
        Forward forward = validateForwardExists(id, getCurrentUserInfo());
        if (forward == null) return R.err("转发不存在");
        if (ForwardTargetHealthConfig.read(forward.getTargetHealthConfig()) == null) {
            return R.err("该转发未启用目标健康检查");
        }
        if (!Objects.equals(forward.getStatus(), FORWARD_STATUS_ACTIVE)) {
            return R.err("转发需要运行中才能查看目标探测结果");
        }
        Tunnel tunnel = validateTunnel(forward.getTunnelId());
        if (tunnel == null) return R.err("隧道不存在");
        NodeInfo nodes = getRequiredNodes(tunnel);
        if (nodes.isHasError()) return R.err(nodes.getErrorMessage());
        String nodeError = targetHealthNodeError(forward, nodes);
        if (nodeError != null) return R.err(nodeError);

        UserTunnel userTunnel = getUserTunnel(forward.getUserId(), forward.getTunnelId());
        String name = buildServiceName(forward.getId(), forward.getUserId(), userTunnel);
        boolean direct = nodes.getOutNode() == null;
        Node node = direct ? nodes.getInNode() : nodes.getOutNode();
        List<String> services = direct ? List.of(name + "_tcp", name + "_udp") : List.of(name + "_tls");
        GostDto response = GostUtil.ForwardTargetHealthStatus(node.getId(), services);
        JSONObject data = udpProbeData(response);
        return data == null ? R.err(udpProbeError(response)) :
                R.ok(Map.of("nodeName", node.getName(), "protocols", data));
    }

    private String targetHealthNodeError(Forward forward, NodeInfo nodes) {
        ForwardTargetHealthConfig settings = ForwardTargetHealthConfig.read(forward.getTargetHealthConfig());
        if (settings == null) return null;
        Node node = nodes.getOutNode() == null ? nodes.getInNode() : nodes.getOutNode();
        if (ForwardTargetHealthConfig.GOOGLE_STUN.equals(settings.getUdpMode()) &&
                !WebSocketServer.supportsForwardEgressStun(node.getId())) {
            return "节点 " + node.getName() + " 需要在线并升级到支持出口 STUN 探测的版本";
        }
        if (ForwardTargetHealthConfig.FIXED_ECHO.equals(settings.getUdpMode()) &&
                (!WebSocketServer.supportsUdpEchoProbe(node.getId()) || !WebSocketServer.supportsUdpEchoAuth(node.getId()))) {
            return "节点 " + node.getName() + " 需要在线并升级到支持密钥鉴权 UDP 回显的版本";
        }
        return WebSocketServer.supportsForwardTargetHealth(node.getId()) ? null :
                "节点 " + node.getName() + " 需要在线并升级到支持目标健康检查的版本";
    }

    private static String targetListLimitError(String destinations, String previous) {
        if (destinations.length() > MAX_FORWARD_TARGET_CHARS &&
                (previous == null || destinations.length() > previous.length())) {
            return "转发目标地址列表过长，最多允许 " + MAX_FORWARD_TARGET_CHARS + " 个字符";
        }
        long separators = destinations.chars().filter(character -> character == ',').count();
        if (separators >= MAX_FORWARD_TARGETS) {
            return "每条转发最多允许 " + MAX_FORWARD_TARGETS + " 个目标地址";
        }
        return null;
    }

    // Called under the configuration lock, so simultaneous requests cannot reserve the same capacity.
    private String targetHealthCapacityError(Forward forward, Tunnel tunnel, Forward previous) {
        long requested = targetHealthLoad(forward);
        if (requested == 0) return null;
        Long nodeId = targetHealthNodeId(tunnel);
        Long excludedId = previous == null ? null : previous.getId();
        if (previous != null && Objects.equals(previous.getStatus(), FORWARD_STATUS_ACTIVE)) {
            Tunnel previousTunnel = Objects.equals(previous.getTunnelId(), forward.getTunnelId())
                    ? tunnel : validateTunnel(previous.getTunnelId());
            if (previousTunnel != null && Objects.equals(nodeId, targetHealthNodeId(previousTunnel)) &&
                    requested <= targetHealthLoad(previous)) return null;
        }
        long nodeLoad = requested;
        long userLoad = requested;
        // An interrupted deployment can reserve either endpoint. Count the larger load when both target the same node.
        Map<Long,Long> reservedLoads = new HashMap<>();
        for (Forward reserved : baseMapper.selectReservedTargetHealthForNode(nodeId, excludedId)) {
            long previousLoad = reservedLoads.getOrDefault(reserved.getId(), 0L);
            long load = Math.max(0, targetHealthLoad(reserved) - previousLoad);
            reservedLoads.put(reserved.getId(), previousLoad + load);
            nodeLoad += load;
            if (Objects.equals(reserved.getUserId(), forward.getUserId())) userLoad += load;
        }
        if (userLoad > USER_PROBE_LOAD_LIMIT) {
            return "该用户在探测节点上的健康检查负载已达上限，请延长探测间隔或减少探测目标";
        }
        if (nodeLoad > NODE_PROBE_LOAD_LIMIT) {
            return "探测节点的健康检查负载已达上限，请延长探测间隔或减少探测目标";
        }
        return null;
    }

    private static Long targetHealthNodeId(Tunnel tunnel) {
        return tunnel.getType() == TUNNEL_TYPE_TUNNEL_FORWARD ? tunnel.getOutNodeId() : tunnel.getInNodeId();
    }

    private static long targetHealthLoad(Forward forward) {
        ForwardTargetHealthConfig settings = ForwardTargetHealthConfig.read(forward.getTargetHealthConfig());
        return settings == null ? 0 : settings.probeLoad(forward.getRemoteAddr());
    }

    private static boolean mayBeRunningHealthChecks(Forward forward) {
        return !Objects.equals(forward.getStatus(), FORWARD_STATUS_PAUSED) && targetHealthLoad(forward) > 0;
    }

    private DiagnosisResult probeTunnelUdpLink(Forward forward, Tunnel tunnel, Node inNode, Node outNode) {
        DiagnosisResult result = newUdpDiagnosis(
                inNode, tunnel.getOutIp(), forward.getOutPort(), "入口 → 出口（隧道 UDP 回显）");
        if (!Objects.equals(forward.getStatus(), FORWARD_STATUS_ACTIVE) || forward.getOutPort() == null) {
            result.setMessage("隧道转发需要处于运行中才能探测");
            return result;
        }
        if (!WebSocketServer.supportsForwardUdpStun(inNode.getId())) {
            result.setMessage("入口节点 " + inNode.getName() + " 需要在线并升级到支持转发 UDP 探测的版本");
            return result;
        }
        if (!WebSocketServer.supportsForwardUdpStun(outNode.getId())) {
            result.setMessage("出口节点 " + outNode.getName() + " 需要在线并升级到支持转发 UDP 探测的版本");
            return result;
        }

        UserTunnel userTunnel = getUserTunnel(forward.getUserId(), forward.getTunnelId());
        String serviceName = buildServiceName(forward.getId(), forward.getUserId(), userTunnel);
        GostDto prepared = GostUtil.PrepareForwardUdpStun(outNode.getId(), serviceName);
        JSONObject data = udpProbeData(prepared);
        String token = data == null ? null : data.getString("token");
        if (token == null || token.isBlank()) {
            result.setMessage("出口节点未能准备探测：" + udpProbeError(prepared));
            return result;
        }

        GostDto response = GostUtil.ProbeForwardUdpStun(inNode.getId(), serviceName, token, null, UDP_PROBE_TIMEOUT_MS);
        applyUdpLatency(result, response, "linkLatencyMs");
        return result;
    }

    private DiagnosisResult probeGoogleStun(Node node, String interfaceName, String description) {
        DiagnosisResult result = newUdpDiagnosis(node, STUN_HOST, STUN_PORT, description);
        if (!WebSocketServer.supportsForwardUdpStun(node.getId())) {
            result.setMessage("节点 " + node.getName() + " 需要在线并升级到支持转发 UDP 探测的版本");
            return result;
        }
        GostDto response = GostUtil.ProbeForwardUdpStun(node.getId(), null, null, interfaceName, UDP_PROBE_TIMEOUT_MS);
        applyUdpLatency(result, response, "latencyMs");
        return result;
    }

    private static int normalizeUdpEchoPort(Integer port) {
        return port != null && port >= 1 && port <= 65535 ? port : UDP_ECHO_PORT;
    }

    private DiagnosisResult diagnoseInstalled(Forward f, Node node, String host, int port, boolean echo, String description) {
        DiagnosisResult result = newUdpDiagnosis(node,host,port,description);
        result.setMessage("当前部署地址待核实，未取得有效探测结果");
        String session = WebSocketServer.activeNftSessionId(node.getId());
        if (session==null || !Objects.equals(f.getStatus(), 1) || f.getConfirmedRev()==null) return result;
        var endpoints = Arrays.stream(f.getRemoteAddr().split(",")).map(String::trim).toList();
        var owner = Map.of("kind","forward","id",f.getId());
        var scope = JSONObject.of("owner",owner,"revision",f.getConfirmedRev(),"policyEpoch",f.getPolicyEpoch());
        var request = new JSONObject(scope);
        scope.put("family", f.getNftTargetFamily());
        scope.put("targetIds",NftProbeScope.slots(endpoints,host,port,echo));
        scope.put("echo",echo);
        request.put("schema",2);
        request.put("nodeId",node.getId());
        request.put("sessionId",session);
        request.put("host",host);
        request.put("port",port);
        request.put("target",scope);
        request.put("timeoutMs",echo ? UDP_PROBE_TIMEOUT_MS : 3000);
        if (echo) request.put("echoKey", UdpEchoKeyUtil.getEchoKey());
        var response = WebSocketServer.send_msg(node.getId(), request, "NftDiagnoseTarget","nftDomainV1");
        if (!session.equals(WebSocketServer.activeNftSessionId(node.getId())) || response==null ||
                !Integer.valueOf(0).equals(response.getCode()) || !(response.getData() instanceof JSONObject data)
                || data.getLongValue("addressVersion")<=0) return result;
        if (!data.getBooleanValue("success")) {
            result.setMessage("当前转发目标未响应");
            result.setPacketLoss(100.0);
            return result;
        }
        result.setSuccess(true);
        result.setMessage(echo ? "当前转发目标 UDP 回显成功" : "当前转发目标 TCP 连接成功");
        if (echo) result.setLatencyMs(data.getDoubleValue("latencyMs"));
        else {
            result.setAverageTime(data.getDoubleValue("averageTime"));
            result.setPacketLoss(data.getDoubleValue("packetLoss"));
        }
        return result;
    }

    private DiagnosisResult probeUdpEcho(Node node, String targetHost, int echoPort, String interfaceName, String description) {
        DiagnosisResult result = newUdpDiagnosis(node, targetHost, echoPort, description);
        if (!WebSocketServer.supportsForwardUdpEcho(node.getId()) || !WebSocketServer.supportsUdpEchoAuth(node.getId())) {
            result.setMessage("节点 " + node.getName() + " 需要在线并升级到支持密钥鉴权 UDP 回显探测的版本");
            return result;
        }
        String targetAddress = targetHost.contains(":") && !targetHost.startsWith("[")
                ? "[" + targetHost + "]:" + echoPort
                : targetHost + ":" + echoPort;
        GostDto response = GostUtil.ProbeForwardUdpEcho(
                node.getId(), targetAddress, interfaceName, UDP_PROBE_TIMEOUT_MS, UdpEchoKeyUtil.getEchoKey());
        applyUdpLatency(result, response, "latencyMs");
        return result;
    }

    private DiagnosisResult newUdpDiagnosis(Node source, String host, Integer port, String description) {
        DiagnosisResult result = new DiagnosisResult();
        result.setNodeId(source.getId());
        result.setNodeName(source.getName());
        result.setTargetIp(host);
        result.setTargetPort(port);
        result.setDescription(description);
        result.setTimestamp(System.currentTimeMillis());
        return result;
    }

    private JSONObject udpProbeData(GostDto response) {
        return response != null && GOST_SUCCESS_MSG.equals(response.getMsg()) &&
                response.getData() instanceof JSONObject data ? data : null;
    }

    private String udpProbeError(GostDto response) {
        return response == null || GOST_SUCCESS_MSG.equals(response.getMsg()) ? "节点未返回有效的探测结果" : response.getMsg();
    }

    private void applyUdpLatency(DiagnosisResult result, GostDto response, String key) {
        JSONObject data = udpProbeData(response);
        if (data != null && data.get(key) instanceof Number number) {
            double latency = number.doubleValue();
            if (Double.isFinite(latency) && latency >= 0) {
                result.setLatencyMs(latency);
                result.setSuccess(true);
                return;
            }
        }
        result.setMessage(data == null ? udpProbeError(response)
                : Objects.toString(data.get("errorMessage"), "未收到有效的 UDP 探测回包"));
    }

    @Override
    public R updateForwardOrder(Map<String, Object> params) {
        try {
            // 1. 获取当前用户信息
            UserInfo currentUser = getCurrentUserInfo();

            // 2. 验证参数
            if (!params.containsKey("forwards")) {
                return R.err("缺少forwards参数");
            }

            @SuppressWarnings("unchecked")
            List<Map<String, Object>> forwardsList = (List<Map<String, Object>>) params.get("forwards");
            if (forwardsList == null || forwardsList.isEmpty()) {
                return R.err("forwards参数不能为空");
            }

            // 3. 验证用户权限（只能更新自己的转发）
            if (currentUser.getRoleId() != ADMIN_ROLE_ID) {
                // 普通用户只能更新自己的转发
                List<Long> forwardIds = forwardsList.stream()
                        .map(item -> Long.valueOf(item.get("id").toString()))
                        .collect(Collectors.toList());

                // 检查所有转发是否属于当前用户
                QueryWrapper<Forward> queryWrapper = new QueryWrapper<>();
                queryWrapper.in("id", forwardIds);
                queryWrapper.eq("user_id", currentUser.getUserId());

                long count = this.count(queryWrapper);
                if (count != forwardIds.size()) {
                    return R.err("只能更新自己的转发排序");
                }
            }

            // 4. 批量更新排序
            List<Forward> forwardsToUpdate = new ArrayList<>();
            for (Map<String, Object> forwardData : forwardsList) {
                Long id = Long.valueOf(forwardData.get("id").toString());
                Integer inx = Integer.valueOf(forwardData.get("inx").toString());

                Forward forward = new Forward();
                forward.setId(id);
                forward.setInx(inx);
                forwardsToUpdate.add(forward);
            }

            // 5. 执行批量更新
            boolean success = this.updateBatchById(forwardsToUpdate);
            if (success) {
                log.info("用户 {} 更新了 {} 个转发的排序", currentUser.getUserName(), forwardsToUpdate.size());
                return R.ok("排序更新成功");
            } else {
                return R.err("排序更新失败");
            }

        } catch (Exception e) {
            log.error("更新转发排序失败", e);
            return R.err("更新排序时发生错误: " + e.getMessage());
        }
    }

    /**
     * 从地址字符串中提取IP地址
     * 支持格式: ip:port, [ipv6]:port, domain:port
     */
    private String extractIpFromAddress(String address) {
        if (address == null || address.trim().isEmpty()) {
            return null;
        }

        address = address.trim();

        // IPv6格式: [ipv6]:port
        if (address.startsWith("[")) {
            int closeBracket = address.indexOf(']');
            if (closeBracket > 1) {
                return address.substring(1, closeBracket);
            }
        }

        // IPv4或域名格式: ip:port 或 domain:port
        int lastColon = address.lastIndexOf(':');
        if (lastColon > 0) {
            return address.substring(0, lastColon);
        }

        // 如果没有端口，直接返回地址
        return address;
    }

    /**
     * 从地址字符串中提取端口号
     * 支持格式: ip:port, [ipv6]:port, domain:port
     */
    private int extractPortFromAddress(String address) {
        if (address == null || address.trim().isEmpty()) {
            return -1;
        }

        address = address.trim();

        // IPv6格式: [ipv6]:port
        if (address.startsWith("[")) {
            int closeBracket = address.indexOf(']');
            if (closeBracket > 1 && closeBracket + 1 < address.length() && address.charAt(closeBracket + 1) == ':') {
                String portStr = address.substring(closeBracket + 2);
                try {
                    return Integer.parseInt(portStr);
                } catch (NumberFormatException e) {
                    return -1;
                }
            }
        }

        // IPv4或域名格式: ip:port 或 domain:port
        int lastColon = address.lastIndexOf(':');
        if (lastColon > 0 && lastColon + 1 < address.length()) {
            String portStr = address.substring(lastColon + 1);
            try {
                return Integer.parseInt(portStr);
            } catch (NumberFormatException e) {
                return -1;
            }
        }

        // 如果没有端口，返回-1表示无法解析
        return -1;
    }

    /**
     * 执行TCP ping诊断
     *
     * @param node        执行TCP ping的节点
     * @param targetIp    目标IP地址
     * @param port        目标端口
     * @param description 诊断描述
     * @return 诊断结果
     */
    private DiagnosisResult performTcpPingDiagnosis(Node node, String targetIp, int port, String description) {
        try {
            // 构建TCP ping请求数据
            JSONObject tcpPingData = new JSONObject();
            tcpPingData.put("ip", targetIp);
            tcpPingData.put("port", port);
            tcpPingData.put("count", 2);
            tcpPingData.put("timeout", 3000); // 5秒超时

            // 发送TCP ping命令到节点
            GostDto gostResult = WebSocketServer.send_msg(node.getId(), tcpPingData, "TcpPing");

            DiagnosisResult result = new DiagnosisResult();
            result.setNodeId(node.getId());
            result.setNodeName(node.getName());
            result.setTargetIp(targetIp);
            result.setTargetPort(port);
            result.setDescription(description);
            result.setTimestamp(System.currentTimeMillis());

            if (gostResult != null && "OK".equals(gostResult.getMsg())) {
                // 尝试解析TCP ping响应数据
                try {
                    if (gostResult.getData() != null) {
                        JSONObject tcpPingResponse = (JSONObject) gostResult.getData();
                        boolean success = tcpPingResponse.getBooleanValue("success");

                        result.setSuccess(success);
                        if (success) {
                            result.setMessage("TCP连接成功");
                            result.setAverageTime(tcpPingResponse.getDoubleValue("averageTime"));
                            result.setPacketLoss(tcpPingResponse.getDoubleValue("packetLoss"));
                        } else {
                            result.setMessage(tcpPingResponse.getString("errorMessage"));
                            result.setAverageTime(-1.0);
                            result.setPacketLoss(100.0);
                        }
                    } else {
                        // 没有详细数据，使用默认值
                        result.setSuccess(true);
                        result.setMessage("TCP连接成功");
                        result.setAverageTime(0.0);
                        result.setPacketLoss(0.0);
                    }
                } catch (Exception e) {
                    // 解析响应数据失败，但TCP ping命令本身成功了
                    result.setSuccess(true);
                    result.setMessage("TCP连接成功，但无法解析详细数据");
                    result.setAverageTime(0.0);
                    result.setPacketLoss(0.0);
                }
            } else {
                result.setSuccess(false);
                result.setMessage(gostResult != null ? gostResult.getMsg() : "节点无响应");
                result.setAverageTime(-1.0);
                result.setPacketLoss(100.0);
            }

            return result;
        } catch (Exception e) {
            DiagnosisResult result = new DiagnosisResult();
            result.setNodeId(node.getId());
            result.setNodeName(node.getName());
            result.setTargetIp(targetIp);
            result.setTargetPort(port);
            result.setDescription(description);
            result.setSuccess(false);
            result.setMessage("诊断执行异常: " + e.getMessage());
            result.setTimestamp(System.currentTimeMillis());
            result.setAverageTime(-1.0);
            result.setPacketLoss(100.0);
            return result;
        }
    }

    /**
     * 获取当前用户信息
     */
    private UserInfo getCurrentUserInfo() {
        Integer userId = JwtUtil.getUserIdFromToken();
        Integer roleId = JwtUtil.getRoleIdFromToken();
        String userName = JwtUtil.getNameFromToken();
        return new UserInfo(userId, roleId, userName);
    }

    /**
     * 验证隧道是否存在
     */
    private Tunnel validateTunnel(Integer tunnelId) {
        return tunnelService.getById(tunnelId);
    }

    /**
     * 验证转发是否存在且用户有权限访问
     */
    private Forward validateForwardExists(Long forwardId, UserInfo currentUser) {
        Forward forward = this.getById(forwardId);
        if (forward == null) {
            return null;
        }

        // 普通用户只能操作自己的转发
        if (currentUser.getRoleId() != ADMIN_ROLE_ID &&
                !Objects.equals(currentUser.getUserId(), forward.getUserId())) {
            return null;
        }

        return forward;
    }

    /**
     * 获取所需的节点信息
     */
    private NodeInfo getRequiredNodes(Tunnel tunnel) {
        Node inNode = nodeService.getNodeById(tunnel.getInNodeId());
        if (inNode == null) {
            return NodeInfo.error("入口节点不存在");
        }

        Node outNode = null;
        if (tunnel.getType() == TUNNEL_TYPE_TUNNEL_FORWARD) {
            outNode = nodeService.getNodeById(tunnel.getOutNodeId());
            if (outNode == null) {
                return NodeInfo.error("出口节点不存在");
            }
        }

        return NodeInfo.success(inNode, outNode);
    }

    /**
     * 检查用户权限和限制
     */
    private UserPermissionResult checkUserPermissions(UserInfo currentUser, Tunnel tunnel, Long excludeForwardId) {
        if (currentUser.getRoleId() == ADMIN_ROLE_ID) {
            UserTunnel grant=getUserTunnel(currentUser.getUserId(),tunnel.getId().intValue());
            if(grant==null)return UserPermissionResult.success(null,null);
            User owner=userService.getById(currentUser.getUserId());
            R count=checkForwardQuota(currentUser.getUserId(),tunnel.getId().intValue(),grant,owner,excludeForwardId);
            if(count.getCode()!=0)return UserPermissionResult.error(count.getMsg());
            return UserPermissionResult.success(grant.getSpeedId(),grant);
        }

        // 获取用户信息
        User userInfo = userService.getById(currentUser.getUserId());
        if (userInfo.getExpTime() != null && userInfo.getExpTime() <= System.currentTimeMillis()) {
            return UserPermissionResult.error("当前账号已到期");
        }

        // 检查用户隧道权限
        UserTunnel userTunnel = getUserTunnel(currentUser.getUserId(), tunnel.getId().intValue());
        if (userTunnel == null) {
            return UserPermissionResult.error("你没有该隧道权限");
        }

        if (userTunnel.getStatus() != 1) {
            return UserPermissionResult.error("隧道被禁用");
        }

        // 检查隧道权限到期时间
        if (userTunnel.getExpTime() != null && userTunnel.getExpTime() <= System.currentTimeMillis()) {
            return UserPermissionResult.error("该隧道权限已到期");
        }

        // 流量限制检查
        if (userInfo.getFlow() <= 0) {
            return UserPermissionResult.error("用户总流量已用完");
        }
        if (userTunnel.getFlow() <= 0) {
            return UserPermissionResult.error("该隧道流量已用完");
        }

        // 转发数量限制检查
        R quotaCheckResult = checkForwardQuota(currentUser.getUserId(), tunnel.getId().intValue(), userTunnel, userInfo, excludeForwardId);
        if (quotaCheckResult.getCode() != 0) {
            return UserPermissionResult.error(quotaCheckResult.getMsg());
        }

        return UserPermissionResult.success(userTunnel.getSpeedId(), userTunnel);
    }

    /**
     * 检查用户转发数量限制
     */
    private R checkForwardQuota(Integer userId, Integer tunnelId, UserTunnel userTunnel, User userInfo, Long excludeForwardId) {
        // 检查用户总转发数量限制
        long userForwardCount = this.count(new QueryWrapper<Forward>().eq("user_id", userId));
        if (userForwardCount >= userInfo.getNum()) {
            return R.err("用户总转发数量已达上限，当前限制：" + userInfo.getNum() + "个");
        }

        // 检查用户在该隧道的转发数量限制
        QueryWrapper<Forward> tunnelQuery = new QueryWrapper<Forward>()
                .eq("user_id", userId)
                .eq("tunnel_id", tunnelId);

        if (excludeForwardId != null) {
            tunnelQuery.ne("id", excludeForwardId);
        }

        long tunnelForwardCount = this.count(tunnelQuery);
        if (tunnelForwardCount >= userTunnel.getNum()) {
            return R.err("该隧道转发数量已达上限，当前限制：" + userTunnel.getNum() + "个");
        }

        return R.ok();
    }

    /**
     * 检查用户流量限制
     */
    private R checkUserFlowLimits(Integer userId, Tunnel tunnel) {
        User userInfo = userService.getById(userId);
        if (userInfo == null || !Objects.equals(userInfo.getStatus(), 1)) return R.err("账号已停用");
        if (userInfo.getExpTime() != null && userInfo.getExpTime() <= System.currentTimeMillis()) {
            return R.err("当前账号已到期");
        }

        UserTunnel userTunnel = getUserTunnel(userId, tunnel.getId().intValue());
        if (userTunnel == null || !Objects.equals(userTunnel.getStatus(), 1)) {
            return R.err("你没有该隧道权限");
        }

        // 检查隧道权限到期时间
        if (userTunnel.getExpTime() != null && userTunnel.getExpTime() <= System.currentTimeMillis()) {
            return R.err("该隧道权限已到期，无法恢复服务");
        }

        // 检查用户总流量限制
        if (userInfo.getFlow() * BYTES_TO_GB <= userInfo.getInFlow() + userInfo.getOutFlow()) {
            return R.err("用户总流量已用完，无法恢复服务");
        }

        // 检查隧道流量限制
        // 数据库中的流量已按计费类型处理，直接使用总和
        long tunnelFlow = userTunnel.getInFlow() + userTunnel.getOutFlow();

        if (userTunnel.getFlow() * BYTES_TO_GB <= tunnelFlow) {
            return R.err("该隧道流量已用完，无法恢复服务");
        }

        return R.ok();
    }

    /**
     * 分配端口
     */
    private PortAllocation allocatePorts(Tunnel tunnel, Integer specifiedInPort, Long excludeForwardId) {
        return allocatePorts(tunnel, specifiedInPort, excludeForwardId, null);
    }

    private PortAllocation allocatePorts(Tunnel tunnel, Integer specifiedInPort, Long excludeForwardId, String remoteAddr) {
        Set<Integer> forbiddenInPorts = selfForwardPorts(tunnel, tunnel.getInNodeId(), remoteAddr);
        Integer inPort;

        if (specifiedInPort != null) {
            if (forbiddenInPorts.contains(specifiedInPort)) {
                return PortAllocation.error("入口端口 " + specifiedInPort + " 与本机转发目标相同，会导致循环转发，请更换端口或目标地址");
            }
            // 用户指定了入口端口，需要检查是否可用
            if (!isInPortAvailable(tunnel, specifiedInPort, excludeForwardId)) {
                return PortAllocation.error("指定的入口端口 " + specifiedInPort + " 已被占用或不在允许范围内");
            }
            inPort = specifiedInPort;
        } else {
            // 用户未指定端口时自动分配
            inPort = allocatePortForNode(tunnel.getInNodeId(), excludeForwardId, forbiddenInPorts);
            if (inPort == null) {
                return PortAllocation.error("隧道入口没有可用端口（已被占用或会导致循环转发）");
            }
        }

        Integer outPort = null;
        if (tunnel.getType() == TUNNEL_TYPE_TUNNEL_FORWARD) {
            Set<Integer> reservedOutPorts = new HashSet<>(selfForwardPorts(tunnel, tunnel.getOutNodeId(), remoteAddr));
            if (Objects.equals(tunnel.getInNodeId(), tunnel.getOutNodeId())) reservedOutPorts.add(inPort);
            outPort = allocatePortForNode(tunnel.getOutNodeId(), excludeForwardId, reservedOutPorts);
            if (outPort == null) {
                return PortAllocation.error("隧道出口没有可用端口（已被占用或会导致循环转发）");
            }
        }

        return PortAllocation.success(inPort, outPort);
    }

    private Set<Integer> selfForwardPorts(Tunnel tunnel, Long listenerNodeId, String remoteAddr) {
        Long destinationNodeId = tunnel.getType() == TUNNEL_TYPE_TUNNEL_FORWARD ? tunnel.getOutNodeId() : tunnel.getInNodeId();
        Node listenerNode = nodeService.getNodeById(listenerNodeId);
        return ForwardLoopGuard.forbiddenPorts(remoteAddr, listenerNode, destinationNodeId,
                Objects.equals(listenerNodeId, tunnel.getInNodeId()) ? tunnel.getTcpListenAddr() : null,
                Objects.equals(listenerNodeId, tunnel.getInNodeId()) ? tunnel.getUdpListenAddr() : null);
    }

    /**
     * 创建Forward实体对象
     */
    private Forward createForwardEntity(ForwardDto forwardDto, UserInfo currentUser, PortAllocation portAllocation) {
        Forward forward = new Forward();
        // 先复制DTO的属性，再设置其他属性，避免被覆盖
        BeanUtils.copyProperties(forwardDto, forward);
        forward.setProbeMode(Objects.toString(forwardDto.getProbeMode(), TCP_PROBE));
        forward.setUdpEchoPort(normalizeUdpEchoPort(forwardDto.getUdpEchoPort()));
        ForwardTargetHealthConfig health = ForwardTargetHealthConfig.validate(
                forwardDto.getTargetHealth(), forward.getRemoteAddr(), forward.getStrategy());
        if (health != null) forward.setTargetHealthConfig(JSON.toJSONString(health));
        forward.setStatus(FORWARD_STATUS_ACTIVE);
        forward.setInPort(portAllocation.getInPort());
        forward.setOutPort(portAllocation.getOutPort());
        forward.setUserId(currentUser.getUserId());
        forward.setUserName(currentUser.getUserName());
        forward.setCreatedTime(System.currentTimeMillis());
        forward.setUpdatedTime(System.currentTimeMillis());
        String eng = normalizeForwardEngine(forwardDto.getForwardEngine(), "gost");
        forward.setForwardEngine(eng != null ? eng : "gost");
        forward.setEffectiveEngine("gost");
        forward.setDesiredRev(0L);
        forward.setConfirmedRev(0L);
        forward.setPolicyEpoch(0L);
        return forward;
    }

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.admin.service.nft.EngineEligibilityService engineEligibilityService;

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.admin.service.nft.EngineDeploymentService engineDeploymentService;

    @Resource private DomainDeployment domains;

    private R checkDomains(Forward candidate, Forward previous, Tunnel tunnel, UserTunnel grant, Node node, long recovery) {
        if (domains == null) return null;
        return domains.forward(candidate, previous, tunnel, grant, node, recovery);
    }


    private static String normalizeForwardEngine(String raw, String fallback) {
        if (raw == null || raw.trim().isEmpty()) {
            return fallback;
        }
        String v = raw.trim().toLowerCase(java.util.Locale.ROOT);
        if ("gost".equals(v) || "nftables".equals(v)) {
            return v;
        }
        return null;
    }

    /**
     * 更新Forward实体对象
     */
    private Forward updateForwardEntity(ForwardUpdateDto forwardUpdateDto, Forward existForward, Tunnel tunnel) {
        Forward forward = new Forward();
        BeanUtils.copyProperties(forwardUpdateDto, forward);
        if (forwardUpdateDto.getInterfaceName()==null) forward.setInterfaceName(existForward.getInterfaceName());
        forward.setUserId(existForward.getUserId());
        forward.setEffectiveEngine(existForward.getEffectiveEngine());
        forward.setDesiredRev(existForward.getDesiredRev());
        forward.setConfirmedRev(existForward.getConfirmedRev());
        forward.setPolicyEpoch(existForward.getPolicyEpoch());
        if (forwardUpdateDto.getProbeMode() == null) {
            forward.setProbeMode(existForward.getProbeMode());
        }
        if (forwardUpdateDto.getUdpEchoPort() != null) {
            forward.setUdpEchoPort(forwardUpdateDto.getUdpEchoPort());
        } else if (forwardUpdateDto.getProbeMode() != null) {
            forward.setUdpEchoPort(UDP_ECHO_PORT);
        } else {
            forward.setUdpEchoPort(normalizeUdpEchoPort(existForward.getUdpEchoPort()));
        }
        if (forwardUpdateDto.getStrategy() == null) {
            forward.setStrategy(existForward.getStrategy());
        }
        ForwardTargetHealthConfig requested = forwardUpdateDto.getTargetHealth();
        if (requested == null && ForwardTargetHealthConfig.targetList(forward.getRemoteAddr()).size() > 1) {
            requested = ForwardTargetHealthConfig.read(existForward.getTargetHealthConfig());
        }
        ForwardTargetHealthConfig health = ForwardTargetHealthConfig.validate(requested, forward.getRemoteAddr(), forward.getStrategy());
        if (health != null) {
            forward.setTargetHealthConfig(JSON.toJSONString(health));
        } else if (existForward.getTargetHealthConfig() != null) {
            forward.setTargetHealthConfig("");
        }

        // 处理端口分配逻辑
        boolean tunnelChanged = !existForward.getTunnelId().equals(forwardUpdateDto.getTunnelId());
        boolean inPortChanged = forwardUpdateDto.getInPort() != null &&
                !Objects.equals(forwardUpdateDto.getInPort(), existForward.getInPort());

        if (tunnelChanged || inPortChanged || Objects.equals(existForward.getStatus(), FORWARD_STATUS_ERROR)) {
            // 隧道变化或入口端口变化时需要重新分配
            Integer specifiedInPort = forwardUpdateDto.getInPort();
            // 如果没有指定新端口但隧道未变化，保持原端口
            if (specifiedInPort == null && !tunnelChanged) {
                specifiedInPort = existForward.getInPort();
            }

            PortAllocation portAllocation = allocatePorts(tunnel, specifiedInPort, forwardUpdateDto.getId(), forwardUpdateDto.getRemoteAddr());
            if (portAllocation.isHasError()) {
                throw new com.admin.common.exception.ForwardValidationException(portAllocation.getErrorMessage());
            }
            forward.setInPort(portAllocation.getInPort());
            forward.setOutPort(portAllocation.getOutPort());
        } else {
            // 隧道和端口都未变化，保持原端口
            forward.setInPort(existForward.getInPort());
            forward.setOutPort(existForward.getOutPort());
        }

        // A target-only edit (including a blank port that retains the old port)
        // must be checked before touching the running services or database.
        if (selfForwardPorts(tunnel, tunnel.getInNodeId(), forward.getRemoteAddr()).contains(forward.getInPort())
                || (forward.getOutPort() != null && selfForwardPorts(tunnel, tunnel.getOutNodeId(), forward.getRemoteAddr()).contains(forward.getOutPort()))) {
            throw new com.admin.common.exception.ForwardValidationException("转发目标与本机监听端口相同，会导致循环转发，请更换端口或目标地址");
        }

        forward.setUpdatedTime(System.currentTimeMillis());
        return forward;
    }

    /**
     * 恢复和重试均按规则所属账号重新核实授权。
     */
    private com.admin.service.nft.EngineEligibilityService.PreflightResult nftPreflight(Forward desired, User owner) {
        ForwardDto check = new ForwardDto();
        check.setTunnelId(desired.getTunnelId());
        check.setInPort(desired.getInPort());
        check.setRemoteAddr(desired.getRemoteAddr());
        check.setNftTargetFamily(desired.getNftTargetFamily());
        check.setStrategy(desired.getStrategy());
        check.setInterfaceName(desired.getInterfaceName());
        check.setTargetHealth(ForwardTargetHealthConfig.read(desired.getTargetHealthConfig()));
        check.setForwardEngine("nftables");
        return engineEligibilityService.preflightForward(check, desired.getUserId(), owner.getRoleId(), desired.getId());
    }

    /**
     * Stage 3 controlled ordinary-forward auto-recovery entry point.
     * Strictly requires DB status==1 and effective_engine=='nftables', re-validates
     * full quota/tunnel/node eligibility, and executes atomic T1 -> RPC -> T2/T3.
     */
    @SerializeNodePorts(boundedWait = true)
    public R autoRecoverExpiredNftForward(long forwardId,
            com.admin.service.nft.EngineLeaseRecoveryService.RecoveryProof proof) {
        if (proof == null || forwardId != proof.forwardId()) return R.err(409, "NOT_ELIGIBLE_STATE");
        Forward forward = getById(forwardId);
        if (forward == null || !Objects.equals(forward.getStatus(), FORWARD_STATUS_ACTIVE)
                || !"nftables".equals(forward.getEffectiveEngine())) {
            return R.err(409, "NOT_ELIGIBLE_STATE");
        }
        if (intents.operation(forwardId) != null) {
            return R.err(409, "BUSY");
        }
        Tunnel tunnel = validateTunnel(forward.getTunnelId());
        if (tunnel == null || !Objects.equals(tunnel.getStatus(), TUNNEL_STATUS_ACTIVE)) {
            return R.err(409, "TUNNEL_INACTIVE");
        }
        User owner = userService.getById(forward.getUserId());
        UserTunnel grant = getUserTunnel(forward.getUserId(), tunnel.getId().intValue());
        if (owner == null || !Objects.equals(owner.getStatus(), 1)
                || (grant == null && !Objects.equals(owner.getRoleId(), ADMIN_ROLE_ID))) {
            return R.err(409, "ACCOUNT_OR_GRANT_INACTIVE");
        }
        if (grant != null) {
            if (invalidGrantLimiter(grant)) return R.err(409, "GRANT_LIMITER_INVALID");
            R allowed = checkUserFlowLimits(forward.getUserId(), tunnel);
            if (allowed.getCode() != 0) return R.err(409, allowed.getMsg());
        }
        NodeInfo nodeInfo = getRequiredNodes(tunnel);
        if (nodeInfo.isHasError() || nodeInfo.getInNode() == null) {
            return R.err(409, nodeInfo.isHasError() ? nodeInfo.getErrorMessage() : "入口节点不可用");
        }
        if (engineEligibilityService != null) {
            var pf = nftPreflight(forward, owner);
            if (!pf.isEligible()) {
                return R.err(409, pf.getReasons().isEmpty() ? "当前规则不满足 nftables 准入条件" : String.join("；", pf.getReasons()));
            }
        }
        if (engineDeploymentService == null) {
            return R.err("nftables 部署服务未就绪");
        }
        R check = checkDomains(forward, forward, tunnel, grant, nodeInfo.getInNode(), proof.generation());
        if (check != null) return check;
        return engineDeploymentService.autoRecoverOrdinaryForward(
                forward, tunnel, nodeInfo.getInNode(), intents, grant, intents.end(forward, tunnel, grant), proof);
    }

    public boolean mayRecover(Forward current, Forward desired) {
        if (current == null || desired == null || !Objects.equals(current.getUserId(), desired.getUserId())) return false;
        Tunnel dest = validateTunnel(desired.getTunnelId());
        if (dest == null || !Objects.equals(dest.getStatus(), TUNNEL_STATUS_ACTIVE)) return false;
        User owner = userService.getById(current.getUserId());
        if (owner == null || !Objects.equals(owner.getStatus(),1) || owner.getRoleId() == null
                || engineEligibilityService == null || !nftPreflight(desired, owner).isEligible()) return false;
        UserTunnel grant = getUserTunnel(current.getUserId(), desired.getTunnelId());
        if (grant == null && Objects.equals(owner.getRoleId(), ADMIN_ROLE_ID)) return true;
        return !invalidGrantLimiter(grant) && checkUserFlowLimits(current.getUserId(),dest).getCode() == 0;
    }

    public boolean rollbackUndelivered(Forward current, String autoOpId, long previousEpoch, boolean restoreGost,
                                       java.util.function.BooleanSupplier cleanCandidate) {
        if (!intents.claim(current.getId())) return false;
        try {
            var pending = intents.operation(current.getId());
            Tunnel old = validateTunnel(current.getTunnelId());
            if (old == null || pending == null || !Objects.equals(autoOpId, pending.engineOpId())) return false;
            UserTunnel grant = getUserTunnel(current.getUserId(), current.getTunnelId());
            return intents.rollbackUnappliedDeployment(current, old, grant, pending.token(), current.getDesiredRev(),
                    current.getPolicyEpoch(), previousEpoch, restoreGost, cleanCandidate);
        } finally {
            intents.release(current.getId());
        }
    }

    public boolean confirmRecovered(Forward current, Forward desired, long revision, long epoch, boolean creation, String autoOpId) {
        if (!intents.claim(current.getId())) return false;
        try {
            if (!mayRecover(current,desired)) return false;
            var pending = intents.operation(current.getId());
            int recoveredStatus = Objects.equals(desired.getStatus(), 0) ? 0 : 1;
            if (autoOpId != null && (pending == null || !autoOpId.equals(pending.engineOpId()))) return false;
            if (pending == null) return Objects.equals(current.getConfirmedRev(),revision) && Objects.equals(current.getStatus(),recoveredStatus);
            if (!"deploy".equals(pending.type())) return false;
            Tunnel tunnel = validateTunnel(desired.getTunnelId());
            UserTunnel grant = getUserTunnel(current.getUserId(),desired.getTunnelId());
            java.util.function.BooleanSupplier persist = () -> update(new com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<Forward>()
                    .eq("id",current.getId()).eq("status",-3).eq("desired_rev",revision).eq("policy_epoch",epoch)
                    .set("name",desired.getName()).set("tunnel_id",desired.getTunnelId()).set("in_port",desired.getInPort())
                    .set("out_port",desired.getOutPort()).set("remote_addr",desired.getRemoteAddr()).set("strategy",desired.getStrategy())
                    .set("interface_name",desired.getInterfaceName()).set("target_health_config",desired.getTargetHealthConfig())
                    .set("probe_mode",desired.getProbeMode()).set("udp_echo_port",desired.getUdpEchoPort())
                    .set("nft_target_family",desired.getNftTargetFamily())
                    .set("forward_engine","nftables").set("effective_engine","nftables").set("confirmed_rev",revision)
                    .set("status",recoveredStatus).set("updated_time",System.currentTimeMillis()));
            if (autoOpId != null) return intents.finishAutoRecover(current, tunnel, grant, pending.token(), revision, epoch, persist);
            return creation ? intents.finishCreation(current,tunnel,grant,pending.token(),persist)
                    : intents.finish(current,tunnel,grant,pending.token(),persist);
        } finally {
            intents.release(current.getId());
        }
    }

    @SerializeNodePorts
    public R restoreGost(Long id, Long expectedRev) {
        if (!intents.claim(id)) return R.err(202, "该转发正在同步");
        try {
            Forward rule = getById(id);
            if (rule == null || !Objects.equals(expectedRev, rule.getDesiredRev()))
                return R.err(409, "转发状态已变更");
            var pending = intents.operation(id);
            if (pending != null && pending.switchesEngine()) return R.err(202, "引擎切换正在进行，请勿重复提交");
            if (pending != null || !List.of(0, 1).contains(rule.getStatus()))
                return R.err(409, "规则未处于可迁移状态，异常规则请使用修复并重新部署");
            if (engineDeploymentService.awaitingConfirmation("forward", id)) return R.err(202, "原部署尚待核实");
            if ("gost".equals(rule.getEffectiveEngine())) {
                R cleaned = engineDeploymentService.retireAllForwards(id);
                if (cleaned.getCode() != 0) return cleaned;
                return update(new UpdateWrapper<Forward>().eq("id", id).eq("desired_rev", expectedRev)
                        .eq("status",rule.getStatus()).eq("effective_engine","gost").set("forward_engine","gost").set("nft_target_family", null))
                        ? R.ok() : R.err(409, "状态已变化");
            }
            if (!"nftables".equals(rule.getEffectiveEngine())) return R.err(409, "引擎状态已变化");
            Tunnel tunnel = validateTunnel(rule.getTunnelId());
            if (tunnel == null) return R.err("隧道不存在");
            UserTunnel grant = getUserTunnel(rule.getUserId(), rule.getTunnelId());
            if (rule.getStatus() == 1) {
                if (invalidGrantLimiter(grant)) return R.err("授权限速已失效");
                String blocked = preflight(tunnel, tunnel, true);
                if (blocked != null) return R.err(blocked);
            }
            return startGostSwitch(rule, intents.end(rule, tunnel, grant), rule, tunnel, grant);
        } finally {
            intents.release(id);
        }
    }

    private R startGostSwitch(Forward rule, ForwardIntentService.End previous, Forward desired,
                              Tunnel tunnel, UserTunnel grant) {
        String token = intents.beginSwitch(rule, tunnel, grant, previous, desired, false);
        if (token == null) return R.err(409, "转发状态或授权已变更");
        return continueEngineSwitch(rule.getId(), token);
    }

    // The HTTP handler and the background worker both hold the per-rule claim and
    // port lock. No SQL transaction is held across node calls or accounting waits.
    @Override
    @SerializeNodePorts(boundedWait = true)
    public R continueEngineSwitch(long id, String token) {
        var op = intents.operation(id);
        Forward current = getById(id);
        if (current == null || !Objects.equals(current.getStatus(), -3) || op == null
                || !op.switchesEngine() || !op.token().equals(token)) return R.err(409, "迁移状态已变化");
        if (ForwardIntentService.RESTORE_NFT.equals(op.type())) {
            Tunnel previous = validateTunnel(current.getTunnelId());
            UserTunnel oldGrant = getUserTunnel(current.getUserId(), current.getTunnelId());
            if (previous == null || !intents.canRestore(current, previous, oldGrant, token)) {
                intents.cancelSwitch(current, op, false);
                return R.err(409, "原授权已变化，已取消恢复");
            }
            NodeInfo oldNodes = getRequiredNodes(previous);
            current.setStatus(1);
            if (oldNodes.isHasError() || !mayRecover(current,current)) return R.err(202,"等待原节点满足恢复条件");
            R checked = checkDomains(current,current,previous,oldGrant,oldNodes.getInNode(),0);
            if (checked != null) return checked;
            if (!intents.advanceSwitch(current,op,"deploy")) return R.err(202,"等待确认恢复操作");
            return finishNftRollback(current,previous,oldGrant,oldNodes,token,R.err("原引擎切换未完成"));
        }
        Forward target = intents.switchTarget(id, op);
        boolean restore = ForwardIntentService.RESTORE_GOST.equals(op.type());
        if (target == null || !Objects.equals(target.getId(), id)
                || !Objects.equals(target.getUserId(), current.getUserId())
                || !Objects.equals(current.getDesiredRev(), target.getDesiredRev())) {
            intents.cancelSwitch(current, op, false);
            return R.err(409, "切换版本已变化，等待安全回收");
        }
        Tunnel tunnel = validateTunnel(target.getTunnelId());
        UserTunnel grant = getUserTunnel(current.getUserId(), target.getTunnelId());
        boolean paused = Objects.equals(target.getStatus(), 0);
        if (tunnel == null || invalidGrantLimiter(grant)
                || !Objects.equals(restore ? op.previous() : op.candidate(), intents.end(target, tunnel, grant))
                || !intents.canRestore(current, tunnel, grant, token)) {
            intents.cancelSwitch(current, op, false);
            return R.err(409, "授权、额度或隧道已变化，已取消迁移并安排暂停");
        }
        String unavailable = preflight(null, tunnel, !paused, id);
        if (unavailable != null) return R.err(202, "等待目标节点：" + unavailable);
        NodeInfo nodes = getRequiredNodes(tunnel);
        if (nodes.isHasError()) return R.err(202, nodes.getErrorMessage());
        if (ForwardIntentService.TO_GOST.equals(op.type())) {
            R retired = engineDeploymentService.retireForGostSwitch(id);
            if (retired.getCode() != 0) return retired;
            if (!intents.advanceSwitch(current, op, ForwardIntentService.OPEN_GOST))
                return R.err(202, "等待确认取消或变更");
        } else if (!paused) {
            // A delete or add may have executed without a reply. Confirm absence
            // by exact service name (including both protocols) before recreating.
            R cleared = deleteOldGostServices(target, tunnel);
            if (cleared.getCode() != 0) return R.err(202, "等待原监听清理确认：" + cleared.getMsg());
        }
        if (switches != null) switches.stage("forward", id, restore ? "RESTORING_GOST" : "DEPLOYING_GOST");
        Forward fresh = getById(id);
        if (fresh == null || !Objects.equals(fresh.getStatus(), -3)
                || !Objects.equals(fresh.getDesiredRev(), target.getDesiredRev())
                || !intents.canRestore(fresh, tunnel, grant, token)) {
            intents.cancelSwitch(current, intents.operation(id), false);
            return R.err(202, "切换已取消，正在回收资源");
        }
        if (!paused) {
            R created = createGostServices(target, tunnel, grant == null ? null : grant.getSpeedId(), nodes, grant);
            if (created.getCode() != 0) {
                if (created.getCode() == 202) {
                    if (switches != null) switches.waiting("forward", id, tunnel.getInNodeId(), "TIMEOUT");
                    return created;
                }
                return compensateGostFailure(fresh, target, tunnel, token, restore, created);
            }
        }
        boolean saved = intents.finish(fresh, tunnel, grant, token, () -> {
            // Do not copy a pre-retirement policy epoch, accounting totals or ordering back to the row.
            boolean committed = update(new UpdateWrapper<Forward>().eq("id", id).eq("status", -3)
                    .eq("desired_rev", fresh.getDesiredRev()).eq("policy_epoch", fresh.getPolicyEpoch())
                    .set("name", target.getName()).set("tunnel_id", target.getTunnelId())
                    .set("in_port", target.getInPort()).set("out_port", target.getOutPort())
                    .set("remote_addr", target.getRemoteAddr()).set("strategy", target.getStrategy())
                    .set("interface_name", target.getInterfaceName()).set("target_health_config", target.getTargetHealthConfig())
                    .set("probe_mode", target.getProbeMode()).set("udp_echo_port", target.getUdpEchoPort())
                    .set("forward_engine", "gost").set("effective_engine", "gost").set("nft_target_family", null)
                    .set("status", paused ? 0 : 1).set("updated_time", System.currentTimeMillis()));
            if (committed && !restore) engineDeploymentService.confirmGost("forward", id, fresh.getDesiredRev());
            return committed;
        });
        if (!saved) {
            if (!paused) deleteOldGostServices(target, tunnel);
            return R.err(202, "授权或状态已变化，等待确认清理");
        }
        return R.ok(restore ? "已恢复原 GOST 服务" : "已迁回 GOST");
    }

    private R compensateGostFailure(Forward current, Forward candidate, Tunnel dest, String token,
                                    boolean restoring, R failure) {
        if (deleteOldGostServices(candidate, dest).getCode() != 0) return R.err(202, "等待候选监听清理确认");
        var op = intents.operation(current.getId());
        boolean checkAgain = !restoring && (current.getNftTargetFamily()!=null ||
                Objects.toString(current.getTargetHealthConfig(),"").contains("udpTargets"));
        if (op == null || !op.token().equals(token) || !op.switchesEngine()
                || !intents.advanceSwitch(current, op, checkAgain ? ForwardIntentService.RESTORE_NFT : "deploy"))
            return R.err(202, "等待操作确认");
        if (restoring) return failure;
        if (switches != null) switches.stage("forward", current.getId(), "RESTORING_NFT");
        // The previous listener is gone. The worker resumes this durable
        // operation outside the failed GOST request, with a new DNS check.
        if (checkAgain) return R.err(202, "GOST 部署失败，正在重新核实原域名转发");
        Tunnel old = validateTunnel(current.getTunnelId());
        UserTunnel grant = getUserTunnel(current.getUserId(), current.getTunnelId());
        if (old == null || !intents.canRestore(current, old, grant, token)) return failure;
        current.setStatus(1);
        NodeInfo nodes = getRequiredNodes(old);
        if (nodes.isHasError() || !mayRecover(current, current)) return failure;
        return finishNftRollback(current, old, grant, nodes, token, failure);
    }

    private R finishNftRollback(Forward current, Tunnel old, UserTunnel grant, NodeInfo nodes, String token, R failure) {
        R rolled = engineDeploymentService.deployOrdinaryForward(current, old, nodes.getInNode(), "restore");
        if (rolled.getCode() == 202) return rolled;
        if (rolled.getCode() == 0 && intents.finish(current, old, grant, token, () ->
                update(new UpdateWrapper<Forward>().eq("id", current.getId()).eq("status", -3)
                        .eq("desired_rev",current.getDesiredRev()).set("status", 1))))
            return R.err("GOST 部署失败，已恢复 nftables：" + failure.getMsg());
        return failure;
    }

    private R createGostServices(Forward forward, Tunnel tunnel, Integer limiter, NodeInfo nodeInfo, UserTunnel userTunnel) {
        String serviceName = buildServiceName(forward.getId(), forward.getUserId(), userTunnel);

        // 隧道转发需要创建链和远程服务
        if (tunnel.getType() == TUNNEL_TYPE_TUNNEL_FORWARD) {
            R chainResult = createChainService(nodeInfo.getInNode(), serviceName, tunnel.getOutIp(), forward.getOutPort(), tunnel.getProtocol(), tunnel.getInterfaceName());
            if (chainResult.getCode() != 0) {
                GostUtil.DeleteChains(nodeInfo.getInNode().getId(), serviceName);
                return chainResult;
            }

            R remoteResult = createRemoteService(nodeInfo.getOutNode(), serviceName, forward, tunnel.getProtocol(), forward.getInterfaceName());
            if (remoteResult.getCode() != 0) {
                GostUtil.DeleteChains(nodeInfo.getInNode().getId(), serviceName);
                GostUtil.DeleteRemoteService(nodeInfo.getOutNode().getId(), serviceName);
                return remoteResult;
            }
        }

        String interfaceName = null;
        // 创建主服务
        if (tunnel.getType() != TUNNEL_TYPE_TUNNEL_FORWARD) { // 不是隧道转发服务才会存在网络接口
            interfaceName = forward.getInterfaceName();
        }


        R serviceResult = createMainService(nodeInfo.getInNode(), serviceName, forward, limiter, tunnel.getType(), tunnel, forward.getStrategy(), interfaceName);
        if (serviceResult.getCode() != 0) {
            GostUtil.DeleteChains(nodeInfo.getInNode().getId(), serviceName);
            if (nodeInfo.getOutNode() != null) {
                GostUtil.DeleteRemoteService(nodeInfo.getOutNode().getId(), serviceName);
            }
            return serviceResult;
        }
        return R.ok();
    }

    /**
     * 更新Gost服务
     */
    private R updateGostServices(Forward forward, Tunnel tunnel, Integer limiter, NodeInfo nodeInfo, UserTunnel userTunnel) {
        String serviceName = buildServiceName(forward.getId(), forward.getUserId(), userTunnel);

        // 隧道转发需要更新链和远程服务
        if (tunnel.getType() == TUNNEL_TYPE_TUNNEL_FORWARD) {
            R chainResult = updateChainService(nodeInfo.getInNode(), serviceName, tunnel.getOutIp(), forward.getOutPort(), tunnel.getProtocol(), tunnel.getInterfaceName());
            if (chainResult.getCode() != 0) {
                updateForwardStatusToError(forward);
                return chainResult;
            }

            R remoteResult = updateRemoteService(nodeInfo.getOutNode(), serviceName, forward, tunnel.getProtocol(), forward.getInterfaceName());
            if (remoteResult.getCode() != 0) {
                updateForwardStatusToError(forward);
                return remoteResult;
            }
        }
        String interfaceName = null;
        // 创建主服务
        if (tunnel.getType() != TUNNEL_TYPE_TUNNEL_FORWARD) { // 不是隧道转发服务才会存在网络接口
            interfaceName = forward.getInterfaceName();
        }
        // 更新主服务
        R serviceResult = updateMainService(nodeInfo.getInNode(), serviceName, forward, limiter, tunnel.getType(), tunnel, forward.getStrategy(), interfaceName);
        if (serviceResult.getCode() != 0) {
            updateForwardStatusToError(forward);
            return serviceResult;
        }

        return R.ok();
    }

    /**
     * 隧道变化时更新Gost服务：先删除原配置，再创建新配置
     */
    private R updateGostServicesWithTunnelChange(Forward existForward, Forward updatedForward, Tunnel newTunnel, Integer limiter, NodeInfo nodeInfo, UserTunnel userTunnel) {
        // 1. 获取原隧道信息
        Tunnel oldTunnel = tunnelService.getById(existForward.getTunnelId());
        if (oldTunnel == null) {
            return R.err("原隧道不存在，无法删除旧配置");
        }

        // 2. 删除原有的Gost服务配置
        R deleteResult = deleteOldGostServices(existForward, oldTunnel);
        if (deleteResult.getCode() != 0) {
            return deleteResult;
        }

        // 3. 创建新的Gost服务配置
        R createResult = createGostServices(updatedForward, newTunnel, limiter, nodeInfo, userTunnel);
        if (createResult.getCode() != 0) {
            updateForwardStatusToError(updatedForward);
            return R.err("创建新隧道配置失败: " + createResult.getMsg());
        }

        return R.ok();
    }

    /**
     * 删除原有的Gost服务（隧道变化时专用）
     */
    private R deleteOldGostServices(Forward forward, Tunnel oldTunnel) {
        return deleteOldGostServices(forward, oldTunnel, false);
    }

    private R deleteOldGostServices(Forward forward, Tunnel oldTunnel, boolean udpHandoff) {
        // 获取原隧道的用户隧道关系
        UserTunnel oldUserTunnel = getUserTunnel(forward.getUserId(), oldTunnel.getId().intValue());
        String serviceName = buildServiceName(forward.getId(), forward.getUserId(), oldUserTunnel);

        // 获取原隧道的节点信息
        NodeInfo oldNodeInfo = getRequiredNodes(oldTunnel);
        boolean requireProbeCleanup = mayBeRunningHealthChecks(forward);
        if (oldNodeInfo.isHasError()) return R.err(oldNodeInfo.getErrorMessage());

        // 删除主服务（使用原隧道的入口节点）
        if (!oldNodeInfo.isHasError() && oldNodeInfo.getInNode() != null) {
            GostDto serviceResult = udpHandoff
                    ? GostUtil.DeleteService(oldNodeInfo.getInNode().getId(), serviceName, true)
                    : GostUtil.DeleteService(oldNodeInfo.getInNode().getId(), serviceName);
            if (!isGostOperationSuccess(serviceResult)) {
                if (!confirmedMissing(serviceResult)) {
                    if (switches != null && (serviceResult == null || serviceResult.isUnconfirmed()))
                        switches.missingReply("forward", forward.getId(), oldTunnel.getInNodeId(), serviceResult);
                    return R.err("原入口服务未能删除：" + (serviceResult == null ? "节点无响应" : serviceResult.getMsg()));
                }
                log.info("删除主服务失败: {}", serviceResult.getMsg());
            }
        }

        // 如果原隧道是隧道转发类型，需要删除链和远程服务
        if (oldTunnel.getType() == TUNNEL_TYPE_TUNNEL_FORWARD) {
            // 删除链服务
            if (!oldNodeInfo.isHasError() && oldNodeInfo.getInNode() != null) {
                GostDto chainResult = GostUtil.DeleteChains(oldNodeInfo.getInNode().getId(), serviceName);
                if (!isGostOperationSuccess(chainResult)) {
                    log.info("删除链服务失败: {}", chainResult.getMsg());
                }
            }

            // 删除远程服务（即使节点信息获取失败，也要尝试删除）
            Node outNode = null;
            if (!oldNodeInfo.isHasError()) {
                outNode = oldNodeInfo.getOutNode();
            } else {
                // 即使获取节点信息失败，也尝试直接获取出口节点来删除远程服务
                outNode = nodeService.getNodeById(oldTunnel.getOutNodeId());
            }

            if (outNode != null) {
                GostDto remoteResult = GostUtil.DeleteRemoteService(outNode.getId(), serviceName);
                if (!isGostOperationSuccess(remoteResult)) {
                    if (!confirmedMissing(remoteResult)) return R.err("原出口服务未能删除：" + remoteResult.getMsg());
                    log.info("删除远程服务失败: {}", remoteResult.getMsg());
                }
            }
        }

        return R.ok();
    }

    /**
     * 删除Gost服务
     */
    /**
     * 创建链服务
     */
    private R createChainService(Node inNode, String serviceName, String outIp, Integer outPort, String protocol, String interfaceName) {
        String remoteAddr = outIp + ":" + outPort;
        if (outIp.contains(":")) {
            remoteAddr = "[" + outIp + "]:" + outPort;
        }
        GostDto result = GostUtil.AddChains(inNode.getId(), serviceName, remoteAddr, protocol, interfaceName);
        return isGostOperationSuccess(result) ? R.ok() : R.err(result.getMsg());
    }

    /**
     * 创建远程服务
     */
    private R createRemoteService(Node outNode, String serviceName, Forward forward, String protocol, String interfaceName) {
        GostDto result = GostUtil.AddRemoteService(outNode.getId(), serviceName, forward.getOutPort(), forward.getRemoteAddr(),
                protocol, forward.getStrategy(), interfaceName, forward.getTargetHealthConfig());
        return isGostOperationSuccess(result) ? R.ok() : R.err(result.getMsg());
    }

    /**
     * 创建主服务
     */
    private R createMainService(Node inNode, String serviceName, Forward forward, Integer limiter, Integer tunnelType, Tunnel tunnel, String strategy, String interfaceName) {
        GostDto result = GostUtil.AddService(inNode.getId(), serviceName, forward.getInPort(), limiter, forward.getRemoteAddr(),
                tunnelType, tunnel, strategy, interfaceName, forward.getTargetHealthConfig());
        if (result == null || result.isUnconfirmed() || "TIMEOUT".equals(result.getTransportStatus())
                || "IN_FLIGHT_DISCONNECT".equals(result.getTransportStatus()))
            return R.err(202, "GOST 监听回执未确认");
        return isGostOperationSuccess(result) ? R.ok() : R.err(result.getMsg());
    }

    /**
     * 更新链服务
     */
    private R updateChainService(Node inNode, String serviceName, String outIp, Integer outPort, String protocol, String interfaceName) {
        // 创建新链
        String remoteAddr = outIp + ":" + outPort;
        if (outIp.contains(":")) {
            remoteAddr = "[" + outIp + "]:" + outPort;
        }
        GostDto createResult = GostUtil.UpdateChains(inNode.getId(), serviceName, remoteAddr, protocol, interfaceName);
        if ((confirmedMissing(createResult) || Objects.toString(createResult.getMsg(),"").contains(GOST_NOT_FOUND_MSG))) {
            createResult = GostUtil.AddChains(inNode.getId(), serviceName, remoteAddr, protocol, interfaceName);
        }
        return isGostOperationSuccess(createResult) ? R.ok() : R.err(createResult.getMsg());
    }

    /**
     * 更新远程服务
     */
    private R updateRemoteService(Node outNode, String serviceName, Forward forward, String protocol, String interfaceName) {
        // 创建新远程服务
        GostDto createResult = GostUtil.UpdateRemoteService(outNode.getId(), serviceName, forward.getOutPort(), forward.getRemoteAddr(),
                protocol, forward.getStrategy(), interfaceName, forward.getTargetHealthConfig());
        if ((confirmedMissing(createResult) || Objects.toString(createResult.getMsg(),"").contains(GOST_NOT_FOUND_MSG))) {
            createResult = GostUtil.AddRemoteService(outNode.getId(), serviceName, forward.getOutPort(), forward.getRemoteAddr(),
                    protocol, forward.getStrategy(), interfaceName, forward.getTargetHealthConfig());
        }
        return isGostOperationSuccess(createResult) ? R.ok() : R.err(createResult.getMsg());
    }

    /**
     * 更新主服务
     */
    private R updateMainService(Node inNode, String serviceName, Forward forward, Integer limiter, Integer tunnelType, Tunnel tunnel, String strategy, String interfaceName) {
        GostDto result = GostUtil.UpdateService(inNode.getId(), serviceName, forward.getInPort(), limiter, forward.getRemoteAddr(),
                tunnelType, tunnel, strategy, interfaceName, forward.getTargetHealthConfig());

        if (Objects.equals(result.getCode(),422)) return R.err(422,result.getMsg());
        if ((confirmedMissing(result) || Objects.toString(result.getMsg(),"").contains(GOST_NOT_FOUND_MSG))) {
            result = GostUtil.AddService(inNode.getId(), serviceName, forward.getInPort(), limiter, forward.getRemoteAddr(),
                    tunnelType, tunnel, strategy, interfaceName, forward.getTargetHealthConfig());
        }

        return isGostOperationSuccess(result) ? R.ok() : R.err(result.getMsg());
    }

    /**
     * 更新转发状态为错误
     */
    private void updateForwardStatusToError(Forward forward) {
        update(new com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<Forward>().eq("id", forward.getId())
                .in("status", 0,1,-1).set("status", FORWARD_STATUS_ERROR));
    }

    /**
     * 获取用户隧道关系
     */
    private UserTunnel getUserTunnel(Integer userId, Integer tunnelId) {
        return userTunnelService.getOne(new QueryWrapper<UserTunnel>()
                .eq("user_id", userId)
                .eq("tunnel_id", tunnelId));
    }

    /**
     * 检查隧道是否发生变化
     */
    private boolean isTunnelChanged(Forward existForward, ForwardUpdateDto updateDto) {
        return !existForward.getTunnelId().equals(updateDto.getTunnelId());
    }

    /**
     * 检查Gost操作是否成功
     */
    private String upgradeHint(long node,boolean pause){
        return !pause && !WebSocketServer.supportsProbe(node,"pauseReceipts")?"，旧节点未能逐项确认，请升级后重试":"";
    }
    private void addEndpoints(java.util.Set<Long> nodes,Tunnel tunnel){
        if(tunnel==null)return;
        nodes.add(tunnel.getInNodeId());
        if(Objects.equals(tunnel.getType(),TUNNEL_TYPE_TUNNEL_FORWARD))nodes.add(tunnel.getOutNodeId());
    }
    private String nodeLabel(long nodeId) {
        return DisplayNames.node(nodeService.getById(nodeId));
    }

    private String preflight(Tunnel oldTunnel,Tunnel destination,boolean edit){
        return preflight(oldTunnel, destination, edit, null);
    }

    private String preflight(Tunnel oldTunnel,Tunnel destination,boolean edit,Long pendingId){
        var nodes=new java.util.LinkedHashSet<Long>();
        var deploying=new java.util.LinkedHashSet<Long>();
        addEndpoints(nodes,oldTunnel);
        addEndpoints(deploying,destination);
        nodes.addAll(deploying);
        for(long node:nodes){
            if (!WebSocketServer.online(node)) {
                if (pendingId != null && switches != null) switches.waiting("forward", pendingId, node, "OFFLINE");
                return nodeLabel(node) + "离线，请重连后重试";
            }
            if(deploying.contains(node) && intents.blocksDeployment(node))return nodeLabel(node) + "有待清理资源，请等待确认；旧节点长期未确认时请升级该节点";
            if(edit && !WebSocketServer.supportsProbe(node,"pauseReceipts"))return "请先升级" + nodeLabel(node) + "，以支持逐项确认和取消后的恢复";
        }
        return null;
    }

    private boolean confirmedMissing(GostDto response){
        return response!=null && Objects.equals(response.getCode(),404);
    }

    private boolean isGostOperationSuccess(GostDto gostResult) {
        return gostResult != null && Objects.equals(gostResult.getCode(), 0) && Objects.equals(gostResult.getMsg(), GOST_SUCCESS_MSG);
    }


    /**
     * 检查指定的入口端口是否可用（可排除指定的转发ID）
     */
    private boolean isInPortAvailable(Tunnel tunnel, Integer port, Long excludeForwardId) {
        // 获取入口节点信息
        Node inNode = nodeService.getNodeById(tunnel.getInNodeId());
        if (inNode == null) {
            return false;
        }

        // 检查端口是否在节点允许的范围内
        if (port < inNode.getPortSta() || port > inNode.getPortEnd()) {
            return false;
        }

        // 获取该节点上所有已被占用的端口（包括作为入口和出口使用的端口）
        Set<Integer> usedPorts = getAllUsedPortsOnNode(tunnel.getInNodeId(), excludeForwardId);

        // 检查端口是否已被占用（在节点级别检查，考虑入口和出口端口）
        return !usedPorts.contains(port);
    }

    /**
     * 为隧道分配一个可用的入口端口（可排除指定的转发ID）
     */
    private Integer allocateInPort(Tunnel tunnel, Long excludeForwardId) {
        return allocatePortForNode(tunnel.getInNodeId(), excludeForwardId);
    }

    /**
     * 为隧道分配一个可用的出口端口（可排除指定的转发ID）
     */
    private Integer allocateOutPort(Tunnel tunnel, Long excludeForwardId) {
        return allocatePortForNode(tunnel.getOutNodeId(), excludeForwardId);
    }

    /**
     * 为指定节点分配一个可用端口（通用方法）
     *
     * @param nodeId           节点ID
     * @param excludeForwardId 要排除的转发ID
     * @return 可用端口号，如果没有可用端口则返回null
     */
    private Integer allocatePortForNode(Long nodeId, Long excludeForwardId) {
        return allocatePortForNode(nodeId, excludeForwardId, Collections.emptySet());
    }

    private Integer allocatePortForNode(Long nodeId, Long excludeForwardId, Set<Integer> additionallyReserved) {
        // 获取节点信息
        Node node = nodeService.getNodeById(nodeId);
        if (node == null) {
            return null;
        }

        // 获取该节点上所有已被占用的端口（包括作为入口和出口使用的端口）
        Set<Integer> usedPorts = new HashSet<>(getAllUsedPortsOnNode(nodeId, excludeForwardId));
        usedPorts.addAll(additionallyReserved);

        // 在节点端口范围内寻找未使用的端口
        for (int port = node.getPortSta(); port <= node.getPortEnd(); port++) {
            if (!usedPorts.contains(port)) {
                return port;
            }
        }
        return null;
    }

    /**
     * 获取指定节点上所有已被占用的端口（包括入口和出口端口）
     *
     * @param nodeId           节点ID
     * @param excludeForwardId 要排除的转发ID
     * @return 已占用的端口集合
     */
    private Set<Integer> getAllUsedPortsOnNode(Long nodeId, Long excludeForwardId) {
        return portUsageService.collectUsedPorts(excludeForwardId, null).getOrDefault(nodeId, Collections.emptySet());
    }


    /**
     * 构建服务名称，优化后减少重复查询
     */
    private String buildServiceName(Long forwardId, Integer userId, UserTunnel userTunnel) {
        int userTunnelId = (userTunnel != null) ? userTunnel.getId() : 0;
        return forwardId + "_" + userId + "_" + userTunnelId;
    }


    public void updateForwardA(Forward forward) {
        Tunnel tunnel = validateTunnel(forward.getTunnelId());
        if (tunnel == null) {
            return;
        }
        UserTunnel userTunnel = getUserTunnel(forward.getUserId(), tunnel.getId().intValue());
        NodeInfo nodeInfo = getRequiredNodes(tunnel);
        if (nodeInfo.isHasError()) {
            return;
        }
        Integer limiter;
        if (userTunnel == null) {
            limiter = null;
        } else {
            limiter = userTunnel.getSpeedId();
        }
        updateGostServices(forward, tunnel, limiter, nodeInfo, userTunnel);
    }


    // ========== 内部数据类 ==========

    /**
     * 用户信息封装类
     */
    @Data
    private static class UserInfo {
        private final Integer userId;
        private final Integer roleId;
        private final String userName;
    }

    /**
     * 用户权限检查结果
     */
    @Data
    private static class UserPermissionResult {
        private final boolean hasError;
        private final String errorMessage;
        private final Integer limiter;
        private final UserTunnel userTunnel;

        private UserPermissionResult(boolean hasError, String errorMessage, Integer limiter, UserTunnel userTunnel) {
            this.hasError = hasError;
            this.errorMessage = errorMessage;
            this.limiter = limiter;
            this.userTunnel = userTunnel;
        }

        public static UserPermissionResult success(Integer limiter, UserTunnel userTunnel) {
            return new UserPermissionResult(false, null, limiter, userTunnel);
        }

        public static UserPermissionResult error(String errorMessage) {
            return new UserPermissionResult(true, errorMessage, null, null);
        }
    }

    /**
     * 端口分配结果
     */
    @Data
    private static class PortAllocation {
        private final boolean hasError;
        private final String errorMessage;
        private final Integer inPort;
        private final Integer outPort;

        private PortAllocation(boolean hasError, String errorMessage, Integer inPort, Integer outPort) {
            this.hasError = hasError;
            this.errorMessage = errorMessage;
            this.inPort = inPort;
            this.outPort = outPort;
        }

        public static PortAllocation success(Integer inPort, Integer outPort) {
            return new PortAllocation(false, null, inPort, outPort);
        }

        public static PortAllocation error(String errorMessage) {
            return new PortAllocation(true, errorMessage, null, null);
        }
    }

    /**
     * 节点信息封装类
     */
    @Data
    private static class NodeInfo {
        private final boolean hasError;
        private final String errorMessage;
        private final Node inNode;
        private final Node outNode;

        private NodeInfo(boolean hasError, String errorMessage, Node inNode, Node outNode) {
            this.hasError = hasError;
            this.errorMessage = errorMessage;
            this.inNode = inNode;
            this.outNode = outNode;
        }

        public static NodeInfo success(Node inNode, Node outNode) {
            return new NodeInfo(false, null, inNode, outNode);
        }

        public static NodeInfo error(String errorMessage) {
            return new NodeInfo(true, errorMessage, null, null);
        }
    }

    /**
     * 诊断结果数据类
     */
    @Data
    public static class DiagnosisResult {
        private Long nodeId;
        private String nodeName;
        private String targetIp;
        private Integer targetPort;
        private String description;
        private boolean success;
        private String message;
        private double averageTime;
        private double packetLoss;
        private Double latencyMs;
        private long timestamp;
    }
}
