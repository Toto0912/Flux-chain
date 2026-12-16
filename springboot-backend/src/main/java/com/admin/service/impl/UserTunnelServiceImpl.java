package com.admin.service.impl;

import com.admin.common.dto.UserTunnelDto;
import com.admin.common.dto.UserTunnelQueryDto;
import com.admin.common.dto.UserTunnelUpdateDto;
import com.admin.common.dto.UserTunnelWithDetailDto;
import com.admin.common.lang.R;
import com.admin.entity.UserTunnel;
import com.admin.mapper.TunnelMapper;
import com.admin.mapper.UserTunnelMapper;
import com.admin.service.TunnelService;
import com.admin.service.UserTunnelService;
import com.admin.service.ForwardService;
import com.admin.service.NodeService;
import com.admin.common.utils.GostUtil;
import com.admin.entity.Forward;
import com.admin.entity.Tunnel;
import com.admin.entity.Node;
import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import org.springframework.beans.BeanUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Lazy;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.util.List;
import java.util.Map;

/**
 * <p>
 * 用户隧道权限服务实现类
 * 提供用户隧道权限的分配、查询、更新和删除功能
 * 支持流量限制、数量限制、过期时间和限速规则的管理
 * </p>
 *
 * @author QAQ
 * @since 2025-06-03
 */
@Service
public class UserTunnelServiceImpl extends ServiceImpl<UserTunnelMapper, UserTunnel> implements UserTunnelService {

    // ========== 常量定义 ==========
    
    /** 成功响应消息 */
    private static final String SUCCESS_ASSIGN_MSG = "用户隧道权限分配成功";
    private static final String SUCCESS_REMOVE_MSG = "用户隧道权限删除成功";
    private static final String SUCCESS_UPDATE_FLOW_MSG = "用户隧道流量限制更新成功";
    private static final String SUCCESS_UPDATE_MSG = "用户隧道权限更新成功";
    
    /** 错误响应消息 */
    private static final String ERROR_ASSIGN_FAILED = "用户隧道权限分配失败";
    private static final String ERROR_PERMISSION_EXISTS = "该用户已拥有此隧道权限";
    private static final String ERROR_PERMISSION_NOT_FOUND = "未找到对应的用户隧道权限记录";
    private static final String ERROR_USER_TUNNEL_NOT_EXISTS = "用户隧道权限不存在";
    private static final String ERROR_NOT_EXISTS = "不存在";
    private static final String ERROR_UPDATE_FAILED = "用户隧道权限更新失败";

    // ========== 依赖注入 ==========
    
    @Autowired
    @Lazy
    private ForwardService forwardService;
    
    @Autowired
    @Lazy
    private TunnelService tunnelService;
    
    @Autowired
    private NodeService nodeService;

    @Resource private com.admin.mapper.SpeedLimitMapper speedLimits;
    private static final long SYNC_BUDGET_NANOS = java.util.concurrent.TimeUnit.SECONDS.toNanos(12);

    @org.springframework.context.annotation.Lazy @javax.annotation.Resource private com.admin.service.QuotaPauseService limitChanges;

    private boolean validSpeed(Integer id, Integer tunnelId) {
        return id == null || speedLimits.forTunnel(id, tunnelId) != null;
    }

    @javax.annotation.Resource private com.admin.telegram.TelegramReminderPlans reminders;

    // ========== 公共接口实现 ==========

    /**
     * 分配用户隧道权限
     * 检查权限是否已存在，避免重复分配
     * 
     * @param userTunnelDto 用户隧道权限分配数据传输对象
     * @return 分配结果响应
     */
    @Override
    @com.admin.common.annotation.SerializeNodePorts
    @org.springframework.transaction.annotation.Transactional
    public R assignUserTunnel(UserTunnelDto userTunnelDto) {
        if(tunnelService.getById(userTunnelDto.getTunnelId())==null || !intents.ownerExists(userTunnelDto.getUserId()))return R.err("账号或隧道不存在");
        if (!validSpeed(userTunnelDto.getSpeedId(), userTunnelDto.getTunnelId())) return R.err("限速不存在或不属于此隧道，请更换或清除");
        intents.lockOwner(userTunnelDto.getUserId());
        // 1. 检查权限是否已存在
        if (isUserTunnelPermissionExists(userTunnelDto.getUserId(), userTunnelDto.getTunnelId())) {
            return R.err(ERROR_PERMISSION_EXISTS);
        }
        
        // 2. 创建用户隧道权限实体并保存
        UserTunnel userTunnel = buildUserTunnelEntity(userTunnelDto);
        userTunnel.setAllowNftNetworkAccounting(Boolean.TRUE.equals(userTunnelDto.getAllowNftNetworkAccounting()));
        // 设置默认状态为启用
        userTunnel.setStatus(1);
        boolean success = this.save(userTunnel);
        
        if (success) {
            reminders.reconcile(userTunnel.getUserId(),true,userTunnel.getId());
            return R.ok(SUCCESS_ASSIGN_MSG);
        }
        
        return R.err(ERROR_ASSIGN_FAILED);
    }

    /**
     * 获取用户隧道权限列表
     * 通过连表查询获取用户隧道权限及隧道详细信息
     * 
     * @param queryDto 用户隧道权限查询数据传输对象
     * @return 用户隧道权限详情列表响应
     */
    @Override
    public R getUserTunnelList(UserTunnelQueryDto queryDto) {
        List<UserTunnelWithDetailDto> userTunnelDetails = getUserTunnelDetailsFromDatabase(queryDto.getUserId());
        return R.ok(userTunnelDetails);
    }

    /**
     * 删除用户隧道权限
     * 
     * @param id 用户隧道权限ID
     * @return 删除结果响应
     */
    @Override
    @com.admin.common.annotation.SerializeNodePorts
    @org.springframework.transaction.annotation.Transactional
    public R removeUserTunnel(Integer id) {
        // 1. 获取用户隧道权限信息
        UserTunnel userTunnel = this.getById(id);
        if (userTunnel == null) {
            return R.err(ERROR_PERMISSION_NOT_FOUND);
        }
        
        // 2. 删除该用户在该隧道下的所有转发
        intents.lockOwner(userTunnel.getUserId());
        intents.cancelTargetGrant(userTunnel.getUserId(), userTunnel.getTunnelId());
        removeUserTunnelForwards(userTunnel.getUserId(), userTunnel.getTunnelId());

        
        // 4. 删除用户隧道权限记录
        reminders.suspend(userTunnel.getUserId(),id.longValue(),true);
        boolean success = this.removeById(id);
        return success ? R.ok(SUCCESS_REMOVE_MSG) : R.err(ERROR_PERMISSION_NOT_FOUND);
    }


    /**
     * 更新用户隧道权限
     * 支持更新流量限制、数量限制、流量重置时间、过期时间和限速规则
     * 
     * @param updateDto 用户隧道权限更新数据传输对象
     * @return 更新结果响应
     */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.admin.service.nft.EngineEligibilityService engineEligibilityService;

    @Override
    @com.admin.common.annotation.SerializeNodePorts(boundedWait = true)
    public R updateUserTunnel(UserTunnelUpdateDto dto) {
        UserTunnel grant = getById(dto.getId());
        if (grant == null) return R.err(ERROR_USER_TUNNEL_NOT_EXISTS);
        if (!validSpeed(dto.getSpeedId(), grant.getTunnelId())) return R.err("限速不存在或不属于此隧道，请更换或清除");
        if (engineEligibilityService != null) {
            String conflict = engineEligibilityService.checkUserTunnelMutationConflicts(grant, dto);
            if (conflict != null) return R.err(conflict);
        }
        boolean saved = limitChanges.saveLimits(grant.getUserId(), grant.getTunnelId(), grant.getId(), dto.getFlowResetTime(), () -> update(new UpdateWrapper<UserTunnel>().eq("id", dto.getId())
                .set("flow", dto.getFlow()).set("num", dto.getNum())
                .set(dto.getFlowResetTime() != null, "flow_reset_time", dto.getFlowResetTime())
                .set(dto.getExpTime() != null, "exp_time", dto.getExpTime())
                .set(dto.getStatus() != null, "status", dto.getStatus())
                .set(dto.getAllowNftNetworkAccounting() != null, "allow_nft_network_accounting", dto.getAllowNftNetworkAccounting())
                .set("speed_id", dto.getSpeedId())));
        if (!saved) return R.err(ERROR_UPDATE_FAILED);
        boolean sameConfig = java.util.Objects.equals(grant.getFlow(), dto.getFlow())
                && java.util.Objects.equals(grant.getNum(), dto.getNum())
                && java.util.Objects.equals(grant.getFlowResetTime(), dto.getFlowResetTime())
                && java.util.Objects.equals(grant.getExpTime(), dto.getExpTime())
                && java.util.Objects.equals(grant.getStatus(), dto.getStatus())
                && (dto.getAllowNftNetworkAccounting()==null || java.util.Objects.equals(grant.getAllowNftNetworkAccounting(),dto.getAllowNftNetworkAccounting()));
        if (java.util.Objects.equals(grant.getSpeedId(), dto.getSpeedId()) && !sameConfig) return R.ok(SUCCESS_UPDATE_MSG);
        grant.setSpeedId(dto.getSpeedId());
        return syncGrantSpeed(grant, null);
    }

    @Override
    @com.admin.common.annotation.SerializeNodePorts(boundedWait = true)
    public R retryGrantSpeed(int id, List<Long> ruleIds) {
        UserTunnel grant = getById(id);
        if (grant == null) return R.err(ERROR_USER_TUNNEL_NOT_EXISTS);
        if (!validSpeed(grant.getSpeedId(), grant.getTunnelId())) return R.err("已保存的限速已失效，请更换或清除");
        return syncGrantSpeed(grant, ruleIds);
    }

    // ========== 私有辅助方法 ==========

    /**
     * 检查用户隧道权限是否已存在
     * 
     * @param userId 用户ID
     * @param tunnelId 隧道ID
     * @return 权限是否已存在
     */
    private boolean isUserTunnelPermissionExists(Integer userId, Integer tunnelId) {
        QueryWrapper<UserTunnel> queryWrapper = new QueryWrapper<>();
        queryWrapper.eq("user_id", userId).eq("tunnel_id", tunnelId);
        UserTunnel existingUserTunnel = this.getOne(queryWrapper);
        return existingUserTunnel != null;
    }

    /**
     * 构建用户隧道权限实体对象
     * 
     * @param userTunnelDto 用户隧道权限DTO
     * @return 构建完成的用户隧道权限对象
     */
    private UserTunnel buildUserTunnelEntity(UserTunnelDto userTunnelDto) {
        UserTunnel userTunnel = new UserTunnel();
        BeanUtils.copyProperties(userTunnelDto, userTunnel);
        return userTunnel;
    }

    /**
     * 从数据库获取用户隧道权限详情
     * 
     * @param userId 用户ID
     * @return 用户隧道权限详情列表
     */
    private List<UserTunnelWithDetailDto> getUserTunnelDetailsFromDatabase(Integer userId) {
        return this.baseMapper.getUserTunnelWithDetails(userId);
    }

    /**
     * 删除用户在指定隧道下的所有转发
     * 
     * @param userId 用户ID
     * @param tunnelId 隧道ID
     */
    private void removeUserTunnelForwards(Integer userId, Integer tunnelId) {
        // 查询该用户在该隧道下的所有转发
        QueryWrapper<Forward> queryWrapper = new QueryWrapper<>();
        queryWrapper.eq("user_id", userId).eq("tunnel_id", tunnelId);

        List<Forward> userTunnelForwards = forwardService.list(queryWrapper);

        for(Forward rule:userTunnelForwards) intents.detachForOwnerDeletion(rule);
    }
    @javax.annotation.Resource private com.admin.service.ForwardIntentService intents;

    /**
     * 删除转发服务（按创建的反向顺序删除：主服务 -> 远端服务 -> 转发链）
     * 
     * @param forward 转发对象
     * @param userId 用户ID
     * @param userTunnelId 用户隧道ID
     */
    private void stopForwardService(Forward forward, Integer userId, Integer userTunnelId) {
        try {
            Tunnel tunnel = tunnelService.getById(forward.getTunnelId());
            if (tunnel == null) {
                return;
            }

            Node inNode = nodeService.getById(tunnel.getInNodeId());
            Node outNode = nodeService.getById(tunnel.getOutNodeId());
            
            String serviceName = buildServiceName(forward.getId(), Long.valueOf(userId), userTunnelId);
            
            // 1. 先删除主服务
            if (inNode != null) {
                try {
                    GostUtil.DeleteService(inNode.getId(), serviceName);
                } catch (Exception e) {
                    // 主服务删除失败，记录但继续
                }
            }
            
            // 2. 如果是隧道转发，删除远端服务
            if (tunnel.getType() == 1 && outNode != null && !outNode.getId().equals(inNode != null ? inNode.getId() : null)) {
                try {
                    GostUtil.DeleteRemoteService(outNode.getId(), serviceName);
                } catch (Exception e) {
                    // 远端服务删除失败，记录但继续
                }
            }
            
            // 3. 如果是隧道转发，最后删除转发链
            if (tunnel.getType() == 1 && inNode != null) {
                try {
                    GostUtil.DeleteChains(inNode.getId(), serviceName);
                } catch (Exception e) {
                    // 转发链删除失败，记录但继续
                }
            }
            
        } catch (Exception e) {
            // 服务删除失败，记录错误
            throw new RuntimeException("删除转发服务失败，转发ID：" + forward.getId() + "，错误：" + e.getMessage(), e);
        }
    }
    
    /**
     * 构建服务名称
     * 
     * @param forwardId 转发ID
     * @param userId 用户ID
     * @param userTunnelId 用户隧道ID
     * @return 服务名称
     */
    private String buildServiceName(Long forwardId, Long userId, Integer userTunnelId) {
        return forwardId + "_" + userId + "_" + userTunnelId;
    }


    /**
     * 检查用户隧道是否启用且有到期时间
     * 
     * @param userTunnel 用户隧道对象
     * @return 是否启用且有到期时间
     */
    private boolean isEnabledAndHasExpTime(UserTunnel userTunnel) {
        return userTunnel.getStatus() != null && userTunnel.getStatus() == 1 
                && userTunnel.getExpTime() != null;
    }
    
    private R syncGrantSpeed(UserTunnel grant, List<Long> ruleIds) {
        long deadline = System.nanoTime() + SYNC_BUDGET_NANOS;
        var deferred = new java.util.ArrayList<Long>();
        Tunnel tunnel = tunnelService.getById(grant.getTunnelId());
        var synced = new java.util.ArrayList<Long>();
        var pending = new java.util.ArrayList<Long>();
        var paused = new java.util.ArrayList<Long>();
        // The scoped query enforces ownership; continuation order puts untouched rules first.
        var query = new QueryWrapper<Forward>().select("id").eq("user_id", grant.getUserId())
                .eq("tunnel_id", grant.getTunnelId()).orderByAsc("id");
        if (ruleIds != null && !ruleIds.isEmpty()) query.in("id", ruleIds);
        var allowed = new java.util.LinkedHashSet<Long>();
        if (ruleIds == null || !ruleIds.isEmpty()) forwardService.list(query).forEach(rule -> allowed.add(rule.getId()));
        var order = ruleIds == null ? allowed : new java.util.LinkedHashSet<>(ruleIds);
        for (Long id : order) {
            if (!allowed.contains(id)) continue;
            if (System.nanoTime() >= deadline) {
                deferred.add(id);
                continue;
            }
            if (!intents.claim(id)) {
                pending.add(id);
                continue;
            }
            try {
                Forward current = forwardService.getById(id);
                if (current == null || !java.util.Objects.equals(current.getTunnelId(), grant.getTunnelId())
                        || !java.util.Objects.equals(current.getUserId(), grant.getUserId())) continue;
                if ("nftables".equals(current.getEffectiveEngine())) continue;
                if (intents.operation(id) != null || tunnel == null) {
                    pending.add(id);
                } else if (java.util.Objects.equals(current.getStatus(), 0)) {
                    paused.add(id);
                } else if (java.util.Objects.equals(current.getStatus(), 1)) {
                    String name = buildServiceName(id, grant.getUserId().longValue(), grant.getId());
                    var reply = GostUtil.UpdateService(tunnel.getInNodeId(), name, current.getInPort(), grant.getSpeedId(),
                            current.getRemoteAddr(), tunnel.getType(), tunnel, current.getStrategy(),
                            tunnel.getType() == 2 ? null : current.getInterfaceName(), current.getTargetHealthConfig(), deadline);
                    if (reply != null && java.util.Objects.equals(reply.getCode(), 0) && "OK".equals(reply.getMsg())) synced.add(id);
                    else pending.add(id);
                } else {
                    pending.add(id);
                }
            } catch (RuntimeException failure) {
                pending.add(id);
            } finally {
                intents.release(id);
            }
        }
        pending.addAll(0, deferred);
        R result = R.ok(Map.of("synced", synced, "pending", pending, "paused", paused));
        if (!pending.isEmpty()) {
            result.setCode(1);
            result.setMsg("面板已保存，部分规则限速待同步");
        }
        return result;
    }
}
