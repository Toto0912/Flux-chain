package com.admin.service.impl;

import com.admin.common.utils.DisplayNames;
import cn.hutool.core.util.IdUtil;
import cn.hutool.core.util.StrUtil;
import com.admin.common.dto.ForwardChainDto;
import com.admin.common.dto.GostDto;
import com.admin.common.dto.NodeDto;
import com.admin.common.dto.NodeUpdateDto;
import com.admin.common.lang.R;
import com.admin.common.utils.WebSocketServer;
import com.admin.entity.Node;
import com.admin.service.nft.ProtocolState;
import com.admin.service.nft.ChainPlanCompiler;
import com.admin.entity.ForwardChain;
import com.admin.entity.Tunnel;
import com.admin.entity.ViteConfig;
import com.admin.mapper.NodeMapper;
import com.admin.mapper.ForwardChainMapper;
import com.admin.mapper.TunnelMapper;
import com.admin.service.NodeService;
import com.admin.service.TunnelService;
import com.admin.service.ViteConfigService;
import com.alibaba.fastjson2.JSONObject;
import com.alibaba.fastjson2.JSON;
import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import org.springframework.beans.BeanUtils;
import org.springframework.context.annotation.Lazy;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.util.List;
import java.util.Objects;
import java.util.ArrayList;

import org.springframework.beans.factory.annotation.Value;

/**
 * <p>
 * 节点服务实现类
 * 提供节点的增删改查功能，包括节点创建、更新、删除和查询操作
 * </p>
 *
 * @author QAQ
 * @since 2025-06-03
 */
@Service
public class NodeServiceImpl extends ServiceImpl<NodeMapper, Node> implements NodeService {

    // ========== 常量定义 ==========
    
    /** 节点默认状态：启用 */
    private static final int NODE_STATUS_ACTIVE = 0;
    
    /** 成功响应消息 */
    private static final String SUCCESS_CREATE_MSG = "节点创建成功";
    private static final String SUCCESS_UPDATE_MSG = "节点更新成功";
    private static final String SUCCESS_DELETE_MSG = "节点删除成功";
    
    /** 错误响应消息 */
    private static final String ERROR_CREATE_MSG = "节点创建失败";
    private static final String ERROR_UPDATE_MSG = "节点更新失败";
    private static final String ERROR_DELETE_MSG = "节点删除失败";
    private static final String ERROR_NODE_NOT_FOUND = "节点不存在";
    
    /** 隧道使用检查相关消息 */
    private static final String ERROR_IN_NODE_IN_USE = "该节点还有 %d 个隧道作为入口节点在使用，请先删除相关隧道";
    private static final String ERROR_OUT_NODE_IN_USE = "该节点还有 %d 个隧道作为出口节点在使用，请先删除相关隧道";
    
    /** 端口范围验证相关消息 */
    private static final String ERROR_PORT_STA_REQUIRED = "起始端口不能为空";
    private static final String ERROR_PORT_END_REQUIRED = "结束端口不能为空";
    private static final String ERROR_PORT_RANGE_INVALID = "端口必须在1-65535范围内";
    private static final String ERROR_PORT_ORDER_INVALID = "结束端口不能小于起始端口";

    // ========== 依赖注入 ==========
    
    @Resource
    private TunnelMapper tunnelMapper;

    @Resource
    private ForwardChainMapper forwardChainMapper;

    @Resource
    @Lazy
    private TunnelService tunnelService;

    @Resource
    ViteConfigService viteConfigService;


    // ========== 公共接口实现 ==========

    /**
     * 创建新节点
     * 
     * @param nodeDto 节点创建数据传输对象
     * @return 创建结果响应
     */
    @Override
    public R createNode(NodeDto nodeDto) {
        Node node = buildNewNode(nodeDto);
        boolean result = this.save(node);
        return result ? R.ok(SUCCESS_CREATE_MSG) : R.err(ERROR_CREATE_MSG);
    }



    /**
     * 获取所有节点列表
     * 注意：返回结果中会隐藏节点密钥信息
     * 
     * @return 包含所有节点的响应对象
     */
    @Override
    public R getAllNodes() {
        List<Node> nodeList = this.list();
        long now = System.currentTimeMillis();
        var counts=engineEligibilityService==null ? java.util.Map.<Long,Integer>of() : engineEligibilityService.activeCounts();
        nodeList.forEach(node -> {
            node.setStatus(WebSocketServer.online(node.getId()) ? 1 : 0);
            if (nftCapabilityRegistry != null) {
                var live = nftCapabilityRegistry.getFreshLive(node.getId(), WebSocketServer.activeSessionId(node.getId()));
                if (live != null) {
                    node.setNftLiveCapability(live.toViewMap(now));
                }
                node.setProtocolPending(node.getStatus() == 1 && needsProtocolSync(node, live));
            }
            if (engineEligibilityService != null) {
                node.setNftActiveCount(counts.getOrDefault(node.getId(),0));
            }
        });
        hideNodeSecrets(nodeList);
        return R.ok(nodeList);
    }

    /**
     * 更新节点信息
     * 
     * @param nodeUpdateDto 节点更新数据传输对象
     * @return 更新结果响应
     */
    @Override
    @com.admin.common.annotation.SerializeNodePorts
    public R updateNode(NodeUpdateDto nodeUpdateDto) {
        // 1. 验证节点是否存在
        Node node = this.getById(nodeUpdateDto.getId());
        if (node == null) {
            return R.err(ERROR_NODE_NOT_FOUND);
        }

        Node updateNode = buildUpdateNode(nodeUpdateDto);
        boolean addressChanged = !Objects.equals(node.getServerIp(),updateNode.getServerIp());
        boolean narrowed = updateNode.getPortSta() > node.getPortSta() || updateNode.getPortEnd() < node.getPortEnd();
        if (addressChanged || narrowed) {
            Long pending = intents.pendingForNode(node.getId());
            if (pending != null) return R.err("节点仍有待处理的" + intents.pendingRuleLabel(pending));
            if (addressChanged) {
                var rules = db.queryForList("SELECT f.name FROM forward f JOIN tunnel t ON t.id=f.tunnel_id WHERE t.type=2 AND t.out_node_id=? ORDER BY f.id", String.class, node.getId());
                if (!rules.isEmpty()) return R.err("以下转发依赖当前节点地址：" +
                        String.join("、", rules.stream().map(DisplayNames::rule).toList()));
                R chain = checkForwardChainUsage(node.getId());
                if (chain.getCode()!=0) return chain;
            }
            if (narrowed) {
                var used = portUsage.collectUsedPorts(null,null).getOrDefault(node.getId(),java.util.Set.of());
                var outside = used.stream().filter(p -> p < updateNode.getPortSta() || p > updateNode.getPortEnd()).sorted().toList();
                if (!outside.isEmpty()) return R.err("新端口范围不包含已预留端口 " + outside);
            }
        }
        int previous = ProtocolState.mask(node);
        Integer http = nodeUpdateDto.getHttp(), tls = nodeUpdateDto.getTls(), socks = nodeUpdateDto.getSocks();
        boolean supplied = http != null || tls != null || socks != null;
        int desired = ProtocolState.mask(http == null ? node.getHttp() : http, tls == null ? node.getTls() : tls,
                socks == null ? node.getSocks() : socks);
        Long id = node.getId();
        String session = WebSocketServer.activeSessionId(id);
        var live = nftCapabilityRegistry == null ? null : nftCapabilityRegistry.getFreshLive(id, session);
        // Missing fields from older panels retain the saved choice. Empty strings clear it.
        String oldLocal = Objects.toString(node.getNftLocalIp(), "");
        String oldExit = Objects.toString(node.getNftExitIp(), "");
        String local = Objects.toString(nodeUpdateDto.getNftLocalIp(), oldLocal).trim();
        String exit = Objects.toString(nodeUpdateDto.getNftExitIp(), oldExit).trim();
        boolean changeLocal = !oldLocal.equals(local) || addressChanged && !local.isEmpty();
        boolean changeExit = !oldExit.equals(exit) || addressChanged && !exit.isEmpty();
        if (changeLocal || changeExit) {
            if ("DRAINING".equals(node.getNftAdminState())) return R.err("节点排空期间不能修改转发链地址");
            if (engineDeploymentService.hasRunningNftChain(id, !changeLocal))
                return R.err(changeLocal ? "请先暂停使用该节点的 nftables 转发链，等待部署完成后再修改本机 IP"
                        : "请先暂停以该节点为出口的 nftables 转发链，等待部署完成后再修改出口源 IP");
            int family = ChainPlanCompiler.literalFamily(updateNode.getServerIp());
            var reported = live == null ? null : live.getLocalAddresses();
            try {
                if (changeLocal) {
                    updateNode.setNftLocalIp(local);
                    if (!local.isEmpty()) ChainPlanCompiler.chainLocalIp(updateNode, family, reported);
                }
                if (changeExit) {
                    updateNode.setNftExitIp(exit);
                    if (!exit.isEmpty()) ChainPlanCompiler.checkedExitIp(updateNode, family, reported);
                }
            } catch (IllegalArgumentException invalid) {
                return R.err(invalid.getMessage());
            }
        }
        boolean authorizationChanged = nodeUpdateDto.getNftEnabled() != null
                && !Objects.equals(nodeUpdateDto.getNftEnabled(), Boolean.TRUE.equals(node.getNftEnabled()));
        boolean protocolsChanged = desired != previous || (supplied && session != null && !authorizationChanged
                && !"DRAINING".equals(node.getNftAdminState()) && needsProtocolSync(node, live));
        java.util.List<Integer> families = java.util.List.of();
        if (protocolsChanged) {
            if (session == null) return R.err("节点未连接，协议设置未保存，请重试");
            if (authorizationChanged || "DRAINING".equals(node.getNftAdminState()))
                return R.err("请分开保存协议设置与 nftables 授权，迁回期间请等待迁回完成");
            families = engineEligibilityService.managedTcpFamilies(id);
            String conflict = engineEligibilityService.checkNodeMutationConflicts(id, desired, families);
            if (conflict != null) return R.err(conflict);
        }
        if (authorizationChanged) {
            boolean wantNft = Boolean.TRUE.equals(nodeUpdateDto.getNftEnabled());
            updateNode.setNftEnabled(wantNft);
            if (wantNft) {
                updateNode.setNftAdminState(live!=null && ("READY".equals(live.getState()) || "LIMITED".equals(live.getState())) ? live.getState() : "CHECKING");
            } else {
                int active = engineEligibilityService != null ? engineEligibilityService.countActiveNftBindingsOnNode(node.getId()) : 0;
                updateNode.setNftAdminState(active > 0 ? "DRAINING" : "OFF");
            }
            updateNode.setNftPolicyEpoch((node.getNftPolicyEpoch() == null ? 0L : node.getNftPolicyEpoch()) + 1L);
        }
        if (protocolsChanged) {
            updateNode.setHttp(desired & 1);
            updateNode.setTls((desired >> 1) & 1);
            updateNode.setSocks((desired >> 2) & 1);
            GostDto ack = WebSocketServer.setProtocol(id, session, protocolSnapshot(updateNode), protocolSnapshot(node),
                    families, () -> updateById(updateNode));
            if (!Objects.equals(ack.getCode(),0)) return R.err(ack.getMsg());
        } else {
            updateNode.setHttp(null); updateNode.setTls(null); updateNode.setSocks(null);
            if (!updateById(updateNode)) return R.err(ERROR_UPDATE_MSG);
        }
        if (!Objects.equals(node.getIp(),updateNode.getIp()))
            tunnelService.update(new com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<Tunnel>()
                    .eq("in_node_id",node.getId()).set("in_ip",updateNode.getIp()));
        if (addressChanged)
            tunnelService.update(new com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper<Tunnel>()
                    .eq("out_node_id",node.getId()).set("out_ip",updateNode.getServerIp()));
        if (domainRuntime != null && (addressChanged || !Objects.equals(node.getIp(),updateNode.getIp())))
            domainRuntime.ingressChanged(id);
        if (Boolean.FALSE.equals(nodeUpdateDto.getNftEnabled())
                && (Boolean.TRUE.equals(node.getNftEnabled()) || "DRAINING".equals(node.getNftAdminState()))
                && engineDeploymentService != null) {
            return engineDeploymentService.drainNodeToGost(node.getId());
        }
        return R.ok(SUCCESS_UPDATE_MSG);
    }

    /**
     * 删除节点
     * 删除前会检查是否有隧道或转发链正在使用该节点
     * 
     * @param id 节点ID
     * @return 删除结果响应
     */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.admin.service.nft.EngineEligibilityService engineEligibilityService;

    @org.springframework.context.annotation.Lazy
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.admin.service.nft.EngineDeploymentService engineDeploymentService;

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.admin.service.nft.NodeNftCapabilityRegistry nftCapabilityRegistry;

    @Override
    public R verifyNodeNft(Long id) {
        Node node = this.getById(id);
        if (node == null) return R.err(ERROR_NODE_NOT_FOUND);
        if (!WebSocketServer.online(id)) return R.err("节点当前离线，无法执行受控环境检测");
        if (!WebSocketServer.supportsProbe(id, "nftCapV1")) {
            return R.err("节点版本过旧，不支持 nftables 受控环境检测");
        }
        GostDto ack = WebSocketServer.send_msg(id, new JSONObject(), "NftVerifyCapability", "nftCapV1");
        if (ack == null || !Objects.equals(ack.getCode(), 0)) {
            return R.err(ack != null && ack.getMsg() != null ? ack.getMsg() : "受控环境检测失败");
        }
        if (ack.getData() != null && nftCapabilityRegistry != null) {
            JSONObject capJson = ack.getData() instanceof JSONObject jo ? jo : JSON.parseObject(JSON.toJSONString(ack.getData()));
            String session = ack.getSessionId();
            if (session == null || !session.equals(WebSocketServer.activeSessionId(id))
                    || !Objects.equals(capJson.getLong("nodeId"), id)
                    || !Objects.equals(capJson.getString("sessionId"), WebSocketServer.activeNftSessionId(id)))
                return R.err(409, "节点会话已变更，请重新检测");
            var snap = WebSocketServer.recordCapability(id, session, capJson, this, nftCapabilityRegistry, true);
            if (snap == null) return R.err(409, "节点会话已变更，请重新检测");
            return R.ok(snap.toViewMap(System.currentTimeMillis()));
        }
        return R.ok(ack.getData());
    }

    @Override
    public R getNodeNftImpact(Long id) {
        Node node = this.getById(id);
        if (node == null) return R.err(ERROR_NODE_NOT_FOUND);
        if (engineDeploymentService == null) {
            return R.ok(java.util.Map.of("nodeId", id, "forwardCount", 0, "chainCount", 0, "requiresDrain", false));
        }
        return R.ok(engineDeploymentService.previewNodeNftImpact(id));
    }

    @javax.annotation.Resource private org.springframework.jdbc.core.JdbcTemplate db;
    @javax.annotation.Resource private com.admin.service.NodePortUsageService portUsage;
    @javax.annotation.Resource private com.admin.service.ForwardIntentService intents;
    @org.springframework.beans.factory.annotation.Autowired(required = false) private com.admin.telegram.TelegramNodeMonitorService telegramNodeMonitorService;

    @Override
    @com.admin.common.annotation.SerializeNodePorts
    public R deleteNode(Long id) {
        // 1. 验证节点是否存在
        Node node = this.getById(id);
        if (node == null) {
            return R.err(ERROR_NODE_NOT_FOUND);
        }

        // 2. 检查节点使用情况
        R usageCheckResult = checkNodeUsage(id);
        if (usageCheckResult.getCode() != 0) {
            return usageCheckResult;
        }

        // 3. 执行删除操作
        Long pending=intents.pendingForNode(id);
        if(pending!=null)return R.err("节点仍有待处理的" + intents.pendingRuleLabel(pending) + "，请先完成同步或按端确认退役");
        boolean result = this.removeById(id);
        if (result) {
            WebSocketServer.forgetNode(id, node.getSecret());
            com.admin.controller.FlowController.forgetSecret(node.getSecret());
            if (telegramNodeMonitorService != null) {
                telegramNodeMonitorService.onNodeDeleted(id);
            }
        }
        return result ? R.ok(SUCCESS_DELETE_MSG) : R.err(ERROR_DELETE_MSG);
    }

    /**
     * 根据ID获取节点信息
     * 
     * @param id 节点ID
     * @return 节点对象
     * @throws RuntimeException 当节点不存在时抛出异常
     */
    @Override
    public Node getNodeById(Long id) {
        Node node = this.getById(id);
        if (node == null) {
            throw new com.admin.common.exception.ForwardValidationException(ERROR_NODE_NOT_FOUND);
        }
        return node;
    }

    // ========== 私有辅助方法 ==========

    /**
     * 构建新节点对象
     * 
     * @param nodeDto 节点创建DTO
     * @return 构建完成的节点对象
     */
    private Node buildNewNode(NodeDto nodeDto) {
        Node node = new Node();
        BeanUtils.copyProperties(nodeDto, node);
        
        // 验证端口范围
        validatePortRange(node.getPortSta(), node.getPortEnd());
        
        // 设置默认属性
        node.setHttp(0);
        node.setTls(0);
        node.setSocks(0);
        node.setSecret(IdUtil.simpleUUID());
        node.setStatus(NODE_STATUS_ACTIVE);
        
        // 设置时间戳
        long currentTime = System.currentTimeMillis();
        node.setCreatedTime(currentTime);
        node.setUpdatedTime(currentTime);
        
        return node;
    }

    /**
     * 构建节点更新对象
     * 
     * @param nodeUpdateDto 节点更新DTO
     * @return 构建完成的更新对象
     */
    private boolean needsProtocolSync(Node node, com.admin.service.nft.NodeNftCapabilityRegistry.CapabilitySnapshot live) {
        if (WebSocketServer.protocolPending(node.getId())) return true;
        if (!WebSocketServer.supportsProbe(node.getId(), "protocolStateV1")) return false;
        return live == null || live.getProtocolState() == null
                || !live.getProtocolState().confirms(ProtocolState.mask(node), java.util.List.of());
    }

    private JSONObject protocolSnapshot(Node node) {
        JSONObject previous = new JSONObject();
        previous.put("http", node.getHttp());
        previous.put("tls", node.getTls());
        previous.put("socks", node.getSocks());
        return previous;
    }

    private Node buildUpdateNode(NodeUpdateDto nodeUpdateDto) {
        Node node = new Node();
        node.setId(nodeUpdateDto.getId());
        node.setName(nodeUpdateDto.getName());
        node.setIp(nodeUpdateDto.getIp());
        node.setServerIp(nodeUpdateDto.getServerIp());
        node.setPortSta(nodeUpdateDto.getPortSta());
        node.setPortEnd(nodeUpdateDto.getPortEnd());
        node.setHttp(nodeUpdateDto.getHttp());
        node.setTls(nodeUpdateDto.getTls());
        node.setSocks(nodeUpdateDto.getSocks());
        // 验证端口范围
        validatePortRange(node.getPortSta(), node.getPortEnd());
        
        node.setUpdatedTime(System.currentTimeMillis());
        return node;
    }

    /**
     * 隐藏节点列表中的密钥信息
     * 
     * @param nodeList 节点列表
     */
    private void hideNodeSecrets(List<Node> nodeList) {
        nodeList.forEach(node -> node.setSecret(null));
    }


    /**
     * 检查节点使用情况
     * 验证隧道入口、出口以及转发链入口和各跳候选节点的引用
     * 
     * @param nodeId 节点ID
     * @return 检查结果响应
     */
    private R checkNodeUsage(Long nodeId) {
        // 检查入口节点使用情况
        R inNodeCheckResult = checkInNodeUsage(nodeId);
        if (inNodeCheckResult.getCode() != 0) {
            return inNodeCheckResult;
        }

        R outNodeCheckResult = checkOutNodeUsage(nodeId);
        if (outNodeCheckResult.getCode() != 0) {
            return outNodeCheckResult;
        }

        return checkForwardChainUsage(nodeId);
    }

    private R checkForwardChainUsage(Long nodeId) {
        List<ForwardChain> chains = forwardChainMapper.selectList(new QueryWrapper<ForwardChain>()
                .select("id", "name", "in_node_id", "hops_json"));
        chains = new ArrayList<>(chains);
        for (String saved : forwardChainMapper.rollbackConfigs()) chains.add(JSON.parseObject(saved,ForwardChain.class));
        List<String> references = new ArrayList<>();
        // Paused chains also retain their node references and must remain valid.
        for (ForwardChain chain : chains) {
            boolean used = Objects.equals(nodeId, chain.getInNodeId());
            if (!used) {
                List<ForwardChainDto.Hop> hops = JSON.parseArray(chain.getHopsJson(), ForwardChainDto.Hop.class);
                if (hops != null) {
                    used = hops.stream().anyMatch(hop -> hop != null && hop.getNodeIds() != null
                            && hop.getNodeIds().contains(nodeId));
                }
            }
            if (used) references.add(DisplayNames.chain(chain.getName()));
        }
        if (!references.isEmpty()) {
            return R.err("该节点被" + String.join("、", references) + " 使用，请先修改或删除相关转发链");
        }
        return R.ok();
    }

    /**
     * 检查节点作为入口节点的使用情况
     * 
     * @param nodeId 节点ID
     * @return 检查结果响应
     */
    private R checkInNodeUsage(Long nodeId) {
        QueryWrapper<Tunnel> query = new QueryWrapper<>();
        query.eq("in_node_id", nodeId);
        
        long tunnelCount = tunnelMapper.selectCount(query);
        if (tunnelCount > 0) {
            String errorMsg = String.format(ERROR_IN_NODE_IN_USE, tunnelCount);
            return R.err(errorMsg);
        }
        
        return R.ok();
    }

    /**
     * 检查节点作为出口节点的使用情况
     * 
     * @param nodeId 节点ID
     * @return 检查结果响应
     */
    private R checkOutNodeUsage(Long nodeId) {
        QueryWrapper<Tunnel> query = new QueryWrapper<>();
        query.eq("out_node_id", nodeId);
        
        long tunnelCount = tunnelMapper.selectCount(query);
        if (tunnelCount > 0) {
            String errorMsg = String.format(ERROR_OUT_NODE_IN_USE, tunnelCount);
            return R.err(errorMsg);
        }
        
        return R.ok();
    }

    /**
     * 获取节点安装命令
     * 根据节点信息生成对应的安装命令
     * 
     * @param id 节点ID
     * @return 包含安装命令的响应对象
     */
    @Override
    public R getInstallCommand(Long id) {
        return getInstallCommandResult(id, false);
    }

    @Override
    public R getInstallCommands(Long id) {
        return getInstallCommandResult(id, true);
    }

    private R getInstallCommandResult(Long id, boolean includeOffline) {
        // 1. 验证节点是否存在
        Node node = this.getById(id);
        if (node == null) {
            return R.err(ERROR_NODE_NOT_FOUND);
        }

        // 2. 构建安装命令
        return buildInstallCommand(node, includeOffline);
    }

    /**
     * 构建节点安装命令
     * 
     * @param node 节点对象
     * @return 格式化的安装命令
     */
    private R buildInstallCommand(Node node, boolean includeOffline) {
        ViteConfig viteConfig = viteConfigService.getOne(new QueryWrapper<ViteConfig>().eq("name", "ip"));
        if (viteConfig == null) return R.err("请先前往网站配置中设置ip");

        StringBuilder command = new StringBuilder();
        
        // 固定发布版本，自动获取 FluxChain 修改版节点；参数始终经过 shell 转义。
        command.append("curl -fL --retry 2 https://github.com/Toto0912/flux-chain/releases/download/v1.2.7/install.sh -o install.sh && bash ./install.sh");
        
        // 处理服务器地址，如果是IPv6需要添加方括号
        String processedServerAddr = processServerAddress(viteConfig.getValue());
        
        String arguments = " -a " + shellQuote(processedServerAddr)
                + " -s " + shellQuote(node.getSecret());
        command.append(arguments);

        if (includeOffline) {
            JSONObject commands = new JSONObject();
            commands.put("online", command.toString());
            commands.put("offline", "bash ./install.sh -b ./gost-linux-amd64" + arguments);
            return R.ok(commands);
        }
        
        return R.ok(command.toString());
    }

    private String shellQuote(String value) {
        return "'" + value.replace("'", "'\"'\"'") + "'";
    }

    /**
     * 处理服务器地址，确保IPv6地址被方括号包裹
     * 
     * @param serverAddr 原始服务器地址，格式可能为 host:port
     * @return 处理后的服务器地址
     */
    private String processServerAddress(String serverAddr) {
        if (StrUtil.isBlank(serverAddr)) {
            return serverAddr;
        }
        String trimmed = serverAddr.trim();
        while (trimmed.endsWith("/")) {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        String lower = trimmed.toLowerCase(java.util.Locale.ROOT);
        for (String prefix : new String[]{"https://", "http://", "wss://", "ws://"}) {
            if (lower.startsWith(prefix)) {
                String rest = trimmed.substring(prefix.length());
                int slashIdx = rest.indexOf('/');
                String authority = slashIdx >= 0 ? rest.substring(0, slashIdx) : rest;
                String path = slashIdx >= 0 ? rest.substring(slashIdx) : "";
                return prefix + bracketIPv6Authority(authority) + path;
            }
        }
        return bracketIPv6Authority(trimmed);
    }

    private String bracketIPv6Authority(String authority) {
        if (StrUtil.isBlank(authority) || authority.startsWith("[")) {
            return authority;
        }
        int lastColonIndex = authority.lastIndexOf(':');
        if (lastColonIndex == -1) {
            return isIPv6Address(authority) ? "[" + authority + "]" : authority;
        }
        String host = authority.substring(0, lastColonIndex);
        String port = authority.substring(lastColonIndex);
        if (isIPv6Address(host)) {
            return "[" + host + "]" + port;
        }
        return authority;
    }

    /**
     * 判断是否为IPv6地址
     * 
     * @param address 地址字符串（不包含端口号）
     * @return 是否为IPv6地址
     */
    private boolean isIPv6Address(String address) {
        // IPv6地址包含多个冒号，至少2个
        if (!address.contains(":")) {
            return false;
        }
        
        // 计算冒号数量，IPv6地址至少有2个冒号
        long colonCount = address.chars().filter(ch -> ch == ':').count();
        return colonCount >= 2;
    }

    /**
     * 验证端口范围的有效性
     * 
     * @param portSta 起始端口
     * @param portEnd 结束端口
     * @throws RuntimeException 当端口范围无效时抛出异常
     */
    private void validatePortRange(Integer portSta, Integer portEnd) {
        // 检查起始端口是否为空
        if (portSta == null) {
            throw new com.admin.common.exception.ForwardValidationException(ERROR_PORT_STA_REQUIRED);
        }
        
        // 检查结束端口是否为空
        if (portEnd == null) {
            throw new com.admin.common.exception.ForwardValidationException(ERROR_PORT_END_REQUIRED);
        }
        
        // 检查端口范围是否在有效区间内
        if (portSta < 1 || portSta > 65535 || portEnd < 1 || portEnd > 65535) {
            throw new com.admin.common.exception.ForwardValidationException(ERROR_PORT_RANGE_INVALID);
        }
        
        // 检查端口顺序是否正确
        if (portEnd < portSta) {
            throw new com.admin.common.exception.ForwardValidationException(ERROR_PORT_ORDER_INVALID);
        }
    }

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.admin.service.nft.NftDomainRuntime domainRuntime;


}
