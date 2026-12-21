package com.admin.common.dto;

import lombok.Data;
import com.fasterxml.jackson.annotation.JsonIgnore;

/**
 * <p>
 * 转发信息及关联隧道信息DTO
 * </p>
 *
 * @author QAQ
 * @since 2025-06-03
 */
@Data
public class ForwardWithTunnelDto {
    
    /**
     * 转发记录ID
     */
    private Long id;
    private String operationType;
    private Integer remaining;
    private boolean recoveryEligible;
    private String pendingReason;
    

    /**
     * 转发名称
     */
    private String name;
    

    /**
     * 入口端口
     */
    private Integer inPort;

    /**
     * 远程地址
     */
    private String remoteAddr;
    
    /**
     * 转发状态
     */
    private Integer status;
    
    /**
     * 创建时间
     */
    private Long createdTime;
    
    /**
     * 更新时间
     */
    private Long updatedTime;
    
    // 以下为隧道相关字段
    
    /**
     * 隧道名称
     */
    private String tunnelName;
    
    /**
     * 入口IP
     */
    private String inIp;

    private String userName;


    /**
     * 用户ID
     */
    private Integer userId;
    /**
     * 隧道ID
     */
    private Integer tunnelId;

    /**
     * 入站流量（字节）
     */
    private Long inFlow;
    
    /**
     * 出站流量（字节）
     */
    private Long outFlow;

    private String strategy;

    private String probeMode;

    private Integer udpEchoPort;

    @JsonIgnore
    private String targetHealthConfig;

    public ForwardTargetHealthConfig getTargetHealth() {
        return ForwardTargetHealthConfig.read(targetHealthConfig);
    }

    private Integer inx;

    private String interfaceName;

    private Integer tunnelType;

    private String forwardEngine;

    private Integer nftTargetFamily;

    private String effectiveEngine;

    private Long desiredRev;

    private Long confirmedRev;

    private Long policyEpoch;

    private com.alibaba.fastjson2.JSONObject switchTask;
    private String engineOperationId;

    private String engineOperationPhase;
    private String nftLeaseIssue;
}
