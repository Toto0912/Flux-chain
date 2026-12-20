package com.admin.entity;

import com.admin.common.dto.ForwardChainProbeStatus;
import com.baomidou.mybatisplus.annotation.TableField;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;
import lombok.EqualsAndHashCode;

@Data
@EqualsAndHashCode(callSuper = true)
@TableName("forward_chain")
public class ForwardChain extends BaseEntity {
    private Long userId;
    @TableField(exist = false)
    private String userName;
    @TableField(exist = false) private String pendingOperation;
    @TableField(exist = false) private String pendingResources;
    private String name;
    private Long inNodeId;
    private Integer inPort;
    private String targetHost;
    private Integer targetPort;
    private String remoteAddr;
    @TableField(exist = false) private String lastBusinessTarget;
    private String strategy;
    private String protocol;
    private String chainEngine;
    private String effectiveEngine;
    private Long desiredRev;
    private Long confirmedRev;
    private Long policyEpoch;
    @TableField(exist = false) private com.alibaba.fastjson2.JSONObject switchTask;
    @TableField(exist = false) private String engineOperationId;
    @TableField(exist = false) private String engineOperationPhase;
    @TableField(exist = false) private String nftLeaseIssue;
    private String probeMode;
    @TableField(exist = false) private java.util.Map<String, Object> topologySummary;
    private Integer udpEchoPort;
    private String hopsJson;
    private String pathsJson;
    private String endpointPortsJson;
    private Integer probeIntervalMs;
    private Integer probeTimeoutMs;
    private Integer switchThresholdMs;
    private Integer selectedPathIndex;
    private Long lastProbeTime;
    @com.baomidou.mybatisplus.annotation.TableField(updateStrategy = com.baomidou.mybatisplus.annotation.FieldStrategy.NEVER)
    private Long inFlow;
    @com.baomidou.mybatisplus.annotation.TableField(updateStrategy = com.baomidou.mybatisplus.annotation.FieldStrategy.NEVER)
    private Long outFlow;
    @TableField(exist = false)
    private ForwardChainProbeStatus manualProbe;
}
