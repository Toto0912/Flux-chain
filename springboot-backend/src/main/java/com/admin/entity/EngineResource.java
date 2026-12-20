package com.admin.entity;

import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

@Data
@TableName("engine_resource")
public class EngineResource {
    private Long nodeId;
    private String resourceId;
    private String ownerKind;
    private Long ownerId;
    private Long generation;
    private Long policyEpoch;
    private Integer token;
    private String suffixHash;
    private String role;
    private String protocol;
    private Integer family;
    private String listenIp;
    private Integer port;
    private String serviceName;
    private String targetJson;
    private String allowedPeersJson;
    private Integer probePort;
    private String probeService;
    private String opId;
    private String engine;
    private String state;
    private Long leaseUntil;
    @com.baomidou.mybatisplus.annotation.TableField(exist = false)
    private Long earliestActiveLease;
    private Integer meterBlocked;
    private Long meterEpoch;
    private String bindingId;
    private Long updatedAt;
}
