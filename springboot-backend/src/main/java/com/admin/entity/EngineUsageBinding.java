package com.admin.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.math.BigDecimal;

@Data
@TableName("engine_usage_binding")
public class EngineUsageBinding {
    @TableId(type = IdType.INPUT)
    private String bindingId;
    private String ownerKind;
    private Long ownerId;
    private Long forwardId;
    private Long userId;
    private Long userTunnelId;
    private Long tunnelId;
    private Long nodeId;
    private String meterBasis;
    private BigDecimal trafficRatio;
    private Integer flowMode;
    private Integer settledPeriod;
    private Long validFrom;
    private Long validTo;
    private String settlementStatus;
    private Long createdAt;
    private Long updatedAt;
}
