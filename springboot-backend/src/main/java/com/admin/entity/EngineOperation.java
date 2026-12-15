package com.admin.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

@Data
@TableName("engine_operation")
public class EngineOperation {
    @TableId(type = IdType.INPUT)
    private String opId;
    private String ownerKind;
    private Long ownerId;
    private Long rev;
    private Long expectedRev;
    private Long policyEpoch;
    private String operationKind;
    private String phase;
    private String requestDigest;
    private String failureCategory;
    private String idempotencyKey;
    private Long claimUntil;
    private Integer attemptCount;
    private String oldPlan;
    private String newPlan;
    private String error;
    private Long retryAt;
    private Long updatedAt;
}
