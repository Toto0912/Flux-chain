package com.admin.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

@Data
@TableName("engine_operation_command")
public class EngineOperationCommand {
    @TableId(type = IdType.INPUT)
    private String commandId;
    private String opId;
    private Long nodeId;
    private String action;
    private String stepId;
    private String sessionId;
    private String bootId;
    private String requestDigest;
    private String expectedDigest;
    private String actualDigest;
    private String phase;
    private String failureCode;
    private String failureCategory;
    private Integer attemptCount;
    private Long nextRetryAt;
    private String lastReceipt;
    private Long updatedAt;
}
