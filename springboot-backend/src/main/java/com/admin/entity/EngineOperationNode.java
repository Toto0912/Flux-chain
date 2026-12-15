package com.admin.entity;

import com.baomidou.mybatisplus.annotation.TableField;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

@Data
@TableName("engine_operation_node")
public class EngineOperationNode {
    private String opId;
    private Long nodeId;
    @TableField(exist = false)
    private String nodeName;
    private String sessionId;
    private String bootId;
    private String expectedDigest;
    private String actualDigest;
    private String phase;
    private Boolean ack;
    private Integer retryCount;
    private String error;
    private Long updatedAt;
}
