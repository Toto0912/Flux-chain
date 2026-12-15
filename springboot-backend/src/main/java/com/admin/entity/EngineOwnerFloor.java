package com.admin.entity;

import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

@Data
@TableName("engine_owner_floor")
public class EngineOwnerFloor {
    private String ownerKind;
    private Long ownerId;
    private Long maxRev;
    private Long maxPolicyEpoch;
    private Long updatedAt;
}
