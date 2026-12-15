package com.admin.entity;

import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

@Data
@TableName("engine_usage_cursor")
public class EngineUsageCursor {
    private Long nodeId;
    private String resourceId;
    private Long meterEpoch;
    private String instanceId;
    private Long lastSeq;
    private String rawD;
    private String rawU;
    private Long chargedD;
    private Long chargedU;
    private String meterBasis;
    private String bindingId;
    private String lastDigest;
    private Boolean finalized;
    private Long updatedAt;
}
