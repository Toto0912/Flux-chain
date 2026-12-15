package com.admin.common.dto;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.Data;
import javax.validation.constraints.*;
import java.util.List;

@Data
@JsonIgnoreProperties("probePlan") // Older panels may still send this retired setting.
public class ForwardChainDto {
    public static final int MIN_PROBE_INTERVAL_MS = 5000;
    public static final int MAX_TARGETS = 4;

    private Long id;
    @NotBlank @Size(min = 2, max = 100)
    private String name;
    @NotNull @Positive
    private Long inNodeId;
    @Min(1) @Max(65535)
    private Integer inPort;
    private String targetHost;
    @Min(1) @Max(65535)
    private Integer targetPort;
    private String remoteAddr;
    private String strategy = "fifo";
    private String protocol = "tls";
    private String chainEngine;
    private String probeMode;
    @Min(1) @Max(65535)
    private Integer udpEchoPort;
    @NotEmpty
    private List<Hop> hops;
    @Min(MIN_PROBE_INTERVAL_MS) @Max(3600000)
    private Integer probeIntervalMs = 300000;
    @Min(1000) @Max(5000)
    private Integer probeTimeoutMs = 3000;
    @Min(1)
    private Integer switchThresholdMs = 1000;

    @Data
    public static class Hop {
        @NotEmpty
        private List<@NotNull @Positive Long> nodeIds;
    }
}
