package com.admin.common.dto;

import com.baomidou.mybatisplus.annotation.FieldStrategy;
import com.baomidou.mybatisplus.annotation.TableField;
import lombok.Data;
import javax.validation.constraints.NotBlank;
import javax.validation.constraints.NotNull;
import javax.validation.constraints.Min;
import javax.validation.constraints.Max;
import javax.validation.constraints.Pattern;

@Data
public class ForwardUpdateDto {
    
    @NotNull(message = "ID不能为空")
    private Long id;
    
    @NotNull(message = "用户ID不能为空")
    private Integer userId;
    
    @NotBlank(message = "转发名称不能为空")
    private String name;
    
    @NotNull(message = "隧道ID不能为空")
    private Integer tunnelId;
    
    @NotBlank(message = "远程地址不能为空")
    private String remoteAddr;

    private String strategy;

    @Pattern(regexp = "tcp|udp_stun|udp_echo", message = "诊断方式仅支持 TCP 建连、UDP STUN 或 UDP 回显")
    private String probeMode;

    @Min(value = 1, message = "UDP 回显端口不能小于1")
    @Max(value = 65535, message = "UDP 回显端口不能大于65535")
    private Integer udpEchoPort;

    private ForwardTargetHealthConfig targetHealth;
    
    /**
     * 入口端口（可选，为空时自动分配）
     */
    @Min(value = 1, message = "端口号不能小于1")
    @Max(value = 65535, message = "端口号不能大于65535")
    private Integer inPort;

    @TableField(updateStrategy = FieldStrategy.IGNORED)
    private String interfaceName;

    @Pattern(regexp = "gost|nftables", message = "转发引擎仅支持 gost 或 nftables")
    private String forwardEngine;
} 