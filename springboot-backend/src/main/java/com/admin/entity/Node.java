package com.admin.entity;

import java.io.Serializable;
import lombok.Data;
import lombok.EqualsAndHashCode;

/**
 * <p>
 * 
 * </p>
 *
 * @author QAQ
 * @since 2025-06-03
 */
@Data
@EqualsAndHashCode(callSuper = true)
public class Node extends BaseEntity {

    private static final long serialVersionUID = 1L;

    private String name;

    private String secret;

    private String ip;

    private String serverIp;

    private String version;

    private Long lastOnlineTime;

    private Long lastOfflineTime;

    private Integer portSta;

    private Integer portEnd;

    private Integer http;

    private Integer tls;

    private Integer socks;

    private Boolean nftEnabled;

    private String nftLocalIp;

    private String nftExitIp;

    private String nftAdminState;

    private Long nftPolicyEpoch;

    private String nftCapabilityJson;

    @com.baomidou.mybatisplus.annotation.TableField(exist = false)
    private java.util.Map<String, Object> nftLiveCapability;

    @com.baomidou.mybatisplus.annotation.TableField(exist = false)
    private Integer nftActiveCount;

    @com.baomidou.mybatisplus.annotation.TableField(exist = false)
    private Boolean protocolPending;

}
