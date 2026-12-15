package com.admin.entity;

import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

@Data
@TableName("node_port_reservation")
public class NodePortReservation {
    private Long nodeId;
    private Integer port;
    private String ownerKind;
    private Long ownerId;
    private String reservationId;
    private String resourceRef;
    private String phase;
    private Long updatedAt;
}
