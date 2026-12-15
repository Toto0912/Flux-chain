package com.admin.mapper;

import com.admin.entity.NodePortReservation;
import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Param;

@Mapper
public interface NodePortReservationMapper extends BaseMapper<NodePortReservation> {
    @Delete("""
            DELETE p FROM node_port_reservation p
            LEFT JOIN engine_resource r ON r.owner_kind=p.owner_kind AND r.owner_id=p.owner_id
              AND r.node_id=p.node_id AND r.port=p.port
            WHERE p.owner_kind='forward' AND p.owner_id=#{ownerId}
              AND p.phase='ACTIVE' AND p.resource_ref IS NULL AND r.resource_id IS NULL
            """)
    int releaseUnusedForwardPorts(@Param("ownerId") long ownerId);
}
