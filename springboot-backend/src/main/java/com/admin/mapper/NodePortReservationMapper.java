package com.admin.mapper;

import com.admin.entity.NodePortReservation;
import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import java.util.List;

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

    // A reservation covers the whole node port. Any address, protocol, live
    // resource or probe using that port therefore vetoes deletion.
    String UNUSED_CHAIN_PORT = """
        FROM node_port_reservation p
        JOIN forward_chain f ON f.id=p.owner_id AND f.desired_rev=f.confirmed_rev
          AND f.effective_engine='nftables' AND f.chain_engine='nftables'
        JOIN engine_operation prev ON prev.op_id=p.reservation_id AND prev.owner_kind='chain'
          AND prev.owner_id=f.id AND prev.rev<f.confirmed_rev AND prev.phase='CONFIRMED'
        JOIN engine_operation cur ON cur.owner_kind='chain' AND cur.owner_id=f.id
          AND cur.rev=f.confirmed_rev AND cur.phase='CONFIRMED' AND cur.updated_at<=#{before}
        WHERE p.owner_kind='chain' AND p.phase='ACTIVE' AND p.resource_ref IS NULL
          AND p.updated_at<=#{before} AND NOT (p.node_id=f.in_node_id AND p.port=f.in_port)
          AND NOT EXISTS (SELECT 1 FROM chain_cleanup cc WHERE cc.chain_id=f.id)
          AND NOT EXISTS (SELECT 1 FROM engine_operation o WHERE o.owner_kind='chain'
            AND o.owner_id=f.id AND o.phase NOT IN ('CONFIRMED','ROLLED_BACK','FAILED'))
          AND NOT EXISTS (SELECT 1 FROM engine_resource r WHERE r.node_id=p.node_id
            AND (r.port=p.port OR (r.owner_kind='chain' AND r.owner_id=f.id AND r.probe_port=p.port)))
        """;

    @Select("SELECT p.* " + UNUSED_CHAIN_PORT + """
          AND (p.owner_id,p.node_id) > (#{owner},#{node})
          ORDER BY p.owner_id,p.node_id,p.port LIMIT 128
        """)
    List<NodePortReservation> unusedChainPorts(@Param("owner") long owner, @Param("node") long node,
                                               @Param("before") long before);

    @Delete("DELETE p " + UNUSED_CHAIN_PORT + """
          AND f.confirmed_rev=#{rev} AND p.owner_id=#{p.ownerId} AND p.node_id=#{p.nodeId}
          AND p.port=#{p.port} AND p.reservation_id=#{p.reservationId} AND p.updated_at=#{p.updatedAt}
        """)
    int releaseUnusedChainPort(@Param("p") NodePortReservation row, @Param("rev") long revision,
                               @Param("before") long before);
}
