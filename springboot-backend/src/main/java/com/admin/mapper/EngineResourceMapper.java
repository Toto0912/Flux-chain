package com.admin.mapper;

import com.admin.entity.EngineResource;
import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import java.util.List;

@Mapper
public interface EngineResourceMapper extends BaseMapper<EngineResource> {
    @org.apache.ibatis.annotations.Select("""
        SELECT DISTINCT family FROM engine_resource
        WHERE node_id=#{nodeId} AND engine='nftables' AND protocol='tcp' AND state<>'RETIRED'
        """)
    List<Integer> managedTcpFamilies(@Param("nodeId") long nodeId);

    @Insert("""
        <script>
        INSERT INTO engine_resource
          (node_id, resource_id, owner_kind, owner_id, generation, policy_epoch, `role`, protocol,
           family, listen_ip, port, service_name, target_json, allowed_peers_json, probe_port, op_id,
           engine, state, lease_until, meter_epoch, binding_id, updated_at)
        VALUES
        <foreach collection="rows" item="r" separator=",">
          (#{r.nodeId}, #{r.resourceId}, #{r.ownerKind}, #{r.ownerId}, #{r.generation}, #{r.policyEpoch},
           #{r.role}, #{r.protocol}, #{r.family}, #{r.listenIp}, #{r.port}, #{r.serviceName},
           #{r.targetJson}, #{r.allowedPeersJson}, #{r.probePort}, #{r.opId}, #{r.engine},
           #{r.state}, #{r.leaseUntil}, #{r.meterEpoch}, #{r.bindingId}, #{r.updatedAt})
        </foreach>
        </script>
        """)
    int insertResources(@Param("rows") List<EngineResource> rows);
}
