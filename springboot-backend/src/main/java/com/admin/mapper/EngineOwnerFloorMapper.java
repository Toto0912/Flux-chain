package com.admin.mapper;

import com.admin.entity.EngineOwnerFloor;
import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;

@Mapper
public interface EngineOwnerFloorMapper extends BaseMapper<EngineOwnerFloor> {
    @Insert("""
            INSERT INTO engine_owner_floor (owner_kind, owner_id, max_rev, max_policy_epoch, updated_at)
            VALUES (#{ownerKind}, #{ownerId}, #{maxRev}, #{maxPolicyEpoch}, #{updatedAt})
            ON DUPLICATE KEY UPDATE max_rev=GREATEST(max_rev, VALUES(max_rev)),
              max_policy_epoch=GREATEST(max_policy_epoch, VALUES(max_policy_epoch)),
              updated_at=GREATEST(updated_at, VALUES(updated_at))
            """)
    int raiseFloor(EngineOwnerFloor floor);
}
