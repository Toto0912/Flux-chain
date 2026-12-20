package com.admin.mapper;

import com.admin.entity.Forward;
import com.admin.common.dto.ForwardWithTunnelDto;
import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;

/**
 * <p>
 *  Mapper 接口
 * </p>
 *
 * @author QAQ
 * @since 2025-06-03
 */
public interface ForwardMapper extends BaseMapper<Forward> {

    /**
     * 查询所有转发信息（包含隧道信息）
     * @return 转发信息列表
     */
    List<ForwardWithTunnelDto> selectAllForwardsWithTunnel();

    /**
     * 根据用户ID查询转发信息（包含隧道信息）
     * @param userId 用户ID
     * @return 转发信息列表
     */
    List<ForwardWithTunnelDto> selectForwardsWithTunnelByUserId(@Param("userId") Integer userId);

    // Use the mapper for status transitions so the MyBatis session that read
    // the owner cannot return a stale row during a nested pause or drain.
    @org.apache.ibatis.annotations.Update("UPDATE forward SET status=-3 WHERE id=#{id} AND status=#{status} AND tunnel_id=#{tunnelId}")
    int beginDeployment(Forward rule);

    @org.apache.ibatis.annotations.Update("UPDATE forward SET status=-2 WHERE id=#{id} AND status=-3")
    int cancelDeployment(@Param("id") long id);

    @org.apache.ibatis.annotations.Select("SELECT switch_config FROM forward_operation WHERE operation_type IN ('switch_gost','open_gost') AND switch_config IS NOT NULL")
    List<String> pendingGostConfigs();

    // The same transaction records a replayable nft plan. From here the engine
    // reconciler must inspect that plan before any fallback is allowed.
    @org.apache.ibatis.annotations.Update("UPDATE forward_operation SET operation_type='deploy' WHERE forward_id=#{id} AND operation_type='restore_gost'")
    int handOverToNft(@Param("id") long id);

    List<Forward> selectReservedTargetHealthForNode(@Param("nodeId") Long nodeId, @Param("excludeId") Long excludeId);

}
