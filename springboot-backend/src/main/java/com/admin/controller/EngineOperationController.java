package com.admin.controller;

import com.admin.common.annotation.RequireRole;
import com.admin.common.dto.ForwardChainDto;
import com.admin.common.dto.ForwardDto;
import com.admin.common.lang.R;
import com.admin.common.utils.JwtUtil;
import com.admin.service.nft.EngineDeploymentService;
import com.admin.service.nft.EngineEligibilityService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;

@RestController
@CrossOrigin
@RequestMapping("/api/v1")
public class EngineOperationController {

    @Autowired private com.admin.mapper.ForwardMapper forwards;
    @Autowired private com.admin.mapper.UserMapper users;
    @Autowired
    private EngineEligibilityService eligibilityService;

    @Autowired
    private EngineDeploymentService deploymentService;

    @PostMapping("/forward/preflight")
    public R preflightForward(@RequestBody ForwardDto dto,
                              @RequestParam(required = false) Long excludeId) {
        Integer userId = JwtUtil.getUserIdFromToken();
        Integer roleId = JwtUtil.getRoleIdFromToken();
        if (excludeId != null) {
            var current=forwards.selectById(excludeId);
            if (current==null || roleId==null || userId==null || (roleId!=0 && !userId.equals(current.getUserId())))
                return R.err(403,"无法核实所属转发");
            if (roleId==0) {
                var owner=users.selectById(current.getUserId());
                if (owner==null) return R.err(403,"无法核实所属账号");
                userId=current.getUserId();
                roleId=owner.getRoleId();
            }
            if (dto.getInterfaceName()==null) dto.setInterfaceName(current.getInterfaceName());
            if (dto.getNftTargetFamily()==null && current.getNftTargetFamily()!=null && dto.getRemoteAddr()!=null) {
                try {
                    if (com.admin.service.nft.ChainPlanCompiler.parseAndValidateTargets(dto.getRemoteAddr(), 0)
                            .stream().anyMatch(t -> "".equals(t.get("ip")))) dto.setNftTargetFamily(current.getNftTargetFamily());
                } catch (IllegalArgumentException ignored) { /* preflight reports the validation error */ }
            }
        }
        return R.ok(eligibilityService.preflightForward(dto, userId, roleId, excludeId));
    }

    @RequireRole
    @PostMapping("/forward-chain/preflight")
    public R preflightChain(@RequestBody ForwardChainDto dto,
                            @RequestParam(required = false) Long excludeId) {
        return R.ok(eligibilityService.preflightChain(dto, excludeId));
    }

    @Autowired private com.admin.service.nft.NftTargetStatus targetStatus;

    public record DomainOwner(String kind, long id) {}

    @PostMapping("/engine-operation/domain-status")
    public R getDomainStatus(@RequestBody DomainOwner owner) {
        return targetStatus.read(owner.kind(),owner.id(),JwtUtil.getUserIdFromToken(),JwtUtil.getRoleIdFromToken());
    }

    @GetMapping("/engine-operation/status")
    public R getOperationStatus(@RequestParam String operationId,
                                @RequestParam(defaultValue = "false") boolean includeCommands) {
        return deploymentService.getOperationStatus(operationId, JwtUtil.getUserIdFromToken(),
                JwtUtil.getRoleIdFromToken(), includeCommands);
    }

    @PostMapping("/engine-operation/retry")
    public R retryOperation(@RequestParam String operationId,
                            @RequestParam(required = false) Long expectedRevision) {
        return deploymentService.retryOperation(operationId, expectedRevision, JwtUtil.getUserIdFromToken(), JwtUtil.getRoleIdFromToken());
    }

    @PostMapping("/engine-operation/rollback")
    public R rollbackOperation(@RequestParam String operationId,
                               @RequestParam(required = false) Long expectedRevision) {
        return deploymentService.rollbackOperation(operationId, expectedRevision, JwtUtil.getUserIdFromToken(), JwtUtil.getRoleIdFromToken());
    }
}
