package com.admin.controller;


import com.admin.common.annotation.RequireRole;
import com.admin.common.aop.LogAnnotation;
import com.admin.common.dto.NodeDto;
import com.admin.common.dto.NodeUpdateDto;
import com.admin.common.lang.R;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

/**
 * <p>
 *  前端控制器
 * </p>
 *
 * @author QAQ
 * @since 2025-06-03
 */
@RestController
@CrossOrigin
@RequestMapping("/api/v1/node")
public class NodeController extends BaseController {

    @LogAnnotation
    @RequireRole
    @PostMapping("/create")
    public R create(@Validated @RequestBody NodeDto nodeDto) {
        return nodeService.createNode(nodeDto);
    }


    @LogAnnotation
    @RequireRole
    @PostMapping("/list")
    public R list() {
        return nodeService.getAllNodes();
    }

    @LogAnnotation
    @RequireRole
    @PostMapping("/update")
    public R update(@Validated @RequestBody NodeUpdateDto nodeUpdateDto) {
        return nodeService.updateNode(nodeUpdateDto);
    }

    @LogAnnotation
    @RequireRole
    @PostMapping("/delete")
    public R delete(@RequestBody Map<String, Object> params) {
        Long id = positiveNodeId(params);
        if (id==null) return R.err("节点 ID 无效");
        return nodeService.deleteNode(id);
    }

    @LogAnnotation
    @RequireRole
    @PostMapping("/install")
    public R getInstallCommand(@RequestBody Map<String, Object> params) {
        Long id = positiveNodeId(params);
        if (id==null) return R.err("节点 ID 无效");
        if (Boolean.TRUE.equals(params.get("includeOffline"))) {
            return nodeService.getInstallCommands(id);
        }
        return nodeService.getInstallCommand(id);
    }

    @LogAnnotation
    @RequireRole
    @PostMapping("/nft/verify")
    public R verifyNft(@RequestBody Map<String, Object> params) {
        Long id = positiveNodeId(params);
        if (id==null) return R.err("节点 ID 无效");
        return nodeService.verifyNodeNft(id);
    }

    @LogAnnotation
    @RequireRole
    @PostMapping("/nft/impact")
    public R nftImpact(@RequestBody Map<String, Object> params) {
        Long id = positiveNodeId(params);
        if (id==null) return R.err("节点 ID 无效");
        return nodeService.getNodeNftImpact(id);
    }


    private static Long positiveNodeId(Map<String,Object> params) {
        try {
            long id = Long.parseLong(String.valueOf(params.get("id")));
            return id>0 ? id : null;
        } catch (NumberFormatException invalid) {
            return null;
        }
    }
}
