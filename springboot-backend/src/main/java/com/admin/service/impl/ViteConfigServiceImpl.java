package com.admin.service.impl;

import com.admin.service.nft.NftDomainRuntime;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.transaction.support.TransactionTemplate;
import com.admin.entity.ViteConfig;
import com.admin.mapper.ViteConfigMapper;
import com.admin.service.ViteConfigService;
import com.admin.common.lang.R;
import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * <p>
 *  网站配置服务实现类
 * </p>
 *
 * @author QAQ
 * @since 2025-07-24
 */
@Service
public class ViteConfigServiceImpl extends ServiceImpl<ViteConfigMapper, ViteConfig> implements ViteConfigService {

    @Autowired private TransactionTemplate transactions;
    @Autowired private NftDomainRuntime domainRuntime;

    // ========== 常量定义 ==========
    
    /** 成功响应消息 */
    private static final String SUCCESS_UPDATE_MSG = "配置更新成功";
    
    /** 错误响应消息 */
    private static final String ERROR_UPDATE_MSG = "配置更新失败";
    private static final String ERROR_CONFIG_NOT_FOUND = "配置不存在";
    private static final String ERROR_CONFIG_NAME_REQUIRED = "配置名称不能为空";
    private static final String ERROR_CONFIG_VALUE_REQUIRED = "配置值不能为空";

    // ========== 公共接口实现 ==========

    /**
     * 获取所有网站配置
     * 
     * @return 包含所有配置的Map
     */
    @Override
    public R getConfigs() {
        List<ViteConfig> configList = this.list();
        Map<String, String> configMap = new HashMap<>();
        configMap.put(NftDomainRuntime.INTERVAL, "");
        
        for (ViteConfig config : configList) {
            configMap.put(config.getName(), config.getValue());
        }
        
        configMap.put("nftDnsPending", String.valueOf(domainRuntime != null && domainRuntime.pending()));
        return R.ok(configMap);
    }

    /**
     * 根据配置名称获取配置值
     * 
     * @param name 配置名称
     * @return 配置响应对象
     */
    @Override
    public R getConfigByName(String name) {
        if (!StringUtils.hasText(name)) {
            return R.err(ERROR_CONFIG_NAME_REQUIRED);
        }

        QueryWrapper<ViteConfig> queryWrapper = new QueryWrapper<>();
        queryWrapper.eq("name", name);
        ViteConfig config = this.getOne(queryWrapper);

        if (config == null) {
            return R.err(ERROR_CONFIG_NOT_FOUND);
        }

        return R.ok(config);
    }

    /**
     * 批量更新网站配置
     * 
     * @param configMap 配置Map
     * @return 更新结果响应
     */
    @Override
    public R updateConfigs(Map<String, String> configMap) {
        if (configMap == null || configMap.isEmpty()) {
            return R.err("配置数据不能为空");
        }

        Map<String, String> changes = new java.util.LinkedHashMap<>(configMap);
        changes.remove("nftDnsPending");
        try {
            for (var entry : changes.entrySet()) {
                String name = entry.getKey();
                if (!StringUtils.hasText(name) || entry.getValue() == null) return R.err("配置名或配置值缺失");
                if (NftDomainRuntime.INTERVAL.equalsIgnoreCase(name.trim())) {
                    if (!NftDomainRuntime.INTERVAL.equals(name)) return R.err("配置名称不正确");
                    entry.setValue(NftDomainRuntime.normalize(entry.getValue()));
                }
            }
        } catch (IllegalArgumentException invalid) { return R.err(invalid.getMessage()); }
        try {
            transactions.executeWithoutResult(tx -> {
                changes.forEach(this::updateOrCreateConfig);
                if (changes.containsKey(NftDomainRuntime.INTERVAL)) {
                    org.springframework.transaction.support.TransactionSynchronizationManager.registerSynchronization(
                        new org.springframework.transaction.support.TransactionSynchronization() {
                            @Override public void afterCommit() { domainRuntime.reload(); }
                        });
                }
            });
            return R.ok(SUCCESS_UPDATE_MSG);
        } catch (RuntimeException e) { return R.err(ERROR_UPDATE_MSG); }
    }

    @Override
    public R updateConfig(String name, String value) {
        if (!StringUtils.hasText(name)) return R.err(ERROR_CONFIG_NAME_REQUIRED);
        if (value == null || (!NftDomainRuntime.INTERVAL.equals(name) && !StringUtils.hasText(value)))
            return R.err(ERROR_CONFIG_VALUE_REQUIRED);
        return updateConfigs(Map.of(name, value));
    }

    // ========== 私有辅助方法 ==========

    /**
     * 更新或创建配置项
     * 如果配置存在则更新，不存在则创建
     */
    private void updateOrCreateConfig(String name, String value) {
        QueryWrapper<ViteConfig> queryWrapper = new QueryWrapper<>();
        queryWrapper.eq("name", name);
        ViteConfig existingConfig = this.getOne(queryWrapper);

        if (existingConfig != null) {
            // 更新现有配置
            existingConfig.setValue(value);
            existingConfig.setTime(System.currentTimeMillis());
            if (!this.updateById(existingConfig)) throw new IllegalStateException(ERROR_UPDATE_MSG);
        } else {
            // 创建新配置
            ViteConfig newConfig = new ViteConfig();
            newConfig.setName(name);
            newConfig.setValue(value);
            newConfig.setTime(System.currentTimeMillis());
            if (!this.save(newConfig)) throw new IllegalStateException(ERROR_UPDATE_MSG);
        }
    }

}
