import { getConfigByName, getConfigs } from '@/api';
import { PRODUCT_NAME, PRODUCT_VERSION, resolveSiteName } from './product';

// 缓存相关常量
const CACHE_PREFIX = 'vite_config_';
const VERSION = PRODUCT_VERSION;
const APP_VERSION = PRODUCT_VERSION;

const getInitialConfig = () => {
  if (typeof window === 'undefined') {
    return {
      name: PRODUCT_NAME,
      version: VERSION,
      app_version: APP_VERSION,
    };
  }

  const cachedAppName = localStorage.getItem(CACHE_PREFIX + 'app_name');
    if (cachedAppName) {
      return {
        name: resolveSiteName(cachedAppName),
        version: VERSION,
        app_version: APP_VERSION,
      };
    }
  return {
    name: PRODUCT_NAME,
    version: VERSION,
    app_version: APP_VERSION,
  };
};

export const siteConfig = getInitialConfig();

// 缓存工具函数
export const configCache = {
  // 获取缓存的配置
  get: (key: string): string | null => {
    const cacheKey = CACHE_PREFIX + key;
      const value = localStorage.getItem(cacheKey);
      return key === 'app_name' && value !== null ? resolveSiteName(value) : value;
  },

  // 设置缓存的配置
  set: (key: string, value: string): void => {
    const cacheKey = CACHE_PREFIX + key;
      localStorage.setItem(cacheKey, key === 'app_name' ? resolveSiteName(value) : value);
  },

  // 删除指定配置的缓存
  remove: (key: string): void => {
    const cacheKey = CACHE_PREFIX + key;
    localStorage.removeItem(cacheKey);
  },

  // 清空所有配置缓存
  clear: (): void => {
   // 获取所有localStorage的key
   const keys = Object.keys(localStorage);
   keys.forEach(key => {
     if (key.startsWith(CACHE_PREFIX)) {
       localStorage.removeItem(key);
     }
   });
  }
};

// 获取单个配置（优先从缓存）
export const getCachedConfig = async (key: string): Promise<string | null> => {
  const cachedValue = configCache.get(key);
  if (cachedValue !== null) {
    return cachedValue;
  }

  const response = await getConfigByName(key);
  if (response.code === 0 && response.data?.value) {
    const value = key === 'app_name' ? resolveSiteName(response.data.value) : response.data.value;
    configCache.set(key, value);
    return value;
  }

  return null;
};

// 获取所有配置（优先从缓存）
export const getCachedConfigs = async (): Promise<Record<string, string>> => {
  const response = await getConfigs();
  if (response.code !== 0 || !response.data || typeof response.data !== 'object') {
    throw new Error('读取站点配置失败');
  }
  // The editor needs the stored spelling as its compare-and-save baseline.
  // Display aliases belong to the title and navigation, not the settings form.
  return { ...response.data };
};

// 动态更新网站配置
export const updateSiteConfig = async () => {
  const appName = await getCachedConfig('app_name');
    if (appName && appName !== siteConfig.name) {
      siteConfig.name = appName;
      // 更新页面标题
      document.title = appName;
      window.dispatchEvent(new CustomEvent('configUpdated', { detail: { changedKeys: ['app_name'] } }));
    }
};

// 清除配置缓存的工具函数
// 缓存清除时机：
// 1. 配置更新时：调用此函数清除所有缓存
// 站名属于站点级缓存，可跨登录会话保留。
export const clearConfigCache = (keys?: string[]) => {
  if (keys && keys.length > 0) {
    // 删除指定的配置缓存
    keys.forEach(key => configCache.remove(key));
  } else {
    // 清空所有配置缓存
    configCache.clear();
  }
};

// 在页面加载时异步更新配置（如果有更新的话）
if (typeof window !== 'undefined') {
  // 延迟执行，避免阻塞初始渲染
  setTimeout(() => {
    updateSiteConfig();
  }, 200);
}
