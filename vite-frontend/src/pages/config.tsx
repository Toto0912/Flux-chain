import { useState, useEffect, useRef } from 'react';
import { useNavigate } from 'react-router-dom';
import { Button } from "@heroui/button";
import { Card, CardBody, CardHeader } from "@heroui/card";
import { Chip } from "@heroui/chip";
import { Input } from "@heroui/input";
import { Spinner } from "@heroui/spinner";
import { Divider } from "@heroui/divider";
import { Switch } from "@heroui/switch";
import { Select, SelectItem } from "@heroui/select";
import toast from 'react-hot-toast';
import {
  getTelegramAdminConfig,
  getProtection, retryProtection, type ProtectionStatus,
  TelegramChannel,
  testTelegramNotification,
  updateConfigs,
  updateTelegramAdminConfig,
} from '@/api';
import DeploymentHistoryCard from "@/components/deployment-history-card";
import { SettingsIcon } from '@/components/icons';

import { editFields } from '@/hooks/use-edit-session';
import { isAdmin } from '@/utils/auth';
import { getCachedConfigs, clearConfigCache, updateSiteConfig } from '@/config/site';

// 简单的保存图标组件
const SaveIcon = ({ className }: { className?: string }) => (
  <svg
    className={className}
    viewBox="0 0 24 24"
    fill="none"
    stroke="currentColor"
    strokeWidth="2"
    strokeLinecap="round"
    strokeLinejoin="round"
  >
    <path d="M19 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h11l5 5v11a2 2 0 0 1-2 2z" />
    <polyline points="17,21 17,13 7,13 7,21" />
    <polyline points="7,3 7,8 15,8" />
  </svg>
);

const TelegramIcon = ({ className }: { className?: string }) => (
  <svg className={className} viewBox="0 0 24 24" fill="currentColor" aria-hidden="true">
    <path d="M11.944 0A12 12 0 0 0 0 12a12 12 0 0 0 12 12 12 12 0 0 0 12-12A12 12 0 0 0 12 0a12 12 0 0 0-.056 0zm4.962 7.224c.1-.002.321.023.465.14a.506.506 0 0 1 .171.325c.016.093.036.306.02.472-.18 1.898-.962 6.502-1.36 8.627-.168.9-.499 1.201-.82 1.23-.696.065-1.225-.46-1.9-.902-1.056-.693-1.653-1.124-2.678-1.8-1.185-.78-.417-1.21.258-1.91.177-.184 3.247-2.977 3.307-3.23.007-.032.014-.15-.056-.212s-.174-.041-.249-.024c-.106.024-1.793 1.14-5.061 3.345-.48.33-.913.49-1.302.48-.428-.008-1.252-.241-1.865-.44-.752-.245-1.349-.374-1.297-.789.027-.216.325-.437.893-.663 3.498-1.524 5.83-2.529 6.998-3.014 3.332-1.386 4.025-1.627 4.476-1.635z" />
  </svg>
);

const TG_TOKEN_REGEX = /^\d{5,16}:[A-Za-z0-9_-]{20,128}$/;
const TG_CHAT_ID_REGEX = /^-?[1-9]\d{4,19}$/;

const normalizeTelegramUrl = (raw: string): string => {
  const trimmed = raw.trim();
  if (trimmed.startsWith('http://t.me/')) {
    return 'https://t.me/' + trimmed.slice('http://t.me/'.length);
  }
  return trimmed;
};

const isValidTelegramUrl = (url: string): boolean =>
  url.startsWith('https://t.me/') || url.startsWith('tg://');

interface TelegramFormState {
  enabled: boolean;
  botToken: string;
  botUrl: string;
  adminChatId: string;
  alertChatId: string;
  nodeAlertEnabled: boolean;
  nodeOfflineMinutes: string;
  channels: TelegramChannel[];
}

const DEFAULT_TG_FORM: TelegramFormState = {
  enabled: false,
  botToken: '',
  botUrl: '',
  adminChatId: '',
  alertChatId: '',
  nodeAlertEnabled: false,
  nodeOfflineMinutes: '5',
  channels: [],
};

interface ConfigItem {
  key: string;
  label: string;
  placeholder?: string;
  description?: string;
  type: 'input' | 'switch' | 'select';
  options?: { label: string; value: string; description?: string }[];
  dependsOn?: string; // 依赖的配置项key
  dependsValue?: string; // 依赖的配置项值
}

// 网站配置项定义
const hours = 'node_offline_authority_hours';
const capMiB = 'node_offline_unconfirmed_mib';

function protectionError(key: string, value: string) {
  if (key !== hours && key !== capMiB) return "";
  const max = key === hours ? 24 : 4096;
  return /^[1-9][0-9]*$/.test(value) && Number(value) <= max ? "" : `请输入 1–${max} 的整数`;
}

function ProtectionProgress({ revision, refresh, busy }: {
  revision: string; refresh: () => Promise<void>; busy: boolean;
}) {
  const [state, setState] = useState<ProtectionStatus>();
  const [retrying, setRetrying] = useState(false);
  const [unknown, setUnknown] = useState(false);
  const [tick, next] = useState(0);

  useEffect(() => {
    let closed = false;
    let timer: ReturnType<typeof setTimeout>;
    const read = async () => {
      try {
        const result = await getProtection();
        if (closed) return;
        if (result.code || !result.data?.policy || !Array.isArray(result.data.pending)) throw Error();
        setState(result.data);
        setUnknown(false);
        if (result.data.pending.length) {
          timer = setTimeout(read, result.data.pending.some(n => n.online) ? 2000 : 15000);
        }
      } catch {
        if (!closed) setUnknown(true);
      }
    };
    void read();
    return () => { closed = true; clearTimeout(timer); };
  }, [revision, tick]);

  const retry = async () => {
    setRetrying(true);
    try {
      const result = await retryProtection();
      if (result.code !== 0) throw Error();
      next(n => n + 1);
    } catch {
      toast.error("重试请求未确认，系统仍会自动重试");
    } finally {
      setRetrying(false);
    }
  };
  const stale = state && String(state.policy.revision) !== revision;
  return <div className="flex flex-wrap items-center gap-2 text-xs" data-testid="protection-progress">
    <span role="status" className={unknown || stale || state?.pending.length ? "text-warning-700 dark:text-warning-400" : "text-default-600"}>
      {unknown ? "暂时无法核实同步结果" : !state ? "正在读取同步进度…" : <>
        已保存 {state.policy.hours} 小时、{state.policy.mib} MiB　·　
        {stale ? "设置版本有变化，请刷新并核对修改" : !state.total ? "暂无适用节点" :
          state.pending.length ? `${state.pending.length} / ${state.total} 台节点待同步` : "全部适用节点已确认"}
      </>}
    </span>
    <Button size="sm" variant="light" isDisabled={retrying || busy}
      onPress={async () => { await refresh(); next(n => n + 1); }}>刷新保护设置</Button>
    {!!state?.pending.length && !stale && !unknown && <>
      <Button size="sm" variant="flat" isLoading={retrying} isDisabled={busy} onPress={retry}>重试待同步节点</Button>
      <details className="w-full text-default-600">
        <summary className="cursor-pointer">查看待同步节点</summary>
        <ul className="mt-2 flex flex-wrap gap-3">{state.pending.map(n =>
          <li key={n.nodeId} className="break-all">{n.name} · {n.online ? "等待节点确认" : "离线，重连后同步"}</li>)}</ul>
      </details>
    </>}
  </div>;
}

const CONFIG_ITEMS: ConfigItem[] = [
  {
    key: 'ip',
    label: '面板后端地址',
    placeholder: '请输入面板后端地址，如 ip:port 或 https://域名',
    description: '用于对接节点，支持 "ip:port"（ws/http）或 "https://域名[:端口]"（自动使用 wss/https，适合反向代理场景）。通讯数据已加密，新版节点默认通过请求头传递密钥。',
    type: 'input'
  },
  {
    key: 'app_name',
    label: '应用名称',
    placeholder: '请输入应用名称',
    description: '在浏览器标签页和导航栏显示的应用名称',
    type: 'input'
  },
  {
    key: 'nft_dns_refresh_interval',
    label: 'DNS 刷新时间（秒）',
    placeholder: '300',
    description: '仅作用于 nftables 域名目标。可设为 30–3600 秒，留空恢复 300 秒。实际换址还受节点解析缓存影响。',
    type: 'input'
  },
  {
    key: hours,
    label: '离线授权有效期（小时）',
    placeholder: '6',
    description: '适用于 GOST 和 nftables。从面板最后签发授权时起算，可设为 1–24 小时。账号或授权到期、额度用尽时会提前停止。',
    type: 'input'
  },
  {
    key: capMiB,
    label: '离线未确认流量上限（MiB）',
    placeholder: '128',
    description: '可设为 1–4096 MiB。每名用户在同一节点的所有受限转发共享此上限。跨节点分别计算，可能分别产生超额。结算正常时不受此项限制。',
    type: 'input'
  },
  {
    key: 'captcha_enabled',
    label: '启用验证码',
    description: '开启后，用户登录时需要完成验证码验证',
    type: 'switch'
  },
  {
    key: 'captcha_type',
    label: '验证码类型',
    description: '选择验证码的显示类型，不同类型有不同的安全级别',
    type: 'select',
    dependsOn: 'captcha_enabled',
    dependsValue: 'true',
    options: [
      { 
        label: '随机类型', 
        value: 'RANDOM', 
        description: '系统随机选择验证码类型' 
      },
      { 
        label: '滑块验证码', 
        value: 'SLIDER', 
        description: '拖动滑块完成拼图验证' 
      },
      { 
        label: '文字点选验证码', 
        value: 'WORD_IMAGE_CLICK', 
        description: '按顺序点击指定文字' 
      },
      { 
        label: '旋转验证码', 
        value: 'ROTATE', 
        description: '旋转图片到正确角度' 
      },
      { 
        label: '拼图验证码', 
        value: 'CONCAT', 
        description: '拖动滑块完成图片拼接' 
      }
    ]
  }
];

function configValue(values: Record<string, string>, key: string) {
  const value = values[key] ?? "";
  return key === "nft_dns_refresh_interval" || key === "ip" ? value.trim() : value;
}

export default function ConfigPage() {
  const navigate = useNavigate();
  const initialConfigs: Record<string,string> = {};
  const generation = useRef(0);
  const [failed, setFailed] = useState(false);
  const [{ draft: configs, baseline: originalConfigs }, setSite] = useState({
    draft: initialConfigs, baseline: initialConfigs,
  });
  const [loading, setLoading] = useState(true);
  const [saving, setSaving] = useState(false);
  const [refreshing, setRefreshing] = useState(false);
  const [syncUnknown, setSyncUnknown] = useState(false);

  // Telegram Bot 配置状态
  const [tgForm, setTgForm] = useState<TelegramFormState>(DEFAULT_TG_FORM);
  const [tgOriginal, setTgOriginal] = useState<TelegramFormState>(DEFAULT_TG_FORM);
  const [tgTokenConfigured, setTgTokenConfigured] = useState(false);
  const [tgTokenMask, setTgTokenMask] = useState('');
  const [tgShowToken, setTgShowToken] = useState(false);
  const [tgSaving, setTgSaving] = useState(false);
  const [tgTesting, setTgTesting] = useState<'admin' | 'alert' | null>(null);
  const tgSaveInFlight = useRef(false);

  const tgHasChanges = JSON.stringify(tgForm) !== JSON.stringify(tgOriginal);

  const dnsInterval = configValue(configs, "nft_dns_refresh_interval");
  const invalidInterval = !!dnsInterval && (!/^[1-9][0-9]{1,3}$/.test(dnsInterval) || Number(dnsInterval) < 30 || Number(dnsInterval) > 3600);
  const siteFields = (source: Record<string,string>) => Object.fromEntries(
    CONFIG_ITEMS.map(({key}) => [key, configValue(source, key)])
  );
  const siteEdit = editFields(siteFields(originalConfigs), siteFields(configs));
  const changedKeys = Object.keys(siteEdit.changes);
  const hasChanges = changedKeys.length > 0;
  const invalidSettings = invalidInterval || [hours, capMiB].some(k => protectionError(k, configs[k] ?? ''));

  // 权限检查
  useEffect(() => {
    if (!isAdmin()) {
      toast.error('权限不足，只有管理员可以访问此页面');
      navigate('/dashboard', { replace: true });
      return;
    }
  }, [navigate]);

  // 加载配置数据（优先从缓存）
  const [tgVersion, setTgVersion] = useState<number | null>(null);
  const [tgReadError, setTgReadError] = useState(false);
  const tgLoad = useRef(0);
  const loadTelegramConfig = async () => {
    const request = ++tgLoad.current;
    setTgReadError(false);
    setTgVersion(null);
    try {
      const res = await getTelegramAdminConfig();
      if (request !== tgLoad.current) return;
      if (res.code !== 0 || !res.data || !Number.isSafeInteger(res.data.updatedTime)) throw new Error();
      setTgVersion(res.data.updatedTime);
      if (res.code === 0 && res.data) {
        const next: TelegramFormState = {
          enabled: Boolean(res.data.enabled),
          botToken: '',
          botUrl: res.data.botUrl || '',
          adminChatId: res.data.adminChatId || '',
          alertChatId: res.data.alertChatId || '',
          nodeAlertEnabled: Boolean(res.data.nodeAlertEnabled),
          nodeOfflineMinutes: String(res.data.nodeOfflineMinutes || 5),
          channels: Array.isArray(res.data.channels)
            ? res.data.channels.map(ch => ({ name: ch.name || '', url: ch.url || '' }))
            : [],
        };
        setTgForm(next);
        setTgOriginal(JSON.parse(JSON.stringify(next)));
        setTgTokenConfigured(Boolean(res.data.tokenConfigured));
        setTgTokenMask(res.data.botTokenMask || '');
      }
    } catch {
      if (request === tgLoad.current) setTgReadError(true);
    }
  };

  const loadConfigs = async () => {
    const current = ++generation.current;
    setLoading(true);
    setFailed(false);
    try {
      const [data] = await Promise.all([
        getCachedConfigs(),
        loadTelegramConfig(),
      ]);
      if (current !== generation.current) return;
      setSite({ draft: data, baseline: data });

    } catch {
      if (current === generation.current) setFailed(true);
    } finally {
      if (current === generation.current) setLoading(false);
    }
  };
  useEffect(() => {
    for (const key of ['captcha_enabled','captcha_type','ip']) localStorage.removeItem('vite_config_'+key);
    void loadConfigs();
    return () => { generation.current++; tgLoad.current++; };
  }, []);

  const handleConfigChange = (key: string, value: string) => {
    setSite(state => {
      const draft = { ...state.draft, [key]: value };
      if (key === 'captcha_enabled' && value === 'true' && !draft.captcha_type) {
        draft.captcha_type = 'RANDOM';
      }
      return { ...state, draft };
    });
  };

  // Read back the normalized values and server-only sync state. Keep edits
  // made while the request was in flight, including an explicit empty value.
  const refreshConfigs = async (saved?: Record<string, string>) => {
    const current = ++generation.current;
    setRefreshing(true);
    try {
      let fresh: Record<string, string>;
      try {
        fresh = await getCachedConfigs();
        if (current !== generation.current) return;
        setSyncUnknown(false);
      } catch {
        if (current !== generation.current) return;
        setSyncUnknown(true);
        if (!saved) return;
        fresh = { ...originalConfigs, ...saved };
      }
      // Readbacks may advance untouched fields only. A pending draft keeps
      // both the value and the original the user actually saw.
      setSite(state => {
        const baseline = { ...fresh };
        const draft = { ...fresh };
        const base = saved ? configs : state.baseline;
        for (const { key } of CONFIG_ITEMS) {
          if (configValue(state.draft, key) === configValue(base, key)) continue;
          draft[key] = state.draft[key];
          baseline[key] = base[key];
          if (key === hours || key === capMiB) {
            baseline.protectionRevision = state.baseline.protectionRevision;
          }
        }
        return { draft, baseline };
      });
    } finally {
      if (current === generation.current) setRefreshing(false);
    }
  };

  const saveInFlight = useRef(false);
  const handleSave = async () => {
    if (failed || loading || saveInFlight.current || refreshing || !hasChanges || invalidSettings) return;
    saveInFlight.current = true;
    setSaving(true);
    const current = generation.current;
    try {
      const policy = changedKeys.includes(hours) || changedKeys.includes(capMiB);
      const response = await updateConfigs({
        ...siteEdit,
        ...(policy ? { protectionRevision: originalConfigs.protectionRevision } : {}),
      });
      if (current !== generation.current) return;
      if (response.code === 0) {
        toast.success('配置保存成功');
        
        // 清除所有配置缓存，强制下次重新获取
        clearConfigCache();
        
        if (current === generation.current) await refreshConfigs(siteEdit.changes);

        // 如果应用名称发生变化，立即更新网站配置
        if (changedKeys.includes('app_name')) {
          await updateSiteConfig().catch(() => toast.error("应用名称暂未刷新"));
        }
        
        // 触发配置更新事件，通知其他组件
        window.dispatchEvent(new CustomEvent('configUpdated', { 
          detail: { changedKeys } 
        }));
      } else {
        toast.error(response.msg || '配置未能保存，请核对后重试');
      }
    } catch (error) {
      toast.error('未收到保存结果，请先刷新核对。输入已保留。');
    } finally {
      saveInFlight.current = false;
      setSaving(false);
    }
  };

  // 保存 Telegram Bot 配置
  const handleSaveTelegram = async () => {
    if (tgVersion === null || tgReadError || tgSaveInFlight.current || !tgHasChanges) return;

    const tokenTrimmed = tgForm.botToken.trim();
    const adminChatIdTrimmed = tgForm.adminChatId.trim();
    const alertChatIdTrimmed = tgForm.alertChatId.trim();
    const normalizedBotUrl = normalizeTelegramUrl(tgForm.botUrl);
    const offlineMinutes = Number(tgForm.nodeOfflineMinutes);

    if (tokenTrimmed && !TG_TOKEN_REGEX.test(tokenTrimmed)) {
      toast.error('Bot Token 格式不正确（示例：123456789:AA...）');
      return;
    }
    if (tgForm.enabled) {
      if (!tokenTrimmed && !tgTokenConfigured) {
        toast.error('开启 Telegram Bot 时必须填写 Bot Token');
        return;
      }
      if (!TG_CHAT_ID_REGEX.test(adminChatIdTrimmed)) {
        toast.error('请填写有效的管理员 Chat ID（私聊为正整数，群组/频道为负整数）');
        return;
      }
      if (!normalizedBotUrl || !isValidTelegramUrl(normalizedBotUrl)) {
        toast.error('请填写有效的 Telegram 机器人链接（以 https://t.me/ 或 tg:// 开头）');
        return;
      }
    } else {
      if (adminChatIdTrimmed && !TG_CHAT_ID_REGEX.test(adminChatIdTrimmed)) {
        toast.error('管理员 Chat ID 格式不正确');
        return;
      }
      if (normalizedBotUrl && !isValidTelegramUrl(normalizedBotUrl)) {
        toast.error('Telegram 机器人链接必须以 https://t.me/ 或 tg:// 开头');
        return;
      }
    }

    if (alertChatIdTrimmed && !TG_CHAT_ID_REGEX.test(alertChatIdTrimmed)) {
      toast.error('告警通知目标 Chat ID 格式不正确');
      return;
    }
    if (tgForm.enabled && tgForm.nodeAlertEnabled) {
      if (!Number.isInteger(offlineMinutes) || offlineMinutes < 1 || offlineMinutes > 1440) {
        toast.error('离线告警阈值必须为 1 到 1440 之间的整数（分钟）');
        return;
      }
    }

    const cleanedChannels: TelegramChannel[] = [];
    const seenUrls = new Set<string>();
    for (let i = 0; i < tgForm.channels.length; i++) {
      const name = tgForm.channels[i].name.trim();
      const url = normalizeTelegramUrl(tgForm.channels[i].url);
      if (!name && !url) continue;
      if (!name || name.length > 40) {
        toast.error(`第 ${i + 1} 条官方频道名称需为 1–40 个字符`);
        return;
      }
      if (!url || !isValidTelegramUrl(url)) {
        toast.error(`第 ${i + 1} 条官方频道链接必须以 https://t.me/ 或 tg:// 开头`);
        return;
      }
      if (seenUrls.has(url)) {
        toast.error(`官方频道链接重复：${url}`);
        return;
      }
      seenUrls.add(url);
      cleanedChannels.push({ name, url });
    }
    if (cleanedChannels.length > 20) {
      toast.error('官方频道最多支持配置 20 条');
      return;
    }

    tgSaveInFlight.current = true;
    setTgSaving(true);
    const request = tgLoad.current;
    try {
      const payload = {
        enabled: tgForm.enabled,
        ...(tokenTrimmed ? { botToken: tokenTrimmed } : {}),
        botUrl: normalizedBotUrl,
        adminChatId: adminChatIdTrimmed,
        alertChatId: alertChatIdTrimmed,
        nodeAlertEnabled: tgForm.nodeAlertEnabled,
        nodeOfflineMinutes: Number.isInteger(offlineMinutes) && offlineMinutes >= 1 ? offlineMinutes : 5,
        channels: cleanedChannels,
      };
      const original = {
        enabled: tgOriginal.enabled,
        adminChatId: tgOriginal.adminChatId,
        alertChatId: tgOriginal.alertChatId,
        nodeAlertEnabled: tgOriginal.nodeAlertEnabled,
        nodeOfflineMinutes: Number(tgOriginal.nodeOfflineMinutes),
        channels: tgOriginal.channels,
        botUrl: tgOriginal.botUrl,
      };
      const patch = editFields<unknown>(original, payload);
      if (tokenTrimmed) {
        delete patch.original.botToken;
        patch.original.updatedTime = tgVersion;
      }
      if (Object.keys(patch.changes).length === 0) {
        setTgForm(tgOriginal);
        return;
      }
      const res = await updateTelegramAdminConfig({ ...patch, expectedVersion: tgVersion });
      if (request !== tgLoad.current) return;
      if (res.code === 0) {
        toast.success('Telegram Bot 配置已保存');
        const nextSnapshot: TelegramFormState = {
          enabled: tgForm.enabled,
          botToken: '',
          botUrl: normalizedBotUrl,
          adminChatId: adminChatIdTrimmed,
          alertChatId: alertChatIdTrimmed,
          nodeAlertEnabled: tgForm.nodeAlertEnabled,
          nodeOfflineMinutes: String(payload.nodeOfflineMinutes),
          channels: cleanedChannels,
        };
        setTgForm(nextSnapshot);
        setTgOriginal(JSON.parse(JSON.stringify(nextSnapshot)));
        await loadTelegramConfig();
        window.dispatchEvent(new CustomEvent('configUpdated', {
          detail: { changedKeys: ['telegram'] },
        }));
      } else {
        if (res.code === 409) setTgReadError(true);
        toast.error(res.msg || '保存 Telegram Bot 配置失败');
      }
    } catch {
      toast.error('保存 Telegram Bot 配置出错，请重试');
    } finally {
      tgSaveInFlight.current = false;
      setTgSaving(false);
    }
  };

  const handleTestTelegram = async (target: 'admin' | 'alert') => {
    if (tgHasChanges) {
      toast.error('请先保存当前修改后再发送测试消息');
      return;
    }
    setTgTesting(target);
    try {
      const res = await testTelegramNotification(target);
      if (res.code === 0) {
        toast.success(typeof res.data === 'string' && res.data ? res.data : '测试消息发送成功');
      } else {
        toast.error(res.msg || '测试消息发送失败');
      }
    } catch {
      toast.error('测试消息发送失败，请重试');
    } finally {
      setTgTesting(null);
    }
  };



  // 检查配置项是否应该显示（依赖检查）
  const shouldShowItem = (item: ConfigItem): boolean => {
    if (!item.dependsOn || !item.dependsValue) {
      return true;
    }
    return configs[item.dependsOn] === item.dependsValue;
  };

  // 渲染不同类型的配置项
  const renderConfigItem = (item: ConfigItem) => {
    const isChanged = changedKeys.includes(item.key);
    const problem = protectionError(item.key, configs[item.key] ?? '');
    
    switch (item.type) {
      case 'input':
        return (
          <Input
            value={configs[item.key] || ''}
            aria-label={item.label}
            isInvalid={!!problem || (item.key === "nft_dns_refresh_interval" && invalidInterval)}
            inputMode={item.key === hours || item.key === capMiB ? 'numeric' : undefined}
            errorMessage={problem || "请输入 30–3600 的整数或留空"}
            onChange={(e) => handleConfigChange(item.key, e.target.value)}
            placeholder={item.placeholder}
            variant="bordered"
            size="md"
            classNames={{
              input: "text-sm",
              inputWrapper: isChanged 
                ? "border-warning-300 data-[hover=true]:border-warning-400" 
                : ""
            }}
          />
        );

      case 'switch':
        return (
          <Switch
            isSelected={configs[item.key] === 'true'}
            onValueChange={(checked) => handleConfigChange(item.key, checked ? 'true' : 'false')}
            color="primary"
            size="md"
            classNames={{
              wrapper: isChanged ? "border-warning-300" : ""
            }}
          >
            <span className="text-sm text-gray-700 dark:text-gray-300">
              {configs[item.key] === 'true' ? '已启用' : '已禁用'}
            </span>
          </Switch>
        );

      case 'select':
        return (
          <Select
            selectedKeys={configs[item.key] ? [configs[item.key]] : []}
            onSelectionChange={(keys) => {
              const selectedKey = Array.from(keys)[0] as string;
              if (selectedKey) {
                handleConfigChange(item.key, selectedKey);
              }
            }}
            placeholder="请选择验证码类型"
            variant="bordered"
            size="md"
            classNames={{
              trigger: isChanged 
                ? "border-warning-300 data-[hover=true]:border-warning-400" 
                : ""
            }}
          >
            {item.options?.map((option) => (
              <SelectItem 
                key={option.value}
                description={option.description}
              >
                {option.label}
              </SelectItem>
            )) || []}
          </Select>
        );

      default:
        return null;
    }
  };

  if (failed) return <div role="alert">管理配置加载失败。<Button onPress={() => void loadConfigs()}>重试</Button></div>;
  if (loading) {
    return (
      
        <div className="flex items-center justify-center min-h-[400px]">
          <Spinner size="lg" label="加载配置中..." />
        </div>
      
    );
  }

  return (
    
      <div className="p-6 max-w-4xl mx-auto">
        {/* 页面标题 */}
        <div className="flex items-center gap-3 mb-6">
          <SettingsIcon className="w-8 h-8 text-primary" />
          <div>
            <h1 className="text-2xl font-bold">网站配置</h1>
            <p className="text-gray-600 dark:text-gray-400">
              管理网站基本信息、部署历史和 Telegram 通知
            </p>
          </div>
        </div>

        <Card className="shadow-md">
          <CardHeader className="pb-4">
            <div className="flex justify-between items-center w-full">
              <div>
                <h2 className="text-xl font-semibold">基本设置</h2>
                <p className="text-sm text-gray-600 dark:text-gray-400">
                  配置网站的基本信息，这些设置会影响网站的显示效果
                </p>
              </div>
              <div className="flex gap-2">

                <Button
                  color="primary"
                  startContent={<SaveIcon className="w-4 h-4" />}
                  onPress={handleSave}
                  isLoading={saving}
                  isDisabled={saving || refreshing || !hasChanges || invalidSettings}
                >
                  {saving ? '保存中...' : '保存配置'}
                </Button>
              </div>
            </div>
          </CardHeader>

          <Divider />

          <CardBody className="space-y-6 pt-6">
            {CONFIG_ITEMS.map((item, index) => {
              // 检查配置项是否应该显示
              if (!shouldShowItem(item)) {
                return null;
              }

              // 计算是否是最后一个显示的项目（用于决定是否显示分隔线）
              const remainingItems = CONFIG_ITEMS.slice(index + 1).filter(shouldShowItem);
              const isLastItem = remainingItems.length === 0;

              return (
                <div key={item.key} className="space-y-3">
                  <div className="flex flex-col gap-1">
                    <label className="text-sm font-medium text-gray-700 dark:text-gray-300">
                      {item.label}
                    </label>
                    {item.description && (
                      <p className="text-xs text-gray-500 dark:text-gray-400">
                        {item.description}
                      </p>
                    )}
                  </div>
                  
                  {/* 渲染配置项 */}
                  {renderConfigItem(item)}
                  {item.key === capMiB && <ProtectionProgress
                    revision={originalConfigs.protectionRevision} refresh={refreshConfigs} busy={saving || refreshing} />}
                  {item.key === "nft_dns_refresh_interval" && (syncUnknown || configs.nftDnsPending === "true") &&
                    <div className="flex flex-wrap items-center gap-2 text-xs text-warning">
                      <span role="status">{syncUnknown ? "暂时无法核实节点同步状态。" : "已保存，部分节点待同步，系统将自动重试。"}</span>
                      <Button size="sm" variant="light" isDisabled={saving || refreshing}
                        onPress={() => void refreshConfigs()}>刷新同步状态</Button>
                    </div>}
                  
                  {/* 分隔线 */}
                  {!isLastItem && (
                    <Divider className="mt-6" />
                  )}
                </div>
              );
            })}
          </CardBody>
        </Card>

        {/* 操作提示 */}
        {hasChanges && (
          <Card className="mt-4 bg-warning-50 dark:bg-warning-900/20 border-warning-200 dark:border-warning-800">
            <CardBody className="py-3">
              <div className="flex items-center gap-2 text-warning-700 dark:text-warning-300">
                <div className="w-2 h-2 bg-warning-500 rounded-full animate-pulse" />
                <span className="text-sm">
                  检测到配置变更，请记得保存您的修改
                </span>
              </div>
            </CardBody>
          </Card>
        )}

        {isAdmin() && <DeploymentHistoryCard />}

        {/* Telegram Bot 设置 */}
        <Card className="mt-6 shadow-md">
          <CardHeader className="pb-4">
            <div className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-3 w-full">
              <div className="flex items-center gap-3">
                <div className="w-9 h-9 rounded-lg bg-sky-100 dark:bg-sky-500/20 text-sky-600 dark:text-sky-400 flex items-center justify-center shrink-0">
                  <TelegramIcon className="w-5 h-5" />
                </div>
                <div>
                  <div className="flex flex-wrap items-center gap-2">
                    <h2 className="text-xl font-semibold">Telegram Bot 设置</h2>
                    <Chip size="sm" variant="flat" color={tgVersion === null || tgReadError ? 'warning' : tgForm.enabled ? 'success' : 'default'}>
                      {tgVersion === null || tgReadError ? '待核实' : tgForm.enabled ? '已启用' : '已关闭'}
                    </Chip>
                  </div>
                  <p className="text-sm text-gray-600 dark:text-gray-400">
                    配置只读查询机器人、节点长时间掉线告警及官方 Telegram 频道入口
                  </p>
                </div>
              </div>
            </div>
          </CardHeader>

          <Divider />

          <CardBody className="space-y-6 pt-6">
            {tgReadError && <div role="alert" className="flex items-center gap-3 text-warning-700">
              配置尚未核实，已暂停保存。
              <Button size="sm" onPress={() => void loadTelegramConfig()}>{tgVersion === null ? "重试" : "放弃草稿并重新读取"}</Button>
            </div>}
            {tgVersion === null && !tgReadError && <p>正在读取 Telegram 配置…</p>}
            {tgVersion !== null && <fieldset className="min-w-0 space-y-6" disabled={tgSaving || tgReadError}>
            {/* 总开关 */}
            <div className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-3">
              <div>
                <div className="text-sm font-medium text-gray-700 dark:text-gray-300">启用 Telegram Bot</div>
                <p className="text-xs text-gray-500 dark:text-gray-400">
                  开启后启动机器人轮询并在普通用户侧展示 Telegram Bot 绑定入口；关闭时完全停止外网请求并隐藏用户菜单
                </p>
              </div>
              <Switch
                isSelected={tgForm.enabled}
                onValueChange={(checked) => setTgForm(prev => ({ ...prev, enabled: checked }))}
                color="primary"
                size="md"
              >
                <span className="text-sm text-gray-700 dark:text-gray-300">
                  {tgForm.enabled ? '已启用' : '已禁用'}
                </span>
              </Switch>
            </div>

            {tgForm.enabled && (
              <>
                <Divider />

                {/* Bot Token */}
                <div className="space-y-2">
                  <div className="flex flex-col gap-1">
                    <label className="text-sm font-medium text-gray-700 dark:text-gray-300">Bot Token</label>
                    <p className="text-xs text-gray-500 dark:text-gray-400">
                      从 @BotFather 获取的机器人 Token，后端将使用 AES-256-GCM 加密存储
                    </p>
                  </div>
                  <Input
                    type={tgShowToken ? 'text' : 'password'}
                    value={tgForm.botToken}
                    onChange={(e) => setTgForm(prev => ({ ...prev, botToken: e.target.value }))}
                    placeholder={
                      tgTokenConfigured
                        ? `已配置（${tgTokenMask}），留空则保持不变`
                        : '请输入 Bot Token，如 123456789:AA...'
                    }
                    variant="bordered"
                    endContent={
                      <button
                        type="button"
                        onClick={() => setTgShowToken(prev => !prev)}
                        className="text-xs text-default-500 hover:text-foreground px-1 shrink-0"
                      >
                        {tgShowToken ? '隐藏' : '显示'}
                      </button>
                    }
                  />
                </div>

                {/* 管理员 Chat ID 与机器人链接 */}
                <div className="grid grid-cols-1 md:grid-cols-2 gap-4 items-start">
                  <div className="space-y-2">
                    <label className="block text-sm font-medium text-gray-700 dark:text-gray-300">管理员 Chat ID</label>
                    <Input
                      value={tgForm.adminChatId}
                      onChange={(e) => setTgForm(prev => ({ ...prev, adminChatId: e.target.value }))}
                      placeholder="例如 123456789 或 -1001234567890"
                      variant="bordered"
                      className="font-mono"
                    />
                    <p className="text-xs text-gray-500 dark:text-gray-400">
                      支持个人私聊 ID（正整数）或群组 ID（负整数，群内仅群主与群管理员可触发查询）
                    </p>
                  </div>

                  <div className="space-y-2">
                    <label className="block text-sm font-medium text-gray-700 dark:text-gray-300">Telegram 机器人链接</label>
                    <Input
                      value={tgForm.botUrl}
                      onChange={(e) => setTgForm(prev => ({ ...prev, botUrl: e.target.value }))}
                      placeholder="https://t.me/your_bot"
                      variant="bordered"
                    />
                    <p className="text-xs text-gray-500 dark:text-gray-400">
                      用户端将展示此链接用于跳转打开或一键绑定（仅支持 t.me / tg://）
                    </p>
                  </div>
                </div>

                <Divider />

                {/* 节点监控通知区块 */}
                <div className="space-y-4">
                  <div className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-3">
                    <div>
                      <div className="text-sm font-medium text-gray-700 dark:text-gray-300">节点离线监控通知</div>
                      <p className="text-xs text-gray-500 dark:text-gray-400">
                        节点持续离线超过指定时间后自动发送告警，恢复稳定在线后推送恢复通知
                      </p>
                    </div>
                    <Switch
                      isSelected={tgForm.nodeAlertEnabled}
                      onValueChange={(checked) => setTgForm(prev => ({ ...prev, nodeAlertEnabled: checked }))}
                      color="primary"
                      size="md"
                    >
                      <span className="text-sm text-gray-700 dark:text-gray-300">
                        {tgForm.nodeAlertEnabled ? '已启用' : '已禁用'}
                      </span>
                    </Switch>
                  </div>

                  {tgForm.nodeAlertEnabled && (
                    <div className="grid grid-cols-1 md:grid-cols-2 gap-4 items-start rounded-xl border border-divider bg-default-50 dark:bg-default-100/40 p-4">
                      <div className="space-y-2">
                        <label className="block text-sm font-medium text-gray-700 dark:text-gray-300">离线告警阈值（分钟）</label>
                        <Input
                          type="number"
                          min={1}
                          max={1440}
                          value={tgForm.nodeOfflineMinutes}
                          onChange={(e) => setTgForm(prev => ({ ...prev, nodeOfflineMinutes: e.target.value }))}
                          placeholder="5"
                          variant="bordered"
                        />
                        <p className="text-xs text-gray-500 dark:text-gray-400">
                          节点持续离线超过此时长后推送告警（范围 1–1440 分钟）
                        </p>
                      </div>

                      <div className="space-y-2">
                        <label className="block text-sm font-medium text-gray-700 dark:text-gray-300">告警通知目标 Chat ID（可选）</label>
                        <Input
                          value={tgForm.alertChatId}
                          onChange={(e) => setTgForm(prev => ({ ...prev, alertChatId: e.target.value }))}
                          placeholder="留空复用管理员 Chat ID"
                          variant="bordered"
                          className="font-mono"
                        />
                        <p className="text-xs text-gray-500 dark:text-gray-400">
                          留空则发送至上方管理员 Chat ID；可填群组或频道 ID（如 -100...，需先将机器人设为管理员）
                        </p>
                      </div>
                    </div>
                  )}
                </div>

                <Divider />

                {/* 官方 Telegram 频道配置 */}
                <div className="space-y-3">
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <div>
                      <div className="text-sm font-medium text-gray-700 dark:text-gray-300">
                        官方 Telegram 频道配置
                        <span className="ml-2 text-xs text-default-500 font-normal">
                          ({tgForm.channels.length} / 20)
                        </span>
                      </div>
                      <p className="text-xs text-gray-500 dark:text-gray-400">
                        开启后普通用户在「Telegram Bot」页可查看并点击加入；未配置任何频道时用户端不展示该板块
                      </p>
                    </div>
                    <Button
                      size="sm"
                      variant="flat"
                      color="primary"
                      isDisabled={tgForm.channels.length >= 20}
                      onPress={() =>
                        setTgForm(prev => ({
                          ...prev,
                          channels: [...prev.channels, { name: '', url: '' }],
                        }))
                      }
                    >
                      + 添加频道
                    </Button>
                  </div>

                  {tgForm.channels.length === 0 ? (
                    <div className="rounded-lg border border-dashed border-divider px-4 py-4 text-xs text-default-500 text-center">
                      暂未配置官方频道，可点击右上角「+ 添加频道」添加公告频道或交流群
                    </div>
                  ) : (
                    <div className="space-y-2.5">
                      {tgForm.channels.map((channel, index) => (
                        <div
                          key={index}
                          className="flex flex-col sm:flex-row items-stretch sm:items-center gap-2 rounded-xl border border-divider bg-default-50 dark:bg-default-100/40 p-3"
                        >
                          <Input
                            size="sm"
                            variant="bordered"
                            aria-label={`第 ${index + 1} 个频道名称`}
                            placeholder="频道名称，如 官方公告频道"
                            value={channel.name}
                            onChange={(e) =>
                              setTgForm(prev => ({
                                ...prev,
                                channels: prev.channels.map((item, i) =>
                                  i === index ? { ...item, name: e.target.value } : item
                                ),
                              }))
                            }
                            className="sm:w-1/3"
                          />
                          <Input
                            size="sm"
                            variant="bordered"
                            aria-label={`第 ${index + 1} 个频道链接`}
                            placeholder="https://t.me/your_channel"
                            value={channel.url}
                            onChange={(e) =>
                              setTgForm(prev => ({
                                ...prev,
                                channels: prev.channels.map((item, i) =>
                                  i === index ? { ...item, url: e.target.value } : item
                                ),
                              }))
                            }
                            className="sm:flex-1"
                          />
                          <Button
                            size="sm"
                            color="danger"
                            variant="flat"
                            className="shrink-0"
                            onPress={() =>
                              setTgForm(prev => ({
                                ...prev,
                                channels: prev.channels.filter((_, i) => i !== index),
                              }))
                            }
                          >
                            删除
                          </Button>
                        </div>
                      ))}
                    </div>
                  )}
                </div>
              </>
            )}

            <Divider />

            {/* 底部操作栏 */}
            <div className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-3">
              <div className="flex flex-wrap items-center gap-2">
                {tgForm.enabled && (
                  <>
                    <Button
                      size="sm"
                      variant="flat"
                      color="secondary"
                      isLoading={tgTesting === 'admin'}
                      isDisabled={tgTesting !== null}
                      onPress={() => void handleTestTelegram('admin')}
                    >
                      {tgForm.nodeAlertEnabled && tgForm.alertChatId.trim() ? '测试管理员通知' : '发送测试消息'}
                    </Button>
                    {tgForm.nodeAlertEnabled && tgForm.alertChatId.trim() && (
                      <Button
                        size="sm"
                        variant="flat"
                        color="warning"
                        isLoading={tgTesting === 'alert'}
                        isDisabled={tgTesting !== null}
                        onPress={() => void handleTestTelegram('alert')}
                      >
                        测试告警目标
                      </Button>
                    )}
                  </>
                )}
              </div>

              <div className="flex items-center gap-3 justify-end">
                {tgHasChanges && (
                  <span className="text-xs text-warning-600 dark:text-warning-400">
                    Telegram 配置有未保存修改
                  </span>
                )}
                <Button
                  color="primary"
                  startContent={<SaveIcon className="w-4 h-4" />}
                  onPress={() => void handleSaveTelegram()}
                  isLoading={tgSaving}
                  isDisabled={tgSaving || tgReadError || !tgHasChanges}
                >
                  {tgSaving ? '保存中...' : '保存 Telegram 配置'}
                </Button>
              </div>
            </div>
          </fieldset>}
          </CardBody>
        </Card>
      </div>
  );
}
