import { editFields } from '@/hooks/use-edit-session';
import { useEffect, useRef, useState } from 'react';
import { useNavigate } from 'react-router-dom';
import { Button } from '@heroui/button';
import { Card, CardBody, CardHeader } from '@heroui/card';
import { Chip } from '@heroui/chip';
import { Divider } from '@heroui/divider';
import { Input } from '@heroui/input';
import { Spinner } from '@heroui/spinner';
import { Switch } from '@heroui/switch';
import toast from 'react-hot-toast';
import {
  createTelegramBindCode,
  getTelegramStatus,
  TelegramBindCodeResponse,
  TelegramUserStatus,
  testTelegramUserNotify,
  unbindTelegram,
  updateTelegramUserNotify,
} from '@/api';
import { isAdmin } from '@/utils/auth';
import { writeClipboard } from '@/utils/clipboard';

const DEFAULT_NOTIFY_EXPIRE_DAYS = 3;
const DEFAULT_NOTIFY_REMAIN_FLOW_GB = 5;

const TelegramLogo = ({ className }: { className?: string }) => (
  <svg className={className} viewBox="0 0 24 24" fill="currentColor" aria-hidden="true">
    <path d="M11.944 0A12 12 0 0 0 0 12a12 12 0 0 0 12 12 12 12 0 0 0 12-12A12 12 0 0 0 12 0a12 12 0 0 0-.056 0zm4.962 7.224c.1-.002.321.023.465.14a.506.506 0 0 1 .171.325c.016.093.036.306.02.472-.18 1.898-.962 6.502-1.36 8.627-.168.9-.499 1.201-.82 1.23-.696.065-1.225-.46-1.9-.902-1.056-.693-1.653-1.124-2.678-1.8-1.185-.78-.417-1.21.258-1.91.177-.184 3.247-2.977 3.307-3.23.007-.032.014-.15-.056-.212s-.174-.041-.249-.024c-.106.024-1.793 1.14-5.061 3.345-.48.33-.913.49-1.302.48-.428-.008-1.252-.241-1.865-.44-.752-.245-1.349-.374-1.297-.789.027-.216.325-.437.893-.663 3.498-1.524 5.83-2.529 6.998-3.014 3.332-1.386 4.025-1.627 4.476-1.635z" />
  </svg>
);

const isSafeTelegramUrl = (url?: string): url is string =>
  Boolean(url && (url.startsWith('https://t.me/') || url.startsWith('tg://')));

const formatCountdown = (seconds: number): string => {
  const safe = Math.max(0, seconds);
  const m = String(Math.floor(safe / 60)).padStart(2, '0');
  const s = String(safe % 60).padStart(2, '0');
  return `${m}:${s}`;
};

const formatBoundTime = (ts?: number): string => {
  if (!ts) return '';
  try {
    return new Date(ts).toLocaleString('zh-CN');
  } catch {
    return '';
  }
};

export default function TelegramPage() {
  const navigate = useNavigate();
  const [loading, setLoading] = useState(true);
  const [failed, setFailed] = useState(false);
  const [status, setStatus] = useState<TelegramUserStatus | null>(null);

  // 方案 B：一键绑定码 + 倒计时 + 轮询
  const [bindCode, setBindCode] = useState<TelegramBindCodeResponse | null>(null);
  const [secondsLeft, setSecondsLeft] = useState(0);
  const [generatingCode, setGeneratingCode] = useState(false);

  const [unbinding, setUnbinding] = useState(false);

  // 通知与提醒配置
  const [notifyForm, setNotifyForm] = useState({
    enabled: false,
    expireDays: '3',
    remainFlowGb: '5',
  });
  const [notifyOriginal, setNotifyOriginal] = useState({
    enabled: false,
    expireDays: '3',
    remainFlowGb: '5',
  });
  const [savingNotify, setSavingNotify] = useState(false);
  const [testingNotify, setTestingNotify] = useState(false);
  const notifyInitializedRef = useRef(false);
  const notifyRequest = useRef(0);
  const savingRef = useRef(false);
  const unbindRef = useRef(false);
  const boundRef = useRef<boolean | null>(null);

  const notifyHasChanges =
    notifyForm.enabled !== notifyOriginal.enabled ||
    notifyForm.expireDays !== notifyOriginal.expireDays ||
    notifyForm.remainFlowGb !== notifyOriginal.remainFlowGb;

  const flowThreshold = Number(notifyForm.remainFlowGb.trim() || DEFAULT_NOTIFY_REMAIN_FLOW_GB);
  const flowStages = Number.isInteger(flowThreshold) && flowThreshold >= 1 && flowThreshold <= 10000
    ? [...new Set([flowThreshold, Math.floor(flowThreshold / 2), 0])]
        .map(value => value === 0 ? '耗尽' : String(value) + ' GB').join('、')
    : '';

  const mountedRef = useRef(true);

  useEffect(() => {
    mountedRef.current = true;
    return () => {
      mountedRef.current = false;
      notifyRequest.current++;
    };
  }, []);

  useEffect(() => {
    if (isAdmin()) {
      toast('管理员请在「网站配置」页底部配置 Telegram Bot');
      navigate('/config', { replace: true });
      return;
    }
    void loadStatus();
  }, [navigate]);

  const loadStatus = async (silent = false, syncNotify = false) => {
    const request = ++notifyRequest.current;
    if (!silent) {
      setLoading(true);
      setFailed(false);
    }
    try {
      const res = await getTelegramStatus();
      if (!mountedRef.current || request !== notifyRequest.current) return;
      if (res.code === 0 && res.data) {
        const prevBound = boundRef.current;
        const isNowBound = Boolean(res.data.bound);
        boundRef.current = isNowBound;

        setStatus(res.data);
        if (isNowBound) {
          setBindCode(null);
          setSecondsLeft(0);
        }
        const snapshot = {
          enabled: isNowBound && Boolean(res.data.notifyEnabled),
          expireDays: String(res.data.notifyExpireDays ?? DEFAULT_NOTIFY_EXPIRE_DAYS),
          remainFlowGb: String(res.data.notifyRemainFlowGb ?? DEFAULT_NOTIFY_REMAIN_FLOW_GB),
        };
        if (!silent || syncNotify || !notifyInitializedRef.current || !isNowBound || prevBound !== isNowBound) {
          setNotifyForm(snapshot);
          setNotifyOriginal(snapshot);
          notifyInitializedRef.current = true;
        }
      } else if (!silent) {
        setFailed(true);
      }
    } catch {
      if (!mountedRef.current || request !== notifyRequest.current) return;
      if (!silent) setFailed(true);
    } finally {
      if (!mountedRef.current || request !== notifyRequest.current) return;
      if (!silent) setLoading(false);
    }
  };

  // 倒计时每秒递减
  useEffect(() => {
    if (!bindCode || secondsLeft <= 0) return;
    const timer = window.setInterval(() => {
      setSecondsLeft(prev => {
        if (prev <= 1) {
          setBindCode(null);
          return 0;
        }
        return prev - 1;
      });
    }, 1000);
    return () => window.clearInterval(timer);
  }, [bindCode, secondsLeft > 0]);

  // 绑定码有效期间每 3 秒静默轮询状态
  useEffect(() => {
    if (!bindCode || secondsLeft <= 0 || status?.bound) return;
    const poll = window.setInterval(() => {
      void loadStatus(true);
    }, 3000);
    return () => window.clearInterval(poll);
  }, [bindCode, secondsLeft > 0, status?.bound]);

  const handleCopy = async (text: string, label: string) => {
    try {
      await writeClipboard(text);
      toast.success(`已复制${label}`);
    } catch {
      toast.error('复制失败');
    }
  };

  const handleGenerateBindCode = async () => {
    setGeneratingCode(true);
    try {
      const res = await createTelegramBindCode();
      if (res.code === 0 && res.data?.code) {
        setBindCode(res.data);
        setSecondsLeft(res.data.expiresInSeconds || 300);
        toast.success('已生成一次性绑定链接，请在 5 分钟内前往 Telegram 完成绑定');
      } else {
        toast.error(res.msg || '生成绑定链接失败');
      }
    } catch {
      toast.error('生成绑定链接失败，请重试');
    } finally {
      setGeneratingCode(false);
    }
  };

  const handleUnbind = async () => {
    if (unbindRef.current || savingRef.current) return;
    if (!window.confirm('解除绑定后，该 Telegram 账号将立即失去查询面板数据的权限。确定继续？')) {
      return;
    }
    unbindRef.current = true;
    setUnbinding(true);
    try {
      const res = await unbindTelegram();
      if (res.code === 0) {
        toast.success('已解除 Telegram 绑定');
        setBindCode(null);
        setSecondsLeft(0);
        setNotifyForm(prev => ({ ...prev, enabled: false }));
        setNotifyOriginal(prev => ({ ...prev, enabled: false }));
        await loadStatus(true, true);
      } else {
        toast.error(res.msg || '解除绑定失败');
      }
    } catch {
      toast.error('解除绑定失败，请重试');
    } finally {
      unbindRef.current = false;
      setUnbinding(false);
    }
  };

  const handleSaveNotify = async () => {
    if (savingRef.current || unbindRef.current || !notifyHasChanges || !status?.bound || !status.chatId) return;
    const expireRaw = notifyForm.expireDays.trim();
    const flowRaw = notifyForm.remainFlowGb.trim();
    const expireDays = expireRaw === '' ? DEFAULT_NOTIFY_EXPIRE_DAYS : Number(expireRaw);
    const remainFlowGb = flowRaw === '' ? DEFAULT_NOTIFY_REMAIN_FLOW_GB : Number(flowRaw);

    if (notifyForm.enabled) {
      if (!Number.isInteger(expireDays) || expireDays < 1 || expireDays > 365) {
        toast.error('到期时间提醒阈值必须为 1 到 365 之间的整数（天）');
        return;
      }
      if (!Number.isInteger(remainFlowGb) || remainFlowGb < 1 || remainFlowGb > 10000) {
        toast.error('剩余流量提醒阈值必须为 1 到 10000 之间的整数（GB）');
        return;
      }
    }

    const payload = {
      notifyEnabled: notifyForm.enabled,
      notifyExpireDays:
        Number.isInteger(expireDays) && expireDays >= 1 && expireDays <= 365
          ? expireDays
          : DEFAULT_NOTIFY_EXPIRE_DAYS,
      notifyRemainFlowGb:
        Number.isInteger(remainFlowGb) && remainFlowGb >= 1 && remainFlowGb <= 10000
          ? remainFlowGb
          : DEFAULT_NOTIFY_REMAIN_FLOW_GB,
    };

    const patch = editFields<number | boolean>({
      notifyEnabled: notifyOriginal.enabled,
      notifyExpireDays: Number(notifyOriginal.expireDays),
      notifyRemainFlowGb: Number(notifyOriginal.remainFlowGb),
    }, payload);
    if (Object.keys(patch.changes).length === 0) {
      setNotifyForm(notifyOriginal);
      return;
    }
    savingRef.current = true;
    setSavingNotify(true);
    try {
      const res = await updateTelegramUserNotify({
        ...patch,
        expectedChatId: status.chatId,
        expectedBoundTime: status.boundTime ?? 0,
      });
      if (!mountedRef.current) return;
      if (res.code === 0) {
        toast.success('通知与提醒设置已保存');
        const nextSnapshot = {
          enabled: payload.notifyEnabled,
          expireDays: String(payload.notifyExpireDays),
          remainFlowGb: String(payload.notifyRemainFlowGb),
        };
        setNotifyForm(nextSnapshot);
        setNotifyOriginal(nextSnapshot);
        await loadStatus(true, true);
      } else {
        toast.error(res.msg || '保存提醒设置失败');
      }
    } catch {
      toast.error('保存提醒设置失败，请重试');
    } finally {
      savingRef.current = false;
      setSavingNotify(false);
    }
  };

  const handleTestNotify = async () => {
    if (notifyHasChanges) {
      toast.error('请先保存当前修改后再发送测试提醒');
      return;
    }
    setTestingNotify(true);
    try {
      const res = await testTelegramUserNotify();
      if (res.code === 0) {
        toast.success(typeof res.data === 'string' && res.data ? res.data : '测试提醒已发送，请查看 Telegram 私聊');
      } else {
        toast.error(res.msg || '发送测试提醒失败');
      }
    } catch {
      toast.error('发送测试提醒失败，请重试');
    } finally {
      setTestingNotify(false);
    }
  };

  if (loading) {
    return (
      <div className="flex items-center justify-center min-h-[400px]">
        <Spinner size="lg" label="加载 Telegram 状态中..." />
      </div>
    );
  }

  if (failed) {
    return (
      <div className="p-6 max-w-4xl mx-auto">
        <Card className="border border-divider shadow-sm">
          <CardBody className="flex flex-col sm:flex-row items-center justify-between gap-4 py-6">
            <p className="text-sm text-danger">Telegram 状态加载失败，请检查网络后重试。</p>
            <Button size="sm" color="primary" onPress={() => void loadStatus()}>
              重试
            </Button>
          </CardBody>
        </Card>
      </div>
    );
  }

  if (!status?.enabled) {
    return (
      <div className="p-4 sm:p-6 max-w-4xl mx-auto">
        <Card className="border border-divider shadow-sm">
          <CardBody className="py-12 text-center space-y-2">
            <TelegramLogo className="w-10 h-10 text-default-400 mx-auto" />
            <h1 className="text-lg font-semibold text-foreground">管理员暂未启用 Telegram Bot 功能</h1>
            <p className="text-sm text-default-500">如需通过 Telegram 查询个人流量或转发信息，请联系管理员开启。</p>
          </CardBody>
        </Card>
      </div>
    );
  }

  const botLink = isSafeTelegramUrl(status.botUrl)
    ? status.botUrl
    : status.botUsername
      ? `https://t.me/${status.botUsername}`
      : undefined;
  const channels = (status.channels || []).filter(ch => isSafeTelegramUrl(ch.url));
  const notifySwitchOn = Boolean(status.bound && notifyForm.enabled);

  return (
    <div className="p-4 sm:p-6 max-w-4xl mx-auto space-y-6">
      {/* 页面标题 */}
      <div className="flex items-center gap-3">
        <div className="w-10 h-10 rounded-xl bg-sky-100 dark:bg-sky-500/20 text-sky-600 dark:text-sky-400 flex items-center justify-center shrink-0">
          <TelegramLogo className="w-6 h-6" />
        </div>
        <div>
          <h1 className="text-2xl font-bold text-foreground">Telegram Bot</h1>
          <p className="text-sm text-default-500">绑定 Telegram 后，可在机器人中只读查询个人账号流量、授权隧道与转发状态</p>
        </div>
      </div>

      {/* 卡片 1：机器人入口与绑定状态 */}
      <Card className="shadow-md border border-divider">
        <CardHeader className="pb-3">
          <div className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-3 w-full">
            <div className="space-y-1">
              <div className="flex flex-wrap items-center gap-2">
                <h2 className="text-lg font-semibold text-foreground">绑定与机器人入口</h2>
                <Chip
                  size="sm"
                  variant="flat"
                  color={status.bound ? 'success' : 'default'}
                >
                  {status.bound ? '已绑定' : '未绑定'}
                </Chip>
                {status.bound && status.chatId && (
                  <Chip size="sm" variant="bordered" className="font-mono">
                    Chat ID: {status.chatId}
                  </Chip>
                )}
              </div>
              {status.bound && status.boundTime && (
                <p className="text-xs text-default-500">绑定时间：{formatBoundTime(status.boundTime)}</p>
              )}
            </div>

            {botLink && (
              <div className="flex flex-wrap items-center gap-2 shrink-0">
                <Button
                  as="a"
                  href={botLink}
                  target="_blank"
                  rel="noopener noreferrer"
                  size="sm"
                  color="primary"
                  variant="flat"
                >
                  打开 Telegram 机器人
                </Button>
                <Button
                  size="sm"
                  variant="bordered"
                  onPress={() => void handleCopy(botLink, '机器人链接')}
                >
                  复制链接
                </Button>
              </div>
            )}
          </div>
        </CardHeader>

        <Divider />

        <CardBody className="space-y-5 pt-5">
          {/* 主推绑定区：方案 B 一键绑定 */}
          <div className="space-y-3">
            <div className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-3">
              <div>
                <h3 className="text-sm font-semibold text-foreground">一键绑定（推荐）</h3>
                <p className="text-xs text-default-500">
                  生成 5 分钟有效的一次性安全绑定链接，跳转到 Telegram 点击 Start 后页面将自动刷新绑定状态。
                </p>
              </div>
              <div className="flex flex-wrap items-center gap-2 shrink-0">
                <Button
                  color="primary"
                  size="sm"
                  isLoading={generatingCode}
                  onPress={() => void handleGenerateBindCode()}
                >
                  {status.bound ? '重新一键绑定' : '一键绑定 Telegram'}
                </Button>
                {status.bound && (
                  <Button
                    color="danger"
                    variant="flat"
                    size="sm"
                    isLoading={unbinding}
                    isDisabled={savingNotify || unbinding}
                    onPress={() => void handleUnbind()}
                  >
                    解除绑定
                  </Button>
                )}
              </div>
            </div>

            {bindCode && (
              <div className="rounded-xl border border-primary-200 dark:border-primary-800 bg-primary-50/60 dark:bg-primary-900/20 p-4 space-y-3">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div className="flex items-center gap-2">
                    <span className="w-2 h-2 rounded-full bg-primary animate-pulse" />
                    <span className="text-sm font-medium text-foreground">等待 Telegram 确认绑定…</span>
                  </div>
                  <Chip size="sm" color="warning" variant="flat" className="font-mono">
                    剩余有效期 {formatCountdown(secondsLeft)}
                  </Chip>
                </div>

                <div className="flex flex-wrap items-center gap-2">
                  {isSafeTelegramUrl(bindCode.deepLink) && (
                    <Button
                      as="a"
                      href={bindCode.deepLink}
                      target="_blank"
                      rel="noopener noreferrer"
                      color="primary"
                      size="sm"
                    >
                      打开 Telegram 完成绑定
                    </Button>
                  )}
                  <Button
                    size="sm"
                    variant="flat"
                    onPress={() => void handleCopy(`/start ${bindCode.code}`, '绑定指令')}
                  >
                    复制 /start 指令
                  </Button>
                  <Button
                    size="sm"
                    variant="light"
                    onPress={() => void loadStatus(true)}
                  >
                    刷新状态
                  </Button>
                </div>

                <div className="text-xs text-default-600 dark:text-default-400 space-y-1">
                  <p>若点击上方按钮未自动触发，可打开机器人并发送以下一次性指令：</p>
                  <code className="block w-full rounded-md bg-white/80 dark:bg-black/40 border border-divider px-3 py-2 font-mono text-xs select-all break-all">
                    /start {bindCode.code}
                  </code>
                </div>
              </div>
            )}
          </div>

          <Divider />


          {/* 只读能力说明 */}
          <div className="rounded-lg bg-default-100 dark:bg-default-100/40 px-4 py-3 text-xs text-default-600 dark:text-default-400 leading-relaxed">
            <span className="font-medium text-foreground">可用只读指令：</span>
            绑定后在私聊中发送 <code className="font-mono text-primary">/start</code> 或 <code className="font-mono text-primary">/menu</code> 即可使用内联菜单，或直接发送 <code className="font-mono text-primary">/account</code>（查询个人套餐、流量与到期时间）、<code className="font-mono text-primary">/forwards</code>（查看已建转发规则）。Bot 不会执行任何修改或删除操作。
          </div>
        </CardBody>
      </Card>

      {/* 卡片 2：通知与提醒 */}
      <Card className="shadow-md border border-divider">
        <CardHeader className="pb-3">
          <div className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-3 w-full">
            <div className="space-y-1">
              <div className="flex flex-wrap items-center gap-2">
                <h2 className="text-lg font-semibold text-foreground">通知与提醒</h2>
                <Chip
                  size="sm"
                  variant="flat"
                  color={notifySwitchOn ? 'success' : 'default'}
                >
                  {notifySwitchOn ? '已开启' : '已关闭'}
                </Chip>
              </div>
              <p className="text-xs text-default-500">
                账号和每条隧道授权分别发送私聊提醒。流量和到期时间同时达到提醒档位时，会分别发送。
              </p>
            </div>
            <Switch
              isSelected={notifySwitchOn}
              isDisabled={!status.bound || savingNotify || unbinding}
              onValueChange={(checked) => setNotifyForm(prev => ({ ...prev, enabled: checked }))}
              color="primary"
              size="md"
              className="shrink-0"
            >
              <span className="text-sm text-default-700 dark:text-default-300">
                {notifySwitchOn ? '已启用' : '已关闭'}
              </span>
            </Switch>
          </div>
        </CardHeader>

        <Divider />

        <CardBody className="space-y-4 pt-4">
          {!status.bound ? (
            <div className="rounded-xl border border-dashed border-divider px-4 py-5 text-xs text-default-500 text-center">
              请先在上方完成 Telegram 绑定，绑定后即可开启通知与提醒功能。
            </div>
          ) : (
            <>
              {notifyForm.enabled && (
                <div className="grid grid-cols-1 md:grid-cols-2 gap-4 items-start rounded-xl border border-divider bg-default-50 dark:bg-default-100/40 p-4">
                  <div className="space-y-2">
                    <label className="block text-sm font-medium text-foreground">到期时间提醒阈值（天）</label>
                    <Input
                      type="number"
                      isDisabled={savingNotify || unbinding}
                      min={1}
                      max={365}
                      value={notifyForm.expireDays}
                      onChange={(e) => setNotifyForm(prev => ({ ...prev, expireDays: e.target.value }))}
                      placeholder="3"
                      variant="bordered"
                    />
                    <p className="text-xs text-default-500">
                      从到期前设定天数起，每 24 小时提醒一次，到期时再提醒一次。留空默认 3 天，可填 1–365 天。
                    </p>
                  </div>

                  <div className="space-y-2">
                    <label className="block text-sm font-medium text-foreground">剩余流量提醒阈值（GB）</label>
                    <Input
                      type="number"
                      isDisabled={savingNotify || unbinding}
                      min={1}
                      max={10000}
                      value={notifyForm.remainFlowGb}
                      onChange={(e) => setNotifyForm(prev => ({ ...prev, remainFlowGb: e.target.value }))}
                      placeholder="5"
                      variant="bordered"
                    />
                    <p className="text-xs text-default-500">
                      剩余流量达到设定值、半值（向下取整）或耗尽时提醒。留空默认 5 GB，可填 1–10000 GB。
                      {flowStages && <span className="block">当前档位：{flowStages}</span>}
                    </p>
                  </div>
                </div>
              )}

              <div className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-3 pt-1">
                <div className="flex flex-wrap items-center gap-2">
                  {notifyForm.enabled && (
                    <Button
                      size="sm"
                      variant="flat"
                      color="secondary"
                      isLoading={testingNotify}
                      isDisabled={savingNotify}
                      onPress={() => void handleTestNotify()}
                    >
                      测试通知与提醒
                    </Button>
                  )}
                </div>

                <div className="flex items-center gap-3 justify-end">
                  {notifyHasChanges && (
                    <span className="text-xs text-warning-600 dark:text-warning-400">
                      提醒设置已修改，请保存
                    </span>
                  )}
                  <Button
                    size="sm"
                    color="primary"
                    isLoading={savingNotify}
                    isDisabled={savingNotify || unbinding || !notifyHasChanges}
                    onPress={() => void handleSaveNotify()}
                  >
                    {savingNotify ? '保存中...' : '保存提醒设置'}
                  </Button>
                </div>
              </div>
            </>
          )}
        </CardBody>
      </Card>

      {/* 卡片 3：官方 Telegram 频道（条件渲染） */}
      {channels.length > 0 && (
        <Card className="shadow-md border border-divider">
          <CardHeader className="pb-3">
            <div>
              <h2 className="text-lg font-semibold text-foreground">官方 Telegram 频道</h2>
              <p className="text-xs text-default-500">关注官方频道或加入交流群组，及时获取通知与使用说明</p>
            </div>
          </CardHeader>
          <Divider />
          <CardBody className="pt-4">
            <div className="grid grid-cols-1 md:grid-cols-2 gap-3">
              {channels.map((channel, index) => (
                <div
                  key={`${channel.url}-${index}`}
                  className="flex items-center justify-between gap-3 rounded-xl border border-divider bg-default-50 dark:bg-default-100/40 px-4 py-3"
                >
                  <div className="flex items-center gap-3 min-w-0">
                    <div className="w-9 h-9 rounded-full bg-sky-100 dark:bg-sky-500/20 text-sky-600 dark:text-sky-400 flex items-center justify-center shrink-0">
                      <TelegramLogo className="w-5 h-5" />
                    </div>
                    <div className="min-w-0">
                      <div className="text-sm font-medium text-foreground truncate">{channel.name}</div>
                      <div className="text-xs text-default-500 font-mono truncate">{channel.url}</div>
                    </div>
                  </div>
                  <Button
                    as="a"
                    href={channel.url}
                    target="_blank"
                    rel="noopener noreferrer"
                    size="sm"
                    color="primary"
                    variant="flat"
                    className="shrink-0"
                  >
                    加入频道
                  </Button>
                </div>
              ))}
            </div>
          </CardBody>
        </Card>
      )}
    </div>
  );
}
