import { RuntimeDetail, type RuleState } from "@/components/rule-status";
import { useEffect, useRef, useState } from 'react';
import { createPortal } from 'react-dom';
import { Modal, ModalBody, ModalContent, ModalFooter, ModalHeader } from '@heroui/modal';
import { Button } from '@heroui/button';
import { Chip } from '@heroui/chip';
import { Spinner } from '@heroui/spinner';
import toast from 'react-hot-toast';
import {
  getEngineOperationStatus,
  retryEngineOperation,
  rollbackEngineOperation,
} from '@/api';
import { EngineDomainStatus } from "./engine-domain-status";
import { SwitchProgress, type SwitchTask } from './engine-switch-progress';
import { writeClipboard } from '@/utils/clipboard';

interface EngineOperationModalProps {
  runtime?: RuleState;
  domainOwner?: { kind: "forward" | "chain"; id: number };
  isOpen: boolean;
  operationId?: string;
  ruleName?: string;
  switchTask?: SwitchTask;
  desiredEngine?: string;
  effectiveEngine?: string;
  nodeNames?: Record<number, string>;
  onClose: () => void;
  onCompleted?: () => void;
}

const OPERATION_KIND_DESC: Record<string, string> = {
  restore: '恢复先前保存的转发配置',
  create: '新建规则并首次下发到节点内核',
  deploy: '部署或重新下发转发链规则到各节点内核',
  update: '更新已有规则配置并重新下发',
  migrate_to_nft: '从 GOST 切换并迁移至 nftables 内核转发',
  resume: '恢复已暂停的规则并重新下发',
  auto_recover: '租约过期后自动恢复下发',
  lease_recover: '校验租约并恢复转发',
  chain_recover: '整链自动恢复',
  retry: '重新提交上次未确认或失败的下发操作',
  rollback: '回滚本次操作并恢复为 GOST 转发',
};

const PHASE_LABEL: Record<string, string> = {
  SWITCHING: '切换中', PLANNED: '已规划', PREPARED: '已准备', DOWNSTREAM_READY: '下游已就绪',
  ENTRY_COMMITTED: '入口已应用', APPLY_UNCONFIRMED: '待核实', CONFIRMED: '已确认',
  DRAINING: '旧连接排空中', FAILED: '下发失败', BLOCKED: '已阻断',
  ROLLED_BACK: '已回滚', DONE: '已完成',
};

export function leaseWarning(issue?: string, context: 'forward' | 'chain' | 'pending' = 'forward') {
  if (!issue) return null;
  switch (issue) {
    case "DNS_GUARD_PENDING":
      return { label: "入口保护待同步", hint: "节点重连后正在核对公开入口地址。确认前只保留原租约，保护清单同步后自动重试续租。" };
    case "USAGE_PENDING":
      return { label: "计量上报受阻", hint: "节点 /node/v2/flow/settle 计量上报积压导致续约受阻。请检查反向代理是否转发 /node/v2/flow/settle、后端日志及数据库是否完成升级迁移。" };
    case "CLOCK_ANOMALY":
      return { label: "节点时钟异常", hint: "节点检测到系统时钟回拨并已本地围栏。请先校准节点 NTP 时钟，再暂停并重新启用转发。" };
    case "CIRCUIT_OPEN":
      return { label: "自动恢复暂缓", hint: "10 分钟内已连续多次部署失败，面板将在 10 分钟后重新核实。请检查引擎进度与节点状态。" };
    case "IDENTITY_UNVERIFIED":
      return { label: "节点状态不可核实", hint: "节点状态、密钥或日志缺失或损坏。请先检查原节点工作目录与备份，避免覆盖原文件。" };
    case "INSTANCE_CHANGED":
      return { label: "节点身份待核实", hint: "当前节点的持久身份与已确认部署不一致。请检查原节点和状态目录，确认旧资源及计量归属后再接管。" };
    case "BINDING_CHANGED":
      return { label: "地址绑定待核实", hint: "当前监听、出口地址或转发配置与已确认的部署不一致。请恢复节点网卡地址或核对变更。" };
    case "CLOCK_UNCONFIRMED":
      return { label: "等待时钟核实", hint: "节点时钟样本尚未通过校验。请检查节点连接和系统时钟，条件满足后面板会重试。" };
    case "FENCED":
      return { label: "停转原因待核实", hint: "节点处于保护状态，不能自动放行。请核对原操作、停用原因和计量状态。" };
    case "AUTH_REQUIRED":
      return { label: "授权待核实", hint: "账号、隧道或额度暂不满足恢复条件。请先检查授权和到期时间。" };
    case "STANDBY_PENDING":
      return { label: "备用节点待恢复", hint: "当前路径保持不变，面板会重试恢复备用节点。" };
    case "RESTART_UNVERIFIED": {
      const hint = context === 'pending'
        ? "节点重启后原租约已失效。请先在引擎进度中核实当前操作结果。"
        : context === 'chain'
          ? "节点重启后原租约已失效。当前路径中断时，面板会在全部节点上线、计量核实后尝试恢复整链。仅备用节点受影响时保留当前路径。"
          : "节点重启后原租约已失效。面板核实授权和计量后会尝试自动恢复，也可手动暂停再启用。";
      return { label: "节点重启待核查", hint };
    }
    case "RECOVERING":
      return { label: "正在自动恢复", hint: "系统正在核查计量与授权并恢复转发。此时仍可暂停或删除规则。" };
    case "EXPIRED":
      return { label: "租约已过期", hint: context === "chain"
        ? "请检查各节点连接及计量上报。当前路径中断且满足恢复条件时，面板会尝试重建整链。"
        : "转发已中断。面板会在核实节点身份、计量和授权后尝试自动恢复。" };
    default:
      return { label: "租约待核实", hint: "未确认全部转发资源。请检查节点连接和引擎进度。" };
  }
}

export function pendingEngine(phase?: string) {
  return !!phase && ['PLANNED', 'PREPARED', 'DOWNSTREAM_READY', 'ENTRY_COMMITTED', 'APPLY_UNCONFIRMED'].includes(phase);
}

export function engineProgress(phase?: string) {
  if (!phase || ['CONFIRMED', 'DONE', 'ROLLED_BACK'].includes(phase)) return null;
  return PHASE_LABEL[phase] ?? '状态待核实';
}

const PHASE_COLOR: Record<string, 'success' | 'warning' | 'danger' | 'primary' | 'default'> = {
  CONFIRMED: 'success',
  DONE: 'success',
  ACTIVE: 'success',
  APPLY_UNCONFIRMED: 'warning',
  DRAINING: 'warning',
  PREPARED: 'primary',
  PLANNED: 'primary',
  BLOCKED: 'danger',
  DOWNSTREAM_READY: 'primary',
  ENTRY_COMMITTED: 'primary',
  FAILED: 'danger',
  ROLLED_BACK: 'default',
};

export function EngineOperationModal({
  runtime,
  domainOwner,
  isOpen,
  operationId: initialId,
  ruleName,
  switchTask,
  desiredEngine,
  effectiveEngine,
  nodeNames,
  onClose,
  onCompleted,
}: EngineOperationModalProps) {
  const [follow, setFollow] = useState<{ from: string; to: string }>();
  const operationId = initialId && follow?.from === initialId ? follow.to : initialId;
  const [loading, setLoading] = useState(false);
  const [acting, setActing] = useState(false);
  const [fetchedTask, setFetchedTask] = useState<SwitchTask>();
  const task = fetchedTask && (!switchTask || fetchedTask.updatedAt > switchTask.updatedAt) ? fetchedTask : switchTask;
  const [opData, setOpData] = useState<any>(null);
  const [nodes, setNodes] = useState<any[]>([]);
  const [resolvedEngines, setResolvedEngines] = useState<{ desired?: string; effective?: string }>({});
  const [availableActions, setAvailableActions] = useState<string[]>([]);
  const [nextRetryAt, setNextRetryAt] = useState<number>(0);
  const [error, setError] = useState<string | null>(null);
  const closeBtn = useRef<HTMLButtonElement>(null);
  // The action button disappears once the panel accepts a switch. Keep
  // keyboard focus inside the dialog so Escape still reaches the modal.
  useEffect(() => {
    if (isOpen && task?.pending && document.activeElement === document.body) {
      closeBtn.current?.focus({ preventScroll: true });
    }
  }, [isOpen, task?.pending, loading]);
  const kindBtnRef = useRef<HTMLButtonElement | null>(null);
  const [kindTipPos, setKindTipPos] = useState<{
    top: number;
    left: number;
    placement: 'bottom' | 'top';
  } | null>(null);

  const openKindTip = () => {
    const rect = kindBtnRef.current?.getBoundingClientRect();
    if (!rect) return;
    const tipW = Math.min(320, window.innerWidth - 16);
    const estH = 220;
    const left = Math.max(8, Math.min(rect.right - tipW, window.innerWidth - tipW - 8));
    if (window.innerHeight - rect.bottom - 12 < estH && rect.top > estH) {
      setKindTipPos({ top: rect.top - 8, left, placement: 'top' });
    } else {
      setKindTipPos({ top: rect.bottom + 8, left, placement: 'bottom' });
    }
  };

  const request = useRef(0);
  const actionVersion = useRef(0);
  const load = async () => {
    const id = ++request.current;
    if (!operationId) return;
    setLoading(true);
    setError(null);
    setAvailableActions([]);
    try {
      const res = await getEngineOperationStatus(operationId);
      if (id !== request.current) return;
      if (res.code === 0 && res.data?.operation?.opId === operationId) {
        setOpData(res.data.operation || null);
        setFetchedTask(res.data.switchTask);
        setNodes(Array.isArray(res.data.nodes) ? res.data.nodes : []);
        setResolvedEngines({
          desired: res.data.desiredEngine || undefined,
          effective: res.data.effectiveEngine || undefined,
        });
        setAvailableActions(Array.isArray(res.data.availableActions) ? res.data.availableActions : []);
        setNextRetryAt(typeof res.data.nextRetryAt === 'number' ? res.data.nextRetryAt : 0);
      } else {
        setError(res.msg || '获取操作详情失败');
      }
    } catch {
      if (id === request.current) setError('网络请求失败');
    } finally {
      if (id === request.current) setLoading(false);
    }
  };

  useEffect(() => {
    setActing(false);
    setLoading(false);
    setOpData(null);
    setFetchedTask(undefined);
    setNodes([]);
    setResolvedEngines({});
    setAvailableActions([]);
    setNextRetryAt(0);
    setError(null);
    setKindTipPos(null);
    if (isOpen && operationId) void load();
    return () => { request.current++; actionVersion.current++; };
  }, [isOpen, operationId, switchTask?.taskId, switchTask?.pending]);

  const shownDesired = resolvedEngines.desired || desiredEngine || '—';
  const shownEffective = resolvedEngines.effective || effectiveEngine || '—';

  const handleAction = async (rollback: boolean) => {
    if (!operationId || acting || loading || error || opData?.opId !== operationId) return;
    const id = ++actionVersion.current;
    setActing(true);
    try {
      const action = rollback ? rollbackEngineOperation : retryEngineOperation;
      const res = await action(operationId, opData.rev);
      if (id !== actionVersion.current) return;
      if (res.transportError || res.code >= 500) {
        toast.error('未收到操作回执，请核实最新状态');
        onCompleted?.();
        await load();
        return;
      }
      const nextId = res.data?.opId;
      if (!rollback && initialId && typeof nextId === 'string' && nextId && nextId !== operationId) {
        setFollow({ from: initialId, to: nextId });
        onCompleted?.();
        if (res.code === 0) toast.success('已重新提交操作');
        else if (res.code === 202) toast(res.msg || '正在核实节点状态');
        else toast.error(res.msg || '重试失败');
        return;
      }
      if (res.code === 202) {
        toast(res.msg || '正在核实节点状态');
        onCompleted?.();
        await load();
      } else if (res.code === 0) {
        toast.success(rollback ? '已迁回 GOST' : '已重新提交操作');
        onCompleted?.();
        if (rollback) onClose();
        else await load();
      } else {
        toast.error(res.msg || (rollback ? '回滚失败' : '重试失败'));
        if (res.code === 409) { onCompleted?.(); await load(); }
      }
    } catch {
      if (id === actionVersion.current) {
        onCompleted?.();
        toast.error('未收到操作回执，请核实最新状态');
        await load();
      }
    } finally {
      if (id === actionVersion.current) setActing(false);
    }
  };

  // Older engine receipts stored the numeric node reference inside the error text.
  // Match only the panel's prefixes so ports and numbers in real names stay intact.
  const displayError = (message: string) => {
    if (message.startsWith('节点回读未完整确认资源 ')) return '节点回读未完整确认所有资源';
    return message.replace(/(^|[；，]|PORT_IN_USE: )节点 #?(\d+)(?=[ ：:]|$)/g, (_, prefix, id) => {
      const name = nodeNames?.[Number(id)] || nodes.find(n => n.nodeId === Number(id))?.nodeName;
      return prefix + (name ? '节点「' + name + '」' : '节点名称未记录');
    });
  };

  const handleCopyDiag = async () => {
    const diag = {
      operationId,
      desiredEngine: shownDesired,
      effectiveEngine: shownEffective,
      phase: task?.pending ? task.phase : opData?.phase,
      switchTask: task,
      rev: opData?.rev,
      error: opData?.error,
      nodes: nodes.map((n) => ({
        nodeId: n.nodeId,
        phase: n.phase,
        ack: n.ack,
        expectedDigest: n.expectedDigest,
        actualDigest: n.actualDigest,
        error: n.error,
      })),
    };
    try {
      await writeClipboard(JSON.stringify(diag, (key, value) => key === 'nodeName' ? undefined : value, 2));
      toast.success('已复制脱敏诊断摘要');
    } catch {
      toast.error('复制失败');
    }
  };

  return (
    <>
    <Modal isOpen={isOpen} onClose={onClose} size="lg" scrollBehavior="inside">
      <ModalContent>
        <ModalHeader className="flex flex-col gap-1">
          <span>{task?.historical ? '引擎进度' : task ? '引擎切换详情' : '引擎部署操作详情'}</span>
          {ruleName && <span className="break-all text-sm font-normal text-default-500">{ruleName}</span>}
        </ModalHeader>
        <ModalBody className="space-y-4">
            <RuntimeDetail value={runtime} full />
          <SwitchProgress task={task} nodeNames={nodeNames} detail />
          {task?.pending ? (
            <div className="text-xs text-default-600">切换正在进行，入口可能短暂中断。面板将自动更新结果。</div>
          ) : !operationId ? (
            <div className="space-y-2 text-sm">
              <p>当前引擎：{effectiveEngine === 'nftables' ? 'nftables' : 'GOST'}</p>
              {!task && <p className="text-default-500">暂无引擎操作记录</p>}
            </div>
          ) : loading ? (
            <div className="flex justify-center py-8">
              <Spinner size="md" label="加载操作状态..." />
            </div>
          ) : error ? (
            <div className="text-sm text-danger">{error}</div>
          ) : opData ? (
            <>
              {task && <p className="text-xs text-default-500">{task.historical ? '最近的 nftables 部署记录' : '关联的 nftables 部署记录'}</p>}
              <div className="grid grid-cols-2 gap-3 rounded-lg border border-divider bg-default-50 dark:bg-default-100/40 p-3 text-xs">
                <div>
                  <span className="text-default-500">{task ? '部署记录' : '当前阶段'}</span>
                  <Chip size="sm" variant="flat" color={PHASE_COLOR[opData.phase] || 'default'}>
                    {PHASE_LABEL[opData.phase] || opData.phase}
                  </Chip>
                </div>
                <div className="flex items-center flex-wrap gap-1">
                  <span className="text-default-500">操作类型：</span>
                  <span className="font-medium text-foreground">{opData.operationKind}</span>
                  <button
                    ref={kindBtnRef}
                    type="button"
                    aria-label="查看操作类型说明"
                    aria-describedby={kindTipPos ? 'engine-op-kind-tooltip' : undefined}
                    onMouseEnter={openKindTip}
                    onFocus={openKindTip}
                    onClick={openKindTip}
                    onKeyDown={event => {
                      if (event.key === 'Escape' && kindTipPos) {
                        event.stopPropagation();
                        setKindTipPos(null);
                      }
                    }}
                    onMouseLeave={() => setKindTipPos(null)}
                    onBlur={() => setKindTipPos(null)}
                    className="ml-0.5 inline-flex h-4 w-4 items-center justify-center rounded-full border border-default-300 text-[10px] font-bold leading-none text-default-500 hover:border-primary hover:text-primary focus-visible:outline focus-visible:outline-primary cursor-help"
                  >
                    !
                  </button>
                </div>
                <div>
                  <span className="text-default-500">期望 / 实际引擎：</span>
                  <span className="font-mono text-foreground">
                    {shownDesired} / {shownEffective}
                  </span>
                </div>
                <div>
                  <span className="text-default-500">代次 (rev)：</span>
                  <span className="font-mono text-foreground">{opData.rev}</span>
                </div>
              </div>

              {opData.retryHint && (
                <p role="status" className="text-sm text-warning-700 dark:text-warning-300">{opData.retryHint}</p>
              )}

              {opData.phase === 'APPLY_UNCONFIRMED' && (
                <div className="rounded-lg border border-warning-200 bg-warning-50 dark:bg-warning-900/20 p-3 text-xs text-warning-700 dark:text-warning-300">
                  内核可能已应用，面板尚未收到确认回执。系统正在自动核对，无需重复保存。
                  {nextRetryAt > 0 && (
                    <div className="mt-1 text-[11px] opacity-80">
                      下次核验时间：{new Date(nextRetryAt).toLocaleTimeString()}
                    </div>
                  )}
                </div>
              )}

              {opData.error && (
                <div className="break-all rounded-lg border border-danger-200 bg-danger-50 dark:bg-danger-900/20 p-3 text-xs text-danger">
                  {displayError(opData.error)}
                </div>
              )}

              <div className="space-y-2">
                <div className="text-xs font-medium text-default-600">节点执行回执（{nodes.length}）</div>
                {nodes.map((n, index) => (
                  <div
                    key={n.nodeId ?? index}
                    className="flex flex-col gap-1 rounded-lg border border-divider px-3 py-2 text-xs"
                  >
                    <div className="flex items-center justify-between">
                      <span className="min-w-0 break-all font-medium text-foreground">
                        {nodeNames?.[n.nodeId] || n.nodeName || '节点名称未记录'}
                      </span>
                      <div className="flex items-center gap-2">
                        <Chip size="sm" variant="flat" color={n.ack ? 'success' : 'warning'}>
                          {PHASE_LABEL[n.phase] ?? n.phase}
                        </Chip>
                      </div>
                    </div>
                    {n.actualDigest && (
                      <details className="mt-1">
                        <summary className="cursor-pointer select-none text-[11px] text-default-500 hover:text-foreground">
                          查看规则摘要（SHA-256）
                        </summary>
                        <div className="mt-1 break-all rounded bg-default-100/70 px-2 py-1 font-mono text-[11px] text-default-500">
                          {n.actualDigest}
                        </div>
                      </details>
                    )}
                    {n.error && <div className="break-all text-danger">{displayError(n.error)}</div>}
                  </div>
                ))}
              </div>
            </>
          ) : null}
          {isOpen && domainOwner && !task?.pending && shownEffective === "nftables" && (
            <EngineDomainStatus key={`${domainOwner.kind}-${domainOwner.id}-${operationId || ""}`} {...domainOwner} />
          )}
        </ModalBody>
        <ModalFooter className={`flex flex-wrap gap-2 ${operationId ? 'justify-between' : 'justify-end'}`}>
          {operationId && (
            <>
              <Button size="sm" variant="flat" isDisabled={loading || acting} onPress={() => { onCompleted?.(); void load(); }}>
                刷新状态
              </Button>
              <Button size="sm" variant="flat" onPress={() => void handleCopyDiag()} isDisabled={loading || !!error || opData?.opId !== operationId}>
                复制脱敏诊断
              </Button>
            </>
          )}
          <div className="flex items-center gap-2">
            {!task?.pending && operationId && opData?.opId === operationId && availableActions.includes('rollback') && (
              <Button size="sm" color="warning" variant="flat" isLoading={acting} onPress={() => void handleAction(true)}>
                回滚为 GOST
              </Button>
            )}
            {!task?.pending && operationId && opData?.opId === operationId && availableActions.includes('retry') && (
              <Button size="sm" color="primary" isLoading={acting} onPress={() => void handleAction(false)}>
                重试下发
              </Button>
            )}
            <Button ref={closeBtn} size="sm" variant="light" onPress={onClose}>
              关闭
            </Button>
          </div>
        </ModalFooter>
      </ModalContent>
    </Modal>
    {kindTipPos && opData && typeof document !== 'undefined' && createPortal(
      <div
        id="engine-op-kind-tooltip"
        role="tooltip"
        style={{
          position: 'fixed',
          top: kindTipPos.top,
          left: kindTipPos.left,
          transform: kindTipPos.placement === 'top' ? 'translateY(-100%)' : undefined,
          zIndex: 9999,
        }}
        className="pointer-events-none w-80 max-w-[calc(100vw-1rem)] rounded-lg border border-divider bg-content1 px-3 py-2.5 text-xs leading-relaxed text-foreground shadow-large"
      >
        <div className="font-semibold text-foreground">
          操作类型说明{!OPERATION_KIND_DESC[opData.operationKind] ? `（${opData.operationKind}：引擎下发/变更操作）` : ''}
        </div>
        <div className="mt-1.5 space-y-1 border-t border-divider pt-1.5 text-[11px] text-default-500">
          {Object.entries(OPERATION_KIND_DESC).map(([k, desc]) => (
            <div key={k} className={k === opData.operationKind ? 'font-medium text-primary' : ''}>
              <span className="font-mono">{k}</span>：{desc}
              {k === opData.operationKind ? '（当前）' : ''}
            </div>
          ))}
        </div>
      </div>,
      document.body
    )}
    </>
  );
}
