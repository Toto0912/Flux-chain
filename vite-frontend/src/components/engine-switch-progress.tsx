type NodeRef = { nodeId?: number; nodeName?: string };

type NodeResult = NodeRef & {
  retired: boolean;
  reconciled?: boolean;
  problem?: string;
  ackAt?: number;
  resources?: { resourceId?: string; activeFlows: number; reason: string }[];
};

export type SwitchTask = {
  taskId: string;
  phase: string;
  target: 'gost' | 'nftables';
  pending: boolean;
  nodes: NodeResult[];
  waiting?: NodeRef & { problem: string };
  historical?: boolean;
  startedAt?: number;
  updatedAt: number;
};

const phases: Record<string, string> = {
  STOPPING_GOST: '正在停止原 GOST 服务',
  RETIRING_NFT: '正在回收原 nftables 资源',
  DEPLOYING_GOST: '正在部署并确认 GOST 服务',
  DEPLOYING_NFT: '正在部署并确认 nftables 规则',
  RESTORING_GOST: '正在恢复原 GOST 配置',
  RESTORING_NFT: '正在恢复原 nftables 配置',
  SUCCEEDED: '切换完成',
  RESTORED: '切换未生效，已恢复原配置',
  CANCELLING: '正在取消切换并暂停服务',
  CANCELLED: '切换已取消',
  FAILED: '切换失败，请核实服务状态',
};

// A dropped HTTP response is ambiguous. Only a new task for this record
// and the requested engine is evidence that a switch was accepted.
export function checkedSwitch(before: SwitchTask | undefined, after: SwitchTask | undefined, target: string) {
  if (!after || after.historical || after.taskId === before?.taskId || after.target !== target) return;
  return '未收到保存回执，已核实最新切换进度。' + (phases[after.phase] || '等待确认');
}

const problems: Record<string, string> = {
  OFFLINE: '节点离线',
  TIMEOUT: '回执超时或连接中断',
  CLEANUP_FAILED: '节点清理失败',
  UNCONFIRMED: '回执不完整',
  ACTIVE_FLOWS_REMAINING: '正在排空旧连接',
  USAGE_PENDING: '等待计量确认',
  CONNTRACK_DELETE_FAILED: '旧连接清理失败，正在重试',
  CONNTRACK_LIST_FAILED: '暂时无法读取连接状态，正在重试',
  READBACK_MISMATCH: '节点尚未确认停转，正在核实',
};

// Older panel responses can omit the entire resource list for members.
function resources(row: NodeResult) {
  return Array.isArray(row.resources) ? row.resources : [];
}

function reasons(row: NodeResult) {
  if (row.retired && row.reconciled) return '后台已核实回收';
  const result: string[] = [];
  if (row.problem) result.push(problems[row.problem] || '等待核实');
  if (resources(row).some(item => item.reason === 'USAGE_PENDING')) result.push('等待最后一笔计量确认');
  const flows = resources(row).reduce((n, item) => n + Math.max(0, item.activeFlows), 0);
  if (flows > 0) result.push(`仍有 ${flows} 条活动连接`);
  return result.join('，') || (row.retired ? '已回收' : '等待回执');
}

function nodeLabel(ref: NodeRef, names?: Record<number, string>) {
  const name = (ref.nodeId && names?.[ref.nodeId]?.trim()) || ref.nodeName?.trim();
  return name ? `节点「${name}」` : '节点名称未记录';
}

export function SwitchProgress({ task, nodeNames, detail = false }: {
  task?: SwitchTask; nodeNames?: Record<number, string>; detail?: boolean;
}) {
  if (!task || (!detail && !task.pending && !['RESTORED', 'FAILED'].includes(task.phase))) return null;
  const target = task.target === 'gost' ? 'GOST' : 'nftables';
  const source = task.target === 'gost' ? 'nftables' : 'GOST';
  const visible = (task.nodes ?? []).filter(row => task.pending ? detail || !row.retired : detail && row.retired);
  const titleClass = task.pending ? 'text-primary' : task.phase === 'SUCCEEDED' ? 'text-success-700' : 'text-warning-700';

  return (
    <section aria-label="引擎切换进度" className="mb-1 min-w-0 space-y-1 break-words rounded-lg bg-default-100/60 px-2.5 py-2 text-xs">
      <div className={titleClass} role="status">
        {task.historical && <span className="mr-2 text-default-500">迁入前记录</span>}
        <span className="font-medium">{source} → {target}</span> · {phases[task.phase] || '等待确认'}
      </div>
      {detail && !!task.startedAt && (
        <div className="text-default-500">
          开始时间 <time dateTime={new Date(task.startedAt).toISOString()}>{new Date(task.startedAt).toLocaleString()}</time>
        </div>
      )}
      {task.pending && task.waiting && (
        <div className="text-danger">{nodeLabel(task.waiting, nodeNames)} · {problems[task.waiting.problem] || '等待核实'}</div>
      )}
      {visible.map((row, nodeIndex) => (
        <div key={row.nodeId ?? `node-${nodeIndex}`} className={task.pending && row.problem ? 'text-danger' : 'text-default-600'}>
          {nodeLabel(row, nodeNames)} · {reasons(row)}
          {detail && row.ackAt && <span> · 最近回执 {new Date(row.ackAt).toLocaleTimeString()}</span>}
          {detail && resources(row).map((item, index) => (
            <div key={item.resourceId ?? index} className="break-all pl-2 text-[11px]">
              资源 {index + 1} · {problems[item.reason] || '等待确认'}{item.activeFlows >= 0 && ` · 活动连接 ${item.activeFlows}`}
            </div>
          ))}
        </div>
      ))}
    </section>
  );
}

export function cleanupSummary(raw: string | undefined, nodeNames: Record<number, string>) {
  try {
    const rows: unknown = JSON.parse(raw || '[]');
    if (Array.isArray(rows)) {
      const nodes = Array.from(new Set(rows.map(r => r?.node).filter(n => Number.isSafeInteger(n) && n > 0)));
      if (nodes.length) {
        const labels = nodes.map(id => nodeNames[id]?.trim() || '名称未记录');
        return `参与清理的节点：${labels.join('、')}`;
      }
    }
  } catch { /* Older journals may omit resource details. */ }
  return '等待面板完成同步';
}
