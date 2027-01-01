export interface MemberState {
  nodeId: number;
  name: string;
  role: string;
  engine: string;
  purpose: string;
  generation: number;
  standby: boolean;
  online: boolean;
  state: string;
  reason: string;
  observedAt: number;
  until: number;
  leaseAt?: number;
  inventoryAt?: number;
  retryAt?: number;
  revision: number;
  applied: number;
  syncReason?: string;
}

export interface RuleState {
  desiredState: string;
  observedState: string;
  observedAt: number;
  authorityUntil: number;
  syncState: string;
  reasonCode: string;
  message: string;
  scope: string;
  mode?: string;
  phase?: string;
  draining?: number;
  steps?: MemberState[];
}

export function observed(rule: { status: number; runtime?: RuleState; nftLeaseIssue?: string }) {
  return rule.runtime ? rule.runtime.observedState === "running" : rule.status === 1 && !rule.nftLeaseIssue;
}

export function requested(rule: { status: number; runtime?: RuleState }) {
  return rule.runtime ? rule.runtime.desiredState === "enabled" : rule.status === 1;
}

export function timeLabel(ms?: number) {
  if (!ms) return "尚无记录";
  return new Date(ms).toLocaleString("zh-CN", {
    timeZone: "Asia/Shanghai", hour12: false, month: "2-digit", day: "2-digit",
    hour: "2-digit", minute: "2-digit", second: "2-digit",
  });
}

export function runLabel(value: RuleState) {
  const text = value.syncState === "confirmed"
    ? value.observedState === "running" ? "运行中" : value.desiredState === "paused" ? "已暂停" : "已停用"
    : ({ offline: "节点离线", identity: "身份待核实", stopping: "停用待确认", settlement: "等待计费",
        meter: "计量待核实", gap: "计量缺口", standby: "备用异常", protected: "保护中",
        maintenance: "维护中", candidate: "发布中", expired: "许可到期" } as Record<string, string>)[value.reasonCode] || "待核实";
  const color = value.syncState === "blocked" ? "danger" : value.syncState !== "confirmed" ? "warning"
    : value.observedState === "running" ? "success" : "default";
  return { text, color } as { text: string; color: "warning" | "danger" | "success" | "default" };
}

export function runtimeText(v: RuleState) {
  const parts = [v.message];
  if (v.reasonCode === "offline" || v.reasonCode === "identity" || v.reasonCode === "stopping") {
    if (v.observedAt) parts.push(`最后确认于 ${timeLabel(v.observedAt)}`);
    if (v.authorityUntil) parts.push(`原授权最迟 ${timeLabel(v.authorityUntil)} 到期`);
  }
  if (v.draining && v.desiredState === "enabled") parts.push("原连接排空或清理中");
  return parts.join(" · ");
}

function roleName(step: MemberState) {
  if (step.purpose === "drain") return "排空";
  if (step.purpose === "held") return "原资源";
  if (step.purpose === "candidate") return "临时激活";
  const role = ({ relay: "中继", exit: "出口", probe: "探测" } as Record<string, string>)[step.role] || "入口";
  return step.standby && role !== "探测" ? "备用" + role : role;
}

function pendingReason(m: MemberState) {
  const reason = ({
    settlement: "等待计费确认", meter: "计量待核实", identity: "身份待核实", expired: "许可已到期",
    protected: "保护中", missing: "等待恢复核实", candidate: "临时激活",
  } as Record<string, string>)[m.reason];
  if (reason) return reason;
  if (m.revision <= m.applied) return "";
  return ({
    offline: "等待重连", dependency: "等待必要下游", unconfirmed: "等待执行回执",
    receipt: "正在核对回执", repair: "等待修复核实", price: "等待费率确认", recheck: "等待核对许可",
  } as Record<string, string>)[m.syncReason || ""] || "等待同步";
}

export function RuntimeDetail({ value, full = false }: { value?: RuleState; full?: boolean }) {
  if (!value || (!full && value.reasonCode === "ok" && !value.draining)) return null;
  const { steps } = value;
  return <div className="min-w-0 space-y-2 text-xs leading-relaxed">
    <p role="status" className={value.syncState === "blocked" ? "break-words text-danger" :
        value.syncState === "pending" ? "break-words text-warning-700 dark:text-warning-400" : "break-words text-default-600"}>
      {runtimeText(value)}
    </p>
    {full && <>
      <div className="flex flex-wrap gap-x-4 gap-y-1 text-default-600">
        {value.mode && <span>{value.mode === "online" ? "在线维护" : "节点自治"}</span>}
        {!!value.observedAt && <span>最后核实 {timeLabel(value.observedAt)}</span>}
        {!!value.authorityUntil && <span>许可上限 {timeLabel(value.authorityUntil)}</span>}
      </div>
      {!!steps?.length && <details className="rounded-lg border border-divider px-3 py-2">
        <summary className="cursor-pointer font-medium">逐节点执行情况 · {steps.length} 项</summary>
        {steps.map((m, i) => <div className="mt-2 border-t border-divider pt-2" key={i}>
          <div className="flex flex-wrap justify-between gap-x-2">
            <strong className="break-all">{m.name} · {roleName(m)} · {m.engine === "gost" ? "GOST" : "nftables"}</strong>
            <span>{!m.online ? "控制离线" : m.state === "running" ? "已核实运行" : m.state === "stopped" ? "已停流" : "等待核实"}</span>
          </div>
          <div className="flex flex-wrap gap-x-3 text-default-500">
            <span>运行代 {m.generation}</span><span>已确认版本 {m.applied} / {m.revision}</span>
            {!!m.observedAt && <span>最后核实 {timeLabel(m.observedAt)}</span>}
            {!!m.until && <span>许可上限 {timeLabel(m.until)}</span>}
            {!!m.inventoryAt && <span>最近清单 {timeLabel(m.inventoryAt)}</span>}
            {!!m.leaseAt && <span>短租约核实 {timeLabel(m.leaseAt)}</span>}
            {pendingReason(m) && <span>{pendingReason(m)}</span>}
            {!!m.retryAt && <span>下次重试 {timeLabel(m.retryAt)}</span>}
          </div>
        </div>)}
      </details>}
    </>}
  </div>;
}
