import { useEffect, useRef, useState } from "react";
import { Link } from "react-router-dom";
import { Button } from "@heroui/button";
import { Chip } from "@heroui/chip";
import { Modal, ModalContent, ModalHeader, ModalBody, ModalFooter } from "@heroui/modal";
import toast from "react-hot-toast";
import Network from "@/api/network";
import MaintenanceGuide from "@/components/maintenance-guide";
import { RuleState, RuntimeDetail, runLabel, timeLabel } from "@/components/rule-status";

type Mode = "online" | "autonomous";
type Selection = { userId: number; nodeId: number; to: Mode };
type Handoff = "freeze" | "pair" | "restore";
type Plan = {
  nodeId?: number; nodeName?: string; previous?: string; instance?: string; online?: boolean;
  addresses?: { entry: string; peer: string; local?: string; exit?: string };
  direct?: string[];
  stamp: string; requestId: string; phase: string; status: string; updatedAt: number; to: Mode | "";
  rules: { name: string; userName: string; entries: string[]; kind: string; intent: string; running: boolean; hosts: string[];
    engines: string[]; offline: string[]; draining: number; pending: number }[];
};
type Forecast = {
  node: string; at: number; otherEntries: boolean; limited: boolean; known: boolean; historical: boolean;
  pendingBytes?: string; unconfirmed?: string; oldest?: number;
  userLeft?: string; userBps?: number; grantLeft?: string; grantBps?: number; offlineLeft?: string; restrictedBps?: number;
  estimate: { seconds: number | null; maxSeconds: number | null; limitation?: string; cause: string; advice: string };
};
type Rule = {
  id: number; name: string; kind: string; userId: number; userName: string; tunnelName: string;
  runtime: RuleState; entries: { nodeId: number; name: string; purpose: string }[]; forecast?: Forecast;
};
type Overview = { at: number; rules: Rule[] };
const labelMode = (mode: Mode | string) => mode === "online" ? "在线维护" : "节点自治";
const tag = (kind: string) => kind === "forward" ? "普通转发" : "转发链";
const bytes = (n?: string) => n === undefined ? "待核实" : +n < 1024 ? `${n} B` :
  +n < 1048576 ? `${(+n / 1024).toFixed(1)} KiB` : `${(+n / 1048576).toFixed(2)} MiB`;
const seconds = (n: number) => n >= 3600 ? `${Math.floor(n / 3600)} 小时 ${Math.floor(n % 3600 / 60)} 分钟` :
  n >= 120 ? `${Math.floor(n / 60)} 分 ${Math.floor(n % 60)} 秒` : `${n} 秒`;
const formStyle = "max-w-full min-w-0 rounded-xl border border-divider bg-content1 px-3 py-2 text-sm outline-offset-2 focus-visible:outline-primary";
const panel = "min-w-0 space-y-3 rounded-2xl border border-divider bg-content1 p-4 shadow-sm";

function ForecastDetail({ value: f }: { value: Forecast }) {
  const h = f.estimate;
  const limit = (name: string, left?: string, rate?: number) => left !== undefined && (
    <div className="flex flex-wrap justify-between gap-x-2">
      <span>{name}可用 {bytes(left)}</span>
      <span className="tabular-nums text-default-500">{rate === undefined ? "速率待核实" : `${(rate / 1e6).toFixed(3)} Mbit/s`}</span>
    </div>
  );
  return <div className="space-y-2 rounded-xl bg-default-100/70 p-3 text-xs leading-relaxed">
    <div className="flex flex-wrap items-baseline justify-between gap-2">
      <strong className={h.seconds === 0 ? "text-danger" : h.seconds === null ? "text-default-600" : "text-primary"}>
        {h.seconds === null ? "无法可靠估算" : h.seconds === 0 ? `${h.cause}已用尽，进入保护即停流` : `${h.cause}约剩 ${seconds(h.seconds)}`}
      </strong>
      <span className="text-default-500">{!f.at ? "尚无采样" : (f.historical ? "历史采集 " : "采集于 ") + timeLabel(f.at)}</span>
    </div>
    {h.limitation && <div>{h.limitation}{h.maxSeconds !== null && ` · 已知许可上限 ${seconds(h.maxSeconds)}`}</div>}
    <div className="text-default-600">{h.advice}</div>
    <details>
      <summary className="cursor-pointer text-primary">查看估算依据</summary>
      <div className="mt-2 space-y-1">
        <p className="break-all">入口 {f.node} · 以当前时刻进入保护估算</p>
        {limit("用户余额", f.userLeft, f.userBps)}
        {limit("授权余额", f.grantLeft, f.grantBps)}
        {limit("共享保护额度", f.offlineLeft, f.restrictedBps)}
        {f.known && <div>该用户本机待确认 {bytes(f.pendingBytes)}
          {f.limited && ` · 其中受限用量 ${bytes(f.unconfirmed)}`}
          {!!f.oldest && ` · 最早应发 ${timeLabel(f.oldest)}`}
        </div>}
        {f.otherEntries && <p className="text-warning-700 dark:text-warning-400">该用户有其他入口，跨节点消费可能使余额提前用尽。</p>}
        <p className="text-default-500">已计入方向、倍率、流量模式及旧代尾量。额度按本机共享，不能将多条规则的余量相加。</p>
      </div>
    </details>
  </div>;
}

function HandoffAddresses({ plan }: { plan: Plan }) {
  const a = plan.addresses;
  if (!a) return null;
  const labels = new Map<string, string[]>();
  const add = (name: string, value?: string) => {
    if (value) labels.set(value, [...(labels.get(value) ?? []), name]);
  };
  add("入口地址", a.entry);
  add("转发地址", a.peer);
  add("转发链本机 IP", a.local);
  add("出口源 IP", a.exit);
  plan.direct?.forEach(ip => { if (!labels.has(ip)) add("原机 IP", ip); });
  return <dl className="space-y-1 rounded-xl bg-default-100 p-3 text-xs">
    {[...labels].map(([value, names]) =>
      <div key={value} className="flex flex-wrap justify-between gap-x-3">
        <dt className="text-default-600">{names.join(" / ")}</dt>
        <dd className="break-all font-medium">{value}{plan.direct?.includes(value) && "（需迁移）"}</dd>
      </div>)}
  </dl>;
}

function PlanDetail({ plan }: { plan: Plan }) {
  return <ul className="divide-y divide-divider">
    {plan.rules.map((r, i) => <li key={i} className="space-y-1 py-2">
      <strong className="break-all">{r.userName && r.userName + " · "}{r.name}</strong>
      {plan.nodeId && <span className="ml-2 text-xs text-default-500">{r.running ? "冻结前运行" : "冻结前已停止"}</span>}
      <div className="break-words text-xs">{tag(r.kind)} · {r.engines.join(" / ")} · 入口 {r.entries.join("、")}</div>
      <div className="break-words text-xs text-default-600">涉及节点 {r.hosts.join("、")} · 排空资源 {r.draining} 项 · 历史待核实流 {r.pending} 条</div>
      {r.offline.length > 0 && <p className="break-words text-xs text-warning-700 dark:text-warning-400">等待重连 · {r.offline.join("、")}</p>}
    </li>)}
  </ul>;
}

export default function OperationsPage() {
  const [snapshot, setSnapshot] = useState<Overview>();
  const [jobs, setJobs] = useState<Plan[]>([]);
  const [error, setError] = useState("");
  const [key, setKey] = useState("");
  const [machine, setMachine] = useState("");
  const [ack, setAck] = useState(false);
  const [revision, refresh] = useState(0);
  const [dialog, show] = useState<{plan: Plan; selection?: Selection; handoff?: Handoff; label: string}>();
  const [saving, setSaving] = useState(false);
  const [failure, setFailure] = useState("");
  const busy = useRef(false);
  const rules = snapshot?.rules ?? [];
  const groups = new Map<string, { userId: number; nodeId: number; name: string }>();
  const hosts = new Map<number, string>();
  for (const rule of rules) {
    for (const step of rule.runtime.steps ?? []) {
      if (step.purpose === "current" || step.purpose === "drain") hosts.set(step.nodeId, step.name);
    }
    for (const e of rule.entries) {
      if (e.purpose !== "current" && e.purpose !== "drain") continue;
      groups.set(`${rule.userId}-${e.nodeId}`, {
        userId: rule.userId, nodeId: e.nodeId, name: `${rule.userName} · ${e.name}`,
      });
    }
  }
  const selected = groups.get(key);
  const visible = rules.filter(r => !key || (r.userId === selected?.userId && r.entries.some(n => n.nodeId === selected.nodeId)));
  const active = jobs.some(j => j.phase !== "completed" && j.phase !== "frozen");

  useEffect(() => {
    let closed = false;
    let timer: ReturnType<typeof setTimeout>;
    const load = async () => {
      if (!document.hidden) {
        const [overview, status] = await Promise.all([
          Network.post<Overview>("/maintenance/overview"), Network.post<Plan[]>("/maintenance/status"),
        ]);
        if (closed) return;
        if (overview.code || status.code || !overview.data || !status.data) {
          setError("暂时无法核实最新状态，已保留上次结果。请刷新后再操作。");
        } else {
          setSnapshot(overview.data);
          setJobs(status.data);
          setError("");
        }
      }
      if (!closed) timer = setTimeout(load, active ? 2000 : 8000);
    };
    void load();
    return () => { closed = true; clearTimeout(timer); };
  }, [revision, active]);

  const preview = async (to: Mode) => {
    if (!selected || busy.current) return;
    busy.current = true;
    setSaving(true);
    const selection = {userId: selected.userId, nodeId: selected.nodeId, to};
    const result = await Network.post<Plan>("/maintenance/preview", selection);
    setSaving(false);
    busy.current = false;
    if (result.code || !result.data) return toast.error(result.msg || "暂时无法核实维护范围");
    setFailure("");
    show({ plan: result.data, label: selected.name, selection });
  };
  const openHandoff = (plan: Plan, handoff: Handoff) => {
    setAck(false);
    setFailure("");
    show({ plan, handoff, label: `${plan.nodeName} · 原实例 ${plan.previous}` });
  };
  const previewReplacement = async () => {
    if (busy.current || !hosts.has(+machine)) return;
    busy.current = true;
    setSaving(true);
    const result = await Network.post<Plan>("/maintenance/replacement", {action: "preview", nodeId: +machine});
    setSaving(false);
    busy.current = false;
    if (result.code || !result.data) return toast.error(result.msg || "无法确定换机影响范围");
    openHandoff(result.data, "freeze");
  };
  const execute = async () => {
    if (!dialog || busy.current) return;
    busy.current = true;
    setSaving(true);
    const { plan, selection, handoff } = dialog;
    const result = handoff ? await Network.post("/maintenance/replacement", {
      action: handoff, nodeId: plan.nodeId, requestId: plan.requestId, stamp: plan.stamp,
      confirmed: true, decommissioned: handoff === "pair" && ack, instance: plan.instance,
    }) : await Network.post(selection ? "/maintenance/begin" : "/maintenance/release", {
      ...(selection ?? {requestId: plan.requestId}), stamp: plan.stamp, confirmed: true,
    });
    setSaving(false);
    busy.current = false;
    refresh(v => v + 1);
    if (result.code) {
      setFailure(result.transportError ? "未收到回执，已保留原操作。请核对任务进度，重试沿用本次请求。" : result.msg || "请关闭后重新预览");
      return;
    }
    toast.success(handoff ? "换机进度已更新，请查看维护进度" : selection ? "维护请求已记录，等待节点确认" : "解冻请求已受理，等待逐段核实");
    show(undefined);
  };

  return <main className="mx-auto max-w-6xl space-y-5 px-3 py-6 text-foreground lg:px-6">
    <div className="flex flex-wrap items-center justify-between gap-3">
      <div><Link className="text-xs text-primary" to="/node">返回节点管理</Link>
        <h1 className="mt-1 text-2xl font-semibold">节点运维</h1>
      </div>
      <div className="flex flex-wrap items-center gap-2">
        <span className="text-xs text-default-500">北京时间 · {timeLabel(snapshot?.at)}</span>
        <Button size="sm" variant="flat" onPress={() => refresh(n => n + 1)}>刷新</Button>
      </div>
    </div>
    {error && <div role="alert" className="text-danger">{error}</div>}
    <section className={panel}>
      <h2 className="font-semibold">维护前检查</h2>
      <p className="text-sm text-default-600">日常面板重启无需回切。估算只供安排维护窗口，节点仍按实际许可和余额执行。</p>
      <div className="flex flex-wrap items-center gap-2">
        <select className={formStyle + " flex-1 basis-48"} aria-label="用户与入口节点" value={key} onChange={e => setKey(e.target.value)}>
          <option value="">全部用户和入口</option>
          {[...groups].map(([k, g]) => <option key={k} value={k}>{g.name}</option>)}
        </select>
        <Button color="primary" variant="flat" isDisabled={!!error || !selected || saving} onPress={() => preview("online")}>预览回切在线维护</Button>
        <Button variant="flat" isDisabled={!!error || !selected || saving} onPress={() => preview("autonomous")}>预览启用自治</Button>
      </div>
      <p className="text-xs text-default-500">按用户和入口节点选择，包含该组两种引擎、上下游及排空中的连接。预览不会改变业务。</p>
    </section>
    <details className={panel}>
      <summary className="cursor-pointer font-semibold">计划换机</summary>
      <p className="text-sm text-default-600">换机沿用原 IP 或域名。请保持原机在线，确认停流并核实最后一笔用量后再停机。更换地址需另行配置。</p>
      <div className="flex flex-wrap items-center gap-2">
        <select className={formStyle + " flex-1 basis-48"} aria-label="换机节点" value={machine} onChange={e => setMachine(e.target.value)}>
          <option value="">选择要更换的节点</option>
          {[...hosts].map(([id, name]) => <option key={id} value={id}>{name} · #{id}</option>)}
        </select>
        <Button variant="flat" isDisabled={!!error || saving || !hosts.has(+machine)}
          onPress={previewReplacement}>预览换机影响</Button>
      </div>
    </details>
    <section className={panel}>
      <div className="flex flex-wrap items-baseline gap-x-3 gap-y-1">
        <h2 className="font-semibold">维护进度</h2>
        <span className="text-xs text-default-600">已完成的记录显示 24 小时，数据库不会自动清理。</span>
      </div>
      <MaintenanceGuide />
      {snapshot && !error && jobs.length === 0 && <p className="text-sm text-default-500">暂无进行中或最近 24 小时完成的维护任务。</p>}
      {jobs.map(p => <div key={p.requestId} className="border-t border-divider pt-3 text-sm">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <span className="break-all">{p.nodeId ? `${p.nodeName} · 计划换机` : `${p.rules[0]?.userName ? p.rules[0].userName + " · " : ""}转为${labelMode(p.to)}`} · {p.status}</span>
          {p.phase === "retired" && <Button color="warning" variant="flat" size="sm" isDisabled={!!error || saving || !!p.online}
            onPress={() => openHandoff(p, "pair")}>核实原机退役</Button>}
          {p.phase === "pairing" && <Button color="primary" variant="flat" size="sm" isDisabled={!!error || saving || !p.instance || !p.online}
            onPress={() => openHandoff(p, "restore")}>核对新机</Button>}
          {p.phase === "frozen" && <Button color="warning" variant="flat" size="sm" isDisabled={!!error || saving}
            onPress={() => { setFailure(""); show({plan: p, label: "已冻结的维护范围"}); }}>核对并解冻</Button>}
        </div>
        {p.phase === "retired" && <p className="mt-1 text-sm">原实例 {p.previous}。请停用原机服务及自启，核实配置已清除。{p.online && "原机仍在线。"}</p>}
        {p.phase === "pairing" && <p className="mt-1 text-sm">旧凭据已失效。请在<Link to="/node" className="text-primary">节点管理</Link>获取该节点的新安装命令，在空白主机上安装。{p.instance && `已接入实例 ${p.instance}。`}</p>}
        <details className="mt-1">
          <summary className="cursor-pointer text-xs text-default-500">{timeLabel(p.updatedAt)} · {p.rules.length} 条规则 · 查看范围</summary>
          <PlanDetail plan={p} />
        </details>
      </div>)}
    </section>
    <div className="flex flex-wrap justify-between gap-2">
      <h2 className="font-semibold">规则与许可 {snapshot ? `· ${visible.length}` : ""}</h2>
      <Link className="text-sm text-primary" to="/user">计量核实与清零归属</Link>
    </div>
    {!error && !snapshot && <p role="status">正在核对节点…</p>}
    {snapshot && !visible.length && <p className="text-default-500">当前范围没有可核实的规则。</p>}
    <div className="grid items-start gap-4 lg:grid-cols-2">
      {visible.map(r => {
        const v = r.runtime;
        const state = runLabel(v);
        return <section key={r.kind + r.id} className={panel}>
          <div className="flex items-start justify-between gap-2">
            <div className="min-w-0">
              <h3 className="break-all font-semibold">{r.name}</h3>
              <div className="mt-1 break-words text-xs text-default-500">{[r.userName, r.tunnelName, tag(r.kind)].filter(Boolean).join(" · ")}</div>
            </div>
            <Chip variant="flat" color={state.color} size="sm">{state.text}</Chip>
          </div>
          <RuntimeDetail value={v} full />
          {r.forecast && <ForecastDetail value={r.forecast} />}
        </section>;
      })}
    </div>
    {!!dialog && <Modal isOpen onClose={() => show(undefined)} isDismissable={!saving} hideCloseButton={saving}
      isKeyboardDismissDisabled={saving} placement="center" size="xl" scrollBehavior="inside">
      <ModalContent>
        <ModalHeader>{dialog.handoff === "freeze" ? "换机影响预览" : dialog.handoff === "pair" ? "核实原机退役" : dialog.handoff === "restore" ? "新机接替前核对" : dialog.selection ? "维护影响预览" : "解冻前核对"}</ModalHeader>
        <ModalBody className="text-sm">
          <h2 className="break-words font-semibold">{dialog.label}</h2>
          {dialog.selection && dialog.plan.to === "online" && <p className="text-danger">将冻结以下全部规则，正在使用的 TCP 长连接、UDP 会话及排空中的旧连接都可能中断。各节点确认后仍需手动解冻。</p>}
          {dialog.handoff && <HandoffAddresses plan={dialog.plan} />}
          {dialog.handoff === "freeze" && <p className="text-danger">将中断下列规则的 TCP 和 UDP 连接，冻结上下游和备用节点的相关资源，并核实旧机的最后一笔用量。请保持原机在线直到允许停机。</p>}
          {dialog.handoff === "pair" && <label className="flex items-start gap-2 text-danger">
            <input className="mt-1" type="checkbox" checked={ack} onChange={e => setAck(e.target.checked)} />
            <span>我已核实原机停机、自启禁用、旧配置清除。确认后将更换节点密钥，原凭据立即失效。</span>
          </label>}
          {dialog.handoff === "restore" && <p>新实例 <strong>{dialog.plan.instance}</strong> 将沿用上述地址和端口。请核实原 IP 已迁移，或原域名和公网映射已指向新机。确认后会恢复符合条件的业务。</p>}
          <PlanDetail plan={dialog.plan} />
          <p>保留现有共享额度、计量记录和未结账。恢复前重新核实下游、权限和用量，暂停、撤权、已过期或仍受限的业务继续停流。</p>
          {failure && <p role="alert" className="text-danger">{failure}</p>}
        </ModalBody>
        <ModalFooter className="flex-wrap">
          <Button variant="light" isDisabled={saving} onPress={() => show(undefined)}>取消</Button>
          <Button color={dialog.handoff === "freeze" || dialog.handoff === "pair" || (dialog.selection && dialog.plan.to === "online") ? "danger" : "primary"} isLoading={saving}
            isDisabled={saving || !!error || (dialog.handoff === "pair" && !ack)} onPress={execute}>
            {dialog.handoff === "freeze" ? "冻结并核实旧资源" : dialog.handoff === "pair" ? "确认退役并更换密钥" : dialog.handoff === "restore" ? "确认新机接替" : !dialog.selection ? "确认解冻" : dialog.plan.to === "online" ? "确认冻结并回切" : "确认启用自治"}</Button>
        </ModalFooter>
      </ModalContent>
    </Modal>}
  </main>;
}
