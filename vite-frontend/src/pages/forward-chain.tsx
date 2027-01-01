import { CreateNotice, useCreateRequest } from "@/components/create-request";
import { useEditImpact } from "@/components/edit-impact";
import { observed, requested, RuntimeDetail, runLabel, runtimeText, type RuleState } from "@/components/rule-status";
import { SwitchProgress, checkedSwitch, cleanupSummary, type SwitchTask } from "@/components/engine-switch-progress";
import { useEffect, useMemo, useRef, useState } from "react";
import { Accordion, AccordionItem } from "@heroui/accordion";
import { Card, CardBody, CardFooter, CardHeader } from "@heroui/card";
import { Button } from "@heroui/button";
import { Input, Textarea } from "@heroui/input";
import { Select, SelectItem } from "@heroui/select";
import { Modal, ModalBody, ModalContent, ModalFooter, ModalHeader } from "@heroui/modal";
import { Chip } from "@heroui/chip";
import { Spinner } from "@heroui/spinner";
import { Switch } from "@heroui/switch";
import { EnginePreflight } from "@/components/engine-preflight";
import { closestCenter, DndContext, KeyboardSensor, PointerSensor, useSensor, useSensors, type DragEndEvent } from "@dnd-kit/core";
import { arrayMove, rectSortingStrategy, SortableContext, sortableKeyboardCoordinates, useSortable } from "@dnd-kit/sortable";
import { CSS } from "@dnd-kit/utilities";
import toast from "react-hot-toast";

import { createForwardChain, deleteForwardChain, getForwardChainList, getNodeList, preflightChainEngine, requestForwardChainProbe, setForwardChainStatus, updateForwardChain, updateForwardChainOrder, type EngineType as ForwardEngine, type ForwardChainProbeStatus } from "@/api";
import { EngineOperationModal, engineProgress, pendingEngine, leaseWarning } from "@/components/engine-operation-modal";
import { UDP_ECHO_PORT, UdpEchoInstall, parseUdpEchoPort } from "@/components/udp-echo-install";
import { writeClipboard } from "@/utils/clipboard";
import { targetKey, normalizeTarget, validTarget, nftTargetOptions } from "@/utils/fields";
import {
  ChainTopology,
  type ChainTopologySummary,
} from "@/components/forward-chain-topology";

type NodeItem = { id: number; name: string; serverIp: string; status: number; portSta: number; portEnd: number };
type HopForm = { nodeIds: number[] };
type PathHop = { nodeName: string; port?: number };
type ProbeSample = { target?: string; latencyMs?: number | null; error?: string | null };
type ChainPath = { name: string; hops: PathHop[]; available: boolean; latencyMs?: number | null; error?: string | null; probeTarget?: string | null; probeSamples?: ProbeSample[]; activeTarget?: string; activeTargetLatency?: number | null; pathPending?: boolean; probeWarning?: string; pairPending?: boolean };
type ProbeMode = "tcp" | "udp_stun" | "udp_echo";
type LoadStrategy = "fifo" | "round" | "rand" | "latency";
type ChainItem = {
  editVersion: string;
  pendingOperation?: string;
  pendingResources?: string;
  id: number;
  name: string;
  userId?: number | null;
  userName?: string | null;
  inNodeId: number;
  inPort: number;
  targetHost: string;
  targetPort: number;
  remoteAddr?: string | null;
  lastBusinessTarget?: string | null;
  strategy?: LoadStrategy | string | null;
  protocol: string;
  probeMode?: ProbeMode;
  topologySummary?: ChainTopologySummary;
  udpEchoPort?: number;
  hopsJson: string;
  pathsJson: string;
  probeIntervalMs: number;
  probeTimeoutMs: number;
  switchThresholdMs: number;
  selectedPathIndex: number;
  status: number;
  inFlow: number;
  outFlow: number;
  manualProbe?: ForwardChainProbeStatus | null;
  chainEngine?: ForwardEngine;
  effectiveEngine?: ForwardEngine;
  switchTask?: SwitchTask;
  engineOperationId?: string;
  engineOperationPhase?: string;
  runtime?: RuleState;
  nftLeaseIssue?: string;
};
type ChainForm = { id?: number; name: string; inNodeId: number | null; inPort: string; remoteAddr: string; strategy: LoadStrategy; protocol: string; chainEngine: ForwardEngine; probeMode: ProbeMode; udpEchoPort: string; probeIntervalSeconds: string; probeTimeoutSeconds: string; switchThresholdMs: string; hops: HopForm[] };
type ViewMode = "direct" | "grouped";
type OwnerGroup = { name: string; entries: Map<number, ChainItem[]>; chainCount: number };
const viewModeKey = "forwardChainViewMode";
const MIN_PROBE_INTERVAL_SECONDS = 5;
const MAX_CHAIN_TARGETS = 4;
const strategyOptions: { key: LoadStrategy; label: string }[] = [
  { key: "fifo", label: "主备模式 - 自上而下" },
  { key: "round", label: "轮询模式 - 依次轮换" },
  { key: "rand", label: "随机模式 - 随机选择" },
  { key: "latency", label: "最低延迟 - 路径与目标组合" },
];
const strategyLabels: Record<LoadStrategy, string> = {
  fifo: "主备",
  round: "轮询",
  rand: "随机",
  latency: "最低延迟",
};
const normalizedStrategy = (value?: string | null): LoadStrategy =>
  value === "round" || value === "rand" || value === "latency" ? value : "fifo";
const parseTargetLines = (raw: string): string[] =>
  raw.split(/\r?\n/).map(line => line.trim()).filter(Boolean);
const splitTargetHostPort = (normalizedTarget: string) => {
  const colon = normalizedTarget.lastIndexOf(":");
  const rawHost = colon > 0 ? normalizedTarget.slice(0, colon) : normalizedTarget;
  const host = rawHost.startsWith("[") && rawHost.endsWith("]") ? rawHost.slice(1, -1) : rawHost;
  const port = Number(normalizedTarget.slice(colon + 1));
  return { host, port };
};
const emptyForm = (): ChainForm => ({ name: "", inNodeId: null, inPort: "", remoteAddr: "", strategy: "fifo", protocol: "tls", chainEngine: "gost", probeMode: "tcp", udpEchoPort: "", probeIntervalSeconds: "300", probeTimeoutSeconds: "3", switchThresholdMs: "1000", hops: [{ nodeIds: [] }, { nodeIds: [] }] });
const stunTarget = "stun.l.google.com:19302";
const latencyLabel = (ms: number, udp: boolean) => `${Number(ms).toFixed(1)} ms${udp ? " RTT" : ""}`;
const parseJson = <T,>(raw: string | undefined, fallback: T): T => { try { return raw ? JSON.parse(raw) as T : fallback; } catch { return fallback; } };
const nodeLabel = (node: NodeItem) => `${node.name} · ${node.serverIp}${node.status === 1 ? "" : "（离线）"}`;
const pathLabel = (path: ChainPath) => path.hops.map(hop => `${hop.nodeName}${hop.port != null ? `:${hop.port}` : ""}`).join(" → ");
const formatFlow = (bytes: number): string => {
  if (!Number.isFinite(bytes) || bytes <= 0) return "0 B";
  const units = ["B", "KB", "MB", "GB", "TB"];
  let value = bytes;
  let unit = 0;
  while (value >= 1024 && unit < units.length - 1) { value /= 1024; unit++; }
  return `${value.toFixed(2)} ${units[unit]}`;
};
const entryName = (node?: NodeItem) => node?.name || "节点名称未记录";
const formatAddress = (host: string, port: number) => {
  if (!host) return `端口 ${port}`;
  const address = host.includes(":") && !host.startsWith("[") ? `[${host}]` : host;
  return `${address}:${port}`;
};
const chainTargets = (chain: ChainItem): string[] => {
  if (chain.remoteAddr && chain.remoteAddr.trim()) {
    const items = chain.remoteAddr.split(",").map(s => s.trim()).filter(Boolean);
    if (items.length > 0) {
      const seen = new Set<string>();
      return items.filter(item => {
        const key = validTarget(item) ? targetKey(item) : item;
        if (seen.has(key)) return false;
        seen.add(key);
        return true;
      });
    }
  }
  return chain.targetHost && chain.targetPort ? [formatAddress(chain.targetHost, chain.targetPort)] : [];
};

function pathTargetLabel(
  targets: string[],
  strategy: LoadStrategy,
  path: ChainPath,
  chain: ChainItem,
): string {
  const { lastBusinessTarget, topologySummary } = chain;

  if (targets.length === 0) return "目标待确认";
  if (strategy === "round" || strategy === "rand") {
    return lastBusinessTarget && targets.includes(lastBusinessTarget)
      ? lastBusinessTarget
      : "暂无业务目标记录";
  }
  if (targets.length === 1) return targets[0];
  if (strategy === "latency") {
    if (path.pairPending) return "目标待节点确认";

    return path.activeTarget || "等待首次组合探测";
  }
  if (strategy === "fifo" && chain.probeMode !== "udp_stun") {
    const address = topologySummary?.fifoTarget?.address;

    return chain.status === 1 &&
      !path.pathPending &&
      address &&
      targets.includes(address)
      ? address
      : "目标待出口确认";
  }

  return targets.join(" / ");
}

function groupByUserAndEntry(chains: ChainItem[]) {
  const users = new Map<number | null, OwnerGroup>();
  for (const chain of chains) {
    const userId = chain.userId ?? null;
    let group = users.get(userId);
    if (!group) {
      const name = chain.userName || "未记录创建人";
      group = { name, entries: new Map(), chainCount: 0 };
      users.set(userId, group);
    }
    const entry = group.entries.get(chain.inNodeId);
    if (entry) entry.push(chain);
    else group.entries.set(chain.inNodeId, [chain]);
    group.chainCount++;
  }
  return Array.from(users).sort(([, a], [, b]) => a.name.localeCompare(b.name, "zh-CN"));
}
const linkProtocols = [
  { key: "tls", label: "TLS（加密）" },
  { key: "quic", label: "QUIC（加密）" },
  { key: "tcp", label: "TCP（不额外加密）" },
  { key: "udp", label: "UDP（不额外加密）" },
];
const supportsUdpProbe = (protocol: string) => protocol === "udp" || protocol === "quic";
const linkDescription = (protocol: string) => protocol === "udp"
  ? "UDP 业务逐跳使用原生 UDP，TCP 业务使用配套的明文 TCP 链路，两者同步选路。"
  : protocol === "tcp"
    ? "TCP 和 UDP 业务均通过不额外加密的 TCP 节点链路传输；UDP 业务在节点之间封装于 TCP 中。业务自身已有的加密不受影响。"
    : protocol === "quic"
      ? "节点间使用加密的 QUIC 可靠流传输，同时支持 TCP 和 UDP 业务。"
      : "节点间使用加密的 TLS 链路传输，同时支持 TCP 和 UDP 业务。";

type ChainCardProps = {
  chain: ChainItem;
  entryNode?: NodeItem;
  nodeNames: Record<number, string>;
  sortDisabled: boolean;
  requestingProbe: boolean;
  onShowTargets: (title: string, targets: string[]) => void;
  onTopology: () => void;
  onEdit: () => void;
  onProbe: () => void;
  onToggle: () => void;
  onDelete: () => void;
  onOpenEngineOp: () => void;
};

function ChainCard({ chain, entryNode, nodeNames, sortDisabled, requestingProbe, onShowTargets, onTopology, onEdit, onProbe, onToggle, onDelete, onOpenEngineOp }: ChainCardProps) {
  const { attributes, listeners, setNodeRef, setActivatorNodeRef, transform, transition, isDragging } =
    useSortable({ id: chain.id, disabled: sortDisabled });
  const saved = parseJson<ChainPath[] | null>(chain.pathsJson, null);
  const selectedIndex = chain.selectedPathIndex ?? 0;
  // Keep deployment indices intact. Filtering out a broken row would shift every later path.
  const paths = Array.isArray(saved) && saved.every(path =>
    Array.isArray(path?.hops) && path.hops.length > 0 && path.hops.every(hop => hop && typeof hop === "object") &&
    (path.probeSamples == null || (Array.isArray(path.probeSamples) && path.probeSamples.every(s =>
      s && typeof s === "object" && (s.target == null || typeof s.target === "string")
    )))
  ) ? saved : [];
  const selected = paths[selectedIndex];
  const invalidPaths = saved !== paths || (paths.length > 0 && !selected);
  const targets = chainTargets(chain);
  const strategy = normalizedStrategy(chain.strategy);
  const udpProbe = chain.probeMode === "udp_stun" || chain.probeMode === "udp_echo";
  const benchmarkTarget = selected?.probeTarget || paths[0]?.probeTarget;
  const hasSamples = !!selected?.probeSamples?.length;
  const pairMode = strategy === "latency" && targets.length > 1;
  const probeDescription = chain.topologySummary?.effectivePlan !== "full"
    ? "分段估算用于筛选候选，选路只使用整链实测。未验证的路径不计为失败。"
    : pairMode
    ? "每轮测量所有候选路径与目标。路径详情显示该路径的最低测量值；当前组合按切换阈值保持或切换。UDP 回显按目标主机测量，同一主机的多个业务端口共享回显延迟。"
    : hasSamples
    ? "先比较本轮可达目标数，再按所有并列路径共同可达目标的平均延迟和切换阈值选路。各路径展示自身可达样本的平均值。"
    : chain.probeMode === "udp_echo"
    ? `UDP 回显往返延迟至 ${benchmarkTarget || formatAddress(chain.targetHost, chain.udpEchoPort || UDP_ECHO_PORT)}`
    : chain.probeMode === "udp_stun"
      ? `UDP 往返延迟至 ${stunTarget}`
      : benchmarkTarget
        ? `TCP 建连耗时至 ${benchmarkTarget}`
        : "TCP 建连耗时至业务目标";
  const running = requested(chain);
  const state = chain.runtime && runLabel(chain.runtime);
  const recoveryStep = chain.pendingOperation === "lease_fence" ? "正在阻断旧规则"
    : chain.pendingOperation === "lease_settle" ? "等待入口计量结清"
    : chain.pendingOperation === "lease_retire" ? "正在回收旧规则"
    : chain.pendingOperation === "lease_deploy" ? "正在重新部署并核实各节点"
    : chain.nftLeaseIssue === "RECOVERING" ? "正在核实旧资源并恢复各节点" : null;
  const switching = chain.switchTask?.pending;
  const warning = !chain.runtime && running && leaseWarning(chain.nftLeaseIssue, switching || chain.pendingOperation ? 'pending' : 'chain');
  const progress = switching ? "切换中" : engineProgress(chain.engineOperationPhase);
  const probeState = chain.manualProbe?.state;
  const probePending = probeState === "QUEUED" || probeState === "RUNNING";
  const flow = formatFlow((chain.inFlow || 0) + (chain.outFlow || 0));
  const dnsRefreshing = chain.topologySummary?.dnsRefreshing;
  const displayedLatency = dnsRefreshing ? null : pairMode ? selected?.activeTargetLatency : selected?.latencyMs;
  const historical = selected?.probeWarning || !observed(chain) || warning ||
    ["WAITING", "RUNNING", "STALE", "PAUSED"].includes(chain.topologySummary?.state || "");
  const latency = selected?.available && displayedLatency != null ? latencyLabel(displayedLatency, udpProbe) : "—";
  const targetSummary = targets.length > 1 ? `${targets[0]} (+${targets.length - 1})` : (targets[0] || formatAddress(chain.targetHost, chain.targetPort));

  return (
    <article ref={setNodeRef} aria-label={chain.name} className={isDragging ? "relative z-10 min-w-0 opacity-80" : "min-w-0"}
      style={{ transform: CSS.Transform.toString(transform), transition }}>
      <Card className="min-w-0 border border-divider shadow-sm">
        <CardHeader className="flex-wrap items-start justify-between gap-2 px-3 pb-2 pt-3 sm:px-4">
          <div className="min-w-0">
            <h3 className="break-words text-sm font-semibold text-foreground">{chain.name}</h3>
            <p className="break-words text-xs text-default-500">{entryName(entryNode)}</p>
          </div>
          <div className="flex max-w-full flex-wrap items-center gap-1.5">
            <button ref={setActivatorNodeRef} type="button" {...attributes} {...listeners}
              aria-label={`拖拽排序 ${chain.name}`} title="拖拽排序" disabled={sortDisabled}
              className="inline-flex h-8 w-8 touch-none items-center justify-center rounded-md text-default-500 hover:bg-default-100 hover:text-foreground focus-visible:outline focus-visible:outline-primary active:cursor-grabbing cursor-grab disabled:cursor-default disabled:opacity-50">
              <svg aria-hidden="true" className="h-4 w-4" fill="currentColor" viewBox="0 0 20 20">
                <path d="M7 2a2 2 0 1 1 .001 4.001A2 2 0 0 1 7 2zm0 6a2 2 0 1 1 .001 4.001A2 2 0 0 1 7 8zm0 6a2 2 0 1 1 .001 4.001A2 2 0 0 1 7 14zm6-8a2 2 0 1 1-.001-4.001A2 2 0 0 1 13 6zm0 2a2 2 0 1 1 .001 4.001A2 2 0 0 1 13 8zm0 6a2 2 0 1 1 .001 4.001A2 2 0 0 1 13 14z" />
              </svg>
            </button>
            <Switch size="sm" isDisabled={!!chain.pendingOperation && !(running && recoveryStep)} isSelected={running} aria-label={`${running ? "暂停" : "启用"} ${chain.name}`} onValueChange={onToggle} />
            <Chip size="sm" color={chain.effectiveEngine === "nftables" ? "secondary" : "default"} variant="flat">
              {switching ? (chain.switchTask?.target === "gost" ? "目标 GOST" : "目标 nftables") : pendingEngine(chain.engineOperationPhase) ? "引擎待确认" : chain.effectiveEngine === "nftables" ? "全链路 nftables" : "GOST"}
            </Chip>
            <Chip size="sm" title={chain.runtime && runtimeText(chain.runtime)} color={switching ? "primary" : state?.color ?? (warning ? "danger" : progress ? "warning" : running ? "success" : "danger")} variant="flat">{switching ? "切换中" : state?.text || (warning && warning.label) || progress || (running ? "运行中" : "已暂停")}</Chip>
          </div>
        </CardHeader>
        <CardBody className="min-w-0 gap-3 px-3 pb-3 pt-0 sm:px-4">
        <SwitchProgress task={chain.switchTask} nodeNames={nodeNames} />
        <RuntimeDetail value={chain.runtime} />
        {chain.pendingOperation && <p role="status" className="break-words text-xs text-default-600">
          {recoveryStep ?? <>{!switching && "同步中 · "}{cleanupSummary(chain.pendingResources, nodeNames)}</>}
        </p>}
        {warning && <p className="text-xs text-danger" role="status">{warning.hint}</p>}
          <dl className="grid gap-1 rounded-md border border-default-200 bg-default-50 px-2.5 py-2 text-xs dark:bg-default-100/50">
            <div className="flex items-start gap-2"><dt className="shrink-0 text-default-500">入口</dt><dd className="min-w-0 break-all font-mono">{formatAddress(entryNode?.serverIp || "", chain.inPort)}</dd></div>
            <div className="flex items-start justify-between gap-2">
              <div className="flex min-w-0 items-start gap-2">
                <dt className="shrink-0 text-default-500">目标</dt>
                <dd className="min-w-0 break-all font-mono">
                  {targets.length > 1 ? (
                    <button type="button" onClick={() => onShowTargets(`${chain.name} 目标地址`, targets)}
                      className="text-left text-primary hover:underline focus-visible:outline focus-visible:outline-primary">
                      {targetSummary}
                    </button>
                  ) : targetSummary}
                </dd>
              </div>
              {targets.length > 1 && <Chip size="sm" variant="flat" className="h-5 shrink-0 text-[11px]">{strategyLabels[strategy]}</Chip>}
            </div>
          </dl>
          <dl className="grid grid-cols-2 gap-x-4 gap-y-2 text-xs">
            <div className="flex flex-wrap items-baseline gap-x-2 gap-y-1">
              <dt className="text-default-500">{pairMode ? "当前组合延迟" : hasSamples ? "可达目标平均延迟" : "探测延迟"}</dt>
              <dd className="font-medium tabular-nums text-primary">{historical && latency !== "—" && "上次记录 · "}{dnsRefreshing ? "正在补测" : latency}</dd>
            </div>
            <div className="flex flex-wrap items-baseline gap-x-2 gap-y-1"><dt className="text-default-500">入口流量</dt><dd className="font-medium tabular-nums">{flow}</dd></div>
            <div className="col-span-2 flex items-start gap-2">
              <dt className="shrink-0 text-default-500">{warning ? "上次路径" : "当前路径"}</dt>
              <dd
                className="min-w-0 break-all"
                title={
                  strategy === "round" || strategy === "rand"
                    ? "最近一次业务连接选中的目标"
                    : undefined
                }
              >
                {selected?.pathPending && "入口待节点确认，上次确认路径："}
                {selected
                  ? [
                      pathLabel(selected),
                      pathTargetLabel(targets, strategy, selected, chain),
                    ]
                      .filter(Boolean)
                      .join(" → ")
                  : invalidPaths
                    ? "路径配置异常，请核对链配置"
                    : "等待探测"}
              </dd>
            </div>
          </dl>
          <div className="flex flex-wrap items-center gap-2">
            <Button size="sm" variant="flat" color="primary" className="self-start" onPress={onTopology}>延迟拓扑</Button>
            <Button size="sm" variant="flat" color="secondary" onPress={onOpenEngineOp}>引擎进度</Button>
          </div>
          {selected?.probeWarning && <p role="status" className="text-xs text-warning">{selected.probeWarning}</p>}
          <details className="min-w-0 border-t border-divider pt-2">
            <summary className="cursor-pointer break-words py-0.5 text-xs text-default-600 hover:text-foreground">查看所有路径探测结果{paths.length > 0 && <span className="ml-2 tabular-nums text-default-500">{paths.length} 条</span>}</summary>
            <div className="mt-2 grid gap-1.5 text-xs">
              <p className="break-words text-default-500">{probeDescription}</p>
              {dnsRefreshing ? <p role="status">出口地址已变化，正在补测</p> : paths.length === 0 ? <p className="text-default-500">等待探测</p> : paths.map((path, index) => (
                <div key={path.name} className="flex min-w-0 flex-wrap justify-between gap-x-3 gap-y-1 rounded-md border border-divider px-2 py-1.5">
                  <span className="min-w-0 break-words">{index === selectedIndex && <span className="mr-1.5 text-primary">当前</span>}{pathLabel(path)}</span>
                  <span className="min-w-0 break-words tabular-nums text-default-600">
                    {!!path.probeSamples?.length && `可达 ${path.probeSamples.filter(s => s.latencyMs != null).length}/${path.probeSamples.length} · `}
                    {path.available && path.latencyMs != null ? latencyLabel(path.latencyMs, udpProbe) : (path.error || "等待探测/不可用")}
                  </span>
                  {path.probeSamples?.map((sample, column) => (
                    <div key={sample.target ?? column} className="w-full break-all text-default-500">{sample.target || `目标 T${column + 1}`} · {sample.latencyMs == null ? sample.error || "不可达" : latencyLabel(sample.latencyMs, udpProbe)}</div>
                  ))}
                </div>
              ))}
            </div>
          </details>
          {chain.manualProbe && <p role="status" className={probeState === "FAILED" ? "text-xs text-danger" : "text-xs text-default-500"}>
            {chain.manualProbe.message}
          </p>}
        </CardBody>
        <CardFooter className="flex gap-1.5 px-3 pb-3 pt-0 sm:px-4">
          <Button
            size="sm"
            variant="flat"
            color="primary"
            className="flex-1 min-h-8"
            isDisabled={!!recoveryStep}
            onPress={onEdit}
            startContent={
              <svg aria-hidden="true" className="w-3 h-3" fill="currentColor" viewBox="0 0 20 20">
                <path d="M13.586 3.586a2 2 0 112.828 2.828l-.793.793-2.828-2.828.793-.793zM11.379 5.793L3 14.172V17h2.828l8.38-8.379-2.83-2.828z" />
              </svg>
            }
          >
            编辑
          </Button>
          <Button
            size="sm"
            variant="flat"
            color="warning"
            className="flex-1 min-h-8"
            isDisabled={!running || !!chain.pendingOperation || requestingProbe || probePending}
            isLoading={requestingProbe || probeState === "RUNNING"}
            onPress={onProbe}
            startContent={
              <svg aria-hidden="true" className="w-3 h-3" fill="currentColor" viewBox="0 0 20 20">
                <path fillRule="evenodd" d="M8.257 3.099c.765-1.36 2.722-1.36 3.486 0l5.58 9.92c.75 1.334-.213 2.98-1.742 2.98H4.42c-1.53 0-2.493-1.646-1.743-2.98l5.58-9.92zM11 13a1 1 0 11-2 0 1 1 0 012 0zm-1-8a1 1 0 00-1 1v3a1 1 0 002 0V6a1 1 0 00-1-1z" clipRule="evenodd" />
              </svg>
            }
          >
            探测
          </Button>
          <Button
            size="sm"
            variant="flat"
            color="danger"
            className="flex-1 min-h-8"
            onPress={onDelete}
            startContent={
              <svg aria-hidden="true" className="w-3 h-3" fill="currentColor" viewBox="0 0 20 20">
                <path fillRule="evenodd" d="M9 2a1 1 0 000 2h2a1 1 0 100-2H9z" clipRule="evenodd" />
                <path fillRule="evenodd" d="M10 18a8 8 0 100-16 8 8 0 000 16zM8 7a1 1 0 012 0v4a1 1 0 11-2 0V7zM12 7a1 1 0 012 0v4a1 1 0 11-2 0V7z" clipRule="evenodd" />
              </svg>
            }
          >
            删除
          </Button>
        </CardFooter>
      </Card>
    </article>
  );
}

export default function ForwardChainPage({ Layout }: { Layout: React.ComponentType<{ children: React.ReactNode }> }) {
  const creation = useCreateRequest("chain", createForwardChain);
  const [loading, setLoading] = useState(true);
  const [chains, setChains] = useState<ChainItem[]>([]);
  const [nodes, setNodes] = useState<NodeItem[]>([]);
  const [open, setOpen] = useState(false);
  const impact = useEditImpact(open);
  const { editor } = impact;
  const saving = editor.busy;
  const [form, setForm] = useState<ChainForm>(emptyForm());
  const [viewMode, setViewMode] = useState<ViewMode>(() => window.localStorage.getItem(viewModeKey) === "grouped" ? "grouped" : "direct");
  const [savingOrder, setSavingOrder] = useState(false);
  const [requestingProbes, setRequestingProbes] = useState<Set<number>>(() => new Set());
  const [topologyId, showTopology] = useState<number | null>(null);
  const topologyChain = chains.find(c => c.id === topologyId);
  const [targetModal, setTargetModal] = useState<{ title: string; targets: string[] } | null>(null);
  const [engineChainId, setEngineChainId] = useState<number | null>(null);
  const engineChain = chains.find(c => c.id === engineChainId);
  const preflight = useMemo(() => {
    const lines = parseTargetLines(form.remoteAddr);
    if (!open || form.protocol !== "udp" || form.chainEngine !== "nftables" || !form.inNodeId ||
        !lines.length || !lines.every(a => validTarget(a)) || form.hops.some(h => !h.nodeIds.length)) return null;
    const targets = lines.map(normalizeTarget);
    const first = splitTargetHostPort(targets[0]);
    return (signal: AbortSignal) => preflightChainEngine({
      inNodeId: form.inNodeId, inPort: form.inPort ? Number(form.inPort) : null,
      targetHost: first.host, targetPort: first.port, remoteAddr: targets.join(","),
      strategy: targets.length <= 1 || (form.probeMode === "udp_stun" && form.strategy === "latency") ? "fifo" : form.strategy, protocol: "udp", chainEngine: "nftables", probeMode: form.probeMode,
      udpEchoPort: parseUdpEchoPort(form.udpEchoPort).port, hops: form.hops,
    }, form.id, signal);
  }, [open, form.id, form.inNodeId, form.inPort, form.protocol, form.chainEngine, form.remoteAddr,
      form.strategy, form.probeMode, form.udpEchoPort, form.hops]);

  const orderPending = useRef(false);
  const lastLoad = useRef(0);
  const sensors = useSensors(
    useSensor(PointerSensor, { activationConstraint: { distance: 6 } }),
    useSensor(KeyboardSensor, { coordinateGetter: sortableKeyboardCoordinates }),
  );

  const reload = async () => {
    if (orderPending.current) return;
    const request = ++lastLoad.current;
    try {
      const [chainRes, nodeRes] = await Promise.all([getForwardChainList(), getNodeList()]);
      if (request !== lastLoad.current) return;
      if (chainRes.code === 0) setChains(chainRes.data || []); else toast.error(chainRes.msg || "读取转发链失败");
      if (nodeRes.code === 0) setNodes(nodeRes.data || []); else toast.error(nodeRes.msg || "读取节点失败");
      if (chainRes.code === 0) return chainRes.data as ChainItem[];
    } catch {
      if (request === lastLoad.current) toast.error("读取转发链失败");
    } finally {
      if (request === lastLoad.current) setLoading(false);
    }
  };
  const syncing = chains.some(c => c.pendingOperation || c.switchTask?.pending);
  useEffect(() => {
    // A slow panel response must not be invalidated by every polling tick.
    let refreshing = false;
    const refreshVisible = async () => {
      if (document.hidden || refreshing) return;
      refreshing = true;
      try { await reload(); } finally { refreshing = false; }
    };
    void refreshVisible();
    const timer = window.setInterval(refreshVisible, syncing ? 1200 : 5000);
    document.addEventListener("visibilitychange", refreshVisible);
    return () => { window.clearInterval(timer); document.removeEventListener("visibilitychange", refreshVisible); };
  }, [syncing]);

  const toggleViewMode = () => {
    const mode = viewMode === "direct" ? "grouped" : "direct";
    window.localStorage.setItem(viewModeKey, mode);
    setViewMode(mode);
  };

  const probe = async (chain: ChainItem) => {
    setRequestingProbes(ids => new Set(ids).add(chain.id));
    try {
      const response = await requestForwardChainProbe(chain.id);
      if (response.code !== 0 || !response.data) {
        toast.error(response.msg || "提交探测失败");
        return;
      }
      const manualProbe = response.data;
      lastLoad.current++;
      setChains(items => items.map(item => item.id === chain.id ? { ...item, manualProbe } : item));
      await reload();
    } catch {
      toast.error("提交探测失败");
    } finally {
      setRequestingProbes(ids => {
        const next = new Set(ids);
        next.delete(chain.id);
        return next;
      });
    }
  };

  const saveOrder = async ({ active, over }: DragEndEvent) => {
    if (!over || active.id === over.id || orderPending.current) return;
    const moved = chains.find(chain => chain.id === active.id);
    if (!moved) return;
    const scope = viewMode === "direct" ? chains : chains.filter(chain =>
      chain.inNodeId === moved.inNodeId && (chain.userId ?? null) === (moved.userId ?? null));
    const destination = scope.findIndex(chain => chain.id === over.id);
    if (destination === -1) return;

    const reordered = arrayMove(scope, scope.indexOf(moved), destination);
    const scopeIds = new Set(scope.map(chain => chain.id));
    let position = 0;
    const next = chains.map(chain => scopeIds.has(chain.id) ? reordered[position++] : chain);

    orderPending.current = true;
    lastLoad.current++;
    setSavingOrder(true);
    setChains(next);
    try {
      const result = await updateForwardChainOrder(next.map(chain => chain.id));
      if (result.code !== 0) throw new Error(result.msg || "保存排序失败");
      toast.success("排序已保存");
    } catch (error) {
      setChains(chains);
      toast.error(error instanceof Error ? error.message : "保存排序失败");
    } finally {
      orderPending.current = false;
      setSavingOrder(false);
      await reload();
    }
  };

  const edit = (chain?: ChainItem) => {
    if (editor.ref.current?.saving) return;
    if (!chain) {
      if (!creation.mayCreate()) return;
      editor.open(null);
      setForm(emptyForm());
      setOpen(true);
      return;
    }
    const seen = new Set([chain.inNodeId]);
    let removedDuplicates = false;
    const savedHops = parseJson<HopForm[] | null>(chain.hopsJson, null);
    if (!Array.isArray(savedHops) || savedHops.some(h => !Array.isArray(h?.nodeIds))) {
      toast("跳点配置异常，请重新确认每一跳的候选服务器");
    }
    const hops = (Array.isArray(savedHops) ? savedHops : []).map(h => ({ nodeIds: (Array.isArray(h?.nodeIds) ? h.nodeIds : []).filter(id => {
      if (seen.has(id)) { removedDuplicates = true; return false; }
      seen.add(id);
      return true;
    }) }));
    if (removedDuplicates) toast("已从表单中移除重复节点，请确认各跳候选服务器后保存");
    const initial: ChainForm = {
      id: chain.id,
      name: chain.name,
      inNodeId: chain.inNodeId,
      inPort: String(chain.inPort),
      remoteAddr: chainTargets(chain).join("\n"),
      strategy: normalizedStrategy(chain.strategy),
      protocol: chain.protocol || "tls",
      chainEngine: chain.chainEngine || chain.effectiveEngine || "gost",
      probeMode: chain.probeMode ?? "tcp",
      udpEchoPort: chain.udpEchoPort && chain.udpEchoPort !== UDP_ECHO_PORT ? String(chain.udpEchoPort) : "",
      probeIntervalSeconds: String(chain.probeIntervalMs / 1000),
      probeTimeoutSeconds: String(chain.probeTimeoutMs / 1000),
      switchThresholdMs: String(chain.switchThresholdMs),
      hops: hops.length ? hops : [{ nodeIds: [] }, { nodeIds: [] }],
    };
    editor.open({ id: chain.id, expectedVersion: chain.editVersion, fields: {
      name: chain.name, inNodeId: chain.inNodeId, inPort: chain.inPort, remoteAddr: chainTargets(chain).join(","),
      strategy: initial.strategy, protocol: initial.protocol, chainEngine: initial.chainEngine, probeMode: initial.probeMode,
      udpEchoPort: chain.udpEchoPort || UDP_ECHO_PORT, probeIntervalMs: chain.probeIntervalMs,
      probeTimeoutMs: chain.probeTimeoutMs, switchThresholdMs: chain.switchThresholdMs, hops: savedHops,
    } });
    setForm(initial);
    setOpen(true);
  };
  const submit = async () => {
    const intervalMs = Math.round(Number(form.probeIntervalSeconds) * 1000);
    const timeoutMs = Math.round(Number(form.probeTimeoutSeconds) * 1000);
    const threshold = Number(form.switchThresholdMs);
    const inPort = form.inPort.trim() ? Number(form.inPort) : null;
    if (inPort !== null && (!Number.isInteger(inPort) || inPort < 1 || inPort > 65535)) { toast.error("入口监听端口必须为1到65535之间的整数，或留空自动分配"); return; }
    const rawTargets = parseTargetLines(form.remoteAddr);
    if (!form.name.trim() || !form.inNodeId || rawTargets.length === 0 || form.hops.length < 1 || form.hops.some(h => h.nodeIds.length === 0)) { toast.error("请完整填写入口、目标和每一跳的候选节点"); return; }
    if (rawTargets.length > MAX_CHAIN_TARGETS) { toast.error(`每条转发链最多允许 ${MAX_CHAIN_TARGETS} 个目标地址`); return; }
    const normalizedTargets: string[] = [];
    for (let i = 0; i < rawTargets.length; i++) {
      if (!validTarget(rawTargets[i])) { toast.error(`第 ${i + 1} 行目标地址格式错误，请使用 IP:端口、域名:端口 或 [IPv6]:端口`); return; }
      normalizedTargets.push(normalizeTarget(rawTargets[i]));
    }
    if (new Set(normalizedTargets.map(targetKey)).size !== normalizedTargets.length) { toast.error("目标地址列表中不能包含重复的目标地址"); return; }
    if (form.chainEngine === "nftables") {
      const { error } = nftTargetOptions(normalizedTargets.join(","));
      if (error) { toast.error(error); return; }
    }
    const seen = new Set([form.inNodeId]);
    for (const hop of form.hops) for (const id of hop.nodeIds) {
      if (seen.has(id)) { toast.error("入口和各跳候选服务器不能重复，请重新选择"); return; }
      seen.add(id);
    }
    const { host: targetHost, port: targetPort } = splitTargetHostPort(normalizedTargets[0]);
    if (![intervalMs, timeoutMs, threshold].every(Number.isInteger) || intervalMs < MIN_PROBE_INTERVAL_SECONDS * 1000 || intervalMs > 3600000 || timeoutMs < 1000 || timeoutMs > 5000 || threshold < 1 || threshold > timeoutMs) { toast.error("探测间隔、超时时间或切换阈值超出允许范围"); return; }
    const parsedEchoPort = parseUdpEchoPort(form.udpEchoPort);
    if (supportsUdpProbe(form.protocol) && form.probeMode === "udp_echo" && !parsedEchoPort.valid) { toast.error("UDP 回显端口必须为1到65535之间的整数"); return; }
    const effectiveProbeMode = supportsUdpProbe(form.protocol) ? form.probeMode : "tcp";
    const strategy: LoadStrategy = normalizedTargets.length > 1
      ? (effectiveProbeMode === "udp_stun" && form.strategy === "latency" ? "fifo" : form.strategy)
      : "fifo";
    const session = editor.ref.current;
    if (!session || !editor.start(session)) return;
    const effectiveChainEngine: ForwardEngine = form.protocol === "udp" ? (form.chainEngine || "gost") : "gost";
    const data = { name: form.name.trim(), inNodeId: form.inNodeId, inPort, remoteAddr: normalizedTargets.join(","), strategy, protocol: form.protocol, chainEngine: effectiveChainEngine, probeMode: effectiveProbeMode, udpEchoPort: parsedEchoPort.port, probeIntervalMs: intervalMs, probeTimeoutMs: timeoutMs, switchThresholdMs: threshold, hops: form.hops };
    try {
      const result = form.id
        ? await impact.save(updateForwardChain, { ...data, udpEchoPort: parsedEchoPort.effectivePort })
        : await creation.send({ ...data, targetHost, targetPort });
      if (!result || session !== editor.ref.current) return;
      if (result.code === 0 || result.code === 202) {
        if (result.code === 202) toast(result.msg || "等待节点确认");
        else if (!form.id && result.data?.replayed) toast(result.msg || "原请求已处理，请查看原规则");
        else toast.success(form.id ? "转发链已更新" : "转发链已创建");
        setOpen(false);
        await reload();
      } else if (result.transportError || result.code >= 500) {
        const rows = await reload();
        const before = chains.find(row => row.id === form.id);
        const message = before && checkedSwitch(before.switchTask, rows?.find(row => row.id === form.id)?.switchTask, effectiveChainEngine);
        if (message) {
          setOpen(false);
          toast(message);
        } else toast.error("未收到保存回执，请先核对转发链列表，避免重复提交");
      } else {
        toast.error(result.msg || "保存失败");
        if (form.id && result.code === 409) await reload();
      }
    } catch {
      toast.error("网络错误，请核实转发链状态");
    } finally {
      editor.finish(session);
    }
  };
  const remove = async (chain: ChainItem) => {
    if (!window.confirm(`确定删除转发链“${chain.name}”吗？`)) return;
    const result = await deleteForwardChain(chain.id);
    if (result.code === 0) { toast.success("转发链已删除"); await reload(); } else if (result.code === 202) { toast.success(result.msg); await reload(); } else toast.error(result.msg || "删除失败");
  };
  const toggle = async (chain: ChainItem) => {
    const result = await setForwardChainStatus(chain.id, requested(chain) ? 0 : 1);
    if (result.code === 0) toast.success(requested(chain) ? "转发链已暂停" : "转发链已启用");
    else if (result.code === 202) toast(result.msg || "等待节点确认");
    else toast.error(result.msg || "操作失败");
    await reload();
  };
  const updateEntry = (inNodeId: number | null) => setForm(f => ({
    ...f,
    inNodeId,
    hops: f.hops.map(hop => ({ nodeIds: hop.nodeIds.filter(id => id !== inNodeId) })),
  }));
  const updateHop = (index: number, nodeIds: number[]) => setForm(f => {
    const unavailable = new Set([f.inNodeId, ...f.hops.flatMap((hop, i) => i === index ? [] : hop.nodeIds)]);
    const uniqueIds = [...new Set(nodeIds)].filter(id => !unavailable.has(id));
    return { ...f, hops: f.hops.map((hop, i) => i === index ? { nodeIds: uniqueIds } : hop) };
  });
  const entryOptions = nodes.filter(n => n.status === 1 || n.id === form.inNodeId);
  const entryNode = entryOptions.find(n => n.id === form.inNodeId);
  const portHint = form.id ? "留空时，同一入口优先保留原端口，更换入口后自动分配。" : "留空自动分配";
  const hopOptions = (index: number) => {
    const unavailable = new Set([form.inNodeId, ...form.hops.flatMap((hop, i) => i === index ? [] : hop.nodeIds)]);
    return nodes.filter(n => !unavailable.has(n.id) && (n.status === 1 || form.hops[index].nodeIds.includes(n.id)));
  };
  const nodesById = new Map(nodes.map(node => [node.id, node]));
  const nodeNames = Object.fromEntries(nodes.map(node => [node.id, node.name]));
  const formTargets = parseTargetLines(form.remoteAddr);
  const hasMultipleTargets = formTargets.length > 1;
  const effectiveProbeMode: ProbeMode = supportsUdpProbe(form.protocol) ? form.probeMode : "tcp";
  const disableLatencyStrategy = effectiveProbeMode === "udp_stun";
  const viewLabel = viewMode === "grouped" ? "切换到直接显示" : "切换到分类显示";
  const renderGrid = (items: ChainItem[]) => (
    <SortableContext items={items.map(chain => chain.id)} strategy={rectSortingStrategy}>
      <div className="grid items-start gap-4 md:grid-cols-2 2xl:grid-cols-3">
        {items.map(chain => <ChainCard key={chain.id} chain={chain} nodeNames={nodeNames} entryNode={nodesById.get(chain.inNodeId)}
          sortDisabled={savingOrder || items.length < 2} requestingProbe={requestingProbes.has(chain.id)}
          onShowTargets={(title, targets) => setTargetModal({ title, targets })}
          onTopology={() => showTopology(chain.id)} onEdit={() => edit(chain)} onProbe={() => void probe(chain)} onToggle={() => void toggle(chain)}
          onDelete={() => void remove(chain)}
          onOpenEngineOp={() => setEngineChainId(chain.id)} />)}
      </div>
    </SortableContext>
  );

  const content = <div className="min-w-0 p-3 sm:p-4 md:p-6 space-y-5">
    <div className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-3">
      <div className="min-w-0"><h1 className="text-2xl font-bold">转发链</h1><p className="text-small text-default-500 mt-1">按目标策略探测候选路径，为新连接选路。</p></div>
      <div className="flex shrink-0 items-center gap-2">
        <Button variant="flat" isIconOnly title={viewLabel} aria-label={viewLabel} onPress={toggleViewMode}>
          <svg aria-hidden="true" className="h-4 w-4" fill="currentColor" viewBox="0 0 20 20">
            {viewMode === "grouped" ? (
              <path fillRule="evenodd" d="M3 4a1 1 0 011-1h12a1 1 0 011 1v2a1 1 0 01-1 1H4a1 1 0 01-1-1V4zM3 10a1 1 0 011-1h12a1 1 0 011 1v2a1 1 0 01-1 1H4a1 1 0 01-1-1v-2zM3 16a1 1 0 011-1h12a1 1 0 011 1v2a1 1 0 01-1 1H4a1 1 0 01-1-1v-2z" clipRule="evenodd" />
            ) : (
              <path d="M3 4a1 1 0 011-1h12a1 1 0 011 1v2a1 1 0 01-1 1H4a1 1 0 01-1-1V4zM3 10a1 1 0 011-1h6a1 1 0 011 1v6a1 1 0 01-1 1H4a1 1 0 01-1-1v-6zM14 9a1 1 0 00-1 1v6a1 1 0 001 1h2a1 1 0 001-1v-6a1 1 0 00-1-1h-2z" />
            )}
          </svg>
        </Button>
        <Button color="primary" className="flex-1 sm:flex-none" isDisabled={creation.sending} onPress={() => edit()}>创建转发链</Button>
      </div>
    </div>
    <CreateNotice request={creation} reload={reload} onNew={() => edit()} />
    {loading ? (
      <div className="flex justify-center py-16"><Spinner label="正在读取转发链" /></div>
    ) : chains.length === 0 ? (
      <Card><CardBody className="py-12 text-center text-default-500">还没有转发链，创建一条链路开始配置。</CardBody></Card>
    ) : (
      <DndContext sensors={sensors} collisionDetection={closestCenter} onDragEnd={event => void saveOrder(event)}>
        {viewMode === "direct" ? renderGrid(chains) : (
          <div className="space-y-4">
            {groupByUserAndEntry(chains).map(([userId, group]) => (
              <Card key={userId ?? "unknown"} className="min-w-0 border border-divider shadow-sm">
                <CardHeader className="gap-3 pb-3">
                  <div className="flex h-10 w-10 shrink-0 items-center justify-center rounded-full bg-primary-100 text-primary dark:bg-primary-900/30">
                    <svg aria-hidden="true" className="h-5 w-5" fill="currentColor" viewBox="0 0 20 20">
                      <path fillRule="evenodd" d="M10 9a3 3 0 100-6 3 3 0 000 6zm-7 9a7 7 0 1114 0H3z" clipRule="evenodd" />
                    </svg>
                  </div>
                  <div className="min-w-0">
                    <h2 className="break-words font-medium text-foreground">{group.name}</h2>
                    <p className="text-xs text-default-500">{group.entries.size} 个入口，{group.chainCount} 条转发链</p>
                  </div>
                </CardHeader>
                <CardBody className="pt-0">
                  <Accordion selectionMode="multiple" variant="splitted" className="px-0">
                    {Array.from(group.entries, ([nodeId, items]) => {
                      const name = entryName(nodesById.get(nodeId));
                      const running = items.filter(chain => observed(chain) && !chain.switchTask?.pending).length;
                      return <AccordionItem key={nodeId} aria-label={name} className="border border-divider shadow-none"
                        title={<div className="flex min-w-0 items-center justify-between gap-3 pr-2">
                          <div className="flex min-w-0 items-center gap-2.5">
                            <span className="flex h-8 w-8 shrink-0 items-center justify-center rounded-lg bg-success-100 text-success dark:bg-success-900/30">
                              <svg aria-hidden="true" className="h-4 w-4" fill="none" stroke="currentColor" viewBox="0 0 24 24">
                                <path strokeLinecap="round" strokeLinejoin="round" strokeWidth={2} d="M13 10V3L4 14h7v7l9-11h-7z" />
                              </svg>
                            </span>
                            <span className="break-words text-sm font-medium">{name}</span>
                          </div>
                          <Chip size="sm" variant="flat" className="shrink-0 tabular-nums" aria-label={`${running} 条运行中，共 ${items.length} 条`}>{running}/{items.length}</Chip>
                        </div>}>
                        {renderGrid(items)}
                      </AccordionItem>;
                    })}
                  </Accordion>
                </CardBody>
              </Card>
            ))}
          </div>
        )}
      </DndContext>
    )}

    {impact.dialog}
        <Modal isOpen={open} {...editor.modal(() => { editor.reset(); setOpen(false); })} size="3xl" placement="center" scrollBehavior="inside" classNames={{ base: "mx-2 my-2 max-h-[calc(100dvh-1rem)] sm:mx-6 sm:my-16 sm:max-h-[calc(100dvh-8rem)]", header: "px-4 sm:px-6", body: "px-4 sm:px-6", footer: "px-4 sm:px-6 pb-[max(1rem,env(safe-area-inset-bottom))]" }}>
      <ModalContent><ModalHeader>{form.id ? "编辑转发链" : "创建转发链"}</ModalHeader><ModalBody {...editor.fieldProps} className="pb-5 space-y-4">
        <div className="grid md:grid-cols-2 gap-3"><Input label="转发链名称" value={form.name} onChange={e => setForm(f => ({ ...f, name: e.target.value }))} isRequired />
          <Select
            label="入口服务器"
            placeholder="请选择入口服务器"
            isMultiline
            classNames={{ trigger: "h-auto min-h-16 py-2", value: "whitespace-normal break-words" }}
            selectedKeys={form.inNodeId ? [String(form.inNodeId)] : []}
            onSelectionChange={keys => updateEntry(Number(Array.from(keys)[0]) || null)}
            isRequired
          >
            {entryOptions.map(n => <SelectItem key={String(n.id)} textValue={nodeLabel(n)}>{nodeLabel(n)}</SelectItem>)}
          </Select>
          <Input
            type="number" label="入口监听端口" placeholder={form.id ? "可留空" : "留空自动分配"}
            description={entryNode ? `允许范围 ${entryNode.portSta}–${entryNode.portEnd}。${portHint}` : portHint}
            min={1} max={65535} value={form.inPort}
            onChange={e => setForm(f => ({ ...f, inPort: e.target.value }))}
          />
          <Select label="节点间链路协议" disallowEmptySelection selectedKeys={[form.protocol]} onSelectionChange={keys => {
            const protocol = String(Array.from(keys)[0] || "");
                    if (!protocol) return;
            const nextProbeMode: ProbeMode = supportsUdpProbe(protocol) ? form.probeMode : "tcp";
            const nextEngine: ForwardEngine = protocol === "udp" ? form.chainEngine : "gost";
            setForm(f => ({
              ...f,
              protocol,
              chainEngine: nextEngine,
              probeMode: nextProbeMode,
              strategy: nextProbeMode === "udp_stun" && f.strategy === "latency" ? "fifo" : f.strategy,
            }));
          }}>{linkProtocols.map(p => <SelectItem key={p.key} textValue={p.label}>{p.label}</SelectItem>)}</Select>
        </div>
        <p className="text-small text-default-500">{linkDescription(form.protocol)}</p>
        {form.protocol === "udp" && (
          <div className="space-y-2">
            <Select
              label="转发引擎" disallowEmptySelection
              selectedKeys={[form.chainEngine || "gost"]}
              onSelectionChange={keys => {
                const engine = Array.from(keys)[0] as ForwardEngine;
                if (!engine) return;
                setForm(f => ({ ...f, chainEngine: engine }));
              }}
            >
              <SelectItem key="gost">GOST（默认用户态转发）</SelectItem>
              <SelectItem key="nftables">全链路 nftables（Linux 内核转发）</SelectItem>
            </Select>
            <EnginePreflight request={preflight} chain />
          </div>
        )}
        {supportsUdpProbe(form.protocol) && (
          <>
            <Select label="选路探测方式" selectedKeys={[form.probeMode]}
              description={form.probeMode === "udp_echo"
                ? `测量到目标服务器 ${parseUdpEchoPort(form.udpEchoPort).effectivePort}/UDP 的往返延迟。`
                : form.probeMode === "udp_stun" ? `测量到 ${stunTarget} 的 UDP 往返延迟。`
                  : form.protocol === "quic" ? "通过当前 QUIC 路径测量到业务目标的 TCP 建连耗时。" : "通过配套 TCP 链路测量到业务目标的建连耗时。"}
              onSelectionChange={keys => {
                const mode = Array.from(keys)[0];
                if (mode === "tcp" || mode === "udp_stun" || mode === "udp_echo") {
                  setForm(f => ({
                    ...f,
                    probeMode: mode,
                    strategy: mode === "udp_stun" && f.strategy === "latency" ? "fifo" : f.strategy,
                  }));
                }
              }}>
              <SelectItem key="tcp">TCP 建连延迟</SelectItem>
              <SelectItem key="udp_stun">UDP STUN 到 Google</SelectItem>
              <SelectItem key="udp_echo">UDP 回显</SelectItem>
            </Select>
            {form.probeMode === "udp_echo" && (
              <UdpEchoInstall
                portValue={form.udpEchoPort}
                onPortChange={(value) => setForm(f => ({ ...f, udpEchoPort: value }))}
              />
            )}
          </>
        )}
        <div className="min-w-0 rounded-xl border border-default-200 p-3 sm:p-4 space-y-3"><div className="flex justify-between items-center gap-2"><h3 className="font-semibold">跳点与候选服务器</h3><Button size="sm" className="shrink-0" variant="flat" onPress={() => setForm(f => ({ ...f, hops: [...f.hops, { nodeIds: [] }] }))}>添加一跳</Button></div>
          {form.hops.map((hop, i) => <div key={i} className="flex flex-col sm:flex-row gap-1 sm:gap-2 sm:items-end">
            <Select
              className="w-full min-w-0 sm:flex-1"
              label={`第 ${i + 1} 跳候选服务器`}
              placeholder="请选择候选服务器（可多选）"
              selectionMode="multiple"
              isMultiline
              classNames={{ trigger: "h-auto min-h-16 py-2", value: "whitespace-normal" }}
              selectedKeys={new Set(hop.nodeIds.map(String))}
              renderValue={items => <div className="flex flex-wrap gap-1 py-1">
                {items.map(item => <Chip key={item.key} size="sm" variant="flat" classNames={{ base: "max-w-full h-auto py-1", content: "whitespace-normal break-all" }} title={item.textValue}>{item.textValue}</Chip>)}
              </div>}
              onSelectionChange={keys => updateHop(i, keys === "all" ? hopOptions(i).filter(n => n.status === 1).map(n => n.id) : Array.from(keys).map(Number))}
            >
              {hopOptions(i).map(n => <SelectItem key={String(n.id)} textValue={nodeLabel(n)}>{nodeLabel(n)}</SelectItem>)}
            </Select>
            {form.hops.length > 1 && <Button color="danger" variant="light" className="self-end sm:self-auto shrink-0" aria-label={`移除第 ${i + 1} 跳`} onPress={() => setForm(f => ({ ...f, hops: f.hops.filter((_, index) => index !== i) }))}>移除</Button>}
          </div>)}
          <p className="text-tiny text-default-500">同一条链中，入口和各跳候选服务器不能重复。</p>
        </div>
        <div className="grid gap-3">
          <Textarea
            label="目标地址"
            placeholder={"请输入目标地址，每行一个（最多 4 个）\n例如:\n192.168.1.100:8080\nexample.com:3000"}
            description="每行填写一个 IP:端口、域名:端口 或 [IPv6]:端口，最多 4 个。"
            value={form.remoteAddr}
            onChange={e => setForm(f => ({ ...f, remoteAddr: e.target.value }))}
            minRows={2}
            maxRows={6}
            classNames={{ input: "font-mono text-sm" }}
            isRequired
          />
          {hasMultipleTargets && (
            <Select
              label="目标负载策略"
              selectedKeys={[disableLatencyStrategy && form.strategy === "latency" ? "fifo" : form.strategy]}
              disabledKeys={disableLatencyStrategy ? ["latency"] : []}
              description={disableLatencyStrategy
                ? "UDP STUN 按到 STUN 服务的往返延迟选路，无法衡量业务目标覆盖率。出口支持主备、轮询和随机；最低延迟策略需要 TCP 建连或 UDP 回显。"
                : form.strategy === "round" || form.strategy === "rand"
                  ? "优先选择可达目标更多的路径。可达数相同时，比较共同可达目标的平均延迟，改善超过阈值才切换。UDP 回显按主机去重。"
                  : form.strategy === "latency"
                    ? "在整链验证通过的路径和目标组合中选择延迟最低的组合。当前组合仍可用时，改善超过阈值才切换。"
                    : "按填写顺序优先使用第一个可达目标。UDP 回显按主机去重。"}
              onSelectionChange={keys => {
                const selected = Array.from(keys)[0] as LoadStrategy | undefined;
                if (selected) setForm(f => ({ ...f, strategy: selected }));
              }}
            >
              {strategyOptions.map(option => <SelectItem key={option.key} textValue={option.label}>{option.label}</SelectItem>)}
            </Select>
          )}
        </div>
        <div className="grid md:grid-cols-3 gap-3"><Input type="number" label="探测间隔（秒）" min={MIN_PROBE_INTERVAL_SECONDS} max={3600} value={form.probeIntervalSeconds} onChange={e => setForm(f => ({ ...f, probeIntervalSeconds: e.target.value }))} />
          <Input type="number" label="单次探测超时（秒）" min={1} max={5} step={0.1} value={form.probeTimeoutSeconds} onChange={e => setForm(f => ({ ...f, probeTimeoutSeconds: e.target.value }))} />
          <Input type="number" label="切换阈值（毫秒）" min={1} max={Math.round(Number(form.probeTimeoutSeconds) * 1000)} value={form.switchThresholdMs} onChange={e => setForm(f => ({ ...f, switchThresholdMs: e.target.value }))} />
        </div>
      </ModalBody><ModalFooter><Button variant="light" isDisabled={saving} onPress={() => { if (!editor.ref.current?.saving) { editor.reset(); setOpen(false); } }}>取消</Button><Button color="primary" onPress={() => void submit()} isLoading={saving}>{form.id ? "保存修改" : creation.pending ? "按原请求重试" : "创建转发链"}</Button></ModalFooter></ModalContent>
    </Modal>
    <Modal isOpen={!!targetModal} onClose={() => setTargetModal(null)} size="lg" scrollBehavior="inside" placement="center">
      <ModalContent>
        <ModalHeader className="flex flex-col gap-1">
          <span>{targetModal?.title}</span>
          <span className="text-xs font-normal text-default-500">共 {targetModal?.targets.length ?? 0} 个目标地址</span>
        </ModalHeader>
        <ModalBody className="space-y-2 pb-4">
          {targetModal?.targets.map((addr, index) => (
            <div key={`${addr}-${index}`} className="flex items-center justify-between gap-2 rounded-lg border border-divider bg-default-50 px-3 py-2 dark:bg-default-100/50">
              <span className="min-w-0 break-all font-mono text-sm">{addr}</span>
              <Button size="sm" variant="flat" className="shrink-0" onPress={() => {
                void writeClipboard(addr).then(() => toast.success("已复制地址")).catch(() => toast.error("复制失败"));
              }}>复制</Button>
            </div>
          ))}
        </ModalBody>
        <ModalFooter>
          <Button variant="flat" onPress={() => {
            if (!targetModal) return;
            void writeClipboard(targetModal.targets.join("\n")).then(() => toast.success("已复制全部地址")).catch(() => toast.error("复制失败"));
          }}>复制全部</Button>
          <Button variant="light" onPress={() => setTargetModal(null)}>关闭</Button>
        </ModalFooter>
      </ModalContent>
    </Modal>
  </div>;

  // 只让列表随桌面和手机布局切换，保留拓扑弹窗和选中节点。
  return <>
    <Layout>{content}</Layout>
    {topologyChain && <ChainTopology key={topologyChain.id} chain={topologyChain} leaseAlert={topologyChain.runtime
      ? !observed(topologyChain) ? runtimeText(topologyChain.runtime) : undefined
      : leaseWarning(topologyChain.nftLeaseIssue, 'chain')?.label} close={() => showTopology(null)} />}
    <EngineOperationModal
      isOpen={!!engineChain}
      domainOwner={engineChain && engineChain.status === 1 && nftTargetOptions(chainTargets(engineChain).join(",")).domain
        ? { kind: "chain", id: engineChain.id } : undefined}
      runtime={engineChain?.runtime}
      ruleName={engineChain?.name}
      switchTask={engineChain?.switchTask}
      operationId={engineChain?.engineOperationId}
      desiredEngine={engineChain?.chainEngine || engineChain?.effectiveEngine}
      effectiveEngine={engineChain?.effectiveEngine}
      nodeNames={nodeNames}
      onClose={() => setEngineChainId(null)}
      onCompleted={() => void reload()}
    />
  </>;
}
