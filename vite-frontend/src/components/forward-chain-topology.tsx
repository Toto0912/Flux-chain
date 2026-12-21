import { useEffect, useMemo, useRef, useState, useId } from "react";
import { Modal, ModalBody, ModalContent, ModalHeader } from "@heroui/modal";

import { getChainTopology } from "@/api";
import { targetKey, validTarget } from "@/utils/fields";
import "./forward-chain-topology.css";

type FifoTarget = { address: string; targetRef: string };
export type ChainTopologySummary = {
  dnsRefreshing?: boolean;
  confirmedRev?: number;
  snapshotId?: string;
  state: string;
  effectivePlan: "segmented" | "full";
  serverTime?: number;
  fifoTarget?: FifoTarget;
};
type Chain = {
  id: number;
  name: string;
  pathsJson: string;
  lastBusinessTarget?: string | null;
  topologySummary?: ChainTopologySummary;
};
type Vertex = { id: string; label: string; column: number; kind: string };
type Edge = {
  id: string;
  from: string;
  to: string;
  state: string;
  expectedCount?: number;
};
type Binding = {
  edgeId: string;
  source: "DIRECT" | "BORROWED" | "UNSAMPLED";
  sampleEdgeId?: string;
};
type Sample = {
  edgeId: string;
  logicalEdgeId: string;
  reason?: string;
  state: string;
  latencyMs?: number;
};
type Choice = {
  pathIndex: number;
  targetRef: string;
  pending: boolean;
  edgeIds: string[];
  borrowedEdgeIds?: string[];
  segmentBindings?: Binding[];
  activeTarget?: string;
  measuredMs?: number;
  estimatedMs?: number;
  state?: string;
  verifiedAt?: number;
};
type Snapshot = ChainTopologySummary & {
  confirmedNodes?: string[];
  chainId: number;
  deploymentId?: string;
  unchanged?: boolean;
  effectiveEngine?: string;
  protocol: string;
  probeMode: string;
  strategy: string;
  degradedReason?: string;
  conflict?: boolean;
  finishedAt?: number;
  selected?: Choice;
  vertices: Vertex[];
  edges?: Edge[];
  samples?: Sample[];
  sampleCount?: number;
  targets: string[];
  business: string[];
  paths?: { pathIndex: number; links: string[]; targets: string[] }[];
  warnings?: string[];
  hops?: { column: number; inboundStatus: string }[];
  checks?: {
    path: number;
    target: number;
    reading: { ms?: number; state: string };
  }[];
};
const states: Record<string, string> = {
  RUNNING: "探测中",
  STALE: "已过期",
  READY: "已完成",
  PENDING: "待核实",
  PARTIAL: "部分缺测",
  WAITING: "等待探测",
  PAUSED: "已暂停",
};
const ms = (n?: number) => (n == null ? "—" : n.toFixed(1) + " ms");
const time = (n?: number) =>
  n ? new Date(n).toLocaleTimeString("zh-CN", { hour12: false }) : "—";

// A successful port can supply a representative latency. A failed port alone
// cannot establish that a multi-port segment is down.
function indexSamples(samples: Sample[] = []) {
  const byId = new Map<string, Sample>();
  const summaries = new Map<
    string,
    { latencyMs?: number; allTimeouts: boolean; loaded: number }
  >();

  for (const s of samples) {
    let summary = summaries.get(s.logicalEdgeId);

    byId.set(s.edgeId, s);
    if (!summary) {
      summary = { allTimeouts: true, loaded: 0 };
      summaries.set(s.logicalEdgeId, summary);
    }
    summary.loaded++;
    if (s.state === "UP" && s.latencyMs != null)
      summary.latencyMs ??= s.latencyMs;
    if (s.state !== "DOWN" || s.reason !== "PROBE_TIMEOUT")
      summary.allTimeouts = false;
  }

  return { byId, summaries };
}

function useVisible() {
  const [visible, set] = useState(!document.hidden);

  useEffect(() => {
    const onChange = () => set(!document.hidden);

    document.addEventListener("visibilitychange", onChange);

    return () => document.removeEventListener("visibilitychange", onChange);
  }, []);

  return visible;
}

export function ChainTopology({
  chain,
  close,
  leaseAlert,
}: {
  chain: Chain;
  leaseAlert?: string;
  close: () => void;
}) {
  const [snapshot, setSnapshot] = useState<Snapshot>();
  const [error, setError] = useState("");
  const [retry, reload] = useState(0);
  const visible = useVisible();
  const stamp = chain.topologySummary;
  // A detail request can already contain the completed re-probe while the
  // previous list is still waiting. Never revive data older than that notice.
  const waitingForDetail = stamp?.dnsRefreshing && snapshot?.snapshotId && (
    !stamp.serverTime || !snapshot.serverTime || snapshot.serverTime < stamp.serverTime ||
    (stamp.confirmedRev != null && stamp.confirmedRev !== snapshot.confirmedRev)
  );
  const known = useRef<string>();
  const title = useRef<HTMLSpanElement>(null);
  const refresh = () => {
    // The retry button disappears during loading. Keep focus inside the dialog.
    title.current?.focus({ preventScroll: true });
    reload((x) => x + 1);
  };

  useEffect(() => {
    if (!visible) return;
    const ac = new AbortController();

    setError("");
    getChainTopology<Snapshot>(
      { id: chain.id, knownSnapshotId: known.current },
      ac.signal,
    ).then((r) => {
      if (ac.signal.aborted) return;
      if (r.code !== 0 || !r.data || r.data.chainId !== chain.id) {
        setError(r.code === 403 ? "无权查看拓扑" : r.msg || "未能读取快照");

        return;
      }
      known.current = r.data.snapshotId;
      setSnapshot((prev) =>
        r.data.unchanged && prev
          ? { ...prev, ...r.data, fifoTarget: r.data.fifoTarget }
          : r.data,
      );
    });

    return () => ac.abort();
  }, [
    chain.id,
    stamp?.snapshotId,
    stamp?.state,
    stamp?.dnsRefreshing,
    stamp?.dnsRefreshing ? stamp.serverTime : undefined,
    stamp?.confirmedRev,
    stamp?.snapshotId ? "" : chain.pathsJson,
    visible,
    retry,
  ]);

  return (
    <Modal
      isOpen
      classNames={{ base: "fc-topology", header: "fc-title", body: "fc-body" }}
      placement="center"
      scrollBehavior="inside"
      size="5xl"
      onClose={close}
    >
      <ModalContent>
        <ModalHeader>
          <span ref={title} tabIndex={-1}>
            延迟拓扑
          </span>
          <span className="fc-chain">{chain.name}</span>
        </ModalHeader>
        {error || !snapshot || waitingForDetail ? (
          <ModalBody>
            {error ? (
              <div role="alert">
                {error} <button onClick={refresh}>重新读取</button>
              </div>
            ) : (
              <p role="status">正在读取拓扑…</p>
            )}
          </ModalBody>
        ) : (
          <TopologyView
            key={snapshot.deploymentId || "initial"}
            business={chain.lastBusinessTarget}
            leaseAlert={leaseAlert}
            data={snapshot}
            refresh={refresh}
            summary={stamp}
            visible={visible}
          />
        )}
      </ModalContent>
    </Modal>
  );
}

function configuredLabel(targets: string[] | undefined, address?: string | null) {
  if (!address || !validTarget(address)) return undefined;
  const key = targetKey(address);
  return targets?.find(t => validTarget(t) && targetKey(t) === key);
}

function Icon({ kind }: { kind: string }) {
  return (
    <svg
      aria-hidden
      fill="none"
      height="26"
      stroke="currentColor"
      strokeLinecap="round"
      strokeLinejoin="round"
      strokeWidth="1.7"
      viewBox="0 0 24 24"
      width="26"
    >
      {kind === "TARGET" ? (
        <>
          <circle cx="12" cy="12" r="9" />
          <ellipse cx="12" cy="12" rx="4" ry="9" />
          <path d="M3 12h18" />
        </>
      ) : kind === "ENTRY" ? (
        <path d="M11 4h9v16h-9M3 12h12m-5-5 5 5-5 5" />
      ) : kind === "EXIT" ? (
        <path d="M13 4H4v16h9m-4-8h12m-5-5 5 5-5 5" />
      ) : (
        <>
          <rect height="6" rx="2" width="18" x="3" y="4" />
          <rect height="6" rx="2" width="18" x="3" y="14" />
          <path d="M7 7h1M7 17h1" />
        </>
      )}
    </svg>
  );
}

function NodeLabel({ node, full = false }: { node: Vertex; full?: boolean }) {
  // Keep the closing IPv6 bracket and port outside the ellipsis.
  const suffix = node.kind === "TARGET" && node.label.match(/\]?:\d+$/)?.[0];

  if (!suffix) return <b>{node.label}</b>;

  const host = node.label.slice(0, -suffix.length);

  if (full) {
    return (
      <bdi>
        {host}
        <span className="whitespace-nowrap">{suffix}</span>
      </bdi>
    );
  }

  return (
    <b className="fc-address">
      <bdi>{host}</bdi>
      {suffix}
    </b>
  );
}

function TopologyView({
  data: d,
  leaseAlert,
  summary: stamp,
  visible,
  business,
  refresh,
}: {
  data: Snapshot;
  leaseAlert?: string;
  summary?: ChainTopologySummary;
  visible: boolean;
  business?: string | null;
  refresh: () => void;
}) {
  const root = useRef<HTMLDivElement>(null);
  const uid = useId().replace(/:/g, "");
  const [width, resize] = useState(0);
  const [inView, setView] = useState(true);
  const [reduce, setReduce] = useState(false);
  const [all, showAll] = useState(false);
  const [focus, select] = useState("");
  const [hop, chooseHop] = useState(-1);
  const [physical, setPhysical] = useState<{ id?: string; rows: Sample[] }>({
    rows: [],
  });
  const [pageError, pageFailed] = useState("");
  const sel = d.selected;
  const multiple = d.business?.length > 1;
  const rotating = d.strategy === "round" || d.strategy === "rand";
  // A newer list may change or withdraw the exit choice. Keep the detail
  // snapshot stable so a list poll cannot restart failed pagination.
  const fifoTarget =
    (stamp?.snapshotId || stamp?.dnsRefreshing) &&
    stamp.snapshotId === d.snapshotId &&
    (stamp.serverTime ?? 0) > (d.serverTime ?? 0)
      ? stamp.fifoTarget
      : d.fifoTarget;
  const fifo =
    multiple &&
    d.strategy === "fifo" &&
    !sel?.pending &&
    d.state !== "PAUSED" &&
    fifoTarget &&
    configuredLabel(d.business, fifoTarget.address) &&
    d.targets?.some((_, i) => fifoTarget.targetRef === "T" + (i + 1))
      ? { ...fifoTarget, address: configuredLabel(d.business, fifoTarget.address) }
      : undefined;
  // The exit can switch independently of the last full-path measurement.
  const measuredTarget = sel?.targetRef || "T1";
  const targetId = fifo?.targetRef ?? measuredTarget;
  const otherReading = targetId !== measuredTarget;
  const vs = d.vertices || [];
  const view = vs.filter(
    (n) => hop < 0 || n.column === hop || n.column === hop + 1,
  );
  const viewIds = new Set(view.map((n) => n.id));
  // Keep the selection across hop filters without requesting off-screen samples.
  const hasFocus = viewIds.has(focus);
  const numberedTargets = d.targets?.length > 1;
  const focusedTarget = numberedTargets
    ? view.find((n) => n.id === focus && n.kind === "TARGET")
    : undefined;
  const targetButton = useRef<HTMLButtonElement>(null);
  const { chainId, snapshotId, sampleCount = 0 } = d;
  const large = sampleCount > 200;

  // The address takes its own space below the scroll area. Keep the tapped
  // target in view when that area shrinks, without scrolling on live updates.
  useEffect(() => {
    targetButton.current?.scrollIntoView({
      block: "nearest",
      inline: "nearest",
    });
  }, [focusedTarget?.id]);

  useEffect(() => {
    const node = root.current;

    if (!node) return;
    const ro = new ResizeObserver(([entry]) => resize(entry.contentRect.width));
    const io = new IntersectionObserver(([entry]) =>
      setView(entry.isIntersecting),
    );
    const mq = window.matchMedia("(prefers-reduced-motion: reduce)");
    const motion = () => setReduce(mq.matches);

    motion();
    mq.addEventListener("change", motion);
    ro.observe(node);
    io.observe(node);

    return () => {
      ro.disconnect();
      io.disconnect();
      mq.removeEventListener("change", motion);
    };
  }, [!!d.edges?.length]);
  const cached =
    large && physical.id === snapshotId && physical.rows.length === sampleCount;
  const awaitingDetails = large && !cached;
  const loading = visible && awaitingDetails && hasFocus && !pageError;

  // A refreshed detail can retry a failed page without interrupting an
  // in-flight read when the snapshot ID and sample count stay the same.
  useEffect(() => {
    pageFailed("");
  }, [d, hasFocus, visible]);

  useEffect(() => {
    if (!loading) return;
    if (!snapshotId) {
      pageFailed("快照已更换，请刷新");

      return;
    }
    const ac = new AbortController();
    const readPage = (cursor: number) =>
      getChainTopology<{
        samples: Sample[];
        snapshotId: string;
        chainId: number;
        total?: number;
      }>({ id: chainId, snapshotId, cursor }, ac.signal);
    const get = async () => {
      const rows: Sample[] = [];
      const seen = new Set<string>();

      while (rows.length < sampleCount) {
        const r = await readPage(rows.length);

        if (ac.signal.aborted) return;
        if (
          r.code !== 0 ||
          r.data?.snapshotId !== snapshotId ||
          r.data.chainId !== chainId ||
          (r.data.total != null && r.data.total !== sampleCount) ||
          !Array.isArray(r.data.samples) ||
          !r.data.samples.length ||
          rows.length + r.data.samples.length > sampleCount
        ) {
          pageFailed(r.msg || "快照已更换，请刷新");

          return;
        }
        for (const s of r.data.samples) {
          if (!s?.edgeId || seen.has(s.edgeId)) {
            pageFailed("快照已更换，请刷新");

            return;
          }
          seen.add(s.edgeId);
          rows.push(s);
        }
      }
      setPhysical({ id: snapshotId, rows });
    };

    void get();

    return () => ac.abort();
  }, [loading, chainId, snapshotId, sampleCount]);
  const edges = d.edges || [];
  const samples = cached ? physical.rows : d.samples;
  const { byId, summaries } = useMemo(() => indexSamples(samples), [samples]);
  const byEdge = new Map(edges.map((e) => [e.id, e]));
  const names = new Map(vs.map((n) => [n.id, n.label]));
  const columns = Array.from(
    { length: 1 + Math.max(0, ...vs.map((n) => n.column)) },
    (_, i) => vs.filter((v) => v.column === i),
  );
  const last = columns.length - 1;
  const rows = Math.max(1, ...columns.map((c) => c.length));
  const mobile = width <= 720;
  const dense = rows > 6 || edges.length > 40;
  const route = sel && d.paths?.[sel.pathIndex];
  const t = Number(targetId.slice(1)) - 1;
  const ids =
    otherReading && route
      ? [...route.links, route.targets[t]]
      : sel?.edgeIds || [];
  const bindings = new Map(sel?.segmentBindings?.map((b) => [b.edgeId, b]));
  const borrowed = (id: string) => {
    const binding = bindings.get(id);

    return binding
      ? binding.source === "BORROWED"
      : sel?.borrowedEdgeIds?.includes(id);
  };
  const trace = ids.map((id) => {
    const binding = bindings.get(id);

    if (binding)
      return binding.sampleEdgeId ? byId.get(binding.sampleEdgeId) : undefined;
    const sample = byId.get(id);

    // Older UDP snapshots used the representative ID even for a different listener.
    return sample?.state === "DOWN" && borrowed(id)
      ? { ...sample, state: "UNKNOWN" }
      : sample;
  });
  const path = d.confirmedNodes
    ? ["E", ...d.confirmedNodes, targetId]
    : ["E", ...trace.map((s) => byEdge.get(s?.logicalEdgeId || "")?.to || "")];
  const displayPath = path.map((n) => names.get(n)).filter(Boolean);
  const pathKnown = displayPath.length === columns.length;
  const estimate = otherReading
    ? trace.length && trace.every((s) => s?.state === "UP")
      ? trace.reduce((n, s) => n + (s?.latencyMs || 0), 0)
      : undefined
    : sel?.estimatedMs;
  const reading = otherReading
    ? d.checks?.find((c) => c.path === sel?.pathIndex && c.target === t)
        ?.reading
    : { ms: sel?.measuredMs, state: sel?.state };
  const measured = reading?.ms;
  const failed = reading?.state === "DOWN";
  const businessTarget = multiple
    ? d.strategy === "latency"
      ? configuredLabel(d.business, sel?.activeTarget)
      : fifo?.address
    : d.business?.[0];
  const sampleOnly =
    rotating ||
    d.probeMode === "udp_stun" ||
    (multiple &&
      (!sel?.targetRef ||
        !d.targets?.[t] ||
        !businessTarget ||
        !d.business.includes(businessTarget)));

  if (pathKnown && !sampleOnly && d.probeMode === "udp_echo" && businessTarget)
    displayPath[last] = businessTarget;
  const stale = d.state === "STALE";
  const historical =
    !!leaseAlert || stale || d.state === "RUNNING" || d.state === "PAUSED" || !d.snapshotId;
  const running =
    !leaseAlert &&
    width > 0 &&
    !reduce &&
    visible &&
    inView &&
    !sel?.pending &&
    ["READY", "PARTIAL"].includes(d.state) &&
    !failed &&
    !d.conflict &&
    measured != null &&
    !d.warnings?.some((s) => s.includes("不一致"));
  const touchesFocus = (e: Edge) =>
    hasFocus && (e.from === focus || e.to === focus);
  const pathStep = (edge: Edge) => {
    const step = path.indexOf(edge.to) - 1;

    return step >= 0 && path[step] === edge.from ? step : -1;
  };
  const edgeState = (edge: Edge, step: number) => {
    if (step < 0) return edge.state;
    // Some snapshots only include the measured last hop on the initial page.
    if (awaitingDetails && otherReading && edge.to === targetId && !trace[step])
      return edge.state;

    return trace[step]?.state ?? "UNKNOWN";
  };

  const incoming = new Map<string, Edge>();
  const adjacentEdges = new Map<string, Edge>();

  for (const e of edges) {
    if (path.includes(e.from)) incoming.set(e.to, e);
    if (touchesFocus(e)) adjacentEdges.set(e.from === focus ? e.to : e.from, e);
  }

  const nodeReading = (node: Vertex) => {
    const adjacent = adjacentEdges.get(node.id);
    const edge = adjacent ?? incoming.get(node.id);

    if (!edge) {
      return { title: node.column ? node.label : node.label + " · 探测起点" };
    }

    // The upstream neighbor displays its outgoing segment into the selection.
    // Resolve by the actual destination, not by the label's column.
    const step = pathStep(edge);
    const state = edgeState(edge, step);
    const id = step >= 0 ? ids[step] : undefined;
    const summary = summaries.get(edge.id);
    const delay = step >= 0 ? trace[step]?.latencyMs : summary?.latencyMs;
    let latency: string | undefined;
    let result: string;

    if (id && bindings.get(id)?.source === "UNSAMPLED") {
      result = "未单测";
    } else if (state === "DOWN") {
      const timedOut =
        step >= 0
          ? trace[step]?.reason === "PROBE_TIMEOUT"
          : summary?.allTimeouts &&
            (!awaitingDetails || summary.loaded === edge.expectedCount);

      result = timedOut ? "超时" : "不可达";
    } else if (state === "UP" || state === "PARTIAL") {
      if (delay != null) {
        latency = (id && borrowed(id) ? "≈ " : "") + ms(delay);
        result = latency.replace(" ms", "ms");
      } else {
        result = state === "UP" ? "可达" : "部分可达";
        if (awaitingDetails) {
          if (!hasFocus) result += "，点击查看延迟";
          else if (pageError) result += "，延迟读取失败，请刷新";
          else result += "，正在读取延迟";
        }
      }
    } else {
      result = "未知";
    }
    const title = `${names.get(edge.from)} → ${names.get(edge.to)} . ${result}`;

    return {
      title,
      state,
      latency: hasFocus && !adjacent ? undefined : latency,
    };
  };

  const drawn = edges
    .filter(
      (e) =>
        viewIds.has(e.from) &&
        viewIds.has(e.to) &&
        (!dense ||
          (all && edges.length <= 200) ||
          path.includes(e.from) ||
          e.to.startsWith("T") ||
          touchesFocus(e)),
    )
    .map((e) => {
      const step = pathStep(e);
      const chosen = step >= 0 && (!sampleOnly || !e.to.startsWith("T"));
      const state = edgeState(e, step);
      const adjacent = touchesFocus(e);
      const dimmed =
        hasFocus &&
        !chosen &&
        !adjacent &&
        state !== "DOWN" &&
        state !== "UNKNOWN";

      return { e, chosen, state, adjacent, dimmed };
    })
    // Draw the confirmed route and focused links last, keeping them above crossings and inside the cap.
    .sort(
      (a, b) =>
        +a.chosen - +b.chosen ||
        +a.adjacent - +b.adjacent ||
        +b.dimmed - +a.dimmed,
    )
    .slice(-200);
  const height = mobile
    ? (hop < 0 ? columns.length : 2) * 151 + 6
    : Math.max(dense ? rows * 78 : rows * 154, 288) + 54;
  const w = mobile
    ? Math.max(
        width,
        Math.max(1, ...view.map((n) => columns[n.column].length)) * 148,
      )
    : Math.max(width, (hop < 0 ? columns.length : 2) * 174);
  const points = new Map(
    view.map((n) => {
      const group = columns[n.column],
        k = group.findIndex((v) => v.id === n.id);
      const col = hop < 0 ? n.column : n.column - hop;
      const x = mobile
        ? ((k + 0.5) * w) / group.length
        : ((col + 0.5) * w) / (hop < 0 ? columns.length : 2);
      const y = mobile
        ? col * 151 + 57
        : 40 + ((k + 0.5) * (height - 52)) / group.length - (dense ? 0 : 18);

      return [n.id, { x, y }];
    }),
  );
  const rowLabel = (col: number) =>
    !col
      ? "入口服务器"
      : col === last
        ? d.probeMode === "udp_stun"
          ? "Google STUN · 测量目标"
          : d.probeMode === "udp_echo"
            ? "UDP 回显"
            : "业务目标"
        : col === last - 1
          ? "第 " + col + " 跳 · 出口"
          : "第 " + col + " 跳";
  const toggleNode = (id: string) => select(focus === id ? "" : id);
  const caption = sampleOnly ? "探测样本" : "测量目标";

  const diagram = (
    <ModalBody className="fc-content">
      <div className="fc-stats">
        <div>
          <small>{leaseAlert ? "上次确认路径" : sel?.pending ? "上次确认 · 待核实" : "已确认路径"}</small>
          <strong>
            {pathKnown
              ? displayPath.slice(0, sampleOnly ? -1 : undefined).join(" → ")
              : sel
                ? "路径 #" + sel.pathIndex
                : "等待探测"}
          </strong>
        </div>
        <div>
          <small>
            {historical && estimate != null ? "上次分段估算" : "分段估算"}
          </small>
          <strong>
            {estimate != null && ids.some(borrowed) ? "≈ " : ""}
            {ms(estimate)}
          </strong>
        </div>
        <div>
          <small>
            {historical && (measured != null || failed)
              ? "上次整链实测"
              : "整链实测"}
          </small>
          <strong>
            {failed
              ? "验证失败"
              : reading?.state === "UNKNOWN"
                ? "结果未知"
                : measured == null
                  ? "本轮未验证"
                  : ms(measured)}
          </strong>
        </div>
      </div>
      <div className="fc-meta">
        <span>
          {d.protocol?.toUpperCase()} ·{" "}
          {d.probeMode === "tcp"
            ? "TCP 建连"
            : d.probeMode === "udp_echo"
              ? "UDP 回显"
              : "UDP STUN"}
        </span>
        {d.effectiveEngine === "nftables" && (
          <span className="font-medium text-secondary">全链路 nftables</span>
        )}
        <span>
          {caption}　{d.targets?.[t]}
        </span>
        {d.probeMode === "udp_stun" && (
          <span>业务地址　{d.business?.join("、")}</span>
        )}
        <span>
          {states[d.state]} · {time(d.finishedAt || sel?.verifiedAt)}
        </span>
      </div>
      {(d.probeMode === "udp_echo" || d.probeMode === "udp_stun") && (
        <p className="break-keep">
          UDP探测使用的是独立的探测端口，不代表实际业务端口可达
        </p>
      )}
      {d.protocol === "udp" && d.probeMode === "tcp" && (
        <p>
          相邻段测量配套 TCP，不代表原生 UDP 业务端口。
          {fifo && "主备目标按配套 TCP 出口显示。"}
        </p>
      )}
      {multiple &&
        d.strategy === "fifo" &&
        !fifo &&
        d.probeMode !== "udp_stun" && (
          <p>主备目标待出口确认，末段仅显示探测结果。</p>
        )}
      {rotating && <p>最近业务目标　{configuredLabel(d.business, business) || "暂无业务目标记录"}</p>}
      {leaseAlert || stale || d.degradedReason || d.warnings?.length || sel?.pending ? (
        <p className="fc-alert" role="status">
          {[
            leaseAlert ? leaseAlert + "，图中路径仅供参考" : null,
            stale ? "历史快照已过期" : null,
            sel?.pending ? "上次确认 · 待核实" : null,
            d.degradedReason,
            ...(d.warnings || []),
          ]
            .filter(Boolean)
            .join(" · ")}
        </p>
      ) : null}
      {edges.length > 0 && (
        <>
          {dense && (
            <div className="fc-controls">
              {edges.length <= 200 && (
                <button aria-pressed={all} onClick={() => showAll(!all)}>
                  {all ? "精简线路" : "全部线路"}
                </button>
              )}
              <select
                aria-label="按跳查看"
                value={hop}
                onChange={(e) => chooseHop(+e.target.value)}
              >
                <option value={-1}>全部跳点</option>
                {columns.slice(0, -1).map((_, i) => (
                  <option key={i} value={i}>
                    {rowLabel(i)} → {rowLabel(i + 1)}
                  </option>
                ))}
              </select>
            </div>
          )}
          <div ref={root} className="fc-scroll">
            <div
              aria-label="分段延迟有向拓扑"
              className={
                "fc-map" +
                (dense && !mobile ? " compact" : "") +
                (mobile ? " vertical" : "")
              }
              role="group"
              style={{ width: w, height }}
            >
              {columns.map((col, k) => {
                const point = points.get(col[0]?.id);

                if (!point) return null;
                // Keep mobile captions on the node row, clear of the incoming curves.
                const x = mobile
                  ? col.length === 1
                    ? 60
                    : point.x + w / col.length / 2
                  : point.x;

                return (
                  <span
                    key={k}
                    className="fc-column"
                    style={{ left: x, top: mobile ? point.y - 11 : 11 }}
                  >
                    {rowLabel(k)}
                  </span>
                );
              })}
              <svg aria-hidden className="fc-links" height={height} width={w}>
                <defs>
                  <linearGradient
                    gradientUnits="objectBoundingBox"
                    id={uid}
                    x1="0"
                    x2={mobile ? "0" : "1"}
                    y1="0"
                    y2={mobile ? "1" : "0"}
                  >
                    <stop stopColor="var(--fc-blue)" />
                    <stop offset="1" stopColor="var(--fc-route)" />
                  </linearGradient>
                </defs>
                {drawn.map(({ e, chosen, state, adjacent, dimmed }) => {
                  const a = points.get(e.from)!,
                    b = points.get(e.to)!;
                  const dx = dense ? 69 : 29;
                  const mid = (a.x + b.x) / 2,
                    cy = (a.y + b.y) / 2 + 24;
                  const line = mobile
                    ? "M" +
                      a.x +
                      " " +
                      (a.y + 68) +
                      " C" +
                      a.x +
                      " " +
                      cy +
                      " " +
                      b.x +
                      " " +
                      cy +
                      " " +
                      b.x +
                      " " +
                      (b.y - 21)
                    : "M" +
                      (a.x + dx) +
                      " " +
                      a.y +
                      " C" +
                      mid +
                      " " +
                      a.y +
                      " " +
                      mid +
                      " " +
                      b.y +
                      " " +
                      (b.x - dx) +
                      " " +
                      b.y;
                  const active = chosen && (state === "UP" ||
                    (d.dnsRefreshing && state === "UNKNOWN" && !sel?.pending));
                  const candidateColor = adjacent
                    ? "var(--fc-focus)"
                    : "var(--fc-line)";

                  return (
                    <g
                      key={e.id}
                      className={active ? "chosen" : ""}
                      data-link={e.id}
                      data-state={state}
                      onClick={() => toggleNode(e.to)}
                    >
                      {chosen && (
                        <path d={line} stroke="var(--fc-bg)" strokeWidth="8" />
                      )}
                      <path
                        className="stroke"
                        d={line}
                        opacity={dimmed ? 0.19 : 1}
                        stroke={
                          state === "DOWN"
                            ? "var(--fc-red)"
                            : state === "UNKNOWN" && !active
                              ? "var(--fc-muted)"
                              : active
                                ? a.y === b.y ||
                                  a.x === b.x ||
                                  (hasFocus && e.from !== "E")
                                  ? "var(--fc-route)"
                                  : "url(#" + uid + ")"
                                : candidateColor
                        }
                        strokeDasharray={
                          state === "DOWN"
                            ? "7 5"
                            : state === "UNKNOWN"
                              ? "2 6"
                              : undefined
                        }
                        strokeWidth={chosen ? 4 : adjacent ? 2.5 : 1.7}
                      />
                      <path
                        className="hit"
                        d={line}
                        stroke="transparent"
                        strokeWidth="12"
                      />
                      {active && running && (
                        // Remount SMIL only when the geometry changes, preserving it on theme updates.
                        <circle
                          key={line}
                          fill="var(--fc-card)"
                          r="4"
                          stroke="var(--fc-route)"
                          strokeWidth="2"
                        >
                          <animateMotion
                            dur="3.8s"
                            path={line}
                            repeatCount="indefinite"
                          />
                        </circle>
                      )}
                    </g>
                  );
                })}
              </svg>
              {view.map((n) => {
                const pt = points.get(n.id)!;
                const linked = path.includes(n.id);
                const pressed = focus === n.id;
                const numbered = numberedTargets && n.kind === "TARGET";
                const prefix = numbered ? n.id + " · " : "";
                const { title: reading, state, latency } = nodeReading(n);
                const title = pressed ? `${n.label} . 已选中` : reading;

                return (
                  <button
                    key={n.id}
                    ref={n === focusedTarget ? targetButton : undefined}
                    aria-label={rowLabel(n.column) + " · " + prefix + title}
                    aria-pressed={pressed}
                    className={
                      "fc-node " +
                      (linked && !(sampleOnly && n.kind === "TARGET")
                        ? "on "
                        : "") +
                      (state || "") +
                      " " +
                      n.kind
                    }
                    data-node={n.id}
                    style={{ left: pt.x, top: pt.y }}
                    title={title}
                    onClick={() => toggleNode(n.id)}
                  >
                    <span className="fc-icon">
                      {numbered ? (
                        <span aria-hidden className="fc-target-ref">
                          {n.id}
                        </span>
                      ) : (
                        <Icon kind={n.kind} />
                      )}
                      {(state === "DOWN" ||
                        (linked && !(sampleOnly && n.kind === "TARGET"))) && (
                        <i>{state === "DOWN" ? "!" : "✓"}</i>
                      )}
                    </span>
                    <span className="fc-text">
                      <NodeLabel node={n} />
                      {latency && <span>{latency}</span>}
                    </span>
                  </button>
                );
              })}
            </div>
          </div>
          <div className="fc-legend">
            <span>已确认</span>
            <span>候选</span>
            <span>不可达</span>
            <span>未知</span>
            <small>
              {drawn.length} / {edges.length} 条区段
            </small>
          </div>
        </>
      )}
      {d.hops?.some((h) => h.inboundStatus !== "SOME_UP") && (
        <div className="fc-meta">
          {d.hops.map((h) => (
            <span key={h.column}>
              第 {h.column} 跳 ·{" "}
              {h.inboundStatus === "SOME_UP"
                ? "有可达入段"
                : h.inboundStatus === "ALL_DOWN"
                  ? "入段全部不可达"
                  : "入段待确认"}
            </span>
          ))}
        </div>
      )}
      {loading && <p role="status">正在读取区段延迟…</p>}
      {hasFocus && pageError && (
        <p role="alert">
          {pageError} <button onClick={refresh}>刷新</button>
        </p>
      )}
    </ModalBody>
  );

  return (
    <>
      {diagram}
      {focusedTarget && (
        <div className="fc-compare" role="status">
          各出口 → {focusedTarget.id} · <NodeLabel full node={focusedTarget} />
        </div>
      )}
    </>
  );
}
