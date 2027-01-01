import { useEffect, useRef, useState } from "react";
import { Button } from "@heroui/button";
import Network from "@/api/network";
import { EvidenceDialog } from "./evidence-dialog";
import { timeLabel } from "./rule-status";

type Point = { u: string; d: string };
type Info = { userId: number; userName: string; nodeName: string; tunnelName?: string; engine: string; meterEpoch: number };
interface Review extends Info {
  key: { version: string; streamKey: string; seq: number; segment: number; subjectId: number; subjectKind: string; resetEpoch: number };
  ruleName: string;
  status: string;
  reason: string; uncertaintyMs: number;
  beforeAt: number; resetAt: number; afterAt: number;
  before: Point; after: Point; crossing: Point; maximumBytes: string;
  price: { ratio: string; pricingRev: number; flowMode: number };
}
interface Gap extends Info {
  name?: string; released: boolean; streamKey: string; stamp: string; status: string;
  host?: { actor: string; reason: string; at: number; stage: string };
  evidence: { verifiedAt?: number; missingTerminal?: boolean; detail: {
    permanent: boolean; lastTrusted: Point; lastAt: number; lastACK: number;
    missing: string; available: string; reason: string;
  } };
}

const point = ({ u, d }: Point) => `上行 ${u} B · 下行 ${d} B`;
const subject = (r: Review) => r.key.subjectKind === "grant" ? `${r.tunnelName || "隧道"} 授权` : "用户额度";
const label = (v: Info, name?: string) => [v.userName, name || "原转发", v.nodeName || "原节点", v.engine].filter(Boolean).join(" · ");
const precise = (ms: number) => timeLabel(ms) + "." + String(ms % 1000).padStart(3, "0");

function Impact({ item }: { item: Review }) {
  const r = item;
  return <>
    <div className="space-y-1">
      <strong className="break-words">{label(r, r.ruleName)}</strong>
      <p className="text-xs text-default-600">{subject(r)} · 计量代 {r.meterEpoch} · 第 {r.key.seq} 包 · 第 {r.key.segment} 段</p>
    </div>
    <dl className="space-y-3 rounded-xl bg-default-100 p-3 text-sm tabular-nums">
      <div><dt className="text-xs text-default-600">前一采样点 · {precise(r.beforeAt)}</dt><dd>{point(r.before)}</dd></div>
      <div><dt className="text-xs text-default-600">账期或清零边界</dt><dd>{precise(r.resetAt)}</dd></div>
      <div><dt className="text-xs text-primary">后一采样点 · {precise(r.afterAt)}</dt><dd>{point(r.after)}</dd></div>
      <div><dt className="text-xs text-default-600">跨界计费量 · 倍率 {r.price.ratio} · 计费版本 {r.price.pricingRev}</dt><dd>{point(r.crossing)}</dd></div>
    </dl>
    <p className="text-warning-700 dark:text-warning-400">{r.status === "unresolved" ? r.reason + "。时间误差范围 ±" + r.uncertaintyMs + " 毫秒。仅在已核实原件后确认，未能精确拆分的部分将计入首个不确定边界之前，已有精确切分保留。" : "该段全部计入清零前的历史用量。"}本期可能少计，最多 {r.maximumBytes} 字节。</p>
    <p>本次只核定这一笔的归属。清零时间保持不变，其他主体与整包仍需按原流程核实。</p>
  </>;
}

export function BillingReviews({ userId }: { userId?: number }) {
  const [items, setItems] = useState<Review[]>([]);
  const [gaps, setGaps] = useState<Gap[]>([]);
  const [error, setError] = useState("");
  const [revision, setRevision] = useState(0);
  const [busy, setBusy] = useState(false);
  const [selected, select] = useState<Review>();
  const [gap, inspect] = useState<Gap>();
  const details = useRef<HTMLDetailsElement>(null);
  const refresh = () => setRevision(v => v + 1);

  useEffect(() => {
    let closed = false;
    setBusy(true);
    void Promise.all([Network.post<Review[]>("/billing/adjustments"), Network.post<Gap[]>("/billing/gaps")]).then(([a, g]) => {
      if (closed) return;
      setBusy(false);
      if (a.code !== 0 || g.code !== 0 || !a.data || !g.data) {
        setError("暂时无法核实计量记录，请刷新。");
        return;
      }
      setError("");
      setItems(a.data);
      setGaps(g.data);
    });
    return () => { closed = true; };
  }, [revision, userId]);
  const visible = items.filter(v => !userId || v.userId === userId);
  const issues = gaps.filter(v => !userId || v.userId === userId);
  const count = issues.length + visible.length;
  if (userId && !count && !error) return null;

  return <>
    <details ref={details} className="my-4 min-w-0 rounded-xl border border-divider bg-content1 px-4 py-3 text-sm">
      <summary className="cursor-pointer font-medium">
        计量核实
        {count > 0 && <span className="ml-2 text-warning-700 dark:text-warning-400">{visible.length} 笔跨界归属 · {issues.length} 处缺口</span>}
        {error && <span className="ml-2 text-danger">读取失败</span>}
      </summary>
      <div className="mt-3 flex flex-wrap items-center justify-between gap-2">
        <p className="text-xs text-default-500">清零归属与计量缺口分别核实。时间均为北京时间。</p>
        <Button size="sm" variant="flat" onPress={refresh} isLoading={busy}>刷新计量记录</Button>
      </div>
      {error && <p role="alert" className="mt-2 text-danger">{error}</p>}
      {!count && !busy && !error && <p className="mt-2 text-default-600">当前没有待核实的记录</p>}
      {visible.map(r => <div key={r.key.version} className="mt-3 flex flex-wrap items-center justify-between gap-2 border-t border-divider pt-3">
        <div className="min-w-0 space-y-1">
          <b className="break-all">{label(r, r.ruleName)}</b>
          <p className="text-xs text-default-600">{subject(r)} · 边界 {precise(r.resetAt)} · 跨界 {r.maximumBytes} 字节</p>
        </div>
        {r.status === "review" || r.status === "unresolved"
          ? <Button color="primary" variant="flat" size="sm" isDisabled={!!error || busy} onPress={() => select(r)}>{r.status === "unresolved" ? "核对跨界归属" : "核对清零归属"}</Button>
          : <span className="text-xs text-default-500">归属已核定 · 整包待确认</span>}
      </div>)}
      {issues.map(g => <div key={g.streamKey} className="mt-3 space-y-2 border-t border-divider pt-3">
        <b className="break-all">{label(g, g.name)}</b>
        <p className="text-danger">{g.status}</p>
        <p className="text-xs text-default-600">计量代 {g.meterEpoch} · 最后可信位置 {precise(g.evidence.detail.lastAt)} · 第 {g.evidence.detail.lastACK} 包 · {point(g.evidence.detail.lastTrusted)}</p>
        <p className="text-xs">{g.released ? "已核实物理清理，可释放的端口已释放" : "物理清理待核实"} · 原账仍未结清</p>
        {g.host && <p className="break-words text-xs">退役依据 · {g.host.actor} · {timeLabel(g.host.at)} · {g.host.reason}</p>}
        {g.evidence.detail.permanent
          ? <p className="break-words text-xs text-default-600">无法还原的依据 · {timeLabel(g.evidence.verifiedAt)} · {g.evidence.detail.reason}</p>
          : <>
            <p className="text-xs text-default-600">{g.evidence.missingTerminal ? "缺少末次用量或停流终点。" : "缺少连续计量证据。"}请检查原节点账本、未确认的原包和匹配的备份。</p>
            <Button variant="flat" size="sm" color="warning" isDisabled={!!error || busy} onPress={() => inspect(g)}>核查原件</Button>
          </>}
      </div>)}
    </details>
    {selected && <EvidenceDialog title={selected.status === "unresolved" ? "核定到边界之前" : "按清零后首个采样点核定"} reasonLabel="本笔核定理由" submitLabel="确认本笔归属"
      submit={reason => Network.post("/billing/approve", { ...selected.key, decision: selected.status === "unresolved" ? "before-uncertain-boundary" : "first-after-reset", reason })}
      close={() => select(undefined)} refresh={refresh}>
      <Impact item={selected} />
    </EvidenceDialog>}
    {gap && <EvidenceDialog title="单独核查计量原件" submitLabel="已核查，确认无法还原" reasonLabel="原件核查结果及无法还原的依据"
      submit={reason => Network.post("/billing/unrecoverable", { streamKey: gap.streamKey, stamp: gap.stamp, reason })}
      close={() => inspect(undefined)} refresh={refresh}>
      <b className="break-words">{label(gap, gap.name)}</b>
      <p>最后可信读数 · {precise(gap.evidence.detail.lastAt)} · {point(gap.evidence.detail.lastTrusted)}</p>
      {gap.host && <p>已记录退役依据 · {gap.host.reason}</p>}
      <p className="text-danger">仅当核查原始账本、备份和未确认包后仍无法恢复时确认。原账保留，受影响业务继续受限。只有独立核实无冲突的资源才会释放。</p>
    </EvidenceDialog>}
  </>;
}
