import { useEffect, useState } from "react";
import { Button } from "@heroui/button";
import { readDomainStatus, type DnsNode, type DnsTarget } from "@/api";

const reasons: Record<string, string> = {
  TIMEOUT: "解析超时",
  // The resolver also reports NOT_FOUND for an empty A/AAAA answer.
  NOT_FOUND: "所选地址族未查到记录",
  LOOKUP_FAILED: "解析失败",
  NO_ADDRESS: "没有可用地址",
  BUDGET_EXHAUSTED: "本轮未完成",
  FAMILY_MISMATCH: "地址族不匹配",
  POLICY_REJECTED: "地址未通过安全检查",
  ECHO_REJECTED: "回显地址不可用",
  PUBLISH_FAILED: "节点未能更新目标，等待重试",
  HEALTH_FAILED: "当前地址未通过健康检查",
};

const time = (value?: number) =>
  value && Number.isFinite(value) ? new Date(value).toLocaleString() : "暂无记录";

function AddressRow({ row, at }: { row: DnsTarget; at: number }) {
  const labels: string[] = [];
  if (row.pending) {
    labels.push(row.guarded ? "状态待核实" : "入口保护待同步");
  } else {
    if (!row.addressVersion) labels.push("未解析");
    if (row.candidate && row.reason === "HEALTH_FAILED") labels.push("候选地址探活失败，等待重试");
    else if (row.candidate) labels.push("正在验证候选地址");
    else if (row.reason) labels.push(reasons[row.reason] || "等待重试");
    if (row.cached || (row.candidate && row.addressVersion)) labels.push("沿用上次地址");
  }
  const seconds = row.cached && row.successAt && at >= row.successAt
    ? Math.floor((at - row.successAt) / 1000) : undefined;

  return (
    <div className="min-w-0 break-all border-t border-divider py-2 text-xs leading-5">
      <div className="flex flex-wrap items-baseline gap-x-2">
        <strong className="font-medium">{row.target}</strong>
        <span className="text-default-500">{row.transport.toUpperCase()} · IPv{row.family}</span>
      </div>
      {labels.length > 0 && <div className="text-warning-700 dark:text-warning-400">{labels.join(" · ")}</div>}
      {!row.pending && <>
        <div className="flex flex-wrap gap-x-2">
          {row.ip && <code className="font-mono">{row.ip}</code>}
          {!!row.addressVersion && <span>地址版本 {row.addressVersion}</span>}
          {row.member !== undefined && <span>{row.member ? "可接收新连接" : "未入池"}</span>}
        </div>
        <div className="text-default-500">最近查询 {time(row.attemptAt)}</div>
        <div className="text-default-500">最后成功 {time(row.successAt)}
          {seconds !== undefined && <>（缓存 {seconds} 秒）</>}
        </div>
        <div className="text-default-500">地址变更 {time(row.changedAt)}</div>
      </>}
    </div>
  );
}

export function EngineDomainStatus({ kind, id }: { kind: "chain" | "forward"; id: number }) {
  const [round, setRound] = useState(0);
  const [snapshot, setSnapshot] = useState<{ nodes: DnsNode[]; at: number }>();

  useEffect(() => {
    const controller = new AbortController();
    const load = async () => {
      let nodes: DnsNode[] = [];
      try {
        const r = await readDomainStatus(kind, id, controller.signal);
        if (r.code === 0 && Array.isArray(r.data?.nodes)) nodes = r.data.nodes;
      } finally {
        if (!controller.signal.aborted) setSnapshot({ nodes, at: Date.now() });
      }
    };
    void load().catch(() => {});
    return () => controller.abort();
  }, [id, kind, round]);

  return (
    <section className="rounded-lg border border-divider px-3 pb-1" aria-label="DNS 状态">
      <div className="flex items-center justify-between py-2">
        <h3 className="text-sm font-medium">DNS 状态</h3>
        <Button size="sm" variant="flat" aria-disabled={!snapshot} onPress={() => {
          if (!snapshot) return;
          setSnapshot(undefined);
          setRound(n => n + 1);
        }}>刷新 DNS 状态</Button>
      </div>
      <div aria-live="polite" className="pb-2 text-xs text-default-500">
        {!snapshot ? "正在读取节点记录…" : !snapshot.nodes.length ? "状态待核实" :
          <>读取于 {time(snapshot.at)}，仅展示节点记录。</>}
      </div>
      {snapshot?.nodes.map((node, index) => (
        <div key={index}>
          {node.nodeName && <div className="break-all py-1 text-xs font-medium">{node.nodeName}</div>}
          {node.pending || !node.targets?.length ? <p className="pb-2 text-xs text-warning-600">状态待核实</p> :
            node.targets.map((row, i) => <AddressRow key={i} row={row} at={snapshot.at} />)}
        </div>
      ))}
    </section>
  );
}
