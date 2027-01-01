import { useEffect, useReducer, useState } from "react";
import { Button } from "@heroui/button";
import { Card, CardBody } from "@heroui/card";
import { EvidenceDialog } from "./evidence-dialog";
import { Link } from "react-router-dom";
import { detachedForwardCount, detachedForwards, retireForwardNode, type CleanupRow } from "@/api";

export function useForwardCleanup(enabled: boolean) {
  const [expanded, setExpanded] = useState(false);
  const [total, setTotal] = useState<number>();
  const [revision, refresh] = useReducer((value: number) => value + 1, 0);

  useEffect(() => {
    if (!enabled) return;
    let disposed = false;
    let loading = false;
    let timer: ReturnType<typeof setTimeout>;
    const sync = async () => {
      if (loading || document.hidden) return;
      clearTimeout(timer);
      loading = true;
      const res = await detachedForwardCount();
      loading = false;
      if (disposed) return;
      const valid = res.code === 0 && Number.isSafeInteger(res.data) && res.data >= 0;
      // Keep the last confirmed count during a network interruption.
      if (valid) setTotal(res.data);
      timer = setTimeout(sync, valid && res.data === 0 ? 30000 : 10000);
    };
    void sync();
    document.addEventListener("visibilitychange", sync);
    return () => {
      disposed = true;
      clearTimeout(timer);
      document.removeEventListener("visibilitychange", sync);
    };
  }, [enabled, expanded, revision]);

  const button = enabled && (
    <div className="group inline-flex">
      {/* 角标跟随按钮，提示框由外层工具栏定位，换行后仍留在内容区内。 */}
      <div className="relative inline-flex">
        <Button
          size="sm" color="primary" className="px-3.5" aria-expanded={expanded}
          aria-describedby="node-cleanup-tooltip"
          aria-label={total ? `节点清理记录，共 ${total} 条` : "节点清理记录"}
          onPress={() => setExpanded(value => !value)}
        >
          节点清理记录
        </Button>
        {total !== undefined && total > 0 && (
          <span aria-hidden="true" className="pointer-events-none absolute -right-2 -top-2.5 z-10 inline-flex h-5 min-w-5 items-center justify-center rounded-full bg-danger px-1 text-[11px] font-semibold leading-none tabular-nums text-danger-foreground ring-2 ring-background">
            {total > 99 ? "99+" : total}
          </span>
        )}
      </div>
      <div id="node-cleanup-tooltip" role="tooltip" hidden={expanded}
        className="pointer-events-none invisible absolute left-0 top-full z-50 mt-2 w-72 max-w-full rounded-lg border border-divider bg-content1 px-3 py-2 text-xs leading-relaxed text-foreground opacity-0 shadow-medium transition-opacity group-hover:visible group-hover:opacity-100 group-focus-within:visible group-focus-within:opacity-100">
        查看已从面板移除、仍在等待节点确认清理的转发规则。仅当节点已永久退役或销毁时，才可手动确认退役。
      </div>
    </div>
  );

  const records = enabled && expanded && (
    <CleanupPanel total={total} revision={revision} refresh={refresh} />
  );
  return { button, records, refresh };
}

type Retirement = { row: CleanupRow; node: number; name: string };
type CleanupProps = { total?: number; refresh: () => void };

async function confirmRetirement({ row, node, name }: Retirement, reason: string) {
  // The selected row can be on a later page or already cleaned up.
  const result = await detachedForwards(row.id - 1);
  if (result.code !== 0 || !Array.isArray(result.data)) {
    return { code: -1, msg: "无法核实清理记录，未提交。请稍后重试。" };
  }
  const current = result.data.find(item => item.id === row.id);
  if (!current?.retirableNodes.includes(node) || ruleLabel(current) !== ruleLabel(row) ||
      (current.nodeNames?.[node]?.trim() || "名称未记录") !== name) {
    return { code: 409, msg: "清理记录已变化，未提交。请关闭后重新核对。" };
  }
  return retireForwardNode(row.id, node, reason);
}

function CleanupPanel({ total, revision, refresh }: CleanupProps & { revision: number }) {
  const [retiring, setRetiring] = useState<Retirement>();
  return <>
    <CleanupList key={`${revision}-${total}`} total={total} refresh={refresh}
      retiring={!!retiring} setRetiring={setRetiring} />
    {retiring && <EvidenceDialog title="确认旧节点物理退役" reasonLabel="旧主机和配置已清除的依据"
      submitLabel="确认物理退役" close={() => setRetiring(undefined)} refresh={refresh}
      submit={reason => confirmRetirement(retiring, reason)}>
      <b className="break-all">{ruleLabel(retiring.row)} · 节点「{retiring.name}」</b>
      <p>仅在旧节点已永久退役或销毁、旧配置已清除后确认。临时离线请等待节点重连。</p>
      <p className="text-warning-700 dark:text-warning-400">如缺少末次用量，将保留原账和端口。请在用户管理中逐笔核查原件，另行确认无法还原后再核实端口冲突。</p>
    </EvidenceDialog>}
  </>;
}

function CleanupList({ total, refresh, retiring, setRetiring }: CleanupProps & {
  retiring: boolean; setRetiring: (item: Retirement) => void;
}) {
  const [rows, setRows] = useState<CleanupRow[]>([]);
  const [after, setAfter] = useState(0);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");

  useEffect(() => {
    let current = true;
    setLoading(true);
    setError("");
    void detachedForwards(after).then(res => {
      if (!current) return;
      setLoading(false);
      if (res.code !== 0 || !Array.isArray(res.data)) {
        setError(res.msg || "读取清理记录失败");
        return;
      }
      setRows(prev => after ? [...prev, ...res.data] : res.data);
    });
    return () => { current = false; };
  }, [after]);

  return (
    <Card className="mb-6 border border-divider shadow-sm">
      <CardBody className="gap-2 py-3 text-sm">
        <div className="flex items-center justify-between">
          <span className="font-medium">节点清理记录{total !== undefined && `（${total} 条）`}</span>
          <Button size="sm" variant="light" onPress={refresh} isDisabled={retiring}>刷新</Button>
        </div>
        {!loading && !error && rows.length === 0 && <p className="text-default-500">当前没有遗留清理记录</p>}
        {rows.map(row => (
          <div key={row.id} className="flex min-w-0 flex-wrap items-center gap-2 border-t border-divider pt-2">
            <span className="min-w-0 break-all">{ruleLabel(row)}</span>
            <span className={row.stopPending === false ? "text-success-700" : "text-warning-700"}>
              {row.stopPending === false ? "已停流" : "停流待确认"}
            </span>
            <span className="text-default-600">等待节点清理</span>
            {(row.pendingNodes || row.retirableNodes).map(node => {
              const name = row.nodeNames?.[node]?.trim() || "名称未记录";
              return row.retirableNodes.includes(node) ? (
                <Button key={node} size="sm" variant="flat" color="warning"
                  className="h-auto min-h-8 max-w-full whitespace-normal break-all py-1"
                  isDisabled={retiring} onPress={() => setRetiring({row, node, name})}>
                  确认节点「{name}」退役
                </Button>
              ) : row.reviewNodes?.includes(node) ?
                <Link key={node} className="break-all text-warning-700 underline dark:text-warning-400" to="/user">
                  节点「{name}」已记录退役 · 前往核查计量原件
                </Link> : <span key={node} className="break-all text-default-500">节点「{name}」</span>;
            })}
          </div>
        ))}
        {loading && <p role="status" className="text-default-500">正在读取清理记录…</p>}
        {error && <p role="alert" className="text-danger">{error}</p>}
        {!error && !loading && rows.length > 0 && rows.length % 100 === 0 && rows.length < (total ?? Infinity) && (
          <Button size="sm" variant="flat" onPress={() => setAfter(rows[rows.length - 1].id)}>读取更多</Button>
        )}
      </CardBody>
    </Card>
  );
}

function ruleLabel(row: CleanupRow) {
  if (row.ruleName?.trim()) return `规则「${row.ruleName}」`;
  return row.tunnelName ? `历史规则（名称未记录，隧道「${row.tunnelName}」）` : "历史规则（名称未记录）";
}
