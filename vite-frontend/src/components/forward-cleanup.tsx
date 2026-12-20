import { useEffect, useReducer, useState } from "react";
import { Button } from "@heroui/button";
import { Card, CardBody } from "@heroui/card";
import toast from "react-hot-toast";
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
    <div className="relative inline-flex group">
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
      <div id="node-cleanup-tooltip" role="tooltip" hidden={expanded}
        className="pointer-events-none invisible absolute left-0 top-full z-50 mt-2 w-60 max-w-[70vw] rounded-lg border border-divider bg-content1 px-3 py-2 text-xs leading-relaxed text-foreground opacity-0 shadow-medium transition-opacity group-hover:visible group-hover:opacity-100 group-focus-within:visible group-focus-within:opacity-100 sm:left-auto sm:right-0 sm:w-72">
        查看已从面板移除、仍在等待节点确认清理的转发规则。仅当节点已永久退役或销毁时，才可手动确认退役。
      </div>
    </div>
  );

  const records = enabled && expanded && (
    <CleanupList key={`${revision}-${total}`} total={total} refresh={refresh} />
  );
  return { button, records, refresh };
}

function CleanupList({ total, refresh }: { total?: number; refresh: () => void }) {
  const [rows, setRows] = useState<CleanupRow[]>([]);
  const [after, setAfter] = useState(0);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [retiring, setRetiring] = useState(false);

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

  const retire = async (row: CleanupRow, node: number, name: string) => {
    if (!window.confirm(`${ruleLabel(row)}仍在等待节点「${name}」清理。仅在该节点已永久退役且已清除旧配置后，才能确认退役。继续？`)) return;
    setRetiring(true);
    const res = await retireForwardNode(row.id, node);
    if (res.code !== 0) toast.error(res.msg || "确认节点退役失败");
    refresh();
  };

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
            <span className="min-w-0 break-all">{ruleLabel(row)} · 等待节点清理</span>
            {(row.pendingNodes || row.retirableNodes).map(node => {
              const name = row.nodeNames?.[node]?.trim() || "名称未记录";
              return row.retirableNodes.includes(node) ? (
                <Button key={node} size="sm" variant="flat" color="warning"
                  className="h-auto min-h-8 max-w-full whitespace-normal break-all py-1"
                  isDisabled={retiring} onPress={() => retire(row, node, name)}>
                  确认节点「{name}」退役
                </Button>
              ) : <span key={node} className="break-all text-default-500">节点「{name}」</span>;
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
