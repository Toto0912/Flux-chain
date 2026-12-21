import { Alert } from "@heroui/alert";
import { useEffect, useState } from "react";
import toast from "react-hot-toast";
import type { EnginePreflightResult, preflightForwardEngine } from "@/api";

type Request = (signal: AbortSignal) => ReturnType<typeof preflightForwardEngine>;

export function EnginePreflight({ request, chain = false }: { request: Request | null; chain?: boolean }) {
  const [response, setResponse] = useState<{ request: Request; result?: EnginePreflightResult; error?: string }>();
  useEffect(() => {
    if (!request) return;
    const controller = new AbortController();
    let current = true;
    const timer = window.setTimeout(async () => {
      try {
        const res = await request(controller.signal);
        if (current) setResponse({ request, result: res.code === 0 ? res.data : undefined, error: res.msg });
      } catch {
        if (current) {
          setResponse({ request });
          toast.error("预检请求失败");
        }
      }
    }, 300);
    return () => { current = false; controller.abort(); window.clearTimeout(timer); };
  }, [request]);

  if (!request) return null;
  if (response?.request !== request) {
    return <p className="text-xs text-default-500">正在检查{chain && "全链路"}节点 nftables 资格与端口预算...</p>;
  }
  const r = response.result;
  if (!r) return <Alert variant="flat" color="warning" title="无法完成 nftables 预检" description={response.error || "未收到有效结果，请重试"} />;
  const cost = chain && r.eligible ? `（预计业务端口 ${r.portCost} / 探测端口 ${r.probeCost}）` : "";
  return <div className="space-y-2">
    <Alert variant="flat" color={r.eligible ? "success" : "warning"}
    title={`${chain ? "全链路 " : ""}nftables 预检${r.eligible ? "通过" : "未通过"}${cost}`}
    description={<div className="space-y-1 text-xs">
      <p>计费口径：{r.billingBasis || (chain ? "仅在入口按协议与方向统计链路流量" : "入口 IP 报文字节（含协议头）")}</p>
      {r.requiresDomain && <p>{chain ? "由出口节点" : "由入口节点"}解析{r.domainTargets && r.nftTargetFamily ? "，目标地址族 IPv" + r.nftTargetFamily : "独立回显域名"}
        {r.affectedNodes?.filter(n => n.role === (chain ? "exit" : "forward")).map(n => n.nodeName).filter(Boolean).map(name => " · " + name).join("")}
      </p>}
      {r.reasons?.length > 0 && <ul className="list-disc pl-4">
        {r.reasons.map((reason, i) => <li key={i}>{reason}</li>)}
      </ul>}
    </div>} />
    {r.reconnectRisk && <details className="text-xs text-default-600">
      <summary className="cursor-pointer">切换须知</summary>
      <p className="pt-1">同端口切换时连接可能短暂中断，已有 TCP 连接需要重连。若旧节点或旧 UDP 会话无法安全交接，可更换客户端源端口，或暂停发包直到旧会话过期。</p>
    </details>}
  </div>;
}
