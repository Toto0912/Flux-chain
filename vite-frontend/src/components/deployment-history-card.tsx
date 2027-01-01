import { useCallback, useEffect, useRef, useState } from "react";
import { Button } from "@heroui/button";
import { Card, CardBody, CardHeader } from "@heroui/card";
import { Chip } from "@heroui/chip";
import { Divider } from "@heroui/divider";
import { Modal, ModalBody, ModalContent, ModalFooter, ModalHeader } from "@heroui/modal";
import toast from "react-hot-toast";
import {
  getDeploymentStatus, previewDeployments, updateDeploymentStatus,
  type DeploymentPreview, type DeploymentStatus,
} from "@/api/deployment-history";
import { SearchIcon } from "@/components/icons";
import { billingZone } from "@/utils/expiry";

const scanTime = new Intl.DateTimeFormat("zh-CN", {
  timeZone: billingZone, hourCycle: "h23",
  year: "numeric", month: "2-digit", day: "2-digit",
  hour: "2-digit", minute: "2-digit", second: "2-digit",
});

const blockedReasons = {
  maintenance: "面板处于维护阶段，自动回收暂不可用。",
  restore: "恢复资料尚待核实，自动回收已暂停。",
  rollback: "回退准备或回执状态尚待核实，自动回收已暂停。",
  setting: "无法核实本机设置，当前已暂停。请检查面板状态目录，再保存关闭状态。",
};

const keptReasons: Record<string, string> = {
  recent: "近期更新", otherOperation: "创建及其他操作", referenced: "仍有引用",
  retry: "曾经重试", unsettled: "待结清", adjustment: "账务调整",
  removedOwner: "规则已移除", frozen: "规则已冻结", changed: "部署已变化",
  unstable: "后续部署待确认", chainPointer: "链路版本待核实",
  restore: "恢复待核实", migration: "迁入记录",
};

function bytesLabel(bytes: number) {
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let index = 0;
  while (bytes >= 1024 && index < units.length - 1) { bytes /= 1024; index++; }
  return bytes.toLocaleString("zh-CN", { maximumFractionDigits: 1 }) + " " + units[index];
}

function PreviewResult({ result, onClose }: { result: DeploymentPreview; onClose: () => void }) {
  const { eligible, counts, scanned, skipped, at } = result;
  const kept: Record<string, number> = {};
  for (const [reason, n] of Object.entries(skipped)) {
    const label = keptReasons[reason] ?? "资料待核实";
    kept[label] = (kept[label] ?? 0) + n;
  }
  const metrics = [
    ["部署记录", eligible.operations, counts.operations],
    ["节点记录", eligible.nodes, counts.nodes],
    ["命令记录", eligible.commands, counts.commands],
  ] as const;
  return (
    <section aria-label="回收预览" aria-live="polite" className="rounded-xl border border-divider p-4 space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-1">
        <h3 className="font-semibold">预计可回收 <span className="text-xs font-normal text-default-500">/ 当前总数</span></h3>
        <div className="flex flex-wrap items-center gap-2">
          <span className="text-xs text-default-500">
            {at.toLocaleTimeString("zh-CN")} · 已核查 {scanned.toLocaleString()} 条部署记录
          </span>
          <Button size="sm" variant="light" color="primary" className="min-w-0 px-2" onPress={onClose}>收起预览</Button>
        </div>
      </div>
      <dl className="grid grid-cols-2 sm:grid-cols-4 gap-4 tabular-nums">
        {metrics.map(([label, n, total]) => (
          <div key={label}>
            <dt className="text-sm text-default-600">{label}</dt>
            <dd className="mt-1 text-xl font-semibold text-primary">
              {n.toLocaleString()} <span className="text-sm font-normal text-default-500">/ {total.toLocaleString()}</span>
            </dd>
          </div>
        ))}
        <div>
          <dt className="text-sm text-default-600">计划及回执正文</dt>
          <dd className="mt-1 text-xl font-semibold">{bytesLabel(eligible.bytes)}</dd>
        </div>
      </dl>
      {Object.keys(kept).length > 0 && (
        <div className="flex flex-wrap gap-2 items-center text-sm text-default-600">
          <span>保留原因</span>
          {Object.entries(kept).map(([label, n]) => (
            <Chip key={label} size="sm" variant="flat">{label} {n.toLocaleString()}</Chip>
          ))}
        </div>
      )}
      <p className="text-xs text-default-500 leading-relaxed">
        {scanned === 0 ? "暂无部署记录。" : eligible.operations === 0 ? "暂无可回收的历史记录。" : "预览只读，执行时会逐条复核。"}
        数据库可复用腾出的空间，磁盘占用可能不会立即减少。
      </p>
    </section>
  );
}

export default function DeploymentHistoryCard() {
  const [status, setStatus] = useState<DeploymentStatus>();
  const [reading, setReading] = useState(true);
  const [error, setError] = useState("");
  const [confirm, setConfirm] = useState<string>();
  const [saving, setSaving] = useState(false);
  const [result, setResult] = useState<DeploymentPreview>();
  const [progress, setProgress] = useState<number>();
  const [previewError, setPreviewError] = useState("");
  const read = useRef<AbortController>();
  const scan = useRef<AbortController>();
  const writing = useRef(false);
  const mounted = useRef(false);

  const refresh = useCallback(async () => {
    if (writing.current) return;
    read.current?.abort();
    const controller = read.current = new AbortController();
    setReading(true);
    const res = await getDeploymentStatus(controller.signal);
    if (controller.signal.aborted) return;
    setReading(false);
    if (res.code !== 0 || !res.data?.revision) {
      setStatus(undefined);
      setConfirm(undefined);
      setError(res.msg || "未能读取自动回收状态，请重试");
      return;
    }
    setStatus(res.data);
    setError("");
    // Never carry an approval across a CLI change, a restart or a stale tab.
    setConfirm(old => old === res.data.revision && !res.data.enabled && !res.data.blocked ? old : undefined);
  }, []);

  useEffect(() => {
    mounted.current = true;
    void refresh();
    if (location.hash === "#deployment-history") {
      document.getElementById("deployment-history")?.scrollIntoView({ block: "center" });
    }
    const resume = () => { if (!document.hidden) void refresh(); };
    window.addEventListener("focus", resume);
    window.addEventListener("pageshow", resume);
    document.addEventListener("visibilitychange", resume);
    return () => {
      mounted.current = false;
      read.current?.abort();
      scan.current?.abort();
      window.removeEventListener("focus", resume);
      window.removeEventListener("pageshow", resume);
      document.removeEventListener("visibilitychange", resume);
    };
  }, [refresh]);

  const cancelPreview = () => {
    scan.current?.abort();
    setProgress(undefined);
  };

  const preview = async () => {
    cancelPreview();
    const controller = scan.current = new AbortController();
    setProgress(0);
    setResult(undefined);
    setPreviewError("");
    try {
      const data = await previewDeployments(controller.signal, setProgress);
      if (!controller.signal.aborted) setResult(data);
    } catch {
      if (!controller.signal.aborted) setPreviewError("预览未完成，请重新预览。");
    } finally {
      if (!controller.signal.aborted) setProgress(undefined);
    }
  };

  const save = async (enable: boolean) => {
    if (!status || writing.current || reading ||
        (enable && (status.blocked || status.enabled || confirm !== status.revision))) return;
    writing.current = true;
    setSaving(true);
    cancelPreview();
    const res = await updateDeploymentStatus(enable, status.revision);
    writing.current = false;
    if (!mounted.current) return;
    setConfirm(undefined);
    setSaving(false);
    if (res.code === 0) {
      toast.success(enable ? "自动回收已启用，将在下一轮核查时执行" : "自动回收已关闭");
    } else {
      toast.error(res.transportError ? "未收到保存结果，请核对最新状态" : res.msg || "保存失败，请核对最新状态");
    }
    await refresh();
  };

  const blocked = status?.blocked;
  const busy = reading || saving;
  const label = !status ? (reading ? "读取中" : "待核实") :
    blocked ? "暂不可用" : status.enabled ? "自动回收已启用" : "自动回收已关闭";
  return (
    <Card id="deployment-history" className="mt-6 shadow-md">
      <CardHeader className="pb-4">
        <div className="flex gap-3 w-full items-center">
          <div className="w-9 h-9 rounded-lg bg-primary-100 text-primary-600 flex items-center justify-center shrink-0">
            <svg aria-hidden="true" className="w-5 h-5" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.8">
              <ellipse cx="12" cy="5" rx="8" ry="3" />
              <path d="M4 5v14a8 3 0 0 0 16 0V5M4 12a8 3 0 0 0 16 0" />
            </svg>
          </div>
          <div className="flex-1 flex flex-wrap items-center gap-2">
            <h2 className="text-xl font-semibold">nftables 部署历史</h2>
            <Chip size="sm" variant="flat" color={blocked || error ? "warning" : status?.enabled ? "success" : "default"}>
              {label}
            </Chip>
          </div>
          <Button size="sm" variant="light" isIconOnly title="刷新状态" aria-label="刷新部署历史状态"
            isLoading={reading} isDisabled={busy} onPress={() => void refresh()}>
            <svg aria-hidden="true" className="w-5 h-5" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round">
              <path d="M20 11a8 8 0 1 0-2 6M20 5v6h-6" />
            </svg>
          </Button>
        </div>
      </CardHeader>
      <Divider />
      <CardBody className="gap-4 pt-4 text-sm">
        {error && <div role="alert" className="flex gap-2 items-center text-warning-700">
          {error}<Button size="sm" variant="flat" isDisabled={busy} onPress={() => void refresh()}>重试</Button>
        </div>}
        {status && <>
          <p className="leading-relaxed text-default-600">
            每条普通转发和转发链保留最近 {status.keep} 次已确认的常规更新。创建、切换、待结清及恢复所需的记录会继续保留。
          </p>
          {blocked && <p role="alert" className="text-warning-700">
            {status.enabled && "已设置启用。"}{blockedReasons[blocked]}
          </p>}
          <div className="flex flex-wrap items-center gap-2">
            {progress === undefined ? (
              <Button variant="flat" color="primary" startContent={<SearchIcon size={17} />}
                isDisabled={saving} onPress={() => void preview()}>{result ? "重新预览" : "预览回收"}</Button>
            ) : (
              <Button variant="flat" onPress={cancelPreview}>取消预览</Button>
            )}
            {status.enabled || blocked === "setting" ? (
              <Button color="warning" variant="flat" isLoading={saving} isDisabled={busy}
                onPress={() => void save(false)}>{status.enabled ? "暂停自动回收" : "保存关闭状态"}</Button>
            ) : (
              <Button color="primary" isDisabled={busy || !!blocked}
                onPress={() => setConfirm(status.revision)}>启用自动回收</Button>
            )}
            <span className="text-default-500 text-xs">每 {status.intervalMinutes} 分钟最多核查 {status.batchSize} 条</span>
          </div>
          <div className="space-y-1 text-default-600 tabular-nums">
            <div className="flex flex-wrap items-baseline gap-x-2">
              <span>最近一次完整遍历</span>
              {status.lastFullScanAt ? (
                <time className="whitespace-nowrap text-foreground" dateTime={new Date(status.lastFullScanAt).toISOString()}>
                  {scanTime.format(status.lastFullScanAt)}<span className="text-xs text-default-500">（北京时间）</span>
                </time>
              ) : <span>暂无记录</span>}
            </div>
            {(status.enabled || status.lastScanned > 0) && (
              <div>
                {status.lastScanned === 0 ? "本次启动后尚未核查到部署记录" : <>
                  最近一批核查 {status.lastScanned} 条，回收 {status.lastReclaimed} 条
                  {status.lastFailures > 0 && <span className="text-danger">，{status.lastFailures} 条出错，请检查面板日志</span>}
                </>}
              </div>
            )}
          </div>
          {progress !== undefined && <p role="status">正在预览，已核查 {progress.toLocaleString()} 条部署记录…</p>}
          {previewError && <p role="alert" className="text-warning-700">{previewError}</p>}
          {result && <PreviewResult result={result} onClose={() => setResult(undefined)} />}
        </>}
      </CardBody>
      <Modal isOpen={!!confirm} onClose={() => { if (!writing.current) setConfirm(undefined); }}
        isDismissable={!saving} isKeyboardDismissDisabled={saving} hideCloseButton={saving}>
        <ModalContent>
          <ModalHeader>启用部署历史自动回收？</ModalHeader>
          <ModalBody className="text-sm leading-relaxed">
            <p>从下一轮核查开始，系统会定期删除符合条件的旧部署明细。不会更改当前转发规则和流量账单。</p>
            <p className="text-warning-700">已删除的明细无法通过暂停恢复。请先核对备份。</p>
          </ModalBody>
          <ModalFooter>
            <Button variant="light" isDisabled={saving} onPress={() => setConfirm(undefined)}>取消</Button>
            <Button color="primary" isLoading={saving} isDisabled={busy || !confirm || confirm !== status?.revision}
              onPress={() => void save(true)}>确认启用</Button>
          </ModalFooter>
        </ModalContent>
      </Modal>
    </Card>
  );
}
