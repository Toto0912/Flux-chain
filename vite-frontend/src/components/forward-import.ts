import { useMemo, useSyncExternalStore } from "react";
import toast from "react-hot-toast";
import { newID, type CreatePost, type CreateReply } from "@/utils/create-request";
import { normalizeTarget, validTarget } from "@/utils/fields";
import { JwtUtil } from "@/utils/jwt";

export type ImportResult = { line: string; success: boolean; message: string; pending?: boolean };
type Ticket = { id: string; row: string; retryOf?: string; rejection?: string; phase: "unused" | "unknown" | "accepted" | "done" | "rejected" | "elsewhere" };
type Batch = { id: string; tunnel: number; rows: Ticket[] };

function parse(line: string, tunnelId: number) {
  let parts: string[] = [];
  try {
    const fields = line.startsWith('["') ? JSON.parse(line) : line.split("|");
    if (Array.isArray(fields) && [2, 3].includes(fields.length) && fields.every(field => typeof field === "string")) {
      parts = fields.map(field => field.trim());
    }
  } catch { /* reported per line below */ }
  if (!parts.length) return "格式错误：请使用导出的 JSON 行，或目标|名称|可选端口";
  const [remote, name, port] = parts;
  if (!remote || !name) return "目标地址和转发名称不能为空";
  const addresses = remote.split(",");
  if (addresses.length > 8) return "每条普通转发最多允许 8 个目标地址";
  if (!addresses.every(validTarget)) return "目标地址格式错误，应为 地址:端口 格式，多个地址用逗号分隔";
  if (port && (!/^\d+$/.test(port) || Number(port) < 1 || Number(port) > 65535)) {
    return "入口端口格式错误，应为1-65535之间的数字";
  }
  return { name, tunnelId, inPort: port ? Number(port) : null, remoteAddr: addresses.map(normalizeTarget).join(","), strategy: "fifo" };
}

// A local edit check only. The server always compares its own canonical
// request digest, including on sites served over plain HTTP.
function rowCheck(id: string, value: string) {
  let a = 5381, b = 2166136261;
  for (const char of id + value) {
    const n = char.codePointAt(0)!;
    a = (Math.imul(a, 33) ^ n) >>> 0;
    b = Math.imul(b ^ n, 16777619) >>> 0;
  }
  return a.toString(16) + "-" + b.toString(16);
}
const mismatch = "原批次的行或隧道发生变化，请恢复原顺序和隧道，或核对后另行导入";
const storageError = "无法核实批次记录，请检查浏览器会话存储并核对已创建的规则";
const stale = "账号或批次已变化，已停止导入，请核对原批次";
const validID = /^[0-9a-f]{32}$/;

function checkedBatch(batch: Batch): Batch {
  if (!validID.test(batch?.id) || !Number.isSafeInteger(batch.tunnel) || !Array.isArray(batch.rows) || !batch.rows.length ||
      !batch.rows.every(t => t && validID.test(t.id) && typeof t.row === "string" &&
        (t.retryOf === undefined || validID.test(t.retryOf)) &&
        (t.rejection === undefined || typeof t.rejection === "string") &&
        ["unused", "unknown", "accepted", "done", "rejected", "elsewhere"].includes(t.phase))) throw new Error(storageError);
  return batch;
}

// Bind every position before the first POST. A legacy tab can have a sparse
// index of started rows. Its old "failed" state is not proof of cleanup.
function reserve(raw: string | null, tunnel: number, lines: string[], bodies: ReturnType<typeof parse>[]): Batch {
  const prior = raw === null ? null : JSON.parse(raw);
  const batch: Batch = prior?.id ? checkedBatch(prior) : { id: newID(), tunnel, rows: [] };
  if (prior?.id && (batch.tunnel !== tunnel || batch.rows.length !== lines.length)) throw new Error(mismatch);
  if (raw !== null && !prior?.id) {
    if (!prior || !Object.keys(prior).length) throw new Error(storageError);
    for (const [i, t] of Object.entries(prior as Record<string, { id: string; row: string; phase: string }>)) {
      if (!/^\d+$/.test(i) || !t || !validID.test(t.id) || !t.row ||
          !["done", "accepted", "unknown", "failed"].includes(t.phase)) throw new Error(storageError);
      if (!lines[Number(i)]) throw new Error(mismatch);
      batch.rows[Number(i)] = { id: t.id, row: t.row,
        phase: t.phase === "done" || t.phase === "accepted" ? t.phase : "unknown" };
    }
  }
  batch.rows = lines.map((line, i): Ticket => {
    const old = batch.rows[i], value = tunnel + "|" + line;
    // A manual retry can itself roll back before reservation. The same
    // input must still claim that original rejection on the next submit.
    if (old?.phase === "unused" && old.retryOf && old.row === rowCheck(old.id, value)) {
      return { ...old, phase: "unknown" };
    }
    if (old && old.phase !== "unused") {
      if (old.row === rowCheck(old.id, value)) return old;
      if (old.phase !== "rejected") throw new Error(mismatch);
    }
    // A local format error or a rolled-back reservation did not consume
    // its ID. Only a corrected, definitively cleaned row needs a fresh one.
    if (old?.phase === "rejected" && typeof bodies[i] === "string") return old;
    const id = old?.phase === "unused" ? old.id : newID();
    return { id, row: rowCheck(id, value), phase: typeof bodies[i] === "string" ? "unused" : "unknown" };
  });
  return batch;
}

const retriedElsewhere = { pending: true, message: "该行已在其他页面发起重试，请核对转发列表。" };
const uncertain = "回执待核实，请按原请求重试";
const cleared = "监听失败，候选规则已清理。请检查端口占用、监听地址和权限。";
const linesOf = (text: string) => text.split("\n").map(line => line.trim()).filter(Boolean);

function retryable(raw: string | null | boolean | undefined) {
  if (typeof raw !== "string") return;
  try {
    const batch = checkedBatch(JSON.parse(raw));
    const count = batch.rows.filter(t => t.phase === "rejected").length;
    if (count) return { batch, count };
  } catch { /* ready/run report invalid storage, never offer a fresh request */ }
}

function matches(batch: Batch, lines: string[], tunnel: number | null) {
  return batch.tunnel === tunnel && batch.rows.length === lines.length &&
    batch.rows.every((t, i) => t.row === rowCheck(t.id, tunnel + "|" + lines[i]));
}

// Reserve every replacement before sending the first one. Unselected rows
// (including unknown and accepted requests) retain their exact tickets.
function reserveCleared(batch: Batch, lines: string[], tunnel: number) {
  if (!matches(batch, lines, tunnel)) throw new Error(mismatch);
  return { ...batch, rows: batch.rows.map((t, i): Ticket => {
    if (t.phase !== "rejected") return t;
    const id = newID();
    return { id, retryOf: t.id, row: rowCheck(id, tunnel + "|" + lines[i]), phase: "unknown" };
  }) };
}
function receipt(t: Ticket, r?: CreateReply): [Ticket["phase"], Omit<ImportResult, "line" | "success">] {
  if (!r || r.transportError || !Number.isInteger(r.code) || r.data?.retryOriginal ||
      (r.data?.requestId && r.data.requestId !== t.id)) return [t.phase, { pending: true, message: uncertain }];
  if (r.code === 0) return ["done", { message: r.data?.replayed ? r.msg : "创建成功" }];
  if (r.code === 202) return ["accepted", { pending: true, message: "已受理，等待节点确认" }];
  if (!Number.isSafeInteger(r.ts) || r.code === -2 || r.code >= 500) return [t.phase, { pending: true, message: uncertain }];
  if (r.code === 409 && t.phase === "unknown" && t.retryOf && r.data?.phase === "RETRIED_ELSEWHERE" &&
      r.data.requestId === t.id && r.data.retryOf === t.retryOf) return ["elsewhere", retriedElsewhere];
  if (r.code === -1 && r.data?.requestId === t.id) {
    if (r.data.phase === "REJECTED_CLEAN") {
      const message = r.msg ? r.msg + " 候选规则已清理。" : cleared;
      return ["rejected", { message }];
    }
    if (r.data.phase === "NOT_ACCEPTED" && t.phase === "unknown") return ["unused", { message: r.msg }];
  }
  const queryOnly = r.code === 410 || r.data?.phase === "FAILED" || r.data?.phase === "ENDED";
  return [queryOnly ? "accepted" : t.phase, { message: r.msg || "请核实原请求" }];
}

// One runner per tab and account, independent of page/dialog lifetimes.
// Components subscribe to the runner; they never own a writable copy.
const running = new Set<string>();
const listeners = new Set<() => void>();
function subscribe(fn: () => void) {
  listeners.add(fn);
  return () => { listeners.delete(fn); };
}
function notify() { listeners.forEach(fn => fn()); }
function snapshot(key: string) {
  if (running.has(key)) return true;
  try { return sessionStorage.getItem(key); } catch { return undefined; }
}

export function useForwardImport(post: CreatePost) {
  const account = JwtUtil.getUserIdFromToken();
  const key = "fc2-create:" + account + ":import";
  const current = useSyncExternalStore(subscribe, () => snapshot(key));
  const retry = useMemo(() => retryable(current), [current]);
  const sameAccount = () => !!account && account === JwtUtil.getUserIdFromToken();

  function ready() {
    if (running.has(key)) return false;
    if (current === undefined) { toast.error(storageError); return false; }
    if (!sameAccount() || current !== snapshot(key)) { toast.error(stale); notify(); return false; }
    return true;
  }

  function restart() {
    if (!ready() || !window.confirm("请先核对已创建的规则。另行导入会为所有行分配新请求号，已受理的操作仍会继续。") || !ready()) return false;
    try { sessionStorage.removeItem(key); notify(); return true; }
    catch { toast.error(storageError); return false; }
  }

  async function run(text: string, tunnel: number, report: (result: ImportResult) => void, onlyCleared = false) {
    if (!ready() || current === undefined || current === true) return;
    const lines = linesOf(text);
    const selection = onlyCleared ? retry?.batch : undefined;
    if (onlyCleared && !selection) return;
    if (!lines.length || !tunnel) return;
    const bodies = lines.map(line => parse(line, tunnel));
    running.add(key);
    notify();
    try {
      const batch = selection ? reserveCleared(selection, lines, tunnel) : reserve(current, tunnel, lines, bodies);
      if (current || bodies.some(b => typeof b !== "string")) sessionStorage.setItem(key, JSON.stringify(batch));

      function latest(i: number, t: Ticket) {
        if (!sameAccount()) throw new Error(stale);
        const raw = sessionStorage.getItem(key);
        if (!raw) throw new Error(stale);
        const saved = checkedBatch(JSON.parse(raw)), row = saved.rows[i];
        if (saved.id !== batch.id || saved.tunnel !== tunnel || row?.id !== t.id ||
            row.row !== t.row || row.phase !== t.phase) throw new Error(stale);
        return saved;
      }

      for (const [i, line] of lines.entries()) {
        const body = bodies[i], ticket = batch.rows[i];
        if (typeof body === "string") { report({ line, success: false, message: body }); continue; }
        if (ticket.phase === "done") { report({ line, success: true, message: "原条目已创建" }); continue; }
        if (ticket.phase === "rejected") { report({ line, success: false, message: ticket.rejection || cleared }); continue; }
        if (ticket.phase === "elsewhere") { report({ line, success: false, ...retriedElsewhere }); continue; }
        if (selection && selection.rows[i].phase !== "rejected") {
          const pending = ticket.phase !== "unused";
          report({ line, success: false, pending, message: pending ? "原请求待核实，本次已跳过" : "原请求未受理，本次已跳过" });
          continue;
        }
        latest(i, ticket);
        const data = ticket.phase === "accepted" ? { requestStatus: true } : { ...body, retryOf: ticket.retryOf };
        let response: CreateReply | undefined;
        try { response = await post({ ...data, requestId: ticket.id }); } catch { /* keep the original ID */ }
        const saved = latest(i, ticket);
        const [phase, result] = receipt(ticket, response);
        saved.rows[i].phase = phase;
        if (phase === "rejected") saved.rows[i].rejection = result.message;
        if (phase !== "unknown" && phase !== "unused") delete saved.rows[i].retryOf;
        sessionStorage.setItem(key, JSON.stringify(saved));
        report({ line, success: phase === "done", ...result });
      }
    } catch (e) {
      if (sameAccount()) toast.error(e instanceof Error && [stale, mismatch].includes(e.message) ? e.message : storageError);
    } finally {
      running.delete(key);
      notify();
    }
  }

  return { busy: current === true, any: current != null, run, restart,
    retryCount: retry?.count ?? 0,
    canRetry: (text: string, tunnel: number | null) => !!retry && matches(retry.batch, linesOf(text), tunnel),
  };
}
