import { useRef, useState } from "react";
import { Button } from "@heroui/button";
import { Modal, ModalBody, ModalContent, ModalFooter, ModalHeader } from "@heroui/modal";
import toast from "react-hot-toast";
import { JwtUtil } from "@/utils/jwt";
import { newID, type CreatePost, type CreateReply } from "@/utils/create-request";

type Ticket = { id: string; phase: "unknown" | "accepted" };
type Entries = Record<number, Ticket>;

function load(key: string): Entries {
  try {
    const entries: Entries = JSON.parse(sessionStorage.getItem(key) || "{}");
    if (entries && Object.entries(entries).every(([i, v]) =>
      /^\d+$/.test(i) && /^[0-9a-f]{32}$/.test(v.id) &&
      ["unknown", "accepted"].includes(v.phase))) return entries;
  } catch { /* An unavailable session store is handled before the first send. */ }
  return {};
}

// Single creation and batch import have independent receipt lifetimes.
export function useCreateRequest(kind: "forward" | "chain", post: CreatePost) {
  const account = JwtUtil.getUserIdFromToken();
  const key = "fc2-create:" + account + ":" + kind;
  const [view, setView] = useState(() => ({ key, entries: load(key) }));
  const current = useRef(view);
  const busy = useRef(false);
  const [sending, setSending] = useState(false);
  const [choice, setChoice] = useState<string>();
  if (current.current.key !== key) current.current = { key, entries: load(key) };

  function save(entries: Entries) {
    if (current.current.key !== key || JwtUtil.getUserIdFromToken() !== account) throw new Error("账号已变化");
    if (Object.keys(entries).length) sessionStorage.setItem(key, JSON.stringify(entries));
    else sessionStorage.removeItem(key);
    current.current = { key, entries };
    setView(current.current);
  }

  function mayCreate() {
    if (busy.current) return false;
    const ticket = current.current.entries[0];
    if (ticket?.phase !== "accepted") return true;
    setChoice(ticket.id);
    return false;
  }

  function restart(confirmed = false) {
    if (busy.current || (!confirmed && !window.confirm("请先核对已创建的规则。另行新增会使用新请求号，已受理的操作仍会继续。"))) return false;
    try { save({}); setChoice(undefined); return true; }
    catch { toast.error("无法更新会话存储，请核对当前账号后重试"); return false; }
  }

  async function send(body?: object): Promise<CreateReply | undefined> {
    if (busy.current) return;
    busy.current = true;
    setSending(true);
    try {
      const previous = current.current.entries[0];
      // A form submit must never turn into a successful status lookup.
      if (body && previous?.phase === "accepted") {
        toast.error("原请求已受理，请先查询原请求或选择另行新增");
        return;
      }
      if (!body && !previous) return;
      const id = previous?.id ?? newID();
      const ticket: Ticket = { id, phase: previous?.phase ?? "unknown" };
      try {
        save({ 0: ticket });
      } catch {
        toast.error("无法保存请求号，请检查当前账号和浏览器会话存储后重试");
        return;
      }
      const res = await post({ ...(!body ? { requestStatus: true } : body), requestId: ticket.id });
      if (current.current.key !== key || current.current.entries[0]?.id !== ticket.id ||
          JwtUtil.getUserIdFromToken() !== account || load(key)[0]?.id !== ticket.id) return;
      // HTTP errors (including a proxy 410) lack the panel envelope timestamp.
      // A failed lookup or retry validation says nothing about the original write.
      if (!Number.isInteger(res?.code)) return { code: -2, msg: "暂时无法核实，请稍后查询原请求" };
      const rejected = res.code === -1 && (!previous || res.data?.phase === "REJECTED_CLEAN" || res.data?.phase === "FAILED" || res.data?.phase === "ENDED");
      const resolved = res.code === 0 || res.code === 202 || (res.ts && (res.code === 410 || rejected));
      if (!resolved || res.transportError || res.data?.retryOriginal) {
        return { ...res, data: { ...res.data, retryOriginal: true } };
      }
      save(res.code === 202 ? { 0: { ...ticket, phase: "accepted" } } : {});
      return res;
    } finally {
      busy.current = false;
      setSending(false);
    }
  }

  const entries = current.current.entries;
  const choosing = !!choice && choice === entries[0]?.id && entries[0].phase === "accepted";
  return { entries, sending, restart, send, mayCreate, choosing, dismiss: () => setChoice(undefined),
    pending: !!entries[0] };
}

export function CreateNotice({ request, reload, onNew }: {
  request: ReturnType<typeof useCreateRequest>;
  reload: () => unknown;
  onNew: () => void;
}) {
  if (!request.pending) return null;
  async function check() {
    request.dismiss();
    try {
      const r = await request.send();
      if (!r) return;
      toast(r.msg || "请核对规则列表");
      await reload();
    } catch { toast.error("暂时无法核实，请稍后查询原请求"); }
  }
  if (request.choosing) return (
    <Modal isOpen onClose={request.dismiss} placement="center" size="md">
      <ModalContent>
        <ModalHeader>上次创建仍待确认</ModalHeader>
        <ModalBody>原请求已受理。另行新增会使用新请求号，原请求仍会继续处理。</ModalBody>
        <ModalFooter className="flex-wrap">
          <Button variant="light" onPress={request.dismiss}>取消</Button>
          <Button variant="flat" onPress={() => { if (request.restart(true)) onNew(); }}>另行新增</Button>
          <Button color="primary" onPress={() => void check()}>查询原请求</Button>
        </ModalFooter>
      </ModalContent>
    </Modal>
  );
  return <div className="mb-3 flex flex-wrap items-center gap-2 text-sm">
    <span>{request.entries[0].phase === "accepted" ? "已受理，等待节点确认" : "上次保存尚待核实"}</span>
    <Button size="sm" variant="flat" isLoading={request.sending} onPress={() => void check()}>查询原请求</Button>
    <Button size="sm" variant="light" isDisabled={request.sending} onPress={() => { request.restart(); }}>另行新增</Button>
  </div>;
}

