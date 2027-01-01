import type { ReviewedEdit } from '@/api';
import { useEffect, useRef, useState } from "react";
import { editFields, useEditSession } from "@/hooks/use-edit-session";
import { Modal, ModalContent, ModalHeader, ModalBody, ModalFooter } from "@heroui/modal";
import { Button } from "@heroui/button";
import toast from "react-hot-toast";

type Plan = {
  version: string;
  stamp: string;
  target: string;
  effects?: string[];
  references?: string[];
};
type Fields = Record<string, unknown>;
type Snapshot = {
  id: number;
  expectedVersion: string;
  expectedStatus?: number;
  fields: Fields;
};
type Prompt = { plan: Plan; changed: boolean };
type Reply = { code: number; msg: string; data: any; transportError?: boolean };

// Bind the immutable form payload and the server's review together. Never
// silently resubmit a mutation, including after a transport failure.
export function useEditImpact(open: boolean) {
  const [prompt, setPrompt] = useState<Prompt>();
  const answer = useRef<((ok: boolean) => void) | undefined>(undefined);
  const editor = useEditSession<Snapshot | null>();

  const close = (confirmed: boolean) => {
    const resolve = answer.current;
    answer.current = undefined;
    setPrompt(undefined);
    resolve?.(confirmed);
  };

  useEffect(() => {
    if (!open) setPrompt(undefined);
    return () => {
      answer.current?.(false);
      answer.current = undefined;
    };
  }, [open]);

  // Take the opening metadata and the delta from the same session. A list
  // reload cannot silently authorize an older draft or alter a pending review.
  async function save(edit: (data: ReviewedEdit) => Promise<Reply>, values: Fields) {
    const session = editor.ref.current;
    if (!session?.saving || !session.original) return;
    const { fields, ...ids } = session.original;
    const patch = editFields(fields, values);
    const empty = Object.keys(patch.changes).length === 0;
    if (empty && ids.expectedStatus !== -1) {
      toast("没有需要保存的修改");
      return;
    }
    const data = { ...ids, ...patch, ...(empty ? { redeploy: true } : {}) };
    let changed = false;
    while (session === editor.ref.current) {
      const preview = await edit({ ...data, preview: true });
      if (session !== editor.ref.current) return;
      // The editor can refresh the list without replacing the open draft.
      if (preview.code === 409) return preview;
      const plan: Plan = preview.data?.impact;
      if (preview.code || !plan?.stamp || !plan.version) {
        toast.error(preview.code && preview.msg ? preview.msg : "暂时无法核实保存影响，请刷新后再试");
        return;
      }
      if (plan.effects?.length || changed) {
        const ok = await new Promise<boolean>(resolve => {
          answer.current = resolve;
          setPrompt({ plan, changed });
        });
        if (!ok || session !== editor.ref.current) return;
      }
      const result = await edit({ ...data, impactStamp: plan.stamp, handoffStamp: preview.data.stamp });
      if (session !== editor.ref.current) return;
      if (result.code !== 409 || !(result.data?.reviewAgain || result.data?.stamp)) return result;
      changed = true;
    }
  }

  const dialog = prompt && <Modal isOpen onClose={() => close(false)} placement="center"
    size="lg" scrollBehavior="inside">
    <ModalContent>
      <ModalHeader>{prompt.changed ? "保存影响已变化" : "保存前确认"}</ModalHeader>
      <ModalBody className="gap-3 text-sm">
        {prompt.changed && <p role="alert" className="text-warning-700 dark:text-warning-400">上次操作未提交，请重新核对最新范围。</p>}
        <h3 className="break-all font-semibold">{prompt.plan.target}</h3>
        {prompt.plan.effects?.map(effect => <p className="break-words" key={effect}>{effect}</p>)}
        {!!prompt.plan.references?.length && <ul className="divide-y divide-divider rounded-lg bg-default-100 px-3 text-xs">
          {prompt.plan.references.map((row, index) => <li className="break-all py-2" key={index}>{row}</li>)}
        </ul>}
      </ModalBody>
      <ModalFooter className="flex-wrap">
        <Button variant="light" onPress={() => close(false)}>返回编辑</Button>
        <Button color="primary" onPress={() => close(true)}>确认保存</Button>
      </ModalFooter>
    </ModalContent>
  </Modal>;

  return { save, dialog, editor };
}
