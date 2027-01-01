import { useRef, useState, type ReactNode } from "react";
import { Modal, ModalContent, ModalHeader, ModalBody, ModalFooter } from "@heroui/modal";
import { Button } from "@heroui/button";
import { Textarea } from "@heroui/input";
import toast from "react-hot-toast";

type Decision = { code: number; msg: string; transportError?: boolean };

export function EvidenceDialog({ title, submitLabel, reasonLabel, children, submit, close, refresh }: {
  title: string; submitLabel: string; reasonLabel: string; children: ReactNode;
  submit: (reason: string) => Promise<Decision>;
  close: () => void; refresh: () => void;
}) {
  const [reason, setReason] = useState("");
  const [error, setError] = useState("");
  const [saving, setSaving] = useState(false);
  const [uncertain, setUncertain] = useState(false);
  const sending = useRef(false);

  const confirm = async () => {
    if (!reason.trim() || sending.current) return;
    sending.current = true;
    setSaving(true);
    try {
      const result = await submit(reason.trim());
      if (result.transportError) throw Error();
      if (result.code !== 0 && result.code !== 202) {
        setError(result.msg || "未能确认，请刷新后核对原记录");
        if (result.code === 409) refresh();
        return;
      }
      if (result.code === 202) toast(result.msg);
      else toast.success("已记录本次确认");
      close();
      refresh();
    } catch {
      setUncertain(true);
      setError("未收到处理结果。可以按原依据重试，或关闭后刷新核对。");
    } finally {
      sending.current = false;
      setSaving(false);
    }
  };

  return <Modal isOpen onClose={close} isDismissable={!saving} isKeyboardDismissDisabled={saving}
    hideCloseButton={saving} scrollBehavior="inside" size="lg" placement="center">
    <ModalContent>
      <ModalHeader>{title}</ModalHeader>
      <ModalBody className="gap-4 text-sm">
        {children}
        <Textarea label={reasonLabel} value={reason} onValueChange={setReason}
          maxLength={500} minRows={2} isRequired isReadOnly={saving || uncertain} />
        {error && <p role="alert" className="text-danger">{error}</p>}
      </ModalBody>
      <ModalFooter className="flex-wrap">
        <Button variant="light" onPress={close} isDisabled={saving}>取消</Button>
        <Button color="warning" onPress={confirm} isLoading={saving}
          className="max-w-full whitespace-normal" isDisabled={!reason.trim() || saving}>{uncertain ? "按原依据重试" : submitLabel}</Button>
      </ModalFooter>
    </ModalContent>
  </Modal>;
}
