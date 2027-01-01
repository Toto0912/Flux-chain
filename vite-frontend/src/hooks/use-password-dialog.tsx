import { useState } from "react";
import { Button } from "@heroui/button";
import { Input } from "@heroui/input";
import { Modal, ModalContent, ModalHeader, ModalBody, ModalFooter, useDisclosure } from "@heroui/modal";
import toast from "react-hot-toast";
import { updatePassword } from "@/api";
import { passwordErrors, type PasswordForm } from "@/utils/account-password";
import { useEditSession } from "./use-edit-session";

const empty: PasswordForm = { newUsername: "", currentPassword: "", newPassword: "", confirmPassword: "" };
const inputs = [
  ["newUsername", "新用户名", "请输入新用户名（1～100个字符）"],
  ["currentPassword", "当前密码", "请输入当前密码"],
  ["newPassword", "新密码", "请输入新密码（至少6个字符）"],
  ["confirmPassword", "确认密码", "请再次输入新密码"],
] as const;

// The desktop account menu and profile page are two entry points to the same action.
export function usePasswordDialog(onChanged: () => void) {
  const { isOpen, onOpen, onClose } = useDisclosure();
  const [form, setForm] = useState(empty);
  const editor = useEditSession<{ name: string; token: string | null }>();

  function openPasswordForm() {
    if (editor.ref.current?.saving) return;
    const name = localStorage.getItem("name") ?? "";
    editor.open({ name, token: localStorage.getItem("token") });
    setForm({ ...empty, newUsername: name });
    onOpen();
  }

  function close() {
    editor.reset();
    setForm(empty);
    onClose();
  }

  async function submit() {
    const session = editor.ref.current;
    if (!session || session.saving) return;
    const { name, token } = session.original;
    if (token !== localStorage.getItem("token")) {
      toast.error("登录状态已变化，请刷新后重新操作");
      return;
    }
    const issue = Object.values(passwordErrors(form, name))[0];
    if (issue) {
      toast.error(issue);
      return;
    }
    if (!editor.start(session)) return;
    try {
      const { newUsername, ...credentials } = form;
      const response = await updatePassword(newUsername === name ? credentials : form);
      if (editor.ref.current !== session || token !== localStorage.getItem("token")) return;
      if (response.code !== 0) {
        toast.error(response.msg || "密码修改失败");
        return;
      }
      close();
      toast.success("密码修改成功，请重新登录");
      onChanged();
    } catch {
      if (editor.ref.current === session) toast.error("未收到修改结果，请先核对登录状态");
    } finally {
      editor.finish(session);
    }
  }

  const passwordDialog = (
    <Modal isOpen={isOpen} {...editor.modal(close)} size="2xl" scrollBehavior="outside" backdrop="blur" placement="center">
      <ModalContent>
        <ModalHeader>修改密码</ModalHeader>
        <ModalBody {...editor.fieldProps}>
          <div className="space-y-4">
            {inputs.map(([key, label, placeholder]) => (
              <Input key={key} label={label} placeholder={placeholder} variant="bordered"
                type={key === "newUsername" ? "text" : "password"}
                autoComplete={key === "newUsername" ? "username" : key === "currentPassword" ? "current-password" : "new-password"}
                isDisabled={editor.busy} value={form[key]}
                onValueChange={value => setForm(prev => ({ ...prev, [key]: value }))} />
            ))}
          </div>
        </ModalBody>
        <ModalFooter>
          <Button color="default" variant="light" isDisabled={editor.busy} onPress={() => {
            if (!editor.ref.current?.saving) close();
          }}>取消</Button>
          <Button color="primary" isLoading={editor.busy} onPress={submit}>确定</Button>
        </ModalFooter>
      </ModalContent>
    </Modal>
  );
  return { openPasswordForm, passwordDialog };
}
