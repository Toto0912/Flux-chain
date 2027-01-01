export interface PasswordForm {
  newUsername: string;
  currentPassword: string;
  newPassword: string;
  confirmPassword: string;
}

// Match Go's unicode.IsSpace plus the byte order mark. Never rewrite credentials.
const blank = /^[\s\u0085]*$/u;
const edgeSpace = /^[\s\u0085]|[\s\u0085]$/u;

export function usernameError(name: string, original?: string): string | undefined {
  if (!name) return '请输入用户名';
  if (name === original) return;
  if (edgeSpace.test(name)) return '用户名首尾不能有空白字符';
  if (/[\r\n]/.test(name)) return '用户名不能包含换行符';
  if (Array.from(name).length > 100) return '用户名不能超过100个字符';
}

export function passwordLimitError(value: string): string | undefined {
  if (new TextEncoder().encode(value).length > 4096) {
    return '密码按 UTF-8 编码不能超过4096字节';
  }
}

export function newPasswordError(value: string): string | undefined {
  if (blank.test(value)) return '密码不能为空';
  if (/[\r\n]/.test(value)) return '密码不能包含换行符';
  if (Array.from(value).length < 6) return '密码至少需要6个字符';
  return passwordLimitError(value);
}

export function passwordErrors(form: PasswordForm, original?: string | null): Partial<PasswordForm> {
  const errors: Partial<PasswordForm> = {};
  const nameError = usernameError(form.newUsername, original ?? undefined);
  if (nameError) errors.newUsername = nameError;

  if (!form.currentPassword) errors.currentPassword = '请输入当前密码';
  const issue = newPasswordError(form.newPassword);
  if (issue) errors.newPassword = issue;
  if (!form.confirmPassword) errors.confirmPassword = '请再次输入新密码';
  else if (form.newPassword !== form.confirmPassword) errors.confirmPassword = '两次输入密码不一致';
  return errors;
}
