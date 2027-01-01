import { useEffect, useRef, useState } from "react";

// Compare only the fields projected by this editor, never a whole list row.
// Values are normalized for the API first (including ordered hops and explicit clears).
export function editFields<T>(before: Record<string, T>, after: Record<string, T>) {
  const original: Record<string, T> = {};
  const changes: Record<string, T> = {};
  for (const key of Object.keys(after)) {
    const value = after[key];
    if (value === undefined || value === before[key] ||
        (typeof value === "object" && JSON.stringify(value) === JSON.stringify(before[key]))) continue;
    original[key] = before[key];
    changes[key] = value;
  }
  return { original, changes };
}

type Session<T> = { original: T; saving: boolean };

// The caller supplies an immutable snapshot. A list refresh must never replace it.
// A fresh identity also isolates two successive edits of the very same record.
export function useEditSession<T>() {
  const ref = useRef<Session<T> | null>(null);
  const [busy, setBusy] = useState(false);
  useEffect(() => () => { ref.current = null; }, []);

  // Keep the submitted draft immutable while previewing or saving. Only
  // the form body is inert, so an independent impact dialog remains usable.
  // React 18 forwards inert as an HTML presence attribute.
  const fieldProps = { 'aria-busy': busy, inert: busy ? '' : undefined };

  function open(original: T) {
    const session = { original, saving: false };
    ref.current = session;
    setBusy(false);
    return session;
  }
  function start(session: Session<T>) {
    if (ref.current !== session || session.saving) return false;
    session.saving = true;
    setBusy(true);
    return true;
  }
  function finish(session: Session<T>) {
    if (ref.current !== session) return;
    session.saving = false;
    setBusy(false);
  }
  function reset() {
    ref.current = null;
    setBusy(false);
  }
  function modal(onClose: () => void) {
    return {
      onClose: () => { if (!ref.current?.saving) onClose(); },
      isDismissable: !busy,
      isKeyboardDismissDisabled: busy,
      hideCloseButton: busy,
    };
  }
  return { ref, open, start, finish, reset, busy, modal, fieldProps };
}
