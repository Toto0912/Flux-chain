import toast from "react-hot-toast";
import { expiryStatus, type ExpiryPhase } from "./expiry";

type Expiring = { id: number; expTime?: number };
type Notified = Record<string, { expTime: number; phase: ExpiryPhase }>;

// Call only with a complete, fresh package. Replace this account's snapshot
// so deleted grants and superseded deadlines don't accumulate in storage.
export function notifyExpiries(user: Expiring, grants: (Expiring & { tunnelName: string })[], now: number) {
  const key = `fluxchain-expiry:${user.id}`;
  let previous: Notified = {};
  try {
    previous = JSON.parse(localStorage.getItem(key) || "{}") ?? {};
  } catch { /* Storage may be unavailable or contain invalid data. */ }

  const current: Notified = {};
  const show = (object: string, name: string, expTime?: number) => {
    if (!expTime) return;
    const { text, phase, days } = expiryStatus(expTime, now);
    if (!phase) return;
    const old = previous[object];
    if (old?.expTime !== expTime || old.phase !== phase) {
      const expired = phase === "expired";
      const action = object === "user" ? (expired ? "，请立即续费" : "，请及时续费") : "";
      const zone = !expired && days <= 1 ? "（北京时间）" : "";
      toast(`${name}${text}${zone}${action}`, {
        id: `${key}:${object}`,
        icon: "⚠️",
        duration: expired ? 8000 : 6000,
        style: { background: expired ? "#ef4444" : "#f59e0b", color: "#fff" },
      });
    }
    current[object] = { expTime, phase };
  };
  show("user", "账户", user.expTime);
  for (const grant of grants) show(`grant:${grant.id}`, `隧道"${grant.tunnelName}"`, grant.expTime);
  for (const object of Object.keys(previous)) {
    if (!current[object]) toast.remove(`${key}:${object}`);
  }
  try {
    if (Object.keys(current).length) localStorage.setItem(key, JSON.stringify(current));
    else localStorage.removeItem(key);
  } catch { /* A failed write must not interrupt package rendering. */ }
  return () => {
    for (const object of Object.keys(current)) toast.remove(`${key}:${object}`);
  };
}
