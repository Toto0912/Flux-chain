import { CalendarDate, Time, fromAbsolute, toCalendarDate, toCalendarDateTime } from "@internationalized/date";

export const billingZone = "Asia/Shanghai";

export function expiryDate(ms?: number): CalendarDate | null {
  if (!ms || !Number.isFinite(new Date(ms).getTime())) return null;
  const date = toCalendarDate(fromAbsolute(ms, billingZone));
  return date.year <= 9999 ? date : null;
}

// Existing accounts may expire mid-day. A date-only editor must not round
// their timestamps unless the operator actually picks a different day.
export function expiryMillis(date: CalendarDate, original?: number): number {
  if (original && expiryDate(original)?.compare(date) === 0) return original;
  return toCalendarDateTime(date, new Time(23, 59, 59, 999)).toDate(billingZone).getTime();
}

export const billingTime = new Intl.DateTimeFormat("zh-CN", {
  timeZone: billingZone, hourCycle: "h23", hour: "2-digit", minute: "2-digit",
});

export type ExpiryPhase = "soon" | "today" | "expired";

// Expiry is an instant. "Today" and "tomorrow" refer to the panel's calendar.
export function expiryStatus(ms: number | undefined, now: number): {
  text: string; days: number; phase: ExpiryPhase | null;
} {
  if (ms == null || ms === 0) return { text: "永久", days: Infinity, phase: null };
  const end = expiryDate(ms);
  if (!end) return { text: "无效", days: NaN, phase: null };
  if (now >= ms) return { text: "已过期", days: 0, phase: "expired" };
  const days = end.compare(expiryDate(now)!);
  const text = days <= 1
    ? `${days === 0 ? "今天" : "明天"} ${billingTime.format(ms)} 到期`
    : `${days}天后过期`;
  return { text, days, phase: days === 0 ? "today" : days <= 7 ? "soon" : null };
}

// Wake at the next calendar change or at a real cutoff, whichever comes first.
export function nextExpiryCheck(now: number, deadlines: (number | undefined)[]): number {
  let next = expiryDate(now)!.add({ days: 1 }).toDate(billingZone).getTime();
  for (const ms of deadlines) {
    if (ms && ms > now && ms < next) next = ms;
  }
  return next;
}
