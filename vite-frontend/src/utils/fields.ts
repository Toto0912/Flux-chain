export function localDateString(value: Date | number): string {
  const d = new Date(value);
  return [String(d.getFullYear()).padStart(4, '0'), String(d.getMonth() + 1).padStart(2, "0"), String(d.getDate()).padStart(2, "0")].join("-");
}

export function localEndOfDay({year, month, day}: {year:number;month:number;day:number}):number {
  const d = new Date(0);
  d.setFullYear(year, month-1, day);
  d.setHours(23,59,59,999);
  return d.getTime();
}

export function normalizeTarget(address: string): string {
  const target = address.trim();
  const colon = target.lastIndexOf(':');
  return target.slice(0, colon + 1) + String(Number(target.slice(colon + 1)));
}

export function targetKey(address: string): string {
  const normalized = normalizeTarget(address);
  const colon = normalized.lastIndexOf(":");
  const host = normalized.slice(0, colon);
  let key = host.startsWith("[") ? new URL("http://" + host).hostname : host.toLowerCase().replace(/\.$/, "");
  // URL serializes mapped IPv6 literals with two trailing hexadecimal words.
  const mapped = /^\[::ffff:([\da-f]+):([\da-f]+)\]$/.exec(key);
  if (mapped) {
    const high = parseInt(mapped[1], 16), low = parseInt(mapped[2], 16);
    key = [high >>> 8, high & 255, low >>> 8, low & 255].join(".");
  }
  return key + normalized.slice(colon);
}

export function validTarget(address: string): boolean {
  const match = /^(\[[0-9a-f:.]+\]|[a-z\d.-]+):(\d{1,5})$/i.exec(address.trim());
  if (!match || Number(match[2]) < 1 || Number(match[2]) > 65535) return false;
  const host = match[1];
  if (host.startsWith("[")) {
    try { return new URL("http://" + host).hostname.startsWith("["); } catch { return false; }
  }
  if (/^[\d.]+$/.test(host)) {
    return host.split(".").length === 4 && host.split(".").every(part => /^(0|[1-9]\d{0,2})$/.test(part) && Number(part) <= 255);
  }
  const labels = host.endsWith(".") ? host.slice(0, -1) : host;
  return labels.length <= 253 && labels.split(".").every(part => /^[a-z\d]([a-z\d-]{0,61}[a-z\d])?$/i.test(part));
}

export type NftFamily = 4 | 6;

export function nftTargetOptions(input: string, allowed: NftFamily[] = [4, 6], selected?: NftFamily) {
  const keys = new Set<string>();
  let domain = false;
  let duplicate = false;
  let error = "";
  let options = allowed;
  for (const address of input.split(/[,\r\n]+/).map(a => a.trim()).filter(Boolean)) {
    if (!validTarget(address)) continue;
    const key = targetKey(address);
    const host = key.slice(0, key.lastIndexOf(":"));
    if (keys.has(key)) duplicate = true;
    keys.add(key);
    if (host.startsWith("[") || /^[\d.]+$/.test(host)) {
      options = options.filter(f => f === (host.startsWith("[") ? 6 : 4));
    } else {
      domain = true;
      if (!/[a-z]/i.test(host)) error = "nftables 目标域名须至少包含一个英文字母";
      if (host === "localhost" || host.endsWith(".localhost")) error = "目标不能使用 localhost 或其子域";
    }
  }
  if (domain && duplicate) error = "请合并重复的目标地址和端口";
  if (!options.length) error = "目标 IP 与监听地址的地址族不兼容";
  const family = selected && options.includes(selected) ? selected : options[0];
  return { domain, family: domain ? family : undefined, fixed: options.length === 1, error };
}

export function formatBytes(value: number, rate = false): string {
  const n = Number.isFinite(value) && value > 0 ? value : 0;
  const units = ["B", "KB", "MB", "GB", "TB"];
  const index = n < 1 ? 0 : Math.min(units.length - 1, Math.floor(Math.log(n) / Math.log(1024)));
  return Number((n / 1024 ** index).toFixed(2)) + " " + units[index] + (rate ? "/s" : "");
}
