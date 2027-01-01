import { useState, useEffect, useRef, useCallback } from 'react';
import { getAllUsers, getTunnelList, getUserTunnelList } from '@/api';
import type { User, UserTunnel, Tunnel } from '@/types';
import { nextExpiryCheck } from '@/utils/expiry';

const afterSweep = 16_000;

// The same signal guards the click handler immediately and the rendered
// button once React commits the corresponding list. Each list owns its read.
function useListRead() {
  const latest = useRef<AbortController>();
  const [verified, setVerified] = useState<AbortSignal>();

  const invalidate = useCallback(() => {
    latest.current?.abort();
    setVerified(undefined);
  }, []);
  const begin = useCallback(() => {
    invalidate();
    latest.current = new AbortController();
    return latest.current.signal;
  }, [invalidate]);
  const isVerified = useCallback(() => !!verified && !verified.aborted, [verified]);
  useEffect(() => () => latest.current?.abort(), []);
  return { begin, invalidate, setVerified, isVerified };
}

// Assignment uses the tunnel catalog. Existing grants carry their own tunnel
// names, so a catalog outage must not block a verified grant operation.
function useTunnelOptions() {
  const { begin, invalidate, setVerified, isVerified } = useListRead();
  const [tunnels, setTunnels] = useState<Tunnel[]>([]);
  const [failed, setFailed] = useState(false);
  const load = useCallback(async () => {
    const signal = begin();
    setFailed(false);
    try {
      const { code, data } = await getTunnelList();
      if (signal.aborted) return;
      if (code !== 0 || !Array.isArray(data)) throw new Error('获取可分配隧道失败');
      setTunnels(data);
      setVerified(signal);
    } catch {
      if (signal.aborted) return;
      setTunnels([]);
      setFailed(true);
    }
  }, [begin, setVerified]);
  return { tunnels, failed, load, invalidate, isVerified };
}

export type GrantKey = Pick<UserTunnel, 'id' | 'userId' | 'tunnelId'>;
type GrantSession = { userId: number };
type GrantList = { session: GrantSession; rows: UserTunnel[]; loading: boolean; error?: string };

// Each open gets its own identity, even when reopening the same user.
// An old mutation may finish after close. It must not start a new read for another window.
export function useGrantList() {
  const { begin, invalidate, setVerified, isVerified } = useListRead();
  const options = useTunnelOptions();
  const { load: loadOptions, invalidate: invalidateOptions } = options;
  const active = useRef<GrantSession | null>(null);
  const [list, setList] = useState<GrantList | null>(null);
  const session = list?.session;
  const current = () => !!session && active.current === session;
  useEffect(() => () => { active.current = null; }, []);

  const load = useCallback(async (owner: GrantSession, background = false) => {
    if (active.current !== owner) return;
    const signal = begin();
    const latest = () => active.current === owner && !signal.aborted;
    if (!background) setList({ session: owner, rows: [], loading: true });
    try {
      const { code, data, msg } = await getUserTunnelList({ userId: owner.userId });
      if (!latest()) return;
      if (code !== 0) throw new Error(msg || '获取隧道权限列表失败');
      if (!Array.isArray(data) || data.some(row => row?.userId !== owner.userId || !(row.id > 0))) {
        throw new Error('授权列表与所选用户不一致');
      }
      setList({ session: owner, rows: data, loading: false });
      setVerified(signal);
      return data;
    } catch (err) {
      if (latest()) setList({ session: owner, rows: [], loading: false,
        error: err instanceof Error ? err.message : '获取隧道权限列表失败' });
    }
  }, [begin, setVerified]);

  const open = (user: User) => {
    const owner = { userId: user.id };
    active.current = owner;
    void load(owner);
    void loadOptions();
  };
  const invalidateWindow = useCallback(() => {
    invalidate();
    invalidateOptions();
  }, [invalidate, invalidateOptions]);
  const close = () => {
    invalidateWindow();
    active.current = null;
    setList(null);
  };
  const reload = () => session && load(session);
  const refresh = useCallback(() => {
    if (active.current) return load(active.current, true);
  }, [load]);
  const refreshWindow = useCallback(() => {
    if (!active.current) return;
    void refresh();
    void loadOptions();
  }, [refresh, loadOptions]);
  const ready = !!list && !list.loading && !list.error;
  const find = (row?: GrantKey | null) => ready && row && row.userId === session?.userId
    ? list.rows.find(item => item.id === row.id && item.tunnelId === row.tunnelId)
    : undefined;
  const valid = (row: GrantKey | null) => !!find(row);
  return { userId: session?.userId, rows: list?.rows ?? [], loading: list?.loading, error: list?.error,
    open, close, current, reload, refresh, ready, find, valid, options, invalidateWindow, refreshWindow, isVerified };
}

// A list refresh never changes an open editor's original values or draft.
export function useUserList(grants: ReturnType<typeof useGrantList>) {
  const { refreshWindow, invalidateWindow } = grants;
  const { begin, invalidate, setVerified, isVerified } = useListRead();
  const [users, setUsers] = useState<User[]>([]);
  const [expiryNow, setExpiryNow] = useState(Date.now);
  const [loading, setLoading] = useState(true);
  const [failed, setFailed] = useState(false);
  const mounted = useRef(false);
  const resumeTimer = useRef<number>();

  const loadUsers = useCallback(async () => {
    if (!mounted.current) return;
    const signal = begin();
    try {
      const { code, data } = await getAllUsers({}, signal);
      if (signal.aborted) return;
      if (code !== 0 || !Array.isArray(data)) {
        setFailed(true);
        return;
      }
      setUsers(data);
      setExpiryNow(Date.now());
      setFailed(false);
      // A manual retry may finish before the queued foreground read even starts.
      if (resumeTimer.current === undefined) setVerified(signal);
      return data;
    } catch {
      if (!signal.aborted) setFailed(true);
    } finally {
      if (!signal.aborted) setLoading(false);
    }
  }, [begin, setVerified]);

  // The same tab switch can trigger visibilitychange, focus and pageshow.
  const resume = useCallback(() => {
    window.clearTimeout(resumeTimer.current);
    resumeTimer.current = undefined;
    if (document.hidden) return;
    // Invalidate before coalescing events, including reads already in flight.
    invalidate();
    invalidateWindow();
    resumeTimer.current = window.setTimeout(() => {
      resumeTimer.current = undefined;
      if (document.hidden) return;
      setExpiryNow(Date.now());
      void loadUsers();
      refreshWindow();
    }, 50);
  }, [invalidate, invalidateWindow, loadUsers, refreshWindow]);

  useEffect(() => {
    mounted.current = true;
    void loadUsers();
    document.addEventListener('visibilitychange', resume);
    window.addEventListener('focus', resume);
    window.addEventListener('pageshow', resume);
    return () => {
      mounted.current = false;
      window.clearTimeout(resumeTimer.current);
      document.removeEventListener('visibilitychange', resume);
      window.removeEventListener('focus', resume);
      window.removeEventListener('pageshow', resume);
    };
  }, [loadUsers, resume]);

  const rows = [...users, ...grants.rows];
  const next = nextExpiryCheck(expiryNow, rows.map(row => row.expTime));
  useEffect(() => {
    if (loading) return;
    const timer = window.setTimeout(resume, Math.max(1, next - Date.now()));
    return () => window.clearTimeout(timer);
  }, [next, loading, resume]);

  // One list read covers all earlier cutoffs too. Resolving the newest
  // overdue row must not schedule another sweep for an older pending row.
  const checkedThrough = useRef(0);
  const pendingExpiry = rows.reduce((latest, { status, expTime }) =>
    status === 1 && expTime && expTime <= expiryNow ? Math.max(latest, expTime) : latest, 0);
  useEffect(() => {
    if (pendingExpiry <= checkedThrough.current) return;
    const timer = window.setTimeout(() => {
      checkedThrough.current = pendingExpiry;
      resume();
    }, afterSweep);
    return () => window.clearTimeout(timer);
  }, [pendingExpiry, resume]);

  return { users, loading, expiryNow, failed, loadUsers, isVerified };
}
