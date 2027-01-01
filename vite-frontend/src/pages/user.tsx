import { editFields, useEditSession } from "@/hooks/use-edit-session";
import { newPasswordError, usernameError } from '@/utils/account-password';
import { useGrantList, useUserList, type GrantKey } from '@/hooks/use-account-lists';
import { BillingReviews } from "@/components/billing-review";
import { CalendarDate } from '@internationalized/date';
import { billingZone, expiryDate, expiryMillis, expiryStatus } from '@/utils/expiry';
import { useState, useEffect, useRef } from 'react';
import { Button } from "@heroui/button";
import { Card, CardBody, CardHeader } from "@heroui/card";
import { Input } from "@heroui/input";
import { 
  Table, 
  TableHeader, 
  TableColumn, 
  TableBody, 
  TableRow, 
  TableCell 
} from "@heroui/table";
import { 
  Modal, 
  ModalContent, 
  ModalHeader, 
  ModalBody, 
  ModalFooter,
  useDisclosure 
} from "@heroui/modal";
import { Chip } from "@heroui/chip";
import { Select, SelectItem } from "@heroui/select";
import { RadioGroup, Radio } from "@heroui/radio";
import { DatePicker } from "@heroui/date-picker";
import { Spinner } from "@heroui/spinner";
import { Progress } from "@heroui/progress";

import toast from 'react-hot-toast';
import { 
  User, 
  UserForm, 
  UserTunnel, 
  UserTunnelForm, 
  SpeedLimit
} from '@/types';
import {
  createUser,
  updateUser,
  deleteUser,
  assignUserTunnel,
  removeUserTunnel,
  updateUserTunnel,
  retryGrantSpeed,
  type GrantSpeedSync,
  getSpeedLimitList,
  resetUserFlow
} from '@/api';
import { SearchIcon, EditIcon, DeleteIcon, UserIcon, SettingsIcon } from '@/components/icons';



type ExpiryForm<T> = Omit<T, 'expTime'> & {
  expTime: CalendarDate | null;
};

// No counters, labels or untouched controls belong in an edit. Build each
// request from the snapshot that the administrator actually opened.
function accountEdit(before: User | UserTunnel, form: ExpiryForm<UserForm> | ExpiryForm<UserTunnel>, expires: number) {
  type Value = string | number | null;
  const fields = (v: User | UserTunnel | ExpiryForm<UserForm> | ExpiryForm<UserTunnel>, expTime: number) => ({
    num: v.num, flow: v.flow, status: v.status, flowResetTime: v.flowResetTime ?? 0, expTime,
    ...('tunnelId' in v ? { speedId: v.speedId ?? null } : { user: v.user }),
  });
  const { original, changes } = editFields<Value>(fields(before, before.expTime ?? 0), fields(form, expires));
  if ('user' in before && 'pwd' in form && form.pwd) {
    changes.pwd = form.pwd;
    original.updatedTime = before.updatedTime ?? 0;
  }
  return Object.keys(changes).length ? { id: before.id, changes, original } : null;
}

// 工具函数
const formatFlow = (value: number, unit: string = 'bytes'): string => {
  if (unit === 'gb') {
    return `${value} GB`;
  } else {
    if (value === 0) return '0 B';
    if (value < 1024) return `${value} B`;
    if (value < 1024 * 1024) return `${(value / 1024).toFixed(2)} KB`;
    if (value < 1024 * 1024 * 1024) return `${(value / (1024 * 1024)).toFixed(2)} MB`;
    return `${(value / (1024 * 1024 * 1024)).toFixed(2)} GB`;
  }
};

const formatDate = (timestamp: number): string => {
  return new Date(timestamp).toLocaleString("zh-CN", { timeZone: billingZone }) + "（北京时间）";
};

const getExpireStatus = (expTime: number, now: number) => {
  const { text, phase } = expiryStatus(expTime, now);
  if (phase === 'expired') return { color: 'danger' as const, text };
  if (phase) return { color: 'warning' as const, text };
  return { color: 'success' as const, text: '正常' };
};

type Account = User | UserTunnel;
const expired = (row: Account, now: number) => !!row.expTime && row.expTime <= now;

// Billing sweeps every 15 s. Check at the cutoff and once more after a sweep.
// An overdue row still marked enabled is not evidence that it can forward.

function StatusBadge({ row, now, failed }: { row: Account; now: number; failed?: boolean }) {
  const pending = row.status === 1 && expired(row, now);
  const text = failed ? '待核实' : pending ? '已到期，状态待核实' : row.status === 1 ? '正常' : '禁用';
  return (
    <Chip color={failed || pending ? 'warning' : row.status === 1 ? 'success' : 'danger'} variant="flat" size="sm">
      {text}
    </Chip>
  );
}

function EditStatus({ original, latest, now, value, onChange, refresh }: {
  original?: Account | null; latest?: Account; now: number; value: number;
  onChange: (status: number) => void; refresh: () => void;
}) {
  if (latest?.status === 1 && expired(latest, now)) {
    return (
      <div role="status" className="flex items-center gap-2 text-sm text-warning">
        已到期，状态待核实。修改日期不会自动启用已禁用的记录。
        <Button variant="flat" size="sm" onPress={refresh}>复查</Button>
      </div>
    );
  }
  const changed = original && latest && latest.status !== original.status;
  return (
    <>
      {changed && (
        <p role="status" className="text-sm text-warning">
          状态已变更，当前{latest.status === 1 ? '正常' : '禁用'}。如需修改状态，请重新打开编辑框。
        </p>
      )}
      {(!changed || value !== original.status) && (
        <RadioGroup label="状态" value={String(value)} onValueChange={v => onChange(Number(v))} orientation="horizontal">
          <Radio value="1">正常</Radio>
          <Radio value="0">禁用</Radio>
        </RadioGroup>
      )}
    </>
  );
}

function renewalNotice(row?: Account) {
  if (!row) return '有效期已更新，状态待核实，请重新加载。';
  if (row.status !== 1) return '有效期已更新，当前仍禁用。如需恢复，请手动启用。';
  if (expired(row, Date.now())) return '有效期已更新，但截止时间已过。';
}

const calculateUserTotalUsedFlow = (user: User): number => {
  return (user.inFlow || 0) + (user.outFlow || 0);
};

const calculateTunnelUsedFlow = (tunnel: UserTunnel): number => {
  const inFlow = tunnel.inFlow || 0;
  const outFlow = tunnel.outFlow || 0;
  
  // 后端已按计费类型处理流量，前端直接使用入站+出站总和
  return inFlow + outFlow;
};

function showRevocation(response: Awaited<ReturnType<typeof deleteUser>>) {
  if (response.data?.stopPending) {
    toast(response.msg, { duration: 6000 });
  } else {
    toast.success(response.msg, { duration: response.data?.cleanupPending ? 6000 : 3000 });
  }
}

type Confirmation = {
  kind: 'reset' | 'delete';
  userId: number;
  shownName: string;
  grant?: UserTunnel;
};

export default function UserPage() {
  const grants = useGrantList();
  const { users, loading, expiryNow, failed, loadUsers, isVerified: usersVerified } = useUserList(grants);
  const [searchKeyword, setSearchKeyword] = useState('');
  const visibleUsers = users.filter(user => user.user.toLowerCase().includes(searchKeyword.trim().toLowerCase()));

  // 用户表单相关状态
  const { isOpen: isUserModalOpen, onOpen: onUserModalOpen, onClose: onUserModalClose } = useDisclosure();
  const [editingUser, setEditingUser] = useState<User | null>(null);
  const isEdit = editingUser !== null;
  const editedAccount = users.find(row => row.id === editingUser?.id);
  const removed = isEdit && !editedAccount;
  const [userForm, setUserForm] = useState<ExpiryForm<UserForm>>({
    user: '',
    pwd: '',
    status: 1,
    flow: 100,
    num: 10,
    expTime: null,
    flowResetTime: 0
  });
  const [checkingStatus, setCheckingStatus] = useState(false);
  const userEditor = useEditSession<User | null>();
  const { ref: userSession, busy: userFormLoading } = userEditor;

  // 隧道权限管理相关状态
  const userTunnels = grants.rows;
  const currentUser = users.find(user => user.id === grants.userId);

  // 分配新隧道权限相关状态
  const [tunnelForm, setTunnelForm] = useState<ExpiryForm<UserTunnelForm> & { tunnelName?: string }>({
    tunnelId: null,
    flow: 100,
    num: 10,
    expTime: null,
    flowResetTime: 0,
    speedId: null
  });
  const [assignLoading, setAssignLoading] = useState(false);
  const assigning = useRef(false);

  // 编辑隧道权限相关状态
  const { isOpen: isEditTunnelModalOpen, onOpen: onEditTunnelModalOpen, onClose: onEditTunnelModalClose } = useDisclosure();
  const [editTunnelForm, setEditTunnelForm] = useState<ExpiryForm<UserTunnel> | null>(null);
  const grantEditor = useEditSession<UserTunnel>();
  const { ref: editSession, busy: editTunnelLoading } = grantEditor;
  const [speedSync, setSpeedSync] = useState<GrantSpeedSync | null>(null);
  const ruleLabels = (ids: number[]) => ids.map(id => {
    const name = speedSync?.ruleNames?.[id]?.trim();
    return name ? `「${name}」` : "名称未记录";
  }).join("、");

  // Consent is tied to the user and tunnel names shown when the prompt opened.
  // Resolve display names from the unfiltered list, never by row position.
  const [confirmation, setConfirmation] = useState<Confirmation | null>(null);
  const [submitting, setSubmitting] = useState(false);
  const inFlight = useRef(false);
  const owner = users.find(user => user.id === confirmation?.userId);
  const sameOwner = !!owner && owner.user === confirmation?.shownName;
  const target = confirmation?.grant;
  const currentGrant = grants.find(target);
  const usage = target ? currentGrant ?? target : owner;
  const deleting = confirmation?.kind === 'delete';
  const shownName = submitting ? confirmation?.shownName : owner?.user;
  const sameGrant = !target || (target.userId === confirmation?.userId &&
    !!currentGrant && currentGrant.tunnelName === target.tunnelName);
  // Recheck each live signal on press too. Focus invalidates it before React
  // renders the disabled button. Only new assignments need the tunnel catalog.
  const canWriteGrant = () => !!currentUser && grants.current() && usersVerified() && grants.isVerified();
  const canConfirm = () => sameOwner && (target ? sameGrant && canWriteGrant() : usersVerified());

  const [speedLimits, setSpeedLimits] = useState<SpeedLimit[]>([]);
  useEffect(() => { loadSpeedLimits(); }, []);

  const loadSpeedLimits = async () => {
    try {
      const response = await getSpeedLimitList();
      if (response.code === 0) {
        setSpeedLimits(response.data || []);
      }
    } catch (error) {
      console.error('获取限速规则列表失败:', error);
    }
  };

  // 用户管理操作

  const openUserEditor = async (user: User | null) => {
    if (userSession.current?.saving) return;
    const session = userEditor.open(user);
    setEditingUser(user);
    onUserModalOpen();
    if (user && expired(user, Date.now())) {
      setCheckingStatus(true);
      const id = user.id;
      const rows = await loadUsers();
      if (userSession.current !== session) return;
      const latest = rows?.find(row => row.id === id);
      if (!latest) {
        closeUserEditor();
        toast.error(rows ? '用户已不存在，请重新选择。' : '无法核实用户状态，请重试。');
        return;
      }
      user = latest;
      session.original = user;
      setEditingUser(user);
    }
    setCheckingStatus(false);
    setUserForm({
      id: user?.id,
      name: user?.name,
      user: user?.user ?? '',
      pwd: '',
      status: user?.status ?? 1,
      flow: user?.flow ?? 100,
      num: user?.num ?? 10,
      expTime: expiryDate(user?.expTime),
      flowResetTime: user?.flowResetTime ?? 0
    });
  };

  const closeUserEditor = () => {
    userEditor.reset();
    onUserModalClose();
  };

  const handleSubmitUser = async () => {
    const session = userSession.current;
    if (!session || session.saving || checkingStatus || removed) return;
    if (!userForm.user || (!userForm.pwd && !isEdit) || !userForm.expTime) {
      toast.error('请填写完整信息');
      return;
    }

    const issue = usernameError(userForm.user, editingUser?.user)
      ?? (userForm.pwd ? newPasswordError(userForm.pwd) : undefined);
    if (issue) {
      toast.error(issue);
      return;
    }

    const expTime = expiryMillis(userForm.expTime, editingUser?.expTime);
    const edit = session.original && accountEdit(session.original, userForm, expTime);
    if (editingUser && !edit) {
      closeUserEditor();
      void loadUsers();
      return;
    }
    if (!userEditor.start(session)) return;
    try {
      const response = edit ? await updateUser(edit) : await createUser({ ...userForm, expTime });
      const reload = response.code === 0 || response.code === 409 ? loadUsers() : undefined;
      const renewal = response.code === 0 && edit && 'expTime' in edit.changes;
      const notice = renewal ? renewalNotice((await reload)?.find(row => row.id === edit.id)) : undefined;
      if (userSession.current !== session) return;
      if (response.code === 0) {
        if (notice) toast(notice, { duration: 6000 });
        else toast.success(isEdit ? '更新成功' : '创建成功');
        closeUserEditor();
      } else {
        toast.error(response.msg || (isEdit ? '更新失败' : '创建失败'));
      }
    } catch {
      if (userSession.current === session) toast.error(isEdit ? '更新失败' : '创建失败');
    } finally {
      userEditor.finish(session);
    }
  };

  // 隧道权限管理操作
  const handleManageTunnels = (user: User) => {
    grants.open(user);
    setTunnelForm({
      tunnelId: null,
      flow: 100,
      num: 10,
      expTime: null,
      flowResetTime: 0,
      speedId: null
    });
    setAssignLoading(false);
  };

  const closeGrantWindow = () => {
    if (inFlight.current || editSession.current?.saving || assigning.current) return;
    grants.close();
    closeGrantEditor();
    setConfirmation(null);
  };

  const { options } = grants;
  const availableTunnels = options.tunnels.filter(t => !userTunnels.some(row => row.tunnelId === t.id));
  // Preserve the rest of the draft. A failed read cannot prove a selection changed.
  const selectedTunnel = availableTunnels.find(t => t.id === tunnelForm.tunnelId);
  const selectionChanged = !!tunnelForm.tunnelId && (!selectedTunnel || selectedTunnel.name !== tunnelForm.tunnelName);
  const canSelect = () => grants.isVerified() && options.isVerified();
  const canAssign = () => canWriteGrant() && options.isVerified() && !selectionChanged && !assignLoading;
  useEffect(() => {
    if (!grants.isVerified() || !options.isVerified() || !selectionChanged || assignLoading) return;
    setTunnelForm(prev => ({ ...prev, tunnelId: null, tunnelName: undefined, speedId: null }));
    toast.error(selectedTunnel ? `隧道已更名为“${selectedTunnel.name}”，请重新选择。` : '该隧道已不可分配，请重新选择。');
  }, [grants.isVerified, options.isVerified, selectionChanged, selectedTunnel, assignLoading]);

  const handleAssignTunnel = async () => {
    if (!currentUser || !canAssign()) return;
    if (!tunnelForm.tunnelId || !tunnelForm.expTime) {
      toast.error('请填写完整信息');
      return;
    }

    if (assigning.current) return;
    assigning.current = true;
    setAssignLoading(true);
    try {
      const response = await assignUserTunnel({
        userId: currentUser.id,
        tunnelId: tunnelForm.tunnelId,
        flow: tunnelForm.flow,
        num: tunnelForm.num,
        expTime: expiryMillis(tunnelForm.expTime),
        flowResetTime: tunnelForm.flowResetTime,
        speedId: tunnelForm.speedId
      });

      if (!grants.current()) return;
      if (response.code === 0) {
        toast.success('分配成功');
        setTunnelForm({
          tunnelId: null,
          flow: 100,
          num: 10,
          expTime: null,
          flowResetTime: 0,
          speedId: null
        });
        grants.reload();
      } else {
        if (response.code === 409) grants.reload();
        toast.error(response.msg || '分配失败');
      }
    } catch (error) {
      if (grants.current()) toast.error('分配失败');
    } finally {
      assigning.current = false;
      if (grants.current()) setAssignLoading(false);
    }
  };

  const handleEditTunnel = async (userTunnel: UserTunnel) => {
    if (!grants.current() || !grants.valid(userTunnel)) return;
    if (editSession.current?.saving) return;
    const session = grantEditor.open(userTunnel);
    setSpeedSync(null);
    onEditTunnelModalOpen();
    if (expired(userTunnel, Date.now())) {
      setCheckingStatus(true);
      const rows = await grants.refresh();
      if (editSession.current !== session || !grants.current()) return;
      const latest = rows?.find(row => row.id === session.original.id && row.tunnelId === userTunnel.tunnelId);
      if (!latest) {
        closeGrantEditor();
        toast.error(rows ? '原授权已失效，请重新选择。' : '无法核实授权状态，请重试。');
        return;
      }
      session.original = latest;
      userTunnel = latest;
    }
    setCheckingStatus(false);
    setEditTunnelForm({
      ...userTunnel,
      expTime: expiryDate(userTunnel.expTime)
    });
  };

  const closeGrantEditor = () => {
    grantEditor.reset();
    onEditTunnelModalClose();
  };

  const canSaveGrant = () => canWriteGrant() && grants.valid(editTunnelForm) && !checkingStatus && !editTunnelLoading;

  const handleRetrySpeed = async () => {
    const session = editSession.current;
    if (!speedSync?.pending.length) return;
    if (!currentUser || !session || !editTunnelForm || session.original.id !== editTunnelForm.id || !canSaveGrant()) return;
    if (!grantEditor.start(session)) return;
    try {
      const response = await retryGrantSpeed({ id: session.original.id, expectedUserId: currentUser.id, ruleIds: speedSync.pending });
      if (editSession.current !== session) return;
      if ((response.code === 0 || response.code === 1) && response.data) setSpeedSync(response.data);
      else {
        if (response.code === 409) grants.reload();
        toast.error(response.msg || '限速同步失败');
      }
    } catch {
      if (editSession.current === session) toast.error('限速同步失败');
    } finally {
      grantEditor.finish(session);
    }
  };

  const handleUpdateTunnel = async () => {
    const session = editSession.current;
    if (!currentUser || !session || !editTunnelForm || session.original.id !== editTunnelForm.id || !canSaveGrant()) return;
    if (!editTunnelForm.expTime) { toast.error('请选择到期日期'); return; }

    const expTime = expiryMillis(editTunnelForm.expTime, session.original.expTime);
    const edit = accountEdit(session.original, editTunnelForm, expTime);
    if (!edit) {
      if (!speedSync?.pending.length) closeGrantEditor();
      return;
    }
    if (!grantEditor.start(session)) return;
    try {
      const response = await updateUserTunnel({ ...edit, expectedUserId: currentUser.id });
      if (!grants.current()) return;
      const saved = response.code === 0 || response.code === 1;
      const reload = saved || response.code === 409 ? grants.reload() : undefined;
      const notice = saved && 'expTime' in edit.changes
        ? renewalNotice((await reload)?.find(row => row.id === session.original.id)) : undefined;
      if (editSession.current !== session || !grants.current()) return;
      if (saved) {
        if (notice) toast(notice, { duration: 6000 });
        // Only an acknowledgement of this form may advance its edit baseline.
        session.original = { ...editTunnelForm, expTime };
        if (response.data && typeof response.data === 'object' && 'pending' in response.data) {
          setSpeedSync(response.data as GrantSpeedSync);
        } else {
          if (!notice) toast.success('授权配置已保存');
          if (!speedSync?.pending.length) closeGrantEditor();
        }
      } else {
        toast.error(response.msg || '更新失败');
      }
    } catch (error) {
      if (editSession.current === session) toast.error('更新失败');
    } finally {
      grantEditor.finish(session);
    }
  };

  // A failed grant read clears the rows, but cannot prove a grant was removed.
  // Only a successful read can invalidate consent. Never retarget a replacement.
  useEffect(() => {
    if (submitting) return;
    if (usersVerified() && grants.userId && !currentUser) {
      closeGrantWindow();
      toast.error('用户已不存在，请重新选择。');
    } else if (confirmation && usersVerified() && !sameOwner) {
      setConfirmation(null);
      toast.error(owner ? `用户名已变更为“${owner.user}”，请重新确认。` : '用户已不存在，请重新选择。');
    } else if (target && grants.isVerified() && !sameGrant) {
      setConfirmation(null);
      toast.error(currentGrant ? `隧道已更名为“${currentGrant.tunnelName}”，请重新确认。` : '原授权已失效，请重新选择。');
    }
  }, [grants.userId, grants.isVerified, currentGrant, sameGrant, usersVerified, currentUser, confirmation, owner, sameOwner, submitting]);

  const ask = (kind: Confirmation['kind'], user?: User, grant?: UserTunnel) => {
    if (!user || inFlight.current || (grant && (!grants.current() || !grants.valid(grant)))) return;
    setConfirmation({ kind, userId: user.id, shownName: user.user, grant });
  };

  const cancelAction = () => {
    if (!inFlight.current) setConfirmation(null);
  };

  const confirmAction = async () => {
    if (inFlight.current || !confirmation || !canConfirm()) return;
    const { userId } = confirmation;
    const grant = target && { id: target.id, expectedUserId: userId };
    const failure = deleting ? '删除失败' : '重置失败';
    inFlight.current = true;
    setSubmitting(true);
    try {
      const response = deleting
        ? await (grant ? removeUserTunnel(grant) : deleteUser(userId))
        : await resetUserFlow(grant ? { ...grant, type: 2 } : { id: userId, type: 1 });
      if (grant && !grants.current()) return;
      if (response.code !== 0) {
        if (grant && response.code === 409) void grants.reload();
        toast.error(response.msg || failure);
        return;
      }
      if (deleting) showRevocation(response);
      else toast.success(grant ? '隧道流量重置成功' : '流量重置成功');
      setConfirmation(null);
      if (grant) void grants.reload();
      else void loadUsers();
    } catch {
      toast.error(failure);
    } finally {
      inFlight.current = false;
      setSubmitting(false);
    }
  };

  const verificationNotice = (withGrants: boolean, retryLabel = '重试') => {
    if (failed) return (
      <div role="alert" className="flex items-center gap-2 text-sm text-warning">
        用户信息未核实，请重试。
        <Button size="sm" variant="flat" onPress={() => void loadUsers()}>{retryLabel}</Button>
      </div>
    );
    if (withGrants && grants.error) return null;
    if (!usersVerified() || (withGrants && !grants.isVerified())) return (
      <p role="status" className="text-sm text-default-500">
        {withGrants ? '正在核实用户和授权信息…' : '正在核实用户信息…'}
      </p>
    );
  };

  const grantWarning = (row: GrantKey | null) => {
    if (grants.error) return (
      <div role="alert" className="flex items-center gap-2 text-sm text-danger">
        <span>{grants.error}，请重新加载授权列表。</span>
        <Button size="sm" variant="flat" onPress={grants.reload}>重试</Button>
      </div>
    );
    if (row && grants.ready && !grants.valid(row)) {
      return <p role="alert" className="text-sm text-danger">原授权已失效，请关闭窗口后重新选择。</p>;
    }
  };

  // 过滤数据
  const availableSpeedLimits = speedLimits.filter(
    speedLimit => speedLimit.tunnelId === tunnelForm.tunnelId
  );

  const editAvailableSpeedLimits = speedLimits.filter(
    speedLimit => speedLimit.tunnelId === editTunnelForm?.tunnelId
  );

  return (
    
      <div className="px-3 lg:px-6 py-8">
      {/* 页面头部 */}
      <div className="flex flex-col gap-4 mb-6">
        <div className="flex items-center gap-3">
        </div>
        
        <div className="flex flex-col sm:flex-row gap-3 items-stretch sm:items-center justify-between">
          <div className="flex items-center gap-3 flex-1 max-w-md">
            <Input
              value={searchKeyword}
              onChange={(e) => setSearchKeyword(e.target.value)}
              placeholder="搜索用户名"
              startContent={<SearchIcon className="w-4 h-4 text-default-400" />}
              className="flex-1"
              classNames={{
                base: "bg-default-100",
                input: "bg-transparent",
                inputWrapper: "bg-default-100 border-2 border-default-200 hover:border-default-300 focus-within:border-primary data-[hover=true]:border-default-300"
              }}
            />
          </div>
          
          <Button
              variant="flat"
              color="primary"
              onPress={() => openUserEditor(null)}
             
            >
              新增
            </Button>
        </div>
      </div>

      <BillingReviews />
      {failed && (
        <div role="alert" className="flex items-center gap-2 mb-4 text-sm text-warning">
          用户列表刷新失败，到期状态待核实。
          <Button size="sm" variant="flat" onPress={() => void loadUsers()}>重新加载</Button>
        </div>
      )}
      {/* 用户列表 */}
      {loading ? (
        <div className="flex items-center justify-center h-64">
          <div className="flex items-center gap-3">
            <Spinner size="sm" />
            <span className="text-default-600">正在加载...</span>
          </div>
        </div>
      ) : failed && users.length === 0 ? null : visibleUsers.length === 0 ? (
        <Card className="shadow-sm border border-gray-200 dark:border-gray-700">
          <CardBody className="text-center py-16">
            <div className="flex flex-col items-center gap-4">
              <div className="w-16 h-16 bg-default-100 rounded-full flex items-center justify-center">
                <UserIcon className="w-8 h-8 text-default-400" />
              </div>
              <div>
                <h3 className="text-lg font-semibold text-foreground">暂无用户数据</h3>
                <p className="text-default-500 text-sm mt-1">还没有创建任何用户，点击上方按钮开始创建</p>
              </div>
            </div>
          </CardBody>
        </Card>
      ) : (
        <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 xl:grid-cols-4 2xl:grid-cols-5 gap-4">
          {visibleUsers.map((user) => {
            const expStatus = user.expTime ? getExpireStatus(user.expTime, expiryNow) : null;
            const usedFlow = calculateUserTotalUsedFlow(user);
            const flowPercent = user.flow > 0 ? Math.min((usedFlow / (user.flow * 1024 * 1024 * 1024)) * 100, 100) : 0;
            
            return (
              <Card 
                key={user.id} 
                className="shadow-sm border border-divider hover:shadow-md transition-shadow duration-200"
              >
                <CardHeader className="pb-2">
                  <div className="flex justify-between items-start w-full">
                    <div className="flex-1 min-w-0">
                      <h3 className="font-semibold text-foreground truncate text-sm">
                        {user.name || user.user}
                      </h3>
                      <p className="text-xs text-default-500 truncate">@{user.user}</p>
                    </div>
                    <div className="flex items-center gap-1.5 ml-2">
                      <StatusBadge row={user} now={expiryNow} failed={failed} />
                    </div>
                  </div>
                </CardHeader>

                <CardBody className="pt-0 pb-3">
                  <div className="space-y-2">
                    {/* 流量信息 */}
                    <div className="space-y-1.5">
                      <div className="flex justify-between text-sm">
                        <span className="text-default-600">流量限制</span>
                        <span className="font-medium text-xs">{formatFlow(user.flow, 'gb')}</span>
                      </div>
                      <div className="flex justify-between text-sm">
                        <span className="text-default-600">已使用</span>
                        <span className="font-medium text-xs text-danger">{formatFlow(usedFlow)}</span>
                      </div>
                      <Progress 
                        size="sm" 
                        value={flowPercent}
                        color={flowPercent > 90 ? 'danger' : flowPercent > 70 ? 'warning' : 'success'}
                        className="mt-1"
                        aria-label={`流量使用 ${flowPercent.toFixed(1)}%`}
                      />
                    </div>

                    {/* 其他信息 */}
                    <div className="space-y-1.5 pt-2 border-t border-divider">
                      <div className="flex justify-between text-sm">
                        <span className="text-default-600">转发数量</span>
                        <span className="font-medium text-xs">{user.num}</span>
                      </div>
                      <div className="flex justify-between text-sm">
                        <span className="text-default-600">重置日期</span>
                        <span className="text-xs">{user.flowResetTime === 0 ? '不重置' : `每月${user.flowResetTime}号`}</span>
                      </div>
                      {user.expTime && (
                        <div className="flex justify-between text-sm">
                          <span className="text-default-600">过期时间</span>
                          <div className="text-right">
                            {failed ? (
                              <span className="text-xs text-warning">待核实</span>
                            ) : expStatus && expStatus.color === 'success' ? (
                              <div className="text-xs">{formatDate(user.expTime)}</div>
                            ) : (
                              <Chip 
                                title="北京时间"
                                color={expStatus?.color || 'default'} 
                                variant="flat" 
                                size="sm"
                                className="text-xs"
                              >
                                {expStatus?.text || '未知状态'}
                              </Chip>
                            )}
                          </div>
                        </div>
                      )}
                    </div>
                  </div>
                  
                  <div className="space-y-1.5 mt-3">
                    {/* 第一行：编辑和重置 */}
                    <div className="flex gap-1.5">
                      <Button
                        size="sm"
                        variant="flat"
                        color="primary"
                        onPress={() => openUserEditor(user)}
                        className="flex-1 min-h-8"
                        startContent={<EditIcon className="w-3 h-3" />}
                      >
                        编辑
                      </Button>
                      <Button
                        size="sm"
                        variant="flat"
                        color="warning"
                        onPress={() => ask('reset', user)}
                        className="flex-1 min-h-8"
                        startContent={
                          <svg className="w-3 h-3" fill="currentColor" viewBox="0 0 20 20">
                            <path fillRule="evenodd" d="M4 2a1 1 0 011 1v2.101a7.002 7.002 0 0111.601 2.566 1 1 0 11-1.885.666A5.002 5.002 0 005.999 7H9a1 1 0 010 2H4a1 1 0 01-1-1V3a1 1 0 011-1zm.008 9.057a1 1 0 011.276.61A5.002 5.002 0 0014.001 13H11a1 1 0 110-2h5a1 1 0 011 1v5a1 1 0 11-2 0v-2.101a7.002 7.002 0 01-11.601-2.566 1 1 0 01.61-1.276z" clipRule="evenodd" />
                          </svg>
                        }
                      >
                        重置
                      </Button>
                    </div>
                    
                    {/* 第二行：权限和删除 */}
                    <div className="flex gap-1.5">
                      <Button
                        size="sm"
                        variant="flat"
                        color="success"
                        onPress={() => handleManageTunnels(user)}
                        className="flex-1 min-h-8"
                        startContent={<SettingsIcon className="w-3 h-3" />}
                      >
                        权限
                      </Button>
                      <Button
                        size="sm"
                        variant="flat"
                        color="danger"
                        onPress={() => ask('delete', user)}
                        className="flex-1 min-h-8"
                        startContent={<DeleteIcon className="w-3 h-3" />}
                      >
                        删除
                      </Button>
                    </div>
                  </div>
                </CardBody>
              </Card>
            );
          })}
        </div>
      )}


      {/* 用户表单模态框 */}
      <Modal
        isOpen={isUserModalOpen}
        {...userEditor.modal(closeUserEditor)}
        size="2xl"
      scrollBehavior="outside"
      backdrop="blur"
      placement="center"
      >
        <ModalContent>
          <ModalHeader>
            {isEdit ? '编辑用户' : '新增用户'}
          </ModalHeader>
          {checkingStatus && <Spinner label="正在核实状态" />}
          <ModalBody {...userEditor.fieldProps} className={checkingStatus ? 'hidden' : undefined}>
            {removed && <p role="alert" className="text-sm text-danger">用户已不存在，请关闭窗口后重新选择。</p>}
            <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
              <Input
                label="用户名"
                value={userForm.user}
                onChange={(e) => setUserForm(prev => ({ ...prev, user: e.target.value }))}
                isRequired
              />
              <Input
                label="密码"
                type="password"
                value={userForm.pwd}
                onChange={(e) => setUserForm(prev => ({ ...prev, pwd: e.target.value }))}
                placeholder={isEdit ? '留空则不修改密码' : '请输入密码（至少6个字符）'}
                isRequired={!isEdit}
              />
              <Input
                label="流量限制(GB)"
                type="number"
                value={userForm.flow.toString()}
                onChange={(e) => {
                  const value = Math.min(Math.max(Number(e.target.value) || 0, 1), 99999);
                  setUserForm(prev => ({ ...prev, flow: value }));
                }}
                min="1"
                max="99999"
                isRequired
              />
              <Input
                label="转发数量"
                type="number"
                value={userForm.num.toString()}
                onChange={(e) => {
                  const value = Math.min(Math.max(Number(e.target.value) || 0, 1), 99999);
                  setUserForm(prev => ({ ...prev, num: value }));
                }}
                min="1"
                max="99999"
                isRequired
              />
              <Select
                disallowEmptySelection
                label="流量重置日期"
                selectedKeys={[userForm.flowResetTime.toString()]}
                onSelectionChange={(keys) => {
                  const value = Array.from(keys)[0];
                  if (value == null) return;
                  setUserForm(prev => ({ ...prev, flowResetTime: Number(value) }));
                }}
              >
                <>
                  <SelectItem key="0" textValue="不重置">
                    不重置
                  </SelectItem>
                {Array.from({ length: 31 }, (_, i) => i + 1).map(day => (
                  <SelectItem key={day.toString()} textValue={`每月${day}号（0点重置）`}>
                    每月{day}号（0点重置）
                  </SelectItem>
                ))}
                </>
              </Select>
              <DatePicker
                label="到期日期（北京时间）"
                value={userForm.expTime as any}
                    onChange={date => setUserForm(prev => ({ ...prev, expTime: date ? new CalendarDate(date.year, date.month, date.day) : null }))}
                isRequired
                showMonthAndYearPickers
                className="cursor-pointer"
              />
            </div>
            
            <EditStatus
              original={editingUser}
              latest={editedAccount}
              now={expiryNow}
              value={userForm.status}
              onChange={status => setUserForm(prev => ({ ...prev, status }))}
              refresh={loadUsers}
            />
          </ModalBody>
          <ModalFooter>
            <Button isDisabled={userFormLoading} onPress={() => { if (!userEditor.ref.current?.saving) closeUserEditor(); }}>
              取消
            </Button>
            <Button
              color="primary"
              onPress={handleSubmitUser}
              isLoading={userFormLoading}
              isDisabled={checkingStatus || removed}
            >
              确定
            </Button>
          </ModalFooter>
        </ModalContent>
      </Modal>

      {/* 隧道权限管理模态框 */}
      <Modal
        isOpen={!!currentUser}
        onClose={closeGrantWindow}
        isKeyboardDismissDisabled={assignLoading || editTunnelLoading}
        hideCloseButton={assignLoading || editTunnelLoading}
        size="2xl"
      scrollBehavior="outside"
      backdrop="blur"
      placement="center"
        isDismissable={false}
        classNames={{
          base: "max-w-[95vw] sm:max-w-4xl"
        }}
      >
        <ModalContent>
          <ModalHeader>
            用户 {currentUser?.user} 的隧道权限管理
          </ModalHeader>
          <ModalBody>
            <div className="space-y-6">
              {verificationNotice(true, '重试用户列表')}
              {currentUser?.id && <BillingReviews key={currentUser.id} userId={currentUser.id} />}
              {/* 分配新权限部分 */}
              <div>
                <h3 className="text-lg font-semibold mb-4">分配新权限</h3>
                {options.failed && (
                  <div role="alert" className="mb-2 flex items-center gap-2 text-sm text-danger">
                    获取可分配隧道失败
                    <Button size="sm" variant="flat" onPress={options.load}>重试加载隧道</Button>
                  </div>
                )}
                <div className="space-y-4">
                  <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
                    <Select
                      disallowEmptySelection
                      label="选择隧道"
                      isDisabled={!canSelect()}
                      selectedKeys={tunnelForm.tunnelId && !selectionChanged ? [tunnelForm.tunnelId.toString()] : []}
                      onSelectionChange={(keys) => {
                        if (!canSelect()) return;
                        const id = Number(Array.from(keys)[0]);
                        const tunnel = availableTunnels.find(t => t.id === id);
                        if (!tunnel || (!selectionChanged && tunnelForm.tunnelId === id)) return;
                        setTunnelForm(prev => ({
                          ...prev, tunnelId: tunnel?.id ?? null, tunnelName: tunnel?.name, speedId: null
                        }));
                      }}
                    >
                      {availableTunnels.map(tunnel => (
                        <SelectItem key={tunnel.id.toString()} textValue={tunnel.name}>
                          {tunnel.name}
                        </SelectItem>
                      ))}
                    </Select>
                    
                    <Select
                      disallowEmptySelection
                      label="限速规则"
                      selectedKeys={tunnelForm.speedId ? [tunnelForm.speedId.toString()] : ["null"]}
                      onSelectionChange={(keys) => {
                        const value = Array.from(keys)[0];
                        if (value == null) return;
                        setTunnelForm(prev => ({ ...prev, speedId: value === "null" ? null : Number(value) }));
                      }}
                      isDisabled={!tunnelForm.tunnelId}
                    >
                      {[
                        <SelectItem key="null" textValue="不限速">不限速</SelectItem>,
                        ...availableSpeedLimits.map(speedLimit => (
                          <SelectItem key={speedLimit.id.toString()} textValue={speedLimit.name}>
                            {speedLimit.name}
                          </SelectItem>
                        ))
                      ]}
                    </Select>
                    
                    <Input
                      label="流量限制(GB)"
                      type="number"
                      value={tunnelForm.flow.toString()}
                      onChange={(e) => {
                        const value = Math.min(Math.max(Number(e.target.value) || 0, 1), 99999);
                        setTunnelForm(prev => ({ ...prev, flow: value }));
                      }}
                      min="1"
                      max="99999"
                    />
                    
                    <Input
                      label="转发数量"
                      type="number"
                      value={tunnelForm.num.toString()}
                      onChange={(e) => {
                        const value = Math.min(Math.max(Number(e.target.value) || 0, 1), 99999);
                        setTunnelForm(prev => ({ ...prev, num: value }));
                      }}
                      min="1"
                      max="99999"
                    />
                    
                    <Select
                      disallowEmptySelection
                      label="流量重置日期"
                      selectedKeys={[tunnelForm.flowResetTime.toString()]}
                      onSelectionChange={(keys) => {
                        const value = Array.from(keys)[0];
                        if (value == null) return;
                        setTunnelForm(prev => ({ ...prev, flowResetTime: Number(value) }));
                      }}
                    >
                      <>
                        <SelectItem key="0" textValue="不重置">
                          不重置
                        </SelectItem>
                      {Array.from({ length: 31 }, (_, i) => i + 1).map(day => (
                        <SelectItem key={day.toString()} textValue={`每月${day}号（0点重置）`}>
                          每月{day}号（0点重置）
                        </SelectItem>
                      ))}
                      </>
                    </Select>
                    
                    <DatePicker
                      label="到期日期（北京时间）"
                      value={tunnelForm.expTime as any}
                    onChange={date => setTunnelForm(prev => ({ ...prev, expTime: date ? new CalendarDate(date.year, date.month, date.day) : null }))}
                      showMonthAndYearPickers
                      className="cursor-pointer"
                    />
                  </div>

                  <Button
                    color="primary"
                    onPress={handleAssignTunnel}
                    isLoading={assignLoading}
                    isDisabled={!canAssign()}
                  >
                    分配权限
                  </Button>
                </div>
              </div>

              {/* 已有权限部分 */}
              <div>
                <h3 className="text-lg font-semibold mb-4">已有权限</h3>
                {grantWarning(null)}
                <Table
                  aria-label="用户隧道权限列表"
                  classNames={{
                    wrapper: "shadow-none",
                    th: "bg-gray-50 dark:bg-gray-800 text-gray-700 dark:text-gray-300 font-medium"
                  }}
                >
                  <TableHeader>
                    <TableColumn>隧道名称</TableColumn>
                    <TableColumn>流量统计</TableColumn>
                    <TableColumn>转发数量</TableColumn>
                    <TableColumn>状态</TableColumn>
                    <TableColumn>限速规则</TableColumn>
                    <TableColumn>重置时间</TableColumn>
                    <TableColumn>到期时间</TableColumn>
                    <TableColumn>操作</TableColumn>
                  </TableHeader>
                  <TableBody
                    isLoading={grants.loading}
                    loadingContent={<Spinner />}
                    emptyContent={grants.ready ? "暂无隧道权限" : null}
                  >
                    {userTunnels.map(userTunnel => (
                      <TableRow key={userTunnel.id}>
                        <TableCell>{userTunnel.tunnelName}</TableCell>
                        <TableCell>
                          <div className="flex flex-col gap-1">
                            <div className="flex justify-between text-small">
                              <span className="text-gray-600">限制:</span>
                              <span className="font-medium">{formatFlow(userTunnel.flow, 'gb')}</span>
                            </div>
                            <div className="flex justify-between text-small">
                              <span className="text-gray-600">已用:</span>
                              <span className="font-medium text-danger">
                                {formatFlow(calculateTunnelUsedFlow(userTunnel))}
                              </span>
                            </div>
                          </div>
                        </TableCell>
                        <TableCell>{userTunnel.num}</TableCell>
                        <TableCell>
                          <StatusBadge row={userTunnel} now={expiryNow} />
                        </TableCell>
                        <TableCell>
                          <Chip
                            color={userTunnel.speedLimitName ? 'warning' : 'success'}
                            size="sm"
                            variant="flat"
                          >
                            {userTunnel.speedLimitName || '不限速'}
                          </Chip>
                        </TableCell>
                        <TableCell>{userTunnel.flowResetTime === 0 ? '不重置' : `每月${userTunnel.flowResetTime}号`}</TableCell>
                        <TableCell>{formatDate(userTunnel.expTime)}</TableCell>
                        <TableCell>
                          <div className="flex items-center gap-2">
                            <Button
                              size="sm"
                              variant="flat"
                              color="primary"
                              isIconOnly
                              onClick={() => handleEditTunnel(userTunnel)}
                            >
                              <EditIcon className="w-4 h-4" />
                            </Button>
                            <Button
                              size="sm"
                              variant="flat"
                              color="warning"
                              isIconOnly
                              onPress={() => ask('reset', currentUser, userTunnel)}
                              title="重置流量"
                            >
                              <svg className="w-4 h-4" fill="currentColor" viewBox="0 0 20 20">
                                <path fillRule="evenodd" d="M4 2a1 1 0 011 1v2.101a7.002 7.002 0 0111.601 2.566 1 1 0 11-1.885.666A5.002 5.002 0 005.999 7H9a1 1 0 010 2H4a1 1 0 01-1-1V3a1 1 0 011-1zm.008 9.057a1 1 0 011.276.61A5.002 5.002 0 0014.001 13H11a1 1 0 110-2h5a1 1 0 011 1v5a1 1 0 11-2 0v-2.101a7.002 7.002 0 01-11.601-2.566 1 1 0 01.61-1.276z" clipRule="evenodd" />
                              </svg>
                            </Button>
                            <Button
                              size="sm"
                              variant="flat"
                              color="danger"
                              isIconOnly
                              aria-label={`撤销${userTunnel.tunnelName}授权`}
                              onPress={() => ask('delete', currentUser, userTunnel)}
                            >
                              <DeleteIcon className="w-4 h-4" />
                            </Button>
                          </div>
                        </TableCell>
                      </TableRow>
                    ))}
                  </TableBody>
                </Table>
              </div>
            </div>
          </ModalBody>
          <ModalFooter>
            <Button isDisabled={assignLoading || editTunnelLoading} onPress={closeGrantWindow}>
              关闭
            </Button>
          </ModalFooter>
        </ModalContent>
      </Modal>

      {/* 核实未完成就关闭时直接卸载，防止加载层挡住列表重试。正常编辑保留退出动画。 */}
      {(isEditTunnelModalOpen || !checkingStatus) && <Modal
        isOpen={isEditTunnelModalOpen}
        {...grantEditor.modal(closeGrantEditor)}
        size="2xl"
      scrollBehavior="outside"
      backdrop="blur"
      placement="center"
        isDismissable={false}
      >
        <ModalContent>
          <ModalHeader>
            编辑隧道权限 - {checkingStatus ? '正在核实' : grants.find(editTunnelForm)?.tunnelName ?? '待核实'}
          </ModalHeader>
          <ModalBody {...grantEditor.fieldProps}>
            {checkingStatus ? <Spinner label="正在核实状态" /> : (
              <>
                {verificationNotice(true, '重试用户列表')}
                {grantWarning(editTunnelForm)}
              </>
            )}
            {!checkingStatus && editTunnelForm && (
              <>
                <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
                  <Input
                    label="流量限制(GB)"
                    type="number"
                    value={editTunnelForm.flow.toString()}
                    onChange={(e) => {
                      const value = Math.min(Math.max(Number(e.target.value) || 0, 1), 99999);
                      setEditTunnelForm(prev => prev ? { ...prev, flow: value } : null);
                    }}
                    min="1"
                    max="99999"
                  />
                  
                  <Input
                    label="转发数量"
                    type="number"
                    value={editTunnelForm.num.toString()}
                    onChange={(e) => {
                      const value = Math.min(Math.max(Number(e.target.value) || 0, 1), 99999);
                      setEditTunnelForm(prev => prev ? { ...prev, num: value } : null);
                    }}
                    min="1"
                    max="99999"
                  />
                  
                  <Select
                    disallowEmptySelection
                    label="限速规则"
                    selectedKeys={editTunnelForm.speedId ? [editTunnelForm.speedId.toString()] : ['null']}
                    onSelectionChange={(keys) => {
                      const value = Array.from(keys)[0];
                      if (value == null) return;
                      setEditTunnelForm(prev => prev ? { ...prev, speedId: value === 'null' ? null : Number(value) } : null);
                    }}
                  >
                    {[
                      <SelectItem key="null" textValue="不限速">不限速</SelectItem>,
                      ...editAvailableSpeedLimits.map(speedLimit => (
                        <SelectItem key={speedLimit.id.toString()} textValue={speedLimit.name}>
                          {speedLimit.name}
                        </SelectItem>
                      ))
                    ]}
                  </Select>
                  
                  <Select
                    disallowEmptySelection
                    label="流量重置日期"
                    selectedKeys={[editTunnelForm.flowResetTime.toString()]}
                    onSelectionChange={(keys) => {
                      const value = Array.from(keys)[0];
                      if (value == null) return;
                      setEditTunnelForm(prev => prev ? { ...prev, flowResetTime: Number(value) } : null);
                    }}
                  >
                    <>
                      <SelectItem key="0" textValue="不重置">
                        不重置
                      </SelectItem>
                    {Array.from({ length: 31 }, (_, i) => i + 1).map(day => (
                      <SelectItem key={day.toString()} textValue={`每月${day}号（0点重置）`}>
                        每月{day}号（0点重置）
                      </SelectItem>
                    ))}
                    </>
                  </Select>
                  
                  <DatePicker
                    label="到期日期（北京时间）"
                    value={editTunnelForm.expTime as any}
                    onChange={date => setEditTunnelForm(prev => prev && ({ ...prev, expTime: date ? new CalendarDate(date.year, date.month, date.day) : null }))}
                    showMonthAndYearPickers
                    className="cursor-pointer"
                    isRequired
                  />
                </div>
                
                <EditStatus
                  original={editSession.current?.original}
                  latest={userTunnels.find(row => row.id === editTunnelForm.id)}
                  now={expiryNow}
                  value={editTunnelForm.status}
                  onChange={status => setEditTunnelForm(prev => prev && ({ ...prev, status }))}
                  refresh={grants.refresh}
                />
              </>
            )}
            {speedSync && <div role="status" className="space-y-1 break-all text-sm">
              <p>面板已保存。本批节点已确认的规则：{ruleLabels(speedSync.synced) || '无'}</p>
              {speedSync.pending.length > 0 && <p>待同步规则：{ruleLabels(speedSync.pending)}。节点就绪后可重试。</p>}
              {speedSync.paused.length > 0 && <p>已暂停规则：{ruleLabels(speedSync.paused)}，恢复时应用限速。</p>}
            </div>}
          </ModalBody>
          <ModalFooter>
            {speedSync && speedSync.pending.length > 0 && (
              <Button variant="flat" isDisabled={!canSaveGrant()} onPress={handleRetrySpeed}>重试已保存限速</Button>
            )}
            <Button isDisabled={editTunnelLoading} onPress={() => { if (!grantEditor.ref.current?.saving) closeGrantEditor(); }}>
              取消
            </Button>
            <Button
              color="primary"
              onPress={handleUpdateTunnel}
              isLoading={editTunnelLoading}
              isDisabled={!canSaveGrant()}
            >
              确定
            </Button>
          </ModalFooter>
        </ModalContent>
      </Modal>}

      {/* Account and grant actions use the same pending and dismissal rules. */}
      <Modal
        isOpen={!!confirmation}
        onClose={submitting ? undefined : cancelAction}
        isDismissable={!submitting}
        isKeyboardDismissDisabled={submitting}
        hideCloseButton={submitting}
        size="2xl"
        scrollBehavior="outside"
        backdrop="blur"
        placement="center"
      >
        <ModalContent>
          <ModalHeader>
            {deleting
              ? target ? '确认删除隧道权限' : '确认删除用户'
              : target ? '确认重置隧道流量' : '确认重置流量'}
          </ModalHeader>
          <ModalBody>
            {!submitting && verificationNotice(!!target)}
            {!submitting && target && grantWarning(target)}
            <div className="flex items-center gap-4">
              {deleting ? (
                <div className="flex h-12 w-12 items-center justify-center rounded-full bg-danger-100">
                  <DeleteIcon className="h-6 w-6 text-danger" />
                </div>
              ) : (
                <div className="flex h-12 w-12 items-center justify-center rounded-full bg-warning-100">
                  <svg className="w-6 h-6 text-warning" fill="currentColor" viewBox="0 0 20 20">
                    <path fillRule="evenodd" d="M4 2a1 1 0 011 1v2.101a7.002 7.002 0 0111.601 2.566 1 1 0 11-1.885.666A5.002 5.002 0 005.999 7H9a1 1 0 010 2H4a1 1 0 01-1-1V3a1 1 0 011-1zm.008 9.057a1 1 0 011.276.61A5.002 5.002 0 0014.001 13H11a1 1 0 110-2h5a1 1 0 011 1v5a1 1 0 11-2 0v-2.101a7.002 7.002 0 01-11.601-2.566 1 1 0 01.61-1.276z" clipRule="evenodd" />
                  </svg>
                </div>
              )}
              <div className="min-w-0 flex-1 break-words">
                <p className="text-foreground">
                  确定要{deleting ? '删除' : '重置'}用户{' '}
                  {target ? (
                    <>
                      <span className="font-semibold">{shownName}</span> 对隧道{' '}
                      <span className={deleting ? 'font-semibold text-danger' : 'font-semibold text-warning'}>“{target.tunnelName}”</span>
                      {deleting ? ' 的权限' : ' 的流量'}
                    </>
                  ) : (
                    <>
                      <span className={deleting ? 'font-semibold text-danger' : 'font-semibold text-warning'}>“{shownName}”</span>
                      {!deleting && ' 的流量'}
                    </>
                  )}吗？
                </p>
                <p className="mt-1 text-small text-default-500">
                  {deleting
                    ? target ? '使用此授权的转发将停止并删除，未结用量仍按原授权结算。' : '关联转发将停止并删除，未结用量仍按原账户结算。'
                    : target ? '仅清零这条隧道授权的上下行流量，账号流量保持不变。' : '仅清零账号的上下行流量，各隧道授权的流量保持不变。'}
                  此操作不可撤销。
                </p>
                {!deleting && (
                  <div className="mt-2 space-y-1 rounded bg-warning-50 p-2 text-xs dark:bg-warning-100/10">
                    <div className="text-warning-700 dark:text-warning-300">当前流量使用情况</div>
                    <div className="flex justify-between">
                      <span>上行流量</span>
                      <span className="font-mono">{formatFlow(usage?.inFlow || 0)}</span>
                    </div>
                    <div className="flex justify-between">
                      <span>下行流量</span>
                      <span className="font-mono">{formatFlow(usage?.outFlow || 0)}</span>
                    </div>
                    <div className="flex justify-between font-medium">
                      <span>总计</span>
                      <span className="font-mono text-warning-700 dark:text-warning-300">
                        {formatFlow((usage?.inFlow || 0) + (usage?.outFlow || 0))}
                      </span>
                    </div>
                  </div>
                )}
              </div>
            </div>
          </ModalBody>
          <ModalFooter>
            <Button variant="light" onPress={cancelAction} isDisabled={submitting}>取消</Button>
            <Button
              color={deleting ? 'danger' : 'warning'}
              isLoading={submitting}
              isDisabled={!canConfirm() || submitting}
              onPress={confirmAction}
            >
              {deleting ? '确认删除' : '确认重置'}
            </Button>
          </ModalFooter>
        </ModalContent>
      </Modal>
    </div>
  );
}
