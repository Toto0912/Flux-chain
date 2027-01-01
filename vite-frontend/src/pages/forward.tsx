import { useForwardImport, type ImportResult } from "@/components/forward-import";
import { CreateNotice, useCreateRequest } from "@/components/create-request";
import { useEditImpact } from "@/components/edit-impact";
import { observed, requested, RuntimeDetail, runLabel, runtimeText, type RuleState } from "@/components/rule-status";
import { SwitchProgress, checkedSwitch, type SwitchTask } from "@/components/engine-switch-progress";
import { isAdmin } from "@/utils/auth";
import { useForwardCleanup } from "@/components/forward-cleanup";
import { writeClipboard } from '@/utils/clipboard';
import { normalizeTarget, validTarget, nftTargetOptions, type NftFamily } from '@/utils/fields';
import { useState, useEffect, useMemo, useRef } from "react";
import { Card, CardBody, CardHeader } from "@heroui/card";
import { Button } from "@heroui/button";
import { Input } from "@heroui/input";
import { Textarea } from "@heroui/input";
import { Select, SelectItem } from "@heroui/select";
import { Modal, ModalContent, ModalHeader, ModalBody, ModalFooter } from "@heroui/modal";
import { Chip } from "@heroui/chip";
import { Spinner } from "@heroui/spinner";
import { Switch } from "@heroui/switch";
import { Alert } from "@heroui/alert";
import { Accordion, AccordionItem } from "@heroui/accordion";
import toast from 'react-hot-toast';
import {
  DndContext,
  closestCenter,
  KeyboardSensor,
  PointerSensor,
  useSensor,
  useSensors,
  DragEndEvent,
} from '@dnd-kit/core';
import {
  arrayMove,
  SortableContext,
  sortableKeyboardCoordinates,
  rectSortingStrategy,
} from '@dnd-kit/sortable';
import {
  useSortable,
} from '@dnd-kit/sortable';
import { CSS } from '@dnd-kit/utilities';


import { 
  createForward, 
  getForwardList, 
  updateForward, 
  deleteForward,
  forceDeleteForward,
  userTunnel, 
  pauseForwardService,
  resumeForwardService,
  diagnoseForward,
  preflightForwardEngine,
  type EngineType as ForwardEngine,
  type ForwardProbeMode,
  updateForwardOrder
} from "@/api";
import { EnginePreflight } from "@/components/engine-preflight";
import { EngineOperationModal, engineProgress, pendingEngine, leaseWarning } from "@/components/engine-operation-modal";
import { JwtUtil } from "@/utils/jwt";
import { defaultTargetHealth, TargetHealthDialog, TargetHealthFields, type TargetHealthSettings } from "@/components/forward-target-health";
import { parseUdpEchoPort, UDP_ECHO_PORT, UdpEchoInstall } from "@/components/udp-echo-install";

interface Forward {
  editVersion: string;
  tunnelType?: number;
  id: number;
  name: string;
  tunnelId: number;
  tunnelName: string;
  inIp: string;
  inPort: number;
  pendingReason?: string;
  targetWarning?: string;
  operationType?: string;
  recoveryEligible?: boolean;
  remoteAddr: string;
  interfaceName?: string;
  strategy: string;
  status: number;
  inFlow: number;
  outFlow: number;
  probeMode?: ForwardProbeMode;
  udpEchoPort?: number;
  targetHealth?: TargetHealthSettings;
  targetHealthInvalid?: boolean;
  serviceRunning: boolean;
  createdTime: string;
  userName?: string;
  userId?: number;
  inx?: number;
  forwardEngine?: ForwardEngine;
  nftTargetFamily?: NftFamily;
  effectiveEngine?: ForwardEngine;
  switchTask?: SwitchTask;
  engineOperationId?: string;
  engineOperationPhase?: string;
  runtime?: RuleState;
  nftLeaseIssue?: string;
}

interface Tunnel {
  nftAllowedFamilies?: NftFamily[];
  nftFamilyReason?: string;
  id: number;
  name: string;
  type?: number;
  inNodePortSta?: number;
  inNodePortEnd?: number;
}

interface ForwardForm {
  id?: number;
  expectedStatus?: number;
  originalTunnelId?: number;
  userId?: number;
  name: string;
  tunnelId: number | null;
  inPort: number | null;
  remoteAddr: string;
  interfaceName?: string;
  strategy: string;
  probeMode?: ForwardProbeMode;
  udpEchoPort: string;
  targetHealth?: TargetHealthSettings;
  forwardEngine?: ForwardEngine;
  nftTargetFamily?: NftFamily;
}

const PROBE_MODE_LABELS: Record<ForwardProbeMode, string> = {
  tcp: "TCP 建连延迟",
  udp_stun: "UDP STUN 到 Google",
  udp_echo: "UDP 回显",
};

interface AddressItem {
  id: number;
  address: string;
  copying: boolean;
}

interface DiagnosisResult {
  forwardName: string;
  tunnelType?: string;
  probeMode?: ForwardProbeMode;
  truncated?: boolean;
  warningMessage?: string;
  timestamp: number;
  results: Array<{
    success: boolean;
    description: string;
    nodeName: string;
    nodeId: string;
    targetIp: string;
    targetPort?: number;
    message?: string;
    averageTime?: number;
    packetLoss?: number;
    latencyMs?: number;
  }>;
}

// 添加分组接口
interface UserGroup {
  userId: number | null;
  userName: string;
  tunnelGroups: TunnelGroup[];
}

interface TunnelGroup {
  tunnelId: number;
  tunnelName: string;
  forwards: Forward[];
}

// 可拖拽的转发卡片组件
const SortableForwardCard = ({ forward, render }: { forward: Forward, render: (f: Forward, listeners?: any) => React.ReactNode }) => {
  const {
    attributes,
    listeners,
    setNodeRef,
    transform,
    transition,
    isDragging,
  } = useSortable({ id: forward.id });

  const style = {
    transform: transform ? CSS.Transform.toString(transform) : undefined,
    transition: transition || undefined,
    opacity: isDragging ? 0.5 : 1,
  };

  return (
    <div ref={setNodeRef} style={style} {...attributes}>
      {render(forward, listeners)}
    </div>
  );
};

const isAutoRecovering = (rule: Forward) =>
  rule.status === -3 && rule.operationType === 'deploy' && rule.effectiveEngine === 'nftables' &&
  rule.nftLeaseIssue === 'RECOVERING';

export default function ForwardPage() {
  const creation = useCreateRequest("forward", createForward);
  const batch = useForwardImport(createForward);
  const [loading, setLoading] = useState(true);
  const cleanup = useForwardCleanup(isAdmin());
  const latestListRequest = useRef(0);
  const [pendingDeletes, setPendingDeletes] = useState<number[]>([]);
  const [forwards, setForwards] = useState<Forward[]>([]);
  const [tunnels, setTunnels] = useState<Tunnel[]>([]);
  
  // 检测是否为移动端
  const [isMobile, setIsMobile] = useState(false);
  
  useEffect(() => {
    const checkMobile = () => {
      setIsMobile(window.innerWidth < 768);
    };
    
    checkMobile();
    window.addEventListener('resize', checkMobile);
    
    return () => window.removeEventListener('resize', checkMobile);
  }, []);
  
  // 显示模式状态 - 从localStorage读取，默认为平铺显示
  const [viewMode, setViewMode] = useState<'grouped' | 'direct'>(() => {
    try {
      const savedMode = localStorage.getItem('forward-view-mode');
      return (savedMode as 'grouped' | 'direct') || 'direct';
    } catch {
      return 'direct';
    }
  });
  
  // 拖拽排序相关状态
  const [forwardOrder, setForwardOrder] = useState<number[]>([]);
  
  // 模态框状态
  const [modalOpen, setModalOpen] = useState(false);
  const impact = useEditImpact(modalOpen);
  const [engineForwardId, setEngineForwardId] = useState<number | null>(null);
  const engineForward = forwards.find(f => f.id === engineForwardId);
  const [deleteModalOpen, setDeleteModalOpen] = useState(false);
  const [addressModalOpen, setAddressModalOpen] = useState(false);
  const [diagnosisModalOpen, setDiagnosisModalOpen] = useState(false);
  const [healthForward, setHealthForward] = useState<Forward | null>(null);
  const [isEdit, setIsEdit] = useState(false);
  const { editor } = impact;
  const submitLoading = editor.busy;
  const [deleteLoading, setDeleteLoading] = useState(false);
  const [diagnosisLoading, setDiagnosisLoading] = useState(false);
  const orderKey = 'forward-order:' + JwtUtil.getUserIdFromToken();
  const savingOrder = useRef(false);
  const latestDiagnosis = useRef(0);
  const [forwardToDelete, setForwardToDelete] = useState<Forward | null>(null);
  const [currentDiagnosisForward, setCurrentDiagnosisForward] = useState<Forward | null>(null);
  const [diagnosisResult, setDiagnosisResult] = useState<DiagnosisResult | null>(null);
  const [addressModalTitle, setAddressModalTitle] = useState('');
  const [addressList, setAddressList] = useState<AddressItem[]>([]);
  
  // 导出相关状态
  const [exportModalOpen, setExportModalOpen] = useState(false);
  const [exportData, setExportData] = useState('');
  const [exportLoading, setExportLoading] = useState(false);
  const [selectedTunnelForExport, setSelectedTunnelForExport] = useState<number | null>(null);
  
  // 导入相关状态
  const [importModalOpen, setImportModalOpen] = useState(false);
  const [importData, setImportData] = useState('');
  const importLoading = batch.busy;
  const [selectedTunnelForImport, setSelectedTunnelForImport] = useState<number | null>(null);
  const [importResults, setImportResults] = useState<ImportResult[]>([]);

  // A batch can finish after navigation or a layout remount. Refresh only
  // the page that is still subscribed, including a newly mounted one.
  const wasImporting = useRef(importLoading);
  useEffect(() => {
    if (wasImporting.current && !importLoading) void loadData(false);
    wasImporting.current = importLoading;
  }, [importLoading]);

  // 表单状态
  const [form, setForm] = useState<ForwardForm>({
    name: '',
    tunnelId: null,
    inPort: null,
    remoteAddr: '',
    interfaceName: '',
    strategy: 'fifo',
    udpEchoPort: ''
  });
  
  // 表单验证错误
  const [errors, setErrors] = useState<{[key: string]: string}>({});
  const [selectedTunnel, setSelectedTunnel] = useState<Tunnel | null>(null);

  const portHint = isEdit && form.tunnelId === form.originalTunnelId ? '留空保留原端口' : '留空自动分配';
  const portRange = selectedTunnel?.inNodePortSta && selectedTunnel.inNodePortEnd
    ? `允许范围 ${selectedTunnel.inNodePortSta}–${selectedTunnel.inNodePortEnd}` : '';
  const currentTunnelType = selectedTunnel?.type ?? (isEdit ? forwards.find(f => f.id === form.id && f.tunnelId === form.tunnelId)?.tunnelType : undefined);
  const targetOptions = nftTargetOptions(form.remoteAddr, selectedTunnel?.nftAllowedFamilies, form.nftTargetFamily);
  const nftTargetFamily = form.forwardEngine === 'nftables' ? targetOptions.family : undefined;
  const preflight = useMemo(() => {
    const addresses = form.remoteAddr.split(/\r?\n/).map(a => a.trim()).filter(Boolean);
    if (!modalOpen || form.forwardEngine !== 'nftables' || !form.tunnelId || currentTunnelType !== 1 ||
        !addresses.length || !addresses.every(a => validTarget(a))) return null;
    return (signal: AbortSignal) => preflightForwardEngine({
      tunnelId: form.tunnelId, inPort: form.inPort, remoteAddr: addresses.map(normalizeTarget).join(','), nftTargetFamily,
      interfaceName: form.interfaceName, strategy: addresses.length > 1 ? form.strategy : "fifo", forwardEngine: 'nftables',
      targetHealth: addresses.length > 1 && form.targetHealth?.enabled ? form.targetHealth : { enabled: false },
    }, isEdit ? form.id : undefined, signal);
  }, [modalOpen, currentTunnelType, isEdit, form.id, form.forwardEngine, form.tunnelId, form.inPort,
      form.remoteAddr, form.interfaceName, form.strategy, form.targetHealth, nftTargetFamily]);

  useEffect(() => {
    loadData();
  }, []);

  // 切换显示模式并保存到localStorage
  const handleViewModeChange = () => {
    const newMode = viewMode === 'grouped' ? 'direct' : 'grouped';
    setViewMode(newMode);
    try {
      localStorage.setItem('forward-view-mode', newMode);
      
      // 切换到直接显示模式时，初始化拖拽排序顺序
      if (newMode === 'direct') {
        // 在平铺模式下，只对当前用户的转发进行排序
        const currentUserId = JwtUtil.getUserIdFromToken();
        let userForwards = forwards;
        if (currentUserId !== null) {
          userForwards = forwards.filter((f: Forward) => f.userId === currentUserId);
        }
        
        // 检查数据库中是否有排序信息
        const hasDbOrdering = userForwards.some((f: Forward) => f.inx !== undefined && f.inx !== 0);
        
        if (hasDbOrdering) {
          // 使用数据库中的排序信息
          const dbOrder = [...userForwards]
            .sort((a: Forward, b: Forward) => (a.inx ?? 0) - (b.inx ?? 0) || a.id - b.id)
            .map((f: Forward) => f.id);
          setForwardOrder(dbOrder);
          
          // 同步到localStorage
          try {
            if (JwtUtil.getUserIdFromToken() !== null) localStorage.setItem(orderKey, JSON.stringify(dbOrder));
          } catch (error) {
            console.warn('无法保存排序到localStorage:', error);
          }
        } else {
          // 使用本地存储的顺序
          const savedOrder = (JwtUtil.getUserIdFromToken() !== null ? localStorage.getItem(orderKey) : null);
          if (savedOrder) {
            try {
              const orderIds = JSON.parse(savedOrder);
              const validOrder = orderIds.filter((id: number) => 
                userForwards.some((f: Forward) => f.id === id)
              );
              userForwards.forEach((forward: Forward) => {
                if (!validOrder.includes(forward.id)) {
                  validOrder.push(forward.id);
                }
              });
              setForwardOrder(validOrder);
            } catch {
              setForwardOrder(userForwards.map((f: Forward) => f.id));
            }
          } else {
            setForwardOrder(userForwards.map((f: Forward) => f.id));
          }
        }
      }
    } catch (error) {
      console.warn('无法保存显示模式到localStorage:', error);
    }
  };

  // 加载所有数据
  const loadData = async (lod = true, pollLeases = false) => {
    const request = ++latestListRequest.current;
    setLoading(lod);
    try {
      const [forwardsRes, tunnelsRes] = await Promise.all([
        getForwardList(),
        pollLeases ? null : userTunnel()
      ]);
      
      if (request !== latestListRequest.current) return;
      if (forwardsRes.code === 0) {
        const forwardsData = forwardsRes.data?.map((forward: any) => ({
          ...forward,
          serviceRunning: requested(forward)
        })) || [];
        setForwards(forwardsData);
        setPendingDeletes(ids => forwardsData.filter((rule: Forward) =>
          (rule.status === -3 || rule.status === -2) && (rule.operationType === 'remove' || ids.includes(rule.id)))
          .map((rule: Forward) => rule.id));
        
        // Keep the user's drag order intact during automatic lease refreshes.
        if (pollLeases) return;

        // 初始化拖拽排序顺序
        if (viewMode === 'direct') {
          // 在平铺模式下，只对当前用户的转发进行排序
          const currentUserId = JwtUtil.getUserIdFromToken();
          let userForwards = forwardsData;
          if (currentUserId !== null) {
            userForwards = forwardsData.filter((f: Forward) => f.userId === currentUserId);
          }
          
          // 检查数据库中是否有排序信息
          const hasDbOrdering = userForwards.some((f: Forward) => f.inx !== undefined && f.inx !== 0);
          
          if (hasDbOrdering) {
            // 使用数据库中的排序信息
            const dbOrder = [...userForwards]
              .sort((a: Forward, b: Forward) => (a.inx ?? 0) - (b.inx ?? 0) || a.id - b.id)
              .map((f: Forward) => f.id);
            setForwardOrder(dbOrder);
            
            // 同步到localStorage
            try {
              if (JwtUtil.getUserIdFromToken() !== null) localStorage.setItem(orderKey, JSON.stringify(dbOrder));
            } catch (error) {
              console.warn('无法保存排序到localStorage:', error);
            }
          } else {
            // 使用本地存储的顺序
            const savedOrder = (JwtUtil.getUserIdFromToken() !== null ? localStorage.getItem(orderKey) : null);
            if (savedOrder) {
              try {
                const orderIds = JSON.parse(savedOrder);
                // 验证保存的顺序是否仍然有效（只包含当前用户的转发）
                const validOrder = orderIds.filter((id: number) => 
                  userForwards.some((f: Forward) => f.id === id)
                );
                // 添加新的转发ID（如果存在）
                userForwards.forEach((forward: Forward) => {
                  if (!validOrder.includes(forward.id)) {
                    validOrder.push(forward.id);
                  }
                });
                setForwardOrder(validOrder);
              } catch {
                setForwardOrder(userForwards.map((f: Forward) => f.id));
              }
            } else {
              setForwardOrder(userForwards.map((f: Forward) => f.id));
            }
          }
        }
      } else {
        if (!pollLeases) toast.error(forwardsRes.msg || '获取转发列表失败');
      }
      
      if (!tunnelsRes) return;
      if (tunnelsRes.code === 0) {
        setTunnels(tunnelsRes.data || []);
      } else {
        console.warn('获取隧道列表失败:', tunnelsRes.msg);
      }
      if (forwardsRes.code === 0) return forwardsRes.data as Forward[];
    } catch (error) {
      if (request !== latestListRequest.current) return;
      console.error('加载数据失败:', error);
      if (!pollLeases) toast.error('加载数据失败');
    } finally {
      if (request === latestListRequest.current) setLoading(false);
    }
  };

  // 按用户和隧道分组转发数据
  const groupForwardsByUserAndTunnel = (): UserGroup[] => {
    const userMap = new Map<string, UserGroup>();
    
    // 获取排序后的转发列表
    const sortedForwards = getSortedForwards();
    
    sortedForwards.forEach(forward => {
      const userKey = forward.userId ? forward.userId.toString() : 'unknown';
      const userName = forward.userName || '未知用户';
      
      if (!userMap.has(userKey)) {
        userMap.set(userKey, {
          userId: forward.userId || null,
          userName,
          tunnelGroups: []
        });
      }
      
      const userGroup = userMap.get(userKey)!;
      let tunnelGroup = userGroup.tunnelGroups.find(tg => tg.tunnelId === forward.tunnelId);
      
      if (!tunnelGroup) {
        tunnelGroup = {
          tunnelId: forward.tunnelId,
          tunnelName: forward.tunnelName,
          forwards: []
        };
        userGroup.tunnelGroups.push(tunnelGroup);
      }
      
      tunnelGroup.forwards.push(forward);
    });
    
    // 排序：先按用户名，再按隧道名
    const result = Array.from(userMap.values());
    result.sort((a, b) => a.userName.localeCompare(b.userName));
    result.forEach(userGroup => {
      userGroup.tunnelGroups.sort((a, b) => a.tunnelName.localeCompare(b.tunnelName));
    });
    
    return result;
  };

  // 表单验证
  const validateForm = (): boolean => {
    const newErrors: {[key: string]: string} = {};
    
    if (!form.name.trim()) {
      newErrors.name = '请输入转发名称';
    } else if (form.name.length < 2 || form.name.length > 50) {
      newErrors.name = '转发名称长度应在2-50个字符之间';
    }
    
    if (!form.tunnelId) {
      newErrors.tunnelId = '请选择关联隧道';
    }
    
    if (!form.remoteAddr.trim()) {
      newErrors.remoteAddr = '请输入目标地址';
    } else {
      // 验证地址格式
      const addresses = form.remoteAddr.split('\n').map(addr => addr.trim()).filter(addr => addr);
      if (addresses.length > 8) newErrors.remoteAddr = '每条普通转发最多允许 8 个目标地址';
      for (let i = 0; i < addresses.length; i++) {
        const addr = addresses[i];
        if (!validTarget(addr)) {
          newErrors.remoteAddr = `第${i + 1}行地址格式错误`;
          break;
        }
      }
    }
    
    if (form.inPort !== null && (form.inPort < 1 || form.inPort > 65535)) {
      newErrors.inPort = '端口号必须在1-65535之间';
    }
    
    if (selectedTunnel && selectedTunnel.inNodePortSta && selectedTunnel.inNodePortEnd && form.inPort) {
      if (form.inPort < selectedTunnel.inNodePortSta || form.inPort > selectedTunnel.inNodePortEnd) {
        newErrors.inPort = `端口号必须在${selectedTunnel.inNodePortSta}-${selectedTunnel.inNodePortEnd}范围内`;
      }
    }

    const targetsCount = form.remoteAddr.split('\n').map(addr => addr.trim()).filter(Boolean).length;
    const healthEnabled = targetsCount > 1 && Boolean(form.targetHealth?.enabled);
    if (!healthEnabled && form.probeMode === "udp_echo" && !parseUdpEchoPort(form.udpEchoPort).valid) {
      newErrors.udpEchoPort = 'UDP 回显端口必须为1-65535之间的整数';
    }
    if (healthEnabled && form.targetHealth?.udpMode === "echo_fixed" && form.targetHealth.udpEchoPort != null) {
      const p = form.targetHealth.udpEchoPort;
      if (!Number.isInteger(p) || p < 1 || p > 65535) {
        newErrors.udpEchoPort = 'UDP 回显端口必须为1-65535之间的整数';
        toast.error(newErrors.udpEchoPort);
      }
    }
    
    setErrors(newErrors);
    return Object.keys(newErrors).length === 0;
  };

  // 新增转发
  const handleAdd = () => {
    if (editor.ref.current?.saving || !creation.mayCreate()) return;
    editor.open(null);
    setIsEdit(false);
    setForm({
      name: '',
      tunnelId: null,
      inPort: null,
      remoteAddr: '',
      interfaceName: '',
      strategy: 'fifo',
      udpEchoPort: '',
      forwardEngine: 'gost',
    });
    setSelectedTunnel(null);
    setErrors({});
    setModalOpen(true);
  };

  // 编辑转发
  const handleEdit = (forward: Forward) => {
    if (editor.ref.current?.saving) return;
    if (forward.targetHealthInvalid) {
      toast.error("已保存的目标健康检查配置无效，请重新设置或明确关闭探测");
    }
    setIsEdit(true);
    const initial: ForwardForm = {
      id: forward.id,
      expectedStatus: forward.status,
      originalTunnelId: forward.tunnelId,
      userId: forward.userId,
      name: forward.name,
      tunnelId: forward.tunnelId,
      inPort: forward.inPort,
      remoteAddr: forward.remoteAddr.split(',').join('\n'),
      interfaceName: forward.interfaceName || '',
      strategy: forward.strategy || 'fifo',
      probeMode: forward.probeMode ?? "tcp",
      udpEchoPort: forward.udpEchoPort && forward.udpEchoPort !== UDP_ECHO_PORT ? String(forward.udpEchoPort) : '',
      targetHealth: forward.targetHealth,
      nftTargetFamily: forward.nftTargetFamily,
      forwardEngine: forward.forwardEngine || forward.effectiveEngine || 'gost',
    };
    editor.open({
      id: forward.id, expectedVersion: forward.editVersion, expectedStatus: forward.status,
      fields: {
        name: forward.name, tunnelId: forward.tunnelId, inPort: forward.inPort,
        remoteAddr: forward.remoteAddr, interfaceName: initial.interfaceName,
        strategy: initial.strategy, probeMode: initial.probeMode, udpEchoPort: forward.udpEchoPort || UDP_ECHO_PORT,
        targetHealth: forward.targetHealthInvalid ? null : forward.targetHealth || { enabled: false },
        nftTargetFamily: forward.nftTargetFamily ?? null, forwardEngine: initial.forwardEngine,
      },
    });
    setForm(initial);
    const tunnel = tunnels.find(t => t.id === forward.tunnelId);
    setSelectedTunnel(tunnel || null);
    setErrors({});
    setModalOpen(true);
  };

  // 显示删除确认
  const handleDelete = (forward: Forward) => {
    setForwardToDelete(forward);
    setDeleteModalOpen(true);
  };

  const pendingDeployment = forwards.some(rule => rule.switchTask?.pending ||
    (rule.status === -3 || rule.status === -2) && rule.operationType !== 'remove');
  const watchLeases = forwards.some(rule => (!!rule.runtime && rule.runtime.syncState !== "confirmed" || rule.status === 1 && (!!rule.runtime || rule.effectiveEngine === "nftables")));
  useEffect(() => {
    const pending = pendingDeletes.length > 0 || pendingDeployment;
    if (!pending && (!watchLeases || loading)) return;
    const delay = pending ? 1000 : 5000;
    let stopped = false;
    let timer: ReturnType<typeof setTimeout>;
    const poll = async () => {
      if (pending || !document.hidden) await loadData(false, !pending);
      if (!stopped) timer = setTimeout(poll, delay);
    };
    timer = setTimeout(poll, delay);
    const visible = () => { if (!document.hidden) void loadData(false, true); };
    document.addEventListener("visibilitychange", visible);
    return () => { stopped = true; clearTimeout(timer); document.removeEventListener("visibilitychange", visible); };
  }, [pendingDeletes.length, pendingDeployment, watchLeases, loading, viewMode]);

  // 确认删除转发
  const confirmDelete = async () => {
    if (!forwardToDelete) return;
    
    setDeleteLoading(true);
    try {
      const res = await deleteForward(forwardToDelete.id);
      if (res.code === 0) {
        toast.success('删除成功');
        setDeleteModalOpen(false);
        loadData();
      } else if (res.code === 202) {
        toast.success(res.msg || '删除已受理，等待节点确认');
        setDeleteModalOpen(false);
        setPendingDeletes(ids => Array.from(new Set([...ids, forwardToDelete.id])));
        await loadData(false);
      } else {
        // 只有后端明确标记的拒绝才提供管理员强删。
        if (!isAdmin()) { toast.error((res.msg || '常规删除失败') + '。请等待同步，或联系管理员。'); return; }
        if (res.data?.forceEligible !== true) {
          toast.error(res.msg || '删除失败');
          return;
        }
        const confirmed = window.confirm(`常规删除失败：${res.msg || '删除失败'}\n\n是否强制删除规则「${forwardToDelete.name}」？\n\n⚠️ 注意：规则会从列表移除，面板将继续清理尚未确认的节点资源。`);
        if (confirmed) {
          const forceRes = await forceDeleteForward(forwardToDelete.id);
          if (forceRes.code === 0) {
            cleanup.refresh();
            toast.success(typeof forceRes.data === 'string' ? forceRes.data : '规则已移除');
            setDeleteModalOpen(false);
            loadData();
          } else {
            toast.error(forceRes.msg || '强制删除失败');
          }
        }
      }
    } catch (error) {
      console.error('删除失败:', error);
      toast.error('删除失败');
    } finally {
      setDeleteLoading(false);
    }
  };

  // 处理隧道选择变化
  const handleTunnelChange = (tunnelId: string) => {
    const tunnel = tunnels.find(t => t.id === parseInt(tunnelId));
    setSelectedTunnel(tunnel || null);
    if (!tunnel) return;
    setForm(prev => ({ ...prev, tunnelId: tunnel.id, forwardEngine: tunnel.type === 1 ? prev.forwardEngine : 'gost' }));
  };

  // 提交表单
  const handleSubmit = async () => {
    if (!validateForm()) return;
    if (form.forwardEngine === 'nftables' && targetOptions.error) {
      toast.error(selectedTunnel?.nftFamilyReason || targetOptions.error);
      return;
    }
    if (form.forwardEngine === 'nftables' && currentTunnelType !== 1) {
      toast.error('请先确认当前隧道类型与转发引擎');
      return;
    }
    
    const session = editor.ref.current;
    if (!session || !editor.start(session)) return;
    try {
      const processedRemoteAddr = form.remoteAddr
        .split('\n')
        .map(addr => addr.trim())
        .filter(Boolean)
        .map(normalizeTarget)
        .join(',');

      const addressCount = processedRemoteAddr.split(',').length;
      if (session.original?.fields.targetHealth === null && !form.targetHealth) {
        toast.error("请重新设置目标健康检查，或明确关闭探测");
        return;
      }
      const targetHealth = addressCount > 1 && form.targetHealth?.enabled ? form.targetHealth : { enabled: false };
      const parsedEchoPort = parseUdpEchoPort(form.udpEchoPort).port;
      
      const data = {
        name: form.name, tunnelId: form.tunnelId, inPort: form.inPort,
        remoteAddr: processedRemoteAddr, nftTargetFamily,
        interfaceName: form.interfaceName || '', strategy: addressCount > 1 ? form.strategy : 'fifo',
        targetHealth, probeMode: form.probeMode, udpEchoPort: parsedEchoPort,
        forwardEngine: currentTunnelType === 2 ? 'gost' : form.forwardEngine || 'gost',
      };
      if (isEdit && !forwards.some(row => row.id === form.id)) {
        toast.error("规则已变更，请刷新后重试");
        return;
      }
      const res = isEdit
        ? await impact.save(updateForward, { ...data, name: form.name.trim(), udpEchoPort: parsedEchoPort ?? UDP_ECHO_PORT, probeMode: form.probeMode ?? 'tcp', nftTargetFamily: nftTargetFamily ?? null })
        : await creation.send(data);
      if (!res || session !== editor.ref.current) return;

      if (res.code === 0 || res.code === 202) {
        if (res.code === 202) toast(res.msg || '已受理，等待节点确认');
        else if (!isEdit && res.data?.replayed) toast(res.msg || '原请求已处理，请查看原规则');
        else if (isEdit && form.expectedStatus === 0) toast.success('已保存，规则仍暂停');
        else toast.success(isEdit ? '修改成功' : '创建成功');
        setModalOpen(false);
        await loadData(false);
      } else if (res.transportError || res.code >= 500) {
        const rows = await loadData(false);
        const before = isEdit && forwards.find(row => row.id === form.id);
        const target = currentTunnelType === 2 ? 'gost' : form.forwardEngine || 'gost';
        const message = before && checkedSwitch(before.switchTask, rows?.find(row => row.id === form.id)?.switchTask, target);
        if (message) {
          setModalOpen(false);
          toast(message);
        } else toast.error('未收到保存回执，请先核对转发列表，避免重复提交');
      } else {
        toast.error(res.msg || '操作失败');
        if (res.code === 409) await loadData(false);
      }
    } catch (error) {
      console.error('提交失败:', error);
      toast.error('操作失败');
    } finally {
      editor.finish(session);
    }
  };

  // 处理服务开关
  const [toggling, setToggling] = useState<Set<number>>(new Set());
  const handleServiceToggle = async (forward: Forward) => {
    if (toggling.has(forward.id)) return;
    const recovering = isAutoRecovering(forward);
    if (!recovering && forward.status !== 1 && forward.status !== 0) {
      toast.error('转发状态异常，无法操作');
      return;
    }

    const targetState = !recovering && !forward.serviceRunning;
    
    setToggling(prev => new Set(prev).add(forward.id));
    try {
      const res = targetState ? await resumeForwardService(forward.id) : await pauseForwardService(forward.id);
      if (res.code === 0) {
        toast.success(recovering ? '已受理暂停，正在同步节点' : targetState ? '服务已启动' : '服务已暂停');
        const status = recovering ? -2 : targetState ? 1 : 0;
        setForwards(prev => prev.map(f => f.id === forward.id
          ? { ...f, serviceRunning: targetState, status, nftLeaseIssue: undefined } : f));
      } else if (res.code === 202) {
        toast(res.msg || '等待节点确认');
      } else {
        toast.error(res.msg || '操作失败');
      }
      if (res.code === 202 || forward.runtime || forward.effectiveEngine === 'nftables') await loadData(false);
    } catch {
      toast.error('网络错误，请核实服务状态');
      await loadData(false);
    } finally {
      setToggling(prev => {
        const next = new Set(prev);
        next.delete(forward.id);
        return next;
      });
    }
  };

  // 诊断转发
  const handleDiagnose = async (forward: Forward) => {
    const probeMode = forward.probeMode ?? "tcp";
    const request = ++latestDiagnosis.current;
    setCurrentDiagnosisForward(forward);
    setDiagnosisModalOpen(true);
    setDiagnosisLoading(true);
    setDiagnosisResult(null);

    try {
      const response = await diagnoseForward(forward.id);
      if (request !== latestDiagnosis.current) return;
      if (response.code === 0) {
        setDiagnosisResult(response.data);
        if (response.data?.truncated || response.data?.warningMessage) {
          toast(response.data.warningMessage || '诊断耗时超过 20 秒已自动中断，请稍后再试', {
            icon: '⚠️',
            duration: 5000,
          });
        }
      } else {
        toast.error(response.msg || '诊断失败');
        setDiagnosisResult({
          forwardName: forward.name,
          probeMode,
          timestamp: Date.now(),
          results: [{
            success: false,
            description: '诊断失败',
            nodeName: '-',
            nodeId: '-',
            targetIp: forward.remoteAddr.split(',')[0] || '-',
            message: response.msg || '诊断过程中发生错误'
          }]
        });
      }
    } catch (error) {
      if (request !== latestDiagnosis.current) return;
      console.error('诊断失败:', error);
      toast.error('网络错误，请重试');
      setDiagnosisResult({
        forwardName: forward.name,
        probeMode,
        timestamp: Date.now(),
        results: [{
          success: false,
          description: '网络错误',
          nodeName: '-',
          nodeId: '-',
          targetIp: forward.remoteAddr.split(',')[0] || '-',
          message: '无法连接到服务器'
        }]
      });
    } finally {
      if (request === latestDiagnosis.current) setDiagnosisLoading(false);
    }
  };

  // 获取连接质量
  const getQualityDisplay = (averageTime?: number, packetLoss?: number) => {
    if (averageTime === undefined || packetLoss === undefined) return null;
    
    if (averageTime < 30 && packetLoss === 0) return { text: '🚀 优秀', color: 'success' };
    if (averageTime < 50 && packetLoss === 0) return { text: '✨ 很好', color: 'success' };
    if (averageTime < 100 && packetLoss < 1) return { text: '👍 良好', color: 'primary' };
    if (averageTime < 150 && packetLoss < 2) return { text: '😐 一般', color: 'warning' };
    if (averageTime < 200 && packetLoss < 5) return { text: '😟 较差', color: 'warning' };
    return { text: '😵 很差', color: 'danger' };
  };

  // 格式化流量
  const formatFlow = (value: number): string => {
    if (value === 0) return '0 B';
    if (value < 1024) return value + ' B';
    if (value < 1024 * 1024) return (value / 1024).toFixed(2) + ' KB';
    if (value < 1024 * 1024 * 1024) return (value / (1024 * 1024)).toFixed(2) + ' MB';
    return (value / (1024 * 1024 * 1024)).toFixed(2) + ' GB';
  };

  // 格式化入口地址
  const formatInAddress = (ipString: string, port: number): string => {
    if (!ipString || !port) return '';
    
    const ips = ipString.split(',').map(ip => ip.trim()).filter(ip => ip);
    if (ips.length === 0) return '';
    
    if (ips.length === 1) {
      const ip = ips[0];
      if (ip.includes(':') && !ip.startsWith('[')) {
        return `[${ip}]:${port}`;
      } else {
        return `${ip}:${port}`;
      }
    }
    
    const firstIp = ips[0];
    let formattedFirstIp;
    if (firstIp.includes(':') && !firstIp.startsWith('[')) {
      formattedFirstIp = `[${firstIp}]`;
    } else {
      formattedFirstIp = firstIp;
    }
    
    return `${formattedFirstIp}:${port} (+${ips.length - 1})`;
  };

  // 格式化远程地址
  const formatRemoteAddress = (addressString: string): string => {
    if (!addressString) return '';
    
    const addresses = addressString.split(',').map(addr => addr.trim()).filter(addr => addr);
    if (addresses.length === 0) return '';
    if (addresses.length === 1) return addresses[0];
    
    return `${addresses[0]} (+${addresses.length - 1})`;
  };

  // 检查是否有多个地址
  const hasMultipleAddresses = (addressString: string): boolean => {
    if (!addressString) return false;
    const addresses = addressString.split(',').map(addr => addr.trim()).filter(addr => addr);
    return addresses.length > 1;
  };

  // 显示地址列表弹窗
  const showAddressModal = (addressString: string, port: number | null, title: string) => {
    if (!addressString) return;
    
    let addresses: string[];
    if (port !== null) {
      // 入口地址处理
      const ips = addressString.split(',').map(ip => ip.trim()).filter(ip => ip);
      if (ips.length <= 1) {
        copyToClipboard(formatInAddress(addressString, port), title);
        return;
      }
      addresses = ips.map(ip => {
        if (ip.includes(':') && !ip.startsWith('[')) {
          return `[${ip}]:${port}`;
        } else {
          return `${ip}:${port}`;
        }
      });
    } else {
      // 远程地址处理
      addresses = addressString.split(',').map(addr => addr.trim()).filter(addr => addr);
      if (addresses.length <= 1) {
        copyToClipboard(addressString, title);
        return;
      }
    }
    
    setAddressList(addresses.map((address, index) => ({
      id: index,
      address,
      copying: false
    })));
    setAddressModalTitle(`${title} (${addresses.length}个)`);
    setAddressModalOpen(true);
  };

  // 复制到剪贴板
  const copyToClipboard = async (text: string, label: string = '内容') => {
    try {
      await writeClipboard(text);
      toast.success(`已复制${label}`);
    } catch (error) {
      toast.error('复制失败');
    }
  };

  // 复制地址
  const copyAddress = async (addressItem: AddressItem) => {
    try {
      setAddressList(prev => prev.map(item => 
        item.id === addressItem.id ? { ...item, copying: true } : item
      ));
      await copyToClipboard(addressItem.address, '地址');
    } catch (error) {
      toast.error('复制失败');
    } finally {
      setAddressList(prev => prev.map(item => 
        item.id === addressItem.id ? { ...item, copying: false } : item
      ));
    }
  };

  // 复制所有地址
  const copyAllAddresses = async () => {
    if (addressList.length === 0) return;
    const allAddresses = addressList.map(item => item.address).join('\n');
    await copyToClipboard(allAddresses, '所有地址');
  };

    // 导出转发数据
  const handleExport = () => {
    setSelectedTunnelForExport(null);
    setExportData('');
    setExportModalOpen(true);
  };

  // 执行导出
  const executeExport = () => {
    if (!selectedTunnelForExport) {
      toast.error('请选择要导出的隧道');
      return;
    }

    setExportLoading(true);
    
    try {
      // 根据当前显示模式获取要导出的转发列表
      let forwardsToExport: Forward[] = [];
      
      if (viewMode === 'grouped') {
        // 分组模式下，获取指定隧道的转发
        const userGroups = groupForwardsByUserAndTunnel();
        forwardsToExport = userGroups.flatMap(userGroup => 
          userGroup.tunnelGroups
            .filter(tunnelGroup => tunnelGroup.tunnelId === selectedTunnelForExport)
            .flatMap(tunnelGroup => tunnelGroup.forwards)
        );
      } else {
        // 直接显示模式下，过滤指定隧道的转发
        forwardsToExport = getSortedForwards().filter(forward => forward.tunnelId === selectedTunnelForExport);
      }
      
      if (forwardsToExport.length === 0) {
        toast.error('所选隧道没有转发数据');
        setExportLoading(false);
        return;
      }
      
      // 格式化导出数据：remoteAddr|name|inPort
      const exportLines = forwardsToExport.map(forward => {
        return JSON.stringify([forward.remoteAddr, forward.name, String(forward.inPort)]);
      });
      
      const exportText = exportLines.join('\n');
      setExportData(exportText);
    } catch (error) {
      console.error('导出失败:', error);
      toast.error('导出失败');
    } finally {
      setExportLoading(false);
    }
  };

  // 复制导出数据
  const copyExportData = async () => {
    await copyToClipboard(exportData, '转发数据');
  };

  const handleImport = () => {
    if (!importLoading) {
      setImportData('');
      setImportResults([]);
      setSelectedTunnelForImport(null);
    }
    setImportModalOpen(true);
  };

  const executeImport = (onlyCleared = false) => {
    if (importLoading || !selectedTunnelForImport || !importData.trim()) return;
    setImportResults([]);
    void batch.run(importData, selectedTunnelForImport, result => {
      setImportResults(prev => [result, ...prev]);
    }, onlyCleared);
  };

  // 获取状态显示
  const getStatusDisplay = (status: number) => {
    switch (status) {
      case 1:
        return { color: 'success', text: '正常' };
      case 0:
        return { color: 'warning', text: '暂停' };
      case -3:
        return { color: 'warning', text: '部署同步中' };
      case -2:
        return { color: 'warning', text: '暂停待同步' };
      case -1:
        return { color: 'danger', text: '异常' };
      default:
        return { color: 'default', text: '未知' };
    }
  };

  // 获取策略显示
  const getStrategyDisplay = (strategy: string) => {
    switch (strategy) {
      case 'fifo':
        return { color: 'primary', text: '主备' };
      case 'round':
        return { color: 'success', text: '轮询' };
      case 'rand':
        return { color: 'warning', text: '随机' };
      case 'hash':
        return { color: 'secondary', text: '哈希' };
      case 'latency':
        return { color: 'primary', text: '最低延迟' };
      default:
        return { color: 'default', text: '未知' };
    }
  };

  const formTargets = form.remoteAddr.split("\n").map(address => address.trim()).filter(Boolean);
  const hasMultipleTargets = formTargets.length > 1;
  const formHealthEnabled = hasMultipleTargets && form.targetHealth?.enabled;

  // 处理拖拽结束
  const handleDragEnd = async (event: DragEndEvent) => {
    const { active, over } = event;
    
    if (!active || !over || active.id === over.id) return;
    
    // 确保 forwardOrder 存在且有效
    if (!forwardOrder || forwardOrder.length === 0) return;
    
    const activeId = Number(active.id);
    const overId = Number(over.id);
    
    // 检查 ID 是否有效
    if (isNaN(activeId) || isNaN(overId)) return;
    
    const oldIndex = forwardOrder.indexOf(activeId);
    const newIndex = forwardOrder.indexOf(overId);
    
    if (oldIndex !== -1 && newIndex !== -1 && oldIndex !== newIndex) {
      const newOrder = arrayMove(forwardOrder, oldIndex, newIndex);
      if (savingOrder.current) return;
      savingOrder.current = true;
      const oldOrder = [...forwardOrder];
      setForwardOrder(newOrder);
      try {
        const response = await updateForwardOrder({ forwards: newOrder.map((id, inx) => ({ id, inx })) });
        if (response.code !== 0) throw new Error(response.msg);
        setForwards(prev => prev.map(f => newOrder.includes(f.id) ? { ...f, inx: newOrder.indexOf(f.id) } : f));
        try { if (JwtUtil.getUserIdFromToken() !== null) localStorage.setItem(orderKey, JSON.stringify(newOrder)); } catch {}
      } catch {
        setForwardOrder(oldOrder);
        toast.error('保存排序失败，已恢复原顺序');
      } finally { savingOrder.current = false; }
    }
  };

  // 传感器配置 - 使用默认配置避免错误
  const sensors = useSensors(
    useSensor(PointerSensor),
    useSensor(KeyboardSensor, {
      coordinateGetter: sortableKeyboardCoordinates,
    })
  );

  // 根据排序顺序获取转发列表
  const getSortedForwards = (): Forward[] => {
    // 确保 forwards 数组存在且有效
    if (!forwards || forwards.length === 0) {
      return [];
    }
    
    // 在平铺模式下，只显示当前用户的转发
    let filteredForwards = forwards;
    if (viewMode === 'direct') {
      const currentUserId = JwtUtil.getUserIdFromToken();
      if (currentUserId !== null) {
        filteredForwards = forwards.filter(forward => forward.userId === currentUserId);
      }
    }
    
    // 确保过滤后的转发列表有效
    if (!filteredForwards || filteredForwards.length === 0) {
      return [];
    }
    
    // 优先使用数据库中的 inx 字段进行排序
    const sortedForwards = [...filteredForwards].sort((a, b) => {
      const aInx = a.inx ?? 0;
      const bInx = b.inx ?? 0;
      return aInx - bInx || a.id - b.id;
    });
    
    // 如果数据库中没有排序信息，则使用本地存储的顺序
    if (viewMode === 'direct' && forwardOrder.length > 0) {
      const forwardMap = new Map(filteredForwards.map(f => [f.id, f]));
      const localSortedForwards: Forward[] = [];
      
      forwardOrder.forEach(id => {
        const forward = forwardMap.get(id);
        if (forward) {
          localSortedForwards.push(forward);
        }
      });
      
      // 添加不在排序列表中的转发（新添加的）
      sortedForwards.forEach(forward => {
        if (!forwardOrder.includes(forward.id)) {
          localSortedForwards.push(forward);
        }
      });
      
      return localSortedForwards;
    }
    
    return sortedForwards;
  };

  // 渲染转发卡片
  const renderForwardCard = (forward: Forward, listeners?: any) => {
    const recovering = isAutoRecovering(forward) && !pendingDeletes.includes(forward.id);
    const switching = forward.switchTask?.pending;
    const canEdit = !switching && !recovering && !pendingDeletes.includes(forward.id) &&
      !pendingEngine(forward.engineOperationPhase) &&
      (forward.status === 1 || forward.status === -1 || forward.status === 0);
    const warning = !forward.runtime && (forward.serviceRunning || recovering || switching) && leaseWarning(forward.nftLeaseIssue, switching ? 'pending' : 'forward');
    const statusDisplay = forward.runtime && !switching ? runLabel(forward.runtime) : warning ? { color: recovering ? "warning" : "danger", text: warning.label } : switching
      ? { color: "primary", text: "切换中" } : getStatusDisplay(forward.status);
    if (forward.status === -3 && pendingDeletes.includes(forward.id)) statusDisplay.text = "删除待确认";
    const strategyDisplay = getStrategyDisplay(forward.strategy);
    const healthEnabled = forward.targetHealth?.enabled;
    
    return (
      <Card key={forward.id} className="group min-w-0 shadow-sm border border-divider hover:shadow-md transition-shadow duration-200">
        <CardHeader className="pb-2">
          <div className="flex justify-between items-start w-full">

            <div className="flex-1 min-w-0">
              <h3 className="font-semibold text-foreground truncate text-sm">{forward.name}</h3>
              <p className="text-xs text-default-500 truncate">{forward.tunnelName}</p>
            </div>
            <div className="flex max-w-full flex-wrap items-center justify-end gap-1.5 ml-2">
              {viewMode === 'direct' && (
                <div 
                  className={`cursor-grab active:cursor-grabbing p-2 text-default-400 hover:text-default-600 transition-colors touch-manipulation ${
                    isMobile 
                      ? 'opacity-100' // 移动端始终显示
                      : 'opacity-0 group-hover:opacity-100 sm:opacity-0 sm:group-hover:opacity-100'
                  }`}
                  {...listeners}
                  title={isMobile ? "长按拖拽排序" : "拖拽排序"}
                  style={{ touchAction: 'none' }}
                >
                  <svg className="w-4 h-4" fill="currentColor" viewBox="0 0 20 20">
                    <path d="M7 2a2 2 0 1 1 .001 4.001A2 2 0 0 1 7 2zm0 6a2 2 0 1 1 .001 4.001A2 2 0 0 1 7 8zm0 6a2 2 0 1 1 .001 4.001A2 2 0 0 1 7 14zm6-8a2 2 0 1 1-.001-4.001A2 2 0 0 1 13 6zm0 2a2 2 0 1 1 .001 4.001A2 2 0 0 1 13 8zm0 6a2 2 0 1 1 .001 4.001A2 2 0 0 1 13 14z" />
                  </svg>
                </div>
              )}
              {recovering ? (
                <Button size="sm" variant="flat" color="warning" className="min-w-0"
                  isDisabled={toggling.has(forward.id)} onPress={() => handleServiceToggle(forward)}>
                  暂停
                </Button>
              ) : (
                <Switch
                  size="sm"
                  aria-label={`${forward.serviceRunning ? "暂停" : "启用"} ${forward.name}`}
                  isSelected={forward.serviceRunning}
                  onValueChange={() => handleServiceToggle(forward)}
                  isDisabled={toggling.has(forward.id) || (forward.status !== 1 && forward.status !== 0)}
                />
              )}
              <Chip 
                title={forward.runtime ? runtimeText(forward.runtime) : warning ? warning.hint : forward.pendingReason ?? statusDisplay.text}
                color={statusDisplay.color as any} 
                variant="flat" 
                size="sm"
                className="text-xs"
              >
                {statusDisplay.text}
              </Chip>
              {forward.recoveryEligible && isAdmin() && <Button size="sm" onPress={async () => {
                if (!window.confirm(`移除规则「${forward.name}」并保留未确认节点的后台清理任务？`)) return;
                const response = await forceDeleteForward(forward.id);
                if (response.code === 0) {
                  cleanup.refresh();
                  await loadData(false);
                } else toast.error(response.msg || "恢复操作失败");
              }}>处理待删除规则</Button>}
            </div>
          </div>
        </CardHeader>
        
        <CardBody className="min-w-0 pt-0 pb-3">
          <SwitchProgress task={forward.switchTask} />
          <RuntimeDetail value={forward.runtime} />
          {forward.targetWarning && <p className="mb-2 break-words text-xs text-warning-600">{forward.targetWarning}</p>}
              {!recovering && !forward.runtime && forward.pendingReason && <p className="mb-2 break-words text-xs text-warning-600">{forward.pendingReason}</p>}
          {warning && <p className={recovering ? "mb-2 text-xs text-warning-700" : "mb-2 text-xs text-danger"} role="status">{warning.hint}</p>}
          <div className="space-y-2">
            {/* 地址信息 */}
            <div className="space-y-1">
              <button type="button"
                className={`block w-full text-left cursor-pointer px-2 py-1 bg-default-50 dark:bg-default-100/50 rounded border border-default-200 dark:border-default-300 transition-colors duration-200 ${
                  hasMultipleAddresses(forward.inIp) ? 'hover:bg-default-100 dark:hover:bg-default-200/50' : ''
                }`}
                onClick={() => showAddressModal(forward.inIp, forward.inPort, '入口端口')}
                title={formatInAddress(forward.inIp, forward.inPort)}
              >
                <span className="flex items-center justify-between">
                  <span className="flex items-center gap-1.5 min-w-0 flex-1">
                    <span className="text-xs font-medium text-default-600 flex-shrink-0">入口:</span>
                    <code className="text-xs font-mono text-foreground truncate min-w-0">
                      {formatInAddress(forward.inIp, forward.inPort)}
                    </code>
                  </span>
                  {hasMultipleAddresses(forward.inIp) && (
                    <svg className="w-3 h-3 text-default-400 flex-shrink-0" fill="none" stroke="currentColor" viewBox="0 0 24 24">
                      <path strokeLinecap="round" strokeLinejoin="round" strokeWidth={2} d="M8 16H6a2 2 0 01-2-2V6a2 2 0 012-2h8a2 2 0 012 2v2m-6 12h8a2 2 0 002-2v-8a2 2 0 00-2-2h-8a2 2 0 00-2 2v8a2 2 0 002 2z" />
                    </svg>
                  )}
                </span>
              </button>
              
              <button type="button"
                className={`block w-full text-left cursor-pointer px-2 py-1 bg-default-50 dark:bg-default-100/50 rounded border border-default-200 dark:border-default-300 transition-colors duration-200 ${
                  hasMultipleAddresses(forward.remoteAddr) ? 'hover:bg-default-100 dark:hover:bg-default-200/50' : ''
                }`}
                onClick={() => showAddressModal(forward.remoteAddr, null, '目标地址')}
                title={formatRemoteAddress(forward.remoteAddr)}
              >
                <span className="flex items-center justify-between">
                  <span className="flex items-center gap-1.5 min-w-0 flex-1">
                    <span className="text-xs font-medium text-default-600 flex-shrink-0">目标:</span>
                    <code className="text-xs font-mono text-foreground truncate min-w-0">
                      {formatRemoteAddress(forward.remoteAddr)}
                    </code>
                  </span>
                  {hasMultipleAddresses(forward.remoteAddr) && (
                    <svg className="w-3 h-3 text-default-400 flex-shrink-0" fill="none" stroke="currentColor" viewBox="0 0 24 24">
                      <path strokeLinecap="round" strokeLinejoin="round" strokeWidth={2} d="M8 16H6a2 2 0 01-2-2V6a2 2 0 012-2h8a2 2 0 012 2v2m-6 12h8a2 2 0 002-2v-8a2 2 0 00-2-2h-8a2 2 0 00-2 2v8a2 2 0 002 2z" />
                    </svg>
                  )}
                </span>
              </button>
            </div>

            {/* 统计信息 */}
            <div className="flex flex-col gap-1.5 pt-2 border-t border-divider">
              <div className="flex items-center gap-1 flex-wrap">
                <Chip color={strategyDisplay.color as any} variant="flat" size="sm" className="text-xs">
                  {strategyDisplay.text}
                </Chip>
                <Chip
                  color={forward.effectiveEngine === 'nftables' ? 'secondary' : 'default'}
                  variant="flat"
                  size="sm"
                  className="text-xs"
                >
                  {switching ? (forward.switchTask?.target === "gost" ? "目标 GOST" : "目标 nftables") : pendingEngine(forward.engineOperationPhase) ? "引擎待确认" : forward.effectiveEngine === "nftables" ? "nftables" : "GOST"}
                </Chip>
                {!switching && engineProgress(forward.engineOperationPhase) && (
                  <Chip size="sm" variant="flat" color="warning">{engineProgress(forward.engineOperationPhase)}</Chip>
                )}
                <Button
                  size="sm"
                  variant="light"
                  color="secondary"
                  className="h-6 min-w-0 px-1.5 text-xs"
                  onPress={() => setEngineForwardId(forward.id)}
                >
                  引擎进度
                </Button>
              </div>
              <div className="flex items-center gap-1.5">
                <Chip variant="flat" size="sm" className="text-xs" color="primary">
                  ↑{formatFlow(forward.inFlow || 0)}
                </Chip>
                <Chip variant="flat" size="sm" className="text-xs" color="success">
                  ↓{formatFlow(forward.outFlow || 0)}
                </Chip>
              </div>
            </div>
          </div>
          
          <div className={forward.status === -1 ? "mt-3 grid grid-cols-2 gap-1.5" : "mt-3 flex flex-wrap gap-1.5"}>
            <Button
              size="sm"
              variant="flat"
              color="primary"
              isDisabled={!canEdit}
              onPress={() => handleEdit(forward)}
              className={forward.status === -1 ? "col-span-2 min-h-8 w-full" : "min-h-8 min-w-0 flex-1 px-2"}
              startContent={
                <svg className="w-3 h-3" fill="currentColor" viewBox="0 0 20 20">
                  <path d="M13.586 3.586a2 2 0 112.828 2.828l-.793.793-2.828-2.828.793-.793zM11.379 5.793L3 14.172V17h2.828l8.38-8.379-2.83-2.828z" />
                </svg>
              }
            >
              {forward.status === -1 ? '修复并重新部署' : '编辑'}
            </Button>
            <Button
              size="sm"
              variant="flat"
              color="warning"
              onPress={healthEnabled ? () => setHealthForward(forward) : () => handleDiagnose(forward)}
              className="min-h-8 min-w-0 flex-1 px-2"
              startContent={healthEnabled ? (
                <svg aria-hidden="true" className="w-3 h-3" viewBox="0 0 20 20" fill="none" stroke="currentColor" strokeWidth="2">
                  <path d="M2 10h4l2-5 4 10 2-5h4" strokeLinecap="round" strokeLinejoin="round" />
                </svg>
              ) : (
                <svg className="w-3 h-3" fill="currentColor" viewBox="0 0 20 20">
                  <path fillRule="evenodd" d="M8.257 3.099c.765-1.36 2.722-1.36 3.486 0l5.58 9.92c.75 1.334-.213 2.98-1.742 2.98H4.42c-1.53 0-2.493-1.646-1.743-2.98l5.58-9.92zM11 13a1 1 0 11-2 0 1 1 0 012 0zm-1-8a1 1 0 00-1 1v3a1 1 0 002 0V6a1 1 0 00-1-1z" clipRule="evenodd" />
                </svg>
              )}
            >
              {healthEnabled ? "探测结果" : "诊断"}
            </Button>
            <Button
              size="sm"
              variant="flat"
              color="danger"
              onPress={() => handleDelete(forward)}
              className="min-h-8 min-w-0 flex-1 px-2"
              startContent={
                <svg className="w-3 h-3" fill="currentColor" viewBox="0 0 20 20">
                  <path fillRule="evenodd" d="M9 2a1 1 0 000 2h2a1 1 0 100-2H9z" clipRule="evenodd" />
                  <path fillRule="evenodd" d="M10 18a8 8 0 100-16 8 8 0 000 16zM8 7a1 1 0 012 0v4a1 1 0 11-2 0V7zM12 7a1 1 0 012 0v4a1 1 0 11-2 0V7z" clipRule="evenodd" />
                </svg>
              }
            >
              删除
            </Button>
          </div>
        </CardBody>
      </Card>
    );
  };

  if (loading) {
    return (
      
        <div className="flex items-center justify-center h-64">
          <div className="flex items-center gap-3">
            <Spinner size="sm" />
            <span className="text-default-600">正在加载...</span>
          </div>
        </div>
      
    );
  }

  const userGroups = groupForwardsByUserAndTunnel();

  return (
    
      <div className="px-3 lg:px-6 py-8">
        <CreateNotice request={creation} reload={() => loadData(false)} onNew={handleAdd} />
        {/* 页面头部 */}
        <div className="flex items-center justify-between mb-6">
          <div className="flex-1">
          </div>
          <div className="relative flex min-w-0 flex-wrap items-center justify-end gap-3">
            {/* 显示模式切换按钮 */}
            <Button
              size="sm"
              variant="flat"
              color="default"
              onPress={handleViewModeChange}
              isIconOnly
              className="text-sm"
              title={viewMode === 'grouped' ? '切换到直接显示' : '切换到分类显示'}
            >
              {viewMode === 'grouped' ? (
                <svg className="w-4 h-4" fill="currentColor" viewBox="0 0 20 20">
                  <path fillRule="evenodd" d="M3 4a1 1 0 011-1h12a1 1 0 011 1v2a1 1 0 01-1 1H4a1 1 0 01-1-1V4zM3 10a1 1 0 011-1h12a1 1 0 011 1v2a1 1 0 01-1 1H4a1 1 0 01-1-1v-2zM3 16a1 1 0 011-1h12a1 1 0 011 1v2a1 1 0 01-1 1H4a1 1 0 01-1-1v-2z" clipRule="evenodd" />
                </svg>
              ) : (
                <svg className="w-4 h-4" fill="currentColor" viewBox="0 0 20 20">
                  <path d="M3 4a1 1 0 011-1h12a1 1 0 011 1v2a1 1 0 01-1 1H4a1 1 0 01-1-1V4zM3 10a1 1 0 011-1h6a1 1 0 011 1v6a1 1 0 01-1 1H4a1 1 0 01-1-1v-6zM14 9a1 1 0 00-1 1v6a1 1 0 001 1h2a1 1 0 001-1v-6a1 1 0 00-1-1h-2z" />
                </svg>
              )}
            </Button>

            {cleanup.button}

            {/* 导入按钮 */}
            <Button
              size="sm"
              variant="flat"
              color="warning"
              className="min-w-12 sm:min-w-16"
              onPress={handleImport}
            >
              导入
            </Button>
            
            {/* 导出按钮 */}
            <Button
              size="sm"
              variant="flat"
              color="success"
              className="min-w-12 sm:min-w-16"
              onPress={handleExport}
              isLoading={exportLoading}
          
            >
              导出
            </Button>

            <Button
              size="sm"
              variant="flat"
              color="primary"
              className="min-w-12 sm:min-w-16"
              isDisabled={creation.sending}
              onPress={handleAdd}
             
            >
              新增
            </Button>
            
        
          </div>
        </div>

        {cleanup.records}

        {/* 根据显示模式渲染不同内容 */}
        {viewMode === 'grouped' ? (
          /* 按用户和隧道分组的转发列表 */
          userGroups.length > 0 ? (
            <div className="space-y-6">
              {userGroups.map((userGroup) => (
                <Card key={userGroup.userId || 'unknown'} className="shadow-sm border border-divider w-full overflow-hidden">
                  <CardHeader className="pb-3">
                    <div className="flex items-center justify-between w-full min-w-0">
                      <div className="flex items-center gap-3 min-w-0 flex-1">
                        <div className="w-10 h-10 bg-primary-100 dark:bg-primary-900/30 rounded-full flex items-center justify-center flex-shrink-0">
                          <svg className="w-5 h-5 text-primary" fill="currentColor" viewBox="0 0 20 20">
                            <path fillRule="evenodd" d="M10 9a3 3 0 100-6 3 3 0 000 6zm-7 9a7 7 0 1114 0H3z" clipRule="evenodd" />
                          </svg>
                        </div>
                        <div className="min-w-0 flex-1">
                          <h2 className="text-base font-medium text-foreground truncate max-w-[150px] sm:max-w-[250px] md:max-w-[350px] lg:max-w-[450px]">{userGroup.userName}</h2>
                          <p className="text-xs text-default-500 truncate max-w-[150px] sm:max-w-[250px] md:max-w-[350px] lg:max-w-[450px]">
                            {userGroup.tunnelGroups.length} 个隧道，
                            {userGroup.tunnelGroups.reduce((total, tg) => total + tg.forwards.length, 0)} 个转发
                          </p>
                        </div>
                      </div>
                      <Chip color="primary" variant="flat" size="sm" className="text-xs flex-shrink-0 ml-2">
                        用户
                      </Chip>
                    </div>
                  </CardHeader>
                  
                  <CardBody className="pt-0">
                    <Accordion variant="splitted" className="px-0">
                      {userGroup.tunnelGroups.map((tunnelGroup) => (
                        <AccordionItem
                          key={tunnelGroup.tunnelId}
                          aria-label={tunnelGroup.tunnelName}
                          title={
                            <div className="flex items-center justify-between w-full min-w-0 pr-4">
                              <div className="flex items-center gap-3 min-w-0 flex-1">
                                <div className="w-8 h-8 bg-success-100 dark:bg-success-900/30 rounded-lg flex items-center justify-center flex-shrink-0">
                                  <svg className="w-4 h-4 text-success" fill="none" stroke="currentColor" viewBox="0 0 24 24">
                                    <path strokeLinecap="round" strokeLinejoin="round" strokeWidth={2} d="M13 10V3L4 14h7v7l9-11h-7z" />
                                  </svg>
                                </div>
                                <div className="min-w-0 flex-1">
                                  <h3 className="text-sm font-medium text-foreground truncate max-w-[120px] sm:max-w-[200px] md:max-w-[300px] lg:max-w-[400px]">{tunnelGroup.tunnelName}</h3>
                                </div>
                              </div>
                              <div className="flex items-center gap-2 flex-shrink-0 ml-2">
                                <Chip variant="flat" size="sm" className="text-xs">
                                  {tunnelGroup.forwards.filter(f => observed(f)).length}/{tunnelGroup.forwards.length}
                                </Chip>
                              </div>
                            </div>
                          }
                          className="shadow-none border border-divider"
                        >
                          <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 xl:grid-cols-4 2xl:grid-cols-5 gap-4 p-4">
                            {tunnelGroup.forwards.map((forward) => renderForwardCard(forward, undefined))}
                          </div>
                        </AccordionItem>
                      ))}
                    </Accordion>
                  </CardBody>
                </Card>
              ))}
            </div>
          ) : (
            /* 空状态 */
            <Card className="shadow-sm border border-gray-200 dark:border-gray-700">
              <CardBody className="text-center py-16">
                <div className="flex flex-col items-center gap-4">
                  <div className="w-16 h-16 bg-default-100 rounded-full flex items-center justify-center">
                    <svg className="w-8 h-8 text-default-400" fill="none" stroke="currentColor" viewBox="0 0 24 24">
                      <path strokeLinecap="round" strokeLinejoin="round" strokeWidth={1.5} d="M8 9l4-4 4 4m0 6l-4 4-4-4" />
                    </svg>
                  </div>
                  <div>
                    <h3 className="text-lg font-semibold text-foreground">暂无转发配置</h3>
                    <p className="text-default-500 text-sm mt-1">还没有创建任何转发配置，点击上方按钮开始创建</p>
                  </div>
                </div>
              </CardBody>
            </Card>
          )
        ) : (
          /* 直接显示模式 */
          getSortedForwards().length > 0 ? (
            <DndContext
              sensors={sensors}
              collisionDetection={closestCenter}
              onDragEnd={handleDragEnd}
              onDragStart={() => {}} // 添加空的 onDragStart 处理器
            >
              <SortableContext
                items={getSortedForwards().map(f => f.id || 0).filter(id => id > 0)}
                strategy={rectSortingStrategy}
              >
                <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 xl:grid-cols-4 2xl:grid-cols-5 gap-4">
                  {getSortedForwards().filter(f => f?.id > 0).map((forward) => (
                    forward && forward.id ? (
                      <SortableForwardCard key={forward.id} forward={forward} render={renderForwardCard} />
                    ) : null
                  ))}
                </div>
              </SortableContext>
            </DndContext>
          ) : (
            /* 空状态 */
            <Card className="shadow-sm border border-gray-200 dark:border-gray-700">
              <CardBody className="text-center py-16">
                <div className="flex flex-col items-center gap-4">
                  <div className="w-16 h-16 bg-default-100 rounded-full flex items-center justify-center">
                    <svg className="w-8 h-8 text-default-400" fill="none" stroke="currentColor" viewBox="0 0 24 24">
                      <path strokeLinecap="round" strokeLinejoin="round" strokeWidth={1.5} d="M8 9l4-4 4 4m0 6l-4 4-4-4" />
                    </svg>
                  </div>
                  <div>
                    <h3 className="text-lg font-semibold text-foreground">暂无转发配置</h3>
                    <p className="text-default-500 text-sm mt-1">还没有创建任何转发配置，点击上方按钮开始创建</p>
                  </div>
                </div>
              </CardBody>
            </Card>
          )
        )}

        {/* 新增/编辑模态框 */}
        {impact.dialog}
        <Modal 
          isOpen={modalOpen}
          {...editor.modal(() => { editor.reset(); setModalOpen(false); })}
          size="2xl"
          scrollBehavior="outside"
          backdrop="blur"
          placement="center"
        >
          <ModalContent>
            {(onClose) => (
              <>
                <ModalHeader className="flex flex-col gap-1">
                  <h2 className="text-xl font-bold">
                    {isEdit ? '编辑转发' : '新增转发'}
                  </h2>
                  <p className="text-small text-default-500">
                    {isEdit && form.expectedStatus === 0
                      ? '保存后规则仍暂停，需手动启用。'
                      : isEdit ? '修改现有转发配置的信息' : '创建新的转发配置'}
                  </p>
                </ModalHeader>
                <ModalBody {...editor.fieldProps}>
                  <div className="space-y-4 pb-4">
                    <Input
                      label="转发名称"
                      placeholder="请输入转发名称"
                      value={form.name}
                      onChange={(e) => setForm(prev => ({ ...prev, name: e.target.value }))}
                      isInvalid={!!errors.name}
                      errorMessage={errors.name}
                      variant="bordered"
                    />
                    
                    <Select
                      label="选择隧道"
                      placeholder="请选择关联的隧道"
                      selectedKeys={form.tunnelId ? [form.tunnelId.toString()] : []}
                      onSelectionChange={(keys) => {
                        const selectedKey = Array.from(keys)[0] as string;
                        if (selectedKey) {
                          handleTunnelChange(selectedKey);
                        }
                      }}
                      isInvalid={!!errors.tunnelId}
                      errorMessage={errors.tunnelId}
                      variant="bordered"
                    >
                      {tunnels.map((tunnel) => (
                        <SelectItem key={tunnel.id} >
                          {tunnel.name}
                        </SelectItem>
                      ))}
                    </Select>
                    
                    {currentTunnelType === 1 && (
                      <div className="space-y-2">
                        <Select
                          label="转发引擎" disallowEmptySelection
                          selectedKeys={[form.forwardEngine || 'gost']}
                          onSelectionChange={(keys) => {
                            const engine = Array.from(keys)[0] as ForwardEngine;
                            if (!engine) return;
                            setForm(prev => ({ ...prev, forwardEngine: engine }));
                          }}
                          variant="bordered"
                        >
                          <SelectItem key="gost">GOST（默认用户态转发）</SelectItem>
                          <SelectItem key="nftables">nftables（Linux 内核转发）</SelectItem>
                        </Select>
                        {form.forwardEngine === "nftables" && targetOptions.domain && (
                          <Select
                            label="目标地址族"
                            selectedKeys={nftTargetFamily ? [String(nftTargetFamily)] : []}
                            isDisabled={targetOptions.fixed || !!targetOptions.error}
                            description={targetOptions.fixed ? "由隧道监听地址或目标 IP 确定" : "由入口节点解析域名，默认 IPv4"}
                            disallowEmptySelection
                            variant="bordered"
                            onSelectionChange={keys => {
                              const choice = Number(Array.from(keys)[0]);
                              if (choice === 4 || choice === 6) setForm(prev => ({ ...prev, nftTargetFamily: choice }));
                            }}>
                            <SelectItem key="4">IPv4（A 记录）</SelectItem>
                            <SelectItem key="6">IPv6（AAAA 记录）</SelectItem>
                          </Select>
                        )}
                        {form.forwardEngine === "nftables" && targetOptions.error &&
                          <p className="text-xs text-danger">{selectedTunnel?.nftFamilyReason || targetOptions.error}</p>}
                        <EnginePreflight request={preflight} />
                      </div>
                    )}

                    <Input
                      label="入口端口"
                      placeholder={portHint}
                      type="number"
                      value={form.inPort?.toString() || ''}
                      onChange={(e) => setForm(prev => ({ 
                        ...prev, 
                        inPort: e.target.value ? parseInt(e.target.value) : null 
                      }))}
                      isInvalid={!!errors.inPort}
                      errorMessage={errors.inPort}
                      variant="bordered"
                      description={[portRange, form.inPort && portHint].filter(Boolean).join('，') || undefined}
                    />
                    
                    <Textarea
                      label="目标地址"
                      placeholder="请输入目标地址，多个地址用换行分隔&#10;例如:&#10;game.example.com:8080&#10;example.com:3000"
                      value={form.remoteAddr}
                      onChange={(e) => setForm(prev => ({ ...prev, remoteAddr: e.target.value }))}
                      isInvalid={!!errors.remoteAddr}
                      errorMessage={errors.remoteAddr}
                      variant="bordered"
                      description="格式: IP:端口 或 域名:端口，每行一个，最多 8 个目标地址"
                      minRows={3}
                      maxRows={6}
                    />
                    
                    {(isAdmin() || !!form.interfaceName) && <Input
                      label="出口网卡名或IP"
                      placeholder="请输入出口网卡名或IP"
                      value={form.interfaceName}
                      onChange={(e) => setForm(prev => ({ ...prev, interfaceName: e.target.value }))}
                      isInvalid={!!errors.interfaceName}
                      errorMessage={errors.interfaceName}
                      variant="bordered"
                      description="用于多IP服务器指定使用那个IP请求目标地址，不懂的默认为空就行"
                    />}
                    
                    {hasMultipleTargets && (
                      <>
                        <Select
                          label="负载策略"
                          selectedKeys={[form.strategy]}
                          onSelectionChange={(keys) => {
                            const strategy = Array.from(keys)[0] as string | undefined;
                            if (strategy) setForm(prev => ({
                              ...prev, strategy,
                              targetHealth: strategy === "latency"
                                ? { ...(prev.targetHealth ?? defaultTargetHealth), enabled: true }
                                : prev.targetHealth,
                            }));
                          }}
                          variant="bordered"
                        >
                          <SelectItem key="fifo">主备模式 - 自上而下</SelectItem>
                          <SelectItem key="round">轮询模式 - 依次轮换</SelectItem>
                          <SelectItem key="rand">随机模式 - 随机选择</SelectItem>
                          <SelectItem key="hash">哈希模式 - IP哈希</SelectItem>
                          <SelectItem key="latency">最低延迟 - 自动切换</SelectItem>
                        </Select>
                        <TargetHealthFields
                          settings={form.targetHealth ?? defaultTargetHealth}
                          targets={formTargets}
                          latency={form.strategy === "latency"}
                          onChange={(targetHealth) => setForm(prev => ({
                            ...prev, targetHealth,
                          }))}
                        />
                      </>
                    )}
                    {isEdit && forwards.find(row => row.id === form.id)?.targetHealthInvalid && !form.targetHealth && (
                      <div role="alert" className="text-sm text-warning">
                        原探测配置异常，请重新设置。
                        {form.strategy !== "latency" && (
                          <Button size="sm" variant="light" onPress={() => setForm(prev => ({
                            ...prev, targetHealth: { ...defaultTargetHealth, enabled: false }
                          }))}>确认关闭探测</Button>
                        )}
                      </div>
                    )}
                    {!formHealthEnabled && (
                      <>
                        <Select
                          label="选择诊断方式"
                          placeholder="留空时使用 TCP 建连延迟"
                          description={form.probeMode === "udp_echo"
                            ? `测量到目标服务器 ${parseUdpEchoPort(form.udpEchoPort).effectivePort}/UDP 的往返延迟。`
                            : undefined}
                          selectedKeys={form.probeMode ? [form.probeMode] : []}
                          onSelectionChange={(keys) => {
                            const probeMode = Array.from(keys)[0] as ForwardProbeMode | undefined;
                            setForm(prev => ({ ...prev, probeMode }));
                          }}
                          variant="bordered"
                        >
                          <SelectItem key="tcp">{PROBE_MODE_LABELS.tcp}</SelectItem>
                          <SelectItem key="udp_stun">{PROBE_MODE_LABELS.udp_stun}</SelectItem>
                          <SelectItem key="udp_echo">{PROBE_MODE_LABELS.udp_echo}</SelectItem>
                        </Select>
                        {form.probeMode === "udp_echo" && (
                          <UdpEchoInstall
                            portValue={form.udpEchoPort}
                            onPortChange={(value) => setForm(prev => ({ ...prev, udpEchoPort: value }))}
                            portError={errors.udpEchoPort}
                          />
                        )}
                      </>
                    )}
                  </div>
                </ModalBody>
                <ModalFooter>
                  <Button variant="light" isDisabled={submitLoading} onPress={onClose}>
                    取消
                  </Button>
                  <Button 
                    color="primary" 
                    onPress={handleSubmit}
                    isLoading={submitLoading}
                  >
                    {isEdit ? '保存修改' : creation.pending ? '按原请求重试' : '创建转发'}
                  </Button>
                </ModalFooter>
              </>
            )}
          </ModalContent>
        </Modal>

        {/* 删除确认模态框 */}
        <Modal 
          isOpen={deleteModalOpen}
          onOpenChange={setDeleteModalOpen}
          size="2xl"
        scrollBehavior="outside"
        backdrop="blur"
        placement="center"
        >
          <ModalContent>
            {(onClose) => (
              <>
                <ModalHeader className="flex flex-col gap-1">
                  <h2 className="text-lg font-bold text-danger">确认删除</h2>
                </ModalHeader>
                <ModalBody>
                  <p className="text-default-600">
                    确定要删除转发 <span className="font-semibold text-foreground">“{forwardToDelete?.name}”</span> 吗？
                  </p>
                  <p className="text-small text-default-500 mt-2">
                    此操作无法撤销，删除后该转发将永久消失。
                  </p>
                </ModalBody>
                <ModalFooter>
                  <Button variant="light" onPress={onClose}>
                    取消
                  </Button>
                  <Button 
                    color="danger" 
                    onPress={confirmDelete}
                    isLoading={deleteLoading}
                  >
                    确认删除
                  </Button>
                </ModalFooter>
              </>
            )}
          </ModalContent>
        </Modal>

        {/* 地址列表弹窗 */}
        <Modal isOpen={addressModalOpen} onClose={() => setAddressModalOpen(false)} size="lg" scrollBehavior="outside">
          <ModalContent>
            <ModalHeader className="text-base">{addressModalTitle}</ModalHeader>
            <ModalBody className="pb-6">
              <div className="mb-4 text-right">
                <Button size="sm" onClick={copyAllAddresses}>
                  复制
                </Button>
              </div>
              
              <div className="space-y-2 max-h-60 overflow-y-auto">
                {addressList.map((item) => (
                  <div key={item.id} className="flex justify-between items-center p-3 border border-default-200 dark:border-default-100 rounded-lg">
                    <code className="text-sm flex-1 mr-3 text-foreground">{item.address}</code>
                    <Button
                      size="sm"
                      variant="light"
                      isLoading={item.copying}
                      onClick={() => copyAddress(item)}
                    >
                      复制
                    </Button>
                  </div>
                ))}
              </div>
            </ModalBody>
          </ModalContent>
        </Modal>

        {/* 导出数据模态框 */}
        <Modal 
          isOpen={exportModalOpen} 
          onClose={() => {
            setExportModalOpen(false);
            setSelectedTunnelForExport(null);
            setExportData('');
          }} 
          
          size="2xl"
        scrollBehavior="outside"
        backdrop="blur"
        placement="center"
        >
          <ModalContent>
            <ModalHeader className="flex flex-col gap-1">
              <h2 className="text-xl font-bold">导出转发数据</h2>
              <p className="text-small text-default-500">
                每行一个 JSON 数组，依次为目标地址、名称和入口端口。简化导出不包含转发引擎、地址族和健康检查设置。
              </p>
            </ModalHeader>
            <ModalBody className="pb-6">
              <div className="space-y-4">
                {/* 隧道选择 */}
                <div>
                  <Select
                    label="选择导出隧道"
                    placeholder="请选择要导出的隧道"
                    selectedKeys={selectedTunnelForExport ? [selectedTunnelForExport.toString()] : []}
                    onSelectionChange={(keys) => {
                      const selectedKey = Array.from(keys)[0] as string;
                      setSelectedTunnelForExport(selectedKey ? parseInt(selectedKey) : null);
                    }}
                    variant="bordered"
                    isRequired
                  >
                    {tunnels.map((tunnel) => (
                      <SelectItem key={tunnel.id.toString()} textValue={tunnel.name}>
                        {tunnel.name}
                      </SelectItem>
                    ))}
                  </Select>
                </div>

                {/* 导出按钮和数据 */}
                {exportData && (
                  <div className="flex justify-between items-center">
                    <Button 
                      color="primary" 
                      size="sm" 
                      onPress={executeExport}
                      isLoading={exportLoading}
                      isDisabled={!selectedTunnelForExport}
                      startContent={
                        <svg className="w-4 h-4" fill="currentColor" viewBox="0 0 20 20">
                          <path fillRule="evenodd" d="M3 17a1 1 0 011-1h12a1 1 0 110 2H4a1 1 0 01-1-1zM6.293 6.707a1 1 0 010-1.414l3-3a1 1 0 011.414 0l3 3a1 1 0 01-1.414 1.414L11 5.414V13a1 1 0 11-2 0V5.414L7.707 6.707a1 1 0 01-1.414 0z" clipRule="evenodd" />
                        </svg>
                      }
                    >
                      重新生成
                    </Button>
                    <Button 
                      color="secondary" 
                      size="sm" 
                      onPress={copyExportData}
                      startContent={
                        <svg className="w-4 h-4" fill="currentColor" viewBox="0 0 20 20">
                          <path d="M8 3a1 1 0 011-1h2a1 1 0 110 2H9a1 1 0 01-1-1z" />
                          <path d="M6 3a2 2 0 00-2 2v11a2 2 0 002 2h8a2 2 0 002-2V5a2 2 0 00-2-2 3 3 0 01-3 3H9a3 3 0 01-3-3z" />
                        </svg>
                      }
                    >
                      复制
                    </Button>
                  </div>
                )}

                {/* 初始导出按钮 */}
                {!exportData && (
                  <div className="text-right">
                    <Button 
                      color="primary" 
                      size="sm" 
                      onPress={executeExport}
                      isLoading={exportLoading}
                      isDisabled={!selectedTunnelForExport}
                      startContent={
                        <svg className="w-4 h-4" fill="currentColor" viewBox="0 0 20 20">
                          <path fillRule="evenodd" d="M3 17a1 1 0 011-1h12a1 1 0 110 2H4a1 1 0 01-1-1zM6.293 6.707a1 1 0 010-1.414l3-3a1 1 0 011.414 0l3 3a1 1 0 01-1.414 1.414L11 5.414V13a1 1 0 11-2 0V5.414L7.707 6.707a1 1 0 01-1.414 0z" clipRule="evenodd" />
                        </svg>
                      }
                    >
                      生成导出数据
                    </Button>
                  </div>
                )}

                {/* 导出数据显示 */}
                {exportData && (
                  <div className="relative">
                    <Textarea
                      value={exportData}
                      readOnly
                      variant="bordered"
                      minRows={10}
                      maxRows={20}
                      className="font-mono text-sm"
                      classNames={{
                        input: "font-mono text-sm"
                      }}
                      placeholder="暂无数据"
                    />
                  </div>
                )}
              </div>
            </ModalBody>
            <ModalFooter>
              <Button 
                variant="light" 
                onPress={() => setExportModalOpen(false)}
              >
                关闭
              </Button>
            </ModalFooter>
          </ModalContent>
        </Modal>

        {/* 导入数据模态框 */}
        <Modal 
          isOpen={importModalOpen} 
          onClose={() => setImportModalOpen(false)} 
          
          size="2xl"
        scrollBehavior="outside"
        backdrop="blur"
        placement="center"
        >
          <ModalContent>
            <ModalHeader className="flex flex-col gap-1">
              <h2 className="text-xl font-bold">导入转发数据</h2>
              {batch.any && <div className="text-sm font-normal">
                <span>{importLoading ? "正在导入，关闭窗口不会中断当前批次。" : "请沿用原顺序和隧道。已成功的行会跳过，已受理的行只查询结果。"}</span>
                <Button size="sm" variant="light" isDisabled={importLoading} onPress={() => {
                  if (batch.restart()) { setImportData(""); setImportResults([]); }
                }}>另行导入</Button>
              </div>}
              <p className="text-small text-default-500">
                每行粘贴一条导出记录。兼容旧格式 目标地址|名称|入口端口，省略端口可自动分配。
              </p>
              <p className="text-small text-default-400">
                简化导入按 GOST 主备模式创建，不恢复原引擎、地址族或健康检查设置。多个目标地址用逗号分隔。
              </p>
            </ModalHeader>
            <ModalBody className="pb-6">
              <div className="space-y-4">
                {/* 隧道选择 */}
                <div>
                  <Select
                    label="选择导入隧道"
                    isDisabled={importLoading}
                    placeholder="请选择要导入的隧道"
                    selectedKeys={selectedTunnelForImport ? [selectedTunnelForImport.toString()] : []}
                    onSelectionChange={(keys) => {
                      const selectedKey = Array.from(keys)[0] as string;
                      setSelectedTunnelForImport(selectedKey ? parseInt(selectedKey) : null);
                    }}
                    variant="bordered"
                    isRequired
                  >
                    {tunnels.map((tunnel) => (
                      <SelectItem key={tunnel.id.toString()} textValue={tunnel.name}>
                        {tunnel.name}
                      </SelectItem>
                    ))}
                  </Select>
                </div>

                {/* 输入区域 */}
                <div>
                  <Textarea
                    label="导入数据"
                    isDisabled={importLoading}
                    placeholder="请输入要导入的转发数据，格式：目标地址|转发名称|入口端口"
                    value={importData}
                    onChange={(e) => setImportData(e.target.value)}
                    variant="flat"
                    minRows={8}
                    maxRows={12}
                    classNames={{
                      input: "font-mono text-sm"
                    }}
                  />

                
                </div>

                {/* 导入结果 */}
                {importResults.length > 0 && (
                  <div>
                    <div className="flex items-center justify-between mb-2">
                      <h3 className="text-base font-semibold">导入结果</h3>
                      <div className="flex items-center gap-2">
                        <span className="text-xs text-default-500">
                          成功：{importResults.filter(r => r.success).length} / 
                          待核实：{importResults.filter(r => r.pending).length} / 总计：{importResults.length}
                        </span>
                      </div>
                    </div>
                    
                    <div className="max-h-40 overflow-y-auto space-y-1" style={{
                      scrollbarWidth: 'thin',
                      scrollbarColor: 'rgb(156 163 175) transparent'
                    }}>
                      {importResults.map((result, index) => (
                        <div 
                          key={index} 
                          className={`p-2 rounded border ${
                            result.pending ? "bg-warning-50 border-warning-200" : result.success
                              ? 'bg-success-50 dark:bg-success-100/10 border-success-200 dark:border-success-300/20' 
                              : 'bg-danger-50 dark:bg-danger-100/10 border-danger-200 dark:border-danger-300/20'
                          }`}
                        >
                          <div className="flex items-center gap-2">
                            {result.pending ? <span className="text-warning-600">…</span> : result.success ? (
                              <svg className="w-3 h-3 text-success-600 flex-shrink-0" fill="currentColor" viewBox="0 0 20 20">
                                <path fillRule="evenodd" d="M16.707 5.293a1 1 0 010 1.414l-8 8a1 1 0 01-1.414 0l-4-4a1 1 0 011.414-1.414L8 12.586l7.293-7.293a1 1 0 011.414 0z" clipRule="evenodd" />
                              </svg>
                            ) : (
                              <svg className="w-3 h-3 text-danger-600 flex-shrink-0" fill="currentColor" viewBox="0 0 20 20">
                                <path fillRule="evenodd" d="M4.293 4.293a1 1 0 011.414 0L10 8.586l4.293-4.293a1 1 0 111.414 1.414L11.414 10l4.293 4.293a1 1 0 01-1.414 1.414L10 11.414l-4.293 4.293a1 1 0 01-1.414-1.414L8.586 10 4.293 5.707a1 1 0 010-1.414z" clipRule="evenodd" />
                              </svg>
                            )}
                            <div className="flex-1 min-w-0">
                              <div className="flex items-center gap-2 mb-0.5">
                                <span className={`text-xs font-medium ${
                                  result.pending ? 'text-warning-700 dark:text-amber-300' : result.success ? 'text-success-700 dark:text-emerald-300' : 'text-danger-700 dark:text-rose-300'
                                }`}>
                                  {result.pending ? '待核实' : result.success ? '成功' : '失败'}
                                </span>
                                <span className="text-xs text-default-500">|</span>
                                <code className="text-xs font-mono text-default-600 truncate">{result.line}</code>
                              </div>
                              <div className={`break-words text-xs ${
                                result.pending ? 'text-warning-600 dark:text-amber-300' : result.success ? 'text-success-600 dark:text-emerald-300' : 'text-danger-600 dark:text-rose-300'
                              }`}>
                                {result.message}
                              </div>
                            </div>
                          </div>
                        </div>
                      ))}
                    </div>
                  </div>
                )}
              </div>
            </ModalBody>
            <ModalFooter className="flex-wrap">
              <Button 
                variant="light" 
                onPress={() => setImportModalOpen(false)}
              >
                关闭
              </Button>
              {batch.retryCount > 0 && (
                <Button
                  variant="flat"
                  color="primary"
                  className="order-first w-full sm:order-none sm:w-auto"
                  isDisabled={importLoading || !batch.canRetry(importData, selectedTunnelForImport)}
                  onPress={() => executeImport(true)}
                >
                  仅重试已清理的失败行（{batch.retryCount}）
                </Button>
              )}
              <Button 
                color="warning" 
                onPress={() => executeImport()}
                isLoading={importLoading}
                isDisabled={importLoading || !importData.trim() || !selectedTunnelForImport}
              >
                {batch.any ? "继续原批次" : "开始导入"}
              </Button>
            </ModalFooter>
          </ModalContent>
        </Modal>

        {healthForward && (
          <TargetHealthDialog key={healthForward.id} forwardId={healthForward.id} name={healthForward.name}
            onClose={() => setHealthForward(null)} />
        )}

        {/* 诊断结果模态框 */}
        <Modal 
          isOpen={diagnosisModalOpen}
          onOpenChange={setDiagnosisModalOpen}
          
          size="2xl"
        scrollBehavior="outside"
        backdrop="blur"
        placement="center"
        >
          <ModalContent>
            {(onClose) => (
              <>
                <ModalHeader className="flex flex-col gap-1">
                  <h2 className="text-xl font-bold">转发诊断结果</h2>
                  {currentDiagnosisForward && (
                    <div className="flex items-center gap-2 min-w-0">
                      <span className="text-small text-default-500 truncate flex-1 min-w-0">{currentDiagnosisForward.name}</span>
                      <Chip 
                        color="primary"
                        variant="flat" 
                        size="sm"
                        className="flex-shrink-0"
                      >
                        {diagnosisResult?.tunnelType ?? "转发服务"}
                      </Chip>
                    </div>
                  )}
                </ModalHeader>
                <ModalBody>
                  {currentDiagnosisForward && (
                    <p className="text-small text-default-500">
                      {PROBE_MODE_LABELS[diagnosisResult?.probeMode ?? currentDiagnosisForward.probeMode ?? "tcp"]}
                    </p>
                  )}
                  {diagnosisLoading ? (
                    <div className="flex items-center justify-center py-16">
                      <div className="flex items-center gap-3">
                        <Spinner size="sm" />
                        <span className="text-default-600">正在诊断转发连接...</span>
                      </div>
                    </div>
                  ) : diagnosisResult ? (
                    <div className="space-y-4">
                      {diagnosisResult.warningMessage && (
                        <Alert
                          color="warning"
                          variant="flat"
                          title="诊断已超时中断"
                          description={diagnosisResult.warningMessage}
                        />
                      )}
                      {diagnosisResult.results.map((result, index) => {
                        const udpProbe = diagnosisResult.probeMode === "udp_stun" || diagnosisResult.probeMode === "udp_echo";
                        const quality = udpProbe ? null : getQualityDisplay(result.averageTime, result.packetLoss);
                        const host = result.targetIp ?? "-";
                        const address = result.targetPort == null ? host :
                          `${host.includes(":") ? `[${host}]` : host}:${result.targetPort}`;
                        const status = udpProbe
                          ? (result.success ? "收到回包" : "探测失败")
                          : (result.success ? "连接成功" : "连接失败");
                        
                        return (
                          <Card key={index} className={`shadow-sm border ${result.success ? 'border-success' : 'border-danger'}`}>
                            <CardHeader className="pb-2">
                              <div className="flex items-center justify-between w-full">
                                <div>
                                  <h3 className="text-lg font-semibold text-foreground">{result.description}</h3>
                                  <div className="flex items-center gap-2 mt-1">
                                    <span className="text-small text-default-500">节点: {result.nodeName}</span>
                                    <Chip 
                                      color={result.success ? 'success' : 'danger'} 
                                      variant="flat" 
                                      size="sm"
                                    >
                                      {status}
                                    </Chip>
                                  </div>
                                </div>
                              </div>
                            </CardHeader>
                            
                            <CardBody className="pt-0">
                              <div className="space-y-3">
                                {result.success && (udpProbe ? (
                                  <div className="flex items-baseline gap-2">
                                    <span className="text-2xl font-bold text-primary">{result.latencyMs?.toFixed(1)}</span>
                                    <span className="text-small text-default-500">ms RTT</span>
                                  </div>
                                ) : (
                                  <div className="grid grid-cols-3 gap-4">
                                    <div className="text-center">
                                      <div className="text-2xl font-bold text-primary">{result.averageTime?.toFixed(0)}</div>
                                      <div className="text-small text-default-500">平均延迟(ms)</div>
                                    </div>
                                    <div className="text-center">
                                      <div className="text-2xl font-bold text-warning">{result.packetLoss?.toFixed(1)}</div>
                                      <div className="text-small text-default-500">丢包率(%)</div>
                                    </div>
                                    <div className="text-center">
                                      {quality && (
                                        <>
                                          <Chip color={quality.color as any} variant="flat" size="lg">
                                            {quality.text}
                                          </Chip>
                                          <div className="text-small text-default-500 mt-1">连接质量</div>
                                        </>
                                      )}
                                    </div>
                                  </div>
                                ))}
                                <div className="text-small text-default-500 flex items-center gap-1">
                                  <span className="flex-shrink-0">{udpProbe ? "探测地址" : "目标地址"}</span>
                                  <code className="font-mono truncate min-w-0" title={address}>{address}</code>
                                </div>
                                {!result.success && (
                                  <Alert
                                    color="danger"
                                    variant="flat"
                                    title="错误详情"
                                    description={result.message}
                                  />
                                )}
                              </div>
                            </CardBody>
                          </Card>
                        );
                      })}
                    </div>
                  ) : (
                    <div className="text-center py-16">
                      <div className="w-16 h-16 bg-default-100 rounded-full flex items-center justify-center mx-auto mb-4">
                        <svg className="w-8 h-8 text-default-400" fill="none" stroke="currentColor" viewBox="0 0 24 24">
                          <path strokeLinecap="round" strokeLinejoin="round" strokeWidth={1.5} d="M9.75 9.75l4.5 4.5m0-4.5l-4.5 4.5M21 12a9 9 0 11-18 0 9 9 0 0118 0z" />
                        </svg>
                      </div>
                      <h3 className="text-lg font-semibold text-foreground">暂无诊断数据</h3>
                    </div>
                  )}
                </ModalBody>
                <ModalFooter>
                  <Button variant="light" onPress={onClose}>
                    关闭
                  </Button>
                  {currentDiagnosisForward && (
                    <Button 
                      color="primary" 
                      onPress={() => handleDiagnose(currentDiagnosisForward)}
                      isLoading={diagnosisLoading}
                    >
                      重新诊断
                    </Button>
                  )}
                </ModalFooter>
              </>
            )}
          </ModalContent>
        </Modal>
        <EngineOperationModal
          isOpen={!!engineForward}
          domainOwner={engineForward && engineForward.status === 1 && (
            engineForward.nftTargetFamily || nftTargetOptions(engineForward.remoteAddr).domain ||
            (engineForward.targetHealth?.enabled && engineForward.targetHealth.udpMode === "echo" &&
              Object.values(engineForward.targetHealth.udpTargets ?? {}).some(target => nftTargetOptions(target).domain))
          ) ? { kind: "forward", id: engineForward.id } : undefined}
          runtime={engineForward?.runtime}
          ruleName={engineForward?.name}
          switchTask={engineForward?.switchTask}
          operationId={engineForward?.engineOperationId}
          desiredEngine={engineForward?.forwardEngine || engineForward?.effectiveEngine}
          effectiveEngine={engineForward?.effectiveEngine}
          onClose={() => setEngineForwardId(null)}
          onCompleted={() => loadData(false)}
        />
      </div>
    
  );
}
