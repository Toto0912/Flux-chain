import { writeClipboard } from '@/utils/clipboard';
import { formatBytes } from '@/utils/fields';
import { useState, useEffect, useRef } from "react";
import { Card, CardBody, CardHeader } from "@heroui/card";
import { Button } from "@heroui/button";
import { Input } from "@heroui/input";
import { Textarea } from "@heroui/input";
import { Modal, ModalContent, ModalHeader, ModalBody, ModalFooter } from "@heroui/modal";
import { Chip } from "@heroui/chip";
import { Switch } from "@heroui/switch";
import { Spinner } from "@heroui/spinner";
import { Alert } from "@heroui/alert";
import { Progress } from "@heroui/progress";
import toast from 'react-hot-toast';
import axios from 'axios';
import { PRODUCT_URL, PRODUCT_VERSION } from '@/config/product';


import { 
  createNode, 
  getNodeList, 
  updateNode, 
  deleteNode,
  getNodeInstallCommands,
  verifyNodeNft,
  getNodeNftImpact
} from "@/api";

interface NftLiveCapability {
  localAddresses?: string[];
  state: string;
  fresh: boolean;
  activeVerified: boolean;
  ipv4Ready: boolean;
  ipv6Ready: boolean;
  numgenInc?: boolean;
  numgenRandom?: boolean;
  flowtableRisk?: boolean;
  protocolBlockIPv4?: boolean;
  protocolBlockIPv6?: boolean;
  protocolReason?: string;
  protocolState?: { status?: string; mask?: number; verifiedFamilies?: number[] };
  reasons?: string[];
}

interface Node {
  id: number;
  name: string;
  ip: string;
  serverIp: string;
  portSta: number;
  portEnd: number;
  version?: string;
  http?: number; // 0 关 1 开
  tls?: number;  // 0 关 1 开
  socks?: number; // 0 关 1 开
  nftEnabled?: boolean;
  nftLocalIp?: string;
  nftExitIp?: string;
  nftAdminState?: string;
  nftLiveCapability?: NftLiveCapability;
  nftActiveCount?: number;
  protocolPending?: boolean;
  status: number; // 1: 在线, 0: 离线
  connectionStatus: 'online' | 'offline';
  systemInfo?: {
    cpuUsage: number;
    withheldInput: number;
    withheldOutput: number;
    memoryUsage: number;
    uploadTraffic: number;
    downloadTraffic: number;
    uploadSpeed: number;
    downloadSpeed: number;
    uptime: number;
  } | null;
  copyLoading?: boolean;
}

interface NodeForm {
  id: number | null;
  name: string;
  ipString: string;
  serverIp: string;
  portSta: number;
  portEnd: number;
  http: number; // 0 关 1 开
  tls: number;  // 0 关 1 开
  socks: number; // 0 关 1 开
  nftEnabled: boolean;
  nftLocalIp: string;
  nftExitIp: string;
}

const chainAddressFields = [
  {
    field: 'nftLocalIp', id: 'nft-local-ip', label: '转发链本机 IP', fallback: '自动匹配',
    help: '用于接收转发流量。公网 IP 映射到内网时，选择对应的内网 IP。修改前请暂停相关 nftables 转发链。',
  },
  {
    field: 'nftExitIp', id: 'nft-exit-ip', label: '转发链出口源 IP', fallback: '跟随转发链本机 IP',
    help: '仅最后一跳使用。双 IP 节点可指定出站地址。修改前请暂停所有以此节点为出口的 nftables 转发链。',
  },
] as const;

const capabilityLabel = (cap?: NftLiveCapability) => {
  if (!cap?.fresh) return '待复检';
  if (cap.state === 'UNAVAILABLE') return '不可用';
  if (!cap.activeVerified) return '待复检';
  return cap.state === 'READY' && !(cap.ipv4Ready || cap.ipv6Ready) ? '不可用' : cap.state;
};

const adminLabel = (node: Node) => {
  if (node.nftAdminState === 'DRAINING' || node.nftAdminState === 'BLOCKED') return node.nftAdminState;
  return capabilityLabel(node.nftLiveCapability);
};

export default function NodePage() {
  const [nodeList, setNodeList] = useState<Node[]>([]);
  const [loading, setLoading] = useState(false);
  const [dialogVisible, setDialogVisible] = useState(false);
  const [dialogTitle, setDialogTitle] = useState('');
  const [isEdit, setIsEdit] = useState(false);
  const [submitLoading, setSubmitLoading] = useState(false);
  const [deleteModalOpen, setDeleteModalOpen] = useState(false);
  const [deleteLoading, setDeleteLoading] = useState(false);
  const [nodeToDelete, setNodeToDelete] = useState<Node | null>(null);
  const [editingNode, setEditingNode] = useState<Node | null>(null);
  const currentNode = isEdit ? nodeList.find(node => node.id === editingNode?.id) : undefined;
  const knownFlags = !!currentNode && [currentNode.http, currentNode.tls, currentNode.socks]
    .every(flag => flag === 0 || flag === 1);
  const protocolDisabledReason = currentNode?.connectionStatus !== 'online'
    ? '节点未在线，等待节点上线后再设置'
    : !knownFlags ? '协议设置不完整，请刷新节点列表'
    : currentNode.nftAdminState === 'DRAINING' ? '迁回完成后可修改协议设置' : '';
  const protocolDisabled = !!protocolDisabledReason;
  const protocolCap = currentNode?.nftLiveCapability;
  const capability = capabilityLabel(protocolCap);
  const [verifyingNft, setVerifyingNft] = useState(false);
  const [nftImpact, setNftImpact] = useState<{ chainCount: number; forwardCount: number; pausedForwardCount: number } | null>(null);
  const [previewing, setPreviewing] = useState(false);
  const editorVersion = useRef(0);
  const resetNftRequests = () => {
    editorVersion.current++;
    setVerifyingNft(false);
    setPreviewing(false);
    setNftImpact(null);
    setSubmitLoading(false);
  };
  const closeEditor = () => {
    resetNftRequests();
    setDialogVisible(false);
  };
  const [form, setForm] = useState<NodeForm>({
    id: null,
    name: '',
    ipString: '',
    serverIp: '',
    nftLocalIp: '',
    nftExitIp: '',
    portSta: 1000,
    portEnd: 65535,
    http: 0,
    tls: 0,
    socks: 0,
    nftEnabled: false
  });
  const [errors, setErrors] = useState<Record<string, string>>({});
  
  // 安装命令相关状态
  const [installCommandModal, setInstallCommandModal] = useState(false);
  const [installCommand, setInstallCommand] = useState('');
  const [offlineInstallCommand, setOfflineInstallCommand] = useState('');
  const [currentNodeName, setCurrentNodeName] = useState('');
  const releaseDownloadUrl = `${PRODUCT_URL}/releases/download/v${PRODUCT_VERSION}`;
  
  const websocketRef = useRef<WebSocket | null>(null);
  const reconnectTimerRef = useRef<NodeJS.Timeout | null>(null);
  const reconnectAttemptsRef = useRef(0);
  const duringLoad = useRef<Map<string, any[]> | null>(null);
  const maxReconnectAttempts = 5;

  useEffect(() => {
    loadNodes();
    initWebSocket();
    
    return () => {
      duringLoad.current = null;
      closeWebSocket();
    };
  }, []);

  // 加载节点列表
  const loadNodes = async (silent = false) => {
    const pending = new Map<string, any[]>();
    duringLoad.current = pending;
    if (!silent) setLoading(true);
    try {
      const res = await getNodeList();
      if (duringLoad.current !== pending) return;
      if (res.code === 0) {
        setNodeList(prev => res.data.map((node: any) => ({
          ...node,
          connectionStatus: node.status === 1 ? 'online' : 'offline',
          systemInfo: node.status === 1 ? prev.find(old => old.id === node.id)?.systemInfo ?? null : null,
          copyLoading: false
        })));
        duringLoad.current = null;
        pending.forEach(events => events.forEach(handleWebSocketMessage));
      } else {
        toast.error(res.msg || '加载节点列表失败');
      }
    } catch (error) {
      toast.error('网络错误，请重试');
    } finally {
      if (duringLoad.current === pending) duringLoad.current = null;
      if (!silent) setLoading(false);
    }
  };

  // 初始化WebSocket连接
  const initWebSocket = () => {
    if (websocketRef.current && 
        (websocketRef.current.readyState === WebSocket.OPEN || 
         websocketRef.current.readyState === WebSocket.CONNECTING)) {
      return;
    }
    
    if (websocketRef.current) {
      closeWebSocket();
    }
    
    // 构建WebSocket URL，使用axios的baseURL
    const baseUrl = axios.defaults.baseURL || (import.meta.env.VITE_API_BASE ? `${import.meta.env.VITE_API_BASE}/api/v1/` : '/api/v1/');
    const wsUrl = new URL(baseUrl, window.location.href);
    wsUrl.protocol = wsUrl.protocol === 'https:' ? 'wss:' : 'ws:';
    wsUrl.pathname = wsUrl.pathname.replace(/\/api\/v1\/?$/, '') + '/system-info';
    wsUrl.search = new URLSearchParams({ type: '0', secret: localStorage.getItem('token') || '' }).toString();
    
    try {
      websocketRef.current = new WebSocket(wsUrl);
      
      websocketRef.current.onopen = () => {
        reconnectAttemptsRef.current = 0;
      };
      
      websocketRef.current.onmessage = (event) => {
        try {
          const data = JSON.parse(event.data);
          handleWebSocketMessage(data);
        } catch (error) {
          // 解析失败时不输出错误信息
        }
      };
      
      websocketRef.current.onerror = () => {
        // WebSocket错误时不输出错误信息
      };
      
      websocketRef.current.onclose = () => {
        websocketRef.current = null;
        attemptReconnect();
      };
    } catch (error) {
      attemptReconnect();
    }
  };

  // 处理WebSocket消息
  const handleWebSocketMessage = (data: any) => {
    const { id, type, data: messageData } = data;
    
    if (type !== 'status' && type !== 'info') return;
    let systemInfo: any;
    if (type === 'info') {
      try { systemInfo = typeof messageData === 'string' ? JSON.parse(messageData) : messageData; }
      catch { return; }
      if (!['cpu_usage', 'memory_usage', 'bytes_transmitted', 'bytes_received', 'uptime'].every(
        key => typeof systemInfo?.[key] === 'number' && Number.isFinite(systemInfo[key]) && systemInfo[key] >= 0
      )) return;
    } else if (messageData !== 0 && messageData !== 1) return;
    if (duringLoad.current) {
      const recent = duringLoad.current.get(String(id)) || [];
      if (type === 'status' && messageData === 0) recent.length = 0;
      recent.push(data);
      duringLoad.current.set(String(id), recent.slice(-2));
    }
    if (type === 'status') {
      setNodeList(prev => prev.map(node => {
        if (node.id == id) {
          return {
            ...node,
            connectionStatus: messageData === 1 ? 'online' : 'offline',
            systemInfo: messageData === 0 ? null : node.systemInfo
          };
        }
        return node;
      }));
    } else if (type === 'info') {
      setNodeList(prev => prev.map(node => {
        if (node.id == id) {
          try {
            const currentUpload = parseInt(systemInfo.bytes_transmitted) || 0;
            const currentDownload = parseInt(systemInfo.bytes_received) || 0;
            const currentUptime = parseInt(systemInfo.uptime) || 0;
            
            let uploadSpeed = 0;
            let downloadSpeed = 0;
            
            if (node.systemInfo && node.systemInfo.uptime) {
              const timeDiff = currentUptime - node.systemInfo.uptime;
              
              if (timeDiff > 0 && timeDiff <= 10) {
                const lastUpload = node.systemInfo.uploadTraffic || 0;
                const lastDownload = node.systemInfo.downloadTraffic || 0;
                
                const uploadDiff = currentUpload - lastUpload;
                const downloadDiff = currentDownload - lastDownload;
                
                const uploadReset = currentUpload < lastUpload;
                const downloadReset = currentDownload < lastDownload;
                
                if (!uploadReset && uploadDiff >= 0) {
                  uploadSpeed = uploadDiff / timeDiff;
                }
                
                if (!downloadReset && downloadDiff >= 0) {
                  downloadSpeed = downloadDiff / timeDiff;
                }
              }
            }
            
            return {
              ...node,
              connectionStatus: 'online',
              systemInfo: {
                withheldInput: Number(systemInfo.withheld_input) || 0,
                withheldOutput: Number(systemInfo.withheld_output) || 0,
                cpuUsage: parseFloat(systemInfo.cpu_usage) || 0,
                memoryUsage: parseFloat(systemInfo.memory_usage) || 0,
                uploadTraffic: currentUpload,
                downloadTraffic: currentDownload,
                uploadSpeed: uploadSpeed,
                downloadSpeed: downloadSpeed,
                uptime: currentUptime
              }
            };
          } catch (error) {
            return node;
          }
        }
        return node;
      }));
    }
  };

  // 尝试重新连接
  const attemptReconnect = () => {
    if (reconnectTimerRef.current) return;
    if (reconnectAttemptsRef.current < maxReconnectAttempts) {
      reconnectAttemptsRef.current++;
      
      reconnectTimerRef.current = setTimeout(() => {
        reconnectTimerRef.current = null;
        initWebSocket();
      }, 3000 * reconnectAttemptsRef.current);
    }
  };

  // 关闭WebSocket连接
  const closeWebSocket = () => {
    if (reconnectTimerRef.current) {
      clearTimeout(reconnectTimerRef.current);
      reconnectTimerRef.current = null;
    }
    
    reconnectAttemptsRef.current = 0;
    
    if (websocketRef.current) {
      websocketRef.current.onopen = null;
      websocketRef.current.onmessage = null;
      websocketRef.current.onerror = null;
      websocketRef.current.onclose = null;
      
      if (websocketRef.current.readyState === WebSocket.OPEN || 
          websocketRef.current.readyState === WebSocket.CONNECTING) {
        websocketRef.current.close();
      }
      
      websocketRef.current = null;
    }
    
    duringLoad.current = null;
  };

  const formatSpeed = (value: number) => formatBytes(value, true);

  // 格式化开机时间
  const formatUptime = (seconds: number): string => {
    if (seconds === 0) return '-';
    
    const days = Math.floor(seconds / 86400);
    const hours = Math.floor((seconds % 86400) / 3600);
    const minutes = Math.floor((seconds % 3600) / 60);
    
    if (days > 0) {
      return `${days}天${hours}小时`;
    } else if (hours > 0) {
      return `${hours}小时${minutes}分钟`;
    } else {
      return `${minutes}分钟`;
    }
  };

  // 格式化流量
  const formatTraffic = (value: number) => formatBytes(value);

  // 获取进度条颜色
  const getProgressColor = (value: number, offline = false): "default" | "primary" | "secondary" | "success" | "warning" | "danger" => {
    if (offline) return "default";
    if (value <= 50) return "success";
    if (value <= 80) return "warning";
    return "danger";
  };

  // 验证IP地址格式
  const validateIp = (ip: string): boolean => {
    if (!ip || !ip.trim()) return false;
    
    const trimmedIp = ip.trim();
    
    // IPv4格式验证
    const ipv4Regex = /^(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)$/;
    
    // IPv6格式验证
    const ipv6Regex = /^(([0-9a-fA-F]{1,4}:){7,7}[0-9a-fA-F]{1,4}|([0-9a-fA-F]{1,4}:){1,7}:|([0-9a-fA-F]{1,4}:){1,6}:[0-9a-fA-F]{1,4}|([0-9a-fA-F]{1,4}:){1,5}(:[0-9a-fA-F]{1,4}){1,2}|([0-9a-fA-F]{1,4}:){1,4}(:[0-9a-fA-F]{1,4}){1,3}|([0-9a-fA-F]{1,4}:){1,3}(:[0-9a-fA-F]{1,4}){1,4}|([0-9a-fA-F]{1,4}:){1,2}(:[0-9a-fA-F]{1,4}){1,5}|[0-9a-fA-F]{1,4}:((:[0-9a-fA-F]{1,4}){1,6})|:((:[0-9a-fA-F]{1,4}){1,7}|:)|fe80:(:[0-9a-fA-F]{0,4}){0,4}%[0-9a-zA-Z]{1,}|::(ffff(:0{1,4}){0,1}:){0,1}((25[0-5]|(2[0-4]|1{0,1}[0-9]){0,1}[0-9])\.){3,3}(25[0-5]|(2[0-4]|1{0,1}[0-9]){0,1}[0-9])|([0-9a-fA-F]{1,4}:){1,4}:((25[0-5]|(2[0-4]|1{0,1}[0-9]){0,1}[0-9])\.){3,3}(25[0-5]|(2[0-4]|1{0,1}[0-9]){0,1}[0-9]))$/;
    
    if (ipv4Regex.test(trimmedIp) || ipv6Regex.test(trimmedIp) || trimmedIp === 'localhost') {
      return true;
    }
    
    // 验证域名格式
    if (/^\d+$/.test(trimmedIp)) return false;
    
    const domainRegex = /^[a-zA-Z0-9]([a-zA-Z0-9\-]{0,61}[a-zA-Z0-9])?(\.[a-zA-Z0-9]([a-zA-Z0-9\-]{0,61}[a-zA-Z0-9])?)+$/;
    const singleLabelDomain = /^[a-zA-Z][a-zA-Z0-9\-]{0,62}$/;
    
    return domainRegex.test(trimmedIp) || singleLabelDomain.test(trimmedIp);
  };

  // 表单验证
  const validateForm = (): boolean => {
    const newErrors: Record<string, string> = {};
    
    if (!form.name.trim()) {
      newErrors.name = '请输入节点名称';
    } else if (form.name.trim().length < 2) {
      newErrors.name = '节点名称长度至少2位';
    } else if (form.name.trim().length > 50) {
      newErrors.name = '节点名称长度不能超过50位';
    }
    
    if (!form.ipString.trim()) {
      newErrors.ipString = '请输入入口IP地址';
    } else {
      const ips = form.ipString.split('\n').map(ip => ip.trim()).filter(ip => ip);
      if (ips.length === 0) {
        newErrors.ipString = '请输入至少一个有效IP地址';
      } else {
        for (let i = 0; i < ips.length; i++) {
          if (!validateIp(ips[i])) {
            newErrors.ipString = `第${i + 1}行IP地址格式错误: ${ips[i]}`;
            break;
          }
        }
      }
    }
    
    if (!form.serverIp.trim()) {
      newErrors.serverIp = '请输入服务器IP地址';
    } else if (!validateIp(form.serverIp.trim())) {
      newErrors.serverIp = '请输入有效的IPv4、IPv6地址或域名';
    }
    
    if (!form.portSta || form.portSta < 1 || form.portSta > 65535) {
      newErrors.portSta = '端口范围必须在1-65535之间';
    }
    
    if (!form.portEnd || form.portEnd < 1 || form.portEnd > 65535) {
      newErrors.portEnd = '端口范围必须在1-65535之间';
    } else if (form.portEnd < form.portSta) {
      newErrors.portEnd = '结束端口不能小于起始端口';
    }
    
    setErrors(newErrors);
    return Object.keys(newErrors).length === 0;
  };

  const chainAddresses = Array.from(new Set(protocolCap?.localAddresses))
    .filter(ip => ip.includes(':') === form.serverIp.includes(':'));

  // 新增节点
  const handleAdd = () => {
    setDialogTitle('新增节点');
    setIsEdit(false);
    setDialogVisible(true);
    resetNftRequests();
    resetForm();
  };

  // 编辑节点
  const handleEdit = (node: Node) => {
    resetNftRequests();
    setDialogTitle('编辑节点');
    setIsEdit(true);
    setForm({
      id: node.id,
      name: node.name,
      ipString: node.ip ? node.ip.split(',').map(ip => ip.trim()).join('\n') : '',
      serverIp: node.serverIp || '',
      nftLocalIp: node.nftLocalIp || '',
      nftExitIp: node.nftExitIp || '',
      portSta: node.portSta,
      portEnd: node.portEnd,
      http: node.http === 1 ? 1 : 0,
      tls: node.tls === 1 ? 1 : 0,
      socks: node.socks === 1 ? 1 : 0,
      nftEnabled: Boolean(node.nftEnabled)
    });
    setEditingNode(node);
    setDialogVisible(true);
  };

  // 删除节点
  const handleDelete = (node: Node) => {
    setNodeToDelete(node);
    setDeleteModalOpen(true);
  };

  const confirmDelete = async () => {
    if (!nodeToDelete) return;
    
    setDeleteLoading(true);
    try {
      const res = await deleteNode(nodeToDelete.id);
      if (res.code === 0) {
        toast.success('删除成功');
        setNodeList(prev => prev.filter(n => n.id !== nodeToDelete.id));
        setDeleteModalOpen(false);
        setNodeToDelete(null);
      } else {
        toast.error(res.msg || '删除失败');
      }
    } catch (error) {
      toast.error('网络错误，请重试');
    } finally {
      setDeleteLoading(false);
    }
  };

  // 展示在线和离线两种安装方式。
  const handleShowInstallCommands = async (node: Node) => {
    setNodeList(prev => prev.map(n => 
      n.id === node.id ? { ...n, copyLoading: true } : n
    ));
    
    try {
      const res = await getNodeInstallCommands(node.id);
      if (res.code === 0 && typeof res.data?.online === 'string' && typeof res.data?.offline === 'string') {
        setInstallCommand(res.data.online);
        setOfflineInstallCommand(res.data.offline);
        setCurrentNodeName(node.name);
        setInstallCommandModal(true);
      } else {
        toast.error(res.code === 0 ? '安装命令不可用，请刷新后重试' : res.msg || '获取安装命令失败');
      }
    } catch (error) {
      toast.error('获取安装命令失败');
    } finally {
      setNodeList(prev => prev.map(n => 
        n.id === node.id ? { ...n, copyLoading: false } : n
      ));
    }
  };

  // 手动复制安装命令
  const handleManualCopy = async (command: string, label: string) => {
    try {
      await writeClipboard(command);
      toast.success(`${label}已复制到剪贴板`);
    } catch (error) {
      toast.error('复制失败，请手动选择文本复制');
    }
  };

  // 提交表单
  const handleSubmit = async () => {
    if (submitLoading || previewing || !validateForm()) return;
    const version = editorVersion.current;
    
    setSubmitLoading(true);
    
    try {
      const ipString = form.ipString
        .split('\n')
        .map(ip => ip.trim())
        .filter(ip => ip)
        .join(',');
        
      const { http, tls, socks, nftLocalIp, nftExitIp, ipString: _ipString, ...rest } = form;
      const changingFlags = !!editingNode && (http !== editingNode.http || tls !== editingNode.tls || socks !== editingNode.socks);
      if (isEdit && changingFlags && protocolDisabled && knownFlags) {
        toast.error(protocolDisabledReason);
        return;
      }
      const changingAuthorization = form.nftEnabled !== !!editingNode?.nftEnabled;
      const sendFlags = isEdit && !protocolDisabled && (changingFlags || (!changingAuthorization && currentNode?.protocolPending));
      const submitData = {
        ...rest, ip: ipString,
        ...(nftLocalIp !== (editingNode?.nftLocalIp || '') ? { nftLocalIp } : {}),
        ...(nftExitIp !== (editingNode?.nftExitIp || '') ? { nftExitIp } : {}),
        ...(sendFlags ? { http, tls, socks } : {}),
      };

      const apiCall = isEdit ? updateNode : createNode;
      const data = isEdit ? submitData : { 
        name: form.name, 
        ip: ipString,
        serverIp: form.serverIp,
        portSta: form.portSta,
        portEnd: form.portEnd,
        http: form.http,
        tls: form.tls,
        socks: form.socks
      };
      
      const res = await apiCall(data);
      if (version !== editorVersion.current) {
        void loadNodes();
        return;
      }
      if (res.code === 0 || res.code === 202) {
        if (res.code === 202) toast(res.msg || '已受理，等待节点确认');
        else toast.success(isEdit ? '更新成功' : '创建成功');
        closeEditor();
        void loadNodes();
      } else {
        toast.error(sendFlags && res.transportError ? '未收到保存结果，请核对节点协议设置' : res.msg || (isEdit ? '更新失败' : '创建失败'));
        if (sendFlags) closeEditor();
        if (isEdit) {
          void loadNodes(true);
          if (!sendFlags && form.id && !form.nftEnabled) {
            const refreshed = await getNodeNftImpact(form.id);
            if (version === editorVersion.current) setNftImpact(refreshed.code === 0 ? refreshed.data : null);
          }
        }
      }
    } catch {
      if (version === editorVersion.current) {
        toast.error('未收到保存结果，请刷新后核对');
        if (isEdit) { closeEditor(); void loadNodes(); }
      }
    } finally {
      if (version === editorVersion.current) setSubmitLoading(false);
    }
  };

  // 重置表单
  const handleVerifyNft = async (nodeId: number) => {
    const version = editorVersion.current;
    setVerifyingNft(true);
    try {
      const res = await verifyNodeNft(nodeId);
      if (version !== editorVersion.current) return;
      if (res.code === 0 && res.data) {
        toast.success('受控环境检测完成');
        setEditingNode((prev) => (prev?.id === nodeId ? { ...prev, nftLiveCapability: res.data } : prev));
        await loadNodes(true);
      } else {
        toast.error(res.msg || '受控环境检测失败');
      }
    } catch {
      if (version === editorVersion.current) toast.error('网络错误，检测失败');
    } finally {
      if (version === editorVersion.current) setVerifyingNft(false);
    }
  };

  const handlePreviewNftDisable = async (nodeId: number) => {
    const version = editorVersion.current;
    setPreviewing(true);
    try {
      const res = await getNodeNftImpact(nodeId);
      if (version !== editorVersion.current) return;
      if (res.code === 0 && res.data) {
        setNftImpact(res.data);
        setForm(prev => prev.id === nodeId ? { ...prev, nftEnabled: false } : prev);
      } else {
        toast.error(res.msg || '未能获取影响范围，请重试');
      }
    } catch {
      if (version === editorVersion.current) toast.error('未能获取影响范围，请重试');
    } finally {
      if (version === editorVersion.current) setPreviewing(false);
    }
  };

  const resetForm = () => {
    setForm({
      id: null,
      name: '',
      ipString: '',
      serverIp: '',
      nftLocalIp: '',
      nftExitIp: '',
      portSta: 1000,
      portEnd: 65535,
      http: 0,
      tls: 0,
      socks: 0,
      nftEnabled: false
    });
    setEditingNode(null);
    setNftImpact(null);
    setErrors({});
  };

  return (
    
      <div className="px-3 lg:px-6 py-8">
        {/* 页面头部 */}
        <div className="flex items-center justify-between mb-6">
        <div className="flex-1">
        </div>

        <Button
              size="sm"
              variant="flat"
              color="primary"
              onPress={handleAdd}
             
            >
              新增
            </Button>
     
        </div>

        {/* 节点列表 */}
        {loading ? (
          <div className="flex items-center justify-center h-64">
            <div className="flex items-center gap-3">
              <Spinner size="sm" />
              <span className="text-default-600">正在加载...</span>
            </div>
          </div>
        ) : nodeList.length === 0 ? (
          <Card className="shadow-sm border border-gray-200 dark:border-gray-700">
            <CardBody className="text-center py-16">
              <div className="flex flex-col items-center gap-4">
                <div className="w-16 h-16 bg-default-100 rounded-full flex items-center justify-center">
                  <svg className="w-8 h-8 text-default-400" fill="none" stroke="currentColor" viewBox="0 0 24 24">
                    <path strokeLinecap="round" strokeLinejoin="round" strokeWidth={1.5} d="M5 12h14M5 12l4-4m-4 4l4 4" />
                  </svg>
                </div>
                <div>
                  <h3 className="text-lg font-semibold text-foreground">暂无节点配置</h3>
                  <p className="text-default-500 text-sm mt-1">还没有创建任何节点配置，点击上方按钮开始创建</p>
                </div>
              </div>
            </CardBody>
          </Card>
        ) : (
          <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 xl:grid-cols-4 2xl:grid-cols-5 gap-4">
            {nodeList.map((node) => (
              <Card 
                key={node.id} 
                className="shadow-sm border border-divider hover:shadow-md transition-shadow duration-200"
              >
                <CardHeader className="pb-2">
                  <div className="flex justify-between items-start w-full">
                    <div className="flex-1 min-w-0">
                      <h3 className="font-semibold text-foreground truncate text-sm">{node.name}</h3>
                      <p className="text-xs text-default-500 truncate">{node.serverIp}</p>
                    </div>
                    <div className="flex items-center gap-1.5 ml-2 flex-wrap justify-end">
                {(node.nftEnabled || node.nftAdminState === 'DRAINING') && (
                        <Chip
                          color={
                            adminLabel(node) === 'READY' ? 'primary'
                          : ['DRAINING', 'LIMITED', '待复检'].includes(adminLabel(node)) ? 'warning'
                            : ['BLOCKED', '不可用'].includes(adminLabel(node)) ? 'danger' : 'default'
                      }
                      variant="flat"
                          size="sm"
                          className="text-xs"
                        >
                          nft {adminLabel(node)}
                          {node.nftActiveCount ? ` · ${node.nftActiveCount}` : ''}
                        </Chip>
                      )}
                      <Chip 
                        color={node.connectionStatus === 'online' ? 'success' : 'danger'} 
                        variant="flat" 
                        size="sm"
                        className="text-xs"
                      >
                        {node.connectionStatus === 'online' ? '在线' : '离线'}
                      </Chip>
                      {node.protocolPending && node.connectionStatus === 'online' &&
                        <Chip size="sm" variant="flat" color="warning">协议待核对</Chip>}
                    </div>
                  </div>
                </CardHeader>

                <CardBody className="pt-0 pb-3">
                  {/* 基础信息 */}
                  <div className="space-y-2 mb-4">
                    <div className="flex justify-between items-center text-sm min-w-0">
                      <span className="text-default-600 flex-shrink-0">入口IP</span>
                      <div className="text-right text-xs min-w-0 flex-1 ml-2">
                        {node.ip ? (
                          node.ip.split(',').length > 1 ? (
                            <span className="font-mono truncate block" title={node.ip.split(',')[0].trim()}>
                              {node.ip.split(',')[0].trim()} +{node.ip.split(',').length - 1}个
                            </span>
                          ) : (
                            <span className="font-mono truncate block" title={node.ip.trim()}>
                              {node.ip.trim()}
                            </span>
                          )
                        ) : '-'}
                      </div>
                    </div>
                    <div className="flex justify-between text-sm">
                      <span className="text-default-600">端口</span>
                      <span className="text-xs">{node.portSta}-{node.portEnd}</span>
                    </div>
                    <div className="flex justify-between text-sm">
                      <span className="text-default-600">版本</span>
                      <span className="text-xs">{node.version || '未知'}</span>
                    </div>
                    <div className="flex justify-between text-sm">
                      <span className="text-default-600">开机时间</span>
                      <span className="text-xs">
                        {node.connectionStatus === 'online' && node.systemInfo 
                          ? formatUptime(node.systemInfo.uptime)
                          : '-'
                        }
                      </span>
                    </div>
                  </div>

                  {node.systemInfo && (node.systemInfo.withheldInput > 0 || node.systemInfo.withheldOutput > 0) &&
                    <p className="text-sm text-warning">本次节点运行待核账 · 入 {formatTraffic(node.systemInfo.withheldInput)} / 出 {formatTraffic(node.systemInfo.withheldOutput)}</p>}
                  {/* 系统监控 */}
                  <div className="space-y-3 mb-4">
                    <div className="grid grid-cols-2 gap-3">
                      <div>
                        <div className="flex justify-between text-xs mb-1">
                          <span>CPU</span>
                          <span className="font-mono">
                            {node.connectionStatus === 'online' && node.systemInfo 
                              ? `${node.systemInfo.cpuUsage.toFixed(1)}%` 
                              : '-'
                            }
                          </span>
                        </div>
                        <Progress
                          value={node.connectionStatus === 'online' && node.systemInfo ? node.systemInfo.cpuUsage : 0}
                          color={getProgressColor(
                            node.connectionStatus === 'online' && node.systemInfo ? node.systemInfo.cpuUsage : 0,
                            node.connectionStatus !== 'online'
                          )}
                          size="sm"
                          aria-label="CPU使用率"
                        />
                      </div>
                      <div>
                        <div className="flex justify-between text-xs mb-1">
                          <span>内存</span>
                          <span className="font-mono">
                            {node.connectionStatus === 'online' && node.systemInfo 
                              ? `${node.systemInfo.memoryUsage.toFixed(1)}%` 
                              : '-'
                            }
                          </span>
                        </div>
                        <Progress
                          value={node.connectionStatus === 'online' && node.systemInfo ? node.systemInfo.memoryUsage : 0}
                          color={getProgressColor(
                            node.connectionStatus === 'online' && node.systemInfo ? node.systemInfo.memoryUsage : 0,
                            node.connectionStatus !== 'online'
                          )}
                          size="sm"
                          aria-label="内存使用率"
                        />
                      </div>
                    </div>

                    <div className="grid grid-cols-2 gap-2 text-xs">
                      <div className="text-center p-2 bg-default-50 dark:bg-default-100 rounded">
                        <div className="text-default-600 mb-0.5">上传</div>
                        <div className="font-mono">
                          {node.connectionStatus === 'online' && node.systemInfo 
                            ? formatSpeed(node.systemInfo.uploadSpeed) 
                            : '-'
                          }
                        </div>
                      </div>
                      <div className="text-center p-2 bg-default-50 dark:bg-default-100 rounded">
                        <div className="text-default-600 mb-0.5">下载</div>
                        <div className="font-mono">
                          {node.connectionStatus === 'online' && node.systemInfo 
                            ? formatSpeed(node.systemInfo.downloadSpeed) 
                            : '-'
                          }
                        </div>
                      </div>
                    </div>

                    {/* 流量统计 */}
                    <div className="grid grid-cols-2 gap-2 text-xs">
                      <div className="text-center p-2 bg-primary-50 dark:bg-primary-100/20 rounded border border-primary-200 dark:border-primary-300/20">
                        <div className="text-primary-600 dark:text-primary-400 mb-0.5">↑ 上行流量</div>
                        <div className="font-mono text-primary-700 dark:text-primary-300">
                          {node.connectionStatus === 'online' && node.systemInfo 
                            ? formatTraffic(node.systemInfo.uploadTraffic) 
                            : '-'
                          }
                        </div>
                      </div>
                      <div className="text-center p-2 bg-success-50 dark:bg-success-100/20 rounded border border-success-200 dark:border-success-300/20">
                        <div className="text-success-600 dark:text-success-400 mb-0.5">↓ 下行流量</div>
                        <div className="font-mono text-success-700 dark:text-success-300">
                          {node.connectionStatus === 'online' && node.systemInfo 
                            ? formatTraffic(node.systemInfo.downloadTraffic) 
                            : '-'
                          }
                        </div>
                      </div>
                    </div>
                  </div>

                  {/* 操作按钮 */}
                  <div className="space-y-1.5">
                    <div className="flex gap-1.5">
                      <Button
                        size="sm"
                        variant="flat"
                        color="success"
                        onPress={() => handleShowInstallCommands(node)}
                        isLoading={node.copyLoading}
                        className="flex-1 min-h-8"
                      >
                        安装
                      </Button>
                      <Button
                        size="sm"
                        variant="flat"
                        color="primary"
                        onPress={() => handleEdit(node)}
                        className="flex-1 min-h-8"
                      >
                        编辑
                      </Button>
                      <Button
                        size="sm"
                        variant="flat"
                        color="danger"
                        onPress={() => handleDelete(node)}
                        className="flex-1 min-h-8"
                      >
                        删除
                      </Button>
                    </div>
                  </div>
                </CardBody>
              </Card>
            ))}
          </div>
        )}

        {/* 新增/编辑节点对话框 */}
        <Modal 
          isOpen={dialogVisible} 
          onClose={closeEditor}
          size="2xl"
          scrollBehavior="outside"
          backdrop="blur"
          placement="center"
        >
          <ModalContent>
            <ModalHeader>{dialogTitle}</ModalHeader>
            <ModalBody>
              <div className="space-y-4">
                <Input
                  label="节点名称"
                  placeholder="请输入节点名称"
                  value={form.name}
                  onChange={(e) => setForm(prev => ({ ...prev, name: e.target.value }))}
                  isInvalid={!!errors.name}
                  errorMessage={errors.name}
                  variant="bordered"
                />

                <Input
                  label="服务器IP"
                  placeholder="请输入服务器IP地址，如: 192.168.1.100 或 example.com"
                  value={form.serverIp}
                  onChange={(e) => setForm(prev => ({ ...prev, serverIp: e.target.value }))}
                  isInvalid={!!errors.serverIp}
                  errorMessage={errors.serverIp}
                  variant="bordered"
                />

                <Textarea
                  label="入口IP"
                  placeholder="一行一个IP地址或域名，例如:&#10;192.168.1.100&#10;example.com"
                  value={form.ipString}
                  onChange={(e) => setForm(prev => ({ ...prev, ipString: e.target.value }))}
                  isInvalid={!!errors.ipString}
                  errorMessage={errors.ipString}
                  variant="bordered"
                  minRows={3}
                  maxRows={5}
                  description="支持多个IP，每行一个地址"
                />

                <div className="grid grid-cols-2 gap-4">
                  <Input
                    label="起始端口"
                    type="number"
                    placeholder="1000"
                    value={form.portSta.toString()}
                    onChange={(e) => setForm(prev => ({ ...prev, portSta: parseInt(e.target.value) || 1000 }))}
                    isInvalid={!!errors.portSta}
                    errorMessage={errors.portSta}
                    variant="bordered"
                    min={1}
                    max={65535}
                  />

                  <Input
                    label="结束端口"
                    type="number"
                    placeholder="65535"
                    value={form.portEnd.toString()}
                    onChange={(e) => setForm(prev => ({ ...prev, portEnd: parseInt(e.target.value) || 65535 }))}
                    isInvalid={!!errors.portEnd}
                    errorMessage={errors.portEnd}
                    variant="bordered"
                    min={1}
                    max={65535}
                  />
                </div>

                {/* 屏蔽协议 */}
                <div className="mt-1">
                  <div className="text-sm font-medium text-default-700">屏蔽协议</div>
                  <div className="text-xs text-default-500 mb-2">作用于本节点。nftables 检查新 TCP 连接的首个数据段，UDP 不受影响。分段可能漏判，相似的二进制前缀可能误判。</div>
                  {currentNode?.protocolPending && (
                    <Alert color="warning" variant="flat" className="mb-2"
                      description="协议设置待核对。下方为面板保存值，请复检节点后重新保存。" />
                  )}
                  {protocolDisabled && (
                    <Alert
                      color="warning"
                      variant="flat"
                      description={protocolDisabledReason || '等待节点上线后再设置'}
                      className="mb-2"
                    />
                  )}
                  <div className={`grid grid-cols-1 sm:grid-cols-3 gap-3 bg-default-50 dark:bg-default-100 p-3 rounded-md border border-default-200 dark:border-default-100/30 ${protocolDisabled ? 'opacity-70' : ''}`}>
                    {/* HTTP tile */}
                    <div className="px-3 py-3 rounded-lg bg-white dark:bg-default-50 border border-default-200 dark:border-default-100/30 hover:border-primary-200 transition-colors">
                      <div className="flex items-center gap-2 mb-2">
                        <svg className="w-4 h-4 text-default-500" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round"><rect x="2" y="4" width="20" height="16" rx="2"/><path d="M2 10h20"/></svg>
                        <div className="text-sm font-medium text-default-700">HTTP</div>
                      </div>
                      <div className="flex items-center justify-between">
                        <div className="text-xs text-default-500">禁用/启用</div>
                        <Switch
                          size="sm"
                          aria-label="屏蔽 HTTP"
                          isSelected={form.http === 1}
                          isDisabled={protocolDisabled}
                          onValueChange={(v) => setForm(prev => ({ ...prev, http: v ? 1 : 0 }))}
                        />
                      </div>
                      <div className="mt-1 text-xs text-default-400">{!knownFlags && isEdit ? '未确认' : form.http === 1 ? '开启' : '关闭'}</div>
                    </div>

                    {/* TLS tile */}
                    <div className="px-3 py-3 rounded-lg bg-white dark:bg-default-50 border border-default-200 dark:border-default-100/30 hover:border-primary-200 transition-colors">
                      <div className="flex items-center gap-2 mb-2">
                        <svg className="w-4 h-4 text-default-500" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round"><path d="M6 10V7a6 6 0 1 1 12 0v3"/><rect x="4" y="10" width="16" height="10" rx="2"/></svg>
                        <div className="text-sm font-medium text-default-700">TLS</div>
                      </div>
                      <div className="flex items-center justify-between">
                        <div className="text-xs text-default-500">禁用/启用</div>
                        <Switch
                          size="sm"
                          aria-label="屏蔽 TLS"
                          isSelected={form.tls === 1}
                          isDisabled={protocolDisabled}
                          onValueChange={(v) => setForm(prev => ({ ...prev, tls: v ? 1 : 0 }))}
                        />
                      </div>
                      <div className="mt-1 text-xs text-default-400">{!knownFlags && isEdit ? '未确认' : form.tls === 1 ? '开启' : '关闭'}</div>
                    </div>

                    {/* SOCKS tile */}
                    <div className="px-3 py-3 rounded-lg bg-white dark:bg-default-50 border border-default-200 dark:border-default-100/30 hover:border-primary-200 transition-colors">
                      <div className="flex items-center gap-2 mb-2">
                        <svg className="w-4 h-4 text-default-500" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round"><path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4"/><polyline points="7 10 12 15 17 10"/><line x1="12" y1="15" x2="12" y2="3"/></svg>
                        <div className="text-sm font-medium text-default-700">SOCKS</div>
                      </div>
                      <div className="flex items-center justify-between">
                        <div className="text-xs text-default-500">禁用/启用</div>
                        <Switch
                          size="sm"
                          aria-label="屏蔽 SOCKS"
                          isSelected={form.socks === 1}
                          isDisabled={protocolDisabled}
                          onValueChange={(v) => setForm(prev => ({ ...prev, socks: v ? 1 : 0 }))}
                        />
                      </div>
                      <div className="mt-1 text-xs text-default-400">{!knownFlags && isEdit ? '未确认' : form.socks === 1 ? '开启' : '关闭'}</div>
                    </div>
                  </div>
                </div>



                <Alert
                        color="danger"
                        variant="flat"
                        description="请不要在出口节点执行屏蔽协议，否则可能影响转发；屏蔽协议仅需在入口节点执行。"
                        className="mt-3"
                      />

                {isEdit && (
                  <div className="mt-3 rounded-lg border border-divider bg-default-50 dark:bg-default-100/40 p-3 space-y-2.5">
                    <div className="flex items-center justify-between gap-2">
                      <div>
                        <div className="text-sm font-medium text-foreground">允许 nftables 转发</div>
                        <div className="text-xs text-default-500">
                          默认关闭。开启后允许被原生 UDP 转发链及普通端口转发（type=1）选用
                        </div>
                      </div>
                      <Switch
                        size="sm"
                      isDisabled={previewing || submitLoading}
                        aria-label="开启 nftables 转发"
                  isSelected={form.nftEnabled}
                        onValueChange={(v) => {
                          if (!v && editingNode?.nftEnabled && form.id) {
                            void handlePreviewNftDisable(form.id);
                          } else {
                          setNftImpact(null);
                            setForm((prev) => ({ ...prev, nftEnabled: v }));
                          }
                        }}
                      />
                    </div>
                    {currentNode?.nftAdminState === 'DRAINING' && !form.nftEnabled && (
                      <p role="status" className="text-xs text-warning">节点正在排空，仍有规则等待迁回。可重新提交以继续迁回。</p>
                    )}
                    <div className="flex flex-wrap items-center justify-between gap-2 text-xs">
                      <div className="flex flex-wrap items-center gap-1.5">
                        <Chip size="sm" variant="flat" color={capability === 'READY' ? 'success' :
                          capability === '不可用' ? 'danger' : 'warning' }>
                          环境：{capability}
                        </Chip>
                        <Chip size="sm" variant="flat" color={currentNode?.nftLiveCapability?.ipv4Ready ? 'success' : 'default'}>
                          IPv4 {currentNode?.nftLiveCapability?.ipv4Ready ? '就绪' : '未就绪'}
                        </Chip>
                        <Chip size="sm" variant="flat" color={currentNode?.nftLiveCapability?.ipv6Ready ? 'success' : 'default'}>
                          IPv6 {currentNode?.nftLiveCapability?.ipv6Ready ? '就绪' : '未就绪'}
                        </Chip>
                        <Chip size="sm" variant="flat">
                          运行数量：{currentNode?.nftActiveCount || 0}
                        </Chip>
                      </div>
                      <Button
                        size="sm"
                        variant="flat"
                        color="primary"
                        isLoading={verifyingNft}
                        isDisabled={currentNode?.connectionStatus !== 'online'}
                        onPress={() => form.id && void handleVerifyNft(form.id)}
                      >
                        受控环境复检
                      </Button>
                    </div>
                    {(form.nftEnabled || form.nftLocalIp || form.nftExitIp) && chainAddressFields.map(({field, id, label, fallback, help}) => (
                      <div key={field} className="space-y-1.5">
                        <label htmlFor={id} className="text-sm font-medium">{label}</label>
                        <select
                          id={id}
                          className="block w-full rounded-lg bg-default-100 px-3 py-2 text-sm text-foreground"
                          value={form[field]}
                          disabled={submitLoading || currentNode?.nftAdminState === 'DRAINING'}
                          onChange={event => setForm({ ...form, [field]: event.target.value })}
                        >
                          <option value="">{fallback}</option>
                          {form[field] && !chainAddresses.includes(form[field]) && (
                            <option disabled value={form[field]}>{form[field]}（待复检）</option>
                          )}
                          {chainAddresses.map(ip => (
                            <option key={ip} value={ip}>{ip}</option>
                          ))}
                        </select>
                        <p className="text-xs text-default-500">{help}</p>
                      </div>
                    ))}
                    {protocolCap && (
                      <div className="text-xs text-default-600 mt-2">
                        协议屏蔽能力 · IPv4 {protocolCap.fresh && protocolCap.activeVerified && protocolCap.protocolBlockIPv4 ? '可用' : '待复检'} · IPv6 {protocolCap.fresh && protocolCap.activeVerified && protocolCap.protocolBlockIPv6 ? '可用' : '待复检'}
                        {protocolCap.fresh && protocolCap.activeVerified && !!protocolCap.protocolState?.verifiedFamilies?.length &&
                          <span> · 已核实 {protocolCap.protocolState.verifiedFamilies.map(f => 'IPv' + f).join('、')}</span>}
                        {protocolCap.protocolReason && <p className="break-words text-warning-700 dark:text-warning-400">{protocolCap.protocolReason}</p>}
                      </div>
                    )}
                    {currentNode?.nftLiveCapability?.reasons && currentNode.nftLiveCapability.reasons.length > 0 && (
                      <div className="text-xs text-warning-600 dark:text-warning-400">
                        {currentNode.nftLiveCapability.reasons.join('；')}
                      </div>
                    )}
                    {previewing && <p className="text-xs text-default-500">正在核实受影响的规则…</p>}
                    {!form.nftEnabled && nftImpact && (nftImpact.chainCount > 0 || nftImpact.forwardCount > 0) && (
                      <Alert
                        color="warning"
                        variant="flat"
                        description={`该节点仍承载 ${nftImpact.chainCount} 条转发链、${nftImpact.forwardCount} 条普通规则（含 ${nftImpact.pausedForwardCount} 条已暂停），关闭后将逐条迁回 GOST。`}
                      />
                    )}
                  </div>
                )}
                
                <Alert
                        color="primary"
                        variant="flat"
                        description="服务器ip是你要添加的服务器的ip地址，不是面板的ip地址。入口ip是用于展示在转发页面，面向用户的访问地址。实在理解不到说明你没这个需求，都填节点的服务器ip就行！"
                        className="mt-4"
                      />
              </div>
            </ModalBody>
            <ModalFooter>
              <Button
                variant="flat"
                onPress={closeEditor}
              >
                取消
              </Button>
              <Button
                color="primary"
                onPress={handleSubmit}
                isLoading={submitLoading}
                isDisabled={previewing}
              >
                {submitLoading ? '提交中...' : currentNode?.nftAdminState === 'DRAINING' && !form.nftEnabled ? '重试迁回' : '确定'}
              </Button>
            </ModalFooter>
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
                  <h2 className="text-xl font-bold">确认删除</h2>
                </ModalHeader>
                <ModalBody>
                  <p>确定要删除节点 <strong>“{nodeToDelete?.name}”</strong> 吗？</p>
                  <p className="text-small text-default-500">此操作不可恢复，请谨慎操作。</p>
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
                    {deleteLoading ? '删除中...' : '确认删除'}
                  </Button>
                </ModalFooter>
              </>
            )}
          </ModalContent>
        </Modal>

        {/* 安装命令模态框 */}
        <Modal 
          isOpen={installCommandModal} 
          onClose={() => setInstallCommandModal(false)}
          size="2xl"
        scrollBehavior="outside"
        backdrop="blur"
        placement="center"
        >
          <ModalContent>
            <ModalHeader>安装命令 - {currentNodeName}</ModalHeader>
            <ModalBody>
              <div className="space-y-6">
                <section className="space-y-3">
                  <div className="flex items-center justify-between gap-3">
                    <h3 className="font-semibold">在线安装</h3>
                    <Button
                      size="sm"
                      color="primary"
                      variant="flat"
                      onPress={() => handleManualCopy(installCommand, '在线安装命令')}
                    >
                      复制在线命令
                    </Button>
                  </div>
                  <p className="text-sm text-default-600">
                    请在节点服务器上以 root 执行以下命令。需要 curl 和互联网连接，脚本会下载并校验对应架构的 FluxChain 节点。
                  </p>
                  <Textarea
                    aria-label="在线安装命令"
                    value={installCommand}
                    readOnly
                    variant="bordered"
                    minRows={4}
                    maxRows={10}
                    className="font-mono text-sm"
                    classNames={{
                      input: "font-mono text-sm"
                    }}
                  />
                </section>
                <section className="space-y-3 border-t border-default-200 pt-5">
                  <div className="flex items-center justify-between gap-3">
                    <h3 className="font-semibold">离线安装</h3>
                    <Button
                      size="sm"
                      color="primary"
                      variant="flat"
                      onPress={() => handleManualCopy(offlineInstallCommand, '离线安装命令')}
                    >
                      复制离线命令
                    </Button>
                  </div>
                  <p className="text-sm text-default-600">
                    中国大陆服务器访问 GitHub 下载较慢时，可先在其他电脑下载{' '}
                    <a className="text-primary underline" href={`${releaseDownloadUrl}/install.sh`} target="_blank" rel="noopener noreferrer">install.sh</a>
                    {' '}和{' '}
                    <a className="text-primary underline" href={`${releaseDownloadUrl}/gost-linux-amd64`} target="_blank" rel="noopener noreferrer">gost-linux-amd64</a>
                    ，将两个文件上传至节点服务器的同一目录，再进入该目录，以 root 执行下面的完整命令。使用本地程序时会跳过下载阶段。
                  </p>
                  <Textarea
                    aria-label="离线安装命令"
                    value={offlineInstallCommand}
                    readOnly
                    variant="bordered"
                    minRows={3}
                    maxRows={8}
                    className="font-mono text-sm"
                    classNames={{ input: "font-mono text-sm" }}
                  />
                  <p className="text-xs text-default-500">
                    上方命令适用于 x86_64 服务器；ARM64 服务器请下载 gost-linux-arm64，并将命令中的文件名对应替换。
                  </p>
                </section>
                <div className="text-xs text-default-500">
                  💡 提示：如果复制按钮失效，请手动选择上方文本进行复制
                </div>
              </div>
            </ModalBody>
            <ModalFooter>
              <Button
                variant="flat"
                onPress={() => setInstallCommandModal(false)}
              >
                关闭
              </Button>
            </ModalFooter>
          </ModalContent>
        </Modal>
      </div>
    
  );
} 
