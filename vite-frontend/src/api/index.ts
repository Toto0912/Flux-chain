import Network from './network';
import type { PasswordForm } from '@/utils/account-password';
import type { User, UserTunnel } from '@/types';

type FieldEdit<T> = { original: Partial<T>; changes: Partial<T> };
type EditRequest = FieldEdit<Record<string, unknown>> & { id: number };
type AccountEdit = FieldEdit<Record<string, string | number | null>> & { id: number };
export type ReviewedEdit = EditRequest & {
  expectedVersion: string;
  expectedStatus?: number;
  redeploy?: boolean;
} & ({ preview: true } | { impactStamp: string; handoffStamp?: string });
type NodeUpdate = (EditRequest & { impactStamp?: string }) |
  { id: number; drainOnly: true } | { id: number; retryProtocol: true } | { id: number; rotateSecret: true };
type LimitUpdate = (EditRequest & { expectedTunnelId?: number; expectedTunnelName?: string }) | { id: number; retry: true };

// 登陆相关接口
export interface LoginData {
  username: string;
  password: string;
  captchaId: string;
}

export interface LoginResponse {
  token: string;
  role_id: number;
  name: string;
  requirePasswordChange?: boolean;
}

export const login = (data: LoginData) => Network.post<LoginResponse>("/user/login", data);

// 用户CRUD操作 - 全部使用POST请求
export const createUser = (data: any) => Network.post("/user/create", data);
export const getAllUsers = (pageData: any = {}, signal?: AbortSignal) => Network.post<User[]>("/user/list", pageData, signal);
export const updateUser = (data: AccountEdit) => Network.post("/user/update", data);
interface RevocationReceipt {
  stopPending: boolean;
  cleanupPending: boolean;
}
export const deleteUser = (id: number) => Network.post<RevocationReceipt>("/user/delete", { id });
export const getUserPackageInfo = (signal?: AbortSignal) => Network.post("/user/package", {}, signal);

// 节点CRUD操作 - 全部使用POST请求
export const createNode = (data: any) => Network.post("/node/create", data);
export const getNodeList = () => Network.post("/node/list");
export const updateNode = (data: NodeUpdate) => Network.post<{ protocolAttempted?: boolean; reviewAgain?: boolean }>("/node/update", data);
export const deleteNode = (id: number) => Network.post("/node/delete", { id });
export const getNodeInstallCommands = (id: number) => Network.post<{ online: string; offline: string }>("/node/install", { id, includeOffline: true });
export const verifyNodeNft = (id: number) => Network.post("/node/nft/verify", { id });
export const getNodeNftImpact = (id: number) => Network.post("/node/nft/impact", { id });

// 隧道CRUD操作 - 全部使用POST请求
export const createTunnel = (data: any) => Network.post("/tunnel/create", data);
export const retryTunnelListeners = (id:number,generation:string) => Network.post("/tunnel/retry-listeners", {id,generation});
export const getTunnelList = () => Network.post("/tunnel/list");
export const updateTunnel = (data: ReviewedEdit) => Network.post("/tunnel/update", data);
export const deleteTunnel = (id: number) => Network.post("/tunnel/delete", { id });
export const diagnoseTunnel = (tunnelId: number) => Network.post("/tunnel/diagnose", { tunnelId });

// 用户隧道权限管理操作 - 全部使用POST请求
export const assignUserTunnel = (data: any) => Network.post("/tunnel/user/assign", data);
type GrantTarget = { id: number; expectedUserId: number };
export const getUserTunnelList = (queryData: { userId: number }) => Network.post<UserTunnel[]>("/tunnel/user/list", queryData);
export const removeUserTunnel = (params: GrantTarget) => Network.post<RevocationReceipt>("/tunnel/user/remove", params);
export type GrantSpeedSync = { synced: number[]; pending: number[]; paused: number[]; ruleNames?: Record<number, string> };
export const retryGrantSpeed = (data: GrantTarget & { ruleIds?: number[] }) => Network.post<GrantSpeedSync>("/tunnel/user/retry-speed", data);
export const updateUserTunnel = (data: GrantTarget & AccountEdit) => Network.post("/tunnel/user/update", data);
export const userTunnel = () => Network.post("/tunnel/user/tunnel");

// 转发CRUD操作 - 全部使用POST请求
export const createForward = (data: any) => Network.post("/forward/create", data);
export const getForwardList = () => Network.post("/forward/list");
export const updateForward = (data: ReviewedEdit) => Network.post("/forward/update", data);
export const deleteForward = (id: number) => Network.post("/forward/delete", { id });
export interface CleanupRow {
  id: number;
  ruleName?: string;
  tunnelName?: string;
  nodeNames?: Record<number, string>;
  pendingNodes?: number[];
  retirableNodes: number[];
  stopPending?: boolean;
  reviewNodes?: number[];
}
export const detachedForwardCount = () => Network.get<number>("/forward/pending-cleanup/count");
export const detachedForwards = (after: number) => Network.get<CleanupRow[]>("/forward/pending-cleanup", { after });
export const retireForwardNode = (id:number,nodeId:number,reason:string) => Network.post("/forward/confirm-retired",{id,nodeId,reason,confirmedRetired:true});
export const forceDeleteForward = (id: number) => Network.post("/forward/force-delete", { id });

// 转发服务控制操作 - 通过Java后端接口
export const pauseForwardService = (forwardId: number) => Network.post("/forward/pause", { id: forwardId });
export const resumeForwardService = (forwardId: number) => Network.post("/forward/resume", { id: forwardId });

// 转发诊断操作
export type ForwardProbeMode = "tcp" | "udp_stun" | "udp_echo";
export const diagnoseForward = (forwardId: number) => Network.post("/forward/diagnose", { forwardId });
export const getForwardTargetHealth = (forwardId: number) => Network.post("/forward/target-health", { forwardId });
export const getUdpEchoKey = () => Network.post<{ key: string }>("/forward/udp-echo-key");

// 转发排序操作
export const updateForwardOrder = (data: { forwards: Array<{ id: number; inx: number }> }) => Network.post("/forward/update-order", data);

// 限速规则CRUD操作 - 全部使用POST请求
export const createSpeedLimit = (data: any) => Network.post("/speed-limit/create", data);
export const getSpeedLimitList = () => Network.post("/speed-limit/list");
export const updateSpeedLimit = (data: LimitUpdate) => Network.post("/speed-limit/update", data);
export const deleteSpeedLimit = (id: number) => Network.post("/speed-limit/delete", { id });

// 修改密码接口
type CredentialChange = Omit<PasswordForm, "newUsername"> & { newUsername?: string };
export const updatePassword = (data: CredentialChange) => Network.post("/user/updatePassword", data);

// 重置流量接口
export const resetUserFlow = (data: { id: number; type: 1 } | (GrantTarget & { type: 2 })) => Network.post("/user/reset", data);

// 网站配置相关接口
export interface ProtectionStatus {
  policy: { hours: number; mib: number; revision: number };
  total: number;
  pending: { nodeId: number; name: string; online: boolean; retryAt: number; reason: string }[];
}
export const getProtection = () => Network.post<ProtectionStatus>("/config/protection");
export const retryProtection = () => Network.post("/config/protection/retry");
export const getConfigs = () => Network.post("/config/list");
export const getConfigByName = (name: string) => Network.post("/config/get", { name });
export const updateConfigs = (configMap: FieldEdit<Record<string, string>> & { protectionRevision?: string }) => Network.post("/config/update", configMap);

// 验证码相关接口
export const checkCaptcha = () => Network.post("/captcha/check");

// 管理员转发链
export const getChainTopology = <T,>(body: { id: number; knownSnapshotId?: string; snapshotId?: string; logicalEdgeId?: string; cursor?: number }, signal: AbortSignal) =>
  Network.post<T>("/forward-chain/topology", body, signal);
export const getForwardChainList = () => Network.post("/forward-chain/list");
export const updateForwardChainOrder = (ids: number[]) => Network.post("/forward-chain/update-order", { ids });
export type ForwardChainProbeStatus = {
  state: "QUEUED" | "RUNNING" | "SWITCHED" | "KEPT" | "FAILED" | "CANCELLED";
  message: string;
};
export const requestForwardChainProbe = (id: number) => Network.post<ForwardChainProbeStatus>("/forward-chain/probe", { id });
export const createForwardChain = (data: any) => Network.post("/forward-chain/create", data);
export const updateForwardChain = (data: ReviewedEdit) => Network.post("/forward-chain/update", data);
export const deleteForwardChain = (id: number) => Network.post("/forward-chain/delete", { id });
export const setForwardChainStatus = (id: number, status: number) => Network.post("/forward-chain/set-status", { id, status });

// 引擎预检与操作追踪
export type EngineType = "gost" | "nftables";
export interface EnginePreflightNode {
  nodeId?: number;
  nodeName?: string;
  role?: string;
  ready: boolean;
  listenIp?: string;
  portCost: number;
  probeCost: number;
  reason?: string;
}
export interface EnginePreflightResult {
  nftTargetFamily?: 4 | 6;
  requiresDomain?: boolean;
  domainTargets?: boolean;
  eligible: boolean;
  engine: string;
  reasons: string[];
  errorCodes: string[];
  affectedNodes: EnginePreflightNode[];
  portCost: number;
  probeCost: number;
  billingBasis?: string;
  reconnectRisk?: string;
}
export const preflightForwardEngine = (data: any, excludeId?: number, signal?: AbortSignal) =>
  Network.post<EnginePreflightResult>(
    excludeId ? `/forward/preflight?excludeId=${excludeId}` : "/forward/preflight",
    data, signal
  );
export const preflightChainEngine = (data: any, excludeId?: number, signal?: AbortSignal) =>
  Network.post<EnginePreflightResult>(
    excludeId ? `/forward-chain/preflight?excludeId=${excludeId}` : "/forward-chain/preflight",
    data, signal
  );
export interface DnsTarget {
  target: string;
  transport: "tcp" | "udp";
  family: 4 | 6;
  pending: boolean;
  guarded: boolean;
  ip?: string;
  member?: boolean;
  addressVersion?: number;
  attemptAt?: number;
  successAt?: number;
  changedAt?: number;
  candidate?: boolean;
  cached?: boolean;
  reason?: string;
}
export interface DnsNode { nodeName?: string; pending: boolean; targets: DnsTarget[] }
export const readDomainStatus = (kind: "forward" | "chain", id: number, signal: AbortSignal) =>
  Network.post<{ nodes: DnsNode[] }>("/engine-operation/domain-status", { kind, id }, signal);
export const getEngineOperationStatus = (operationId: string) =>
  Network.get(`/engine-operation/status?operationId=${encodeURIComponent(operationId)}`);
export const retryEngineOperation = (operationId: string, expectedRevision?: number) =>
  Network.post(
    `/engine-operation/retry?operationId=${encodeURIComponent(operationId)}${
      expectedRevision !== undefined ? `&expectedRevision=${expectedRevision}` : ""
    }`
  );
export const rollbackEngineOperation = (operationId: string, expectedRevision?: number) =>
  Network.post(
    `/engine-operation/rollback?operationId=${encodeURIComponent(operationId)}${
      expectedRevision !== undefined ? `&expectedRevision=${expectedRevision}` : ""
    }`
  );

// Telegram Bot 相关接口
export interface TelegramChannel {
  name: string;
  url: string;
}

export interface TelegramAdminConfig {
  updatedTime: number;
  enabled: boolean;
  tokenConfigured: boolean;
  botTokenMask: string;
  botUsername: string;
  botUrl: string;
  adminChatId: string;
  alertChatId: string;
  nodeAlertEnabled: boolean;
  nodeOfflineMinutes: number;
  channels: TelegramChannel[];
}

export interface TelegramAdminConfigUpdate {
  enabled: boolean;
  botToken?: string;
  botUrl: string;
  adminChatId: string;
  alertChatId?: string;
  nodeAlertEnabled: boolean;
  nodeOfflineMinutes: number;
  channels: TelegramChannel[];
}

export interface TelegramUserStatus {
  enabled: boolean;
  visibleToUser?: boolean;
  botUrl?: string;
  botUsername?: string;
  bound?: boolean;
  chatId?: string;
  boundTime?: number;
  notifyEnabled?: boolean;
  notifyExpireDays?: number;
  notifyRemainFlowGb?: number;
  channels?: TelegramChannel[];
}

export interface TelegramUserNotifyUpdate {
  notifyEnabled: boolean;
  notifyExpireDays: number;
  notifyRemainFlowGb: number;
}

export interface TelegramBindCodeResponse {
  code: string;
  deepLink?: string;
  expiresInSeconds: number;
}

export const getTelegramAdminConfig = () => Network.post<TelegramAdminConfig>("/telegram/admin/config");
export const updateTelegramAdminConfig = (data: {
  original: Partial<Omit<TelegramAdminConfigUpdate, 'botToken'>> & { updatedTime?: number };
  changes: Partial<TelegramAdminConfigUpdate>;
  expectedVersion: number;
}) => Network.post("/telegram/admin/config/update", data);
export const testTelegramNotification = (target: "admin" | "alert" = "admin") => Network.post("/telegram/admin/test", { target });
export const getTelegramStatus = () => Network.post<TelegramUserStatus>("/telegram/status");
export const createTelegramBindCode = () => Network.post<TelegramBindCodeResponse>("/telegram/bind-code");
export const unbindTelegram = () => Network.post("/telegram/unbind");
export const updateTelegramUserNotify = (data: FieldEdit<TelegramUserNotifyUpdate> & { expectedChatId: string; expectedBoundTime: number }) => Network.post("/telegram/notify/update", data);
export const testTelegramUserNotify = () => Network.post("/telegram/notify/test");
