import { editFields, useEditSession } from "@/hooks/use-edit-session";
import { JwtUtil } from "@/utils/jwt";
import { useState, useEffect, useRef } from "react";
import { Card, CardBody, CardHeader } from "@heroui/card";
import { Button } from "@heroui/button";
import { Input } from "@heroui/input";
import { Select, SelectItem } from "@heroui/select";
import { Modal, ModalContent, ModalHeader, ModalBody, ModalFooter } from "@heroui/modal";
import { Chip } from "@heroui/chip";
import { Spinner } from "@heroui/spinner";
import toast from 'react-hot-toast';


import { 
  createSpeedLimit, 
  getSpeedLimitList, 
  updateSpeedLimit, 
  deleteSpeedLimit, 
  getTunnelList 
} from "@/api";

interface SpeedLimitRule {
  id: number;
  name: string;
  speed: number;
  status: number;
  tunnelId: number;
  tunnelName: string;
  createdTime: string;
  updatedTime: string;
}

interface Tunnel {
  id: number;
  name: string;
}

interface SpeedLimitForm {
  id?: number;
  name: string;
  speed: number;
  tunnelId: number | null;
  tunnelName: string;
  status: number;
}

type PendingCreate = { requestId: string; form: SpeedLimitForm };

function requestId() {
  return Array.from(crypto.getRandomValues(new Uint8Array(16)), n => n.toString(16).padStart(2, '0')).join('');
}

function limitFields(rule: SpeedLimitForm) {
  return { name: rule.name.trim(), speed: rule.speed, tunnelId: rule.tunnelId };
}

export default function LimitPage({ Layout }: { Layout: React.ComponentType<{ children: React.ReactNode }> }) {
  const editor = useEditSession<SpeedLimitRule | null>();
  const closeEditor = () => {
    editor.reset();
    setModalOpen(false);
  };
  const draftKey = `limit-create-${JwtUtil.getUserIdFromToken()}`;
  const sending = useRef(false);
  const [pending, setPending] = useState<PendingCreate | null>(() => {
    try { return JSON.parse(sessionStorage.getItem(draftKey) || 'null'); }
    catch { return null; }
  });
  const savePending = (intent: PendingCreate | null) => {
    setPending(intent);
    if (intent) sessionStorage.setItem(draftKey, JSON.stringify(intent));
    else sessionStorage.removeItem(draftKey);
  };
  const [loading, setLoading] = useState(true);
  const [rules, setRules] = useState<SpeedLimitRule[]>([]);
  const [tunnels, setTunnels] = useState<Tunnel[]>([]);
  const [tunnelLoadFailed, setTunnelLoadFailed] = useState(false);
  
  // 模态框状态
  const [modalOpen, setModalOpen] = useState(false);
  const [deleteModalOpen, setDeleteModalOpen] = useState(false);
  const [isEdit, setIsEdit] = useState(false);
  const [submitLoading, setSubmitLoading] = useState(false);
  const [deleteLoading, setDeleteLoading] = useState(false);
  const [ruleToDelete, setRuleToDelete] = useState<SpeedLimitRule | null>(null);
  
  // 表单状态
  const [form, setForm] = useState<SpeedLimitForm>({
    name: '',
    speed: 100,
    tunnelId: null,
    tunnelName: '',
    status: 1
  });
  
  // 表单验证错误
  const [errors, setErrors] = useState<{[key: string]: string}>({});

  useEffect(() => {
    loadData();
  }, []);

  const opened = editor.ref.current?.original;
  const rebinding = !!opened && form.tunnelId !== null && form.tunnelId !== opened.tunnelId;
  const targetBlocked = isEdit && (!form.tunnelId || (rebinding && tunnelLoadFailed));
  const tunnelRead = useRef(0);

  const refreshTunnels = async () => {
    const session = editor.ref.current;
    const read = ++tunnelRead.current;
    const current = () => read === tunnelRead.current && session === editor.ref.current;
    try {
      const res = await getTunnelList();
      if (!current()) return;
      if (res.code === 0 && Array.isArray(res.data)) {
        const options: Tunnel[] = res.data;
        // A refreshed label is not consent to move the rule to a renamed target.
        const invalidTarget = !!session && rebinding && !options.some(t => t.id === form.tunnelId && t.name === form.tunnelName);
        if (invalidTarget) {
          setForm(prev => ({ ...prev, tunnelId: null, tunnelName: '' }));
          setErrors(prev => ({ ...prev, tunnelId: '目标隧道已更名或移除，请重新选择' }));
        }
        setTunnels(options);
        setTunnelLoadFailed(false);
        return invalidTarget;
      }
    } catch {
      // Keep the draft and let the administrator retry the list only.
    }
    if (!current()) return;
    setTunnels([]);
    setTunnelLoadFailed(true);
  };

  // 加载所有数据
  const loadData = async (silent = false) => {
    if (!silent) setLoading(true);
    try {
      const [rulesRes, invalidTarget] = await Promise.all([getSpeedLimitList(), refreshTunnels()]);
      
      if (rulesRes.code === 0) {
        setRules(rulesRes.data || []);
      } else {
        toast.error(rulesRes.msg || '获取限速规则失败');
      }
      return invalidTarget;

    } catch (error) {
      console.error('加载数据失败:', error);
      toast.error('加载数据失败');
    } finally {
      if (!silent) setLoading(false);
    }
  };

  // 表单验证
  const validateForm = (): boolean => {
    const newErrors: {[key: string]: string} = {};
    
    if (!form.name.trim()) {
      newErrors.name = '请输入规则名称';
    } else if (form.name.length < 2 || form.name.length > 50) {
      newErrors.name = '规则名称长度应在2-50个字符之间';
    }
    
    if (!Number.isInteger(form.speed) || form.speed < 1 || form.speed > 2147483647) {
      newErrors.speed = '速度限制须为 1 至 2147483647 之间的整数（Mbps）';
    }
    
    if (!form.tunnelId) {
      newErrors.tunnelId = '请选择要绑定的隧道';
    }
    
    setErrors(newErrors);
    return Object.keys(newErrors).length === 0;
  };

  // 新增规则
  const handleAdd = () => {
    if (sending.current) return;
    editor.open(null);
    savePending(null);
    setIsEdit(false);
    setForm({
      name: '',
      speed: 100,
      tunnelId: null,
      tunnelName: '',
      status: 1
    });
    setErrors({});
    setModalOpen(true);
  };

  // 编辑规则
  const handleEdit = (rule: SpeedLimitRule) => {
    if (sending.current) return;
    editor.open({ ...rule });
    setIsEdit(true);
    setForm({
      id: rule.id,
      name: rule.name,
      speed: rule.speed,
      tunnelId: rule.tunnelId,
      tunnelName: rule.tunnelName,
      status: rule.status
    });
    setErrors({});
    setModalOpen(true);
  };

  // 显示删除确认
  const handleDelete = (rule: SpeedLimitRule) => {
    setRuleToDelete(rule);
    setDeleteModalOpen(true);
  };

  // 确认删除规则
  const confirmDelete = async () => {
    if (!ruleToDelete) return;
    
    setDeleteLoading(true);
    try {
      const res = await deleteSpeedLimit(ruleToDelete.id);
      if (res.code === 0 || res.code === 1) {
        if (res.code === 1) toast(res.msg || '已删除，节点限速待清理');
        else toast.success('删除成功');
        setDeleteModalOpen(false);
        loadData();
      } else {
        toast.error(res.msg || '删除失败');
      }
    } catch (error) {
      console.error('删除失败:', error);
      toast.error('删除失败');
    } finally {
      setDeleteLoading(false);
    }
  };

  const submit = async (perform: () => ReturnType<typeof updateSpeedLimit>, creating?: PendingCreate) => {
    const session = editor.ref.current;
    if (sending.current || (session && !editor.start(session))) return;
    sending.current = true;
    setSubmitLoading(true);
    try {
      const res = await perform();
      if (session !== editor.ref.current) return;
      // An older page's response cannot settle a newer create request.
      if (creating && JSON.parse(sessionStorage.getItem(draftKey) || 'null')?.requestId !== creating.requestId) return;
      if (res.code === 0 || (res.code === 1 && res.data?.id)) {
        if (creating) savePending(null);
        if (session) closeEditor();
        if (res.code === 1) toast(res.msg || '已保存，节点限速待同步');
        else toast.success(creating ? '创建成功' : session ? '保存成功' : '已同步');
        await loadData();
      } else if (creating && res.code === -1 && res.data?.createState === 'rejected'
        && res.data.requestId === creating.requestId) {
        savePending(null);
        toast.error(res.msg || '创建失败，请检查输入');
        if (res.data.refreshTunnels) {
          setForm(prev => ({ ...prev, tunnelId: null, tunnelName: '' }));
          setTunnels([]);
          await refreshTunnels();
        }
      } else {
        // Deleted targets return -1. Refresh without replacing the editor's baseline.
        if (session?.original && (res.code === 409 || (rebinding && res.code === -1 && !res.transportError))) {
          if (await loadData(true)) return; // The selection now has an inline explanation.
        }
        toast.error(res.msg || '操作失败');
      }
    } catch {
      toast.error(creating ? '创建结果待核实，可重试原请求' : '操作失败');
    } finally {
      if (session) editor.finish(session);
      sending.current = false;
      setSubmitLoading(false);
    }
  };

  const submitCreate = (intent: PendingCreate) => {
    const { id: _id, ...data } = intent.form;
    return submit(() => createSpeedLimit({ ...data, requestId: intent.requestId }), intent);
  };

  const retryLimit = (id: number) => submit(() => updateSpeedLimit({ id, retry: true }));

  const handleSubmit = () => {
    if (sending.current || targetBlocked || !validateForm()) return;
    if (isEdit) {
      const original = editor.ref.current?.original;
      if (!original?.id || original.id !== form.id) return;
      const id = original.id;
      const patch = editFields<unknown>(limitFields(original), limitFields(form));
      if (!Object.keys(patch.changes).length) {
        toast('没有需要保存的修改');
        return;
      }
      return submit(() => updateSpeedLimit({
        id, ...patch,
        ...('speed' in patch.changes ? { expectedTunnelId: original.tunnelId } : {}),
        ...('tunnelId' in patch.changes ? { expectedTunnelName: form.tunnelName } : {}),
      }));
    }
    if (pending && JSON.stringify(pending.form) !== JSON.stringify(form)) {
      toast.error('上次创建结果待核实，请先核实或关闭后重新新增');
      return;
    }
    const intent = pending || { requestId: requestId(), form };
    savePending(intent);
    return submitCreate(intent);
  };

  const latest = opened && rules.find(rule => rule.id === opened.id);

  const content = loading ? (
      <div className="flex items-center justify-center h-64">
        <div className="flex items-center gap-3">
          <Spinner size="sm" />
          <span className="text-default-600">正在加载...</span>
        </div>
      </div>
  ) : (
      <div className="px-3 lg:px-6 py-8">
        {/* 页面头部 */}
        <div className="flex items-center justify-between mb-6">
        <div className="flex-1">
        </div>

        {pending && <Button size="sm" variant="flat" color="warning" isDisabled={submitLoading}
          onPress={() => submitCreate(pending)}>核实上次创建</Button>}
        <Button
              isDisabled={submitLoading}
              size="sm"
              variant="flat"
              color="primary"
              onPress={handleAdd}
             
            >
              新增
            </Button>
        </div>

        {/* 统一卡片网格 */}
        {rules.length > 0 ? (
          <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 xl:grid-cols-4 2xl:grid-cols-5 gap-4">
            {rules.map((rule) => (
              <Card key={rule.id} className="shadow-sm border border-gray-200 dark:border-gray-700">
                <CardHeader className="pb-3">
                  <div className="flex justify-between items-start w-full">
                    <div>
                      <h3 className="font-semibold text-foreground">{rule.name}</h3>
                    </div>
                    <Chip 
                      color={rule.status === 1 ? "success" : "danger"} 
                      variant="flat" 
                      size="sm"
                    >
                      {rule.status === 1 ? '已同步' : '待同步'}
                    </Chip>
                  </div>
                </CardHeader>
                <CardBody className="pt-0">
                  <div className="space-y-3">
                    <div className="flex justify-between items-center">
                      <span className="text-small text-default-600">速度限制</span>
                      <Chip color="secondary" variant="flat" size="sm">
                        {rule.speed} Mbps
                      </Chip>
                    </div>
                    <div className="flex justify-between items-center">
                      <span className="text-small text-default-600">绑定隧道</span>
                      {rule.tunnelName ? (
                        <Chip color="primary" variant="flat" size="sm">
                          {rule.tunnelName}
                        </Chip>
                      ) : (
                        <span className="text-default-400 text-small">未绑定</span>
                      )}
                    </div>
                  </div>
                  
                  <div className="flex gap-2 mt-4">
                    {rule.status !== 1 && (
                      <Button size="sm" variant="flat" color="warning" isDisabled={submitLoading}
                        onPress={() => retryLimit(rule.id)}>重试同步</Button>
                    )}
                    <Button
                      size="sm"
                      variant="flat"
                      color="primary"
                      isDisabled={submitLoading}
                      onPress={() => handleEdit(rule)}
                      className="flex-1"
                      startContent={
                        <svg className="w-4 h-4" fill="currentColor" viewBox="0 0 20 20">
                          <path d="M13.586 3.586a2 2 0 112.828 2.828l-.793.793-2.828-2.828.793-.793zM11.379 5.793L3 14.172V17h2.828l8.38-8.379-2.83-2.828z" />
                        </svg>
                      }
                    >
                      编辑
                    </Button>
                    <Button
                      size="sm"
                      variant="flat"
                      color="danger"
                      onPress={() => handleDelete(rule)}
                      className="flex-1"
                      startContent={
                        <svg className="w-4 h-4" fill="currentColor" viewBox="0 0 20 20">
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
            ))}
          </div>
        ) : (
          /* 空状态 */
          <Card className="shadow-sm border border-gray-200 dark:border-gray-700">
            <CardBody className="text-center py-16">
              <div className="flex flex-col items-center gap-4">
                <div className="w-16 h-16 bg-default-100 rounded-full flex items-center justify-center">
                  <svg className="w-8 h-8 text-default-400" fill="none" stroke="currentColor" viewBox="0 0 24 24">
                    <path strokeLinecap="round" strokeLinejoin="round" strokeWidth={1.5} d="M12 6v6l4 2m6-6a9 9 0 11-18 0 9 9 0 0118 0z" />
                  </svg>
                </div>
                <div>
                  <h3 className="text-lg font-semibold text-foreground">暂无限速规则</h3>
                  <p className="text-default-500 text-sm mt-1">还没有创建任何限速规则，点击上方按钮开始创建</p>
                </div>
              </div>
            </CardBody>
          </Card>
        )}
      </div>
  );

  return (
      <>
        <Layout>{content}</Layout>

        {/* 新增/编辑模态框 */}
        <Modal 
          isOpen={modalOpen}
          {...editor.modal(closeEditor)}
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
                    {isEdit ? '编辑限速规则' : '新增限速规则'}
                  </h2>
                  <p className="text-small text-default-500">
                    {isEdit ? '修改现有限速规则的配置信息' : '创建新的限速规则并绑定到隧道'}
                  </p>
                </ModalHeader>
                <ModalBody {...editor.fieldProps}>
                  {latest && (latest.tunnelId !== opened.tunnelId || latest.speed !== opened.speed) && (
                    <p role="alert" className="break-words text-sm text-warning-700 dark:text-warning-400">
                      当前绑定「{latest.tunnelName}」（#{latest.tunnelId}），限速 {latest.speed} Mbps。草稿已保留，请核对后重新打开编辑。
                    </p>
                  )}
                  <div className="space-y-4">
                    <Input
                      label="规则名称"
                      placeholder="请输入限速规则名称"
                      value={form.name}
                      onChange={(e) => setForm(prev => ({ ...prev, name: e.target.value }))}
                      isInvalid={!!errors.name}
                      errorMessage={errors.name}
                      variant="bordered"
                    />
                    
                    <Input
                      label="速度限制"
                      placeholder="请输入速度限制"
                      type="number"
                      value={form.speed.toString()}
                      min={1}
                      max={2147483647}
                      step={1}
                      onValueChange={(value) => setForm(prev => ({ ...prev, speed: Number(value) }))}
                      isInvalid={!!errors.speed}
                      errorMessage={errors.speed}
                      variant="bordered"
                      endContent={
                        <div className="pointer-events-none flex items-center">
                          <span className="text-default-400 text-small">Mbps</span>
                        </div>
                      }
                    />
                    
                    <Select
                      label="绑定隧道"
                      isDisabled={submitLoading || tunnelLoadFailed}
                      placeholder="请选择要绑定的隧道"
                      selectedKeys={form.tunnelId && !tunnelLoadFailed ? [form.tunnelId.toString()] : []}
                      onSelectionChange={(keys) => {
                        const target = tunnels.find(t => t.id === Number(Array.from(keys)[0]));
                        setForm(prev => ({ ...prev, tunnelId: target?.id ?? null, tunnelName: target?.name ?? '' }));
                        setErrors(prev => ({ ...prev, tunnelId: '' }));
                      }}
                      isInvalid={!!errors.tunnelId}
                      errorMessage={errors.tunnelId}
                      variant="bordered"
                    >
                      {tunnels.map((tunnel) => (
                        <SelectItem key={tunnel.id}>
                          {tunnel.name}
                        </SelectItem>
                      ))}
                    </Select>
                    {tunnelLoadFailed && (
                      <Button size="sm" variant="flat" isDisabled={submitLoading} onPress={refreshTunnels}>
                        重新加载隧道
                      </Button>
                    )}
                  </div>
                </ModalBody>
                <ModalFooter>
                  <Button variant="light" onPress={onClose} isDisabled={submitLoading}>
                    取消
                  </Button>
                  <Button 
                    color="primary" 
                    onPress={handleSubmit}
                    isDisabled={targetBlocked}
                    isLoading={submitLoading}
                  >
                    {isEdit ? '保存修改' : '创建规则'}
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
                    确定要删除限速规则 <span className="font-semibold text-foreground">“{ruleToDelete?.name}”</span> 吗？
                  </p>
                  <p className="text-small text-default-500 mt-2">
                    此操作无法撤销，删除后该规则将永久消失。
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
      </>
  );
} 