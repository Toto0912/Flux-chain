package socket

import (
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"

	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/go-gost/x/internal/util/segment"
	"io"
	"net"

	"strconv"
	"strings"
	"sync" // 新增：用于管理连接状态的互斥锁
	"time"

	"github.com/go-gost/x/authority"
	"github.com/go-gost/x/config"
	"github.com/go-gost/x/config/servicestate"
	"github.com/go-gost/x/internal/util/crypto"
	"github.com/go-gost/x/internal/util/nftforward"

	"github.com/go-gost/x/internal/util/stunprobe"
	"github.com/go-gost/x/registry"
	"github.com/go-gost/x/service"
	"github.com/gorilla/websocket"
	"github.com/shirou/gopsutil/v3/cpu"
	"github.com/shirou/gopsutil/v3/host"
	"github.com/shirou/gopsutil/v3/mem"
	psnet "github.com/shirou/gopsutil/v3/net"
	"os"
)

// SystemInfo 系统信息结构体

// NetworkStats 网络统计信息
type NetworkStats struct {
	BytesReceived    uint64 `json:"bytes_received"`    // 接收字节数
	BytesTransmitted uint64 `json:"bytes_transmitted"` // 发送字节数
}

// CPUInfo CPU信息
type CPUInfo struct {
	Usage float64 `json:"usage"` // CPU使用率（百分比）
}

// MemoryInfo 内存信息
type MemoryInfo struct {
	Usage float64 `json:"usage"` // 内存使用率（百分比）
}

// CommandMessage 命令消息结构体

// CommandResponse 命令响应结构体

// TcpPingRequest TCP ping请求结构体

// TcpPingResponse TCP ping响应结构体

type WebSocketReporter struct {
	observed      targetObserver
	workers       sync.WaitGroup
	mutations     sync.RWMutex
	control       *authority.Manager
	onConnected   func()
	handoffTails  sync.Map // service name -> *service.TrafficTail, released after final accounting
	udpHandoffs   sync.Map // service name -> short-lived *nftforward.UDPHandoff
	addr          string   // 保存服务器地址
	secret        string   // 保存密钥
	version       string   // 保存版本号
	conn          *websocket.Conn
	reconnectTime time.Duration
	pingInterval  time.Duration

	ctx              context.Context
	cancel           context.CancelFunc
	connected        bool
	active           bool
	storedServices   []string
	activate         func(wire.Admission) error
	serviceChanges   *changeDispatcher
	seenControl      map[string]int64
	protocolSession  string
	checkingTransfer bool

	connMutex                             sync.Mutex        // 新增：连接状态锁
	aesCrypto                             *crypto.AESCrypto // 新增：AES加密器
	probeDispatcher                       *boundedProbeDispatcher
	nftControl, nftChecks, nftDiagnostics *boundedProbeDispatcher
	nftChanges                            *changeDispatcher
}

// NewWebSocketReporter 创建一个新的WebSocket报告器
func NewWebSocketReporter(serverURL string, secret string) *WebSocketReporter {
	ctx, cancel := context.WithCancel(context.Background())

	// 创建 AES 加密器
	aesCrypto, err := crypto.NewAESCrypto(secret)
	if err != nil {
		fmt.Printf("❌ 创建 AES 加密器失败: %v\n", err)
		aesCrypto = nil
	} else {
		fmt.Printf("🔐 AES 加密器创建成功\n")
	}

	return &WebSocketReporter{

		reconnectTime: 5 * time.Second, // 重连间隔
		pingInterval:  2 * time.Second, // 发送间隔改为2秒

		ctx:       ctx,
		cancel:    cancel,
		connected: false,

		aesCrypto:       aesCrypto,
		probeDispatcher: newBoundedProbeDispatcher(ctx, 16),
		nftControl:      newBoundedProbeDispatcher(ctx, 4),
		serviceChanges:  &changeDispatcher{ctx: ctx, wait: 500 * time.Millisecond},
		nftChanges:      &changeDispatcher{ctx: ctx, wait: 200 * time.Millisecond},
		nftChecks:       newBoundedProbeDispatcher(ctx, 2),
		nftDiagnostics:  newBoundedProbeDispatcher(ctx, 2),
	}
}

// Start 启动WebSocket报告器
func (w *WebSocketReporter) Start() {
	w.workers.Add(1)
	go func() { defer w.workers.Done(); w.run() }()
}

// Stop 停止WebSocket报告器
func (w *WebSocketReporter) Stop() {
	w.cancel()
	w.connMutex.Lock()
	conn := w.conn
	w.connMutex.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
	w.mutations.Lock()
	w.mutations.Unlock()
	w.workers.Wait()
	if w.control != nil {
		w.control.QuiesceTimers()
	}
}

func (w *WebSocketReporter) run() {
	// A machine can boot before its clock is synchronized. Keep the
	// one-use seal intact until time is trusted or the panel admits us.
	startup := true
	for w.ctx.Err() == nil {
		if startup && authority.ClockTrusted() {
			startup = false
			w.bootstrap()
		}
		conn, err := w.connect()
		if err == nil {
			startup = false
			w.handleConnection(conn)
		} else if w.ctx.Err() == nil {
			fmt.Printf("节点连接失败: %v\n", err)
		}
		select {
		case <-w.ctx.Done():
			return
		case <-time.After(w.reconnectTime):
		}
	}
}

func (w *WebSocketReporter) handleConnection(conn *websocket.Conn) {
	active := w.active
	done := make(chan struct{})
	go func() { defer close(done); w.receiveMessages(conn, active) }()
	defer func() {
		_ = conn.Close()
		<-done
		w.connMutex.Lock()
		if w.conn == conn {
			if w.control != nil {
				w.control.Disconnect(w.protocolSession)
			}
			service.ClearReportSession(w.protocolSession)
			w.protocolSession = ""
			w.conn = nil
			w.connected = false
		}
		w.connMutex.Unlock()
		if active {
			nftforward.DefaultCoordinator().ResetSession(0, "")
		}
	}()
	// 主发送循环
	if !active {
		select {
		case <-done:
		case <-w.ctx.Done():
		}
		return
	}
	var previousTargets, previousFIFO, previousVersions map[string]string
	var refreshFIFO, refreshUsage time.Time
	var refreshCap time.Time
	ticker := time.NewTicker(w.pingInterval)
	defer ticker.Stop()

	if capRep, capErr := nftforward.DefaultCoordinator().GetCapability(w.ctx, false); capErr == nil || capRep.State != "" {
		_ = w.sendReport(map[string]any{"nftCapability": capRep})
		refreshCap = time.Now().Add(30 * time.Second)
	}

	for {
		select {
		case <-w.ctx.Done():
			return
		case <-done:
			return
		case <-ticker.C:
			// 检查连接状态
			w.connMutex.Lock()
			isConnected := w.connected
			w.connMutex.Unlock()

			if !isConnected {
				return
			}

			// 获取系统信息并发送
			sysInfo := w.collectSystemInfo()
			if err := w.sendReport(sysInfo); err != nil {
				fmt.Printf("❌ 发送系统信息失败: %v，准备重连\n", err)
				return
			}
			if w.control != nil && time.Now().After(refreshUsage) {
				for _, part := range w.control.Usage() {
					if err := w.sendReport(wire.Event{Usage: &part}); err != nil {
						return
					}
				}
				refreshUsage = time.Now().Add(5 * time.Second)
			}
			current, fifo := chainTargets(w.observed.sample(w.ctx, &w.workers, nftforward.DefaultCoordinator().BusinessTargets))
			if err := w.reportTargetChanges("chainBusinessTargets", previousTargets, current, false); err != nil {
				return
			}
			// Renew unchanged selections too, so a stalled reporter cannot leave
			// a permanent confirmation in the panel.
			renew := time.Now().After(refreshFIFO)
			currentVersions := nftforward.DefaultCoordinator().DomainVersions()
			if err := w.reportTargetChanges("chainDomainVersions", previousVersions, currentVersions, renew); err != nil {
				return
			}
			previousVersions = currentVersions
			if err := w.reportTargetChanges("chainFifoTargets", previousFIFO, fifo, renew); err != nil {
				return
			}
			if renew {
				refreshFIFO = time.Now().Add(10 * time.Second)
			}
			if time.Now().After(refreshCap) {
				if capRep, capErr := nftforward.DefaultCoordinator().GetCapability(w.ctx, false); capErr == nil || capRep.State != "" {
					_ = w.sendReport(map[string]any{"nftCapability": capRep})
				}
				refreshCap = time.Now().Add(30 * time.Second)
			}
			previousTargets, previousFIFO = current, fifo
		}
	}
}

// TCP and raw UDP may use separate services on the same exit node.
func chainTargets(observed map[string]string) (map[string]string, map[string]string) {
	targets := make(map[string]string)
	fifo := make(map[string]string)
	latest := make(map[string]time.Time)
	for name, svc := range registry.ServiceRegistry().GetAll() {
		if !strings.HasPrefix(name, "fcx_") {
			continue
		}
		// Keep native UDP and the companion TCP service separate.
		if src, ok := svc.(interface{ FIFOTarget() string }); ok {
			if address := src.FIFOTarget(); address != "" {
				fifo[name] = address
			}
		}
		observed, ok := svc.(interface{ LastBusinessTarget() (string, time.Time) })
		if !ok {
			continue
		}
		address, at := observed.LastBusinessTarget()
		endpoint := strings.TrimSuffix(name, "_udp")
		if address != "" && at.After(latest[endpoint]) {
			targets[endpoint], latest[endpoint] = address, at
		}
	}
	for k, v := range observed {
		if _, exists := targets[k]; !exists && v != "" {
			targets[k] = v
		}
	}
	for k, v := range nftforward.DefaultCoordinator().FIFOTargets() {
		fifo[k] = v
	}
	return targets, fifo
}

// Split changes into bounded frames. A new websocket starts with an empty
// baseline, so reconnects publish the full current state.
func (w *WebSocketReporter) reportTargetChanges(field string, previous, current map[string]string, renew bool) error {
	changes := make(map[string]string)
	for key, value := range current {
		if renew || previous[key] != value {
			changes[key] = value
		}
	}
	for key := range previous {
		if _, ok := current[key]; !ok {
			changes[key] = ""
		}
	}
	for len(changes) > 0 {
		batch := make(map[string]string)
		for key, value := range changes {
			batch[key] = value
			delete(changes, key)
			if len(batch) == 64 {
				break
			}
		}
		if err := w.sendReport(map[string]any{field: batch}); err != nil {
			return err
		}
	}
	return nil
}

// collectSystemInfo 收集系统信息
func (w *WebSocketReporter) collectSystemInfo() SystemInfo {
	networkStats := getNetworkStats()
	cpuInfo := getCPUInfo()
	memoryInfo := getMemoryInfo()

	input, output := service.UnconfirmedTraffic()
	return SystemInfo{
		WithheldInput: input, WithheldOutput: output,
		Uptime:           getUptime(),
		BytesReceived:    networkStats.BytesReceived,
		BytesTransmitted: networkStats.BytesTransmitted,
		CPUUsage:         cpuInfo.Usage,
		MemoryUsage:      memoryInfo.Usage,
	}
}

func (w *WebSocketReporter) sendReport(report any) error {
	w.connMutex.Lock()
	defer w.connMutex.Unlock()

	if w.conn == nil || !w.connected {
		return fmt.Errorf("连接未建立")
	}

	// 转换为JSON
	jsonData, err := json.Marshal(report)
	if err != nil {
		return fmt.Errorf("序列化系统信息失败: %v", err)
	}

	messageData, err := wire.Encode(w.aesCrypto, wire.NewReport(w.protocolSession, "event", jsonData), wire.ReplyLimit)
	if err != nil {
		return err
	}

	// 设置写入超时
	w.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))

	if err := w.conn.WriteMessage(websocket.TextMessage, messageData); err != nil {
		w.connected = false // 标记连接已断开
		return fmt.Errorf("写入消息失败: %v", err)
	}

	return nil
}

// receiveMessages 接收服务端发送的消息
func (w *WebSocketReporter) acceptControl(cmd CommandMessage) bool {
	w.connMutex.Lock()
	defer w.connMutex.Unlock()
	now := time.Now().UnixMilli()
	if cmd.RequestId == "" || w.protocolSession == "" || cmd.ControlSession != w.protocolSession ||
		cmd.IssuedAt < now-60000 || cmd.IssuedAt > now+60000 || w.seenControl == nil {
		return false
	}
	if _, seen := w.seenControl[cmd.RequestId]; seen {
		return false
	}
	if len(w.seenControl) >= 2048 {
		for id, until := range w.seenControl {
			if until < now {
				delete(w.seenControl, id)
			}
		}
		if len(w.seenControl) >= 8192 {
			return false
		}
	}
	w.seenControl[cmd.RequestId] = cmd.IssuedAt + 60000
	return true
}

// Keep slow diagnostics separate from deployment preflight and lease control.
func (w *WebSocketReporter) dispatchCommand(cmd CommandMessage) {
	busy := func() {
		w.sendResponse(CommandResponse{Type: wire.ResponseType(cmd.Type), RequestId: cmd.RequestId, ControlSession: cmd.ControlSession, ErrorKind: "BUSY", Success: false, Message: "节点配置任务繁忙"})
	}
	op, ok := wire.Lookup(cmd.Type)
	if !ok {
		return
	}
	var worker *boundedProbeDispatcher
	switch op.Lane {
	case wire.NftChangeLane:
		if !w.nftChanges.trySubmit(func() { w.routeCommand(cmd) }, busy) {
			busy()
		}
		return
	case wire.NftControlLane:
		worker = w.nftControl
	case wire.NftCheckLane:
		worker = w.nftChecks
	case wire.NftDiagnosticLane:
		worker = w.nftDiagnostics
	}
	if worker != nil {
		if !worker.trySubmit(func() { w.routeCommand(cmd) }) {
			busy()
		}
		return
	}
	if op.Lane == wire.ServiceLane {
		if !w.serviceChanges.trySubmit(func() {
			w.routeCommand(cmd)
			w.connMutex.Lock()
			refresh := w.checkingTransfer && cmd.ControlSession == w.protocolSession
			w.connMutex.Unlock()
			if refresh {
				service.RequestInventory()
			}
		}, busy) {
			busy()
		}
		return
	}
	if !w.probeDispatcher.trySubmit(func() { w.routeCommand(cmd) }) {
		w.sendResponse(CommandResponse{
			Type: wire.ResponseType(cmd.Type), RequestId: cmd.RequestId, ControlSession: cmd.ControlSession,
			ErrorKind: "probeBusy", Success: false, Message: "节点探测并发已满，请稍后重试",
			Data: TcpPingResponse{Success: false, ErrorMessage: "节点探测并发已满，请稍后重试"},
		})
	}
}

// routeCommand 路由命令到对应的处理函数
func (w *WebSocketReporter) routeCommand(cmd CommandMessage) {
	if op, ok := wire.Lookup(cmd.Type); ok && (op.Mutating || cmd.Type == "SyncAuthority" || cmd.Type == "RestrictAuthority") {
		w.mutations.RLock()
		defer w.mutations.RUnlock()
		if w.ctx != nil && w.ctx.Err() != nil {
			return
		}
	}
	if cmd.ControlSession != "" {
		w.connMutex.Lock()
		current := cmd.ControlSession == w.protocolSession
		w.connMutex.Unlock()
		if !current {
			return
		}
	}
	if op, ok := wire.Lookup(cmd.Type); ok && op.Lane != wire.ProbeLane {
		fmt.Printf("收到节点命令 %s 请求 %s\n", cmd.Type, cmd.RequestId)
	}
	var err error
	response := CommandResponse{Type: wire.ResponseType(cmd.Type)}

	// 传递 requestId
	response.RequestId = cmd.RequestId
	response.ControlSession = cmd.ControlSession

	w.connMutex.Lock()
	ctrl := w.control
	w.connMutex.Unlock()
	if ctrl != nil && !ctrl.CanSend(cmd) {
		response.Message = "尚未完成该范围的核对"
		response.ErrorKind = "RECONCILING"
		w.sendResponse(response)
		return
	}
	switch cmd.Type {
	case "ReclaimAuthority":
		var req wire.ReclaimAuthority
		if ctrl == nil || wire.Convert(cmd.Data, &req) != nil {
			err = wire.ErrInvalid
		} else {
			response.Data, err = ctrl.Reclaim(cmd.ControlSession, cmd.GateRev, req)
		}
	case "SyncAuthority":
		var req wire.SyncAuthority
		if ctrl == nil || wire.Convert(cmd.Data, &req) != nil {
			err = wire.ErrInvalid
		} else {
			response.Data, err = ctrl.Sync(cmd.ControlSession, req)
		}
	case "RestrictAuthority":
		var req wire.RestrictAuthority
		if ctrl == nil || wire.Convert(cmd.Data, &req) != nil {
			err = wire.ErrInvalid
		} else {
			response.Data, err = ctrl.Restrict(cmd.ControlSession, req)
		}
	// Service 相关命令
	case "AddService":
		err = w.handleAddService(cmd.Data)

	case "UpdateService":
		err = w.handleUpdateService(cmd.Data)

	case "DeleteService":
		err = w.handleDeleteService(cmd.Data)

	case "ConfirmPause":
		var req pauseServicesRequest
		raw, encodeErr := json.Marshal(cmd.Data)
		err = encodeErr
		if err == nil {
			err = json.Unmarshal(raw, &req)
		}
		var states map[string]string
		if err == nil {
			states, err = servicestate.ConfirmPause(req.Services)
		}

		response.Data = states
	case "PauseService", "ResumeService":
		if cmd.ScopeKey == gost.LocalScope {
			// Admission of a pre-existing local listener is a runtime
			// decision. Never store it as a permanent start instruction.
			var q gost.ResumeServicesRequest
			if ctrl == nil || wire.Convert(cmd.Data, &q) != nil || q.Limiter != nil {
				err = wire.ErrRestricted
				break
			}
			for _, name := range q.Services {
				if !gost.IsLocal(name) {
					err = wire.ErrRestricted
					break
				}
			}
			if err != nil {
				break
			}
			if cmd.Type == "PauseService" {
				err = servicestate.Change("pause", nil, q.Services, false)
			} else {
				err = servicestate.Change("resume", nil, q.Services, false)
				if err == nil {
					response.Data = map[string]string{"status": "resumed"}
				}
			}
		} else if cmd.Type == "PauseService" {
			err = w.handlePauseService(cmd.Data)
		} else {
			response.Data, err = w.handleResumeService(cmd.Data)
		}

	// Chain 相关命令
	case "AddChains":
		err = persistAuxiliary(cmd.Type, func() error { return w.handleAddChain(cmd.Data) })

	case "UpdateChains":
		err = persistAuxiliary(cmd.Type, func() error { return w.handleUpdateChain(cmd.Data) })

	case "DeleteChains":
		err = persistAuxiliary(cmd.Type, func() error { return w.handleDeleteChain(cmd.Data) })

	case "AddAuthers":
		err = persistAuxiliary(cmd.Type, func() error { return w.handleAddAuther(cmd.Data) })

	case "DeleteAuthers":
		err = persistAuxiliary(cmd.Type, func() error { return w.handleDeleteAuther(cmd.Data) })

	// Limiter 相关命令
	case "AddLimiters":
		err = persistAuxiliary(cmd.Type, func() error { return w.handleAddLimiter(cmd.Data) })

	case "UpdateLimiters":
		err = persistAuxiliary(cmd.Type, func() error { return w.handleUpdateLimiter(cmd.Data) })

	case "DeleteLimiters":
		err = persistAuxiliary(cmd.Type, func() error { return w.handleDeleteLimiter(cmd.Data) })

	// TCP Ping 诊断命令
	case "TcpPing":
		var tcpPingResult TcpPingResponse
		tcpPingResult, err = w.handleTcpPing(cmd.Data)

		response.Data = tcpPingResult
	case "PrepareChainSegmentV1", "ProbeChainSegmentV1":

		response.Data, err = handleSegment(w.ctx, cmd.Type, cmd.Data)
		if errors.Is(err, segment.Busy) {
			response.ErrorKind = "probeBusy"
		}
	case "QuicUdpProbe":

		response.Data, err = w.handleQuicUdpProbe(cmd.Data)
	case "UdpStunProbe":

		response.Data, err = w.handleUdpStunProbe(cmd.Data)
	case "PrepareForwardUdpStun":

		response.Data, err = prepareForwardUdpStun(cmd.Data)
	case "ForwardUdpStun":

		response.Data, err = w.handleForwardUdpStun(cmd.Data)
	case "ForwardTargetHealthStatus":

		response.Data, err = forwardTargetHealthStatus(cmd.Data)

	// Protocol blocking switches
	case "SetProtocol":
		var applied nftforward.ProtocolState
		err = w.applyProtocol(cmd.Data, cmd.ControlSession, &applied)
		if applied.Status != "" {
			response.Data = wire.ProtocolAck{State: applied}
		}

	// nftables forwarding control & probe commands
	case "NftVerifyCapability":

		var rep nftforward.CapabilityReport
		rep, err = nftforward.DefaultCoordinator().GetCapability(w.ctx, true)
		response.Data = rep
		if err == nil {
			_ = w.sendReport(map[string]any{"nftCapability": rep})
		}
	case "NftDomainStatus", "NftDiagnoseTarget":

		raw, e := json.Marshal(cmd.Data)
		if e != nil {
			err = errors.New("invalid domain request")
			break
		}
		if cmd.Type == "NftDomainStatus" {
			var q nftforward.DomainQuery
			if err = json.Unmarshal(raw, &q); err == nil {
				response.Data, err = nftforward.DefaultCoordinator().DomainStatus(q)
			}
		} else {
			var r nftforward.DiagnosticRequest
			if err = json.Unmarshal(raw, &r); err == nil {
				response.Data, err = nftforward.DefaultCoordinator().Diagnose(w.ctx, r)
			}
		}
	case "NftCheckDomainTargets":

		var check nftforward.DomainCheck
		data, decode := json.Marshal(cmd.Data)
		if decode != nil || json.Unmarshal(data, &check) != nil {
			err = errors.New("invalid DNS check")
		} else {
			response.Data = nftforward.DefaultCoordinator().CheckDomainTargets(w.ctx, check)
		}
	case "NftUpdateRuntimeConfig":

		var config nftforward.RuntimeConfig
		data, decode := json.Marshal(cmd.Data)
		if decode != nil || json.Unmarshal(data, &config) != nil {
			err = errors.New("invalid runtime configuration")
		} else {
			response.Data, err = nftforward.DefaultCoordinator().UpdateRuntimeConfig(config)
		}
	case "NftClockSync":

		response.Data, err = w.handleNftClockSync(cmd.Data)
	case "NftPreparePlan", "NftActivatePlan", "NftInspectPlan", "NftAbortPlan", "NftRetirePlan", "NftFenceService", "NftRenewLease":

		response.Data, err = w.handleNftPlanCommand(cmd.Type, cmd.Data)
	case "NftProbeTcpSegment", "NftProbeTcpChain":

		response.Data, err = w.handleNftTcpProbe(cmd.Type, cmd.Data)

	default:
		err = fmt.Errorf("未知命令类型: %s", cmd.Type)
		response.Type = "UnknownCommandResponse"
	}

	// 发送响应
	if err != nil {
		response.Success = false
		if (cmd.Type == "QuicUdpProbe" || cmd.Type == "UdpStunProbe") && segmentDataFailure(err) {
			response.Data = wire.ProbeReply{Success: new(bool), DataFailure: true}
		}
		if errors.Is(err, service.ErrTailUnconfirmed) {
			response.ErrorKind = wire.TailUnconfirmed
		} else if errors.Is(err, servicestate.ErrLimiterMissing) {
			response.ErrorKind = "limiterMissing"
		} else if errors.Is(err, servicestate.ErrMissing) {
			response.ErrorKind = "missing"
		} else if strings.HasPrefix(cmd.Type, "Nft") {
			if receipt, ok := response.Data.(nftforward.PlanReceipt); ok && !receipt.Success && receipt.FailureCode != "" {
				response.ErrorKind = receipt.FailureCode
			}
		}
		response.Message = err.Error()
	} else {
		response.Success = true
		response.Message = "OK"
	}

	w.sendResponse(response)
}

// Service 命令处理函数
func (w *WebSocketReporter) handleAddService(data interface{}) error {
	// 将 interface{} 转换为 JSON 再解析为具体类型
	jsonData, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("序列化数据失败: %v", err)
	}

	var services []config.ServiceConfig
	if err := json.Unmarshal(jsonData, &services); err != nil {
		return fmt.Errorf("解析服务配置失败: %v", err)
	}

	req := createServicesRequest{Data: services}
	return createServices(req)
}

func (w *WebSocketReporter) handleUpdateService(data interface{}) error {
	jsonData, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("序列化数据失败: %v", err)
	}

	var services []config.ServiceConfig
	if err := json.Unmarshal(jsonData, &services); err != nil {
		return fmt.Errorf("解析服务配置失败: %v", err)
	}

	req := updateServicesRequest{Data: services}
	return updateServices(req)
}

func (w *WebSocketReporter) handleDeleteService(data interface{}) error {
	jsonData, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("序列化数据失败: %v", err)
	}

	var req deleteServicesRequest
	if err := json.Unmarshal(jsonData, &req); err != nil {
		return fmt.Errorf("解析删除请求失败: %v", err)
	}

	if !req.UDPHandoff {
		if err := deleteServices(req); err != nil {
			return err
		}
		for _, name := range req.Services {
			w.handoffTails.Delete(name)
		}
		return nil
	}
	var snapshot *nftforward.UDPHandoff
	var serviceName string
	err = servicestate.DeleteForHandoff(req.Services, func(name string) {
		serviceName = name
		snapshot = nftforward.CaptureUDPHandoff(registry.ServiceRegistry().Get(name))
	}, func(name string, t *service.TrafficTail) { w.handoffTails.Store(name, t) })
	if err == nil && snapshot != nil {
		w.udpHandoffs.Store(serviceName, snapshot)
		time.AfterFunc(nftforward.UDPHandoffTTL, func() { w.udpHandoffs.CompareAndDelete(serviceName, snapshot) })
	}
	if err != nil {
		return err
	}
	// Network I/O stays outside the registry lock. Retrying a deletion can
	// settle a known rollback even after the listener itself is gone.
	ctx, cancel := context.WithTimeout(w.ctx, 6*time.Second)
	defer cancel()
	var first error
	for _, name := range req.Services {
		if val, ok := w.handoffTails.Load(name); ok {
			if e := val.(*service.TrafficTail).Flush(ctx); e == nil {
				w.handoffTails.CompareAndDelete(name, val)
			} else if first == nil || errors.Is(e, service.ErrTailUnconfirmed) {
				first = e
			}
		}
	}
	return first
}

func (w *WebSocketReporter) handlePauseService(data interface{}) error {
	jsonData, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("序列化数据失败: %v", err)
	}

	var req pauseServicesRequest
	if err := json.Unmarshal(jsonData, &req); err != nil {
		return fmt.Errorf("解析暂停请求失败: %v", err)
	}

	return pauseServices(req)
}

func (w *WebSocketReporter) handleResumeService(data interface{}) (map[string]string, error) {
	jsonData, err := json.Marshal(data)
	if err != nil {
		return nil, fmt.Errorf("序列化数据失败: %v", err)
	}
	var req resumeServicesRequest
	if err := json.Unmarshal(jsonData, &req); err != nil {
		return nil, fmt.Errorf("解析恢复请求失败: %v", err)
	}
	if err := resumeServices(req); err != nil {
		return nil, err
	}
	if req.Limiter == nil {
		return map[string]string{"status": "resumed"}, nil
	}
	return map[string]string{"limiter": *req.Limiter}, nil
}

// Chain 命令处理函数
func (w *WebSocketReporter) handleAddChain(data interface{}) error {
	jsonData, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("序列化数据失败: %v", err)
	}

	var chainConfig config.ChainConfig
	if err := json.Unmarshal(jsonData, &chainConfig); err != nil {
		return fmt.Errorf("解析链配置失败: %v", err)
	}

	req := createChainRequest{Data: chainConfig}
	return createChain(req)
}

func (w *WebSocketReporter) handleUpdateChain(data interface{}) error {
	jsonData, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("序列化数据失败: %v", err)
	}

	var req updateChainRequest
	if err := json.Unmarshal(jsonData, &req); err != nil {
		return err
	}
	if req.Chain == "" || req.Data.Name != req.Chain {
		return errors.New("invalid chain name")
	}
	return updateChain(req)
}

func (w *WebSocketReporter) handleDeleteChain(data interface{}) error {
	var req deleteChainRequest
	if err := wire.Convert(data, &req); err != nil {
		return err
	}
	if req.Chain == "" {
		return errors.New("invalid chain name")
	}
	return deleteChain(req)
}

func (w *WebSocketReporter) handleAddAuther(data interface{}) error {
	jsonData, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("序列化认证器配置失败: %v", err)
	}
	var cfg config.AutherConfig
	if err := json.Unmarshal(jsonData, &cfg); err != nil {
		return fmt.Errorf("解析认证器配置失败: %v", err)
	}
	return createAuther(createAutherRequest{Data: cfg})
}

func (w *WebSocketReporter) handleDeleteAuther(data interface{}) error {
	jsonData, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("序列化认证器删除请求失败: %v", err)
	}
	var req deleteAutherRequest
	if err := json.Unmarshal(jsonData, &req); err != nil {
		return fmt.Errorf("解析认证器删除请求失败: %v", err)
	}
	return deleteAuther(req)
}

// Limiter 命令处理函数
func (w *WebSocketReporter) handleAddLimiter(data interface{}) error {
	jsonData, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("序列化数据失败: %v", err)
	}

	var limiterConfig config.LimiterConfig
	if err := json.Unmarshal(jsonData, &limiterConfig); err != nil {
		return fmt.Errorf("解析限流器配置失败: %v", err)
	}

	req := createLimiterRequest{Data: limiterConfig}
	return createLimiter(req)
}

func (w *WebSocketReporter) handleUpdateLimiter(data interface{}) error {
	jsonData, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("序列化数据失败: %v", err)
	}

	var req updateLimiterRequest
	if err := json.Unmarshal(jsonData, &req); err != nil {
		return err
	}
	if req.Limiter == "" || req.Data.Name != req.Limiter {
		return errors.New("invalid limiter name")
	}
	return updateLimiter(req)
}

func (w *WebSocketReporter) handleDeleteLimiter(data interface{}) error {
	var req deleteLimiterRequest
	if err := wire.Convert(data, &req); err != nil {
		return err
	}
	if req.Limiter == "" {
		return errors.New("invalid limiter name")
	}
	return deleteLimiter(req)
}

type localProtocolConfig struct {
	Addr, Secret     string
	Http, Tls, Socks int
}

// Called with protocolUpdateMu held. Missing flags on old nodes mean off.
// Never merge a patch into malformed or externally replaced credentials.
func (w *WebSocketReporter) readProtocolConfig() (localProtocolConfig, map[string]json.RawMessage, error) {
	var cfg localProtocolConfig
	var values map[string]json.RawMessage
	raw, err := os.ReadFile("config.json")
	if err != nil {
		return cfg, nil, err
	}
	if json.Unmarshal(raw, &cfg) != nil || json.Unmarshal(raw, &values) != nil ||
		cfg.Secret == "" || cfg.Secret != w.secret || strings.TrimSpace(cfg.Addr) == "" || cfg.Addr != w.addr {
		return cfg, nil, errors.New("config.json 无效或节点凭据与当前连接不一致")
	}
	for _, key := range []string{"http", "tls", "socks"} {
		if v, ok := values[key]; ok && string(v) != "0" && string(v) != "1" {
			return cfg, nil, fmt.Errorf("config.json 中 %s 必须为 0 或 1", key)
		}
	}
	if service.ValidateProtocolFlags(cfg.Http, cfg.Tls, cfg.Socks) != nil || service.ProtocolMask() != cfg.Http|cfg.Tls<<1|cfg.Socks<<2 {
		return cfg, nil, errors.New("config.json 与当前协议设置不一致，请核对后重启节点")
	}
	return cfg, values, nil
}

func (w *WebSocketReporter) applyProtocol(data interface{}, session string, applied *nftforward.ProtocolState) error {
	jsonData, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("序列化协议设置失败: %v", err)
	}

	// 支持 {"http":0/1, "tls":0/1, "socks":0/1}
	var req wire.ProtocolPatch
	if err := json.Unmarshal(jsonData, &req); err != nil {
		return fmt.Errorf("解析协议设置失败: %v", err)
	}

	var patch map[string]json.RawMessage
	if json.Unmarshal(jsonData, &patch) != nil || len(patch) == 0 {
		return errors.New("协议设置为空")
	}
	for k, val := range patch {
		if (k != "http" && k != "tls" && k != "socks") || string(val) == "null" {
			return errors.New("无效的协议设置")
		}
	}
	protocolUpdateMu.Lock()
	defer protocolUpdateMu.Unlock()
	cfg, values, err := w.readProtocolConfig()
	if err != nil {
		return err
	}
	flags := [3]int{cfg.Http, cfg.Tls, cfg.Socks}
	for i, key := range []string{"http", "tls", "socks"} {
		if val := []*int{req.HTTP, req.TLS, req.SOCKS}[i]; val != nil {
			flags[i] = *val
		}
		values[key] = json.RawMessage(strconv.Itoa(flags[i]))
	}
	if err = service.ValidateProtocolFlags(flags[0], flags[1], flags[2]); err != nil {
		return err
	}
	encoded, err := json.Marshal(values)
	if err != nil {
		return err
	}
	ctx := w.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	mask := flags[0] | flags[1]<<1 | flags[2]<<2
	*applied, err = nftforward.DefaultCoordinator().UpdateProtocol(ctx, session, mask, func() error {
		if err := config.AtomicWrite("config.json", func(out io.Writer) error { _, err := out.Write(encoded); return err }); err != nil {
			return err
		}
		service.SetProtocolBlock(flags[0], flags[1], flags[2])
		return nil
	})
	return err
}

var protocolUpdateMu sync.Mutex

// sendResponse 发送响应消息到服务端
func (w *WebSocketReporter) sendResponse(response CommandResponse) {
	w.connMutex.Lock()
	defer w.connMutex.Unlock()

	if w.conn == nil || !w.connected {
		fmt.Printf("❌ 无法发送响应：连接未建立\n")
		return
	}

	if response.ControlSession != w.protocolSession {
		return
	}
	response.WireMajor = wire.Major
	response.IssuedAt = time.Now().UnixMilli()
	messageData, err := wire.Encode(w.aesCrypto, response, wire.ReplyLimit)
	if err != nil {
		return
	}
	timeout := 5 * time.Second
	w.conn.SetWriteDeadline(time.Now().Add(timeout))
	if err := w.conn.WriteMessage(websocket.TextMessage, messageData); err != nil {
		fmt.Printf("❌ 发送响应失败: %v\n", err)
		w.connected = false
	}
}

// sendErrorResponse 发送错误响应
// getUptime 获取系统开机时间（秒）
func getUptime() uint64 {
	uptime, err := host.Uptime()
	if err != nil {
		return 0
	}
	return uptime
}

// getNetworkStats 获取网络统计信息
func getNetworkStats() NetworkStats {
	var stats NetworkStats

	ioCounters, err := psnet.IOCounters(true)
	if err != nil {
		fmt.Printf("获取网络统计失败: %v\n", err)
		return stats
	}

	// 汇总所有非回环接口的流量
	for _, io := range ioCounters {
		// 跳过回环接口
		if io.Name == "lo" || strings.HasPrefix(io.Name, "lo") {
			continue
		}

		stats.BytesReceived += io.BytesRecv
		stats.BytesTransmitted += io.BytesSent
	}

	return stats
}

// getCPUInfo 获取CPU信息
func getCPUInfo() CPUInfo {
	var cpuInfo CPUInfo

	// 获取CPU使用率
	percentages, err := cpu.Percent(0, false)
	if err == nil && len(percentages) > 0 {
		cpuInfo.Usage = percentages[0]
	}

	return cpuInfo
}

// getMemoryInfo 获取内存信息
func getMemoryInfo() MemoryInfo {
	var memInfo MemoryInfo

	vmStat, err := mem.VirtualMemory()
	if err != nil {
		return memInfo
	}

	memInfo.Usage = vmStat.UsedPercent

	return memInfo
}

func (w *WebSocketReporter) handleUdpStunProbe(data interface{}) (interface{}, error) {
	var request wire.STUNProbeRequest
	jsonData, err := json.Marshal(data)
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(jsonData, &request); err != nil {
		return nil, fmt.Errorf("UDP STUN 探测请求无效")
	}
	host, portText, err := net.SplitHostPort(request.Address)
	port, portErr := strconv.Atoi(portText)
	if err != nil || host == "" || portErr != nil || port < 1 || port > 65535 {
		return nil, fmt.Errorf("UDP STUN 探测中继地址无效")
	}
	if request.Timeout < 1000 || request.Timeout > 5000 {
		return nil, fmt.Errorf("UDP STUN 探测超时必须在 1 至 5 秒之间")
	}
	if request.TargetIndex < 0 || request.TargetIndex >= 16 {
		return nil, fmt.Errorf("UDP 回显探测目标索引超出范围")
	}
	key, err := stunprobe.ParseKey(request.Key)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(w.ctx, time.Duration(request.Timeout)*time.Millisecond)
	defer cancel()
	elapsed, err := stunprobe.ProbeTarget(ctx, request.Address, key, request.TargetIndex)
	if err != nil {
		if request.Mode == "udp_echo" {
			if timeout, ok := err.(net.Error); ok && timeout.Timeout() {
				return nil, fmt.Errorf("未收到目标服务器的 UDP 回显（探测超时，请检查目标端口服务状态与密钥）: %w", err)
			}
			return nil, fmt.Errorf("UDP 回显探测失败：%w", err)
		}
		if timeout, ok := err.(net.Error); ok && timeout.Timeout() {
			return nil, fmt.Errorf("未收到 Google STUN 应答（探测超时）: %w", err)
		}
		return nil, fmt.Errorf("UDP STUN 探测失败：%w", err)
	}
	return probeTiming(elapsed), nil
}

// handleTcpPing 处理TCP ping诊断命令
func (w *WebSocketReporter) handleTcpPing(data interface{}) (TcpPingResponse, error) {
	jsonData, err := json.Marshal(data)
	if err != nil {
		return TcpPingResponse{}, fmt.Errorf("序列化TCP ping数据失败: %v", err)
	}

	var req TcpPingRequest
	if err := json.Unmarshal(jsonData, &req); err != nil {
		return TcpPingResponse{}, fmt.Errorf("解析TCP ping请求失败: %v", err)
	}

	// 验证IP地址格式
	if net.ParseIP(req.IP) == nil && !isValidHostname(req.IP) {
		return TcpPingResponse{
			IP:           req.IP,
			Port:         req.Port,
			Success:      false,
			ErrorMessage: "无效的IP地址或主机名",
			RequestId:    req.RequestId,
		}, nil
	}

	// 验证端口范围
	if req.Port <= 0 || req.Port > 65535 {
		return TcpPingResponse{
			IP:           req.IP,
			Port:         req.Port,
			Success:      false,
			ErrorMessage: "无效的端口号，范围应为1-65535",
			RequestId:    req.RequestId,
		}, nil
	}

	// 设置默认值
	if req.Count <= 0 {
		req.Count = 4
	}
	if req.Timeout <= 0 {
		req.Timeout = 5000 // 默认5秒超时
	}

	if req.Count > 10 || req.Timeout > 10000 {
		return TcpPingResponse{}, fmt.Errorf("探测次数或超时超出范围")
	}
	ctx, cancel := context.WithTimeout(w.ctx, 30*time.Second)
	defer cancel()
	// 转发链健康检查采用单次端到端 TCP 建连探测；普通诊断保持原有多次直连行为。
	var avgTime, packetLoss float64
	if req.Chain != "" {
		if registry.ChainRegistry().Get(req.Chain) == nil {
			return TcpPingResponse{Inconclusive: true, ErrorMessage: "转发链不存在"}, nil
		}
		avgTime, err = tcpPingThroughChain(ctx, req.Chain, req.IP, req.Port, req.Timeout)
		if err == nil {
			packetLoss = 0
		} else {
			packetLoss = 100
		}
	} else {
		ip := req.IP
		if req.TargetPolicy != nil {
			addr, err := req.TargetPolicy.Pin(ctx, net.JoinHostPort(ip, strconv.Itoa(req.Port)))
			if err != nil {
				return TcpPingResponse{Inconclusive: true, ErrorMessage: "目标不可用"}, nil
			}
			ip, _, _ = net.SplitHostPort(addr)
		}
		avgTime, packetLoss, err = tcpPingHost(ctx, ip, req.Port, req.Count, req.Timeout)
	}

	response := TcpPingResponse{
		IP:        req.IP,
		Port:      req.Port,
		RequestId: req.RequestId,
	}

	if err != nil {
		response.Success = false
		response.ErrorMessage = err.Error()
	} else {
		response.Success = true
		response.AverageTime = avgTime
		response.PacketLoss = packetLoss
	}

	return response, nil
}

func tcpPingThroughChain(parent context.Context, chainName, host string, port, timeoutMs int) (float64, error) {
	ch := registry.ChainRegistry().Get(chainName)
	if ch == nil {
		return 0, fmt.Errorf("转发链不存在: %s", chainName)
	}
	address := net.JoinHostPort(host, strconv.Itoa(port))
	ctx, cancel := context.WithTimeout(parent, time.Duration(timeoutMs)*time.Millisecond)
	defer cancel()
	route := ch.Route(ctx, "tcp", address)
	if route == nil {
		return 0, fmt.Errorf("转发链没有可用路由: %s", chainName)
	}
	started := time.Now()
	conn, err := dialProbeContext(ctx, func(ctx context.Context) (net.Conn, error) {
		return route.Dial(ctx, "tcp", address)
	})
	if err != nil {
		return 0, err
	}
	_ = conn.Close()
	return float64(time.Since(started).Microseconds()) / 1000, nil
}

// tcpPingHost 执行TCP连接测试，返回平均连接时间和失败率
func tcpPingHost(ctx context.Context, ip string, port int, count int, timeoutMs int) (float64, float64, error) {
	var totalTime float64
	var successCount int

	timeout := time.Duration(timeoutMs) * time.Millisecond

	// 使用net.JoinHostPort来正确处理IPv4、IPv6和域名
	// 它会自动为IPv6地址添加方括号
	target := net.JoinHostPort(ip, fmt.Sprintf("%d", port))

	fmt.Printf("🔍 开始TCP ping测试: %s，次数: %d，超时: %dms\n", target, count, timeoutMs)

	// 如果是域名，先解析一次DNS，避免每次连接都重新解析导致延迟累加
	if net.ParseIP(ip) == nil {
		// 是域名，需要解析
		fmt.Printf("🔍 检测到域名，正在解析DNS...\n")
		dnsStart := time.Now()

		addrs, err := net.DefaultResolver.LookupHost(ctx, ip)
		dnsDuration := time.Since(dnsStart)

		if err != nil {
			return 0, 100.0, fmt.Errorf("DNS解析失败: %v", err)
		}
		if len(addrs) == 0 {
			return 0, 100.0, fmt.Errorf("DNS解析未返回任何IP地址")
		}

		fmt.Printf("✅ DNS解析完成 (%.2fms)，解析到 %d 个IP: %v\n",
			dnsDuration.Seconds()*1000, len(addrs), addrs)

		// 使用第一个解析到的IP进行测试
		target = net.JoinHostPort(addrs[0], fmt.Sprintf("%d", port))
		fmt.Printf("🎯 使用IP地址进行测试: %s\n", target)
	} else {
		fmt.Printf("🎯 使用IP地址进行测试: %s\n", target)
	}

	for i := 0; i < count; i++ {
		start := time.Now()

		// 创建带超时的TCP连接
		conn, err := (&net.Dialer{Timeout: timeout}).DialContext(ctx, "tcp", target)

		elapsed := time.Since(start)

		if err != nil {
			fmt.Printf("  第%d次连接失败: %v (%.2fms)\n", i+1, err, elapsed.Seconds()*1000)
		} else {
			fmt.Printf("  第%d次连接成功: %.2fms\n", i+1, elapsed.Seconds()*1000)
			conn.Close()
			totalTime += elapsed.Seconds() * 1000 // 转换为毫秒
			successCount++
		}

		// 如果不是最后一次，等待一下再进行下次测试
		if i < count-1 {
			select {
			case <-ctx.Done():
				return 0, 100, ctx.Err()
			case <-time.After(100 * time.Millisecond):
			}
		}
	}

	if successCount == 0 {
		return 0, 100.0, fmt.Errorf("所有TCP连接尝试都失败")
	}

	avgTime := totalTime / float64(successCount)
	packetLoss := float64(count-successCount) / float64(count) * 100

	fmt.Printf("✅ TCP ping完成: 平均连接时间 %.2fms，失败率 %.1f%%\n", avgTime, packetLoss)

	return avgTime, packetLoss, nil
}

// isValidHostname 验证主机名格式
func isValidHostname(hostname string) bool {
	labels := strings.TrimSuffix(hostname, ".")
	if len(labels) > 253 {
		return false
	}
	for _, label := range strings.Split(labels, ".") {
		if !dnsLabel.MatchString(label) {
			return false
		}
	}
	return true
}

func (w *WebSocketReporter) handleNftClockSync(data interface{}) (interface{}, error) {
	raw, err := json.Marshal(data)
	if err != nil {
		return nil, err
	}
	var req nftforward.PlanRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, fmt.Errorf("invalid nft clock sync request: %w", err)
	}
	receipt := nftforward.DefaultCoordinator().ClockSync(req)
	if !receipt.Success {
		msg := receipt.Message
		if msg == "" {
			msg = "clock sync rejected"
		}
		return receipt, errors.New(msg)
	}
	return receipt, nil
}

func (w *WebSocketReporter) handleNftPlanCommand(cmdType string, data interface{}) (interface{}, error) {
	raw, err := json.Marshal(data)
	if err != nil {
		return nil, err
	}
	var req nftforward.PlanRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, fmt.Errorf("invalid nft plan request: %w", err)
	}
	if req.Schema >= 2 && ((cmdType == "NftPreparePlan" && req.Action != "prepare") || (cmdType == "NftActivatePlan" && req.Action != "activate")) {
		return nil, errors.New("nft command/action mismatch")
	}
	if (cmdType == "NftPreparePlan" || cmdType == "NftActivatePlan") && req.PlanDigest != "" {
		var fields map[string]any
		if err := wire.Decode(raw, &fields); err != nil {
			return nil, err
		}
		if req.PlanDigest != nftforward.WirePlanDigest(req.Action, req.Revision, req.PolicyEpoch, fields["items"]) || req.PlanDigest != req.RequestDigest {
			return nil, errors.New("plan digest mismatch")
		}
	}
	coord := nftforward.DefaultCoordinator()
	if req.Schema != 2 {
		return nil, wire.ErrInvalid
	}
	var receipt nftforward.PlanReceipt
	switch cmdType {
	case "NftPreparePlan":
		receipt = coord.PreparePlan(w.ctx, req)
	case "NftActivatePlan":
		receipt = coord.ActivatePlan(w.ctx, req)
		if receipt.Success {
			for _, item := range req.Items {
				if item.Transport != "udp" || item.Paused || item.Draining {
					continue
				}
				if pending, ok := w.udpHandoffs.LoadAndDelete(item.ServiceName); ok {
					_ = servicestate.WithConfigLock(func() error {
						if registry.ServiceRegistry().Get(item.ServiceName) == nil {
							pending.(*nftforward.UDPHandoff).Complete(w.ctx, item)
						}
						return nil
					})
				}
			}
		}
	case "NftInspectPlan":
		receipt = coord.InspectPlan(w.ctx, req)
	case "NftAbortPlan":
		receipt = coord.AbortPlan(w.ctx, req)
	case "NftRetirePlan":
		receipt = coord.RetirePlan(w.ctx, req)
	case "NftFenceService":
		receipt = coord.FenceService(w.ctx, req)
	case "NftRenewLease":
		receipt = coord.RenewLease(w.ctx, req)
	default:
		return nil, fmt.Errorf("unsupported nft command: %s", cmdType)
	}
	if receipt.Success && req.PlanDigest != "" && (cmdType == "NftPreparePlan" || cmdType == "NftActivatePlan") {
		receipt.BindReadback()
	}
	if !receipt.Success {
		msg := receipt.Message
		if msg == "" {
			msg = receipt.FailureCode
		}
		if msg == "" {
			msg = "nft plan command failed"
		}
		return receipt, errors.New(msg)
	}
	return receipt, nil
}

func (w *WebSocketReporter) handleNftTcpProbe(cmdType string, data interface{}) (interface{}, error) {
	raw, err := json.Marshal(data)
	if err != nil {
		return nil, err
	}
	var req wire.NFTProbeCommand
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, fmt.Errorf("invalid nft tcp probe request: %w", err)
	}
	switch req.Action {
	case "issue":
		if cmdType != "NftProbeTcpSegment" || (req.AllowedKind != "TCP_LOCAL" && req.AllowedKind != "TCP_CHAIN") {
			return nil, errors.New("invalid probe grant")
		}
		hasNext := req.NextHost != "" || req.NextPort != 0
		hasTarget := req.TargetHost != "" || req.TargetPort != 0
		if (req.AllowedKind == "TCP_LOCAL" && (hasNext || hasTarget)) || (req.AllowedKind == "TCP_CHAIN" && hasNext == hasTarget) {
			return nil, errors.New("invalid grant destination")
		}
	case "probeLocal":
		if cmdType != "NftProbeTcpSegment" || req.Ticket == "" {
			return nil, errors.New("invalid local probe")
		}
	case "probeChain":
		if cmdType != "NftProbeTcpChain" || req.Ticket == "" {
			return nil, errors.New("invalid chain probe")
		}
	default:
		return nil, errors.New("invalid probe action")
	}
	if err := nftforward.DefaultCoordinator().ValidateProbeScope(req.Scope, req.ListenPort, req.Action == "issue"); err != nil {
		return nil, err
	}
	if req.Action != "issue" {
		if err := nftforward.ValidateProbeDestination(req.Addr); err != nil {
			return nil, err
		}
	}
	srv := nftforward.DefaultCoordinator().TcpProbeServer()
	if req.Action == "issue" {
		ticket, err := nftforward.DefaultCoordinator().IssueTcpGrant(req.Domain, nftforward.TcpProbeGrant{
			Scope:       req.Scope,
			Ticket:      req.Ticket,
			ListenPort:  req.ListenPort,
			AllowedKind: req.AllowedKind,
			NextHost:    req.NextHost,
			NextPort:    req.NextPort,
			TargetHost:  req.TargetHost,
			TargetPort:  req.TargetPort,
		})
		if err != nil {
			return nil, err
		}
		return wire.NFTProbeReply{Ticket: ticket}, nil
	}
	var latency float64
	var phase string
	if cmdType == "NftProbeTcpChain" || req.Action == "probeChain" {
		latency, phase, err = srv.ProbeChainDuration(w.ctx, req.Addr, req.Hops, req.Scope, req.Ticket, req.HopTickets, req.TimeoutMs)
	} else {
		latency, phase, err = srv.ProbeLocalDuration(w.ctx, req.Addr, req.Scope, req.Ticket, req.TimeoutMs)
	}
	res := wire.NFTProbeReply{State: "UP", Phase: phase, Latency: &latency}
	if err != nil {
		res.Latency = nil
		res.ErrorMessage = err.Error()
		msg := strings.ToLower(err.Error())
		dataFail := segmentDataFailure(err)
		switch {
		case errors.Is(err, nftforward.ErrProbeTargetChanged):
			res.State, res.Reason, res.ErrorMessage = "UNKNOWN", "DNS_CHANGED", "出口地址已变化，等待补测"
			dataFail = false
		case strings.Contains(msg, "connection refused"):
			res.State = "DOWN"
			res.Reason = "REFUSED"
			dataFail = true
		case strings.Contains(msg, "no route to host") || strings.Contains(msg, "network is unreachable") || strings.Contains(msg, "host is unreachable"):
			res.State = "DOWN"
			res.Reason = "UNREACHABLE"
			dataFail = true
		case strings.Contains(msg, "timeout") || strings.Contains(msg, "deadline exceeded"):
			res.State = "DOWN"
			res.Reason = "PROBE_TIMEOUT"
			dataFail = true
		case strings.Contains(msg, "ticket") || strings.Contains(msg, "not granted") || strings.Contains(msg, "does not match"):
			res.State = "UNKNOWN"
			res.Reason = "AUTH_ERROR"
		case strings.Contains(msg, "no such host"):
			res.State = "UNKNOWN"
			res.Reason = "DNS_ERROR"
		case phase == "DIAL" || phase == "TARGET":
			res.State = "DOWN"
			res.Reason = "UNREACHABLE"
			dataFail = true
		default:
			res.State = "UNKNOWN"
			res.Reason = "AUTH_ERROR"
		}
		if dataFail {
			res.DataFailure = true
		}
		return res, nil
	}
	return res, nil
}

type SystemInfo = wire.SystemInfo
type CommandMessage = wire.CommandMessage
type CommandResponse = wire.CommandResponse
type TcpPingRequest = wire.TcpPingRequest
type TcpPingResponse = wire.TcpPingResponse
