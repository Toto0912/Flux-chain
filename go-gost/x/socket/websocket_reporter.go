package socket

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/go-gost/x/internal/util/segment"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync" // 新增：用于管理连接状态的互斥锁
	"time"

	"github.com/go-gost/x/config"
	"github.com/go-gost/x/config/servicestate"
	"github.com/go-gost/x/internal/util/crypto"
	"github.com/go-gost/x/internal/util/nftforward"
	"github.com/go-gost/x/internal/util/panelurl"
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
type SystemInfo struct {
	WithheldInput    uint64  `json:"withheld_input,omitempty"`
	WithheldOutput   uint64  `json:"withheld_output,omitempty"`
	Uptime           uint64  `json:"uptime"`            // 开机时间	（秒）
	BytesReceived    uint64  `json:"bytes_received"`    // 接收字节数
	BytesTransmitted uint64  `json:"bytes_transmitted"` // 发送字节数
	CPUUsage         float64 `json:"cpu_usage"`         // CPU使用率（百分比）
	MemoryUsage      float64 `json:"memory_usage"`      // 内存使用率（百分比）
}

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
type CommandMessage struct {
	ControlSession  string `json:"controlSession,omitempty"`
	IssuedAt        int64  `json:"issuedAt,omitempty"`
	protocolSession string
	Type            string      `json:"type"`
	Data            interface{} `json:"data"`
	RequestId       string      `json:"requestId,omitempty"`
}

// CommandResponse 命令响应结构体
type CommandResponse struct {
	ErrorKind string      `json:"errorKind,omitempty"`
	Type      string      `json:"type"`
	Success   bool        `json:"success"`
	Message   string      `json:"message"`
	Data      interface{} `json:"data,omitempty"`
	RequestId string      `json:"requestId,omitempty"`
}

// TcpPingRequest TCP ping请求结构体
type TcpPingRequest struct {
	IP        string `json:"ip"`
	Port      int    `json:"port"`
	Count     int    `json:"count"`
	Timeout   int    `json:"timeout"`         // 超时时间(毫秒)
	Chain     string `json:"chain,omitempty"` // 可选：通过指定的完整转发链探测目标
	RequestId string `json:"requestId,omitempty"`
}

// TcpPingResponse TCP ping响应结构体
type TcpPingResponse struct {
	Inconclusive bool    `json:"inconclusive,omitempty"`
	IP           string  `json:"ip"`
	Port         int     `json:"port"`
	Success      bool    `json:"success"`
	AverageTime  float64 `json:"averageTime"` // 平均连接时间(ms)
	PacketLoss   float64 `json:"packetLoss"`  // 连接失败率(%)
	ErrorMessage string  `json:"errorMessage,omitempty"`
	RequestId    string  `json:"requestId,omitempty"`
}

type WebSocketReporter struct {
	udpHandoffs   sync.Map // service name -> short-lived *nftforward.UDPHandoff
	addr          string   // 保存服务器地址
	secret        string   // 保存密钥
	version       string   // 保存版本号
	conn          *websocket.Conn
	reconnectTime time.Duration
	pingInterval  time.Duration

	ctx             context.Context
	cancel          context.CancelFunc
	connected       bool
	encryptedPeer   bool
	seenControl     map[string]int64
	protocolSession string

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
		nftChanges:      &changeDispatcher{ctx: ctx, wait: 200 * time.Millisecond},
		nftChecks:       newBoundedProbeDispatcher(ctx, 2),
		nftDiagnostics:  newBoundedProbeDispatcher(ctx, 2),
	}
}

// Start 启动WebSocket报告器
func (w *WebSocketReporter) Start() {
	go w.run()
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
}

func (w *WebSocketReporter) run() {
	for w.ctx.Err() == nil {
		conn, err := w.connect()
		if err == nil {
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

func (w *WebSocketReporter) connect() (*websocket.Conn, error) {
	// Connect and edit use the same trusted snapshot of the on-disk settings.
	protocolUpdateMu.Lock()
	cfg, _, err := w.readProtocolConfig()
	protocolUpdateMu.Unlock()
	if err != nil {
		return nil, err
	}

	// 使用最新的配置重新构建 URL（默认仅通过请求头传递密钥；仅当显式开启 legacy_query_secret 时在非 TLS 场景附加 Query 密钥）
	ep, err := panelurl.Parse(w.addr)
	if err != nil {
		return nil, fmt.Errorf("解析URL失败: %s", panelurl.SanitizeError(err, w.secret))
	}
	baseQuery := "type=1&version=" + url.QueryEscape(w.version) +
		"&http=" + strconv.Itoa(cfg.Http) + "&tls=" + strconv.Itoa(cfg.Tls) + "&socks=" + strconv.Itoa(cfg.Socks) + probeCapabilities
	legacyQuery := !ep.IsTLS && (cfg.LegacyQuerySecret || os.Getenv("FLUXCHAIN_LEGACY_QUERY_SECRET") == "1")
	service.SetUseQuerySecret(legacyQuery)
	dialQuery := baseQuery
	if legacyQuery && w.secret != "" {
		dialQuery += "&secret=" + url.QueryEscape(w.secret)
	}

	dialer := *websocket.DefaultDialer
	dialer.HandshakeTimeout = 10 * time.Second
	headers := http.Header{}
	headers.Set(panelurl.SecretHeader, w.secret)

	conn, handshake, err := dialer.DialContext(w.ctx, ep.WebSocketURL("/system-info", dialQuery), headers)
	if err != nil {
		return nil, fmt.Errorf("连接WebSocket失败: %s", panelurl.SanitizeError(err, w.secret))
	}

	w.connMutex.Lock()
	defer w.connMutex.Unlock()
	if w.ctx.Err() != nil {
		conn.Close()
		return nil, w.ctx.Err()
	}
	conn.SetReadLimit(2 << 20)
	w.protocolSession = ""
	w.seenControl = make(map[string]int64)
	w.conn = conn
	w.encryptedPeer = handshake != nil && handshake.Header.Get("X-FluxChain-Encrypted") == "1"
	w.connected = true
	if handshake != nil {
		nid, _ := strconv.ParseInt(strings.TrimSpace(handshake.Header.Get("X-FluxChain-Node-Id")), 10, 64)
		sid := strings.TrimSpace(handshake.Header.Get("X-FluxChain-Session-Id"))
		w.protocolSession = sid
		if nid > 0 && sid != "" {
			nftforward.DefaultCoordinator().ResetSession(nid, sid)
			if seconds, parseErr := strconv.Atoi(handshake.Header.Get("X-FluxChain-Nft-Dns-Refresh")); parseErr == nil {
				nftforward.DefaultCoordinator().SetDNSInitial(sid, seconds)
			}
		} else {
			w.protocolSession = ""
		}
	}
	return conn, nil
}

func (w *WebSocketReporter) handleConnection(conn *websocket.Conn) {
	done := make(chan struct{})
	go func() { defer close(done); w.receiveMessages(conn, w.encryptedPeer) }()
	defer func() {
		_ = conn.Close()
		<-done
		w.connMutex.Lock()
		if w.conn == conn {
			w.conn = nil
			w.connected = false
		}
		w.connMutex.Unlock()
		nftforward.DefaultCoordinator().ResetSession(0, "")
	}()
	// 主发送循环
	var previousTargets, previousFIFO, previousVersions map[string]string
	var refreshFIFO time.Time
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
			current, fifo := chainTargets()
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
func chainTargets() (map[string]string, map[string]string) {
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
	for k, v := range nftforward.DefaultCoordinator().BusinessTargets(context.Background()) {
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

	messageData, err := w.aesCrypto.Envelope(jsonData)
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
func (w *WebSocketReporter) receiveMessages(conn *websocket.Conn, encrypted bool) {
	for w.ctx.Err() == nil {
		conn.SetReadDeadline(time.Now().Add(30 * time.Second))
		typ, message, err := conn.ReadMessage()
		if err != nil {
			return
		}
		w.handleReceivedMessage(typ, message, encrypted)
	}
}

// handleReceivedMessage 处理接收到的消息
func (w *WebSocketReporter) handleReceivedMessage(messageType int, message []byte, encrypted bool) {
	switch messageType {
	case websocket.TextMessage:
		// 先检查是否是加密消息
		var encryptedWrapper struct {
			Encrypted bool   `json:"encrypted"`
			Data      string `json:"data"`
			Timestamp int64  `json:"timestamp"`
		}

		// 尝试解析为加密消息格式
		if err := json.Unmarshal(message, &encryptedWrapper); err == nil && encryptedWrapper.Encrypted {
			if w.aesCrypto != nil {
				// 解密数据
				decryptedData, err := w.aesCrypto.Decrypt(encryptedWrapper.Data)
				if err != nil {
					fmt.Printf("❌ 解密失败: %v\n", err)
					w.sendErrorResponse("DecryptError", fmt.Sprintf("解密失败: %v", err))
					return
				}
				message = decryptedData
			} else {
				fmt.Printf("❌ 收到加密消息但没有加密器\n")
				w.sendErrorResponse("NoDecryptor", "没有可用的解密器")
				return
			}
		}
		if encrypted && !encryptedWrapper.Encrypted {
			return
		}
		var cmd CommandMessage
		if err := json.Unmarshal(message, &cmd); err != nil {
			w.sendErrorResponse("ParseError", "命令格式无效")
			return
		}
		if (cmd.Type == "PrepareChainSegmentV1" || cmd.Type == "ProbeChainSegmentV1") && (!encryptedWrapper.Encrypted || len(message) > 8192) {
			return
		}
		if (strings.HasPrefix(cmd.Type, "Nft") || cmd.Type == "SetProtocol") &&
			(!encryptedWrapper.Encrypted || !w.acceptControl(cmd)) {
			return
		}
		if cmd.Type != "call" {
			w.dispatchCommand(cmd)
		}

	default:
		fmt.Printf("📨 收到未知类型消息: %d\n", messageType)
	}
}

// Request identity, session and issue time are inside the authenticated
// message, not taken from the outer transport wrapper. RPC retries use a
// fresh request id, while the plan command key retains its idempotency.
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
		w.sendResponse(CommandResponse{Type: cmd.Type + "Response", RequestId: cmd.RequestId, ErrorKind: "BUSY", Success: false, Message: "节点配置任务繁忙"})
	}
	var worker *boundedProbeDispatcher
	switch cmd.Type {
	case "SetProtocol":
		w.connMutex.Lock()
		cmd.protocolSession = w.protocolSession
		w.connMutex.Unlock()
		fallthrough
	case "NftUpdateRuntimeConfig", "NftPreparePlan", "NftActivatePlan", "NftRetirePlan", "NftInspectPlan", "NftAbortPlan":
		if !w.nftChanges.trySubmit(func() { w.routeCommand(cmd) }, busy) {
			busy()
		}
		return
	case "NftRenewLease", "NftFenceService", "NftClockSync":
		worker = w.nftControl
	case "NftCheckDomainTargets":
		worker = w.nftChecks
	case "NftDomainStatus", "NftDiagnoseTarget":
		worker = w.nftDiagnostics
	}
	if worker != nil {
		if !worker.trySubmit(func() { w.routeCommand(cmd) }) {
			busy()
		}
		return
	}
	if !isProbeCommand(cmd.Type) {
		w.routeCommand(cmd)
		return
	}
	if !w.probeDispatcher.trySubmit(func() { w.routeCommand(cmd) }) {
		w.sendResponse(CommandResponse{
			Type: cmd.Type + "Response", RequestId: cmd.RequestId,
			ErrorKind: "probeBusy", Success: false, Message: "节点探测并发已满，请稍后重试",
			Data: TcpPingResponse{Success: false, ErrorMessage: "节点探测并发已满，请稍后重试"},
		})
	}
}

func isProbeCommand(command string) bool {
	switch command {
	case "PrepareChainSegmentV1", "ProbeChainSegmentV1", "TcpPing", "QuicUdpProbe", "UdpStunProbe", "PrepareForwardUdpStun", "ForwardUdpStun", "ForwardTargetHealthStatus", "NftVerifyCapability", "NftProbeTcpSegment", "NftProbeTcpChain":
		return true
	default:
		return false
	}
}

// routeCommand 路由命令到对应的处理函数
func (w *WebSocketReporter) routeCommand(cmd CommandMessage) {
	if cmd.ControlSession != "" {
		w.connMutex.Lock()
		current := cmd.ControlSession == w.protocolSession
		w.connMutex.Unlock()
		if !current {
			return
		}
	}
	if !isProbeCommand(cmd.Type) {
		fmt.Printf("收到节点命令 %s 请求 %s\n", cmd.Type, cmd.RequestId)
	}
	var err error
	var response CommandResponse

	// 传递 requestId
	response.RequestId = cmd.RequestId

	switch cmd.Type {
	// Service 相关命令
	case "AddService":
		err = w.handleAddService(cmd.Data)
		response.Type = "AddServiceResponse"
	case "UpdateService":
		err = w.handleUpdateService(cmd.Data)
		response.Type = "UpdateServiceResponse"
	case "DeleteService":
		err = w.handleDeleteService(cmd.Data)
		response.Type = "DeleteServiceResponse"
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
		response.Type = "ConfirmPauseResponse"
		response.Data = states
	case "PauseService":
		err = w.handlePauseService(cmd.Data)
		response.Type = "PauseServiceResponse"
	case "ResumeService":
		response.Data, err = w.handleResumeService(cmd.Data)
		response.Type = "ResumeServiceResponse"

	// Chain 相关命令
	case "AddChains":
		err = persistAuxiliary(cmd.Type, func() error { return w.handleAddChain(cmd.Data) })
		response.Type = "AddChainsResponse"
	case "UpdateChains":
		err = persistAuxiliary(cmd.Type, func() error { return w.handleUpdateChain(cmd.Data) })
		response.Type = "UpdateChainsResponse"
	case "DeleteChains":
		err = persistAuxiliary(cmd.Type, func() error { return w.handleDeleteChain(cmd.Data) })
		response.Type = "DeleteChainsResponse"
	case "AddAuthers":
		err = persistAuxiliary(cmd.Type, func() error { return w.handleAddAuther(cmd.Data) })
		response.Type = "AddAuthersResponse"
	case "DeleteAuthers":
		err = persistAuxiliary(cmd.Type, func() error { return w.handleDeleteAuther(cmd.Data) })
		response.Type = "DeleteAuthersResponse"

	// Limiter 相关命令
	case "AddLimiters":
		err = persistAuxiliary(cmd.Type, func() error { return w.handleAddLimiter(cmd.Data) })
		response.Type = "AddLimitersResponse"
	case "UpdateLimiters":
		err = persistAuxiliary(cmd.Type, func() error { return w.handleUpdateLimiter(cmd.Data) })
		response.Type = "UpdateLimitersResponse"
	case "DeleteLimiters":
		err = persistAuxiliary(cmd.Type, func() error { return w.handleDeleteLimiter(cmd.Data) })
		response.Type = "DeleteLimitersResponse"

	// TCP Ping 诊断命令
	case "TcpPing":
		var tcpPingResult TcpPingResponse
		tcpPingResult, err = w.handleTcpPing(cmd.Data)
		response.Type = "TcpPingResponse"
		response.Data = tcpPingResult
	case "PrepareChainSegmentV1", "ProbeChainSegmentV1":
		response.Type = cmd.Type + "Response"
		response.Data, err = handleSegment(w.ctx, cmd.Type, cmd.Data)
		if errors.Is(err, segment.Busy) {
			response.ErrorKind = "probeBusy"
		}
	case "QuicUdpProbe":
		response.Type = "QuicUdpProbeResponse"
		response.Data, err = w.handleQuicUdpProbe(cmd.Data)
	case "UdpStunProbe":
		response.Type = "UdpStunProbeResponse"
		response.Data, err = w.handleUdpStunProbe(cmd.Data)
	case "PrepareForwardUdpStun":
		response.Type = "PrepareForwardUdpStunResponse"
		response.Data, err = prepareForwardUdpStun(cmd.Data)
	case "ForwardUdpStun":
		response.Type = "ForwardUdpStunResponse"
		response.Data, err = w.handleForwardUdpStun(cmd.Data)
	case "ForwardTargetHealthStatus":
		response.Type = "ForwardTargetHealthStatusResponse"
		response.Data, err = forwardTargetHealthStatus(cmd.Data)

	// Protocol blocking switches
	case "SetProtocol":
		var applied nftforward.ProtocolState
		err = w.applyProtocol(cmd.Data, cmd.protocolSession, &applied)
		if applied.Status != "" {
			response.Data = map[string]any{"protocolState": applied}
		}
		response.Type = "SetProtocolResponse"

	// nftables forwarding control & probe commands
	case "NftVerifyCapability":
		response.Type = "NftVerifyCapabilityResponse"
		var rep nftforward.CapabilityReport
		rep, err = nftforward.DefaultCoordinator().GetCapability(w.ctx, true)
		response.Data = rep
		if err == nil {
			_ = w.sendReport(map[string]any{"nftCapability": rep})
		}
	case "NftDomainStatus", "NftDiagnoseTarget":
		response.Type = cmd.Type + "Response"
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
		response.Type = cmd.Type + "Response"
		var check nftforward.DomainCheck
		data, decode := json.Marshal(cmd.Data)
		if decode != nil || json.Unmarshal(data, &check) != nil {
			err = errors.New("invalid DNS check")
		} else {
			response.Data = nftforward.DefaultCoordinator().CheckDomainTargets(w.ctx, check)
		}
	case "NftUpdateRuntimeConfig":
		response.Type = cmd.Type + "Response"
		var config nftforward.RuntimeConfig
		data, decode := json.Marshal(cmd.Data)
		if decode != nil || json.Unmarshal(data, &config) != nil {
			err = errors.New("invalid runtime configuration")
		} else {
			response.Data, err = nftforward.DefaultCoordinator().UpdateRuntimeConfig(config)
		}
	case "NftClockSync":
		response.Type = "NftClockSyncResponse"
		response.Data, err = w.handleNftClockSync(cmd.Data)
	case "NftPreparePlan", "NftActivatePlan", "NftInspectPlan", "NftAbortPlan", "NftRetirePlan", "NftFenceService", "NftRenewLease":
		response.Type = cmd.Type + "Response"
		response.Data, err = w.handleNftPlanCommand(cmd.Type, cmd.Data)
	case "NftProbeTcpSegment", "NftProbeTcpChain":
		response.Type = cmd.Type + "Response"
		response.Data, err = w.handleNftTcpProbe(cmd.Type, cmd.Data)

	default:
		err = fmt.Errorf("未知命令类型: %s", cmd.Type)
		response.Type = "UnknownCommandResponse"
	}

	// 发送响应
	if err != nil {
		response.Success = false
		if (cmd.Type == "QuicUdpProbe" || cmd.Type == "UdpStunProbe") && segmentDataFailure(err) {
			response.Data = map[string]any{"success": false, "dataFailure": true}
		}
		if errors.Is(err, servicestate.ErrLimiterMissing) {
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

	// 预处理：将字符串格式的 duration 转换为纳秒数
	processedData, err := w.preprocessDurationFields(jsonData)
	if err != nil {
		return fmt.Errorf("预处理duration字段失败: %v", err)
	}

	var services []config.ServiceConfig
	if err := json.Unmarshal(processedData, &services); err != nil {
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

	// 预处理：将字符串格式的 duration 转换为纳秒数
	processedData, err := w.preprocessDurationFields(jsonData)
	if err != nil {
		return fmt.Errorf("预处理duration字段失败: %v", err)
	}

	var services []config.ServiceConfig
	if err := json.Unmarshal(processedData, &services); err != nil {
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
		return deleteServices(req)
	}
	var snapshot *nftforward.UDPHandoff
	var serviceName string
	err = servicestate.DeleteForHandoff(req.Services, func(name string) {
		serviceName = name
		snapshot = nftforward.CaptureUDPHandoff(registry.ServiceRegistry().Get(name))
	})
	if err == nil && snapshot != nil {
		w.udpHandoffs.Store(serviceName, snapshot)
		time.AfterFunc(nftforward.UDPHandoffTTL, func() { w.udpHandoffs.CompareAndDelete(serviceName, snapshot) })
	}
	return err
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
		return nil, nil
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

	// 对于更新操作，Java端发送的格式可能是: {"chain": "name", "data": {...}}
	var updateReq struct {
		Chain string             `json:"chain"`
		Data  config.ChainConfig `json:"data"`
	}

	// 尝试解析为更新请求格式
	if err := json.Unmarshal(jsonData, &updateReq); err != nil {
		return err
	}
	if updateReq.Chain == "" && updateReq.Data.Name == "" {
		// 如果失败，可能是直接的ChainConfig，从name字段获取chain名称
		var chainConfig config.ChainConfig
		if err := json.Unmarshal(jsonData, &chainConfig); err != nil {
			return fmt.Errorf("解析链配置失败: %v", err)
		}
		updateReq.Chain = chainConfig.Name
		updateReq.Data = chainConfig
	}

	if updateReq.Chain == "" || updateReq.Data.Name != updateReq.Chain {
		return fmt.Errorf("invalid chain name")
	}
	req := updateChainRequest{
		Chain: updateReq.Chain,
		Data:  updateReq.Data,
	}
	return updateChain(req)
}

func (w *WebSocketReporter) handleDeleteChain(data interface{}) error {
	jsonData, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("序列化数据失败: %v", err)
	}

	// 删除操作可能是: {"chain": "name"} 或者直接是链名称字符串
	var deleteReq deleteChainRequest

	// 尝试解析为删除请求格式
	if err := json.Unmarshal(jsonData, &deleteReq); err != nil {
		// 如果失败，可能是字符串格式的名称
		var chainName string
		if err := json.Unmarshal(jsonData, &chainName); err != nil {
			return fmt.Errorf("解析链删除请求失败: %v", err)
		}
		deleteReq.Chain = chainName
	}

	return deleteChain(deleteReq)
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

	// 对于更新操作，Java端发送的格式可能是: {"limiter": "name", "data": {...}}
	var updateReq struct {
		Limiter string               `json:"limiter"`
		Data    config.LimiterConfig `json:"data"`
	}

	// 尝试解析为更新请求格式
	if err := json.Unmarshal(jsonData, &updateReq); err != nil {
		return err
	}
	if updateReq.Limiter == "" && updateReq.Data.Name == "" {
		// 如果失败，可能是直接的LimiterConfig，从name字段获取limiter名称
		var limiterConfig config.LimiterConfig
		if err := json.Unmarshal(jsonData, &limiterConfig); err != nil {
			return fmt.Errorf("解析限流器配置失败: %v", err)
		}
		updateReq.Limiter = limiterConfig.Name
		updateReq.Data = limiterConfig
	}

	if updateReq.Limiter == "" || updateReq.Data.Name != updateReq.Limiter {
		return fmt.Errorf("invalid limiter name")
	}
	req := updateLimiterRequest{
		Limiter: updateReq.Limiter,
		Data:    updateReq.Data,
	}
	return updateLimiter(req)
}

func (w *WebSocketReporter) handleDeleteLimiter(data interface{}) error {
	jsonData, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("序列化数据失败: %v", err)
	}

	// 删除操作可能是: {"limiter": "name"} 或者直接是限流器名称字符串
	var deleteReq deleteLimiterRequest

	// 尝试解析为删除请求格式
	if err := json.Unmarshal(jsonData, &deleteReq); err != nil {
		// 如果失败，可能是字符串格式的名称
		var limiterName string
		if err := json.Unmarshal(jsonData, &limiterName); err != nil {
			return fmt.Errorf("解析限流器删除请求失败: %v", err)
		}
		deleteReq.Limiter = limiterName
	}

	return deleteLimiter(deleteReq)
}

type localProtocolConfig struct {
	Addr, Secret      string
	Http, Tls, Socks  int
	LegacyQuerySecret bool `json:"legacy_query_secret,omitempty"`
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
	var req struct {
		HTTP  *int `json:"http"`
		TLS   *int `json:"tls"`
		SOCKS *int `json:"socks"`
	}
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

	jsonData, err := json.Marshal(response)
	if err != nil {
		fmt.Printf("❌ 序列化响应失败: %v\n", err)
		return
	}

	messageData, err := w.aesCrypto.Envelope(jsonData)
	if err != nil {
		fmt.Println("节点应答加密失败")
		return
	}
	// 检查消息大小，如果超过10MB则记录警告
	if len(messageData) > 10*1024*1024 {
		fmt.Printf("⚠️ 响应消息过大 (%.2f MB)，可能会被拒绝\n", float64(len(messageData))/(1024*1024))
	}

	// 设置较长的写入超时，以应对大消息
	timeout := 5 * time.Second
	if len(messageData) > 1024*1024 {
		timeout = 30 * time.Second
	}

	w.conn.SetWriteDeadline(time.Now().Add(timeout))
	if err := w.conn.WriteMessage(websocket.TextMessage, messageData); err != nil {
		fmt.Printf("❌ 发送响应失败: %v\n", err)
		w.connected = false
	}
}

// sendErrorResponse 发送错误响应
func (w *WebSocketReporter) sendErrorResponse(responseType, message string) {
	response := CommandResponse{
		Type:    responseType,
		Success: false,
		Message: message,
	}
	w.sendResponse(response)
}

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

// StartWebSocketReporterWithConfig 使用配置字段启动WebSocket报告器
func StartWebSocketReporterWithConfig(addr string, secret string, http int, tls int, socks int, version string) *WebSocketReporter {

	// 构建初始 WebSocket URL（日志中不包含密钥）
	baseQuery := "type=1&version=" + url.QueryEscape(version) + "&http=" + strconv.Itoa(http) + "&tls=" + strconv.Itoa(tls) + "&socks=" + strconv.Itoa(socks) + probeCapabilities
	fullURL := "ws://" + addr + "/system-info?" + baseQuery
	if ep, err := panelurl.Parse(addr); err == nil {
		fullURL = ep.WebSocketURL("/system-info", baseQuery)
	}

	fmt.Printf("🔗 WebSocket连接URL: %s\n", fullURL)

	reporter := NewWebSocketReporter(fullURL, secret)
	// 保存 addr, secret, version 供重连时使用
	reporter.addr = addr
	reporter.secret = secret
	reporter.version = version
	reporter.Start()
	return reporter
}

const probeCapabilities = "&protocolStateV1=1&pausedIngress=1&registeredLimiter=1&pauseReceipts=1&encryptedCommands=1&udpStunProbe=1&forwardUdpStun=1&forwardTargetHealth=1&udpEchoProbe=1&forwardEgressStun=1&forwardUdpEcho=1&udpEchoAuth=1&chainMultiTarget=1&quicUdpProbe=1&chainSegmentProbeV1=1&localAck=1&targetProbe=1&segment_tcp=1&segment_udp=1&segment_tls=1&segment_quic=1&nftPlanV1=1&nftPlanV2=1&nftUsageV1=1&nftProbeV1=1&nftCapV1=1&nftLeaseV2=1&nftDomainV1=1"

func (w *WebSocketReporter) handleUdpStunProbe(data interface{}) (interface{}, error) {
	var request struct {
		Address     string `json:"address"`
		Key         string `json:"fluxchainStunKey"`
		Timeout     int    `json:"timeout"`
		Mode        string `json:"mode"`
		TargetIndex int    `json:"targetIndex"`
	}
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
	return map[string]interface{}{"success": true, "latencyMs": float64(elapsed) / float64(time.Millisecond)}, nil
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
		avgTime, packetLoss, err = tcpPingHost(ctx, req.IP, req.Port, req.Count, req.Timeout)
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

// preprocessDurationFields 预处理 JSON 数据中的 duration 字段
func (w *WebSocketReporter) preprocessDurationFields(jsonData []byte) ([]byte, error) {
	var rawData interface{}
	if err := json.Unmarshal(jsonData, &rawData); err != nil {
		return nil, err
	}

	// 递归处理 duration 字段
	processed := w.processDurationInData(rawData)

	return json.Marshal(processed)
}

// processDurationInData 递归处理数据中的 duration 字段
func (w *WebSocketReporter) processDurationInData(data interface{}) interface{} {
	switch v := data.(type) {
	case []interface{}:
		// 处理数组
		for i, item := range v {
			v[i] = w.processDurationInData(item)
		}
		return v
	case map[string]interface{}:
		// 处理对象
		for key, value := range v {
			if key == "selector" {
				// 处理 selector 对象中的 failTimeout
				if selectorObj, ok := value.(map[string]interface{}); ok {
					if failTimeoutVal, exists := selectorObj["failTimeout"]; exists {
						if failTimeoutStr, ok := failTimeoutVal.(string); ok {
							// 将字符串格式的 duration 转换为纳秒数
							if duration, err := time.ParseDuration(failTimeoutStr); err == nil {
								selectorObj["failTimeout"] = int64(duration)
							}
						}
					}
				}
			}
			v[key] = w.processDurationInData(value)
		}
		return v
	default:
		return v
	}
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
		if err := json.Unmarshal(raw, &fields); err != nil {
			return nil, err
		}
		if req.PlanDigest != nftforward.WirePlanDigest(req.Action, req.Revision, req.PolicyEpoch, fields["items"]) || req.PlanDigest != req.RequestDigest {
			return nil, errors.New("plan digest mismatch")
		}
	}
	coord := nftforward.DefaultCoordinator()
	if req.Schema < 2 && req.NodeID > 0 {
		coord.SetNodeIdentity(req.NodeID, req.SessionID)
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
	var req struct {
		Action      string                    `json:"action"` // "issue" | "probeLocal" | "probeChain"
		Addr        string                    `json:"addr"`
		Hops        []nftforward.EndpointAddr `json:"hops"`
		Scope       nftforward.TcpProbeScope  `json:"scope"`
		Ticket      string                    `json:"ticket"`
		HopTickets  []string                  `json:"hopTickets"`
		TimeoutMs   int                       `json:"timeoutMs"`
		ListenPort  int                       `json:"listenPort"`
		AllowedKind string                    `json:"allowedKind"`
		NextHost    string                    `json:"nextHost"`
		NextPort    int                       `json:"nextPort"`
		TargetHost  string                    `json:"targetHost"`
		TargetPort  int                       `json:"targetPort"`
		Domain      *nftforward.ProbeTarget   `json:"domain"`
	}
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
		return map[string]any{"ticket": ticket}, nil
	}
	var latency float64
	var phase string
	if cmdType == "NftProbeTcpChain" || req.Action == "probeChain" {
		latency, phase, err = srv.ProbeChainDuration(w.ctx, req.Addr, req.Hops, req.Scope, req.Ticket, req.HopTickets, req.TimeoutMs)
	} else {
		latency, phase, err = srv.ProbeLocalDuration(w.ctx, req.Addr, req.Scope, req.Ticket, req.TimeoutMs)
	}
	res := map[string]any{
		"state":     "UP",
		"phase":     phase,
		"latencyMs": latency,
	}
	if err != nil {
		delete(res, "latencyMs")
		res["errorMessage"] = err.Error()
		msg := strings.ToLower(err.Error())
		dataFail := segmentDataFailure(err)
		switch {
		case errors.Is(err, nftforward.ErrProbeTargetChanged):
			res["state"], res["reason"], res["errorMessage"] = "UNKNOWN", "DNS_CHANGED", "出口地址已变化，等待补测"
			dataFail = false
		case strings.Contains(msg, "connection refused"):
			res["state"] = "DOWN"
			res["reason"] = "REFUSED"
			dataFail = true
		case strings.Contains(msg, "no route to host") || strings.Contains(msg, "network is unreachable") || strings.Contains(msg, "host is unreachable"):
			res["state"] = "DOWN"
			res["reason"] = "UNREACHABLE"
			dataFail = true
		case strings.Contains(msg, "timeout") || strings.Contains(msg, "deadline exceeded"):
			res["state"] = "DOWN"
			res["reason"] = "PROBE_TIMEOUT"
			dataFail = true
		case strings.Contains(msg, "ticket") || strings.Contains(msg, "not granted") || strings.Contains(msg, "does not match"):
			res["state"] = "UNKNOWN"
			res["reason"] = "AUTH_ERROR"
		case strings.Contains(msg, "no such host"):
			res["state"] = "UNKNOWN"
			res["reason"] = "DNS_ERROR"
		case phase == "DIAL" || phase == "TARGET":
			res["state"] = "DOWN"
			res["reason"] = "UNREACHABLE"
			dataFail = true
		default:
			res["state"] = "UNKNOWN"
			res["reason"] = "AUTH_ERROR"
		}
		if dataFail {
			res["dataFailure"] = true
		}
		return res, nil
	}
	return res, nil
}
