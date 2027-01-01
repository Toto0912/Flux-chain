package protocol

import "github.com/Toto0912/Flux-chain/shared/protocol/outbound"

import "github.com/Toto0912/Flux-chain/shared/protocol/nft"

type SystemInfo struct {
	WithheldInput    uint64  `json:"withheld_input,omitempty"`
	WithheldOutput   uint64  `json:"withheld_output,omitempty"`
	Uptime           uint64  `json:"uptime"`            // 开机时间	（秒）
	BytesReceived    uint64  `json:"bytes_received"`    // 接收字节数
	BytesTransmitted uint64  `json:"bytes_transmitted"` // 发送字节数
	CPUUsage         float64 `json:"cpu_usage"`         // CPU使用率（百分比）
	MemoryUsage      float64 `json:"memory_usage"`      // 内存使用率（百分比）
}

type CommandMessage struct {
	ScopeKey       string      `json:"scopeKey,omitempty"`
	GateRev        int64       `json:"gateRev,omitempty"`
	WireMajor      int         `json:"wireMajor"`
	ControlSession string      `json:"controlSession"`
	IssuedAt       int64       `json:"issuedAt"`
	Type           string      `json:"type"`
	Data           interface{} `json:"data"`
	RequestId      string      `json:"requestId,omitempty"`
}

type CommandResponse struct {
	WireMajor      int         `json:"wireMajor"`
	ControlSession string      `json:"controlSession"`
	IssuedAt       int64       `json:"issuedAt"`
	ErrorKind      string      `json:"errorKind,omitempty"`
	Type           string      `json:"type"`
	Success        bool        `json:"success"`
	Message        string      `json:"message"`
	Data           interface{} `json:"data,omitempty"`
	RequestId      string      `json:"requestId,omitempty"`
}

type TcpPingRequest struct {
	TargetPolicy *outbound.Policy `json:"targetPolicy,omitempty" yaml:"targetPolicy,omitempty"`
	IP           string           `json:"ip"`
	Port         int              `json:"port"`
	Count        int              `json:"count"`
	Timeout      int              `json:"timeout"`         // 超时时间(毫秒)
	Chain        string           `json:"chain,omitempty"` // 可选：通过指定的完整转发链探测目标
	RequestId    string           `json:"requestId,omitempty"`
}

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

type TrafficReportItem struct {
	N string `json:"n"` // 服务名（name缩写）
	U int64  `json:"u"` // 上行流量（up缩写）
	D int64  `json:"d"` // 下行流量（down缩写）
}

type SegmentEndpoint struct {
	Service string `json:"service"`
	Host    string `json:"host"`
	Port    int    `json:"port"`
}

type SegmentCommand struct {
	Domain        *nft.ProbeTarget `json:"domain,omitempty"`
	ChainID       int64            `json:"chainId"`
	SourceNodeID  int64            `json:"sourceNodeId"`
	DestNodeID    int64            `json:"destNodeId"`
	DeploymentID  string           `json:"deploymentId"`
	RoundID       string           `json:"roundId"`
	EdgeID        string           `json:"edgeId"`
	Kind          string           `json:"kind"`
	Transport     string           `json:"transport"`
	SourceService string           `json:"sourceService"`
	TargetRef     string           `json:"targetRef"`
	Ticket        string           `json:"ticket"`
	EchoKey       string           `json:"echoKey"`
	Endpoint      SegmentEndpoint  `json:"endpoint"`
	TimeoutMs     int              `json:"timeoutMs"`
}

type NFTProbeCommand struct {
	Action      string             `json:"action"` // "issue" | "probeLocal" | "probeChain"
	Addr        string             `json:"addr"`
	Hops        []nft.EndpointAddr `json:"hops"`
	Scope       nft.TcpProbeScope  `json:"scope"`
	Ticket      string             `json:"ticket"`
	HopTickets  []string           `json:"hopTickets"`
	TimeoutMs   int                `json:"timeoutMs"`
	ListenPort  int                `json:"listenPort"`
	AllowedKind string             `json:"allowedKind"`
	NextHost    string             `json:"nextHost"`
	NextPort    int                `json:"nextPort"`
	TargetHost  string             `json:"targetHost"`
	TargetPort  int                `json:"targetPort"`
	Domain      *nft.ProbeTarget   `json:"domain"`
}

type NFTProbeReply struct {
	Ticket       string   `json:"ticket,omitempty"`
	Phase        string   `json:"phase,omitempty"`
	State        string   `json:"state,omitempty"`
	Reason       string   `json:"reason,omitempty"`
	Latency      *float64 `json:"latencyMs,omitempty"`
	DataFailure  bool     `json:"dataFailure,omitempty"`
	ErrorMessage string   `json:"errorMessage,omitempty"`
}
