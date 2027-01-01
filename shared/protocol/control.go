package protocol

import "github.com/Toto0912/Flux-chain/shared/protocol/outbound"

import "github.com/Toto0912/Flux-chain/shared/protocol/nft"

// QUICProbeRequest uses a timeout in milliseconds.
type QUICProbeRequest struct {
	Chain      string `json:"chain"`
	Mode       string `json:"mode"`
	Target     string `json:"target"`
	UdpEchoKey string `json:"udpEchoKey"`
	Timeout    int    `json:"timeout"`
}

// STUNProbeRequest uses a timeout in milliseconds.
type STUNProbeRequest struct {
	Address     string `json:"address"`
	Key         string `json:"fluxchainStunKey"`
	Timeout     int    `json:"timeout"`
	Mode        string `json:"mode"`
	TargetIndex int    `json:"targetIndex"`
}

type PrepareForwardUDPRequest struct {
	Service  string `json:"service"`
	LinkOnly bool   `json:"linkOnly"`
}

// ForwardUDPRequest uses a timeout in milliseconds.
type ForwardUDPRequest struct {
	TargetPolicy *outbound.Policy `json:"targetPolicy,omitempty" yaml:"targetPolicy,omitempty"`
	Chain        string           `json:"chain"`
	Token        string           `json:"token"`
	Interface    string           `json:"interface"`
	Timeout      int              `json:"timeout"`
	LinkOnly     bool             `json:"linkOnly"`
	Mode         string           `json:"mode"`
	Target       string           `json:"target"`
	UDPEchoKey   string           `json:"udpEchoKey"`
}

type TargetHealthRequest struct {
	Services      []string `json:"services"`
	LargeResponse bool     `json:"largeResponse"`
}

type ProtocolPatch struct {
	HTTP  *int `json:"http,omitempty"`
	TLS   *int `json:"tls,omitempty"`
	SOCKS *int `json:"socks,omitempty"`
}

type ProtocolAck struct {
	State nft.ProtocolState `json:"protocolState"`
}

type ForwardUDPTicket struct {
	Token string `json:"token"`
}

type ForwardUDPReply struct {
	LatencyMS     *float64 `json:"latencyMs,omitempty"`
	LinkLatencyMS *float64 `json:"linkLatencyMs,omitempty"`
	ErrorMessage  string   `json:"errorMessage,omitempty"`
}
