package httpapi

import (
	"fmt"
	"net"
	"strconv"
	"strings"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// Only the panel's own verified prepare command identifies the failed member.
// Keep the small diagnosis with the operation, independent of step retention.
type listenRejection struct {
	busy    bindKey
	Role    string              `json:"role,omitempty"`
	Port    int                 `json:"port,omitempty"`
	Node    string              `json:"node,omitempty"`
	Failure *wire.ListenFailure `json:"failure,omitempty"`
}

func (r *listenRejection) Error() string { return wire.ErrListen.Error() }
func (r *listenRejection) Unwrap() error { return wire.ErrListen }

func rejectedListener(cmd wire.ResourceCommand, receipt wire.Applied) *listenRejection {
	o := cmd.Scope.Object
	r := &listenRejection{Role: o.Role, Port: o.Port}
	if receipt.Listen.Valid() && cmd.Bundle != nil {
		for _, svc := range cmd.Bundle.Services {
			if svc.Listener != nil && wire.ListenNetwork(svc.Listener.Type) == receipt.Listen.Network {
				host, port, err := net.SplitHostPort(svc.Addr)
				if err != nil || port != strconv.Itoa(o.Port) {
					continue
				}
				r.Failure = receipt.Listen
				if r.Failure.Code == wire.AddressInUse {
					r.busy = bindKey{site: o.Site, host: host, network: r.Failure.Network, port: int64(o.Port)}
				}
				break
			}
		}
	}
	return r
}

func (c *Call) rejectedCreate(id string, r *listenRejection) Result {
	data := Row{"phase": "REJECTED_CLEAN", "requestId": id}
	if r == nil || (r.Role != "entry" && r.Role != "exit") || r.Port <= 0 || r.Port > 65535 {
		return Reply(-1, wire.ErrListen.Error(), data)
	}
	data["listenRole"] = r.Role
	label, hint := "入口节点", ""
	if r.Role == "exit" {
		label, hint = "出口节点", "修改入口端口无法解决。"
	}
	if c.Admin() && r.Node != "" {
		label += "「" + r.Node + "」"
	}
	if r.Role == "entry" || c.Admin() {
		data["listenPort"] = r.Port
		label += fmt.Sprintf("的端口 %d", r.Port)
	}
	if r.Failure.Valid() {
		data["listenCode"] = r.Failure.Code
		data["listenNetwork"] = r.Failure.Network
		label += "（" + strings.ToUpper(r.Failure.Network) + "）"
		switch r.Failure.Code {
		case wire.AddressInUse:
			if r.Role == "entry" {
				hint = "请释放占用或更换入口端口。"
			}
			return Reply(-1, label+"已被占用。"+hint, data)
		case wire.AddressUnavailable:
			return Reply(-1, label+"监听地址不可用，请检查节点的本机地址。"+hint, data)
		case wire.ListenDenied:
			return Reply(-1, label+"监听权限不足，请检查节点运行权限。"+hint, data)
		}
	}
	return Reply(-1, label+"监听失败，请检查端口占用、监听地址和权限。"+hint, data)
}
