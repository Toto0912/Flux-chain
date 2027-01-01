package httpapi

import (
	"strings"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

// A member may see the configured business endpoint, never an intermediate
// hop's address or low-level transport diagnostics.
func memberProbe(rows []Row, dual bool) {
	for i, v := range rows {
		delete(v, "nodeId")
		if dual && i == 0 {
			delete(v, "targetIp")
			delete(v, "targetPort")
		}
		if !v.Bool("success") {
			v["message"] = "未取得有效响应，请稍后重试或联系管理员"
		}
	}
}

// Transport errors can include private resolver addresses and local endpoints.
// Return fixed labels only, never parts of the original diagnostic.
func memberHealthError(detail string) string {
	text := strings.ToLower(detail)
	switch {
	case text == "":
		return ""
	case strings.Contains(text, "lookup "), strings.Contains(text, "no such host"):
		return "地址解析失败"
	case strings.Contains(text, "timeout"), strings.Contains(text, "timed out"), strings.Contains(text, "deadline exceeded"):
		return "探测超时"
	case strings.Contains(text, "connection refused"):
		return "连接被拒绝"
	default:
		return "探测失败"
	}
}

// Never forward free-form node diagnostics from a historical receipt.
func memberSwitchReason(reason string) string {
	switch reason {
	case "", "OFFLINE", "TIMEOUT", "UNCONFIRMED", "CLEANUP_FAILED", nft.CleanupFlows, nft.CleanupUsage, nft.CleanupDeleteFailed, nft.CleanupListFailed, nft.ErrCodeReadbackMismatch:
		return reason
	default:
		return "UNCONFIRMED"
	}
}

func memberSwitchView(view Row) {
	if waiting, ok := view["waiting"].(Row); ok {
		view["waiting"] = Row{"nodeName": waiting.S("nodeName"), "problem": memberSwitchReason(waiting.S("problem"))}
	}
	if nodes, ok := view["nodes"].([]Row); ok {
		for i, node := range nodes {
			// Receipts may be live []Row or decoded from the persisted transition.
			safe := Row{"retired": node.Bool("retired")}
			if problem := memberSwitchReason(node.S("problem")); problem != "" {
				safe["problem"] = problem
			}
			for _, key := range []string{"nodeName", "ackAt", "reconciled"} {
				if value, ok := node[key]; ok {
					safe[key] = value
				}
			}
			var resources []Row
			items := []Row{}
			if wire.Convert(node["resources"], &resources) == nil {
				for _, res := range resources {
					if res != nil {
						items = append(items, Row{"reason": memberSwitchReason(res.S("reason")), "activeFlows": max(res.I("activeFlows"), 0)})
					}
				}
			}
			safe["resources"] = items
			nodes[i] = safe
		}
	}
}
