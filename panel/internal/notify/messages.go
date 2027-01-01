package notify

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
)

func (b *Bot) site(ctx context.Context) string {
	r, err := store.One(ctx, b.DB, "SELECT value FROM vite_config WHERE name='app_name'")
	if err != nil || strings.TrimSpace(r.S("value")) == "" {
		return "FluxChain"
	}
	return escape(strings.TrimSpace(r.S("value")))
}
func moment(ms int64) string {
	return time.UnixMilli(ms).In(billing.Zone).Format("2006-01-02 15:04:05")
}
func duration(ms int64) string {
	seconds := max(0, ms/1000)
	if seconds >= 3600 {
		return fmt.Sprintf("%d 小时 %d 分 %d 秒", seconds/3600, seconds/60%60, seconds%60)
	}
	return fmt.Sprintf("%d 分 %d 秒", seconds/60, seconds%60)
}

// The caller has already authorized the destination. Messages contain no
// routing identifiers, raw endpoint, credential or chat identifiers.
func (b *Bot) TestText(ctx context.Context, c Row, alert bool, user Row) string {
	kind := "管理员"
	if user != nil {
		kind = "个人提醒 · 账号 " + escape(user.S("user"))
		if days := user.I("telegram_notify_expire_days"); days > 0 {
			kind += fmt.Sprintf("\n到期前 %d 天提醒", days)
		}
		if gb := user.I("telegram_notify_remain_flow_gb"); gb > 0 {
			kind += fmt.Sprintf("\n剩余流量提醒阈值 %d GiB", gb)
		}
	} else if alert {
		kind = fmt.Sprintf("节点告警 · 离线阈值 %d 分钟", max(1, c.I("node_offline_minutes")))
	}
	return fmt.Sprintf("<b>【%s】测试通知</b>\n%s\n发送时间 %s", b.site(ctx), kind, moment(Now()))
}

func nodeMessage(site, name string, threshold, begin, end int64, online, estimated bool) string {
	event := "已离线"
	detail := "已持续 " + duration(end-begin)
	if online {
		event = "已恢复在线"
		detail = "恢复时间 " + moment(end) + "\n离线时长 " + duration(end-begin)
	}
	origin := moment(begin)
	if estimated {
		origin += "（估算）"
	}
	return fmt.Sprintf("<b>【%s】节点「%s」%s</b>\n离线起点 %s\n%s · 告警阈值 %d 分钟", site, escape(name), event, origin, detail, threshold)
}
