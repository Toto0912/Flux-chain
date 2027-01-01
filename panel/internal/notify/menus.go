package notify

import (
	"context"
	"strings"
	"time"
)

func scope(chat string) Row {
	kind := "chat"
	if strings.HasPrefix(chat, "-") {
		kind = "chat_administrators"
	}
	return Row{"type": kind, "chat_id": chat}
}

// Invoked only by the owner of the polling lock. Permissions are still
// checked on every command, including callbacks from old menus.
func (b *Bot) registerCommands(ctx context.Context, c Row) {
	key := authShort(c.S("bot_token_enc"))
	chat := c.S("admin_chat_id")
	if b.registered == key && b.adminScope == chat || !b.Allow("register/"+key+"/"+chat, 1, time.Minute) {
		return
	}
	ok := true
	drop := func(s Row) {
		if !b.Call(ctx, c, "deleteMyCommands", Row{"scope": s}).OK {
			ok = false
		}
	}
	set := func(s Row, items ...string) {
		commands := make([]Row, 0, len(items)/2)
		for len(items) >= 2 {
			commands = append(commands, Row{"command": items[0], "description": items[1]})
			items = items[2:]
		}
		if !b.Call(ctx, c, "setMyCommands", Row{"scope": s, "commands": commands}).OK {
			ok = false
		}
	}
	if b.registered == key && b.adminScope != "" && b.adminScope != chat {
		drop(scope(b.adminScope))
	}
	drop(Row{"type": "default"})
	drop(Row{"type": "all_group_chats"})
	set(Row{"type": "all_private_chats"}, "menu", "打开只读菜单", "account", "查询个人账号与授权隧道", "forwards", "查询我的转发规则")
	if chat != "" {
		set(scope(chat), "menu", "打开管理员只读菜单", "nodes", "查看节点状态", "chains", "查看转发链信息", "users", "查看用户信息", "find", "按用户名查询")
	}
	if ok {
		b.registered = key
		b.adminScope = chat
	}
}
