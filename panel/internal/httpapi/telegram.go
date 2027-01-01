package httpapi

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/notify"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func (a *App) notifyRoutes() {
	a.bot = notify.New(a.DB, a.Auth.Keys, a.online)
	a.bot.OnAuthRecovery = func() { a.refreshReminders.Store(true) }
	for p, h := range map[string]Handler{"config": telegramConfig, "config/update": telegramUpdate, "test": botTest} {
		a.route("POST", "telegram/admin/"+p, Admin, h)
	}
	for p, h := range map[string]Handler{"status": tgStatus, "bind-code": bindCode, "bind": bindBot, "unbind": unbind, "notify/update": notifyUpdate, "notify/test": botTest} {
		if p == "notify/test" {
			h = func(c *Call) Result {
				if c.Admin() {
					return Fail("管理员请在网站配置页测试通知")
				}
				return botTest(c)
			}
		}
		a.route("POST", "telegram/"+p, Signed, h)
	}
}
func (a *App) startNotifications() {
	a.worker("telegram-poll", 2*time.Second, a.bot.Poll)
	a.worker("telegram-send", 500*time.Millisecond, a.bot.Deliver)
	a.worker("telegram-status", 20*time.Second, a.bot.NodeAlerts)
}
func telegramFields(old Row) Row {
	current := Row{"enabled": old.Bool("enabled"), "adminChatId": old.S("admin_chat_id"), "alertChatId": old.S("alert_chat_id"),
		"nodeAlertEnabled": old.Bool("node_alert_enabled"), "nodeOfflineMinutes": old.I("node_offline_minutes"), "botUrl": old.S("bot_url"), "channels": notify.Channels(old)}
	if current.I("nodeOfflineMinutes") == 0 {
		current["nodeOfflineMinutes"] = int64(5)
	}
	return current
}

func telegramConfig(c *Call) Result {
	r, e := c.bot.Config(c.Ctx)
	if e != nil {
		return Failure(e)
	}
	v := r.View("notify_epoch", "notify_auth_failed", "channels_json")
	v["updatedTime"] = r.I("updated_time")
	for k, value := range telegramFields(r) {
		v[k] = value
	}
	v["tokenConfigured"] = r.S("bot_token_enc") != ""
	return OK(v)
}
func telegramUpdate(c *Call) Result {
	if !c.operations.claim("telegram") {
		return Fail("配置正在更新")
	}
	defer c.operations.release("telegram")
	patch, e := readEdit(c.Body, "expectedVersion")
	if e != nil {
		return Failure(e)
	}
	old, e := c.bot.Config(c.Ctx)
	if e != nil {
		return Failure(e)
	}
	if !validNumber(c.Body, "expectedVersion", 0, 1<<53-1) || c.Body.I("expectedVersion") != old.I("updated_time") {
		return Failure(editConflict("Telegram 配置"))
	}
	current := telegramFields(old)
	// The version, never the secret or its mask, is the baseline for a token change.
	if patch.changes.Has("botToken") {
		if !sameEditValue(patch.original["updatedTime"], old.I("updated_time")) || input(patch.changes, "botToken") == "" {
			return Fail("请重新核对机器人凭据")
		}
		delete(patch.original, "updatedTime")
		current["botToken"] = ""
		patch.original["botToken"] = ""
	}
	for k, v := range patch.changes {
		switch k {
		case "enabled", "nodeAlertEnabled":
			if _, ok := v.(bool); !ok {
				return Fail("请检查 Telegram 开关")
			}
		case "nodeOfflineMinutes":
			if !validNumber(patch.changes, k, 1, 1440) {
				return Fail("离线告警阈值须为 1 至 1440 分钟")
			}
			patch.changes[k] = patch.changes.I(k)
		case "channels":
			if _, ok := v.([]any); !ok {
				return Fail("请检查频道格式")
			}
		case "botToken", "adminChatId", "alertChatId", "botUrl":
			if _, ok := v.(string); !ok {
				return Fail("请检查 Telegram 配置")
			}
			patch.changes[k] = input(patch.changes, k)
			if k == "botUrl" {
				patch.changes[k] = notify.Link(patch.changes.S(k))
			}
		}
	}
	b, changed, e := patch.merge(current, map[string]string{"enabled": "机器人开关", "botToken": "机器人凭据", "botUrl": "机器人链接",
		"adminChatId": "管理员 Chat ID", "alertChatId": "告警 Chat ID", "nodeAlertEnabled": "节点告警开关", "nodeOfflineMinutes": "告警阈值", "channels": "官方频道"})
	if e != nil {
		return Failure(e)
	}
	if len(changed) == 0 {
		return OK(nil)
	}
	v := Row{"enabled": b.Bool("enabled"), "admin_chat_id": input(b, "adminChatId"), "alert_chat_id": input(b, "alertChatId"), "node_alert_enabled": b.Bool("nodeAlertEnabled"), "node_offline_minutes": b.I("nodeOfflineMinutes"), "bot_username": old.S("bot_username"), "bot_url": notify.Link(b.S("botUrl")), "bot_token_enc": old["bot_token_enc"], "bot_token_mask": old["bot_token_mask"], "notify_epoch": old.I("notify_epoch")}
	for _, k := range []string{"admin_chat_id", "alert_chat_id"} {
		if (v.S(k) != "" || k == "admin_chat_id" && v.Bool("enabled")) && !notify.Admin.MatchString(v.S(k)) {
			return Fail("请填写有效的 Chat ID")
		}
	}
	if v.S("bot_url") != "" && !notify.URL.MatchString(v.S("bot_url")) {
		return Fail("机器人链接须为 t.me 或 tg 链接")
	}
	var channels []Row
	if wire.Convert(b["channels"], &channels) != nil {
		return Fail("请检查频道格式")
	}
	cleaned := []Row{}
	seen := map[string]bool{}
	for _, item := range channels {
		name, link := input(item, "name"), notify.Link(item.S("url"))
		if name == "" && link == "" {
			continue
		}
		if name == "" || len([]rune(name)) > 40 || !notify.URL.MatchString(link) || len(cleaned) >= 20 {
			return Fail("请检查频道名称、链接和数量")
		}
		if seen[link] {
			return Fail("官方频道链接重复")
		}
		seen[link] = true
		cleaned = append(cleaned, Row{"name": name, "url": link})
	}
	raw, _ := json.Marshal(cleaned)
	v["channels_json"] = string(raw)
	token := input(b, "botToken")
	if token != "" {
		if !notify.Token.MatchString(token) {
			return Fail("Bot Token 格式不正确")
		}
		v["bot_token_enc"], e = c.Auth.Keys.SealBot(token)
		if e != nil {
			return Failure(e)
		}
		v["bot_token_mask"] = token[:strings.IndexByte(token, ':')+3] + "***" + token[len(token)-4:]
		v["bot_username"] = ""
		v["notify_auth_failed"] = 0
	}
	if v.Bool("enabled") {
		if v.S("bot_token_enc") == "" {
			return Fail("开启 Telegram Bot 时必须填写 Bot Token")
		}
		if v.S("bot_username") == "" || v.S("bot_url") == "" {
			reply := c.bot.Call(c.Ctx, v, "getMe", Row{})
			var me Row
			if reply.OK && wire.Decode(reply.Result, &me) == nil && me.S("username") != "" {
				v["bot_username"] = me.S("username")
				if v.S("bot_url") == "" {
					v["bot_url"] = "https://t.me/" + me.S("username")
				}
			}
			if v.S("bot_url") == "" || !notify.URL.MatchString(v.S("bot_url")) {
				return Fail("无法取得机器人链接，请检查凭据或填写有效链接")
			}
		}
	}
	restart := v.Bool("enabled") != old.Bool("enabled") || token != ""
	if restart {
		v["notify_epoch"] = old.I("notify_epoch") + 1
	}
	v["updated_time"] = max(millis(), old.I("updated_time")+1)
	res := c.local(func(tx *sql.Tx) error {
		// A bind code can be redeemed by the poller outside the API worker.
		// Its shared config lock must serialize with this conflict check.
		locked, err := store.One(c.Ctx, tx, "SELECT updated_time FROM telegram_config WHERE id=1 FOR UPDATE")
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if old.I("updated_time") != locked.I("updated_time") {
			return editConflict("Telegram 配置")
		}
		if e := forbid(c.Ctx, tx, "管理员或告警 Chat ID 已被普通用户绑定", "SELECT 1 FROM user WHERE NULLIF(telegram_chat_id,'') IN (?,?)", v["admin_chat_id"], v["alert_chat_id"]); e != nil {
			return e
		}
		if errors.Is(err, sql.ErrNoRows) {
			v["id"] = 1
			_, insertErr := store.Insert(c.Ctx, tx, "telegram_config", v)
			return insertErr
		}
		// Never write back unrelated settings or worker-owned runtime state.
		updates := Row{"updated_time": v["updated_time"]}
		for _, key := range []string{"enabled", "admin_chat_id", "alert_chat_id", "node_alert_enabled", "node_offline_minutes", "bot_url"} {
			if changed.Has(store.Camel(key)) {
				updates[key] = v[key]
			}
		}
		if changed.Has("channels") {
			updates["channels_json"] = v["channels_json"]
		}
		if token != "" {
			for _, key := range []string{"bot_token_enc", "bot_token_mask", "notify_auth_failed", "bot_username"} {
				updates[key] = v[key]
			}
		}
		if v.S("bot_username") != old.S("bot_username") {
			updates["bot_username"] = v["bot_username"]
		}
		if v.S("bot_url") != old.S("bot_url") && b.S("botUrl") == "" {
			updates["bot_url"] = v["bot_url"]
		}
		if restart {
			updates["notify_epoch"] = v["notify_epoch"]
		}
		return store.Update(c.Ctx, tx, "telegram_config", updates, "id=1 AND updated_time=?", old.I("updated_time"))
	})
	if res.Code == 0 && restart {
		c.refreshReminders.Store(true)
	}
	return res
}
func tgStatus(c *Call) Result {
	cfg, e := c.bot.Config(c.Ctx)
	if e != nil {
		return Failure(e)
	}
	v := Row{"enabled": cfg.Bool("enabled"), "visibleToUser": !c.Admin() && cfg.Bool("enabled")}
	if !v.Bool("visibleToUser") {
		return OK(v)
	}
	u, e := c.One("SELECT * FROM user WHERE id=?", c.Actor.ID)
	if e != nil {
		return Failure(e)
	}
	v["botUrl"] = cfg.S("bot_url")
	v["botUsername"] = cfg.S("bot_username")
	v["channels"] = notify.Channels(cfg)
	v["bound"] = u.S("telegram_chat_id") != ""
	v["chatId"] = u["telegram_chat_id"]
	v["boundTime"] = u["telegram_bound_time"]
	v["notifyEnabled"] = u.Bool("telegram_notify_enabled")
	v["notifyExpireDays"] = u.I("telegram_notify_expire_days")
	v["notifyRemainFlowGb"] = u.I("telegram_notify_remain_flow_gb")
	return OK(v)
}
func (c *Call) userBot() (Row, error) {
	if c.Admin() {
		return nil, reject("管理员请在网站配置页设置 Telegram")
	}
	cfg, e := c.bot.Config(c.Ctx)
	if e != nil {
		return nil, e
	}
	if !cfg.Bool("enabled") {
		return nil, reject("管理员暂未启用 Telegram Bot")
	}
	return cfg, nil
}
func bindCode(c *Call) Result {
	cfg, e := c.userBot()
	if e != nil {
		return Failure(e)
	}
	v, ok := c.bot.Issue(c.Actor.ID, cfg)
	if !ok {
		return Fail("生成绑定链接过于频繁，请 1 分钟后再试")
	}
	return OK(v)
}
func bindBot(c *Call) Result {
	return Fail("请刷新页面，生成一次性绑定码并在机器人私聊中确认")
}
func unbind(c *Call) Result {
	if c.Admin() {
		return Fail("管理员配置请在网站配置页修改")
	}
	if e := c.bot.Bind(c.Ctx, c.Actor.ID, "", nil); e != nil {
		return Failure(e)
	}
	return OK("已解除 Telegram 绑定")
}
func notifyUpdate(c *Call) Result {
	if _, e := c.userBot(); e != nil {
		return Failure(e)
	}
	patch, err := readEdit(c.Body, "expectedChatId", "expectedBoundTime")
	if err != nil {
		return Failure(err)
	}
	if patch.changes.Has("notifyEnabled") {
		if _, ok := patch.changes["notifyEnabled"].(bool); !ok {
			return Fail("请检查提醒开关")
		}
	}
	for key, maxValue := range map[string]int64{"notifyExpireDays": 365, "notifyRemainFlowGb": 10000} {
		if patch.changes.Has(key) {
			if !validNumber(patch.changes, key, 1, maxValue) {
				return Fail("到期阈值为 1 至 365 天，剩余流量阈值为 1 至 10000 GiB")
			}
			patch.changes[key] = patch.changes.I(key)
		}
	}
	err = c.DB.Tx(c.Ctx, func(tx *sql.Tx) error {
		l, e := billing.Lock(c.Ctx, tx, c.Actor.ID)
		if e != nil {
			return e
		}
		if l.Owner.I("status") != 1 || l.Owner.I("role_id") == 0 {
			return reject("账号当前不可用")
		}
		enabled, e := store.Scalar(c.Ctx, tx, "SELECT enabled FROM telegram_config WHERE id=1 LOCK IN SHARE MODE")
		if e != nil {
			return e
		}
		if enabled != 1 {
			return reject("管理员暂未启用 Telegram Bot")
		}
		if l.Owner.S("telegram_chat_id") == "" {
			return reject("请先绑定 Telegram")
		}
		if !sameEditValue(c.Body["expectedChatId"], l.Owner.S("telegram_chat_id")) || !sameEditValue(c.Body["expectedBoundTime"], l.Owner.I("telegram_bound_time")) {
			return editConflict("Telegram 绑定")
		}
		current := Row{"notifyEnabled": l.Owner.Bool("telegram_notify_enabled"), "notifyExpireDays": l.Owner.I("telegram_notify_expire_days"), "notifyRemainFlowGb": l.Owner.I("telegram_notify_remain_flow_gb")}
		next, delta, e := patch.merge(current, map[string]string{"notifyEnabled": "提醒开关", "notifyExpireDays": "到期提醒阈值", "notifyRemainFlowGb": "流量提醒阈值"})
		if e != nil || len(delta) == 0 {
			return e
		}
		on := next.Bool("notifyEnabled")
		v := Row{}
		for _, key := range []string{"notify_enabled", "notify_expire_days", "notify_remain_flow_gb"} {
			if val, changed := delta[store.Camel(key)]; changed {
				v["telegram_"+key] = val
			}
		}
		if e = store.Update(c.Ctx, tx, "user", v, "id=? AND status=1", c.Actor.ID); e != nil {
			return e
		}
		for k, x := range v {
			l.Owner[k] = x
		}
		if !on {
			return l.Suspend(l.Owner, false)
		}
		return l.Reconcile()
	})
	if err != nil {
		return Failure(err)
	}
	return OK(nil)
}
func botTest(c *Call) Result {
	cfg, e := c.bot.Config(c.Ctx)
	if e != nil {
		return Failure(e)
	}
	if !cfg.Bool("enabled") {
		return Fail("请先开启 Telegram Bot")
	}
	var recipient Row
	chat := cfg.S("admin_chat_id")
	if c.Admin() {
		if c.Body.S("target") == "alert" {
			chat = notify.Alert(cfg)
		}
	} else {
		u, e := c.One("SELECT user,telegram_chat_id,telegram_notify_enabled,telegram_notify_expire_days,telegram_notify_remain_flow_gb FROM user WHERE id=?", c.Actor.ID)
		if e != nil {
			return Failure(e)
		}
		recipient = u
		chat = u.S("telegram_chat_id")
		if !u.Bool("telegram_notify_enabled") {
			return Fail("请先开启通知与提醒开关并保存设置")
		}
	}
	if chat == "" {
		return Fail("未绑定 Chat ID")
	}
	text := c.bot.TestText(c.Ctx, cfg, c.Admin() && c.Body.S("target") == "alert", recipient)
	var reply notify.Reply
	if c.Admin() {
		reply = c.bot.Send(c.Ctx, cfg, chat, text)
	} else {
		key := fmt.Sprint("test/", c.Actor.ID)
		if !c.operations.claim(key) {
			return Fail("测试请求过于频繁，请稍后重试")
		}
		defer c.operations.release(key)
		if !c.bot.Allow(key, 1, 15*time.Second) {
			return Fail("测试请求过于频繁，请稍后重试")
		}
		reply = c.bot.Send(c.Ctx, cfg, chat, text)
		if !reply.OK && reply.Code == 403 {
			c.bot.ClearCooldown(key)
		}
	}
	if reply.Code == 403 {
		return Fail("消息被拒绝，请先打开机器人点击 Start，或确认机器人已加入目标群组并有发送权限")
	}
	if !reply.OK {
		return Fail(fmt.Sprintf("测试消息未确认，请检查绑定和凭据（%d）", reply.Code))
	}
	return OK("测试消息发送成功")
}
