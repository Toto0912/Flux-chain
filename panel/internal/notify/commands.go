package notify

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"html"
	"log/slog"
	"math/big"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/auth"
	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func authShort(s string) string { return auth.Digest(s)[:20] }
func escape(s string) string    { return html.EscapeString(s) }
func wait(ctx context.Context, t time.Duration) bool {
	timer := time.NewTimer(t)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// Poll is single-owner and uses a durable high-water mark per credential.
// The DB lock lives on a pinned connection and is released before exit.
func (b *Bot) Poll(ctx context.Context) error {
	cfg, e := b.Config(ctx)
	if e != nil || !cfg.Bool("enabled") {
		return e
	}
	conn, e := b.DB.LockConn(ctx)
	if e != nil {
		return e
	}
	defer conn.Close()
	var acquired int
	if e = conn.QueryRowContext(ctx, "SELECT GET_LOCK(CONCAT('fc-tg-',LEFT(SHA2(DATABASE(),256),48)),0)").Scan(&acquired); e != nil || acquired != 1 {
		return e
	}
	defer func() {
		deferCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, _ = conn.ExecContext(deferCtx, "SELECT RELEASE_LOCK(CONCAT('fc-tg-',LEFT(SHA2(DATABASE(),256),48)))")
	}()
	key := "updates-v2/" + authShort(cfg.S("bot_token_enc"))
	offset, e := store.Scalar(ctx, conn, "SELECT last_sent_time FROM telegram_user_alert_log WHERE alert_key=?", key)
	if e != nil && !errors.Is(e, sql.ErrNoRows) {
		return e
	}
	for ctx.Err() == nil {
		if conn.PingContext(ctx) != nil {
			return sql.ErrConnDone
		}
		b.registerCommands(ctx, cfg)
		reply := b.Call(ctx, cfg, "getUpdates", Row{"offset": offset, "timeout": 15, "limit": 50, "allowed_updates": []string{"message", "callback_query"}})
		if !reply.OK {
			delay := time.Second * 3
			switch reply.Code {
			case 429:
				delay = time.Duration(max(1, reply.Parameters.Retry)) * time.Second
			case 409:
				delay = 30 * time.Second
				slog.Warn("telegram polling conflict")
			case 401:
				delay = 60 * time.Second
			}
			wait(ctx, delay)
			return nil
		}
		var list []Row
		if e = wire.Decode(reply.Result, &list); e != nil {
			return e
		}
		current, err := b.Config(ctx)
		if err != nil {
			return err
		}
		if !current.Bool("enabled") || signature(current) != signature(cfg) {
			return nil
		}
		cfg = current
		for _, u := range list {
			id := u.I("update_id")
			if id <= 0 || id < offset {
				continue
			}
			// Persist before command side effects. Replayed callbacks must never
			// bind a second account or repeatedly deliver a command response.
			offset = id + 1
			if _, err = conn.ExecContext(ctx, `INSERT INTO telegram_user_alert_log(alert_key,last_sent_time) VALUES(?,?) ON DUPLICATE KEY UPDATE last_sent_time=GREATEST(last_sent_time,VALUES(last_sent_time))`, key, offset); err != nil {
				return err
			}
			if err = b.Handle(ctx, cfg, u); err != nil {
				slog.Warn("telegram update failed", "update", id)
			}
		}
		if len(list) == 0 {
			wait(ctx, 300*time.Millisecond)
		}
	}
	return nil
}
func object(v any) Row {
	switch m := v.(type) {
	case map[string]any:
		return Row(m)
	case Row:
		return m
	}
	return nil
}
func (b *Bot) Handle(ctx context.Context, c, update Row) error {
	msg := object(update["message"])
	cb := object(update["callback_query"])
	sender := object(msg["from"])
	if cb != nil {
		msg = object(cb["message"])
		sender = object(cb["from"])
		b.Call(ctx, c, "answerCallbackQuery", Row{"callback_query_id": cb.S("id")})
	}
	chat := object(msg["chat"])
	id, kind := chat.S("id"), chat.S("type")
	if id == "" || sender.Bool("is_bot") {
		return nil
	}
	admin := c.S("admin_chat_id") == id
	if kind == "private" {
		if sender.S("id") != id {
			return nil
		}
	} else {
		if !admin || kind != "group" && kind != "supergroup" || sender.I("id") <= 0 {
			return nil
		}
		reply := b.Call(ctx, c, "getChatMember", Row{"chat_id": id, "user_id": sender.I("id")})
		var member Row
		if !reply.OK || wire.Decode(reply.Result, &member) != nil || member.S("status") != "creator" && member.S("status") != "administrator" {
			return nil
		}
	}
	var arg, cmd string
	if cb != nil {
		prefix := "cb:usr:"
		if admin {
			prefix = "cb:adm:"
		}
		if !strings.HasPrefix(cb.S("data"), prefix) {
			return nil
		}
		cmd = strings.TrimPrefix(cb.S("data"), prefix)
	} else {
		word, tail, _ := strings.Cut(strings.TrimSpace(msg.S("text")), " ")
		word, username, mentioned := strings.Cut(word, "@")
		if !strings.HasPrefix(word, "/") || mentioned && !strings.EqualFold(c.S("bot_username"), username) {
			return nil
		}
		cmd = strings.ToLower(strings.TrimPrefix(word, "/"))
		arg = strings.TrimSpace(tail)
	}
	var u Row
	if !admin {
		if cmd == "start" && strings.HasPrefix(arg, "bind_") {
			if kind != "private" || !b.Allow("bind/"+id, 8, time.Minute) {
				return nil
			}
			uid := b.consume(c, arg)
			if uid == 0 || b.Bind(ctx, uid, id, c) != nil {
				b.Send(ctx, c, id, "绑定码已失效或 Chat ID 已被占用，请重新生成。")
				return nil
			}
		}
		user, e := store.One(ctx, b.DB, "SELECT * FROM user WHERE telegram_chat_id=? AND status=1 AND role_id<>0", id)
		if errors.Is(e, sql.ErrNoRows) {
			return nil
		}
		if e != nil {
			return e
		}
		u = user
	}
	text, keys, err := b.menu(ctx, c, id, u, cmd, arg)
	if err != nil || text == "" {
		return err
	}
	// Role and chat ownership may have changed while fetching menu data.
	fresh, e := b.Config(ctx)
	if e != nil {
		return e
	}
	if !fresh.Bool("enabled") || fresh.I("updated_time") != c.I("updated_time") || signature(c) != signature(fresh) {
		return nil
	}
	if !admin {
		n, e := store.Scalar(ctx, b.DB, "SELECT COUNT(*) FROM user WHERE id=? AND telegram_chat_id=? AND status=1 AND role_id<>0", u.I("id"), id)
		if e != nil || n != 1 {
			return e
		}
	}
	data := Row{"chat_id": id, "text": text, "reply_markup": Row{"inline_keyboard": keys}, "parse_mode": "HTML", "disable_web_page_preview": true}
	method := "sendMessage"
	if cb != nil {
		method = "editMessageText"
		data["message_id"] = msg.I("message_id")
	}
	if b.Allow("chat-reply/"+id, 12, 10*time.Second) && b.Allow("command-reply", 20, time.Second) {
		b.Call(ctx, fresh, method, data)
	}
	return nil
}
func masked(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return "-"
	}
	if h, p, e := net.SplitHostPort(s); e == nil {
		return net.JoinHostPort(masked(h), p)
	}
	if ip, e := netip.ParseAddr(strings.Trim(s, "[]")); e == nil {
		ip = ip.Unmap()
		if ip.Is4() {
			a := ip.As4()
			return fmt.Sprintf("%d.%d.*.*", a[0], a[1])
		}
		a := strings.Split(ip.String(), ":")
		return a[0] + ":" + a[1] + ":*:*"
	}
	parts := strings.Split(strings.TrimSuffix(s, "."), ".")
	first := []rune(parts[0])
	prefix := "*"
	if len(first) > 2 {
		prefix = string(first[:2]) + "*"
	}
	if len(parts) > 2 && len(first) > 2 {
		prefix += ".*"
	}
	if len(parts) > 1 {
		return prefix + "." + parts[len(parts)-1]
	}
	return prefix
}
func hide(s string) string {
	var parts []string
	for _, p := range strings.FieldsFunc(s, func(r rune) bool { return r == ',' || r == '\r' || r == '\n' }) {
		if len(parts) >= 3 {
			parts = append(parts, "…")
			break
		}
		parts = append(parts, masked(p))
	}
	if len(parts) == 0 {
		return "-"
	}
	return escape(strings.Join(parts, ", "))
}
func status(r Row) string {
	if r.I("status") != 1 {
		return "已停用"
	}
	if r.I("exp_time") <= Now() {
		return "已到期"
	}
	if billing.Balance(r).Sign() == 0 {
		return "已耗尽"
	}
	return "正常"
}
func stats(r Row) string {
	exp := "未设置到期时间"
	if r.I("exp_time") > 0 {
		exp = time.UnixMilli(r.I("exp_time")).In(billing.Zone).Format("2006-01-02 15:04") + " 到期"
	}
	left, _ := billing.Balance(r).Float64()
	return fmt.Sprintf("%s · 剩余 %.2f / %d GiB · %s", status(r), left/billing.GiB, r.I("flow"), exp)
}

func limits(r Row) string {
	reset := "不自动重置"
	if d := r.I("flow_reset_time"); d > 0 {
		reset = fmt.Sprintf("每月 %d 日重置", d)
	}
	return fmt.Sprintf("配额 %d 条 · %s", r.I("num"), reset)
}

func firstTarget(s string) string {
	targets := strings.FieldsFunc(s, func(r rune) bool { return r == ',' || r == '\n' || r == '\r' })
	if len(targets) == 0 {
		return "-"
	}
	out := escape(masked(targets[0]))
	if len(targets) > 1 {
		out += fmt.Sprintf(" (+%d)", len(targets)-1)
	}
	return out
}

func selectedRoute(r Row) string {
	var p struct {
		Available bool     `json:"available"`
		MS        *float64 `json:"latencyMs"`
	}
	if wire.Decode([]byte(r.S("selected_route")), &p) != nil {
		return "等待探测"
	}
	detail := "待探测或不可用"
	if p.Available {
		detail = "可用"
	}
	if p.MS != nil {
		detail += fmt.Sprintf(" %.1f ms", *p.MS)
	}
	return fmt.Sprintf("路径 %d · %s", r.I("selected_path_index")+1, detail)
}

// MySQL SUM on BIGINT is decimal. Keep both directions exact until
// formatting the result, including aggregates larger than one rule.
func transferSize(s string) string {
	n, ok := new(big.Int).SetString(s, 10)
	if !ok || n.Sign() <= 0 {
		return "0 B"
	}
	for _, unit := range []struct {
		size int64
		name string
	}{{1 << 40, "TiB"}, {1 << 30, "GiB"}, {1 << 20, "MiB"}, {1 << 10, "KiB"}} {
		base := big.NewInt(unit.size)
		if n.Cmp(base) >= 0 {
			return new(big.Rat).SetFrac(n, base).FloatString(2) + " " + unit.name
		}
	}
	return n.String() + " B"
}

// Read only small rule fields for the full visible set. Large path and
// target columns are fetched for the requested page below.
type menuScope struct {
	states                 map[int64]string
	total, running, paused int
	traffic                big.Int
}

const userForwards = " FROM forward f JOIN tunnel t ON t.id=f.tunnel_id WHERE f.user_id=?"

func (b *Bot) scope(ctx context.Context, kind string, uid int64) (menuScope, error) {
	var v menuScope
	var rows []Row
	var e error
	if kind == "chain" {
		rows, e = store.Rows(ctx, b.DB, "SELECT id,status FROM forward_chain")
	} else {
		rows, e = store.Rows(ctx, b.DB, "SELECT f.id,f.status,CAST(f.in_flow AS DECIMAL(24))+f.out_flow AS amount"+userForwards, uid)
	}
	if e != nil {
		return v, e
	}
	v.total = len(rows)
	if b.RuleStates != nil {
		v.states, e = b.RuleStates(ctx, kind, rows)
		if e != nil {
			return v, e
		}
	}
	for _, r := range rows {
		if n, ok := new(big.Int).SetString(r.S("amount"), 10); ok {
			v.traffic.Add(&v.traffic, n)
		}
		label := v.states[r.I("id")]
		if label == "运行中" || v.states == nil && r.I("status") == 1 {
			v.running++
		}
		if label == "暂停" || v.states == nil && r.I("status") == 0 {
			v.paused++
		}
	}
	return v, nil
}

func button(name, action string) Row { return Row{"text": name, "callback_data": action} }
func (b *Bot) menu(ctx context.Context, c Row, chat string, user Row, cmd, arg string) (string, [][]Row, error) {
	var keys [][]Row
	admin := user == nil
	prefix := "cb:usr:"
	if admin {
		prefix = "cb:adm:"
	}
	values := strings.Split(cmd, ":")
	page := 1
	if len(values) > 1 {
		page, _ = strconv.Atoi(values[len(values)-1])
	}
	what := values[0]
	title := ""
	var states map[int64]string
	var rows []Row
	var e error
	size := 6
	if what == "nodes" || what == "account" || what == "users" || what == "find" || what == "us" || what == "search" || what == "user" {
		size = 8
	}
	total := -1
	back := ""
	address := what + ":"
	if admin {
		switch what {
		case "nodes":
			title = "节点状态"
			rows, e = store.Rows(ctx, b.DB, "SELECT id,name,server_ip,version,port_sta,port_end,last_online_time,last_offline_time FROM node ORDER BY id")
			online := 0
			for _, r := range rows {
				r["connected"] = b.Online(r.I("id"))
				if r.Bool("connected") {
					online++
				}
			}
			title += fmt.Sprintf(" · 在线 %d/%d", online, len(rows))
		case "chains":
			count, err := b.scope(ctx, "chain", 0)
			if err != nil {
				return "", nil, err
			}
			total, states = count.total, count.states
			title = fmt.Sprintf("转发链 · 运行中 %d/%d", count.running, total)
			page = max(1, min(page, (total+size-1)/size))
			// Avoid reading every serialized path for every chain in a chat request.
			rows, e = store.Rows(ctx, b.DB, `SELECT f.id,f.name,f.remote_addr,f.target_host,f.target_port,f.in_port,f.status,
			f.strategy,f.protocol,f.probe_mode,n.name AS entry_name,f.selected_path_index,
			JSON_EXTRACT(IF(JSON_VALID(f.paths_json),f.paths_json,'[]'),CONCAT('$[',GREATEST(f.selected_path_index,0),']')) AS selected_route
			FROM forward_chain f LEFT JOIN node n ON n.id=f.in_node_id ORDER BY f.sort_order,f.id LIMIT ? OFFSET ?`, size, (page-1)*size)
		case "users", "us", "find", "user", "search":
			if what == "us" {
				b.mu.Lock()
				arg = b.lastSearch[chat]
				b.mu.Unlock()
			}
			title = "用户信息"
			arg = strings.TrimSpace(arg)
			if arg == "" && (what == "find" || what == "user" || what == "search") {
				return "发送 <code>/find 用户名关键词</code> 可模糊查询用户。", [][]Row{{button("全部用户", prefix+"users:1"), button("返回菜单", prefix+"menu")}}, nil
			}
			q := "SELECT id,user,status,flow,in_flow,out_flow,exp_time FROM user WHERE role_id<>0"
			var args []any
			if arg != "" {
				kw := []rune(arg)
				arg = string(kw[:min(60, len(kw))])
				q += " AND LOCATE(?,user)>0"
				args = append(args, arg)
				title = "搜索 " + escape(arg)
				address = "us:"
				back = "users:1"
				b.mu.Lock()
				b.lastSearch[chat] = arg
				b.mu.Unlock()
			} else {
				address = "users:"
			}
			rows, e = store.Rows(ctx, b.DB, q+" ORDER BY id", args...)
			if e == nil && len(rows) == 1 && arg != "" && what != "us" {
				detail, buttons, err := b.menu(ctx, c, chat, nil, fmt.Sprintf("u:%d:s:1:1", rows[0].I("id")), "")
				return "<b>" + title + "</b>\n" + detail, buttons, err
			}
			what = "users"
		case "u":
			if len(values) != 5 {
				return "", nil, nil
			}
			id := store.Int(values[1])
			user, e = store.One(ctx, b.DB, "SELECT id,user,status,flow,in_flow,out_flow,exp_time,flow_reset_time,num,(NULLIF(telegram_chat_id,'') IS NOT NULL) AS bound FROM user WHERE id=? AND role_id<>0", id)
			if e != nil {
				return "账号不存在", [][]Row{{button("返回", prefix+"users:1")}}, nil
			}
			back = "users:" + values[3]
			if values[2] == "s" {
				back = "us:" + values[3]
			}
			address = strings.Join(values[:4], ":") + ":"
		default:
			return "<b>管理员菜单</b>\n输入 /find 用户名 查询账号。", [][]Row{{button("节点状态", prefix+"nodes:1"), button("转发链", prefix+"chains:1")}, {button("用户信息", prefix+"users:1")}}, nil
		}
	} else {
		switch what {
		case "account":
		case "forwards":
			r, err := b.scope(ctx, "forward", user.I("id"))
			if err != nil {
				return "", nil, err
			}
			total, states = r.total, r.states
			page = max(1, min(page, (total+size-1)/size))
			title = fmt.Sprintf("我的转发 · 共 %d 条\n运行中 %d · 暂停 %d · 总流量 %s", total, r.running, r.paused, transferSize(r.traffic.String()))
			rows, e = store.Rows(ctx, b.DB, "SELECT f.id,f.name,f.status,t.in_ip,t.name AS tunnel_name,f.in_port,f.remote_addr,CAST(f.in_flow AS DECIMAL(24))+f.out_flow AS rule_bytes"+userForwards+" ORDER BY f.id LIMIT ? OFFSET ?", user.I("id"), size, (page-1)*size)
		default:
			keys = append(keys, []Row{button("我的账号", prefix+"account:1"), button("我的转发", prefix+"forwards:1")})
			for _, link := range Channels(c) {
				keys = append(keys, []Row{{"text": link.S("name"), "url": link.S("url")}})
			}
			return "<b>" + escape(user.S("user")) + "</b>\n请选择要查询的内容。", keys, nil
		}
	}
	if what == "account" || what == "u" {
		title = escape(user.S("user")) + "\n" + stats(user) + "\n" + limits(user)
		head := "已授权隧道"
		if admin {
			head = "已分配隧道权限"
			v, err := b.scope(ctx, "forward", user.I("id"))
			if err != nil {
				return "", nil, err
			}
			bound := "未绑定"
			if user.Bool("bound") {
				bound = "已绑定"
			}
			title += fmt.Sprintf("\nTelegram %s · 转发 %d 条 · 运行中 %d 条", bound, v.total, v.running)
		}
		rows, e = store.Rows(ctx, b.DB, `SELECT g.status,g.flow,g.in_flow,g.out_flow,g.exp_time,g.num,g.flow_reset_time,
			t.name,t.flow AS flow_mode,s.speed,s.name AS limiter_name
			FROM user_tunnel g JOIN tunnel t ON t.id=g.tunnel_id
			LEFT JOIN speed_limit s ON s.id=g.speed_id AND s.tunnel_id=g.tunnel_id
			WHERE g.user_id=? ORDER BY g.id`, user.I("id"))
		title += fmt.Sprintf("\n%s（%d）", head, len(rows))
	}
	if e != nil {
		return "", nil, e
	}
	paged := total >= 0
	if !paged {
		total = len(rows)
	}
	pages := max(1, (total+size-1)/size)
	page = max(1, min(page, pages))
	text := fmt.Sprintf("<b>%s</b> · 第 %d/%d 页\n", title, page, pages)
	if !paged {
		rows = rows[(page-1)*size : min(page*size, len(rows))]
	}
	for _, r := range rows {
		name := escape(r.S("name"))
		state := "暂停"
		if r.I("status") == 1 {
			state = "启用"
		} else if r.I("status") < 0 {
			state = "待确认"
		}
		if states != nil {
			state = states[r.I("id")]
			if state == "" {
				state = "待确认"
			}
		}
		switch what {
		case "nodes":
			label := "离线"
			if r.Bool("connected") {
				label = "在线"
			}
			version := escape(r.S("version"))
			if version == "" {
				version = "未上报"
			}
			text += fmt.Sprintf("%s · %s · %s\n端口 %d-%d · 版本 %s", name, label, hide(r.S("server_ip")), r.I("port_sta"), r.I("port_end"), version)
			if label == "离线" {
				since, estimated := b.outageStart(r)
				text += fmt.Sprintf(" · 离线 %d 分钟", max(int64(0), Now()-since)/60000)
				if estimated {
					text += "（估算）"
				}
			}
			text += "\n"
		case "chains":
			targets := r.S("remote_addr")
			if targets == "" {
				targets = net.JoinHostPort(r.S("target_host"), r.S("target_port"))
			}
			text += fmt.Sprintf("%s · %s · %s:%d → %s\n%s · %s/%s · %s\n", name, state, escape(r.S("entry_name")), r.I("in_port"), firstTarget(targets), escape(r.S("strategy")), escape(r.S("protocol")), escape(r.S("probe_mode")), selectedRoute(r))
		case "users":
			src := "p"
			if address == "us:" {
				src = "s"
			}
			label := []rune(r.S("user"))
			keys = append(keys, []Row{button(string(label[:min(24, len(label))]), fmt.Sprintf("%su:%d:%s:%d:1", prefix, r.I("id"), src, page))})
			text += escape(r.S("user")) + " · " + stats(r) + "\n"
		case "forwards":
			text += name + "（" + escape(r.S("tunnel_name")) + "） · " + state + " · 合计 " + transferSize(r.S("rule_bytes")) + "\n入口 " + hide(r.S("in_ip")) + ":" + r.S("in_port") + " → " + firstTarget(r.S("remote_addr")) + "\n"
		default:
			speed := "不限速"
			if r.I("speed") > 0 {
				speed = fmt.Sprintf("%d Mbps", r.I("speed"))
				if admin {
					speed = escape(r.S("limiter_name")) + " (" + speed + ")"
				}
			}
			text += name + " · " + stats(r) + "\n限速 " + speed
			if admin {
				mode := "单向"
				if r.I("flow_mode") == 2 {
					mode = "双向"
				}
				text += " · " + mode + " · " + limits(r)
			}
			text += "\n"
		}
	}
	if len(rows) == 0 {
		text += "暂无记录\n"
	}
	var nav []Row
	if page > 1 {
		nav = append(nav, button("上一页", prefix+address+strconv.Itoa(page-1)))
	}
	nav = append(nav, button("刷新", prefix+address+strconv.Itoa(page)))
	if page < pages {
		nav = append(nav, button("下一页", prefix+address+strconv.Itoa(page+1)))
	}
	keys = append(keys, nav)
	footer := []Row{button("返回菜单", prefix+"menu")}
	if back != "" {
		footer = append(footer, button("返回列表", prefix+back))
	}
	return text, append(keys, footer), nil
}
