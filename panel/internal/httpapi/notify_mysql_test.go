//go:build dbtest

package httpapi

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/notify"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// All calls, including long polling and getMe, terminate at this loopback server.
type loopback struct{ target *url.URL }

func (l loopback) RoundTrip(r *http.Request) (*http.Response, error) {
	req := r.Clone(r.Context())
	req.URL.Host = l.target.Host
	req.URL.Scheme = l.target.Scheme
	req.Host = l.target.Host
	return http.DefaultTransport.RoundTrip(req)
}
func TestTelegram(t *testing.T) {
	x := site(t, "notify")
	var mu sync.Mutex
	var texts, menus []string
	var tests []Row
	var limited, conflict atomic.Bool
	var update []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var req Row
		_ = wire.Decode(raw, &req)
		mu.Lock()
		defer mu.Unlock()
		switch {
		case strings.HasSuffix(r.URL.Path, "MyCommands"):
			menus = append(menus, string(raw))
			io.WriteString(w, `{"ok":true,"result":true}`)
		case strings.HasSuffix(r.URL.Path, "/getMe"):
			io.WriteString(w, `{"ok":true,"result":{"username":"local_mock"}}`)
		case strings.HasSuffix(r.URL.Path, "/getUpdates"):
			if conflict.Swap(false) {
				io.WriteString(w, `{"ok":false,"error_code":409}`)
				return
			}
			if len(update) > 0 {
				w.Write(update)
				update = nil
				return
			}
			io.WriteString(w, `{"ok":true,"result":[]}`)
		case strings.HasSuffix(r.URL.Path, "/getChatMember"):
			io.WriteString(w, `{"ok":true,"result":{"status":"member"}}`)
		default:
			texts = append(texts, req.S("text"))
			if strings.Contains(req.S("text"), "测试通知") {
				tests = append(tests, req)
			}
			if limited.Swap(false) {
				io.WriteString(w, `{"ok":false,"error_code":429,"parameters":{"retry_after":7}}`)
				return
			}
			io.WriteString(w, `{"ok":true,"result":{"message_id":34}}`)
		}
	}))
	defer srv.Close()
	target, _ := url.Parse(srv.URL)
	x.bot.Client.Transport = loopback{target}
	cfg := Row{"enabled": true, "botToken": "1234567:abcdefghijklmnopqrstuvwxy", "adminChatId": "112233", "alertChatId": "112234", "nodeAlertEnabled": true, "nodeOfflineMinutes": 2, "channels": []Row{{"name": "Channel", "url": "http://t.me/public"}}}
	x.adminAPI("telegram/admin/config/update", botEdit(x.adminAPI("telegram/admin/config", nil, 0).row(), cfg), 0)
	x.adminAPI("telegram/admin/config/update", Row{"enabled": false}, 409)
	x.adminAPI("telegram/admin/config/update", Row{"enabled": false, "expectedVersion": 0}, 409)
	v := x.adminAPI("telegram/admin/config", nil, 0).row()
	if !v.Bool("enabled") {
		t.Fatal("stale save disabled bot")
	}
	if !v.Bool("tokenConfigured") || v.S("botUsername") != "local_mock" || v.Has("botTokenEnc") || v.S("botUrl") != "https://t.me/local_mock" {
		t.Fatal("config")
	}
	saved := x.one("SELECT * FROM telegram_config WHERE id=1")
	if strings.Contains(saved.S("bot_token_enc"), "abcdef") {
		t.Fatal("token exposed")
	}
	x.exec("UPDATE vite_config SET value='甲站' WHERE name='app_name'")
	x.adminAPI("telegram/admin/test", Row{"target": "alert"}, 0)
	x.adminAPI("telegram/admin/test", Row{"target": "admin"}, 0)
	x.member("telegram/admin/test", Row{"target": "alert"}, 403)
	x.exec("UPDATE vite_config SET value='乙站' WHERE name='app_name'")
	x.member("telegram/bind", Row{"chatId": "112233"}, -1)
	x.member("telegram/bind", Row{"chatId": "123450"}, -1)
	if x.member("telegram/status", nil, 0).row().Bool("bound") {
		t.Fatal("unverified binding")
	}
	x.member("telegram/unbind", nil, 0)
	x.member("telegram/notify/update", subscriptionEdit(x.member("telegram/status", nil, 0).row(), Row{"notifyEnabled": true}), -1)
	link := x.member("telegram/bind-code", nil, 0).row()
	if !strings.Contains(link.S("deepLink"), "?start=bind_") || link.I("expiresInSeconds") != 300 {
		t.Fatal("link")
	}
	post := func(uid int64, cmd string) Row {
		return Row{"update_id": 900, "message": Row{"chat": Row{"id": uid, "type": "private"}, "from": Row{"id": uid}, "text": cmd}}
	}
	bind := post(123456, "/start "+link.S("code"))
	mu.Lock()
	update, _ = json.Marshal(Row{"ok": true, "result": []Row{bind, bind}})
	mu.Unlock()
	pollFor := func(d time.Duration) {
		ctx, cancel := context.WithTimeout(x.ctx, d)
		defer cancel()
		if e := x.bot.Poll(ctx); e != nil && ctx.Err() == nil {
			t.Fatal(e)
		}
	}
	// A long-lived poll lock must not starve the HTTP and billing pool.
	x.DB.SetMaxOpenConns(1)
	pollFor(750 * time.Millisecond)
	x.DB.SetMaxOpenConns(x.Config.Pool)
	if x.int("SELECT COUNT(*) FROM telegram_user_alert_log WHERE last_sent_time=901") != 1 {
		t.Fatal("offset")
	}
	if status := x.member("telegram/status", nil, 0).row(); status.S("chatId") != "123456" || !status.Bool("bound") {
		t.Fatal("bind code")
	}
	if e := x.bot.Handle(x.ctx, saved, post(999999, "/start "+link.S("code"))); e != nil {
		t.Fatal(e)
	}
	if x.int("SELECT COUNT(*) FROM user WHERE telegram_chat_id='123456'") != 1 {
		t.Fatal("replayed token")
	}
	conflict.Store(true)
	pollFor(150 * time.Millisecond)
	if conflict.Load() {
		t.Fatal("missing 409 handling")
	}
	node := x.node("test<&>", "192.0.2.9")
	tid := x.tunnel("direct", node.I("id"), 0)
	x.grant(tid)
	x.rule(tid, "test<&>", 12000)
	for _, q := range []Row{post(112233, "/find member"), post(112233, "/nodes"), post(123456, "/nodes"), post(123456, "/forwards")} {
		if e := x.bot.Handle(x.ctx, saved, q); e != nil {
			t.Fatal(e)
		}
	}
	mu.Lock()
	joined := strings.Join(texts, "\n")
	mu.Unlock()
	if !strings.Contains(joined, "192.0.*.*") || strings.Contains(joined, "192.0.2.9") || strings.Contains(joined, "203.0.113.9") || !strings.Contains(joined, "&lt;&amp;&gt;") || !strings.Contains(joined, "搜索 member") || strings.Count(joined, "节点状态") != 1 {
		t.Fatal("menu or masking", joined)
	}
	x.member("telegram/notify/update", subscriptionEdit(x.member("telegram/status", nil, 0).row(), Row{"notifyEnabled": true, "notifyExpireDays": 366}), -1)
	options := subscriptionEdit(x.member("telegram/status", nil, 0).row(), Row{"notifyEnabled": true})
	x.member("telegram/notify/update", options, 0)
	x.member("telegram/notify/update", options, 0)
	x.member("telegram/notify/test", nil, 0)
	x.member("telegram/notify/test", nil, -1)
	mu.Lock()
	if len(tests) != 3 {
		t.Errorf("test destinations %d", len(tests))
	} else {
		for i, want := range [][]string{{"112234", "甲站", "节点告警", "阈值 2 分钟"}, {"112233", "甲站", "管理员"}, {"123456", "乙站", "个人提醒", "member"}} {
			text := tests[i].S("text")
			if tests[i].S("chat_id") != want[0] {
				t.Error("wrong destination")
			}
			for _, needle := range want[1:] {
				if !strings.Contains(text, needle) {
					t.Errorf("test missing %s", needle)
				}
			}
			if strings.Contains(text, "11223") || strings.Contains(text, "abcdef") {
				t.Error("private test text")
			}
			t.Log(text)
		}
	}
	mu.Unlock()
	if x.int("SELECT COUNT(*) FROM telegram_reminder_event") != 2 {
		t.Fatal("account+grant time dedup")
	}
	if e := x.DB.Tx(x.ctx, func(tx *sql.Tx) error {
		l, e := billing.Lock(x.ctx, tx, x.uid)
		if e != nil {
			return e
		}
		return l.Apply(l.Owner, Row{"in_flow": int64(10 * billing.GiB)}, false)
	}); e != nil {
		t.Fatal(e)
	}
	if x.int(`SELECT SUM(e.stage) FROM telegram_reminder_event e JOIN telegram_reminder_state s ON s.id=e.state_id WHERE s.metric='FLOW'`) != 7 {
		t.Fatal("missing threshold")
	}
	limited.Store(true)
	if e := x.bot.Deliver(x.ctx); e != nil {
		t.Fatal(e)
	}
	mu.Lock()
	last := texts[len(texts)-1]
	mu.Unlock()
	if !strings.Contains(last, "乙站") || !strings.Contains(last, "member") || !strings.Contains(last, "提醒") {
		t.Errorf("missing reminder context")
	}
	t.Log(last)
	if x.int("SELECT COUNT(*) FROM telegram_reminder_event WHERE error_code=429 AND next_attempt_at>?", millis()+4900) != 1 {
		t.Fatal("retry_after ignored")
	}
	clear := func() {
		x.exec("UPDATE user SET telegram_next_send_at=0")
		x.exec("UPDATE telegram_reminder_event SET next_attempt_at=0")
	}
	clear()
	id := x.int("SELECT MIN(id) FROM telegram_reminder_event")
	stale, e := x.bot.Claim(x.ctx, saved, id, x.uid)
	if e != nil || stale == nil {
		t.Fatal("lease", e)
	}
	x.exec("UPDATE telegram_reminder_event SET lease_until=1 WHERE id=?", id)
	clear()
	if e = x.bot.Deliver(x.ctx); e != nil {
		t.Fatal(e)
	}
	if e = x.bot.Complete(x.ctx, saved, stale, notify.Reply{Code: 400}); e != nil {
		t.Fatal(e)
	}
	if x.int("SELECT COUNT(*) FROM telegram_reminder_event WHERE id=? AND status='SENT' AND message_id=34", id) != 1 {
		t.Fatal("old receipt won")
	}
	// Shutdown after a successful send must still record its result.
	clear()
	next := x.int("SELECT MIN(id) FROM telegram_reminder_event WHERE status='PENDING'")
	v, err := x.bot.Claim(x.ctx, saved, next, x.uid)
	if err != nil || v == nil {
		t.Fatal("claim before shutdown", err)
	}
	stopped, cancelWorker := context.WithCancel(x.ctx)
	cancelWorker()
	if err = x.bot.Complete(stopped, saved, v, notify.Reply{OK: true, Result: json.RawMessage(`{"message_id":35}`)}); err != nil {
		t.Fatal(err)
	}
	if x.int("SELECT COUNT(*) FROM telegram_reminder_event WHERE id=? AND status='SENT' AND message_id=35", next) != 1 {
		t.Fatal("successful receipt lost at shutdown")
	}
	x.adminAPI("user/reset", Row{"id": x.uid, "type": 1}, 0)
	if x.int("SELECT cycle_no FROM telegram_reminder_state WHERE metric='FLOW' AND subject_type='ACCOUNT'") != 2 {
		t.Fatal("quota did not start next cycle")
	}
	if x.int(`SELECT COUNT(*) FROM telegram_reminder_event e JOIN telegram_reminder_state s ON s.id=e.state_id WHERE s.metric='FLOW' AND e.status='PENDING'`) != 0 {
		t.Fatal("stale flow reminder")
	}
	if e := x.DB.Tx(x.ctx, func(tx *sql.Tx) error {
		l, e := billing.Lock(x.ctx, tx, x.uid)
		if e != nil {
			return e
		}
		return l.Apply(l.Owner, Row{"in_flow": int64(10 * billing.GiB)}, false)
	}); e != nil {
		t.Fatal(e)
	}
	clear()
	lastID := x.int("SELECT MAX(id) FROM telegram_reminder_event WHERE status='PENDING' AND stage=4")
	if v, e := x.bot.Claim(x.ctx, saved, lastID, x.uid); e != nil || v != nil {
		t.Fatal("out-of-order zero balance", e)
	}
	// Time stages that elapsed during an outage are cancelled at claim.
	sid := x.int("SELECT id FROM telegram_reminder_state WHERE metric='TIME' AND subject_type='ACCOUNT'")
	_, e = x.DB.ExecContext(x.ctx, "INSERT INTO telegram_reminder_event(state_id,user_id,cycle_no,stage,epoch,chat_id,body,triggered_at,next_attempt_at) SELECT id,user_id,cycle_no,3,epoch,chat_id,'old',?,0 FROM telegram_reminder_state WHERE id=?", millis()-billing.Day, sid)
	if e != nil {
		t.Fatal(e)
	}
	outdated := x.int("SELECT id FROM telegram_reminder_event WHERE state_id=? AND stage=3", sid)
	if v, e := x.bot.Claim(x.ctx, saved, outdated, x.uid); e != nil || v != nil || x.int("SELECT COUNT(*) FROM telegram_reminder_event WHERE id=? AND status='CANCELLED'", outdated) != 1 {
		t.Fatal("late time stage", e)
	}
	second := x.member("telegram/bind-code", nil, 0).row()
	if e := x.bot.Handle(x.ctx, saved, post(123457, "/start "+second.S("code"))); e != nil {
		t.Fatal(e)
	}
	if x.member("telegram/status", nil, 0).row().S("chatId") != "123457" {
		t.Fatal("rebind failed")
	}
	if x.int("SELECT COUNT(*) FROM telegram_reminder_event") != 0 || x.member("telegram/status", nil, 0).row().Bool("notifyEnabled") {
		t.Fatal("switched chat inherited event")
	}
	x.member("telegram/notify/update", options, 409)
	x.member("telegram/notify/update", subscriptionEdit(x.member("telegram/status", nil, 0).row(), Row{"notifyEnabled": true}), 0)
	cfg = Row{"enabled": false}
	x.adminAPI("telegram/admin/config/update", botEdit(x.adminAPI("telegram/admin/config", nil, 0).row(), cfg), 0)
	x.exec("UPDATE user SET exp_time=? WHERE id=?", millis()-1000, x.uid)
	if e := x.accounts(x.ctx); e != nil {
		t.Fatal(e)
	}
	cfg["enabled"] = true
	x.adminAPI("telegram/admin/config/update", botEdit(x.adminAPI("telegram/admin/config", nil, 0).row(), cfg), 0)
	if e := x.accounts(x.ctx); e != nil {
		t.Fatal(e)
	}
	if x.int("SELECT COUNT(*) FROM telegram_reminder_event e JOIN telegram_reminder_state s ON s.id=e.state_id WHERE e.stage=0 AND e.status='PENDING' AND s.subject_type='ACCOUNT' AND s.metric='TIME'") != 1 {
		t.Fatal("missed natural expiry while offline")
	}
	mu.Lock()
	commands := strings.Join(menus, " ")
	mu.Unlock()
	if !strings.Contains(commands, "all_private_chats") || !strings.Contains(commands, "112233") || !strings.Contains(commands, "find") {
		t.Fatal("command scope registration")
	}
	if bytes.Contains([]byte(joined), []byte("abcdefghijklmnopqrst")) {
		t.Fatal("secret in text")
	}
}
