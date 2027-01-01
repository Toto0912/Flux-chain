//go:build dbtest

package httpapi

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/auth"
	"github.com/Toto0912/Flux-chain/panel/internal/billing"
)

// The remote endpoint is always replaced with a loopback HTTP test server.
type botFixture struct {
	*testSite
	remote atomic.Int64
	sent   atomic.Int64
	checks atomic.Int64
}

func newBotFixture(t *testing.T, label string) *botFixture {
	x := &botFixture{testSite: site(t, label)}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/getUpdates") {
			io.WriteString(w, `{"ok":true,"result":[]}`)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/getMe") {
			x.checks.Add(1)
			io.WriteString(w, `{"ok":true,"result":{"username":"candidate"}}`)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/sendMessage") {
			x.sent.Add(1)
		}
		if code := x.remote.Load(); code != 0 {
			w.WriteHeader(int(code))
			fmt.Fprintf(w, `{"ok":false,"error_code":%d,"parameters":{"retry_after":7}}`, code)
			return
		}
		io.WriteString(w, `{"ok":true,"result":{"message_id":43}}`)
	}))
	t.Cleanup(srv.Close)
	target, _ := url.Parse(srv.URL)
	x.bot.Client.Transport = loopback{target}
	x.adminAPI("telegram/admin/config/update", botEdit(x.adminAPI("telegram/admin/config", nil, 0).row(), Row{"enabled": true, "adminChatId": "123456", "botToken": "1111111:abcdefghijklmnopqrstuvwxy", "nodeOfflineMinutes": 2}), 0)
	x.exec("UPDATE user SET telegram_chat_id='123457',exp_time=? WHERE id=?", millis()+14*billing.Day, x.uid)
	return x
}
func (x *botFixture) config() Row { return x.one("SELECT * FROM telegram_config WHERE id=1") }
func (x *botFixture) subscribe() {
	x.member("telegram/notify/update", subscriptionEdit(x.member("telegram/status", nil, 0).row(), Row{"notifyEnabled": true}), 0)
}
func (x *botFixture) ledger(fn func(*billing.Ledger) error) error {
	return x.DB.Tx(x.ctx, func(tx *sql.Tx) error {
		l, e := billing.Lock(x.ctx, tx, x.uid)
		if e != nil {
			return e
		}
		return fn(l)
	})
}

func TestBotInputAndPermission(t *testing.T) {
	x := newBotFixture(t, "bot_inputs")
	x.subscribe()
	if x.int("SELECT COUNT(*) FROM user WHERE telegram_notify_expire_days=3 AND telegram_notify_remain_flow_gb=5 AND id=?", x.uid) != 1 {
		t.Fatal("null settings did not use defaults")
	}
	saved := x.config()
	for _, id := range []int64{123459, 123457} {
		x.exec("UPDATE user SET status=0 WHERE id=?", x.uid)
		msg := Row{"message": Row{"chat": Row{"id": id, "type": "private"}, "from": Row{"id": id}, "text": "/account"}}
		if e := x.bot.Handle(x.ctx, saved, msg); e != nil {
			t.Fatal(e)
		}
	}
	if x.sent.Load() != 0 {
		t.Error("bot sent unsolicited replies to an unknown or disabled chat")
	}
	x.exec("UPDATE user SET status=1 WHERE id=?", x.uid)
	x.remote.Store(403)
	if msg := Row(x.member("telegram/notify/test", nil, -1)).S("msg"); !strings.Contains(msg, "Start") {
		t.Error("403 lacks Start guidance", msg)
	}
	x.remote.Store(0)
	// A message rejected before the user started the bot is not a successful test.
	c := &Call{App: x.App, Actor: auth.Account{ID: x.uid, Role: 1}, Ctx: x.ctx}
	if got := botTest(c); got.Code != 0 {
		t.Error("failed attempt consumed successful-send cooldown", got.Msg)
	}
	if got := botTest(c); got.Code == 0 || !strings.Contains(got.Msg, "频繁") {
		t.Error("missing successful-send cooldown")
	}
	c.Actor = auth.Account{ID: 1}
	c.Body = Row{"enabled": true, "botUrl": "https://t.me/candidate", "adminChatId": "123456", "channels": []Row{{"url": "http://t.me/a1", "name": "one"}, {"url": "https://t.me/a1", "name": "two"}}}
	if telegramUpdate(c).Code == 0 || x.config().I("updated_time") != saved.I("updated_time") {
		t.Error("duplicate channel survived normalization")
	}
}
func TestBotDeliveryOrderAndCredential(t *testing.T) {
	x := newBotFixture(t, "bot_events")
	n := x.node("entry", "192.0.2.1").I("id")
	for i := 0; i < 18; i++ {
		tid := x.tunnel(fmt.Sprintf("reminder-%d", i), n, 0)
		x.grant(tid)
	}
	x.exec("UPDATE user_tunnel SET exp_time=? WHERE user_id=?", millis()+14*billing.Day, x.uid)
	x.subscribe()
	if err := x.ledger(func(l *billing.Ledger) error {
		grants, e := l.Grants()
		if e != nil {
			return e
		}
		for _, g := range grants {
			if e := l.Apply(g, Row{"in_flow": int64(10 * billing.GiB)}, false); e != nil {
				return e
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if x.int("SELECT COUNT(*) FROM telegram_reminder_event WHERE status='PENDING'") != 54 {
		t.Fatal("all grant thresholds must be recorded")
	}
	saved := x.config()
	x.exec("UPDATE telegram_config SET bot_token_enc='unavailable' WHERE id=1")
	if e := x.bot.Deliver(x.ctx); e != nil {
		t.Fatal(e)
	}
	if x.config().I("notify_auth_failed") != 0 || x.sent.Load() != 0 || x.int("SELECT sum(attempts) FROM telegram_reminder_event") != 0 {
		t.Error("local key failure should not mark remote authentication failed or consume a delivery attempt")
	}
	x.exec("UPDATE telegram_config SET bot_token_enc=?,notify_auth_failed=0 WHERE id=1", saved.S("bot_token_enc"))
	x.exec("UPDATE user SET telegram_next_send_at=0 WHERE id=?", x.uid)
	// After a remote retry the oldest stage may be behind more than one page
	// of later stages that depend on that very receipt.
	x.exec("UPDATE telegram_reminder_event SET next_attempt_at=IF(stage=1,2,1)")
	if e := x.bot.Deliver(x.ctx); e != nil {
		t.Fatal(e)
	}
	if x.int("SELECT COUNT(*) FROM telegram_reminder_event WHERE status='SENT' AND stage=1") != 1 || x.sent.Load() != 1 {
		t.Error("a page of blocked successors prevented all earlier retries")
	}
	x.exec("UPDATE user SET telegram_next_send_at=0 WHERE id=?", x.uid)
	x.exec("UPDATE telegram_config SET notify_auth_failed=1 WHERE id=1")
	before := x.sent.Load()
	checks := x.checks.Load()
	if e := x.bot.Deliver(x.ctx); e != nil {
		t.Fatal(e)
	}
	if x.checks.Load() != checks+1 || x.config().Bool("notify_auth_failed") || x.sent.Load() != before+1 {
		t.Error("successful credential recheck did not resume pending work")
	}
}
func TestBotIndependentSettings(t *testing.T) {
	x := newBotFixture(t, "bot_settings")
	// A concurrent configuration operation for another user must not own
	// the right to save this subscriber's notification settings.
	x.serial <- struct{}{}
	defer func() { <-x.serial }()
	done := make(chan Result, 9)
	start := make(chan struct{})
	for i := 0; i < 9; i++ {
		uid := x.exec("INSERT INTO user(user,pwd,role_id,flow,num,flow_reset_time,exp_time,created_time,status,telegram_chat_id) VALUES(?,'test',1,10,2,0,?,1,1,?)", fmt.Sprintf("notify%d", i), millis()+14*billing.Day, fmt.Sprint(200000+i))
		go func() {
			<-start
			ctx, cancel := context.WithTimeout(x.ctx, 1500*time.Millisecond)
			defer cancel()
			done <- notifyUpdate(&Call{App: x.App, Actor: auth.Account{ID: uid, Role: 1}, Ctx: ctx, Body: Row{"expectedChatId": fmt.Sprint(200000 + i), "expectedBoundTime": int64(0), "original": map[string]any{"notifyEnabled": false}, "changes": map[string]any{"notifyEnabled": true}}})
		}()
	}
	close(start)
	n := 0
	for i := 0; i < 9; i++ {
		if v := <-done; v.Code == 0 {
			n++
		}
	}
	if n != 9 || x.int("SELECT COUNT(*) FROM telegram_reminder_state") != 18 {
		t.Fatalf("independent subscriptions %d/9", n)
	}
}
