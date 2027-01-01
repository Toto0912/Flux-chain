//go:build dbtest

package notify

import (
	"context"
	"encoding/json"
	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/auth"
	"github.com/Toto0912/Flux-chain/panel/internal/settings"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
)

type transport func(*http.Request) (*http.Response, error)

func (f transport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func TestNodeAlerts(t *testing.T) {
	ctx := context.Background()
	cfg, e := settings.Load()
	if e != nil || os.Getenv("FC_DISPOSABLE_DB") != "1" || cfg.Name != "fc2_test_http" {
		t.Fatal("use isolated database")
	}
	cfg.Name += "_alerts"
	db, e := store.Open(ctx, cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	keys, e := auth.New(cfg.Secret)
	if e != nil {
		t.Fatal(e)
	}
	token, e := keys.SealBot("123456:abcdefghijklmnopqrstuvwxyz")
	if e != nil {
		t.Fatal(e)
	}
	run := func(q string, a ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q, a...); err != nil {
			t.Fatal(err)
		}
	}
	run("INSERT INTO telegram_config(id,enabled,node_alert_enabled,node_offline_minutes,alert_chat_id,bot_token_enc) VALUES(1,1,1,1,'987654',?)", token)
	run("UPDATE vite_config SET value='东站 <测试>' WHERE name='app_name'")
	start := Now() - 180000
	run("INSERT INTO node(name,server_ip,port_sta,port_end,secret,created_time,status,last_offline_time) VALUES('edge','192.0.2.1',1,2,'sample',1,0,?),('edge','192.0.2.2',1,2,'private',2,0,?)", start, start)
	online := false
	count := 0
	b := New(db, keys, func(id int64) bool { return online })
	replies := make(chan string, 10)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var msg Row
		if json.NewDecoder(r.Body).Decode(&msg) != nil || msg.S("chat_id") != "987654" {
			t.Error("wrong alert destination")
		}
		replies <- msg.S("text")
		io.WriteString(w, `{"ok":true}`)
	}))
	defer server.Close()
	target, _ := url.Parse(server.URL)
	b.Client.Transport = transport(func(req *http.Request) (*http.Response, error) {
		req.URL.Scheme, req.URL.Host, req.Host = target.Scheme, target.Host, target.Host
		count++
		return http.DefaultTransport.RoundTrip(req)
	})
	validate := func(terms ...string) {
		t.Helper()
		text := <-replies
		for _, v := range terms {
			if !strings.Contains(text, v) {
				t.Errorf("missing %q in %s", v, text)
			}
		}
		for _, v := range []string{"192.0.", "sample", "private", "abcdef", "987654"} {
			if strings.Contains(text, v) {
				t.Fatal("sensitive alert")
			}
		}
		t.Log(text)
	}
	check := func(want int) {
		t.Helper()
		if e := b.NodeAlerts(ctx); e != nil || count != want {
			t.Fatal("alert state", want, count, e)
		}
	}
	check(0)
	b.started = time.Now().Add(-2 * time.Minute)
	check(2)
	check(2)
	begin := time.UnixMilli(start).In(billing.Zone).Format("2006-01-02 15:04:05")
	validate("东站 &lt;测试&gt;", "edge", "同名 1/2", begin, "离线", "阈值 1 分钟", "已持续 3 分")
	validate("同名 2/2", begin, "阈值 1 分钟")
	online = true
	run("UPDATE node SET last_online_time=?", Now())
	check(2)
	back := Now() - 11000
	run("UPDATE node SET last_online_time=?", back)
	check(4)
	check(4)
	finish := time.UnixMilli(back).In(billing.Zone).Format("2006-01-02 15:04:05")
	validate("东站 &lt;测试&gt;", "同名 1/2", "恢复", begin, finish, "离线时长 2 分", "阈值 1 分钟")
	validate("同名 2/2", finish, "阈值 1 分钟")
}
