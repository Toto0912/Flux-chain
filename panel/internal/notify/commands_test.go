package notify

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/auth"
)

type localBot func(*http.Request) (*http.Response, error)

func (f localBot) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestMenuPrivacy(t *testing.T) {
	for value, want := range map[string]string{
		"": "-", "133.5.12.34,10.0.1.2": "133.5.*.*, 10.0.*.*", "2001:db8:85a3::1": "2001:db8:*:*", "[2001:db8:85a3::1]:443": "[2001:db8:*:*]:443",
		"1.1.1.1:443": "1.1.*.*:443", "example.com:8443": "ex*.com:8443", "akira.node.xyz:11301": "ak*.*.xyz:11301", "akira.a.b.xyz": "ak*.*.xyz",
		"a.xyz": "*.xyz", "ab.xyz:443": "*.xyz:443", "ab.sub.xyz": "*.xyz",
	} {
		if got := hide(value); got != want {
			t.Errorf("mask %q=%q want %q", value, got, want)
		}
	}
}

func TestBotDeliveryScopes(t *testing.T) {
	keys, err := auth.New("local-test-interoperability-key-01")
	if err != nil {
		t.Fatal(err)
	}
	b := New(nil, keys, nil)
	token := "1234567:abcdefghijklmnopqrstuvwxy"
	secret, e := keys.SealBot(token)
	if e != nil {
		t.Fatal(e)
	}
	c := Row{"enabled": 1, "notify_epoch": 7, "bot_token_enc": secret, "admin_chat_id": "123456"}
	var calls []string
	mode := 200
	b.Client.Transport = localBot(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host != "api.telegram.org" || r.URL.Scheme != "https" || r.Method != "POST" {
			t.Error("invalid bot origin")
		}
		if mode == 0 {
			return nil, errors.New("unavailable " + token)
		}
		body, _ := io.ReadAll(r.Body)
		method := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
		calls = append(calls, method+" "+string(body))
		out, _ := json.Marshal(Row{"ok": mode == 200, "error_code": mode, "parameters": Row{"retry_after": 8}, "description": "private " + token})
		return &http.Response{StatusCode: mode, Body: io.NopCloser(strings.NewReader(string(out)))}, nil
	})
	ctx := context.Background()
	b.registerCommands(ctx, c)
	if len(calls) != 4 || !strings.Contains(calls[2], "all_private_chats") || strings.Contains(calls[2], "nodes") || !strings.Contains(calls[3], "123456") || !strings.Contains(calls[3], "nodes") {
		t.Error("mismatched private and administrator scopes")
	}
	calls = nil
	c["admin_chat_id"] = "-123459"
	b.registerCommands(ctx, c)
	if len(calls) != 5 || !strings.HasPrefix(calls[0], "deleteMyCommands") || !strings.Contains(calls[0], "123456") || !strings.Contains(calls[4], "chat_administrators") {
		t.Error("old administrator scope not removed")
	}
	for _, code := range []int{409, 429, 0} {
		mode = code
		reply := b.Call(ctx, c, "getUpdates", Row{})
		raw, _ := json.Marshal(reply)
		if strings.Contains(string(raw), token) || reply.OK || code != 0 && reply.Code != code || code == 0 && reply.Code != -1 || code == 429 && reply.Parameters.Retry != 8 {
			t.Error("bot transport classification", code)
		}
	}
	issue := func() string {
		link, ok := b.Issue(5, c)
		if !ok {
			t.Fatal("issue")
		}
		return link.S("code")
	}
	code := issue()
	if b.consume(c, code) != 5 || b.consume(c, code) != 0 {
		t.Error("replayed code")
	}
	expired := issue()
	r := b.codes[5]
	r.Until = Now() - 1
	b.codes[5] = r
	if b.consume(c, expired) != 0 {
		t.Error("expired code")
	}
	old := issue()
	c["notify_epoch"] = 8
	if b.consume(c, old) != 0 {
		t.Error("stale credential")
	}
}

func TestNodeOutageUsesCurrentInterval(t *testing.T) {
	b := Bot{started: time.UnixMilli(300)}
	for _, test := range []struct {
		offline, online, start int64
		estimate               bool
	}{
		{100, 200, 300, true}, {200, 100, 200, false}, {0, 0, 300, true}, {100, 400, 400, true},
	} {
		at, est := b.outageStart(Row{"last_offline_time": test.offline, "last_online_time": test.online})
		if at != test.start || est != test.estimate {
			t.Fatal(test, at, est)
		}
	}
}
