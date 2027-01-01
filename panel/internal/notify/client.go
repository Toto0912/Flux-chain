// Package notify talks only to the configured Telegram bot. No SQL transaction
// or node allocation lock is held during long-polling or message delivery.
package notify

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/auth"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

type Row = store.Row
type Bot struct {
	DB                     *store.DB
	Keys                   auth.Keys
	Online                 func(int64) bool
	RuleStates             func(context.Context, string, []Row) (map[int64]string, error)
	OnAuthRecovery         func()
	Client                 *http.Client
	started                time.Time
	mu                     sync.Mutex
	codes                  map[int64]bindCode
	lastLimitSweep         int64
	limits                 map[string][]int64
	lastSearch             map[string]string
	registered, adminScope string
}
type bindCode struct {
	Hash, Signature string
	Until           int64
}

func New(db *store.DB, keys auth.Keys, online func(int64) bool) *Bot {
	return &Bot{DB: db, Keys: keys, Online: online, started: time.Now(), Client: &http.Client{Timeout: 26 * time.Second, CheckRedirect: func(req *http.Request, via []*http.Request) error { return http.ErrUseLastResponse }}, codes: map[int64]bindCode{}, limits: map[string][]int64{}, lastSearch: map[string]string{}}
}

type Reply struct {
	OK         bool            `json:"ok"`
	Result     json.RawMessage `json:"result"`
	Code       int             `json:"error_code"`
	Parameters struct {
		Retry int `json:"retry_after"`
	} `json:"parameters"`
}

var Token = regexp.MustCompile(`^[0-9]{5,16}:[A-Za-z0-9_-]{20,128}$`)
var Admin = regexp.MustCompile(`^-?[1-9][0-9]{4,19}$`)
var User = regexp.MustCompile(`^[1-9][0-9]{4,19}$`)
var URL = regexp.MustCompile(`^(https://t\.me/|tg://)[A-Za-z0-9_/+?=&.-]{1,200}$`)

func Link(s string) string {
	s = strings.TrimSpace(s)
	for _, p := range []string{"https://t.me/", "http://t.me/", "tg://"} {
		if strings.HasPrefix(strings.ToLower(s), p) {
			if p == "tg://" {
				return p + s[len(p):]
			}
			return "https://t.me/" + s[len(p):]
		}
	}
	return s
}
func Now() int64 { return time.Now().UnixMilli() }
func (b *Bot) Config(ctx context.Context) (Row, error) {
	c, e := store.One(ctx, b.DB, "SELECT * FROM telegram_config WHERE id=1")
	if errors.Is(e, sql.ErrNoRows) {
		return Row{"id": 1, "enabled": 0, "node_offline_minutes": 5}, nil
	}
	return c, e
}
func (b *Bot) Call(ctx context.Context, c Row, method string, data Row) Reply {
	if !c.Bool("enabled") {
		return Reply{Code: 403}
	}
	token, e := b.Keys.OpenBot(c.S("bot_token_enc"))
	if e != nil || !Token.MatchString(token) {
		return Reply{Code: 401}
	}
	delay := 9 * time.Second
	if method == "getUpdates" {
		delay = 25 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, delay)
	defer cancel()
	raw, e := json.Marshal(data)
	if e != nil {
		return Reply{Code: 400}
	}
	req, e := http.NewRequestWithContext(ctx, http.MethodPost, "https://api.telegram.org/bot"+token+"/"+method, bytes.NewReader(raw))
	if e != nil {
		return Reply{Code: 400}
	}
	req.Header.Set("Content-Type", "application/json")
	// Do not log errors containing a full URL (includes the bot credential).
	res, e := b.Client.Do(req)
	if e != nil {
		return Reply{Code: -1}
	}
	defer res.Body.Close()
	var reply Reply
	if e = json.NewDecoder(io.LimitReader(res.Body, 4<<20)).Decode(&reply); e != nil {
		return Reply{Code: -1}
	}
	if res.StatusCode != 200 {
		reply.OK = false
	}
	if !reply.OK && reply.Code == 0 {
		reply.Code = res.StatusCode
	}
	return reply
}
func (b *Bot) Send(ctx context.Context, c Row, chat, text string) Reply {
	return b.Call(ctx, c, "sendMessage", Row{"chat_id": chat, "text": text, "parse_mode": "HTML", "disable_web_page_preview": true})
}
func (b *Bot) Allow(key string, max int, window time.Duration) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := Now()
	if now-b.lastLimitSweep >= 60000 {
		for k, times := range b.limits {
			if (strings.HasPrefix(k, "bind/") || strings.HasPrefix(k, "chat-reply/")) && (len(times) == 0 || times[len(times)-1]+60000 <= now) {
				delete(b.limits, k)
			}
		}
		b.lastLimitSweep = now
	}
	valid := b.limits[key][:0]
	for _, t := range b.limits[key] {
		if t+window.Milliseconds() > now {
			valid = append(valid, t)
		}
	}
	if len(valid) >= max {
		return false
	}
	b.limits[key] = append(valid, now)
	return true
}
func (b *Bot) ClearCooldown(key string) { b.mu.Lock(); defer b.mu.Unlock(); delete(b.limits, key) }
func (b *Bot) Invalidate(id int64)      { b.mu.Lock(); defer b.mu.Unlock(); delete(b.codes, id) }
func signature(c Row) string            { return auth.Digest(c.S("bot_token_enc") + "/" + c.S("notify_epoch")) }
func (b *Bot) Issue(id int64, c Row) (Row, bool) {
	if !b.Allow(fmt.Sprintf("link/%d", id), 5, time.Minute) {
		return nil, false
	}
	code := "bind_" + wire.ID()
	b.mu.Lock()
	defer b.mu.Unlock()
	for k, x := range b.codes {
		if x.Until <= Now() {
			delete(b.codes, k)
		}
	}
	b.codes[id] = bindCode{auth.Digest(code), signature(c), Now() + 300000}
	name := c.S("bot_username")
	if name == "" && strings.HasPrefix(c.S("bot_url"), "https://t.me/") {
		name = strings.TrimSuffix(strings.TrimPrefix(c.S("bot_url"), "https://t.me/"), "/")
	}
	out := Row{"code": code, "expiresInSeconds": 300}
	if regexp.MustCompile(`^[A-Za-z0-9_]{3,64}$`).MatchString(name) {
		out["deepLink"] = "https://t.me/" + name + "?start=" + code
	}
	return out, true
}
func (b *Bot) consume(c Row, code string) int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	hash := auth.Digest(code)
	for uid, r := range b.codes {
		if r.Hash == hash {
			delete(b.codes, uid)
			if r.Until > Now() && r.Signature == signature(c) {
				return uid
			}
			break
		}
	}
	return 0
}
func Channels(c Row) []Row {
	list := []Row{}
	_ = wire.Decode([]byte(c.S("channels_json")), &list)
	clean := []Row{}
	for _, v := range list {
		if v.S("name") != "" && URL.MatchString(v.S("url")) {
			clean = append(clean, Row{"name": v.S("name"), "url": v.S("url")})
		}
	}
	return clean
}
func Alert(c Row) string {
	if c.S("alert_chat_id") != "" {
		return c.S("alert_chat_id")
	}
	return c.S("admin_chat_id")
}
