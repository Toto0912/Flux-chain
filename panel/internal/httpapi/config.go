package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"net"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

const dnsInterval = "nft_dns_refresh_interval"
const installURL = "https://github.com/Toto0912/flux-chain/releases/download/v2.0.0/install.sh"

func shellQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", "'\"'\"'") + "'" }
func panelAddress(s string) (string, error) {
	s = strings.TrimRight(strings.TrimSpace(s), "/")
	if s == "" || strings.ContainsAny(s, "\t\n\r\x00 ?#\\") {
		return "", reject("请先在网站配置中设置有效的面板地址")
	}
	scheme := ""
	rest := s
	if first, after, ok := strings.Cut(s, "://"); ok {
		scheme = strings.ToLower(first) + "://"
		rest = after
		if !slices.Contains([]string{"https://", "http://", "ws://", "wss://"}, scheme) {
			return "", reject("不支持的面板协议")
		}
	}
	host, path, slash := strings.Cut(rest, "/")
	if !strings.HasPrefix(host, "[") && strings.Count(host, ":") > 1 {
		// Accept the legacy unbracketed form with a numeric port. Brackets
		// remove ambiguity for bare IPv6 hosts ending in a decimal hextet.
		p := strings.LastIndexByte(host, ':')
		if a, e := netip.ParseAddr(host[:p]); e == nil && a.Is6() && validNumber(Row{"port": host[p+1:]}, "port", 1, 65535) {
			host = net.JoinHostPort(a.String(), host[p+1:])
		} else if a, e := netip.ParseAddr(host); e == nil && a.Is6() {
			host = "[" + a.String() + "]"
		} else {
			return "", reject("IPv6 地址格式无效，请使用方括号")
		}
	}
	result := host
	if slash {
		result += "/" + path
	}
	u, e := url.Parse("https://" + result)
	if e != nil || u.User != nil || u.Hostname() == "" || strings.HasSuffix(host, ":") || u.Port() != "" && !validNumber(Row{"p": u.Port()}, "p", 1, 65535) {
		return "", reject("面板地址格式无效")
	}
	return scheme + result, nil
}
func installNode(c *Call) Result {
	n, e := c.One("SELECT secret FROM node WHERE id=?", c.Body.I("id"))
	if e != nil {
		return Failure(e)
	}
	ip, e := c.Setting("ip", "")
	if e != nil {
		return Failure(e)
	}
	addr, e := panelAddress(ip)
	if e != nil {
		return Failure(e)
	}
	args := " -a " + shellQuote(addr) + " -s " + shellQuote(n.S("secret"))
	online := "curl -fL --retry 2 " + installURL + " -o install.sh && bash ./install.sh" + args
	if !c.Body.Bool("includeOffline") {
		return OK(online)
	}
	return OK(Row{"online": online, "offline": "bash ./install.sh -b ./gost-linux-amd64" + args})
}

var configLabels = map[string]string{
	"ip": "面板地址", "app_name": "应用名称", "captcha_type": "验证码类型", "captcha_enabled": "验证码开关",
	dnsInterval: "DNS 刷新时间", permission.Hours: "离线授权有效期", permission.CapMiB: "离线未确认流量上限",
}

// Both the editor and the locked write path must see identical defaults,
// including optional settings that have no row until they are first saved.
func (c *Call) siteValues(q store.Queryer, lock bool) (Row, wire.ProtectionPolicy, error) {
	query := "SELECT name,value FROM vite_config WHERE name IN ('app_name','ip','captcha_type','captcha_enabled',?) ORDER BY id"
	if lock {
		query += " FOR UPDATE"
	}
	rows, e := store.Rows(c.Ctx, q, query, dnsInterval)
	if e != nil {
		return nil, wire.ProtectionPolicy{}, e
	}
	values := Row{"app_name": "", "ip": "", "captcha_type": "RANDOM", "captcha_enabled": "false", dnsInterval: ""}
	for _, r := range rows {
		values[r.S("name")] = r.S("value")
	}
	p, e := permission.Protection(c.Ctx, q)
	if e != nil {
		return nil, p, e
	}
	values[permission.Hours] = strconv.FormatInt(p.Hours, 10)
	values[permission.CapMiB] = strconv.FormatInt(p.MiB, 10)
	return values, p, nil
}

func listConfig(c *Call) Result {
	values, p, e := c.siteValues(c.DB, false)
	if e != nil {
		return Failure(e)
	}
	values["protectionRevision"] = strconv.FormatInt(p.Revision, 10)
	pending := false
	c.dirty.Range(func(k, v any) bool { pending = true; return false })
	values["nftDnsPending"] = strconv.FormatBool(pending)
	return OK(values)
}
func updateConfig(c *Call) Result  { return c.saveConfig(true) }
func updateConfigs(c *Call) Result { return c.saveConfig(false) }
func (c *Call) saveConfig(single bool) Result {
	patch, err := readEdit(c.Body, "protectionRevision")
	if err != nil {
		return Failure(err)
	}
	values := patch.changes
	if single && len(values) != 1 {
		return Fail("请只提交一项配置")
	}
	if values.Has(permission.Hours) || values.Has(permission.CapMiB) {
		if c.Body.S("protectionRevision") == "" {
			return Failure(editConflict("保护设置版本"))
		}
	} else if c.Body.Has("protectionRevision") {
		return Fail("请一并提交保护设置")
	}
	for k, v := range values {
		s, ok := v.(string)
		_, originalString := patch.original[k].(string)
		if !ok || !originalString || len([]rune(s)) > 200 {
			return Fail("请检查配置值")
		}
		switch k {
		case permission.Hours, permission.CapMiB:
			if _, e := permission.Setting(k, s); e != nil {
				return Fail("离线有效期须为 1–24 小时，未确认流量上限须为 1–4096 MiB，均为整数")
			}
		case dnsInterval:
			s = strings.TrimSpace(s)
			n, e := strconv.Atoi(s)
			if s != "" && (e != nil || n < 30 || n > 3600 || strconv.Itoa(n) != s) {
				return Fail("DNS 刷新时间须为 30–3600 秒的整数，留空恢复默认值")
			}
		case "captcha_enabled":
			if s != "true" && s != "false" {
				return Fail("无效的验证码状态")
			}
		case "captcha_type":
			if !slices.Contains([]string{"RANDOM", "SLIDER", "WORD_IMAGE_CLICK", "ROTATE", "CONCAT"}, s) {
				return Fail("无效的验证码类型")
			}
		case "ip":
			s = strings.TrimSpace(s)
			if s != "" {
				if _, e := panelAddress(s); e != nil {
					return Failure(e)
				}
			}
		case "app_name":
			if strings.TrimSpace(s) == "" {
				return Fail("站点名称不能为空")
			}
		default:
			return Fail("配置项无效")
		}
		values[k] = s
	}

	var dnsChanged bool
	res := c.local(func(tx *sql.Tx) error {
		current, p, e := c.siteValues(tx, true)
		if e != nil {
			return e
		}
		_, delta, e := patch.merge(current, configLabels)
		if e != nil {
			return e
		}
		if e = c.saveProtection(tx, delta, p); e != nil {
			return e
		}
		for k, v := range delta {
			if k == permission.Hours || k == permission.CapMiB {
				continue
			}
			n, e := tx.ExecContext(c.Ctx, "UPDATE vite_config SET value=?,time=? WHERE name=?", v, millis(), k)
			if e != nil {
				return e
			}
			if count, _ := n.RowsAffected(); count == 0 {
				if _, e = store.Insert(c.Ctx, tx, "vite_config", Row{"name": k, "value": v, "time": millis()}); e != nil {
					return e
				}
			}
		}
		dnsChanged = delta.Has(dnsInterval)
		return nil
	})
	if res.Code == 0 && dnsChanged {
		c.updateRuntime()
	}
	return res
}
func (a *App) interval(ctx context.Context) int {
	v, _ := store.Setting(ctx, a.DB, dnsInterval, "")
	n, _ := strconv.Atoi(v)
	if n >= 30 && n <= 3600 {
		return n
	}
	return 300
}
func (a *App) updateRuntime() {
	for _, i := range a.Hub.Online() {
		if i.Active {
			a.dirty.Store(i.NodeID, wire.ID())
		}
	}
}
func (a *App) syncRuntime(ctx context.Context) error {
	var wg sync.WaitGroup
	group := make(chan struct{}, 6)
	a.dirty.Range(func(key, v any) bool {
		id := key.(int64)
		info, ok := a.info(id)
		if !ok || !info.Active || !wire.Has(info.Hello.Features, "nftDomainV1") {
			a.dirty.CompareAndDelete(id, v)
			return true
		}
		select {
		case group <- struct{}{}:
		case <-ctx.Done():
			return false
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-group }()
			run, cancel := context.WithTimeout(ctx, 7*time.Second)
			defer cancel()
			interval := a.interval(run)
			req := nft.RuntimeConfig{Schema: 2, NodeID: id, SessionID: info.ID, ConfigSeq: a.seq.Add(1), DNSRefreshSeconds: &interval}
			var err error
			if a.runtime != nil {
				err = a.runtime(run, info, &req)
			} else {
				err = a.sendConfig(run, req)
			}
			if err == nil && a.current(id, info.ID) {
				err = a.localListeners(run, info)
			}
			if err == nil && a.current(id, info.ID) {
				a.dirty.CompareAndDelete(id, v)
			}
		}()
		return true
	})
	wg.Wait()
	return nil
}
func (a *App) sendConfig(ctx context.Context, req nft.RuntimeConfig) error {
	var ack nft.RuntimeAck
	if e := a.rpc(ctx, req.NodeID, req.SessionID, "NftUpdateRuntimeConfig", req, &ack); e != nil {
		return e
	}
	if !ack.Success || !ack.Persisted || ack.NodeID != req.NodeID || ack.SessionID != req.SessionID || req.DNSRefreshSeconds != nil && (ack.ConfigSeq != req.ConfigSeq || ack.DNSRefreshSeconds != *req.DNSRefreshSeconds) || len(req.Guards) != len(ack.Guards) {
		return errors.New("runtime not confirmed")
	}
	for i, g := range req.Guards {
		if g.GuardAck != ack.Guards[i] {
			return errors.New("guard not confirmed")
		}
	}
	return nil
}
