package httpapi

import (
	"context"
	"errors"
	"fmt"
	"github.com/Toto0912/Flux-chain/panel/internal/control"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"log/slog"
	"strings"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/auth"
	"github.com/Toto0912/Flux-chain/panel/internal/captcha"
	"github.com/Toto0912/Flux-chain/panel/internal/session"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
)

func (a *App) authRoutes() {
	a.route("POST", "config/get", Public, func(c *Call) Result {
		if c.Body.S("name") != "app_name" {
			return Reply(403, "此配置项不公开", nil)
		}
		row, err := c.One("SELECT id,name,value,time FROM vite_config WHERE name='app_name'")
		if err != nil {
			return Fail("配置不存在")
		}
		return OK(row)
	})
	a.route("POST", "captcha/check", Public, func(c *Call) Result {
		v, err := c.Setting("captcha_enabled", "false")
		if err != nil {
			return Failure(err)
		}
		if v == "true" {
			return OK(1)
		}
		return OK(0)
	})
	a.route("POST", "captcha/generate", Public, func(c *Call) Result {
		mode, err := c.Setting("captcha_type", "RANDOM")
		if err != nil {
			return Failure(err)
		}
		question, err := a.Captcha.Generate(mode)
		if err != nil {
			return Raw(Row{"code": 4001, "msg": "验证码生成失败"})
		}
		return Raw(question)
	})
	a.route("POST", "captcha/verify", Public, func(c *Call) Result {
		var q captcha.Request
		if c.Decode(&q) != nil || !a.Captcha.Verify(q) {
			return Raw(Row{"code": 4001, "msg": "验证失败", "data": nil})
		}
		return Raw(Row{"code": 200, "msg": "success", "data": Row{"validToken": q.ID}})
	})
	a.route("POST", "user/login", Public, login)
	a.route("POST", "user/updatePassword", Signed, changePassword)
}
func login(c *Call) Result {
	var req struct{ Username, Password, CaptchaID string }
	if c.Decode(&req) != nil || strings.TrimSpace(req.Username) == "" {
		return Reply(500, "用户名不能为空", nil)
	}
	if strings.TrimSpace(req.Password) == "" {
		return Reply(500, "密码不能为空", nil)
	}
	enabled, err := c.Setting("captcha_enabled", "false")
	if err != nil {
		return Failure(err)
	}
	if enabled == "true" && !c.Captcha.Consume(req.CaptchaID) {
		return Fail("验证码校验失败")
	}
	if !c.admission.permit(loginKey(req.Username), 15, time.Minute) {
		return busyAuth()
	}
	data, err := c.Auth.Login(c.Ctx, req.Username, req.Password)
	if err != nil {
		return Fail(err.Error())
	}
	return OK(data)
}
func changePassword(c *Call) Result {
	var r struct{ NewUsername, CurrentPassword, NewPassword, ConfirmPassword string }
	if c.Decode(&r) != nil {
		return Reply(400, "请求格式错误", nil)
	}
	// A password change leaves the current name untouched. Initial setup
	// still requires an explicit username, as does any requested rename.
	if !c.Body.Has("newUsername") && !c.Actor.Initial {
		r.NewUsername = c.Actor.Name
	}
	for _, p := range [][2]string{{r.NewUsername, "新用户名"}, {r.CurrentPassword, "当前密码"}, {r.NewPassword, "新密码"}, {r.ConfirmPassword, "确认密码"}} {
		if strings.TrimSpace(p[0]) == "" {
			return Reply(500, p[1]+"不能为空", nil)
		}
	}
	if err := c.Auth.Change(c.Ctx, c.Actor, r.NewUsername, r.CurrentPassword, r.NewPassword, r.ConfirmPassword); err != nil {
		if errors.Is(err, store.ErrConflict) {
			return Failure(editConflict("账号凭据"))
		}
		return Fail(err.Error())
	}
	return OK("账号密码修改成功")
}
func (a *App) sessionHooks() session.Hooks {
	return session.Hooks{
		History: func(ctx context.Context, s wire.Site, p wire.ReclaimReceipt) error {
			if !a.managed || a.maintenance() {
				return nil
			}
			if err := control.AdmitPeer(ctx, a.DB, s, p); err != nil {
				slog.Warn("节点授权记录与面板进度不符，请核实实例和最近备份", "node", s.NodeID, "instance", s.InstanceID, "class", fmt.Sprintf("%T", err))
				return err
			}
			return nil
		},
		Survey: func(id int64) (string, bool) { return a.Control.ReviewBatch(id) },
		Authenticate: func(ctx context.Context, secret string) (session.Identity, error) {
			var id int64
			err := a.DB.QueryRowContext(ctx, "SELECT id FROM node WHERE BINARY secret=?", secret).Scan(&id)
			return session.Identity{ID: id, DNS: a.interval(ctx), Generation: auth.Digest(secret)}, err
		},
		Report:  a.reports,
		Admit:   a.admit,
		Changed: a.nodeChanged,
		Event:   a.observe,
	}
}
