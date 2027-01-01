package auth

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
)

type Service struct {
	DB   *store.DB
	Keys Keys
}

// Check uses current database authority for every request, including each
// monitoring refresh. Initialization tokens are limited to password changes.
func (s Service) Check(ctx context.Context, t string, allowInitial bool) (Account, error) {
	claims, err := s.Keys.Parse(t, time.Now())
	if err != nil {
		return Account{}, err
	}
	id, err := strconv.ParseInt(claims.Sub, 10, 64)
	if err != nil || id <= 0 {
		return Account{}, ErrAuthentication
	}
	var name, pwd string
	var role int64
	err = s.DB.QueryRowContext(ctx, "SELECT user,pwd,role_id FROM user WHERE id=? AND status=1", id).Scan(&name, &pwd, &role)
	if err != nil || role != *claims.Role || name != claims.User || !equal(claims.Credential, s.Keys.credential(claims.Sub, pwd)) {
		return Account{}, ErrAuthentication
	}
	a := Account{id, role, name, Initial(role, pwd)}
	if a.Initial && !allowInitial {
		return Account{}, ErrAuthentication
	}
	return a, nil
}

type Login struct {
	Token                 string `json:"token"`
	Role                  int64  `json:"role_id"`
	Name                  string `json:"name"`
	RequirePasswordChange bool   `json:"requirePasswordChange"`
}

func (s Service) Login(ctx context.Context, name, pass string) (Login, error) {
	var a Account
	var pwd string
	var status int
	err := s.DB.QueryRowContext(ctx, "SELECT id,user,pwd,role_id,status FROM user WHERE user=? LIMIT 1", name).Scan(&a.ID, &a.Name, &pwd, &a.Role, &status)
	if err != nil || !Matches(pass, pwd) {
		return Login{}, errors.New("账号或密码错误")
	}
	if status != 1 {
		return Login{}, errors.New("账户停用")
	}
	if LegacyAdmin(a.Role, pwd) {
		return Login{}, errors.New("历史默认管理员需在安装主机执行 panel_install.sh init-admin 后初始化")
	}
	if len(pwd) == 32 {
		upgraded := Hash(pass)
		if store.RequireOne(ctx, s.DB, "UPDATE user SET pwd=? WHERE id=? AND BINARY pwd=? AND status=1 AND role_id=?", upgraded, a.ID, pwd, a.Role) != nil {
			return Login{}, errors.New("账号凭据已更新，请重新登录")
		}
		pwd = upgraded
	}
	return Login{s.Keys.Issue(a, pwd, time.Now()), a.Role, a.Name, Initial(a.Role, pwd)}, nil
}
func (s Service) Change(ctx context.Context, a Account, name, current, pass, confirm string) error {
	if pass != confirm {
		return errors.New("新密码和确认密码不匹配")
	}
	if name != a.Name {
		if err := ValidateNewUsername(name); err != nil {
			return err
		}
	}
	if err := ValidateNewPassword(pass); err != nil {
		return err
	}
	var old string
	err := s.DB.QueryRowContext(ctx, "SELECT pwd FROM user WHERE id=? AND status=1 AND role_id=?", a.ID, a.Role).Scan(&old)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrAuthentication
	}
	if err != nil || !Matches(current, old) {
		return errors.New("当前密码错误")
	}
	if Initial(a.Role, old) && (pass == current || pass == "admin_user") {
		return errors.New("请设置新的管理口令")
	}
	// The administrator may rename an account between authentication and
	// this update. Never restore a stale name while changing a password.
	values := store.Row{"pwd": Hash(pass), "updated_time": time.Now().UnixMilli()}
	if name != a.Name {
		values["user"] = name
	}
	err = store.Update(ctx, s.DB, "user", values, "id=? AND BINARY user=? AND BINARY pwd=? AND role_id=? AND status=1", a.ID, a.Name, old, a.Role)
	if errors.Is(err, store.ErrConflict) {
		return err
	}
	if store.Duplicate(err) {
		return errors.New("用户名已存在")
	}
	if err != nil {
		return errors.New("用户更新失败")
	}
	return nil
}
