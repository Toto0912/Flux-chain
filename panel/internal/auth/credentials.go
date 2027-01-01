package auth

import (
	"crypto/hmac"
	"crypto/md5" // legacy credential comparison only
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"github.com/Toto0912/Flux-chain/panel/internal/settings"
	"strconv"
	"strings"
	"time"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"golang.org/x/crypto/pbkdf2"
)

var b64 = base64.RawURLEncoding

func token(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return b64.EncodeToString(b)
}
func RandomToken() string    { return token(32) }
func Digest(s string) string { d := sha256.Sum256([]byte(s)); return hex.EncodeToString(d[:]) }
func legacy(s string) string { v := md5.Sum([]byte(s)); return hex.EncodeToString(v[:]) }
func equal(a, b string) bool { return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1 }
func derive(pass string, salt []byte) string {
	return b64.EncodeToString(pbkdf2.Key([]byte(pass), salt, 210000, 32, sha256.New))
}
func Hash(pass string) string {
	salt := make([]byte, 16)
	if _, err := rand.Read(salt); err != nil {
		panic(err)
	}
	return "p2$" + b64.EncodeToString(salt) + "$" + derive(pass, salt)
}
func Matches(pass, stored string) bool {
	if pass == "" || len(pass) > maxPasswordBytes || len(stored) > 100 {
		return false
	}
	if strings.HasPrefix(stored, "init:") {
		return equal(stored, "init:"+Digest(pass))
	}
	if len(stored) == 32 {
		return equal(strings.ToLower(stored), legacy(pass))
	}
	p := strings.Split(stored, "$")
	if len(p) != 3 || p[0] != "p2" {
		return false
	}
	salt, err := b64.DecodeString(p[1])
	return err == nil && len(salt) == 16 && equal(derive(pass, salt), p[2])
}
func LegacyAdmin(role int64, stored string) bool {
	return role == 0 && equal(strings.ToLower(stored), legacy("admin_user"))
}
func Initial(role int64, stored string) bool {
	return role == 0 && (stored == "!bootstrap" || strings.HasPrefix(stored, "init:") || LegacyAdmin(role, stored))
}

type Keys struct {
	secret string
	bot    *wire.AESCrypto
}

func New(secret string) (Keys, error) {
	if strings.TrimSpace(secret) == "" {
		return Keys{}, errors.New("JWT_SECRET 未配置")
	}
	c, err := settings.BotCipher(secret)
	return Keys{secret, c}, err
}
func (k Keys) SealBot(s string) (string, error) { return k.bot.EncryptString(s) }
func (k Keys) OpenBot(s string) (string, error) { return k.bot.DecryptString(s) }
func (k Keys) mac(s string) []byte {
	m := hmac.New(sha256.New, []byte(k.secret))
	m.Write([]byte(s))
	return m.Sum(nil)
}
func (k Keys) EchoKey() string { return hex.EncodeToString(k.mac("fluxchain-udp-echo-v2")) }
func (k Keys) credential(sub, pwd string) string {
	return b64.EncodeToString(k.mac("credential-v1." + sub + "/" + pwd))
}

type Account struct {
	ID, Role int64
	Name     string
	Initial  bool
}
type Claims struct {
	Sub        string `json:"sub"`
	Role       *int64 `json:"role_id"`
	User       string `json:"user"`
	Name       string `json:"name"`
	Issued     int64  `json:"iat"`
	Exp        int64  `json:"exp"`
	Credential string `json:"credential"`
}

func (k Keys) Issue(a Account, pwd string, now time.Time) string {
	sub := strconv.FormatInt(a.ID, 10)
	payload, _ := json.Marshal(Claims{sub, &a.Role, a.Name, a.Name, now.Unix(), now.Add(90 * 24 * time.Hour).Unix(), k.credential(sub, pwd)})
	signed := b64.EncodeToString([]byte(`{"alg":"HmacSHA256","typ":"JWT"}`)) + "." + b64.EncodeToString(payload)
	return signed + "." + b64.EncodeToString(k.mac(signed))
}

var ErrAuthentication = errors.New("无效的token或token已过期")

func (k Keys) Parse(token string, now time.Time) (Claims, error) {
	var c Claims
	if len(token) > 8192 {
		return c, ErrAuthentication
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 || !equal(parts[2], b64.EncodeToString(k.mac(parts[0]+"."+parts[1]))) {
		return c, ErrAuthentication
	}
	var h struct{ Alg, Typ string }
	header, e := b64.DecodeString(parts[0])
	payload, e2 := b64.DecodeString(parts[1])
	if e != nil || e2 != nil || json.Unmarshal(header, &h) != nil || h.Alg != "HmacSHA256" || h.Typ != "JWT" || json.Unmarshal(payload, &c) != nil || c.Role == nil || c.Sub == "" || c.Name == "" || c.User != c.Name || c.Exp <= now.Unix() || c.Issued <= 0 || c.Issued > now.Unix()+60 || c.Exp <= c.Issued {
		return Claims{}, ErrAuthentication
	}
	return c, nil
}
