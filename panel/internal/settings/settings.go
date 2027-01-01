package settings

import (
	"encoding/json"
	"errors"
	"fmt"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata"
)

type Config struct {
	LocalServices                      map[int64][]string
	Host, Name, User, Password, Secret string
	Addr, StateDir                     string
	Pool                               int
	Zone                               *time.Location
	Maintenance                        bool
}

func value(k, v string) string {
	if s := os.Getenv(k); s != "" {
		return s
	}
	return v
}

// ListenAddress is shared with the standalone health command, which does not open MySQL.
func ListenAddress() string { return value("PANEL_LISTEN", ":6365") }

func Load() (Config, error) {
	cfg := Config{Host: value("DB_HOST", "mysql"), Name: os.Getenv("DB_NAME"), User: os.Getenv("DB_USER"), Password: os.Getenv("DB_PASSWORD"), Secret: os.Getenv("JWT_SECRET"), Addr: ListenAddress(), StateDir: value("PANEL_STATE", "/var/lib/fluxchain"), Maintenance: os.Getenv("PANEL_MAINTENANCE") == "1"}
	if strings.TrimSpace(cfg.Name) == "" || cfg.User == "" || cfg.Password == "" || strings.TrimSpace(cfg.Secret) == "" {
		return cfg, errors.New("DB_NAME、DB_USER、DB_PASSWORD 和 JWT_SECRET 必须配置")
	}
	if strings.ContainsAny(cfg.Host, "/?@") || strings.ContainsAny(cfg.Name, "/?") {
		return cfg, errors.New("数据库地址或名称无效")
	}
	port := value("DB_PORT", "3306")
	if host, p, err := net.SplitHostPort(cfg.Host); err == nil {
		cfg.Host = host
		port = p
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return cfg, errors.New("DB_PORT 无效")
	}
	cfg.Host = net.JoinHostPort(strings.Trim(cfg.Host, "[]"), port)
	cfg.Pool, err = strconv.Atoi(value("DB_POOL_MAX", "10"))
	if err != nil || cfg.Pool < 1 || cfg.Pool > 1024 {
		return cfg, fmt.Errorf("DB_POOL_MAX 要求 1–1024")
	}
	// Local non-panel listeners require explicit opt-in on the owner node.
	// The list cannot be used as a shortcut for rule authorization.
	b, readErr := os.ReadFile(filepath.Join(cfg.StateDir, "local-services.json"))
	if readErr == nil {
		if json.Unmarshal(b, &cfg.LocalServices) != nil {
			return cfg, errors.New("自管监听清单格式无效")
		}
		for id, names := range cfg.LocalServices {
			for _, name := range names {
				if id <= 0 || !gost.IsLocal(name) {
					return cfg, errors.New("自管监听清单包含无效或受管服务")
				}
			}
		}
	} else if !os.IsNotExist(readErr) {
		return cfg, readErr
	}
	cfg.Zone, err = time.LoadLocation("Asia/Shanghai")
	return cfg, err
}
