package cutover

import (
	"context"
	"errors"
	"os"

	"github.com/Toto0912/Flux-chain/panel/internal/settings"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
)

// Restored reads a stopped panel's activation alongside the matching database.
// It never seeds an installation, enters a new phase or starts tasks.
func Restored(ctx context.Context, q store.Queryer, cfg settings.Config, w *store.Writer) (string, error) {
	c, e := open(cfg)
	if e != nil {
		return "", errors.New("面板状态或安装密钥不匹配")
	}
	r := c.state
	if r.Phase != Active || r.Database != w.DB || r.Server != w.Server || r.Installation == "" || r.verifyActivation(ctx, q) != nil {
		return "", errors.New("数据库身份、接管状态或主机确认不匹配")
	}
	if v := os.Getenv("PANEL_BATCH"); v != "" && v != r.Batch {
		return "", errors.New("部署批次与面板状态不符")
	}
	marker, e := store.One(ctx, q, "SELECT value FROM vite_config WHERE name=?", Marker)
	if e != nil || marker.S("value") != r.Installation {
		return "", errors.New("数据库安装标识不匹配")
	}
	origin, e := store.One(ctx, q, "SELECT * FROM v2_origin WHERE id=1")
	if e != nil || origin.S("batch") != r.Batch || origin.S("backup_ref") != r.Backup || r.Batch != "new" && origin.S("plan_digest") != r.Plan {
		return "", errors.New("冻结备份、计划或数据库批次不匹配")
	}
	return r.Installation, nil
}
