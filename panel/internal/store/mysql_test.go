//go:build dbtest

package store_test

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/settings"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
)

// These tests require explicitly disposable containers. No user database
// name is accepted; the driver creates only fixed fixture connections.
func TestDatabaseMigration(t *testing.T) {
	if os.Getenv("FC_DISPOSABLE_DB") != "1" {
		t.Fatal("requires isolated MySQL fixtures")
	}
	cfg, e := settings.Load()
	if e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	for _, name := range []string{"fresh", "full", "incremental", "first127", "interrupted", "reissued127", "wrong_type", "wrong_index", "broken_json", "no_secret", "wrong_key", "wrong_family", "nonnull_family", "default_family", "restored"} {
		t.Run(name, func(t *testing.T) {
			cfg.Name = "fc2_test_" + name
			db, err := store.Open(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			c, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			exec := func(q string) {
				t.Helper()
				if _, err := c.ExecContext(ctx, q); err != nil {
					t.Fatal(err)
				}
			}
			switch name {
			case "incremental":
				for _, table := range []string{"node", "speed_limit"} {
					exec("ALTER TABLE " + table + " DROP INDEX uk_user_telegram_chat_id, DROP COLUMN telegram_chat_id, DROP COLUMN telegram_bound_time, DROP COLUMN telegram_notify_enabled, DROP COLUMN telegram_notify_expire_days, DROP COLUMN telegram_notify_remain_flow_gb")
				}
				// Incremental installs can inherit the original signed INT key
				// and the database default charset on either auxiliary table.
				exec("ALTER TABLE statistics_flow MODIFY id INT(10) NOT NULL AUTO_INCREMENT")
				exec("ALTER TABLE tunnel_sync CONVERT TO CHARACTER SET utf8")
				exec("ALTER TABLE limiter_cleanup CONVERT TO CHARACTER SET latin1")
			case "wrong_type":
				exec("UPDATE node SET nft_exit_ip='' WHERE nft_exit_ip IS NULL")
				exec("ALTER TABLE node MODIFY nft_exit_ip VARCHAR(42) NOT NULL DEFAULT ''")
			case "wrong_family":
				exec("ALTER TABLE forward MODIFY nft_target_family INT NULL")
			case "nonnull_family":
				exec("UPDATE forward SET nft_target_family=4")
				exec("ALTER TABLE forward MODIFY nft_target_family TINYINT NOT NULL DEFAULT 4")
			case "default_family":
				exec("ALTER TABLE forward MODIFY nft_target_family TINYINT NULL DEFAULT 6")
			case "restored":
				exec("INSERT INTO vite_config(name,value,time) VALUES('_fc2_installation','already-in-v2',123456)")
			case "wrong_index":
				exec("ALTER TABLE engine_resource DROP INDEX idx_engine_lease")
			case "broken_json":
				exec("UPDATE forward_chain SET paths_json='[broken'")
			case "wrong_key":
				exec("INSERT INTO telegram_config(id,bot_token_enc) VALUES(1,'unreadable')")
			case "no_secret":
				if _, err := store.Inspect(ctx, c, ""); err == nil {
					t.Fatal("missing secret accepted")
				}
				return
			}
			before, err := store.Inspect(ctx, c, cfg.Secret)
			if err != nil {
				t.Fatal(err)
			}
			if name == "first127" || name == "interrupted" || name == "reissued127" {
				a := store.Acceptance{Source: "1.2.7", Database: cfg.Name, Batch: "upgrade", Backup: strings.Repeat("a", 64), Stopped: true, Digest: before.Digest}
				if _, e := store.Freeze(ctx, c, cfg.Secret, t.TempDir(), a); e == nil || store.Ready(ctx, c) == nil {
					t.Fatal("v1.2.7 may only upgrade through v1.9.9")
				}
				if name != "reissued127" && !before.MissingExit {
					t.Fatal("missing column went unnoticed")
				}
				return
			}
			if strings.HasPrefix(name, "wrong_") || strings.HasSuffix(name, "_family") || name == "restored" || name == "broken_json" {
				if len(before.Blocked) == 0 {
					t.Fatal("accepted incompatible DB")
				}
				if name != "broken_json" && name != "wrong_key" && name != "restored" && store.Ready(ctx, c) == nil {
					t.Fatal("normal startup must stop")
				}
				return
			}
			if len(before.Blocked) != 0 || len(before.Tables) != 26 {
				t.Fatal(before.Blocked, len(before.Tables))
			}
			if name != "fresh" && before.Pending["engine-state"] == 0 {
				t.Fatal("pending operation forgotten")
			}
			if name == "fresh" {
				if before.Source != "fresh" || store.Ready(ctx, c) != nil {
					t.Fatal("bad fresh site")
				}
				if _, err = store.Verify(ctx, c, cfg.Secret, before.Digest); err != nil {
					t.Fatal(err)
				}
				return
			}
			if before.Source != "legacy" || store.Ready(ctx, c) == nil {
				t.Fatal("legacy site already active")
			}
			again, err := store.Inspect(ctx, c, cfg.Secret)
			if err != nil || again.Digest != before.Digest {
				t.Fatal("check changed data", err)
			}
			dir := t.TempDir()
			a := store.Acceptance{Database: cfg.Name, Source: "1.9.9", Backup: strings.Repeat("1", 64), Batch: "batch001", Stopped: true, Digest: before.Digest}
			for _, reserved := range []string{"new", "activation"} {
				invalid := a
				invalid.Batch = reserved
				if _, err := store.Apply(ctx, c, cfg.Secret, dir, invalid); err == nil {
					t.Fatal("reserved batch accepted")
				}
			}
			bad := a
			bad.Stopped = false
			if _, err := store.Apply(ctx, c, cfg.Secret, dir, bad); err == nil {
				t.Fatal("missing freeze")
			}
			if _, err := store.Freeze(ctx, c, cfg.Secret, dir, a); err != nil {
				t.Fatal(err)
			}
			other, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer other.Close()
			if _, err := other.ExecContext(ctx, "SELECT GET_LOCK(CONCAT('fc2:',SHA1(DATABASE())),0)"); err != nil {
				t.Fatal(err)
			}
			if _, err := store.Apply(ctx, c, cfg.Secret, dir, a); err == nil {
				t.Fatal("accepted competing migration")
			}
			if _, err := other.ExecContext(ctx, "SELECT RELEASE_LOCK(CONCAT('fc2:',SHA1(DATABASE())))"); err != nil {
				t.Fatal(err)
			}

			after, err := store.Apply(ctx, c, cfg.Secret, dir, a)
			if err != nil {
				t.Fatal(err)
			}
			if after.MissingExit || after.Digest != before.Digest {
				t.Fatal("migration changed business rows")
			}
			if _, err := os.Stat(filepath.Join(dir, "migration", "progress.json")); err != nil {
				t.Fatal(err)
			}
			if _, err = store.Apply(ctx, c, cfg.Secret, dir, a); err != nil {
				t.Fatal("retry", err)
			}
			if _, err = store.Verify(ctx, c, cfg.Secret, a.Digest); err != nil {
				t.Fatal("verify", err)
			}
			if _, err = store.Verify(ctx, c, "another-key", a.Digest); err == nil {
				t.Fatal("credential binding missing")
			}
			if name != "fresh" {
				exec("UPDATE user SET in_flow=in_flow+1 WHERE id=2")
				if _, err = store.Verify(ctx, c, cfg.Secret, a.Digest); err == nil {
					t.Fatal("counter drift not detected")
				}
				if _, err := store.Apply(ctx, c, cfg.Secret, dir, a); err == nil {
					t.Fatal("stale snapshot accepted")
				}
			}
			if err = db.Tx(ctx, func(tx *sql.Tx) error {
				if _, err := tx.ExecContext(ctx, "UPDATE user SET in_flow=0 WHERE id=2"); err != nil {
					return err
				}
				return context.Canceled
			}); err != context.Canceled {
				t.Fatal("rollback", err)
			}
			if name != "fresh" {
				n, err := store.Scalar(ctx, c, "SELECT in_flow FROM user WHERE id=2")
				if err != nil || n != 62 {
					t.Fatal("transaction not rolled back", n, err)
				}
			}
		})
	}
}
