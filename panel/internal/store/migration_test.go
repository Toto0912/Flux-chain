//go:build dbtest && frozen199

package store

import (
	"context"
	"errors"
	"github.com/Toto0912/Flux-chain/panel/internal/settings"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

func TestFrozenUpgrade(t *testing.T) {
	if os.Getenv("FC_DISPOSABLE_DB") != "1" {
		t.Fatal("requires isolated 1.9.9 database")
	}
	ctx := context.Background()
	db, e := Open(ctx, settings.Config{Host: "127.0.0.1:3306", User: "fixture", Password: os.Getenv("FC_PASS"), Name: "fresh126", Pool: 6, Zone: Shanghai})
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	c, e := db.Conn(ctx)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	dir := t.TempDir()
	secret := "disposable-only-database"
	p, e := Inspect(ctx, c, secret)
	if e != nil {
		t.Fatal(e)
	}
	t.Log(p.Source, p.Progress, len(p.Tables), p.Blocked)
	a := Acceptance{Source: "1.9.9", Batch: "upgrade01", Stopped: true, Backup: checksum("a saved backup"), Digest: p.Digest, Database: p.Database}
	if _, e = Apply(ctx, c, secret, dir, a); e == nil {
		t.Fatal("missing freeze")
	}
	if p.Source != "legacy" {
		if _, e = Freeze(ctx, c, secret, dir, a); e == nil {
			t.Fatal("upgraded wrong source")
		}
		if p.Source == "fresh" {
			if _, e = Verify(ctx, c, secret, p.Digest); e != nil {
				t.Fatal(e)
			}
		}
		if p.Source != os.Getenv("FC_SOURCE") {
			t.Fatalf("unexpected source %s", p.Source)
		}
		return
	}
	if len(p.Blocked) != 0 || p.Digest == "" || len(p.Tables) != 26 {
		t.Fatal("unrecognized snapshot")
	}
	if _, e = Freeze(ctx, c, secret, dir, a); e != nil {
		t.Fatal(e)
	}
	if _, e = Freeze(ctx, c, secret, dir, a); e != nil {
		t.Fatal(e)
	}
	invalid := []Acceptance{a, a, a, a, a, a}
	invalid[0].Batch = "another"
	invalid[1].Source = "1.2.7"
	invalid[2].Backup = checksum("different backup")
	invalid[3].Database = "other"
	invalid[4].Digest = checksum("different plan")
	invalid[5].Stopped = false
	for i, b := range invalid {
		if _, e = Apply(ctx, c, secret, dir, b); e == nil {
			t.Fatalf("scope %d", i)
		}
	}
	if os.Getenv("FC_STEPS") == "1" {
		stopped := errors.New("process interrupted")
		for i := 0; i <= len(steps()); i++ {
			for _, point := range []string{"before-intent", "after-intent", "before-apply", "after-apply", "before-progress", "after-progress"} {
				// Lose the actual MySQL session (including the migration lock)
				// between committed DDL and readback on this disposable site.
				loseSession := i == 1 && point == "after-apply"
				disconnected := false
				_, e = apply(ctx, c, secret, dir, a, func(n int, where string) error {
					if n == i && where == point {
						if loseSession {
							id, err := Scalar(ctx, c, "SELECT CONNECTION_ID()")
							if err != nil || id <= 0 {
								t.Fatal("cannot identify the migration session", err)
							}
							if _, err = db.ExecContext(ctx, "KILL CONNECTION "+strconv.FormatInt(id, 10)); err != nil {
								t.Fatal("disconnect disposable migration session", err)
							}
							disconnected = true
							return nil
						}
						return stopped
					}
					return nil
				})
				if loseSession {
					if !disconnected || e == nil {
						t.Fatal("lost MySQL connection did not stop the migration")
					}
					t.Log("lost connection after DDL, resuming from the original checkpoint", e)
				} else if !errors.Is(e, stopped) {
					t.Fatalf("step %d %s: %v", i+1, point, e)
				}
				c.Close()
				c, e = db.Conn(ctx)
				if e != nil {
					t.Fatal(e)
				}
				if point == "after-apply" && i == 2 {
					if _, e = c.ExecContext(ctx, "UPDATE user SET in_flow=in_flow+1 WHERE id=1"); e != nil {
						t.Fatal(e)
					}
					if _, e = Apply(ctx, c, secret, dir, a); e == nil {
						t.Fatal("changed data")
					}
					if _, e = c.ExecContext(ctx, "UPDATE user SET in_flow=in_flow-1 WHERE id=1"); e != nil {
						t.Fatal(e)
					}
					if _, e = c.ExecContext(ctx, "ALTER TABLE rule_intent ADD COLUMN drift INT DEFAULT NULL"); e != nil {
						t.Fatal(e)
					}
					if _, e = Apply(ctx, c, secret, dir, a); e == nil {
						t.Fatal("changed schema")
					}
					if _, e = c.ExecContext(ctx, "ALTER TABLE rule_intent DROP COLUMN drift"); e != nil {
						t.Fatal(e)
					}
				}
			}
			t.Logf("step %d %s resumed; all six interruption points", i+1, time.Now().Format("15:04:05"))
		}
	}
	defer c.Close()
	for retry := 0; retry < 2; retry++ {
		q, err := Apply(ctx, c, secret, dir, a)
		if err != nil || p.Digest != q.Digest || q.Source != "1.9.9" {
			t.Fatal("verify", err, q.Blocked)
		}
		if _, e = Verify(ctx, c, secret, p.Digest); e != nil {
			t.Fatal(e)
		}
	}
	var saved Record
	if e = loadMigration(filepath.Join(dir, "migration", "progress.json"), secret, &saved); e != nil || saved.Step != "verified" || len(saved.Instructions) != len(steps())+1 {
		t.Fatal("progress", e)
	}
	if _, e = c.ExecContext(ctx, "UPDATE billing_balance_state SET period_id=period_id+1 WHERE subject_kind='user' AND subject_id=1"); e != nil {
		t.Fatal(e)
	}
	if _, e = Apply(ctx, c, secret, dir, a); e == nil {
		t.Fatal("changed carry segment")
	}
	if _, e = c.ExecContext(ctx, "UPDATE billing_balance_state SET period_id=period_id-1 WHERE subject_kind='user' AND subject_id=1"); e != nil {
		t.Fatal(e)
	}
	if _, e = Verify(ctx, c, secret, p.Digest); e != nil {
		t.Fatal(e)
	}
	t.Logf("26 original tables, %d target tables, %d verified steps, frozen_at=%d", len(targetShape.tables), saved.Index, saved.Started)
}
