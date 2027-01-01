package store

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"time"
)

var shaPattern = regexp.MustCompile("^[0-9a-f]{64}$")

func checksum(s string) string { v := sha256.Sum256([]byte(s)); return hex.EncodeToString(v[:]) }
func fingerprint() (string, error) {
	p, e := os.Executable()
	if e != nil {
		return "", e
	}
	f, e := os.Open(p)
	if e != nil {
		return "", e
	}
	defer f.Close()
	v := sha256.New()
	if _, e = io.Copy(v, f); e != nil {
		return "", e
	}
	return BuildID + "-" + hex.EncodeToString(v.Sum(nil)), nil
}
func signMigration(secret string, r Record) string {
	r.Proof = ""
	h := hmac.New(sha256.New, []byte(secret))
	h.Write([]byte("flux/migrate/frozen/v2"))
	json.NewEncoder(h).Encode(r)
	return hex.EncodeToString(h.Sum(nil))
}
func (r *Record) save(path, secret string) error {
	r.Updated = time.Now().UnixMilli()
	r.Proof = signMigration(secret, *r)
	return Checkpoint(path, *r)
}
func loadMigration(path, secret string, r *Record) error {
	b, e := os.ReadFile(path)
	if e != nil {
		return e
	}
	if json.Unmarshal(b, r) != nil || !hmac.Equal([]byte(r.Proof), []byte(signMigration(secret, *r))) {
		return errors.New("invalid migration checkpoint")
	}
	return nil
}
func preflight(ctx context.Context, c *sql.Conn, secret string, a Acceptance) (Plan, error) {
	if a.Source != "1.9.9" || a.Batch == "new" || a.Batch == "activation" || !a.Stopped || a.Database == "" || !shaPattern.MatchString(a.Backup) || !batchPattern.MatchString(a.Batch) {
		return Plan{}, errors.New("require stopped v1.9.9 deployment, database, batch and verified backup digest")
	}
	p, e := Inspect(ctx, c, secret)
	if e != nil {
		return p, e
	}
	if p.Database != a.Database || len(p.Blocked) != 0 || p.Digest == "" || a.Digest != "" && p.Digest != a.Digest {
		return p, errors.New("blocked or changed database, source or plan")
	}
	return p, nil
}
func withLock(ctx context.Context, c *sql.Conn, f func() (Plan, error)) (Plan, error) {
	locked, err := Scalar(ctx, c, "SELECT GET_LOCK(CONCAT('fc2:',SHA1(DATABASE())),0)")
	if err != nil || locked != 1 {
		return Plan{}, errors.New("migration lock unavailable")
	}
	defer c.ExecContext(context.Background(), "SELECT RELEASE_LOCK(CONCAT('fc2:',SHA1(DATABASE())))")
	return f()
}

// Freeze is run by the v1.9.9 deployment inspector after checking the stopped
// installation and hashing its consistent backup. It does not modify MySQL.
func Freeze(ctx context.Context, c *sql.Conn, secret, dir string, a Acceptance) (Plan, error) {
	return withLock(ctx, c, func() (Plan, error) {
		p, e := preflight(ctx, c, secret, a)
		if e != nil {
			return p, e
		}
		if p.Source != "legacy" {
			return p, errors.New("not a frozen pre-upgrade site")
		}
		if n, err := Scalar(ctx, c, "SELECT COUNT(*) FROM engine_usage_binding WHERE settlement_status IS NULL OR BINARY settlement_status NOT IN ('SETTLED','ACTIVE','FROZEN')"); err != nil || n > 0 {
			return p, errors.New("unexpected legacy binding state")
		}
		a.Digest = p.Digest
		build, e := fingerprint()
		if e != nil {
			return p, e
		}
		path := filepath.Join(dir, "migration", "frozen.json")
		var prior Record
		if e = loadMigration(path, secret, &prior); e == nil {
			if prior.Acceptance != a || prior.Build != build || prior.Step != "frozen" {
				return p, errors.New("different frozen batch")
			}
			return p, nil
		} else if !os.IsNotExist(e) {
			return p, e
		}
		r := Record{Acceptance: a, Build: build, Schema: SchemaRevision, SQL: checksum(migrationSQL), Step: "frozen", Started: time.Now().UnixMilli()}
		return p, r.save(path, secret)
	})
}

type interruption func(int, string) error

func Apply(ctx context.Context, c *sql.Conn, secret, dir string, a Acceptance) (Plan, error) {
	return apply(ctx, c, secret, dir, a, func(int, string) error { return nil })
}
func apply(ctx context.Context, c *sql.Conn, secret, dir string, a Acceptance, stop interruption) (Plan, error) {
	return withLock(ctx, c, func() (Plan, error) {
		p, e := preflight(ctx, c, secret, a)
		if e != nil {
			return p, e
		}
		build, e := fingerprint()
		if e != nil {
			return p, e
		}
		dir = filepath.Join(dir, "migration")
		var original Record
		if e = loadMigration(filepath.Join(dir, "frozen.json"), secret, &original); e != nil {
			return p, e
		}
		if a.Digest == "" || original.Acceptance != a || original.Schema != SchemaRevision || original.Build != build || original.SQL != checksum(migrationSQL) || original.Started <= 0 || original.Step != "frozen" {
			return p, errors.New("deployment does not match frozen record")
		}
		path := filepath.Join(dir, "progress.json")
		var r Record
		if e = loadMigration(path, secret, &r); e != nil {
			if !os.IsNotExist(e) || p.Source != "legacy" {
				return p, errors.New("missing or inconsistent progress")
			}
			r = original
		}
		all := steps()
		total := len(all) + 1
		if r.Acceptance != a || r.Started != original.Started || r.Build != original.Build || r.SQL != original.SQL || r.Schema != original.Schema || r.Index < 0 || r.Index > total || len(r.Instructions) != r.Index {
			return p, errors.New("unexpected migration batch or progress")
		}
		index := p.Progress
		if p.Source == "1.9.9" {
			index = total
		} else if p.Source != "legacy" && p.Source != "migrating" {
			return p, errors.New("unexpected source")
		}
		if index != r.Index && !(index == r.Index+1 && r.Step == "intent") {
			return p, errors.New("database and checkpoint disagree")
		}
		// These DDLs are safe to resume independently. Only normalize a verified,
		// frozen legacy database, before the first v2 migration step.
		if index == 0 && (p.widenStatistics || len(p.missingBlock) > 0 || len(p.convert) > 0) {
			if p.widenStatistics {
				if _, err := c.ExecContext(ctx, "ALTER TABLE statistics_flow MODIFY id BIGINT NOT NULL AUTO_INCREMENT"); err != nil {
					return p, err
				}
			}
			for _, t := range []string{"node", "speed_limit"} {
				if !p.missingBlock[t] {
					continue
				}
				_, err := c.ExecContext(ctx, "ALTER TABLE "+Ident(t)+
					" ADD telegram_chat_id VARCHAR(64) NULL, ADD telegram_bound_time BIGINT NULL,"+
					" ADD telegram_notify_enabled TINYINT(1) NOT NULL DEFAULT 0, ADD telegram_notify_expire_days INT(10) NOT NULL DEFAULT 3,"+
					" ADD telegram_notify_remain_flow_gb INT(10) NOT NULL DEFAULT 5, ADD UNIQUE INDEX uk_user_telegram_chat_id(telegram_chat_id)")
				if err != nil {
					return p, err
				}
			}
			for _, t := range p.convert {
				if _, err := c.ExecContext(ctx, "ALTER TABLE "+Ident(t)+" CONVERT TO CHARACTER SET utf8mb4"); err != nil {
					return p, err
				}
			}
			p, e = preflight(ctx, c, secret, a)
			if e != nil {
				return p, e
			}
			if p.Source != "legacy" || p.widenStatistics || len(p.missingBlock)+len(p.convert) != 0 {
				return p, errors.New("legacy normalization incomplete")
			}
		}
		if index == total {
			p, e = Verify(ctx, c, secret, a.Digest)
			if e != nil {
				return p, e
			}
			if e = verifyBatch(ctx, c, r); e != nil {
				return p, e
			}
		} else if e = checkAdded(ctx, c, index, nil); e != nil {
			return p, e
		}
		for i := r.Index; i < total; i++ {
			stmt := "carry:" + a.Digest
			if i < len(all) {
				stmt = all[i].query
			}
			if r.Step != "intent" {
				if e = stop(i, "before-intent"); e != nil {
					return p, e
				}
				r.Step = "intent"
				if e = r.save(path, secret); e != nil {
					return p, e
				}
				if e = stop(i, "after-intent"); e != nil {
					return p, e
				}
			}
			if index == i {
				if e = stop(i, "before-apply"); e != nil {
					return p, e
				}
				if i < len(all) {
					_, e = c.ExecContext(ctx, stmt)
				} else {
					if p, e = preflight(ctx, c, secret, a); e != nil {
						return p, e
					}
					e = seed(ctx, c, r)
				}
				if e != nil {
					return p, fmt.Errorf("migration step %d: %w", i+1, e)
				}
				if e = stop(i, "after-apply"); e != nil {
					return p, e
				}
				if i < len(all) {
					p.Schema, e = CheckSchema(ctx, c)
					if e != nil {
						return p, e
					}
					if p.Progress != i+1 || len(p.Blocked) != 0 || p.Source != "migrating" {
						return p, fmt.Errorf("step %d: unexpected resulting schema %v", i+1, p.Blocked)
					}
					if e = checkAdded(ctx, c, i+1, nil); e != nil {
						return p, e
					}
				} else {
					p, e = Verify(ctx, c, secret, a.Digest)
					if e != nil {
						return p, e
					}
					if e = verifyBatch(ctx, c, r); e != nil {
						return p, e
					}
				}
				index++
			}
			if e = stop(i, "before-progress"); e != nil {
				return p, e
			}
			r.Index = i + 1
			r.Step = "complete"
			if r.Index == total {
				r.Step = "verified"
			}
			r.Instructions = append(r.Instructions, checksum(stmt))
			if e = r.save(path, secret); e != nil {
				return p, e
			}
			if e = stop(i, "after-progress"); e != nil {
				return p, e
			}
		}
		return p, nil
	})
}
func verifyBatch(ctx context.Context, q Queryer, r Record) error {
	n, e := Scalar(ctx, q, "SELECT COUNT(*) FROM v2_origin WHERE source_version='1.9.9' AND BINARY batch=? AND plan_digest=? AND backup_ref=? AND frozen_at=?", r.Batch, r.Digest, r.Backup, r.Started)
	if e != nil || n != 1 {
		return errors.New("installation metadata does not match frozen source")
	}
	return nil
}
