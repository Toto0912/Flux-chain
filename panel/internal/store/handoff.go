package store

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"github.com/Toto0912/Flux-chain/shared/handoff"
)

//go:embed migration-2.0.0.json
var instructions string

func ParticipantKeys(ctx context.Context, q Queryer, panel string) (map[int64]string, error) {
	keys := map[int64]string{0: panel}
	rows, e := Rows(ctx, q, "SELECT id,secret FROM node")
	if e != nil {
		return nil, e
	}
	for _, r := range rows {
		if r.I("id") <= 0 || r.S("secret") == "" {
			return nil, handoff.ErrMismatch
		}
		keys[r.I("id")] = r.S("secret")
	}
	return keys, nil
}

// The writable entry points require the records from the stopped hosts,
// independent of the caller's --source and --writers-stopped assertions.
// Inspect and Verify remain read-only and never issue these records.
func AuthorizeFrozen(ctx context.Context, conn *sql.Conn, secret string, a *Acceptance, f *handoff.Frozen) error {
	if f == nil || f.Plan != a.Digest || f.Batch != a.Batch || f.Database != a.Database || f.Backup != a.Backup || !a.Stopped || a.Source != handoff.Source || BuildID != handoff.Version || SchemaRevision != handoff.Schema {
		return errors.New("仅停止写入不足以迁库，请使用固定 v2.0.0 迁入工具核实官方 v1.9.9、全部旧主机及冻结备份")
	}
	var database, uuid string
	if e := conn.QueryRowContext(ctx, "SELECT DATABASE(),@@server_uuid").Scan(&database, &uuid); e != nil {
		return e
	}
	if f.Server != checksum(uuid)[:24] || f.Database != database {
		return handoff.ErrMismatch
	}
	for name, body := range map[string]string{"schema-1.9.9.tsv": legacyLayout, "schema.tsv": baseline, "2.0.0.sql": migrationSQL, "migration-2.0.0.json": instructions} {
		if f.Package.Files[name] != checksum(body) {
			return errors.New("冻结清单与当前迁移计划或结构不符")
		}
	}
	keys, e := ParticipantKeys(ctx, conn, secret)
	if e != nil {
		return e
	}
	if e = f.Check(keys); e != nil {
		return e
	}
	a.DeploymentProof = handoff.Hash(f)
	return nil
}
