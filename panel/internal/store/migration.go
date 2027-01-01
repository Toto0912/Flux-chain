package store

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/settings"
)

// Migration is limited to an independently frozen v1.9.9 site.
//
//go:embed 2.0.0.sql
var migrationSQL string

const BuildID = "2.0.0"

const InstallationMarker = "_fc2_installation"
const SchemaRevision = "1.9.9-to-2.0.0"

type Snapshot struct {
	Count  int64  `json:"count"`
	Digest string `json:"digest"`
}
type Plan struct {
	Schema
	Revision string              `json:"schema"`
	Server   string              `json:"server"`
	Version  string              `json:"mysql"`
	Database string              `json:"database"`
	Tables   map[string]Snapshot `json:"tables,omitempty"`
	Pending  map[string]int64    `json:"pending,omitempty"`
	Digest   string              `json:"plan,omitempty"`
}
type Acceptance struct {
	DeploymentProof string `json:"deploymentProof,omitempty"`
	Source          string `json:"source"`
	Batch           string `json:"batch"`
	Database        string `json:"database"`
	Digest          string `json:"plan"`
	Backup          string `json:"backup"`
	Stopped         bool   `json:"writersStopped"`
}
type Record struct {
	Build        string   `json:"build"`
	Index        int      `json:"completed"`
	Instructions []string `json:"verifiedSteps"`
	Proof        string   `json:"proof"`
	Acceptance
	Schema  string `json:"schema"`
	SQL     string `json:"sqlDigest"`
	Step    string `json:"step"`
	Started int64  `json:"started"`
	Updated int64  `json:"updated"`
}

func snapshot(ctx context.Context, q Queryer, table string, archived, missingBlock bool, secret string) (Snapshot, error) {
	var keys, order []string
	for k := range sourceShape.columns[table] {
		if table == "engine_usage_binding" && archived && k == "settlement_status" {
			keys = append(keys, "legacy_status AS settlement_status")
			continue
		}
		keys = append(keys, Ident(k))
	}
	sort.Slice(keys, func(i, j int) bool {
		label := func(k string) string {
			if k == "legacy_status AS settlement_status" {
				return "settlement_status"
			}
			return strings.Trim(k, "`")
		}
		return label(keys[i]) < label(keys[j])
	})
	for _, k := range strings.Split(sourceShape.primary[table], ",") {
		order = append(order, Ident(k))
	}
	// Project the exact defaults in original column order, so a read-only
	// freeze and an interrupted normalization produce the same digest.
	if missingBlock {
		for j, k := range keys {
			if value, ok := legacyDefaults[strings.Trim(k, "`")]; ok {
				keys[j] = value + " AS " + k
			}
		}
	}
	rows, err := q.QueryContext(ctx, "SELECT "+strings.Join(keys, ",")+" FROM "+Ident(table)+" ORDER BY "+strings.Join(order, ","))
	if err != nil {
		return Snapshot{}, err
	}
	defer rows.Close()
	h := hmac.New(sha256.New, []byte(secret))
	enc := json.NewEncoder(h)
	if err = enc.Encode(table); err != nil {
		return Snapshot{}, err
	}
	var count int64
	values := make([]sql.NullString, len(keys))
	ptr := make([]any, len(keys))
	for i := range values {
		ptr[i] = &values[i]
	}
	// Stream the consistent snapshot. Each row is length-delimited JSON with
	// separate null markers. Raw stored JSON is conserved byte-for-byte.
	for rows.Next() {
		if err := rows.Scan(ptr...); err != nil {
			return Snapshot{}, err
		}
		if err := enc.Encode(values); err != nil {
			return Snapshot{}, err
		}
		count++
	}
	return Snapshot{count, hex.EncodeToString(h.Sum(nil))}, rows.Err()
}

func (p *Plan) audit(ctx context.Context, q Queryer, secret string) error {
	p.Pending = map[string]int64{}
	for _, item := range []struct {
		name, sql string
		block     bool
	}{
		{"unknown-binding", "SELECT COUNT(*) FROM engine_usage_binding WHERE settlement_status IS NULL OR BINARY settlement_status NOT IN ('SETTLED','ACTIVE','FROZEN','LEGACY_CLOSED')", true},
		{"v2-already-initialized", "SELECT COUNT(*) FROM vite_config WHERE name='" + InstallationMarker + "'", true},
		{"missing-admin", "SELECT IF(COUNT(*)=0,1,0) FROM user WHERE role_id=0 AND status=1", true},
		{"invalid-port-range", "SELECT COUNT(*) FROM node WHERE port_sta<1 OR port_end>65535 OR port_sta>port_end", true},
		{"invalid-grant", "SELECT COUNT(*) FROM user_tunnel a LEFT JOIN user u ON a.user_id=u.id LEFT JOIN tunnel t ON a.tunnel_id=t.id WHERE u.id IS NULL OR t.id IS NULL", true},
		{"duplicate-grant", "SELECT COUNT(*) FROM (SELECT user_id,tunnel_id FROM user_tunnel GROUP BY user_id,tunnel_id HAVING COUNT(*)>1) d", true},
		{"invalid-forward", "SELECT COUNT(*) FROM forward f LEFT JOIN user u ON f.user_id=u.id LEFT JOIN tunnel t ON f.tunnel_id=t.id WHERE u.id IS NULL OR t.id IS NULL OR f.in_port NOT BETWEEN 1 AND 65535", true},
		{"invalid-topology", "SELECT COUNT(*) FROM forward_chain WHERE NOT JSON_VALID(hops_json) OR NOT JSON_VALID(paths_json) OR NOT JSON_VALID(endpoint_ports_json)", true},
		{"invalid-cleanup", "SELECT COUNT(*) FROM chain_cleanup WHERE NOT JSON_VALID(resources)", true},
		{"invalid-plan", "SELECT COUNT(*) FROM engine_operation WHERE (NULLIF(new_plan,'') IS NOT NULL AND NOT JSON_VALID(new_plan)) OR (NULLIF(old_plan,'') IS NOT NULL AND NOT JSON_VALID(old_plan))", true},
		{"orphan-binding", "SELECT COUNT(*) FROM engine_resource r LEFT JOIN engine_usage_binding b ON r.binding_id=b.binding_id WHERE NULLIF(r.binding_id,'') IS NOT NULL AND (b.binding_id IS NULL OR b.owner_id<>r.owner_id OR b.owner_kind<>r.owner_kind OR b.node_id<>r.node_id)", true},
		{"orphan-cursor", "SELECT COUNT(*) FROM engine_usage_cursor c LEFT JOIN engine_usage_binding b ON c.binding_id=b.binding_id WHERE NULLIF(c.binding_id,'') IS NOT NULL AND (b.binding_id IS NULL OR b.node_id<>c.node_id)", true},
		{"duplicate-node-identity", "SELECT COUNT(*) FROM (SELECT BINARY secret FROM node GROUP BY BINARY secret HAVING COUNT(*)>1) d", true},
		{"missing-node", "SELECT COUNT(*) FROM engine_resource r LEFT JOIN node n ON n.id=r.node_id WHERE n.id IS NULL", false},
		{"engine-state", "SELECT COUNT(*) FROM engine_operation WHERE phase IN ('BLOCKED','APPLY_UNCONFIRMED','PENDING','CLEANUP_PENDING','UNCONFIRMED','PARTIAL')", false},
		{"switch", "SELECT COUNT(*) FROM engine_switch WHERE finished_at IS NULL OR finished_at=0", false},
		{"forward", "SELECT COUNT(*) FROM forward_operation", false},
		{"drain", "SELECT COUNT(*) FROM engine_resource WHERE state='draining' OR meter_blocked<>0", false},
		{"port-check", "SELECT COUNT(*) FROM node_port_reservation WHERE phase='unconfirmed'", false},
		{"chain-cleanup", "SELECT COUNT(*) FROM chain_cleanup", false},
		{"tunnel-sync", "SELECT COUNT(*) FROM tunnel_sync", false},
		{"limiter-cleanup", "SELECT COUNT(*) FROM limiter_cleanup", false},
		{"offline", "SELECT COUNT(*) FROM node WHERE status<>1", false},
	} {
		n, err := Scalar(ctx, q, item.sql)
		if err != nil {
			return fmt.Errorf("check %s: %w", item.name, err)
		}
		if n == 0 {
			continue
		}
		if item.block {
			p.Blocked = append(p.Blocked, fmt.Sprintf("%s (%d)", item.name, n))
		} else {
			p.Pending[item.name] = n
		}
	}
	bots, err := Rows(ctx, q, "SELECT bot_token_enc FROM telegram_config WHERE NULLIF(bot_token_enc,'') IS NOT NULL")
	if err != nil {
		return err
	}
	cipher, _ := settings.BotCipher(secret)
	for _, bot := range bots {
		if _, err := cipher.DecryptString(bot.S("bot_token_enc")); err != nil {
			p.Blocked = append(p.Blocked, "Telegram credential does not match JWT_SECRET")
		}
	}
	return nil
}

func Inspect(ctx context.Context, c *sql.Conn, secret string) (Plan, error) {
	var p Plan
	p.Revision = SchemaRevision
	if secret == "" {
		return p, errors.New("missing JWT_SECRET")
	}
	tx, err := c.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return p, err
	}
	defer tx.Rollback()
	var uuid string
	if err = tx.QueryRowContext(ctx, "SELECT DATABASE(),@@server_uuid,@@version").Scan(&p.Database, &uuid, &p.Version); err != nil {
		return p, err
	}
	sum := sha256.Sum256([]byte(uuid))
	p.Server = hex.EncodeToString(sum[:12])
	p.Schema, err = CheckSchema(ctx, tx)
	if err != nil {
		return p, err
	}
	if !strings.HasPrefix(p.Version, "5.7.") {
		p.Blocked = append(p.Blocked, "requires supported MySQL 5.7 schema")
	}
	if len(p.Blocked) > 0 {
		return p, nil
	}
	if err = p.audit(ctx, tx, secret); err != nil {
		return p, err
	}
	p.Tables = make(map[string]Snapshot, len(sourceShape.tables))
	for _, t := range sourceShape.tables {
		p.Tables[t], err = snapshot(ctx, tx, t, p.Source == "1.9.9", p.missingBlock[t], secret)
		if err != nil {
			return p, err
		}
	}
	// Hash the frozen business columns, not the newly created state.
	body, _ := json.Marshal([]any{p.Database, p.Server, p.Version, p.Revision, p.Tables, migrationSQL, baseline, legacyLayout})
	h := hmac.New(sha256.New, []byte(secret))
	h.Write(body)
	p.Digest = hex.EncodeToString(h.Sum(nil))
	return p, tx.Commit()
}

var batchPattern = regexp.MustCompile("^[A-Za-z0-9_-]{1,64}$")

func writeRecord(path string, r Record) error {
	r.Updated = time.Now().UnixMilli()
	return Checkpoint(path, r)
}

// Checkpoint makes progress durable before commands are allowed to leave
// the process. The rename and its parent directory must both be committed.
func Checkpoint(path string, r any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".checkpoint-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = json.NewEncoder(f).Encode(r)
	if err == nil {
		err = f.Sync()
	}
	if e := f.Close(); err == nil {
		err = e
	}
	if err != nil {
		return err
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
func Verify(ctx context.Context, c *sql.Conn, secret, digest string) (Plan, error) {
	p, err := Inspect(ctx, c, secret)
	if err != nil {
		return p, err
	}
	if (p.Source != "1.9.9" && p.Source != "fresh") || p.MissingExit || len(p.Blocked) != 0 || p.Digest == "" || p.Digest != digest {
		return p, errors.New("schema or row verification failed")
	}
	if p.Source == "1.9.9" {
		origin, e := One(ctx, c, "SELECT * FROM v2_origin WHERE id=1")
		if e != nil {
			return p, e
		}
		if origin.S("plan_digest") != digest || origin.I("frozen_at") <= 0 || !batchPattern.MatchString(origin.S("batch")) || !shaPattern.MatchString(origin.S("backup_ref")) {
			return p, errors.New("invalid migration source")
		}
		expected, e := carry(ctx, c, Acceptance{Batch: origin.S("batch"), Digest: digest, Backup: origin.S("backup_ref"), Source: p.Source}, origin.I("frozen_at"))
		if e != nil {
			return p, e
		}
		if e = checkAdded(ctx, c, p.Progress, expected); e != nil {
			return p, e
		}
	} else {
		expected := frozenRows{"v2_origin": {Row{"id": int64(1), "source_version": "fresh", "frozen_at": int64(0), "batch": "new", "plan_digest": "", "backup_ref": "", "build_id": BuildID}}}
		if e := checkAdded(ctx, c, p.Progress, expected); e != nil {
			return p, e
		}
	}
	return p, nil
}
