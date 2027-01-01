//go:build linux

package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	h "github.com/Toto0912/Flux-chain/shared/handoff"
)

type plan struct {
	Source, Server, Database, Schema, Plan string
	Blocked, Notes                         []string
	Pending                                map[string]int64
}

// SQL and credentials stay on the panel server. Use the running MySQL
// service's own environment, not a password obtained from an argument.
func sqlQuery(text string) (string, error) {
	return command([]byte(text+"\n"), "docker", "exec", "-i", dbContainer, "sh", "-ec", `MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql --default-character-set=utf8mb4 -uroot -N -B --raw "$MYSQL_DATABASE"`)
}
func (s *session) participants(initial, online bool) error {
	d := s.Server
	if e := s.checkDB(); e != nil {
		return e
	}
	uuid, e := sqlQuery("SELECT @@server_uuid")
	if e != nil || uuid == "" {
		return errors.New("无法核实原数据库实例")
	}
	address := h.Sum([]byte(uuid))[:24]
	if initial {
		d.Server = address
	}
	if address != d.Server {
		return errors.New("数据库实例与原部署不符")
	}
	// A different set of keys, ports, identities or configured addresses is
	// a different deployment. Ordinary live usage and heartbeat times can vary.
	raw, e := sqlQuery(`SELECT id,HEX(secret),SHA2(JSON_ARRAY(id,secret,ip,server_ip,port_sta,port_end,nft_local_ip,nft_exit_ip,nft_enabled,nft_admin_state,nft_policy_epoch),256),status,IFNULL(version,'-') FROM node ORDER BY id`)
	if e != nil {
		return errors.New("读取原节点清单失败，必须从已发布的 v1.9.9 运行环境迁入")
	}
	keys := map[int64]string{0: s.key}
	nodes := map[int64]string{}
	var issues []error
	distinct := map[string]bool{}
	if raw != "" {
		for _, line := range strings.Split(raw, "\n") {
			cells := strings.Split(line, "\t")
			if len(cells) != 5 {
				return h.ErrMismatch
			}
			n, a := strconv.ParseInt(cells[0], 10, 64)
			key, b := hex.DecodeString(cells[1])
			if a != nil || b != nil || n < 1 || len(key) == 0 || keys[n] != "" || distinct[string(key)] || !h.Digest(cells[2]) {
				return errors.New("节点身份、密钥或登记信息不完整或重复")
			}
			distinct[string(key)] = true
			keys[n] = string(key)
			nodes[n] = cells[2]
			if online && (cells[3] != "1" || cells[4] != h.Source) {
				issues = append(issues, fmt.Errorf("节点 #%d 未在原面板确认为在线的 v1.9.9，先核实该机", n))
			}
		}
	}
	if initial {
		d.Nodes = nodes
	}
	if h.Hash(nodes) != h.Hash(d.Nodes) {
		return errors.New("登记的节点、配置或密钥发生变化，请在隔离下核实，禁止沿用原清单")
	}
	s.keys = keys
	return errors.Join(issues...)
}
func noWriters() error {
	active, e := sqlQuery(`SELECT (SELECT COUNT(*) FROM information_schema.innodb_trx WHERE trx_mysql_thread_id<>CONNECTION_ID())+(SELECT COUNT(*) FROM information_schema.processlist WHERE ID<>CONNECTION_ID() AND (DB=DATABASE() OR USER NOT IN ('system user','event_scheduler') AND COMMAND<>'Sleep'))+(SELECT COUNT(*) FROM information_schema.events WHERE event_schema=DATABASE() AND status='ENABLED')`)
	if e != nil || active != "0" {
		return errors.New("尚有可能写入的连接、事件或未结束事务，请先核实旧写入方")
	}
	return nil
}
func dump(path string) error {
	e := install(path, 0600, func(w io.Writer) error {
		ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
		defer cancel()
		return execute(ctx, nil, w, "docker", "exec", dbContainer, "sh", "-ec", `MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysqldump -uroot --single-transaction --no-tablespaces --quick --hex-blob --routines --events --triggers --default-character-set=utf8mb4 "$MYSQL_DATABASE"`)
	})
	if e != nil {
		return e
	}
	f, e := regular(path)
	if e != nil {
		return e
	}
	defer f.Close()
	if _, e = f.Seek(-512, io.SeekEnd); e != nil {
		return errors.New("数据库备份为空或不完整")
	}
	tail, e := io.ReadAll(f)
	if e != nil || !bytes.Contains(tail, []byte("-- Dump completed on ")) {
		return errors.New("数据库备份缺少完成标识")
	}
	return nil
}

func (s *session) dbCLI(action string) (plan, error) {
	var p plan
	d := s.Server
	image := d.Target["backend"]
	if e := image.current(); e != nil {
		return p, e
	}
	args := []string{"run", "--rm", "-i", "--pull", "never", "--network", netName, "--env-file", ".env", "-e", "DB_HOST=mysql", "-e", "PANEL_STATE=/var/lib/fluxchain", "-e", "PANEL_BATCH=" + s.Batch}
	var input []byte
	if action == "check" {
		args = append(args, image.Tag, "migrate", action)
	} else {
		if s.Frozen == nil || s.Frozen.Check(s.keys) != nil || s.Frozen.Batch != s.Batch || s.Frozen.Plan != d.Plan || s.Frozen.Server != d.Server || s.Frozen.Database != d.Database {
			return p, h.ErrMismatch
		}
		if e := expect(filepath.Join(s.dir, "original", "database.sql"), s.Frozen.Backup); e != nil {
			return p, e
		}
		args = append(args, "-v", stateVolume+":/var/lib/fluxchain", image.Tag, "migrate", action, "--batch", s.Batch, "--database", d.Database, "--source", h.Source, "--backup", s.Frozen.Backup, "--plan", d.Plan, "--writers-stopped")
		if action == "apply" || action == "freeze" {
			args = append(args, "--evidence")
			input, _ = json.Marshal(s.Frozen)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	var out bytes.Buffer
	failure := execute(ctx, bytes.NewReader(input), &out, "docker", args...)
	e := json.Unmarshal(out.Bytes(), &p)
	if len(p.Blocked) > 0 {
		return p, fmt.Errorf("数据库检查未通过 %s", strings.Join(p.Blocked, ", "))
	}
	if failure != nil || e != nil || p.Schema != h.Schema || p.Database != d.Database || p.Server != d.Server || !h.Digest(p.Plan) {
		return p, fmt.Errorf("迁库 %s 未确认，请核对数据库、批次、备份、原构建及当前步骤", action)
	}
	return p, nil
}
func (s *session) legacyCheck() (plan, error) {
	p, e := s.dbCLI("check")
	if e != nil {
		return p, e
	}
	if p.Source != "legacy" {
		return p, errors.New("仅允许从正在运行的正式 v1.9.9 迁入 v2.0.0。旧版请先升至 v1.9.9，未完成的迁入使用原批次继续")
	}
	if p.Pending["missing-node"] > 0 {
		return p, errors.New("存在无登记节点的资源，请在旧站核实归属和退役结果")
	}
	return p, nil
}

func (s *session) backupPanel() error {
	d := s.Server
	const original = "original"
	if d.Backup != "" {
		_, e := s.checkBackup(original, d.Server, d.Backup)
		return e
	}
	dir := filepath.Join(s.dir, original)
	if e := privateDir(dir); e != nil {
		return e
	}
	if e := noWriters(); e != nil {
		return e
	}
	p, e := s.legacyCheck()
	if e != nil {
		return e
	}
	sql := filepath.Join(dir, "database.sql")
	if e = dump(sql); e != nil {
		return e
	}
	if e = noWriters(); e != nil {
		return e
	}
	q, e := s.legacyCheck()
	if e != nil || p.Plan != q.Plan {
		return errors.New("备份期间冻结投影变化，须核实其他写入方")
	}
	d.Plan = p.Plan
	if e = saveJSON(filepath.Join(dir, "deployment.json"), d); e != nil {
		return e
	}
	if e = saveJSON(filepath.Join(dir, "projection.json"), p); e != nil {
		return e
	}
	// v2 binds the installation to MySQL's instance UUID. Save that file
	// with the other originals for a whole-site, isolated restore.
	auto, e := run("docker", "exec", dbContainer, "cat", "/var/lib/mysql/auto.cnf")
	if e != nil {
		return errors.New("无法备份原数据库实例标识 auto.cnf")
	}
	var found bool
	for _, line := range strings.Split(auto, "\n") {
		k, v, ok := strings.Cut(line, "=")
		if ok && strings.TrimSpace(k) == "server-uuid" && h.Sum([]byte(strings.TrimSpace(v)))[:24] == d.Server {
			found = true
		}
	}
	if !found {
		return errors.New("数据库 auto.cnf 与原实例标识不一致")
	}
	cnf := filepath.Join(dir, "mysql-auto.cnf")
	if e = save(cnf, []byte(auto+"\n")); e != nil {
		return e
	}
	files := map[string]string{"mysql-auto.cnf": cnf, "database.sql": sql, ".env": ".env", "docker-compose.yml": "docker-compose.yml", "deployment.json": filepath.Join(dir, "deployment.json"), "projection.json": filepath.Join(dir, "projection.json"), "images.tar": filepath.Join(dir, "images.tar")}
	if _, e = os.Stat(files["images.tar"]); e != nil {
		return errors.New("缺少预检期间保存的原镜像")
	}
	optional := append([]string{"gost.sql", ".initial-admin-password"}, panelResources...)
	for _, name := range optional {
		files[name] = name
	}
	d.Backup, e = s.backup(original, d.Server, files, optional, []string{"panel_state"})
	if e != nil {
		return e
	}
	if e = expect(files["images.tar"], d.OldBackup); e != nil {
		return e
	}
	return s.record("database-backup", 0)
}
