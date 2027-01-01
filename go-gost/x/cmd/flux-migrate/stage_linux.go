//go:build linux

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	h "github.com/Toto0912/Flux-chain/shared/handoff"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// Proving the source is independent of whether the target can read its SQL.
// Until every node is ready these checks leave service policies unchanged.
func (s *session) stagePanel(offline string) error {
	if runtime.GOARCH != "amd64" {
		return errors.New("面板仅支持 linux/amd64")
	}
	env, e := environment()
	if e != nil {
		return e
	}
	d := &deployment{Database: env["DB_NAME"], Apps: map[string]containerPin{}}
	s.Server = d
	d.Env, e = digest(".env")
	if e != nil {
		return e
	}
	d.Compose, e = digest("docker-compose.yml")
	if e != nil {
		return e
	}
	db, e := inspect(dbContainer)
	if e != nil {
		return e
	}
	d.Network = db.NetworkSettings.Networks[netName].NetworkID
	d.MySQL, d.DBImage = db.ID, db.Image
	d.Project = db.label("project")
	if d.Project == "" {
		return errors.New("请在原面板的 Compose 项目中发起迁入")
	}
	if e = s.checkDB(); e != nil {
		return e
	}
	mode, e := run("docker", "network", "inspect", "-f", "{{.EnableIPv6}}", netName)
	if e != nil || mode != "true" && mode != "false" {
		return errors.New("请核实原 Compose 网络")
	}
	d.Variant = "docker-compose-v4.yml"
	if mode == "true" {
		d.Variant = "docker-compose-v6.yml"
	}
	prior, e := releaseImages(s.Package, true)
	if e != nil {
		return e
	}
	var issues []error
	for _, app := range services {
		c, err := inspect(app.Name)
		if err != nil {
			issues = append(issues, err)
			continue
		}
		original := c.HostConfig.RestartPolicy.Name
		if original != "unless-stopped" && original != "always" && original != "no" {
			issues = append(issues, fmt.Errorf("请核对 %s 的重启策略", app.Name))
			continue
		}
		d.Apps[app.Service] = containerPin{c.ID, original, prior[app.Service]}
		_, err = s.checkApp(app, false, true)
		issues = append(issues, err)
	}
	issues = append(issues, d.spec("docker-compose.yml", prior))
	if e = errors.Join(issues...); e != nil {
		return e
	}
	vols, e := run("docker", "volume", "ls", "--format", "{{.Name}}")
	if e != nil {
		return e
	}
	for _, name := range strings.Fields(vols) {
		if name == stateVolume {
			return errors.New("已有 v2 状态卷，请核实原批次或新装记录，禁止覆盖")
		}
	}
	if e = s.participants(true, false); e != nil {
		return e
	}
	d.Inventory, e = registration()
	if e != nil {
		return e
	}
	if e = s.panelCapacity(); e != nil {
		return e
	}
	fmt.Printf("运行来源已核实。项目 %s，网络 %s，数据库 %s，参与节点 %d 台。\n", d.Project, d.Variant, d.Database, len(d.Nodes))
	d.Target, e = s.stageImages(offline)
	if e != nil {
		return e
	}
	if e = s.checkDeployment(false); e != nil {
		return e
	}
	p, e := s.legacyCheck()
	if e != nil {
		return e
	}
	fmt.Printf("旧库可读取，待核实项目 %v。尚未停流或写入业务库。\n", p.Pending)
	j := *s.journal
	j.Batch = "fc2-" + wire.ID()
	j.Deployment = h.Hash([]any{s.Root, s.Host, d, s.Release})
	return s.begin(j)
}
func registration() (string, error) {
	value, e := sqlQuery(`SELECT CONCAT('forward/',id,'/',user_id,'/',tunnel_id,'/',in_port,'/',forward_engine) FROM forward UNION ALL SELECT CONCAT('chain/',id,'/',in_node_id,'/',in_port,'/',chain_engine,'/',SHA2(hops_json,256)) FROM forward_chain UNION ALL SELECT CONCAT('tunnel/',id,'/',in_node_id,'/',IFNULL(out_node_id,0),'/',type) FROM tunnel ORDER BY 1`)
	if e != nil {
		return "", errors.New("请核对转发、候选节点和隧道归属")
	}
	return h.Sum([]byte(value)), nil
}
func (s *session) panelCapacity() error {
	value, e := sqlQuery("SELECT COALESCE(SUM(data_length+index_length),0) FROM information_schema.tables WHERE table_schema=DATABASE()")
	size, err := strconv.ParseInt(value, 10, 64)
	if err != nil || e != nil {
		return errors.New("无法估算数据库备份空间")
	}
	for _, tag := range []string{s.Server.DBImage, s.Server.Apps["backend"].Image.Tag, s.Server.Apps["frontend"].Image.Tag} {
		b, e := run("docker", "image", "inspect", "-f", "{{.Size}}", tag)
		n, err := strconv.ParseInt(b, 10, 64)
		if e != nil || err != nil {
			return errors.New("无法估算镜像备份空间")
		}
		size += n
	}
	return capacity(s.area, 2*size+64<<20)
}
func (s *session) saveImages() error {
	d := s.Server
	dir := filepath.Join(s.dir, "original")
	if e := privateDir(dir); e != nil {
		return e
	}
	path := filepath.Join(dir, "images.tar")
	if d.OldBackup != "" {
		return expect(path, d.OldBackup)
	}
	// Save the exact running database image, even when mysql:5.7 has moved.
	e := install(path, 0600, func(w io.Writer) error {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
		defer cancel()
		return execute(ctx, nil, w, "docker", "image", "save", d.DBImage, d.Apps["backend"].Image.Tag, d.Apps["frontend"].Image.Tag)
	})
	if e != nil {
		return e
	}
	d.OldBackup, e = digest(path)
	if e != nil {
		return e
	}
	return s.record("saved-running-images", 0)
}
func (s *session) readyPanel(all bool) error {
	if e := s.checkDeployment(false); e != nil {
		return e
	}
	if e := s.participants(false, all); e != nil {
		return e
	}
	inv, e := registration()
	if e != nil || inv != s.Server.Inventory {
		return errors.New("候选、端口或规则范围已经变化，请在旧站复核并重新发起")
	}
	if e = s.saveImages(); e != nil {
		return e
	}
	if _, e = s.legacyCheck(); e != nil {
		return e
	}
	if all {
		// Check live instance bindings at the transition, while old services
		// still run. A pure GOST host may have no nftables journal yet.
		raw, e := sqlQuery(`SELECT DISTINCT r.node_id,IFNULL(c.instance_id,'-') FROM engine_resource r LEFT JOIN engine_usage_cursor c ON r.node_id=c.node_id AND r.resource_id=c.resource_id AND r.meter_epoch=c.meter_epoch WHERE r.state<>'retired'`)
		if e != nil {
			return e
		}
		if raw != "" {
			for _, entry := range strings.Split(raw, "\n") {
				a, b, ok := strings.Cut(entry, "\t")
				id, e := strconv.ParseInt(a, 10, 64)
				v := s.Receipts[h.Ready][id]
				if e != nil || !ok || id <= 0 || v.Instance == "" || b != "-" && b != "" && v.Instance != b {
					return fmt.Errorf("节点 #%d 原有计量实例与运行登记不符", id)
				}
			}
		}
	}
	return nil
}
func (s *session) stopPanel() error {
	d := s.Server
	if e := s.checkDB(); e != nil {
		return e
	}
	if e := expect("docker-compose.yml", d.Compose); e != nil {
		return e
	}
	if e := s.saveImages(); e != nil {
		return e
	}
	if d.Stopping == 0 {
		if e := s.checkDeployment(false); e != nil {
			return e
		}
		if !s.have(h.Ready) {
			return h.ErrMismatch
		}
		for _, n := range s.roles() {
			if n > 0 && s.Receipts[h.Freeze][n].RecordID == "" {
				return h.ErrMismatch
			}
		}
		d.Stopping = now()
		if e := s.record("disable-and-stop", 0); e != nil {
			return e
		}
	}
	for _, name := range []string{"frontend", "backend"} {
		old := d.Apps[name]
		c, e := inspect(old.ID)
		if e != nil || c.Image != old.Image.ID || c.label("project") != d.Project {
			return h.ErrMismatch
		}
		if c.HostConfig.RestartPolicy.Name != "no" {
			if e = mustRun("docker", "update", "--restart=no", old.ID); e != nil {
				return e
			}
		}
		if c.State.Running {
			if e = mustRun("docker", "stop", "--time", "75", old.ID); e != nil {
				return e
			}
		}
	}
	if e := s.stoppedPanel(); e != nil {
		return e
	}
	return s.backupPanel()
}
func (s *session) stoppedPanel() error {
	if e := s.checkDB(); e != nil {
		return e
	}
	for _, app := range services {
		c, e := s.checkApp(app, false, false)
		if e != nil || c.HostConfig.RestartPolicy.Name != "no" {
			return fmt.Errorf("%s 旧写入或自启未停", app.Name)
		}
	}
	return noWriters()
}
func (s *session) cancelPanel() error {
	d := s.Server
	if s.Frozen != nil || s.Decision != "" || s.Approval != "" {
		return errors.New("迁库或批准结果可能已生效，禁止单机回退")
	}
	if e := expect("docker-compose.yml", d.Compose); e != nil {
		return e
	}
	if _, e := s.legacyCheck(); e != nil {
		return e
	}
	if d.Stopping == 0 {
		return s.checkDeployment(false)
	}
	for _, name := range []string{"backend", "frontend"} {
		old := d.Apps[name]
		c, e := inspect(old.ID)
		if e != nil || c.Image != old.Image.ID || c.label("project.working_dir") != s.Root {
			return h.ErrMismatch
		}
		if c.HostConfig.RestartPolicy.Name != old.Restart {
			if e = mustRun("docker", "update", "--restart="+old.Restart, old.ID); e != nil {
				return e
			}
		}
		if !c.State.Running {
			if e = mustRun("docker", "start", old.ID); e != nil {
				return e
			}
		}
	}
	return s.waitApps(false)
}
func (s *session) waitApps(target bool) error {
	var e error
	for deadline := time.Now().Add(3 * time.Minute); time.Now().Before(deadline); time.Sleep(2 * time.Second) {
		if e = s.checkDeployment(target); e == nil {
			return nil
		}
	}
	return fmt.Errorf("面板尚未就绪，请保持隔离、核对实际容器后续做: %w", e)
}
