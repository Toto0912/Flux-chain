//go:build linux

package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	h "github.com/Toto0912/Flux-chain/shared/handoff"
)

// The intent and stable input survive losing the terminal or the Docker
// client. Once an attempt can have changed the database, never route back
// through the legacy preflight or an automatic rollback.
const (
	sealing   = "sealing"
	applying  = "applying"
	launching = "launching"
)

func (s *session) startMigration(proof string) error {
	d := s.Server
	if s.Phase != h.Freeze || !s.have(h.Freeze) || s.Frozen != nil || !h.Digest(proof) || proof != d.Backup {
		return errors.New("需要全体停流回执和已核实的冻结备份清单摘要")
	}
	if e := s.stoppedPanel(); e != nil {
		return e
	}
	if _, e := s.checkBackup("original", d.Server, d.Backup); e != nil {
		return e
	}
	p, e := s.legacyCheck()
	if e != nil {
		return e
	}
	if d.Plan != p.Plan {
		return errors.New("冻结输入已变，请核实原数据库和写入方")
	}
	sql, e := digest(filepath.Join(s.dir, "original", "database.sql"))
	if e != nil {
		return e
	}
	v := h.Frozen{Site: s.Site, Package: s.Package, Database: d.Database, Server: d.Server, Plan: d.Plan, Backup: sql, Isolation: s.Isolation, Ready: s.Receipts[h.Ready], Stopped: s.Receipts[h.Freeze]}
	v.SealWith(s.key)
	if e = v.Check(s.keys); e != nil {
		return e
	}
	s.Frozen = &v
	if e = s.advance(sealing); e != nil {
		return e
	}
	return s.migrate()
}

func (s *session) migrate() error {
	d := s.Server
	if s.Frozen == nil || s.Frozen.Check(s.keys) != nil || s.Frozen.Site != s.Site {
		return h.ErrMismatch
	}
	if _, e := s.checkBackup("original", d.Server, d.Backup); e != nil {
		return e
	}
	if s.Phase == sealing || s.Phase == applying {
		if e := expect("docker-compose.yml", d.Compose); e != nil {
			return e
		}
		if e := s.stoppedPanel(); e != nil {
			return e
		}
		if s.Phase == sealing {
			if _, e := s.dbCLI("freeze"); e != nil {
				return e
			}
			if e := s.advance(applying); e != nil {
				return e
			}
		}
		if _, e := s.dbCLI("apply"); e != nil {
			return e
		}
		p, e := s.dbCLI("verify")
		if e != nil {
			return e
		}
		if p.Plan != d.Plan {
			return h.ErrMismatch
		}
		if e = s.advance(launching); e != nil {
			return e
		}
	}
	if s.Phase != launching {
		return h.ErrMismatch
	}
	if e := s.launch(); e != nil {
		return e
	}
	r, e := s.report("status", nil)
	if e != nil {
		return e
	}
	if r.Phase != "survey" || r.Decision != "" {
		return h.ErrMismatch
	}
	d.Installation = r.Installation
	if e = s.advance(h.Activate); e != nil {
		return e
	}
	return nil
}

func (s *session) launch() error {
	d := s.Server
	if e := s.checkDB(); e != nil {
		return e
	}
	// Both named containers must either be original stopped services or
	// already belong to this exact target. Never replace an unrelated app.
	for _, app := range services {
		pin := d.Target[app.Service]
		if e := pin.current(); e != nil {
			return e
		}
		c, e := inspect(app.Name)
		if e != nil {
			// A power loss in compose recreate can leave a gap between names.
			ids, err := run("docker", "ps", "-aq", "--filter", "name=^/"+app.Name+"$")
			if err != nil || ids != "" {
				return e
			}
			continue
		}
		if c.ID == d.Apps[app.Service].ID {
			if _, e = s.checkApp(app, false, false); e != nil || c.HostConfig.RestartPolicy.Name != "no" {
				return errors.New("原实例未停或启停策略不符")
			}
		} else if c.Image != pin.ID || c.Config.Image != pin.Tag || c.label("project.working_dir") != s.Root || c.label("project") != d.Project || c.label("service") != app.Service {
			return h.ErrMismatch
		}
	}
	const file = "docker-compose.yml"
	want := s.Package.Files[d.Variant]
	sum, e := digest(file)
	if e != nil {
		return e
	}
	if sum != want {
		if sum != d.Compose {
			return h.ErrMismatch
		}
		if e = copyChecked(filepath.Join(s.bundle, d.Variant), file, want, 0600); e != nil {
			return e
		}
	}
	if e = d.spec(file, d.Target); e != nil {
		return e
	}
	if e = mustRun("docker", d.compose(file, "up", "-d", "--no-deps", "--no-build", "--pull", "never", "backend", "frontend")...); e != nil {
		return errors.New("启动受限面板的操作未确认，请检查 Compose 当前状态，勿回退")
	}
	for _, app := range services {
		c, e := inspect(app.Name)
		if e != nil || c.Image != d.Target[app.Service].ID || c.label("project") != d.Project {
			return h.ErrMismatch
		}
		policy := d.Apps[app.Service].Restart
		if c.HostConfig.RestartPolicy.Name != policy {
			if e = mustRun("docker", "update", "--restart="+policy, c.ID); e != nil {
				return e
			}
		}
	}
	if e = s.waitApps(true); e != nil {
		return e
	}
	if e = s.installResources(); e != nil {
		return e
	}
	fmt.Println("受限面板已启动。请继续隔离客户入口，核实节点后再批准试流。")
	return nil
}

func (s *session) appsProof() (string, error) {
	if e := s.checkDeployment(true); e != nil {
		return "", e
	}
	proof := []any{s.Batch, s.Server.Installation, s.Server.Network, s.Server.Plan}
	for _, app := range services {
		c, e := s.checkApp(app, true, true)
		if e != nil {
			return "", e
		}
		proof = append(proof, []string{c.ID, c.Image, c.HostConfig.RestartPolicy.Name})
	}
	v, e := run("docker", "exec", backContainer, "/panel", "version")
	if e != nil || v != "Flux-chain panel "+h.Version {
		return "", errors.New("运行中的面板版本未确认")
	}
	return h.Hash(proof), nil
}

// Compose is switched before recreation. Publish the matching local
// maintenance tools only after the new containers pass the onsite checks.
// Never reinitialise gost.sql or overwrite an operator's concurrent edit.
var panelResources = []string{"VERSION", "docker-compose-v4.yml", "docker-compose-v6.yml", "panel_install.sh"}

func (s *session) installResources() error {
	d := s.Server
	b, err := s.checkBackup("original", d.Server, d.Backup)
	if err != nil {
		return err
	}
	files := map[string]backupFile{}
	for _, item := range b.Files {
		files[item.Name] = item
	}
	for _, name := range panelResources {
		want := s.Package.Files[name]
		original, ok := files[name]
		if !ok || !h.Digest(want) {
			return h.ErrMismatch
		}
		current, err := digest(name)
		if err == nil && current == want {
			continue
		}
		if !(os.IsNotExist(err) && original.State == "missing-optional" ||
			err == nil && original.State == "saved" && current == original.SHA256) {
			return fmt.Errorf("%s 在备份后被改动，请先核实原件", name)
		}
		mode := os.FileMode(0600)
		if name == "panel_install.sh" {
			mode = 0700
		}
		if err = copyChecked(filepath.Join(s.bundle, name), name, want, mode); err != nil {
			return err
		}
	}
	return nil
}
