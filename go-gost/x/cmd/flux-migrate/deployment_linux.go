//go:build linux

package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	h "github.com/Toto0912/Flux-chain/shared/handoff"
)

type deployment struct {
	Project, Database, Server, Network, Env, Compose, Variant string
	MySQL, DBImage, Inventory                                 string
	Apps                                                      map[string]containerPin
	Target                                                    map[string]imagePin
	Nodes                                                     map[int64]string
	OldBackup, Backup, Plan, Installation                     string
	Stopping                                                  int64
}
type containerPin struct {
	ID, Restart string
	Image       imagePin
}
type bind struct{ HostIP, HostPort string }
type container struct {
	ID, Image string
	Config    struct {
		Image  string
		Env    []string
		Labels map[string]string
	}
	Mounts []struct {
		Name, Source, Destination string
		RW                        bool
	}
	HostConfig struct {
		RestartPolicy struct{ Name string }
		PortBindings  map[string][]bind
	}
	NetworkSettings struct {
		Networks map[string]struct {
			NetworkID, IPAddress string
			Aliases              []string
		}
		Ports map[string][]bind
	}
	State struct {
		Running bool
		Health  *struct{ Status string }
	}
}

func inspect(name string) (container, error) {
	var c container
	b, e := run("docker", "inspect", "--type", "container", "--format", "{{json .}}", name)
	if e != nil || json.Unmarshal([]byte(b), &c) != nil || c.ID == "" {
		return c, fmt.Errorf("未找到预期容器 %s", name)
	}
	return c, nil
}
func (c container) env(key string) string {
	for _, s := range c.Config.Env {
		if k, v, ok := strings.Cut(s, "="); ok && k == key {
			return v
		}
	}
	return ""
}
func (c container) label(key string) string { return c.Config.Labels["com.docker.compose."+key] }
func (c container) mounted(name, dest string) bool {
	for _, m := range c.Mounts {
		if m.Name == name && m.Destination == dest && m.RW {
			return true
		}
	}
	return false
}
func (c container) running() bool {
	return c.State.Running && (c.State.Health == nil || c.State.Health.Status == "healthy")
}

func environment() (map[string]string, error) {
	b, e := data(".env")
	if e != nil {
		return nil, e
	}
	env := map[string]string{}
	for _, line := range strings.Split(string(b), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if _, exists := env[k]; !ok || exists {
			return nil, errors.New("请核对 .env 格式和重复项")
		}
		env[k] = v
	}
	for _, k := range []string{"DB_NAME", "DB_USER", "DB_PASSWORD", "JWT_SECRET", "FRONTEND_PORT", "BACKEND_PORT"} {
		if env[k] == "" {
			return nil, fmt.Errorf(".env 缺少 %s", k)
		}
	}
	return env, nil
}
func sameIP(host, actual string, running bool) bool {
	if host == "" {
		return actual == "" || running && (actual == "0.0.0.0" || actual == "::")
	}
	a, b := net.ParseIP(host), net.ParseIP(actual)
	return a != nil && b != nil && a.Equal(b)
}
func portValue(v string) (string, string, error) {
	host, p := "", v
	if strings.Contains(p, ":") {
		var e error
		host, p, e = net.SplitHostPort(v)
		if e != nil || net.ParseIP(host) == nil {
			return "", "", errors.New("发布地址格式无效")
		}
	}
	n, e := strconv.ParseUint(p, 10, 16)
	if e != nil || n == 0 {
		return "", "", errors.New("面板端口无效")
	}
	return host, p, nil
}

type appDef struct {
	Service, Name, Variable string
	Port                    int
}

var services = []appDef{{"backend", backContainer, "BACKEND_PORT", 6365}, {"frontend", frontContainer, "FRONTEND_PORT", 80}}

func (a appDef) verifyPort(c container, value string, running bool) error {
	ip, p, e := portValue(value)
	if e != nil {
		return e
	}
	key := strconv.Itoa(a.Port) + "/tcp"
	host := c.HostConfig.PortBindings
	if len(host) != 1 || len(host[key]) != 1 || host[key][0].HostPort != p || !sameIP(ip, host[key][0].HostIP, false) {
		return fmt.Errorf("%s 与实际发布配置不符", a.Variable)
	}
	if running {
		live := c.NetworkSettings.Ports[key]
		if len(live) == 0 {
			return fmt.Errorf("%s 还未发布", a.Variable)
		}
		for _, b := range live {
			if b.HostPort != p || !sameIP(ip, b.HostIP, true) {
				return fmt.Errorf("%s 运行地址、端口与配置不符", a.Variable)
			}
		}
	}
	return nil
}
func (d *deployment) compose(file string, args ...string) []string {
	return append([]string{"compose", "--project-directory", ".", "--env-file", ".env", "-p", d.Project, "-f", file}, args...)
}
func (d *deployment) spec(file string, pins map[string]imagePin) error {
	raw, e := run("docker", d.compose(file, "config", "--format", "json")...)
	var spec struct {
		Services map[string]struct {
			Image         string
			ContainerName string `json:"container_name"`
			Ports         []struct {
				Host      string `json:"host_ip"`
				Published string
				Target    int
				Protocol  string
			}
			Environment map[string]string
		}
		Networks map[string]struct {
			Name string
			IPv6 bool `json:"enable_ipv6"`
		}
		Volumes map[string]struct{ Name string }
	}
	if e != nil || json.Unmarshal([]byte(raw), &spec) != nil {
		return errors.New("请核实原安装目录、.env 和 Docker Compose 插件")
	}
	env, e := environment()
	if e != nil {
		return e
	}
	network := spec.Networks[netName]
	if len(spec.Services) != 3 || network.Name != netName || network.IPv6 != (d.Variant == "docker-compose-v6.yml") || spec.Volumes[dbVolume].Name != dbVolume || spec.Services["mysql"].ContainerName != dbContainer || spec.Services["mysql"].Image != "mysql:5.7" {
		return errors.New("Compose 服务、数据库卷或网络不一致")
	}
	for _, app := range services {
		v := spec.Services[app.Service]
		host, p, e := portValue(env[app.Variable])
		if e != nil || v.Image != pins[app.Service].Tag || v.ContainerName != app.Name || len(v.Ports) != 1 || v.Ports[0].Protocol != "tcp" || v.Ports[0].Target != app.Port || v.Ports[0].Published != p || !sameIP(host, v.Ports[0].Host, false) {
			return fmt.Errorf("%s 的镜像或发布端口与固定版本不一致", app.Name)
		}
	}
	if spec.Services["backend"].Environment["DB_HOST"] != "mysql" {
		return h.ErrMismatch
	}
	for _, k := range []string{"DB_NAME", "DB_USER", "DB_PASSWORD", "JWT_SECRET"} {
		if spec.Services["backend"].Environment[k] != env[k] {
			return fmt.Errorf("Compose 和 .env 的 %s 不一致", k)
		}
	}
	return nil
}
func (s *session) checkDB() error {
	d := s.Server
	c, e := inspect(dbContainer)
	if e != nil {
		return e
	}
	if e = expect(".env", d.Env); e != nil {
		return e
	}
	env, e := environment()
	if e != nil {
		return e
	}
	if !c.running() || c.ID != d.MySQL || c.Image != d.DBImage || c.Config.Image != "mysql:5.7" || !c.mounted(dbVolume, "/var/lib/mysql") || c.label("project") != d.Project || c.label("project.working_dir") != s.Root || c.label("service") != "mysql" || c.NetworkSettings.Networks[netName].NetworkID != d.Network || d.Network == "" || d.Database != env["DB_NAME"] || c.env("MYSQL_DATABASE") != d.Database || c.env("MYSQL_USER") != env["DB_USER"] || c.env("MYSQL_PASSWORD") != env["DB_PASSWORD"] {
		return errors.New("原数据库容器、网络、部署目录、凭据或数据卷不符，保持当前步骤")
	}
	return nil
}
func (s *session) checkApp(app appDef, target, running bool) (container, error) {
	d := s.Server
	c, e := inspect(app.Name)
	if e != nil {
		return c, e
	}
	p := d.Target[app.Service]
	if !target {
		old := d.Apps[app.Service]
		if old.ID == "" || old.ID != c.ID {
			return c, fmt.Errorf("原容器已变化 %s", app.Name)
		}
		p = old.Image
	}
	net := c.NetworkSettings.Networks[netName]
	if c.label("project") != d.Project || c.label("project.working_dir") != s.Root || c.label("service") != app.Service || p.ID != c.Image || p.Tag != c.Config.Image || p.current() != nil || c.State.Running != running || running && (!c.running() || net.NetworkID != d.Network) {
		return c, fmt.Errorf("请核实 %s 的发行版本、所属项目、网络和运行状态", app.Name)
	}
	env, e := environment()
	if e != nil {
		return c, e
	}
	if app.Service == "backend" {
		if c.env("DB_HOST") != "mysql" || target && !c.mounted(stateVolume, "/var/lib/fluxchain") {
			return c, errors.New("后端所连数据库或持久卷不符")
		}
		for _, k := range []string{"DB_NAME", "DB_USER", "DB_PASSWORD", "JWT_SECRET"} {
			if c.env(k) != env[k] {
				return c, fmt.Errorf("后端运行环境与 %s 不一致", k)
			}
		}
	}
	return c, app.verifyPort(c, env[app.Variable], running)
}
func (s *session) checkDeployment(target bool) error {
	d := s.Server
	sum := d.Compose
	if target {
		sum = s.Package.Files[d.Variant]
	}
	if e := expect("docker-compose.yml", sum); e != nil {
		return e
	}
	if e := s.checkDB(); e != nil {
		return e
	}
	pins := map[string]imagePin{}
	var issues []error
	for _, app := range services {
		c, e := s.checkApp(app, target, true)
		issues = append(issues, e)
		if e != nil {
			continue
		}
		pins[app.Service] = d.Apps[app.Service].Image
		if target {
			pins[app.Service] = d.Target[app.Service]
		}
		if c.HostConfig.RestartPolicy.Name != d.Apps[app.Service].Restart {
			issues = append(issues, fmt.Errorf("%s 自启策略未核实", app.Service))
		}
	}
	issues = append(issues, d.spec("docker-compose.yml", pins))
	if !target {
		issues = append(issues, d.spec(filepath.Join(s.bundle, d.Variant), d.Target))
	}
	return errors.Join(issues...)
}
func localCompose() error {
	if os.Getenv("DOCKER_HOST") != "" && !strings.HasPrefix(os.Getenv("DOCKER_HOST"), "unix://") {
		return errors.New("迁入工具只允许本机 Docker")
	}
	endpoint, e := run("docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}")
	if e != nil || !strings.HasPrefix(endpoint, "unix://") {
		return errors.New("请在原面板主机使用本地 Docker 上下文")
	}
	for _, k := range []string{"DB_NAME", "DB_USER", "DB_PASSWORD", "JWT_SECRET", "FRONTEND_PORT", "BACKEND_PORT", "BACKEND_IMAGE", "FRONTEND_IMAGE", "COMPOSE_FILE", "COMPOSE_PROJECT_NAME", "COMPOSE_PROFILES", "COMPOSE_ENV_FILES"} {
		os.Unsetenv(k)
	}
	return mustRun("docker", "compose", "version")
}
