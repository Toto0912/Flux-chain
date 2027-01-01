//go:build linux

package main

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	h "github.com/Toto0912/Flux-chain/shared/handoff"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

const nodeRoot = "/etc/gost"
const unit = "/etc/systemd/system/gost.service"
const exe = nodeRoot + "/gost"

type nodeFacts struct {
	Boot                                   string
	Added                                  []uint16
	Unit, Config, Device, Policy, Instance string
	Inventory, Backup, NewInstance         string
	StoppedAt                              int64
}

func nodeKey() (string, error) {
	var c struct{ Addr, Secret string }
	b, e := data(nodeRoot + "/config.json")
	if e != nil || wire.Decode(b, &c) != nil || strings.TrimSpace(c.Secret) == "" || strings.TrimSpace(c.Addr) == "" {
		return "", errors.New("请核实原机的 config.json 和登记信息")
	}
	return c.Secret, nil
}

type service struct {
	Policy, State string
	PID, Restarts int64
}

func serviceState() (service, error) {
	var st service
	raw, e := run("systemctl", "show", "gost", "-p", "FragmentPath", "-p", "WorkingDirectory", "-p", "ExecStart", "-p", "UnitFileState", "-p", "ActiveState", "-p", "Environment", "-p", "EnvironmentFiles", "-p", "MainPID", "-p", "NRestarts", "-p", "DropInPaths", "-p", "NeedDaemonReload")
	if e != nil {
		return st, e
	}
	v := map[string]string{}
	for _, l := range strings.Split(raw, "\n") {
		k, x, ok := strings.Cut(l, "=")
		if ok {
			v[k] = x
		}
	}
	if v["WorkingDirectory"] != nodeRoot || v["FragmentPath"] != unit || !strings.Contains(v["ExecStart"], "path="+exe+" ;") || !strings.Contains(v["ExecStart"], "argv[]="+exe+" ;") || v["DropInPaths"] != "" || v["EnvironmentFiles"] != "" || strings.Contains(v["Environment"], "FLUXCHAIN_NFT_STATE=") || v["NeedDaemonReload"] == "yes" {
		return st, errors.New("gost 服务单元、参数或状态目录与标准部署不符，请核实实际启动方式")
	}
	st.Policy, st.State = v["UnitFileState"], v["ActiveState"]
	st.PID, e = strconv.ParseInt(v["MainPID"], 10, 64)
	if e != nil {
		return st, e
	}
	st.Restarts, e = strconv.ParseInt(v["NRestarts"], 10, 64)
	if e != nil || st.Policy != "enabled" && st.Policy != "disabled" {
		return st, errors.New("无法确认 gost 重启次数或原自启策略")
	}
	return st, nil
}
func inspectService(expected string, running bool) (service, error) {
	st, e := serviceState()
	if e != nil {
		return st, e
	}
	if e = expect(exe, expected); e != nil {
		return st, fmt.Errorf("磁盘上的节点与正式发行文件不符，请先逐机升级到 v1.9.9 或使用原批次继续: %w", e)
	}
	if !running {
		if st.PID != 0 || st.State != "inactive" && st.State != "failed" || st.Policy != "disabled" {
			return st, errors.New("旧服务或自启仍未停用")
		}
		paths, _ := filepath.Glob("/proc/[0-9]*/exe")
		for _, file := range paths {
			link, _ := os.Readlink(file)
			if strings.TrimSuffix(link, " (deleted)") == exe {
				return st, errors.New("仍有节点进程占用原安装目录")
			}
		}
		return st, nil
	}
	if st.State != "active" || st.PID < 1 {
		return st, errors.New("gost 主进程尚未就绪")
	}
	base := fmt.Sprintf("/proc/%d/", st.PID)
	disk, dErr := os.Stat(exe)
	live, lErr := os.Stat(base + "exe")
	cwd, _ := os.Readlink(base + "cwd")
	sum, e := procDigest(base + "exe")
	env, envErr := os.ReadFile(base + "environ")
	if e != nil || sum != expected || dErr != nil || lErr != nil || !os.SameFile(disk, live) || cwd != nodeRoot || envErr != nil || bytes.Contains(append([]byte{0}, env...), []byte("\x00FLUXCHAIN_NFT_STATE=")) {
		return st, errors.New("实际 MainPID、工作目录或运行构建与磁盘不符，请核对旧机后再继续")
	}
	other, e := serviceState()
	if e != nil || st != other {
		return st, errors.New("节点仍在重启或服务定义发生变化")
	}
	return st, nil
}
func ensureStarted(sum string) error {
	st, e := serviceState()
	if e != nil {
		return e
	}
	if st.State != "active" {
		if e = expect(exe, sum); e != nil {
			return e
		}
		if e = mustRun("systemctl", "start", "gost"); e != nil {
			return e
		}
	}
	st, e = inspectService(sum, true)
	if e != nil {
		return e
	}
	time.Sleep(3 * time.Second)
	after, e := inspectService(sum, true)
	if e != nil || st != after {
		return errors.New("gost 启动不稳定，请在本机核实服务日志")
	}
	return nil
}
func (s *session) configuration() error {
	f := s.Agent
	if e := expect(unit, f.Unit); e != nil {
		return e
	}
	if e := expect("config.json", f.Config); e != nil {
		return e
	}
	if f.Device != "" {
		return expect("device.id", f.Device)
	}
	return nil
}
func (s *session) setPolicy() error {
	st, e := inspectService(s.expected(), true)
	if e != nil {
		return e
	}
	if st.Policy != s.Agent.Policy {
		action := "disable"
		if s.Agent.Policy == "enabled" {
			action = "enable"
		}
		if e = mustRun("systemctl", action, "gost"); e != nil {
			return e
		}
		st, e = inspectService(s.expected(), true)
		if e != nil || st.Policy != s.Agent.Policy {
			return errors.New("未能恢复原节点自启策略")
		}
	}
	return nil
}
func (s *session) targetNode() string { return s.Package.Files["gost-linux-"+runtime.GOARCH] }
func (s *session) expected() string {
	if s.Phase == h.Cancel || s.Phase == h.Ready || s.Phase == h.Freeze {
		return h.OldNode(runtime.GOARCH)
	}
	return s.targetNode()
}
