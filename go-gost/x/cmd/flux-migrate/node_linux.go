//go:build linux

package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"time"

	h "github.com/Toto0912/Flux-chain/shared/handoff"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/go-gost/x/authority"
	n "github.com/go-gost/x/internal/util/nftforward"
	"github.com/go-gost/x/meter"
)

const stateFile = "nft-state.json"

var nodeFiles = map[string]string{"gost": "gost", "config.json": "config.json", "gost.json": "gost.json", "device.id": "device.id", "gost.service": unit, stateFile: stateFile, stateFile + ".bak": stateFile + ".bak", stateFile + ".wal": stateFile + ".wal", ".nft-state.key": ".nft-state.key"}
var futureFiles = []string{authority.KeyFile, authority.RunFile, authority.StateFile, authority.ManifestFile, authority.StateFile + ".new", authority.ManifestFile + ".pending", "authority.json", "authority.json.bak", authority.RunFile + ".bak", authority.RestoreFile, "meter", stateFile + ".legacy-intent", stateFile + ".legacy-confirmed", stateFile + ".legacy-1.9.9"}

func nodePreflight(id int64, area string) (*nodeFacts, error) {
	if id <= 0 || os.Getenv("FLUXCHAIN_NFT_STATE") != "" {
		return nil, h.ErrMismatch
	}
	var issues []error
	st, e := inspectService(h.OldNode(runtime.GOARCH), true)
	issues = append(issues, e)
	f := &nodeFacts{Policy: st.Policy}
	f.Unit, e = digest(unit)
	issues = append(issues, e)
	f.Config, e = digest("config.json")
	issues = append(issues, e)
	f.Device, e = digest("device.id")
	if !os.IsNotExist(e) {
		issues = append(issues, e)
	}
	for _, name := range futureFiles {
		if _, e := os.Lstat(name); !os.IsNotExist(e) {
			issues = append(issues, fmt.Errorf("检测到其他迁入或 v2 状态 %s，请核实原批次", name))
		}
	}
	var bytes int64
	for name, p := range nodeFiles {
		fi, e := os.Lstat(p)
		if os.IsNotExist(e) && name != "gost" && name != "gost.service" && name != "config.json" {
			continue
		}
		if e != nil || !fi.Mode().IsRegular() {
			issues = append(issues, fmt.Errorf("请核对本机文件 %s", name))
			continue
		}
		bytes += fi.Size()
	}
	issues = append(issues, capacity(area, bytes+16<<20), capacity(nodeRoot, bytes+32<<20))
	inv := n.StartupInventory()
	if inv.State == "unverified" || inv.Pending != 0 {
		issues = append(issues, errors.New("节点状态、实例或未完成的发布待核实，请保留旧服务"))
	}
	f.Instance = inv.InstanceID
	if inv.State == "present" {
		// The source daemon may append to the journal during this read-only
		// check. Retry the check on change. Unreported v1 usage is not a fault.
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if e = n.PreflightLegacy(ctx, stateFile, inv.InstanceID, inv.InventoryDigest, id); e != nil {
			issues = append(issues, e)
		}
	}
	if e = errors.Join(issues...); e != nil {
		return nil, e
	}
	return f, nil
}

func (s *session) nodeReady() error {
	got, e := nodePreflight(s.Role, s.area)
	if e != nil {
		return e
	}
	if h.Hash(got) != h.Hash(s.Agent) {
		return errors.New("原机配置、实例或自启策略已变化，请先核实原部署")
	}
	return nil
}
func (s *session) nodeFreeze() error {
	f := s.Agent
	if e := s.configuration(); e != nil {
		return e
	}
	st, e := serviceState()
	if e != nil {
		return e
	}
	if f.StoppedAt == 0 {
		if e = s.nodeReady(); e != nil {
			return e
		}
		f.Boot = n.LegacyBoot()
		if f.Boot == "" {
			return errors.New("无法确认主机启动标识")
		}
		f.StoppedAt = now()
		if e = s.record("disable-and-stop", s.Role); e != nil {
			return e
		}
	}
	if st.State == "active" {
		if _, e = inspectService(s.expected(), true); e != nil {
			return e
		}
	}
	if st.Policy == "enabled" {
		if e = mustRun("systemctl", "disable", "gost"); e != nil {
			return e
		}
	}
	if st.State != "inactive" && st.State != "failed" {
		if e = mustRun("systemctl", "stop", "gost"); e != nil {
			return e
		}
	}
	if _, e = inspectService(s.expected(), false); e != nil {
		return e
	}
	inv := n.StartupInventory()
	if inv.InstanceID != f.Instance || inv.Pending != 0 || inv.State == "unverified" {
		return h.ErrMismatch
	}
	if f.Backup == "" {
		if inv.State == "present" {
			f.Added, e = n.LegacyFences(context.Background(), stateFile, f.Instance, inv.InventoryDigest, s.Role)
			if e != nil {
				gone, err := n.VerifyStoppedLegacy(context.Background(), stateFile, f.Instance, inv.InventoryDigest, f.Boot, s.Role)
				if err != nil || !gone {
					return e
				}
				f.Added = nil
			}
		}
		f.Inventory = inv.InventoryDigest
		f.Backup, e = s.backup("original", f.Instance, nodeFiles, []string{"device.id", "gost.json", stateFile, stateFile + ".bak", stateFile + ".wal", ".nft-state.key"}, futureFiles)
		if e != nil {
			return e
		}
		if e = s.record("saved-before-fence", s.Role); e != nil {
			return e
		}
	}
	if _, e = s.checkBackup("original", f.Instance, f.Backup); e != nil {
		return e
	}
	if f.Inventory != inv.InventoryDigest {
		return errors.New("旧内核清单已变化，保持隔离并核实停机结果")
	}
	if inv.State == "present" {
		ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
		defer cancel()
		if gone, err := n.VerifyStoppedLegacy(ctx, stateFile, f.Instance, f.Inventory, f.Boot, s.Role); err == nil && gone {
			return nil
		}
		if e = n.StopLegacy(ctx, stateFile, f.Instance, f.Inventory); e != nil {
			return e
		}
	}
	return nil
}
func (s *session) nodeActivate() error {
	f := s.Agent
	if e := s.configuration(); e != nil {
		return e
	}
	if _, e := s.checkBackup("original", f.Instance, f.Backup); e != nil {
		return e
	}
	sum, e := digest(exe)
	if e != nil {
		return e
	}
	if sum == h.OldNode(runtime.GOARCH) {
		if _, e = inspectService(sum, false); e != nil {
			return e
		}
		if f.Instance != "" {
			a := s.archive()
			if e = n.IsolateLegacy(stateFile, a); e != nil {
				return e
			}
		}
		id, e := n.PrepareIdentity()
		if e != nil {
			return e
		}
		if f.Instance != "" && f.Instance != id || f.NewInstance != "" && f.NewInstance != id {
			return h.ErrMismatch
		}
		f.NewInstance = id
		if e = s.record("start-restricted", s.Role); e != nil {
			return e
		}
		if e = copyChecked(filepath.Join(s.bundle, "gost-linux-"+runtime.GOARCH), exe, s.targetNode(), 0755); e != nil {
			return e
		}
	} else if sum != s.targetNode() || f.NewInstance == "" {
		return h.ErrMismatch
	}
	if e = s.checkArchivedBoot(); e != nil {
		return e
	}
	if e = ensureStarted(s.targetNode()); e != nil {
		return e
	}
	return s.checkNode(false)
}
func (s *session) checkNode(admitted bool) error {
	if e := s.configuration(); e != nil {
		return e
	}
	before, e := inspectService(s.targetNode(), true)
	if e != nil {
		return e
	}
	if e := s.checkLiveJournal(n.StartupInventory(), admitted); e != nil {
		return e
	}
	if admitted {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		expected := authority.MigrationCheck{Batch: s.Batch, Phase: s.Phase, Progress: s.sign(s.key), Build: s.targetNode(), Instance: s.Agent.NewInstance, Node: s.Role, PID: before.PID}
		site, e := authority.CheckRunning(ctx, ".", s.area, expected)
		if e != nil {
			return fmt.Errorf("当前迁入批次与运行中节点尚未核实，请检查原机服务后重试 %w", e)
		}
		if _, _, e = meter.Inspect("meter", site); e != nil {
			return errors.New("未能核实本机 v2 计量检查点及日志，请检查并重试")
		}
		after, e := inspectService(s.targetNode(), true)
		if e != nil || before != after || ctx.Err() != nil {
			return errors.New("核实时节点进程已变化或超时，请从原步骤重试")
		}
	}
	return nil
}

func (s *session) checkLiveJournal(inv wire.Startup, admitted bool) error {
	if inv.State != "present" || inv.InstanceID != s.Agent.NewInstance || inv.Pending != 0 {
		return errors.New("节点运行实例、存储或内核操作还未核实")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	v := n.ReadSurvey(ctx, inv, s.Role)
	// An admitted node can checkpoint a renewal between inventory and survey.
	// Re-read once within the same deadline. Never combine results from two
	// checkpoints or relax the frozen/activation checks.
	if admitted && v.Problem == "JOURNAL_CHANGED" && ctx.Err() == nil {
		next := n.StartupInventory()
		if next.State == "present" && next.InstanceID == inv.InstanceID && next.Pending == 0 &&
			next.Resources == inv.Resources && next.InventoryDigest != inv.InventoryDigest {
			v = n.ReadSurvey(ctx, next, s.Role)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if v.Problem != "" || s.Agent.Instance != "" && (v.Legacy == nil || v.Legacy.Batch != s.Batch || v.Legacy.Instance != inv.InstanceID) {
		return fmt.Errorf("核实节点归档及内核状态失败 %s", v.Problem)
	}
	return nil
}

func (s *session) nodeCancel() error {
	if _, ok := s.Receipts[h.Activate][s.Role]; ok || s.Agent.NewInstance != "" {
		return h.ErrMismatch
	}
	if e := s.configuration(); e != nil {
		return e
	}
	if s.Agent.Backup != "" {
		if _, e := s.checkBackup("original", s.Agent.Instance, s.Agent.Backup); e != nil {
			return e
		}
	}
	if s.Agent.Backup != "" && len(s.Agent.Added) > 0 {
		st, e := serviceState()
		if e != nil {
			return e
		}
		if st.State != "active" {
			if _, e = inspectService(h.OldNode(runtime.GOARCH), false); e != nil {
				return e
			}
			gone, _ := n.VerifyStoppedLegacy(context.Background(), stateFile, s.Agent.Instance, s.Agent.Inventory, s.Agent.Boot, s.Role)
			if !gone {
				e = n.CancelLegacy(context.Background(), stateFile, s.Agent.Instance, s.Agent.Inventory, s.Agent.Added)
			}
			if e != nil {
				return e
			}
		}
	}
	if e := ensureStarted(h.OldNode(runtime.GOARCH)); e != nil {
		return e
	}
	if e := s.setPolicy(); e != nil {
		return e
	}
	inv := n.StartupInventory()
	if inv.State == "unverified" || inv.InstanceID != s.Agent.Instance {
		return h.ErrMismatch
	}
	return nil
}
