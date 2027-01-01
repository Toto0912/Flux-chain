//go:build linux

package main

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	h "github.com/Toto0912/Flux-chain/shared/handoff"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func (s *session) waiting() []int64 {
	var list []int64
	for _, n := range s.missing(s.Phase) {
		if n == 0 {
			continue
		}
		if s.Phase == h.Cancel && s.Receipts[h.Ready][n].RecordID == "" {
			continue
		}
		list = append(list, n)
	}
	return list
}
func (s *session) deliver() error {
	if e := s.issueNodes(s.Phase); e != nil {
		return e
	}
	if left := s.waiting(); len(left) > 0 {
		fmt.Printf("等待 %s 的节点 %v。逐机核对原主机和回执来源，输入 import 文件或目录。\n", s.Phase, left)
	}
	return nil
}

func (s *session) showLegacy(proceed bool) error {
	d := s.Server
	switch s.Phase {
	case h.Ready:
		if e := s.readyPanel(false); e != nil {
			return e
		}
		if e := s.localReceipt(h.Ready, "", d); e != nil {
			return e
		}
		if e := s.deliver(); e != nil {
			return e
		}
		if s.have(h.Ready) {
			fmt.Println("就绪回执已齐。请复核清单、备份空间及独立管理通路，停编辑、计划重启及其他自动任务，隔离入口，确认存量收发已停。")
			fmt.Println("本次仅保留冻结库已入账用量。旧端未入账的尾量不追补，差额可能未知。确认以上各项后输入 isolate 隔离记录编号。")
		}
	case h.Freeze:
		if !s.have(h.Ready) || !wire.ValidBatch(s.Isolation) {
			return h.ErrMismatch
		}
		if e := s.deliver(); e != nil {
			return e
		}
		if len(s.waiting()) > 0 {
			return nil
		}
		if _, ok := s.Receipts[h.Freeze][0]; !ok {
			if !proceed {
				fmt.Println("已取得各节点停用记录。输入 continue 核实并续做停旧面板和备份。")
				return nil
			}
			if e := s.stopPanel(); e != nil {
				return e
			}
			if e := s.localReceipt(h.Freeze, "", []string{d.Backup, d.Plan}); e != nil {
				return e
			}
		}
		if e := s.stoppedPanel(); e != nil {
			return e
		}
		if _, e := s.checkBackup("original", d.Server, d.Backup); e != nil {
			return e
		}
		fmt.Println("停写备份", filepath.Join(s.dir, "original"), "清单摘要", d.Backup)
		fmt.Println("复核各机备份、数据库及冻结投影可恢复后输入 migrate 清单摘要。此后仅能按本批向前续做。")
	case h.Cancel:
		if _, ok := s.Receipts[h.Cancel][0]; !ok {
			if !proceed {
				fmt.Println("待恢复原面板。请保持隔离，输入 continue。")
				return nil
			}
			if e := s.cancelPanel(); e != nil {
				return e
			}
			if e := s.localReceipt(h.Cancel, "", []any{d.Compose, d.Apps}); e != nil {
				return e
			}
		}
		if e := s.checkDeployment(false); e != nil {
			return e
		}
		if e := s.deliver(); e != nil {
			return e
		}
		if len(s.waiting()) == 0 {
			fmt.Println("请撤回未送达的指令，补交已参与主机遗漏的就绪回执并完成取消。确认原站无重复监听，暂停项未开，收发与入账正常后输入 cancelled 核实记录编号。")
		}
	default:
		return h.ErrMismatch
	}
	return nil
}

func (s *session) showPanel(proceed bool) error {
	fmt.Println("面板主机 批次", s.Batch, "当前步骤", s.Phase, "记录", s.dir)
	for name, list := range s.Conflicts {
		fmt.Println("冲突回执", name, "原件摘要", h.Hash(list[0]), "需独立核实后输入 resolve 角色 原件摘要 核实记录编号")
	}
	switch s.Phase {
	case h.Ready, h.Freeze, h.Cancel:
		return s.showLegacy(proceed)
	case sealing, applying, launching:
		if !proceed {
			fmt.Println("迁库或启动中断。保持隔离，输入 continue 从已核实步骤继续。")
			return nil
		}
		if e := s.migrate(); e != nil {
			return e
		}
	case "done", "cancelled":
		return s.closePhase(s.Phase)
	case h.Activate, h.Commit, h.Complete:
	default:
		return h.ErrMismatch
	}
	return s.showTransfer()
}

func (s *session) panelCommand(line string) error {
	if e := s.checkPackage(); e != nil {
		return e
	}
	if e := s.participants(false, false); e != nil {
		return e
	}
	args := strings.Fields(line)
	if len(args) == 0 || line == "status" {
		return s.showPanel(false)
	}
	var e error
	switch {
	case line == "continue":
	case args[0] == "import" && len(args) > 1:
		e = s.collect(strings.TrimSpace(line[len("import"):]))
	case args[0] == "resolve" && len(args) == 4:
		e = s.resolve(args[1], args[2], args[3])
	case args[0] == "isolate" && len(args) == 2:
		if s.Phase != h.Ready || !s.have(h.Ready) || !wire.ValidBatch(args[1]) {
			return errors.New("请先集齐全部就绪回执，核实外部隔离并提供记录编号")
		}
		if e = s.readyPanel(true); e != nil {
			return e
		}
		s.Isolation = args[1]
		e = s.advance(h.Freeze)
	case args[0] == "migrate" && len(args) == 2:
		e = s.startMigration(args[1])
	case args[0] == "approve":
		e = s.approve(args[1:])
	case args[0] == "reapprove" && len(args) == 3:
		e = s.reapprove(args[1], args[2])
	case args[0] == "finish" && len(args) == 3:
		e = s.finish(args[1], args[2])
	case args[0] == "verify" && len(args) == 2:
		e = s.verify(args[1])
	case args[0] == "complete" && len(args) == 2:
		e = s.complete(args[1])
	case args[0] == "cancel" && len(args) == 2 && args[1] == s.Batch:
		if s.Frozen != nil || s.Approval != "" || s.Decision != "" || s.Phase != h.Ready && s.Phase != h.Freeze || len(s.Conflicts) > 0 {
			return errors.New("不符合迁库前取消条件，请保持隔离并核实原批次")
		}
		if s.Receipts[h.Ready][0].RecordID == "" {
			if e = s.checkDeployment(false); e != nil {
				return e
			}
			if e = s.localReceipt(h.Ready, "", s.Server); e != nil {
				return e
			}
		}
		e = s.advance(h.Cancel)
	case args[0] == "cancelled" && len(args) == 2:
		if s.Phase != h.Cancel || s.Receipts[h.Cancel][0].RecordID == "" || len(s.waiting()) > 0 || len(s.Conflicts) != 0 || !wire.ValidBatch(args[1]) {
			return h.ErrMismatch
		}
		if e = s.checkDeployment(false); e != nil {
			return e
		}
		if _, e = s.legacyCheck(); e != nil {
			return e
		}
		if e = s.record("checked-restore-"+args[1], 0); e != nil {
			return e
		}
		fmt.Println("本批已取消。核实旧站正常后解除外部隔离并恢复任务。再次迁入须新建批次。")
		return s.closePhase("cancelled")
	default:
		return errors.New("输入 status 查看当前步骤，continue 续办，quit 暂离。迁库前可输入 cancel 当前批次 进入受控取消")
	}
	if e != nil {
		return e
	}
	return s.showPanel(true)
}
