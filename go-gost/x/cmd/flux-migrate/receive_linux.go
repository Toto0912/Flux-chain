//go:build linux

package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	h "github.com/Toto0912/Flux-chain/shared/handoff"
)

// An instruction belongs to a single live step, not to a time interval.
// Re-read the current facts on continuation. A successful duplicate can
// reissue the saved file, but can never start/stop a process again.
func (s *session) receive(path string) error {
	var q h.Request
	if e := readJSON(path, &q); e != nil {
		return e
	}
	if q.Check(s.key) != nil || q.Node <= 0 || q.Release != s.Release {
		return h.ErrMismatch
	}
	if s.Batch == "" {
		if q.Step != h.Ready || q.Scope != s.Release || q.Input != q.Deployment {
			return h.ErrMismatch
		}
		if _, e := os.Lstat(filepath.Join(s.area, q.Batch)); !os.IsNotExist(e) {
			return errors.New("该批已登记或已关闭，请核对原记录")
		}
		agent, e := nodePreflight(q.Node, s.area)
		if e != nil {
			return e
		}
		j := *s.journal
		j.Site = q.Site
		j.Role = q.Node
		j.Agent = agent
		if e = s.begin(j); e != nil {
			return e
		}
	}
	if q.Site != s.Site || q.Node != s.Role {
		return h.ErrMismatch
	}
	if old, ok := s.Receipts[h.Commit][q.Node]; ok && q.Step == h.Commit && s.Phase == h.Commit && s.Pending == nil && q.Round > old.Request.Round {
		if q.Input != h.Hash(s.Receipts[h.Activate][q.Node]) || q.Scope == old.Request.Scope {
			return h.ErrMismatch
		}
		// Only re-read the local commitment. Never repeat activation or apply.
		if e := s.verifyNodeReceipt(); e != nil {
			return e
		}
		s.replaceCommit(s.Role)
		if e := s.setRequest(q); e != nil {
			return e
		}
		s.Pending = &q
		if e := s.record("recheck", s.Role); e != nil {
			return e
		}
		return s.doNode()
	}
	if x, ok := s.Receipts[q.Step][q.Node]; ok {
		if x.Request != q {
			return errors.New("同一步存在另一份指令，请核对面板当前确认和本机回执")
		}
		if q.Step != s.Phase || s.Pending != nil {
			return fmt.Errorf("该步骤已完成，本机当前阶段 %s", s.Phase)
		}
		return s.showNode()
	}
	if s.Pending != nil && *s.Pending == q {
		return s.doNode()
	}
	if s.Pending != nil && (q.Step != h.Cancel || s.Pending.Step != h.Freeze) {
		return errors.New("上一步尚未核实，请先继续本机步骤")
	}
	requestFrom := map[string]string{h.Freeze: h.Ready, h.Activate: h.Freeze, h.Commit: h.Activate, h.Complete: h.Commit}
	switch q.Step {
	case h.Ready:
		if s.Phase != h.Ready || q.Input != q.Deployment || q.Scope != s.Release {
			return h.ErrMismatch
		}
	case h.Cancel:
		if s.Phase != h.Ready && s.Phase != h.Freeze {
			return h.ErrMismatch
		}
		prev := s.Receipts[h.Ready][q.Node]
		if f, ok := s.Receipts[h.Freeze][q.Node]; ok && q.Input == h.Hash(f) {
			prev = f
		}
		if q.Input != h.Hash(prev) {
			return h.ErrMismatch
		}
	default:
		prev, ok := s.Receipts[s.Phase][s.Role]
		if !ok || requestFrom[q.Step] != s.Phase || q.Input != h.Hash(prev) {
			return h.ErrMismatch
		}
		if q.Step == h.Complete && q.Scope != prev.Request.Scope {
			return h.ErrMismatch
		}
	}
	if e := s.setRequest(q); e != nil {
		return e
	}
	s.Pending = &q
	if e := s.advance(q.Step); e != nil {
		return e
	}
	return s.doNode()
}

func (s *session) doNode() error {
	if s.Pending == nil {
		return s.showNode()
	}
	q := *s.Pending
	if q.Check(s.key) != nil || q.Site != s.Site || q.Step != s.Phase || q.Node != s.Role || s.Requests[q.Step][s.Role] != q {
		return h.ErrMismatch
	}
	if e := s.checkPackage(); e != nil {
		return e
	}
	if e := s.configuration(); e != nil {
		return e
	}
	var e error
	switch q.Step {
	case h.Ready:
		e = s.nodeReady()
	case h.Freeze:
		e = s.nodeFreeze()
	case h.Activate:
		e = s.nodeActivate()
	case h.Commit, h.Complete:
		// An interrupted, disabled service can be restarted only from the
		// installed, pinned v2 binary. Normal restores remain admission-gated.
		if e = ensureStarted(s.targetNode()); e == nil {
			e = s.checkNode(true)
		}
		if e == nil {
			e = s.setPolicy()
		}
	case h.Cancel:
		e = s.nodeCancel()
	default:
		return h.ErrMismatch
	}
	if e != nil {
		return e
	}
	st, e := serviceState()
	if e != nil {
		return e
	}
	inst := s.Agent.Instance
	if s.Agent.NewInstance != "" {
		inst = s.Agent.NewInstance
	}
	fact := h.Hash([]any{q.ID, s.Agent, st})
	x, e := q.Answer(s.key, s.Host, runtime.GOARCH, inst, fact, s.Package)
	if e != nil {
		return e
	}
	if q.Step != h.Ready {
		ok := false
		for _, set := range s.Receipts {
			if x.Follows(set[s.Role]) {
				ok = true
				break
			}
		}
		if !ok {
			return h.ErrMismatch
		}
	}
	s.put(x)
	s.Pending = nil
	if e = s.record("verified", s.Role); e != nil {
		return e
	}
	return s.showNode()
}

func (s *session) showNode() error {
	if s.Batch == "" {
		fmt.Println("请从面板主机取得本节点的 ready 文件，输入文件路径。")
		return nil
	}
	fmt.Printf("节点 #%d 批次 %s 当前步骤 %s\n", s.Role, s.Batch, s.Phase)
	if s.Phase == "done" || s.Phase == "cancelled" {
		return s.closePhase(s.Phase)
	}
	if s.Pending != nil {
		fmt.Println("本机操作待核实，输入 continue 重新检查并续做。")
		return nil
	}
	x, ok := s.Receipts[s.Phase][s.Role]
	if !ok {
		fmt.Println("等待同批就绪指令。")
		return nil
	}
	if e := s.verifyNodeReceipt(); e != nil {
		return e
	}
	if e := s.emit(s.Phase, s.Role, x); e != nil {
		return e
	}
	switch s.Phase {
	case h.Complete:
		fmt.Println("本机交接完毕。按组核实业务后再解除外部隔离。")
		return s.closePhase("done")
	case h.Cancel:
		fmt.Println("已恢复原程序和启停设置，回传取消结果。保持隔离，确认旧站收发及入账后再开放。")
		return s.closePhase("cancelled")
	}
	next := map[string]string{h.Ready: h.Freeze, h.Freeze: h.Activate, h.Activate: h.Commit, h.Commit: h.Complete}[s.Phase]
	fmt.Printf("将上面的回执传给面板主机，等待本机 %s 文件。输入文件路径继续。\n", next)
	return nil
}

func (s *session) nodeCommand(line string) error {
	if line == "status" || line == "" {
		return s.showNode()
	}
	if line == "continue" {
		return s.resumeNode()
	}
	return s.receive(strings.TrimSpace(strings.TrimPrefix(line, "import ")))
}
