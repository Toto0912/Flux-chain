//go:build linux

package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"

	h "github.com/Toto0912/Flux-chain/shared/handoff"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

type takeover struct {
	Rounds                                                       map[string]h.Round
	Held                                                         map[string][]int64
	Installation, Database, Batch, Plan, Phase, Review, Decision string
	Decided, Completed                                           int64
	Missing, Blockers                                            []string
	Participants                                                 map[string]string
	Nodes                                                        []struct {
		ID                     int64
		Instance, Issue, State string
	}
	Groups []struct {
		ID                int64
		Kind, Step, Issue string
	}
}

// Consult the same admission decision used by the serving process. Files
// never turn the site active by themselves. The local report contains the
// full survey. Only signed role records leave this machine.
func (s *session) report(action string, records []h.Result, args ...string) (takeover, error) {
	var r takeover
	d := s.Server
	if e := s.checkDeployment(true); e != nil {
		return r, e
	}
	cmd := []string{"exec", "-i", backContainer, "/panel", "cutover", action, "--batch", s.Batch}
	var in []byte
	if len(records) > 0 {
		in, _ = json.Marshal(records)
		cmd = append(cmd, "--evidence")
	}
	raw, e := command(in, "docker", append(cmd, args...)...)
	if e != nil {
		return r, fmt.Errorf("面板未确认 %s，请用 status 复查最新摘要、阻塞项、依赖和已保存决定，保持外部隔离", action)
	}
	if json.Unmarshal([]byte(raw), &r) != nil || r.Installation == "" || d.Installation != "" && r.Installation != d.Installation || r.Batch != s.Batch || r.Database != d.Database || r.Plan != d.Plan || s.Decision != "" && r.Decision != s.Decision {
		return r, h.ErrMismatch
	}
	if r.Decision != "" {
		if !h.Digest(r.Decision) || r.Decided <= 0 || len(r.Participants) != len(s.keys) || !s.have(h.Activate) {
			return r, h.ErrMismatch
		}
		for _, n := range s.roles() {
			if r.Participants[h.Participant(n)] != s.Receipts[h.Activate][n].Instance {
				return r, h.ErrMismatch
			}
		}
	}
	if e = save(filepath.Join(s.dir, "status.json"), []byte(raw+"\n")); e != nil {
		return r, errors.Join(diskFailure, e)
	}
	return r, nil
}

func (s *session) present(r takeover) {
	fmt.Println("面板", r.Phase, "核实明细", filepath.Join(s.dir, "status.json"))
	if len(r.Blockers) > 0 {
		fmt.Println("阻塞项", r.Blockers)
	}
	for _, n := range r.Nodes {
		if n.Issue != "" {
			fmt.Printf("节点 #%d %s %s\n", n.ID, n.State, n.Issue)
		}
	}
	for _, g := range r.Groups {
		if g.Issue != "" || g.Step != "verified" && r.Phase == "taking" {
			fmt.Printf("%s #%d %s %s\n", g.Kind, g.ID, g.Step, g.Issue)
		}
	}
	if r.Decision != "" {
		fmt.Println("完成决定", r.Decision, "尚未提交", r.Missing)
	}
	if r.Review != "" {
		fmt.Println("当前核验摘要", r.Review)
	}
}

func (s *session) approve(args []string) error {
	if s.Phase != h.Activate || len(s.Conflicts) > 0 || len(args) == 0 || !h.Digest(args[0]) {
		return h.ErrMismatch
	}
	partial := len(args) == 2 && args[1] == "--partial"
	if len(args) > 1 && !partial {
		return errors.New("用法 approve 核验摘要 [--partial]。迁入只接受原机，换机请在完成迁入后办理")
	}
	if !partial && !s.have(h.Activate) {
		return errors.New("仍缺少接入回执，未批准试流")
	}
	r, e := s.report("status", nil)
	if e != nil {
		return e
	}
	if r.Decision != "" || r.Phase != "survey" && r.Phase != "taking" || r.Review != args[0] || len(r.Blockers) > 0 {
		return errors.New("请检查当前步骤、阻塞项及核验摘要")
	}
	if r.Phase == "taking" && s.Approval == r.Review {
		return errors.New("此审批已记录，请检查当前节点、试流及待办进度")
	}
	var records []h.Result
	for _, n := range s.roles() {
		if x, ok := s.Receipts[h.Activate][n]; ok {
			records = append(records, x)
		}
	}
	cmd := []string{"--isolated", s.Isolation, "--review", r.Review}
	if partial {
		cmd = append(cmd, "--partial")
	}
	s.Approval = r.Review
	s.Partial = partial
	if e = s.record("approve-"+r.Review, 0); e != nil {
		return e
	}
	r, e = s.report("approve", records, cmd...)
	if e != nil {
		return e
	}
	if r.Phase != "taking" {
		return h.ErrMismatch
	}
	return s.record("approved", 0)
}

func (s *session) finish(review, flows string) error {
	if s.Phase != h.Activate || !s.have(h.Activate) || s.Approval == "" || !wire.ValidBatch(flows) {
		return errors.New("需核实全部实际接入、收发与首笔入账，提供验收编号")
	}
	r, e := s.report("status", nil)
	if e != nil {
		return e
	}
	if r.Decision != "" {
		if s.Flows != flows {
			return h.ErrMismatch
		}
		return s.beginCommit(r)
	}
	if r.Phase != "taking" || !h.Digest(review) || r.Review != review {
		return errors.New("请在 taking 阶段核实现有摘要及受控试流结果")
	}
	s.Flows = flows
	s.Review = review
	if e = s.record("finish-"+review+"-"+flows, 0); e != nil {
		return e
	}
	r, e = s.report("finish", nil, "--review", review, "--flows", flows)
	if e != nil {
		return e
	}
	return s.beginCommit(r)
}

func (s *session) beginCommit(r takeover) error {
	if r.Phase != "taking" || !h.Digest(r.Decision) || !s.have(h.Activate) || !wire.ValidBatch(s.Flows) || !h.Digest(s.Review) {
		return h.ErrMismatch
	}
	s.Decision = r.Decision
	return s.advance(h.Commit)
}

// An explicit operator check authorizes importing the matching subset. On
// retry the SQL receipts are authoritative, including after a lost reply.
func (s *session) verify(decision string) error {
	if s.Phase != h.Commit || len(s.Conflicts) > 0 || decision != s.Decision || !h.Digest(decision) {
		return h.ErrMismatch
	}
	r, e := s.report("status", nil)
	if e != nil {
		return e
	}
	if r.Phase != "taking" || len(r.Held) != 0 {
		return h.ErrMismatch
	}
	if e = s.refresh(r); e != nil {
		return e
	}
	if _, e = s.appsProof(); e != nil {
		return e
	}
	if e = s.record("verified-"+decision, 0); e != nil {
		return e
	}
	for _, n := range s.roles() {
		x, ok := s.Receipts[h.Commit][n]
		if !ok || !slices.Contains(r.Missing, h.Participant(n)) {
			continue
		}
		r, e = s.report("commit", []h.Result{x}, "--verified")
		if e != nil {
			return fmt.Errorf("%s %w", h.Participant(n), e)
		}
		if slices.Contains(r.Missing, h.Participant(n)) {
			return h.ErrMismatch
		}
		if e = s.record("submitted", n); e != nil {
			return e
		}
	}
	return nil
}

func (s *session) complete(review string) error {
	if s.Phase != h.Commit || !s.have(h.Commit) || !h.Digest(s.Decision) || !h.Digest(review) || !wire.ValidBatch(s.Flows) {
		return h.ErrMismatch
	}
	r, e := s.report("status", nil)
	if e != nil {
		return e
	}
	if r.Phase != "taking" || r.Review != review || len(r.Missing) != 0 {
		return errors.New("尚有缺失的角色或摘要已变化，请核实有效回执及当前限制")
	}
	if e = s.record("complete-"+review, 0); e != nil {
		return e
	}
	r, e = s.report("complete", nil, "--review", review, "--flows", s.Flows)
	if e != nil {
		return e
	}
	if r.Phase != "active" || r.Completed <= 0 {
		return h.ErrMismatch
	}
	return s.advance(h.Complete)
}

func (s *session) showTransfer() error {
	d := s.Server
	r, e := s.report("status", nil)
	if e != nil {
		return e
	}
	s.present(r)
	if len(s.Conflicts) > 0 {
		return errors.New("请核对冲突原件")
	}
	if s.Phase == h.Activate {
		if r.Decision != "" {
			if e = s.beginCommit(r); e != nil {
				return e
			}
		} else {
			if r.Phase != "survey" && r.Phase != "taking" {
				return errors.New("等待面板恢复接管记录")
			}
			if e = s.localReceipt(h.Activate, d.Installation, []any{d.Installation, d.Plan, d.Target}); e != nil {
				return e
			}
			if e = s.deliver(); e != nil {
				return e
			}
			if len(r.Blockers) > 0 {
				fmt.Println("请先排除阻塞项，再输入 status 复核。")
				return nil
			}
			if !s.have(h.Activate) {
				fmt.Println("仍缺接入回执。请先补齐。如需单独核实已就绪的独立组，输入 approve 核验摘要 --partial。批准后只能向前恢复。")
				return nil
			}
			if r.Phase == "survey" || s.Partial {
				fmt.Println("请核实原主机、服务和本机状态后输入 approve 核验摘要。批准后只能向前恢复。")
			}
			if r.Phase == "taking" {
				for _, g := range r.Groups {
					if g.Issue != "" || g.Step != "verified" {
						fmt.Println("接管尚未核实，请查看上方明细，稍后输入 status 复核。")
						return nil
					}
				}
				fmt.Println("请验证实际 TCP、UDP、源地址、受限规则和新增入账，再输入 finish 核验摘要 收发验收记录编号。")
			}
			return nil
		}
	}
	if s.Phase == h.Commit {
		if r.Phase == "active" {
			if r.Completed <= 0 || !s.have(h.Commit) {
				return h.ErrMismatch
			}
			if e = s.advance(h.Complete); e != nil {
				return e
			}
		} else {
			if r.Phase != "taking" {
				return h.ErrMismatch
			}
			if e = s.refresh(r); e != nil {
				return e
			}
			if len(r.Held) > 0 {
				showHeld(r.Held)
				return nil
			}
			proof, e := s.appsProof()
			if e != nil {
				return e
			}
			if e = s.localReceipt(h.Commit, d.Installation, []string{proof, s.Decision}); e != nil {
				return e
			}
			if e = s.deliver(); e != nil {
				return e
			}
			if len(r.Missing) > 0 {
				fmt.Println("逐机核对已收到的部署、受限准入及回执来源后输入 verify 完成决定摘要。尚缺", strings.Join(r.Missing, " "))
			} else if s.have(h.Commit) {
				fmt.Println("已收齐。请核对当前允许范围、已停用项和账本，输入 complete 核验摘要。")
			}
			return nil
		}
	}
	if s.Phase != h.Complete || r.Phase != "active" || r.Completed <= 0 || s.Decision != r.Decision {
		return h.ErrMismatch
	}
	if e = s.localReceipt(h.Complete, d.Installation, []any{s.Decision, r.Completed}); e != nil {
		return e
	}
	if e = s.deliver(); e != nil {
		return e
	}
	if !s.have(h.Complete) {
		fmt.Println("面板已进入 active，请将结束通知交给各节点并收回确认。保留外部隔离。")
		return nil
	}
	fmt.Println("整批迁入完成。设置并核实各组运行模式、收发、补报与回读，逐组解除外部隔离，恢复已核实的定时任务，保存成套备份。")
	return s.closePhase("done")
}
