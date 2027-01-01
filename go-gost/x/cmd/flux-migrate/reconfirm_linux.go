//go:build linux

package main

import (
	"errors"
	"fmt"
	h "github.com/Toto0912/Flux-chain/shared/handoff"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"sort"
)

// Keep superseded instructions and receipts inside the sealed original
// journal. The activation record, deployment and first meter origins persist.
type superseded struct {
	Instruction h.Request
	Receipt     h.Result
}

func (s *session) replaceCommit(n int64) {
	if q, ok := s.Requests[h.Commit][n]; ok {
		s.Archive = append(s.Archive, superseded{q, s.Receipts[h.Commit][n]})
		delete(s.Requests[h.Commit], n)
		delete(s.Receipts[h.Commit], n)
	}
}
func (s *session) refresh(r takeover) error {
	if r.Decision != s.Decision || len(s.Conflicts) != 0 {
		return h.ErrMismatch
	}
	ids := []int64{}
	for _, n := range s.roles() {
		cur, prev := r.Rounds[h.Participant(n)], s.Rounds[n]
		if cur == prev {
			continue
		}
		if cur.Number <= prev.Number || cur.Since < r.Decided || !h.Digest(cur.Scope) || cur.Scope == s.Decision || cur.Scope == prev.Scope {
			return h.ErrMismatch
		}
		ids = append(ids, n)
	}
	if len(ids) == 0 {
		return nil
	}
	if s.Rounds == nil {
		s.Rounds = map[int64]h.Round{}
	}
	for _, n := range ids {
		s.replaceCommit(n)
		s.Rounds[n] = r.Rounds[h.Participant(n)]
		fmt.Println("需重新核实", h.Participant(n), "确认轮次", s.Rounds[n].Number)
	}
	return s.record("reapproval", 0)
}
func (s *session) reapprove(review, reference string) error {
	if s.Phase != h.Commit || len(s.Conflicts) > 0 || !h.Digest(review) || !wire.ValidBatch(reference) {
		return h.ErrMismatch
	}
	r, e := s.report("status", nil)
	if e != nil {
		return e
	}
	if len(r.Held) == 0 || r.Phase != "taking" || r.Review != review || r.Decision != s.Decision {
		return errors.New("核实内容已变化，请查看当前批次和受影响范围")
	}
	if _, e = s.appsProof(); e != nil {
		return e
	}
	if e = s.record("reapprove-"+review+"-"+reference, 0); e != nil {
		return e
	}
	r, e = s.report("reapprove", nil, "--review", review, "--flows", reference, "--isolated", s.Isolation, "--verified")
	if e != nil {
		return e
	}
	return s.refresh(r)
}
func showHeld(d map[string][]int64) {
	var keys []string
	for k := range d {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Println("已暂停", k, "需重新核实面板和关联节点", d[k])
	}
	fmt.Println("保持隔离。恢复原配置、实例和批准范围后输入 reapprove 核验摘要 恢复核实编号。永久变更请在迁入完成后办理。")
}
