//go:build linux

package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	h "github.com/Toto0912/Flux-chain/shared/handoff"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// Each accepted result is chained to one exact instruction and predecessor.
// A site with both roles on one host still has two independent chains.
func (s *session) next(step string, n int64) (h.Request, error) {
	if r, ok := s.Requests[step][n]; ok {
		if r.Check(s.keys[n]) != nil || r.Site != s.Site || r.Step != step || r.Node != n {
			return r, h.ErrMismatch
		}
		return r, nil
	}
	input := s.Deployment
	scope := s.Release
	var prev string
	var round int
	switch step {
	case h.Ready:
	case h.Freeze:
		if !s.have(h.Ready) || !wire.ValidBatch(s.Isolation) {
			return h.Request{}, h.ErrMismatch
		}
		prev = h.Ready
		scope = h.Hash(s.Isolation)
	case h.Activate:
		if s.Frozen == nil || s.Frozen.Check(s.keys) != nil {
			return h.Request{}, h.ErrMismatch
		}
		prev = h.Freeze
		scope = s.Frozen.Activation()
	case h.Commit:
		prev = h.Activate
		scope = s.Decision
		if v, ok := s.Rounds[n]; ok {
			scope, round = v.Scope, v.Number
		}
	case h.Complete:
		prev = h.Commit
		scope = s.Receipts[h.Commit][n].Request.Scope
	case h.Cancel:
		if s.Frozen != nil || s.Approval != "" || s.Decision != "" {
			return h.Request{}, h.ErrMismatch
		}
		prev = h.Ready
		if _, ok := s.Receipts[h.Freeze][n]; ok {
			prev = h.Freeze
		}
		scope = h.Hash([]string{h.Cancel, s.Batch, s.Isolation})
	default:
		return h.Request{}, h.ErrMismatch
	}
	if prev != "" {
		x, ok := s.Receipts[prev][n]
		if !ok {
			return h.Request{}, h.ErrMismatch
		}
		input = h.Hash(x)
	}
	q, e := s.Site.IssueRound(s.keys[n], n, step, input, scope, round)
	if e != nil {
		return q, e
	}
	if e = s.setRequest(q); e != nil {
		return q, e
	}
	return q, s.record("issued", n)
}
func (s *session) issueNodes(step string) error {
	if len(s.Conflicts) > 0 {
		return errors.New("请先核实冲突回执")
	}
	for _, n := range s.roles() {
		if n == 0 {
			continue
		}
		if _, ok := s.Receipts[step][n]; ok {
			continue
		}
		if step == h.Cancel && s.Receipts[h.Ready][n].RecordID == "" {
			continue
		}
		q, e := s.next(step, n)
		if e != nil {
			return e
		}
		if e = s.emit(step, n, q); e != nil {
			return e
		}
	}
	return nil
}
func (s *session) accept(x h.Result) error {
	q := x.Request
	n := q.Node
	wanted, ok := s.Requests[q.Step][n]
	key := s.keys[n]
	if !ok || q.Site != s.Site || key == "" || x.Check(key, s.Package, wanted) != nil {
		return h.ErrMismatch
	}
	if prev, ok := s.Receipts[q.Step][n]; ok {
		if prev == x {
			return nil
		}
		// Retain both authenticated originals, including after interruption.
		if q.Step != s.Phase {
			return errors.New("非当前步骤的另一份回执，禁止替换原记录")
		}
		id := h.Participant(n)
		if len(s.Conflicts[id]) == 0 {
			s.Conflicts[id] = []h.Result{prev}
		}
		if !slices.Contains(s.Conflicts[id], x) {
			s.Conflicts[id] = append(s.Conflicts[id], x)
			if e := s.record("conflict", n); e != nil {
				return e
			}
		}
		return fmt.Errorf("%s 同一指令有不同回执，已保存原件并暂停", id)
	}
	if q.Step != s.Phase && !(s.Phase == h.Cancel && q.Step == h.Ready) {
		return fmt.Errorf("%s 需要 %s 步骤的回执", h.Participant(n), s.Phase)
	}
	if q.Step != h.Ready {
		found := false
		for _, v := range s.Receipts {
			if p, ok := v[n]; ok && x.Follows(p) {
				found = true
				break
			}
		}
		if !found {
			return h.ErrMismatch
		}
	}
	if q.Step == h.Activate && x.Instance == "" {
		return h.ErrMismatch
	}
	s.put(x)
	return s.record("received", n)
}
func (s *session) localReceipt(step, instance string, evidence any) error {
	if _, ok := s.Receipts[step][0]; ok {
		return nil
	}
	q, e := s.next(step, 0)
	if e != nil {
		return e
	}
	x, e := q.Answer(s.key, s.Host, runtime.GOARCH, instance, h.Hash(evidence), s.Package)
	if e != nil {
		return e
	}
	return s.accept(x)
}
func (s *session) resolve(id, expected, reference string) error {
	v := s.Conflicts[id]
	if len(v) < 2 || h.Hash(v[0]) != expected || !wire.ValidBatch(reference) {
		return errors.New("须逐机核实两份原件后，使用原记录摘要及独立核实编号。不能替换已确认的记录")
	}
	// An administrator may only reconfirm the original, never select an
	// incompatible replacement or use a count of results to make progress.
	dir := filepath.Join(s.dir, "conflicts")
	if e := privateDir(dir); e != nil {
		return e
	}
	if e := saveJSON(filepath.Join(dir, h.Hash(v)+".json"), v); e != nil {
		return e
	}
	delete(s.Conflicts, id)
	return s.record("reconfirmed-"+expected+"-"+reference, v[0].Request.Node)
}
func (s *session) collect(path string) error {
	file, e := os.Lstat(path)
	if e != nil {
		return e
	}
	var paths []string
	if file.IsDir() {
		entries, e := os.ReadDir(path)
		if e != nil {
			return e
		}
		for _, v := range entries {
			if !v.IsDir() && strings.HasSuffix(v.Name(), ".json") {
				paths = append(paths, filepath.Join(path, v.Name()))
			}
		}
	} else {
		paths = []string{path}
	}
	if len(paths) == 0 {
		return errors.New("未发现待导入的 JSON 回执")
	}
	var issues []error
	for _, name := range paths {
		var x h.Result
		if e = readJSON(name, &x); e == nil && x.Request.Node > 0 {
			e = s.accept(x)
		} else {
			e = h.ErrMismatch
		}
		if errors.Is(e, diskFailure) {
			return e
		}
		if e != nil {
			issues = append(issues, fmt.Errorf("%s 无法确认 %w", filepath.Base(name), e))
		}
	}
	fmt.Println("仍待确认的节点编号", s.waiting())
	return errors.Join(issues...)
}
