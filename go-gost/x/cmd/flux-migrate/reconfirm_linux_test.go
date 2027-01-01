//go:build linux

package main

import (
	h "github.com/Toto0912/Flux-chain/shared/handoff"
	"testing"
)

func TestResumeNewCommitRoundDoesNotReapplyActivation(t *testing.T) {
	s := fixture(t)
	s.Phase = h.Commit
	s.Decision = h.Hash("approved")
	for i, key := range s.keys {
		a, e := s.Site.Issue(key, i, h.Activate, h.Hash("stopped"), h.Hash("activation"))
		if e != nil {
			t.Fatal(e)
		}
		rec, e := a.Answer(key, h.Hash(i), "amd64", "node-id", h.Hash("status"), s.Package)
		if e != nil {
			t.Fatal(e)
		}
		s.put(rec)
		q, e := s.next(h.Commit, i)
		if e != nil {
			t.Fatal(e)
		}
		c, e := q.Answer(key, rec.Host, "amd64", rec.Instance, h.Hash("commit"), s.Package)
		if e != nil || s.accept(c) != nil {
			t.Fatal(e)
		}
	}
	old := s.Receipts[h.Commit][1]
	pair := h.Round{Number: 1, Scope: h.Hash("repair"), Since: 300}
	report := takeover{Decision: s.Decision, Decided: 120, Rounds: map[string]h.Round{"panel": pair, "node/1": pair}}
	if e := s.refresh(report); e != nil || len(s.Archive) != 2 || len(s.Receipts[h.Commit]) != 1 || s.Receipts[h.Commit][2].RecordID == "" {
		t.Fatal(e)
	}
	if s.accept(old) == nil {
		t.Fatal("superseded receipt accepted")
	}
	next, e := s.next(h.Commit, 1)
	if e != nil || next.Check(s.keys[1]) != nil || next == old.Request || next.Input != old.Request.Input || next.Round != 1 || next.Scope != pair.Scope {
		t.Fatal(e)
	}
	again := &session{area: s.area, key: s.key, keys: s.keys}
	if e = again.resume(s.Root, s.Host, s.Release, s.Manifest, true); e != nil {
		t.Fatal(e)
	}
	if e = again.refresh(report); e != nil || len(again.Archive) != 2 {
		t.Fatal("reissued after restart", e)
	}
	x, e := again.next(h.Commit, 1)
	if e != nil || x != next || again.accept(old) == nil {
		t.Fatal("wrong round persisted", e)
	}
	if again.refresh(takeover{Decision: s.Decision}) == nil {
		t.Fatal("returned to older review")
	}
}
