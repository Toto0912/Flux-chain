package nftforward

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func stage1Item(id string) PlanItem {
	return PlanItem{
		ResourceID:   id,
		OwnerKind:    "forward",
		OwnerID:      1,
		Role:         "forward",
		Engine:       EngineNftables,
		Transport:    "udp",
		Family:       4,
		Listen:       EndpointAddr{IP: "127.0.0.1", Port: 32100},
		Targets:      []TargetSpec{{TargetID: "T1", IP: "198.51.100.1", Port: 31000}},
		Billing:      "account",
		Generation:   1,
		MeterEpoch:   1,
		LeaseSeconds: 30,
	}
}

func stage1Req(opID, action string, rev int64, it PlanItem) PlanRequest {
	return PlanRequest{
		Schema:      2,
		OperationID: opID,
		Action:      action,
		NodeID:      1,
		Revision:    rev,
		PolicyEpoch: rev,
		Owner:       OwnerRef{Kind: it.OwnerKind, ID: it.OwnerID},
		Items:       []PlanItem{it},
	}
}

func TestStage1StaleRevisionAndEpochRejection(t *testing.T) {
	ctx := context.Background()
	mb := newMockBackend()
	c := NewCoordinator(mb, NewJournalStore(filepath.Join(t.TempDir(), "state.json")), nil)
	defer c.Stop()

	it5 := stage1Item("fwd-1-udp-g5")
	it5.Generation = 5
	r5 := c.ActivatePlan(ctx, stage1Req("op-5", "activate", 5, it5))
	if !r5.Success {
		t.Fatalf("rev 5 activate failed: %+v", r5)
	}

	it1 := stage1Item("fwd-1-udp-g1")
	it1.Generation = 1
	it1.Targets[0].Port = 31002
	r1 := c.ActivatePlan(ctx, stage1Req("op-1", "activate", 1, it1))
	if r1.Success || r1.FailureCode != ErrCodeStaleRevision {
		t.Fatalf("expected STALE_REVISION for rev 1 after rev 5, got %+v", r1)
	}

	// Per-item lower generation rejected even with higher operation rev
	it5.Generation = 2
	rGen := c.ActivatePlan(ctx, stage1Req("op-6", "activate", 6, it5))
	if rGen.Success || rGen.FailureCode != ErrCodeStaleRevision {
		t.Fatalf("expected STALE_REVISION for lower item generation, got %+v", rGen)
	}
}

func TestStage1CommandIdempotencyConflictAndPrepareActivateSeparation(t *testing.T) {
	ctx := context.Background()
	mb := newMockBackend()
	c := NewCoordinator(mb, NewJournalStore(filepath.Join(t.TempDir(), "state.json")), nil)
	defer c.Stop()

	it := stage1Item("fwd-1-udp-g1")
	// Same operationId for PreparePlan and ActivatePlan must not collide
	prep := c.PreparePlan(ctx, stage1Req("op-shared-1", "prepare", 1, it))
	if !prep.Success || prep.Phase != "PREPARED" {
		t.Fatalf("PreparePlan failed: %+v", prep)
	}
	act := c.ActivatePlan(ctx, stage1Req("op-shared-1", "activate", 2, it))
	if !act.Success || act.Phase != "ACTIVE" {
		t.Fatalf("ActivatePlan with same operationId failed: %+v", act)
	}

	// Idempotent replay returns cached success
	replay := c.ActivatePlan(ctx, stage1Req("op-shared-1", "activate", 2, it))
	if !replay.Success || replay.CommandID != act.CommandID {
		t.Fatalf("expected cached replay, got %+v", replay)
	}

	// Reusing same commandId with modified target fails with POLICY_CONFLICT
	itMut := it
	itMut.Targets = append([]TargetSpec(nil), it.Targets...)
	itMut.Targets[0].Port = 31999
	reqMut := stage1Req("op-shared-1", "activate", 2, itMut)
	reqMut.CommandID = act.CommandID
	conflict := c.ActivatePlan(ctx, reqMut)
	if conflict.Success || conflict.FailureCode != ErrCodePolicyConflict {
		t.Fatalf("expected POLICY_CONFLICT on digest mismatch, got %+v", conflict)
	}

	c.SetNodeIdentity(1, "")
	// After retirement, replaying the old command must fail with STALE_REVISION
	ret := c.RetirePlan(ctx, PlanRequest{OperationID: "op-ret", Owner: OwnerRef{"forward", 1}, ResourceIDs: []string{it.ResourceID}})
	if !ret.Success {
		t.Fatalf("retire failed: %+v", ret)
	}
	afterRetire := c.ActivatePlan(ctx, stage1Req("op-shared-1", "activate", 2, it))
	if afterRetire.Success || afterRetire.FailureCode != ErrCodeStaleRevision {
		t.Fatalf("expected STALE_REVISION after retirement, got %+v", afterRetire)
	}
}

func TestStage1JournalAndWALFailuresBlockMutation(t *testing.T) {
	ctx := context.Background()
	mb := newMockBackend()
	badPath := filepath.Join(string([]byte{0}), "no-such-dir", "state.json")
	if os.PathSeparator == '/' {
		badPath = "/dev/null/no-file"
	} else {
		// Create a regular file as parent so MkdirAll/OpenFile fails deterministically on Windows and Linux
		f := filepath.Join(t.TempDir(), "regular-file")
		_ = os.WriteFile(f, []byte("x"), 0o600)
		badPath = filepath.Join(f, "state.json")
	}
	c := NewCoordinator(mb, NewJournalStore(badPath), nil)
	defer c.Stop()

	res := c.ActivatePlan(ctx, stage1Req("op-fail", "activate", 1, stage1Item("fwd-1-udp-g1")))
	if res.Success || res.FailureCode != ErrCodeJournalFailed || res.ErrorCategory != ErrCatDefiniteNotApplied {
		t.Fatalf("expected JOURNAL_FAILED / DEFINITE_NOT_APPLIED, got %+v", res)
	}
	if len(c.state.Items) != 0 || mb.applyCalls != 0 {
		t.Fatalf("expected no state or backend mutation on WAL failure")
	}

	// Corrupt WAL line detected on startup
	dir := t.TempDir()
	stPath := filepath.Join(dir, "nft-state.json")
	_ = os.WriteFile(stPath+".wal", []byte("{corrupt-json\n"), 0o600)
	c2 := NewCoordinator(mb, NewJournalStore(stPath), nil)
	defer c2.Stop()
	res2 := c2.ActivatePlan(ctx, stage1Req("op-corrupt", "activate", 1, stage1Item("fwd-1-udp-g1")))
	if res2.Success || res2.FailureCode != ErrCodeJournalFailed {
		t.Fatalf("expected JOURNAL_FAILED on corrupt WAL, got %+v", res2)
	}
}

func TestStage1ApplyUnconfirmedAndInspectRecovery(t *testing.T) {
	ctx := context.Background()
	mb := newMockBackend()
	mb.applyErr = errors.New("netlink receive: recvmsg: no buffer space available")
	stPath := filepath.Join(t.TempDir(), "nft-state.json")
	c := NewCoordinator(mb, NewJournalStore(stPath), nil)
	defer c.Stop()

	it := stage1Item("fwd-10-udp-g1")
	res := c.ActivatePlan(ctx, stage1Req("op-10", "activate", 1, it))
	if res.Success || res.FailureCode != ErrCodeApplyUnconfirmed || res.ErrorCategory != ErrCatUnconfirmed {
		t.Fatalf("expected APPLY_UNCONFIRMED / UNCONFIRMED, got %+v", res)
	}
	if _, ok := c.state.Items[it.ResourceID]; ok {
		t.Fatalf("unconfirmed item must not be committed into active state.Items")
	}
	if len(c.state.PendingIntents) != 1 {
		t.Fatalf("expected pending intent preserved for recovery, got %d", len(c.state.PendingIntents))
	}

	// Simulate kernel actually committed token 1 despite ENOBUFS; InspectPlan resolves via PendingIntents
	mb.applyErr = nil
	mb.applied = []AppliedItem{{Item: it, Token: 1}}
	mb.leased[1] = 30
	insp := c.InspectPlan(ctx, PlanRequest{OperationID: "op-10", ResourceIDs: []string{it.ResourceID}})
	if !insp.Success || len(insp.ResourceResults) != 1 || !insp.ResourceResults[0].Present || !insp.ResourceResults[0].PendingIntent {
		t.Fatalf("expected InspectPlan to report Present=true PendingIntent=true, got %+v", insp)
	}
}

type absentReadbackBackend struct{ *mockBackend }

func (b absentReadbackBackend) Inspect(context.Context, string) (InspectSnapshot, error) {
	return InspectSnapshot{IPv4TableOwned: true, TokensPresent: map[uint16]bool{}, FencedTokens: map[uint16]bool{}, LeasedTokens: map[uint16]bool{}, Counters: map[uint16]CounterReading{}}, nil
}

type failDeleteConntrackBackend struct{ *mockBackend }

func (b failDeleteConntrackBackend) DeleteConntrack(context.Context, map[uint16]PlanItem) error {
	return errors.New("forced conntrack delete error")
}

func TestStage1ReadbackMismatchAbortRetireExpiredAndAuth(t *testing.T) {
	ctx := context.Background()

	// 1. Absent readback must not confirm
	cAbsent := NewCoordinator(absentReadbackBackend{newMockBackend()}, NewJournalStore(filepath.Join(t.TempDir(), "a.json")), nil)
	defer cAbsent.Stop()
	rAbs := cAbsent.ActivatePlan(ctx, stage1Req("op-abs", "activate", 1, stage1Item("fwd-1-udp-g1")))
	if rAbs.Success || rAbs.FailureCode != ErrCodeReadbackMismatch || rAbs.ErrorCategory != ErrCatUnconfirmed {
		t.Fatalf("expected READBACK_MISMATCH / UNCONFIRMED, got %+v", rAbs)
	}

	// 2. AbortPlan only removes prepared items, never active items
	mb := newMockBackend()
	c := NewCoordinator(mb, NewJournalStore(filepath.Join(t.TempDir(), "b.json")), nil)
	defer c.Stop()
	itPrep := stage1Item("fwd-prep-g1")
	itAct := stage1Item("fwd-act-g1")
	itAct.Listen.Port = 32101
	if !c.PreparePlan(ctx, stage1Req("op-p", "prepare", 1, itPrep)).Success {
		t.Fatal("prepare failed")
	}
	if !c.ActivatePlan(ctx, stage1Req("op-a", "activate", 1, itAct)).Success {
		t.Fatal("activate failed")
	}
	ab := c.AbortPlan(ctx, PlanRequest{OperationID: "op-abort", ResourceIDs: []string{itPrep.ResourceID, itAct.ResourceID}})
	if !ab.Success {
		t.Fatalf("abort failed: %+v", ab)
	}
	if _, exists := c.state.Items[itPrep.ResourceID]; exists {
		t.Fatalf("prepared item should be removed by AbortPlan")
	}
	if _, exists := c.state.Items[itAct.ResourceID]; !exists {
		t.Fatalf("active item must NOT be removed by AbortPlan")
	}

	// 3. RetirePlan failure keeps item draining and preserves token
	mbRet := newMockBackend()
	cRet := NewCoordinator(failDeleteConntrackBackend{mbRet}, NewJournalStore(filepath.Join(t.TempDir(), "r.json")), nil)
	defer cRet.Stop()
	itUsed := stage1Item("fwd-used-g1")
	rUsed := cRet.ActivatePlan(ctx, stage1Req("op-u", "activate", 1, itUsed))
	tok := rUsed.ResourceResults[0].Token
	mbRet.flows[tok] = []ConntrackFlow{{Token: tok}}
	retRes := cRet.RetirePlan(ctx, PlanRequest{OperationID: "op-ru", ResourceIDs: []string{itUsed.ResourceID}, DeleteConntrack: true})
	if retRes.Success || retRes.FailureCode != ErrCodeCleanupPending {
		t.Fatalf("expected CLEANUP_PENDING on conntrack failure, got %+v", retRes)
	}
	if _, ok := cRet.tokens.Entry(tok); !ok {
		t.Fatalf("token %d must remain reserved while cleanup pending", tok)
	}

	// 4. Expired item on Start() must stay fenced, not receive 30s lease
	mbExp := newMockBackend()
	stPath := filepath.Join(t.TempDir(), "exp.json")
	cExp := NewCoordinator(mbExp, NewJournalStore(stPath), nil)
	itExp := stage1Item("fwd-exp-g1")
	cExp.ActivatePlan(ctx, stage1Req("op-e", "activate", 1, itExp))
	pi := cExp.state.Items[itExp.ResourceID]
	pi.LeaseUntil = time.Now().Add(-time.Hour).UnixMilli()
	cExp.state.Items[itExp.ResourceID] = pi
	_ = cExp.journal.Save(cExp.state)
	cExp.Stop()

	mbExp2 := newMockBackend()
	cExp2 := NewCoordinator(mbExp2, NewJournalStore(stPath), nil)
	cExp2.Start(ctx)
	defer cExp2.Stop()
	if mbExp2.leased[pi.Token] > 0 && !mbExp2.fenced[pi.Token] {
		t.Fatalf("expired item must not be granted %ds lease on restart", mbExp2.leased[pi.Token])
	}

	// 5. Family mismatch returns controlled error without panic & authenticated session/node checks enforce identity
	itBadFam := stage1Item("fwd-fam-g1")
	itBadFam.Listen.IP = "2001:db8::1"
	rFam := c.ActivatePlan(ctx, stage1Req("op-fam", "activate", 2, itBadFam))
	if rFam.Success || rFam.FailureCode != ErrCodeFamilyMismatch {
		t.Fatalf("expected FAMILY_MISMATCH, got %+v", rFam)
	}

	c.ResetSession(42, "sess-42")
	badNode := stage1Req("op-auth", "activate", 2, itAct)
	badNode.NodeID = 99
	rAuth := c.ActivatePlan(ctx, badNode)
	if rAuth.Success || rAuth.FailureCode != ErrCodeAuthError {
		t.Fatalf("expected AUTH_ERROR for mismatched nodeId, got %+v", rAuth)
	}
	badSess := stage1Req("op-sess", "activate", 2, itAct)
	badSess.NodeID = 42
	badSess.SessionID = "stale-sess"
	rSess := c.ActivatePlan(ctx, badSess)
	if rSess.Success || rSess.FailureCode != ErrCodeSessionMismatch {
		t.Fatalf("expected SESSION_MISMATCH for stale sessionId, got %+v", rSess)
	}
}
